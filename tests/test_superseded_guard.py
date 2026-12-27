"""Source replacement blocks new work while retaining recoverable owned records."""
from contextlib import redirect_stdout
from io import StringIO
import json
import os
from time import time_ns
import unittest
from unittest.mock import Mock, patch

from datacollect import github_native, pipeline, pr_refill
from datacollect.github_native import RefillUnavailable, candidate
from datacollect.store import SourceUnavailable, Store
from tests.assembly_fixtures import independent_commit

CUTOFF = '2026-12-01T00:00:00Z'


class RefillBeforeRequestTests(unittest.TestCase):
    def test_source_replaced_after_claim_never_sends_page(self):
        store = Mock()
        store.claim_refill_source.return_value = dict(source_id=1, channel='GitHub', project='org/repo')
        store._require_refill_owner.side_effect = SourceUnavailable({'source_identity': {'superseded_by': 2}})
        store.release_refill_source.return_value = False
        with patch.object(pr_refill.http_client, 'github_wait', return_value=0), \
                patch.object(pr_refill.github_native, 'merged_pr_page') as request, redirect_stdout(StringIO()):
            self.assertFalse(pr_refill.callback(store, 'collector')(1))
        request.assert_not_called()
        store.release_refill_source.assert_called_once()


@unittest.skipUnless(os.getenv('DATACOLLECT_MYSQL_TESTS') == '1' and
                     os.getenv('DATACOLLECT_DB_NAME') == 'datacollect_engine_test', 'Isolated MySQL only')
class SupersededGuardTests(unittest.TestCase):
    def setUp(self):
        self.admin = Store()
        self.addCleanup(self.admin.close)
        name = f'datacollect_source_guard_{time_ns()}'
        self.admin.execute(f'CREATE DATABASE {name} CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci')
        self.addCleanup(self.admin.execute, f'DROP DATABASE {name}')
        self.enterContext(patch.dict(os.environ, DATACOLLECT_DB_NAME=name, DATACOLLECT_GROUPED='0',
            DATACOLLECT_COLLECT_KIND='', DATACOLLECT_MERGED_BEFORE=CUTOFF))
        self.db = Store()
        self.addCleanup(self.db.close)
        self.db.init()

    def seed(self, project='org/source', prs=True):
        identity = 'R_' + project.split('/')[1]
        rows = [dict(candidate(project, independent_commit(project)), github_repo_id=identity)]
        if prs:
            rows.append(dict(candidate(project, number=1), github_repo_id=identity))
        ids = self.db.register_group(rows)
        source = self.db.items(ids)[0]['source_id']
        self.db._meta_set(source, 'pr_inventory', dict(merged_before=CUTOFF, direction='DESC', cursor=None))
        self.db.execute("UPDATE data_candidate SET boundary_note=JSON_SET(COALESCE(boundary_note,JSON_OBJECT()),"
            "'$.inventory_merged_before',%s) WHERE source_id=%s AND kind='pr'", (CUTOFF, source))
        return source, ids

    def mark(self, source, **identity):
        self.db._meta_set(source, 'source_identity', identity)

    def stale(self, source):
        self.db.execute("UPDATE data_source_registry SET queue_state='active',queue_ready_at=NOW(6),"
            "repo_queue_at=NOW(6),pr_queue_at=NOW(6),pr_refill_at=NOW(6) WHERE source_id=%s", (source,))

    def meta(self, source):
        return json.loads(self.db.query('SELECT repo_meta FROM data_source_registry WHERE source_id=%s',
                                        (source,))[0]['repo_meta'])

    def test_no_new_claims_in_any_lane_or_mode_even_with_stale_hints(self):
        source, ids = self.seed()
        self.mark(source, superseded_by=999)
        for grouped in ('0', '1'):
            for kind in ('', 'repo', 'pr'):
                with self.subTest(grouped=grouped, kind=kind), \
                        patch.dict(os.environ, DATACOLLECT_GROUPED=grouped, DATACOLLECT_COLLECT_KIND=kind), \
                        patch.object(self.db, '_group_repo_selected', return_value=True):
                    self.stale(source)
                    self.assertEqual(self.db.claim_batch(ids, 'explicit'), [])
                    self.assertEqual(self.db.claim_batch(None, 'regular'), [])
                    self.assertIsNone(self.db.claim_refill_source(source, 'refill'))
        self.assertEqual([r['status'] for r in self.db.items(ids)], ['queued', 'queued'])

    def test_mode_repair_clears_all_superseded_hints(self):
        source, _ = self.seed()
        self.mark(source, superseded_by=999)
        for mode in ('0', '1'):
            with patch.dict(os.environ, DATACOLLECT_GROUPED=mode):
                self.stale(source)
                self.db._recover_source_schedule()
                self.assertEqual(self.db.query('SELECT queue_state,queue_ready_at,repo_queue_at,pr_queue_at,pr_refill_at '
                    'FROM data_source_registry WHERE source_id=%s', (source,))[0],
                    dict(queue_state='idle',queue_ready_at=None,repo_queue_at=None,pr_queue_at=None,pr_refill_at=None))

    def test_unavailable_retry_cooldown_does_not_keep_finite_collector_waiting(self):
        source, ids = self.seed(prs=False)
        self.db.execute('UPDATE data_candidate SET next_run_at=TIMESTAMPADD(SECOND,30,NOW(6)) WHERE item_id IN %s',
                        (tuple(ids),))
        self.assertGreater(self.db.queued_delay(ids), 0)
        self.mark(source, superseded_by=999)
        self.assertIsNone(self.db.queued_delay(ids))

    def test_inflight_cancellation_preserves_originals_failures_and_attempt(self):
        for reason in ('superseded', 'excluded'):
            with self.subTest(reason=reason):
                source, ids = self.seed('org/' + reason, prs=False)
                row = self.db.claim(ids, 'collector')
                self.db.execute("UPDATE data_candidate SET reason='old failure',last_error='keep evidence',"
                    "processing_note=JSON_OBJECT('failed_downloads',3),raw_location='saved/raw',rights_location='saved/rights' "
                    'WHERE item_id=%s', (row['item_id'],))
                before = self.db.items(ids)[0]
                self.mark(source, **({'superseded_by': 999} if reason == 'superseded' else {'excluded': True}))
                with self.assertRaises(SourceUnavailable):
                    self.db.check_fetch_owner(row)
                self.assertTrue(self.db.cancel_unavailable_source(row))
                after = self.db.items(ids)[0]
                for field in ('item_id','source_id','attempts','reason','last_error','raw_location','rights_location'):
                    self.assertEqual(after[field], before[field], field)
                self.assertEqual(after['status'], 'queued')
                note = json.loads(after['processing_note'])
                self.assertEqual(note['failed_downloads'], 3)
                self.assertEqual(note['source_unavailable']['attempt'], row['attempts'])
                self.assertEqual(self.db.claim_batch(ids, 'blocked'), [])
                self.assertFalse(self.db.cancel_unavailable_source(row))

    def test_finished_original_can_still_close_superseded_attempt(self):
        source, ids = self.seed(prs=False)
        row = self.db.claim(ids, 'collector')
        self.mark(source, superseded_by=999)
        self.db.finish(row, 'rejected', 'native content rejection', reason_code='trivial_pr_change')
        self.assertEqual(self.db.items(ids)[0]['reason'], 'native content rejection')
        self.assertEqual(self.db.items(ids)[0]['status'], 'rejected')

    def test_cancellation_does_not_touch_new_owner_or_restored_source(self):
        source, ids = self.seed(prs=False)
        row = self.db.claim(ids, 'collector')
        self.mark(source, superseded_by=999)
        self.db.execute("UPDATE data_candidate SET worker='peer',attempts=attempts+1 WHERE item_id=%s", (ids[0],))
        self.assertFalse(self.db.cancel_unavailable_source(row))
        self.assertEqual(self.db.items(ids)[0]['worker'], 'peer')
        current = self.db.items(ids)[0]
        self.mark(source, superseded_by=None)
        self.assertFalse(self.db.cancel_unavailable_source(current))
        self.db.check_fetch_owner(current)

    def test_cancelled_source_can_become_representative_and_use_same_id(self):
        source, ids = self.seed(prs=False)
        row = self.db.claim(ids, 'collector')
        self.mark(source, superseded_by=999)
        self.assertTrue(self.db.cancel_unavailable_source(row))
        self.mark(source, superseded_by=None)
        self.db._refresh_source(source, refresh_priority=False)
        resumed = self.db.claim(ids, 'resumed')
        self.assertEqual(resumed['item_id'], row['item_id'])
        self.assertEqual(resumed['attempts'], row['attempts'] + 1)

    def test_source_restored_between_guard_and_cleanup_still_releases_owned_record(self):
        source, ids = self.seed(prs=False)
        row = self.db.claim(ids, 'collector')
        self.mark(source, superseded_by=999)
        with self.assertRaises(SourceUnavailable) as observed:
            self.db.check_fetch_owner(row)
        self.mark(source, superseded_by=None)
        self.assertTrue(self.db.cancel_unavailable_source(row, reason=observed.exception.reason))
        resumed = self.db.claim(ids, 'resumed')
        self.assertEqual(resumed['item_id'], row['item_id'])
        self.assertEqual(resumed['worker'], 'resumed')

    def test_mid_claim_replacement_does_not_stop_other_repository(self):
        source, ids = self.seed(prs=False)
        allowed, allowed_ids = self.seed('org/allowed', prs=False)
        claim = self.db.claim_batch
        def changed(*args, **kwargs):
            rows = claim(*args, **kwargs)
            if rows and rows[0]['source_id'] == source:
                self.mark(source, superseded_by=allowed)
            return rows
        with patch.object(self.db, 'claim_batch', side_effect=changed), \
                patch.object(pipeline, 'process', side_effect=lambda store, row, *a, **kw:
                    (store.check_fetch_owner(row), store.finish(row, 'rejected', 'fixture complete'))), \
                patch.object(pipeline, 'github_wait', return_value=0), redirect_stdout(StringIO()):
            result = pipeline.run(self.db, ids + allowed_ids, 'collector', Mock(), refill=False)
        self.assertEqual({r['item_id'] for r in result}, set(ids + allowed_ids))
        self.assertEqual(self.db.items(ids)[0]['status'], 'queued')
        self.assertEqual(self.db.items(allowed_ids)[0]['status'], 'rejected')

    def test_refill_replacement_leaves_original_cursor_and_candidates(self):
        source, ids = self.seed(prs=False)
        self.assertIsNotNone(self.db.claim_refill_source(source, 'refill'))
        before = self.meta(source)['pr_inventory']
        self.mark(source, superseded_by=999)
        with self.assertRaises(SourceUnavailable):
            self.db.commit_refill_page(source, 'refill', None, [], 'next', False)
        self.assertEqual(self.meta(source)['pr_inventory'], before)
        self.assertEqual([r['item_id'] for r in self.db.items()], ids)
        self.assertFalse(self.db.release_refill_source(source, 'refill'))
        self.assertIsNone(self.db.query('SELECT IS_USED_LOCK(%s) AS owner', (self.db._refill_lock_name(source),))[0]['owner'])

    def test_refill_cannot_advance_cursor_with_another_source_candidate(self):
        source, _ = self.seed(prs=False)
        _, other_ids = self.seed('org/other', prs=False)
        self.assertIsNotNone(self.db.claim_refill_source(source, 'refill'))
        before = self.meta(source)['pr_inventory']
        with patch.object(self.db, 'register_group', return_value=other_ids), \
                self.assertRaisesRegex(RefillUnavailable, 'claimed repository'):
            self.db.commit_refill_page(source, 'refill', None,
                [dict(candidate('org/source', number=2), github_repo_id='R_source')], 'next', False)
        self.assertEqual(self.meta(source)['pr_inventory'], before)
        self.assertTrue(self.db.release_refill_source(source, 'refill'))

    def test_metadata_replacement_stops_before_expensive_git_and_releases_attempt(self):
        source, ids = self.seed(prs=False)
        row = self.db.claim(ids, 'collector')
        repository = dict(id='R_source', description='fixture', repositoryTopics=dict(nodes=[]))
        def metadata(_):
            self.mark(source, superseded_by=999)
            return repository, 0
        git = Mock(fetches=0)
        with patch.object(github_native, '_repo_source', side_effect=metadata), \
                patch('datacollect.git_material.GitObjects', return_value=git), \
                patch.object(self.db, 'record_traffic'):
            pipeline.process(self.db, row, Mock())
        git.read.assert_not_called()
        self.assertEqual(self.db.items(ids)[0]['status'], 'queued')


if __name__ == '__main__':
    unittest.main()
