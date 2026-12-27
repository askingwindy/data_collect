"""Explicit source exclusion applies to every collection mode and preserves evidence."""
import json
import os
from time import time_ns
import unittest
from unittest.mock import patch

from datacollect.github_native import RefillUnavailable, candidate
from datacollect.repo_policy import excluded, explicitly_excluded
from datacollect.store import Store, TaskOwnershipError
from tests.assembly_fixtures import independent_commit

CUTOFF = '2026-12-01T00:00:00Z'


class ExclusionPolicyTests(unittest.TestCase):
    def test_explicit_exclusion_does_not_expand_superseded_semantics(self):
        self.assertTrue(explicitly_excluded({'source_identity': {'excluded': True}}))
        self.assertTrue(excluded({'source_identity': {'excluded': True}}))
        self.assertFalse(explicitly_excluded({'source_identity': {'superseded_by': 7}}))
        self.assertTrue(excluded({'source_identity': {'superseded_by': 7}}))
        self.assertFalse(explicitly_excluded({'source_identity': {'excluded': False}}))
        self.assertFalse(explicitly_excluded({}))


@unittest.skipUnless(os.getenv('DATACOLLECT_MYSQL_TESTS') == '1' and
                     os.getenv('DATACOLLECT_DB_NAME') == 'datacollect_engine_test', 'Isolated MySQL only')
class SourceExclusionTests(unittest.TestCase):
    def setUp(self):
        self.admin = Store()
        self.addCleanup(self.admin.close)
        name = f'datacollect_exclusion_test_{time_ns()}'
        self.admin.execute(f'CREATE DATABASE {name} CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci')
        self.addCleanup(self.admin.execute, f'DROP DATABASE {name}')
        self.enterContext(patch.dict(os.environ, DATACOLLECT_DB_NAME=name, DATACOLLECT_GROUPED='0',
            DATACOLLECT_COLLECT_KIND='', DATACOLLECT_MERGED_BEFORE=CUTOFF))
        self.db = Store()
        self.addCleanup(self.db.close)
        self.db.init()

    def seed(self, name='org/blocked', prs=True):
        repo_id = 'R_' + name.split('/')[1]
        rows = [dict(candidate(name, independent_commit(name)), github_repo_id=repo_id)]
        if prs:
            rows.append(dict(candidate(name, number=1), github_repo_id=repo_id))
        ids = self.db.register_group(rows)
        source = self.db.items(ids)[0]['source_id']
        self.db._meta_set(source, 'pr_inventory', dict(merged_before=CUTOFF, cursor=None, direction='DESC'))
        self.db.execute("UPDATE data_candidate SET boundary_note=JSON_SET(COALESCE(boundary_note,JSON_OBJECT()),"
            "'$.inventory_merged_before',%s) WHERE source_id=%s AND kind='pr'", (CUTOFF, source))
        return source, ids

    def mark(self, source, **identity):
        current = self.meta(source).get('source_identity', {})
        self.db._meta_set(source, 'source_identity', current | identity)

    def meta(self, source):
        return json.loads(self.db.query('SELECT repo_meta FROM data_source_registry WHERE source_id=%s',
            (source,))[0]['repo_meta'] or '{}')

    def hints(self, source):
        return self.db.query('SELECT queue_state,queue_ready_at,pr_queue_at,repo_queue_at,pr_refill_at '
            'FROM data_source_registry WHERE source_id=%s', (source,))[0]

    def assert_idle(self, source):
        self.assertEqual(self.hints(source), dict(queue_state='idle',queue_ready_at=None,
            pr_queue_at=None,repo_queue_at=None,pr_refill_at=None))

    def stale_hints(self, source, mode):
        self.db.execute("UPDATE data_source_registry SET queue_state='active',queue_ready_at=NOW(6),"
            "pr_queue_at=NOW(6),repo_queue_at=NOW(6),pr_refill_at=NOW(6),"
            "repo_meta=JSON_SET(repo_meta,'$.queue_grouped',CAST(%s AS JSON)) WHERE source_id=%s",
            ('true' if mode else 'false', source))

    def test_regular_and_explicit_claims_block_both_lanes_in_both_modes(self):
        for mode in ('0', '1'):
            for kind in ('repo', 'pr'):
                with self.subTest(mode=mode, kind=kind):
                    source, ids = self.seed('org/blocked' + mode + kind)
                    self.mark(source, excluded=True, reason='confirmed_source_exclusion', evidence='retained')
                    with patch.dict(os.environ, DATACOLLECT_GROUPED=mode, DATACOLLECT_COLLECT_KIND=kind), \
                            patch.object(self.db, '_group_repo_selected', return_value=True):
                        self.stale_hints(source, mode == '1')
                        self.assertEqual(self.db.claim_batch(ids, 'explicit'), [])
                        self.assertEqual(self.db.claim_batch(None, 'regular'), [])
                        self.assertEqual(self.db.claim_batch(ids, 'local', local_only=True), [])
                    self.assertEqual([r['status'] for r in self.db.items(ids)], ['queued', 'queued'])
                    self.assertEqual(self.meta(source)['source_identity']['evidence'], 'retained')

    def test_unrelated_source_remains_collectable(self):
        blocked, _ = self.seed()
        allowed, ids = self.seed('org/allowed', prs=False)
        self.mark(blocked, excluded=True)
        with patch.dict(os.environ, DATACOLLECT_COLLECT_KIND='repo'):
            self.assertEqual([r['source_id'] for r in self.db.claim_batch(None, 'worker')], [allowed])
        self.assertEqual(self.db.items(ids)[0]['status'], 'working')

    def test_all_streams_and_legacy_queue_skip_stale_excluded_hints(self):
        source, _ = self.seed()
        self.mark(source, excluded=True)
        for mode in ('0', '1'):
            with self.subTest(mode=mode), patch.dict(os.environ, DATACOLLECT_GROUPED=mode):
                self.stale_hints(source, mode == '1')
                for lane, kind in (('repo_queue', 'repo'), ('pr_queue', 'pr'), ('pr_refill', 'pr')):
                    self.assertEqual(list(self.db._schedule_stream(lane, kind=kind)), [])
                self.assertEqual(list(self.db._ready_sources()), [])

    def test_refresh_and_mode_rebuild_keep_excluded_sources_idle(self):
        source, _ = self.seed()
        self.mark(source, excluded=True, evidence='retained')
        for mode in ('0', '1'):
            with self.subTest(mode=mode), patch.dict(os.environ, DATACOLLECT_GROUPED=mode):
                self.stale_hints(source, mode == '1')
                self.db._refresh_source(source, refresh_priority=False)
                self.assert_idle(source)
                self.stale_hints(source, mode == '1')
                self.db._recover_source_schedule()
                self.assert_idle(source)
                self.db.set_repo_facts(source, stars=1234, merged_prs=77, disk_kb=10)
                self.assert_idle(source)
                self.assertEqual(self.meta(source)['source_identity'], dict(excluded=True, evidence='retained'))

    def test_refill_claim_is_disabled_in_both_modes(self):
        source, ids = self.seed(prs=False)
        self.mark(source, excluded=True)
        for mode in ('0', '1'):
            with self.subTest(mode=mode), patch.dict(os.environ, DATACOLLECT_GROUPED=mode), \
                    patch.object(self.db, '_group_repo_selected', return_value=True):
                self.assertIsNone(self.db.claim_refill_source(source, 'refiller'))
                self.assertEqual(self.db.query('SELECT IS_USED_LOCK(%s) AS owner',
                    (self.db._refill_lock_name(source),))[0]['owner'], None)
        self.assertEqual(len(self.db.items(ids)), 1)

    def test_exclusion_after_refill_claim_prevents_page_and_cursor_commit(self):
        source, ids = self.seed(prs=False)
        state = self.db.claim_refill_source(source, 'refiller')
        self.assertIsNotNone(state)
        previous = self.meta(source)['pr_inventory']
        self.mark(source, excluded=True)
        with self.assertRaisesRegex(TaskOwnershipError, 'source_excluded'):
            self.db.commit_refill_page(source, 'refiller', None,
                [dict(candidate('org/blocked', number=2), github_repo_id='R_blocked')],
                'next', False, repo_id='R_blocked')
        self.assertEqual(self.meta(source)['pr_inventory'], previous)
        self.assertEqual([r['item_id'] for r in self.db.items()], ids)
        self.assertFalse(self.db.release_refill_source(source, 'refiller', error='source_excluded'))
        self.assertIsNone(self.db.query('SELECT IS_USED_LOCK(%s) AS owner',
            (self.db._refill_lock_name(source),))[0]['owner'])

    def test_registration_cannot_add_candidates_or_aliases_to_excluded_source(self):
        source, ids = self.seed()
        self.mark(source, excluded=True, evidence='retained')
        previous = self.meta(source)
        for row in (dict(candidate('org/blocked', number=2), github_repo_id='R_blocked'),
                    dict(candidate('org/renamed', number=3), github_repo_id='R_blocked')):
            with self.assertRaisesRegex(RefillUnavailable, 'source_excluded'):
                self.db.register(row)
        self.assertEqual(self.meta(source), previous)
        self.assertEqual([r['item_id'] for r in self.db.items()], ids)

    def test_exclusion_invalidates_existing_fetch_and_publish_ownership(self):
        source, ids = self.seed(prs=False)
        row = self.db.claim(ids, 'worker')
        self.assertIsNotNone(row)
        self.mark(source, excluded=True)
        for mode in ('0', '1'):
            with self.subTest(mode=mode), patch.dict(os.environ, DATACOLLECT_GROUPED=mode):
                for check in (self.db.check_fetch_owner, self.db.require_owner):
                    with self.assertRaisesRegex(TaskOwnershipError, 'source_excluded'):
                        check(row)
                self.db.conn.rollback()
        self.assertEqual(self.db.items(ids)[0]['status'], 'working')

    def test_group_reason_distinguishes_exclusion_from_supersession(self):
        source, _ = self.seed()
        self.mark(source, superseded_by=99)
        self.assertEqual(self.db.repo_group_state(source)['reason'], 'same_origin_superseded')
        self.mark(source, excluded=True)
        self.assertEqual(self.db.repo_group_state(source)['reason'], 'source_excluded')

    def test_explicitly_excluded_source_cannot_win_origin_election(self):
        blocked, _ = self.seed()
        allowed, _ = self.seed('org/allowed', prs=False)
        identity = dict(commit_sha='b' * 40, tree_sha='c' * 40, root_commit_sha=None)
        for source in (blocked, allowed):
            self.db._meta_set(source, 'source_identity', identity)
        self.db.set_repo_facts(blocked, stars=10000)
        self.db.set_repo_facts(allowed, stars=1)
        self.mark(blocked, excluded=True, evidence='retained')
        evidence = self.meta(blocked)['source_identity']
        with patch.dict(os.environ, DATACOLLECT_GROUPED='1'), \
                patch.object(self.db, '_group_repo_selected', return_value=True):
            self.assertEqual(self.db.elect_source_origin(blocked), allowed)
        self.assertEqual(self.meta(blocked)['source_identity'], evidence)
        self.assertIsNone(self.meta(allowed)['source_identity']['superseded_by'])
        self.assert_idle(blocked)

    def test_excluded_source_without_eligible_representative_returns_no_winner(self):
        source, _ = self.seed()
        self.mark(source, excluded=True)
        self.assertIsNone(self.db.elect_source_origin(source))
        self.db._meta_set(source, 'source_identity', dict(commit_sha='b' * 40,
            tree_sha='c' * 40, root_commit_sha=None, excluded=True))
        with patch.object(self.db, '_group_repo_selected', return_value=True):
            self.assertIsNone(self.db.elect_source_origin(source))

    def test_superseded_source_cannot_be_activated_by_nongrouped_diagnostics(self):
        source, ids = self.seed(prs=False)
        self.mark(source, superseded_by=99)
        self.db._refresh_source(source, refresh_priority=False)
        self.assert_idle(source)
        self.assertIsNone(self.db.claim(ids, 'diagnostic'))
        self.assertIsNone(self.db.claim_refill_source(source, 'diagnostic-refill'))

    def test_cost_recovery_does_not_reset_excluded_candidate(self):
        source, ids = self.seed(prs=False)
        self.db.execute("UPDATE data_candidate SET status='cost_deferred',reason_code='repo_estimate_deferred',"
            "reason='original cost evidence' WHERE item_id=%s", (ids[0],))
        self.mark(source, excluded=True)
        self.db.set_repo_facts(source, disk_kb=1)
        row = self.db.items(ids)[0]
        self.assertEqual(row['status'], 'cost_deferred')
        self.assertEqual(row['reason'], 'original cost evidence')
        self.db.restore_repo_cost(ids=ids)
        self.assertEqual(self.db.items(ids)[0]['status'], 'cost_deferred')


if __name__ == '__main__':
    unittest.main()
