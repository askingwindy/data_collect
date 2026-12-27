"""Repository leases across independent InnoDB sessions. No GitHub or OSS requests."""
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier
from time import time, time_ns
from hashlib import sha256
import unittest
from unittest.mock import patch

from datacollect import github_native as gh
from datacollect.github_native import candidate
from datacollect.pipeline import manifest
from datacollect.store import Store, TABLES, TaskOwnershipError
from scripts import discover_github


@unittest.skipUnless(os.getenv('DATACOLLECT_MYSQL_TESTS') == '1' and
                     os.getenv('DATACOLLECT_DB_NAME') == 'datacollect_engine_test', 'Isolated MySQL only')
class RepositoryClaimTests(unittest.TestCase):
    def setUp(self):
        admin = Store()
        self.addCleanup(admin.close)
        name = f'datacollect_claim_test_{time_ns()}'
        admin.execute(f'CREATE DATABASE {name} CHARACTER SET utf8mb4 COLLATE utf8mb4_bin')
        self.addCleanup(admin.execute, f'DROP DATABASE {name}')
        self.enterContext(patch.dict(os.environ, DATACOLLECT_DB_NAME=name))
        self.a, self.b = self.connect('machine-a'), self.connect('machine-b')
        self.a.init()

    def connect(self, node):
        shard = '1' if node == 'machine-a' else '2'
        with patch.dict(os.environ, DATACOLLECT_NODE_ID=node, DATACOLLECT_SHARD_ID=shard):
            db = Store()
        self.addCleanup(db.close)
        return db

    def prs(self, project='org/one', count=3):
        return self.a.register_group([candidate(project, number=n + 1) for n in range(count)])

    def test_batch_failures_keep_independent_delays_and_upgrade_review_index(self):
        ids = [self.a.register(candidate('fixture/retry', number=n)) for n in (1, 2, 3)]
        rows = self.a.claim_batch(ids, 'fixture', pr_limit=3)
        self.assertEqual(len(rows), 3)
        self.a.fail_downloads(rows, 'synthetic connection failure', dict(zip(ids, (10, 60, None))))
        delayed = self.a.query('SELECT item_id,status,TIMESTAMPDIFF(SECOND,NOW(6),next_run_at) AS delay '
                               'FROM data_candidate WHERE item_id IN %s ORDER BY item_id', (ids,))
        self.assertEqual([r['status'] for r in delayed], ['queued', 'queued', 'failed'])
        self.assertTrue(8 <= delayed[0]['delay'] <= 10)
        self.assertTrue(58 <= delayed[1]['delay'] <= 60)

    def test_static_shards_separate_sources_and_workers_share_one_shard(self):
        one = self.a.register(candidate('org/shard-one', 'a' * 40), shard_ids=(1,))
        two = self.a.register(candidate('org/shard-two', 'b' * 40), shard_ids=(2,))
        ids = [one, two]
        rows = self.a.query('SELECT c.item_id,s.shard_id FROM data_candidate c JOIN data_source_registry s '
                            'USING(source_id) WHERE c.item_id IN %s ORDER BY c.item_id', (ids,))
        self.assertEqual([r['shard_id'] for r in rows], [1, 2])
        first = self.a.claim_batch(None, 'a')
        self.assertEqual([r['item_id'] for r in first], [ids[0]])
        second = self.b.claim_batch(None, 'b')
        self.assertEqual([r['item_id'] for r in second], [ids[1]])
        self.a.finish(first[0], 'rejected', 'fixture')
        self.b.finish(second[0], 'rejected', 'fixture')

    def test_working_is_strictly_exclusive_until_explicit_recovery(self):
        item = self.prs(count=1)[0]
        old = self.a.claim([item], 'worker')
        self.assertIsNone(old['lease_until'])
        self.assertEqual(self.a.query('SELECT queue_state FROM data_source_registry WHERE source_id=%s',
                                      (old['source_id'],))[0]['queue_state'], 'idle')
        # Past lease_until must NOT trigger auto-reclaim or invalidate the active owner.
        self.a.execute('UPDATE data_candidate SET lease_until=NOW(6)-INTERVAL 1 SECOND WHERE item_id=%s', (item,))
        self.assertIsNone(self.a.claim([item], 'other'))
        self.assertEqual(self.a.claim_batch(None, 'other'), [])
        self.a.check_fetch_owner(old)
        # Explicit operator recovery re-queues the stopped attempt; old attempt is then blocked.
        self.a.retry(item, 'confirmed stopped', worker='worker', attempt=old['attempts'])
        self.assertEqual(self.a.query('SELECT queue_state FROM data_source_registry WHERE source_id=%s',
                                      (old['source_id'],))[0]['queue_state'], 'active')
        fresh = self.a.claim([item], 'worker')
        self.assertEqual(fresh['attempts'], 2)
        with self.assertRaises(TaskOwnershipError):
            self.a.finish(old, 'rejected', 'late')
        with self.assertRaises(TaskOwnershipError):
            self.a.check_fetch_owner(old)
        self.a.finish(fresh, 'rejected', 'done')
        self.assertEqual(self.a.items([item])[0]['status'], 'rejected')
        self.assertEqual(self.a.query('SELECT queue_state FROM data_source_registry WHERE source_id=%s',
                                      (fresh['source_id'],))[0]['queue_state'], 'idle')

    def test_peer_fetch_defers_same_repo_until_other_repo_is_claimed(self):
        one, two = self.prs(count=2)
        other = self.a.register(candidate('org/other-ready', number=1))
        owner = self.a.claim([one], 'downloading')
        peer = self.b.claim_batch([one, two, other], 'peer')
        self.assertEqual([r['item_id'] for r in peer], [other])
        untouched = self.a.items([two])[0]
        self.assertEqual((untouched['status'], untouched['attempts']), ('queued', 0))
        self.a.check_fetch_owner(owner)
        self.b.finish(peer[0], 'rejected', 'fixture')
        # Exhausting other sources still leaves independent queued peers eligible.
        remaining = self.b.claim_batch([one, two, other], 'peer')
        self.assertEqual([r['item_id'] for r in remaining], [two])

    def test_stopped_working_does_not_freeze_remaining_repository_candidates(self):
        one, two = self.prs(count=2)
        owner = self.a.claim([one], 'stopped')
        self.a.execute('UPDATE data_candidate SET lease_until=NOW(6)-INTERVAL 1 DAY WHERE item_id=%s', (one,))
        claimed = self.b.claim_batch([one, two], 'peer')
        self.assertEqual([r['item_id'] for r in claimed], [two])
        self.a.check_fetch_owner(owner)
        old = self.a.items([one])[0]
        self.assertEqual((old['status'], old['worker'], old['attempts']), ('working', 'stopped', 1))

    def test_already_retained_work_does_not_defer_other_repository_candidates(self):
        one, two = self.prs(count=2)
        other = self.a.register(candidate('org/other-ready', number=1))
        self.a.claim([one], 'cleaning')
        self.a.execute('UPDATE data_candidate SET raw_location=%s WHERE item_id=%s', ('raw/1/1.bin', one))
        claimed = self.b.claim_batch([one, two, other], 'peer')
        self.assertEqual([r['item_id'] for r in claimed], [two])

    def test_pr_only_claim_does_not_clear_or_consume_repo_queue(self):
        repo = self.a.register(candidate('org/lane', 'a' * 40))
        prs = self.prs('org/lane', count=2)
        with patch.dict(os.environ, DATACOLLECT_COLLECT_KIND='pr'):
            claimed = self.a.claim_batch(None, 'pr-worker', pr_limit=10)
            self.assertEqual([r['item_id'] for r in claimed], prs)
            for row in claimed:
                self.a.finish(row, 'rejected', 'fixture')
            self.assertEqual(self.a.claim_batch(None, 'pr-worker'), [])
            self.assertIsNone(self.a.queued_delay([repo, *prs]))
        retained = self.a.items([repo])[0]
        self.assertEqual((retained['status'], retained['attempts']), ('queued', 0))
        self.assertEqual(self.a.query('SELECT queue_state FROM data_source_registry WHERE source_id=%s',
                                      (retained['source_id'],))[0]['queue_state'], 'active')
        with patch.dict(os.environ, DATACOLLECT_COLLECT_KIND='repo'):
            self.assertEqual([r['item_id'] for r in self.a.claim_batch(None, 'repo-worker')], [repo])

    def test_repo_only_explicit_claim_preserves_prs_and_ignores_their_waits(self):
        prs = self.prs('org/lane', count=2)
        repo = self.a.register(candidate('org/lane', 'a' * 40))
        with patch.dict(os.environ, DATACOLLECT_COLLECT_KIND='repo'):
            claimed = self.a.claim_batch([*prs, repo], 'repo-worker', pr_limit=10)
            self.assertEqual([r['item_id'] for r in claimed], [repo])
            self.a.finish(claimed[0], 'rejected', 'fixture')
            self.assertIsNone(self.a.queued_delay([*prs, repo]))
            self.assertEqual(self.a.claim_batch([*prs, repo], 'repo-worker'), [])
        self.assertTrue(all(r['status'] == 'queued' and r['attempts'] == 0 for r in self.a.items(prs)))

    def test_same_source_continuation_uses_independent_passed_text_and_yields(self):
        ids = self.prs('org/one', count=30) + self.prs('org/two', count=20)
        sources = []
        with patch.dict(os.environ, DATACOLLECT_SOURCE_CONTINUE='20', DATACOLLECT_COLLECT_KIND='pr'):
            for _ in range(3):
                rows = self.a.claim_batch(ids, 'worker', pr_limit=10)
                self.assertEqual(len(rows), 10)
                sources.append(rows[0]['source_id'])
                for row in rows:
                    digest = sha256(str(row['item_id']).encode()).digest()
                    plan = dict(text_sha256=digest, text_location='text/' + digest.hex() + '.txt',
                                text_bytes=100000, line_breaks=100, token_count=32000)
                    self.a.finish(row, 'passed', 'synthetic scheduling fixture', plan=plan,
                                  primary_language='Python', domain='Software Engineering')
        self.assertEqual(sources[0], sources[1])
        self.assertNotEqual(sources[1], sources[2])

    def test_source_rank_requires_current_checked_winner_and_internal_package(self):
        verified = self.a.execute(
            'INSERT INTO output_delivery_batch(name,directory,scope,status) '
            "VALUES('rank-verified','fixture/rank-verified','fixture','internal_verified')")
        planning = self.a.execute(
            'INSERT INTO output_delivery_batch(name,directory,scope,status) '
            "VALUES('rank-planning','fixture/rank-planning','fixture','planning')")
        # Machine passes, dedup-in-progress, nonwinners and unfinished output
        # are independent negative controls, even when other columns look ready.
        cases = [
            ('passed', 'pending_dedup', 'pending', None, False),
            ('selected', 'eligible', 'checked', verified, False),
            ('selected', 'selected', 'checked', planning, False),
            ('duplicate', 'selected', 'checked', verified, False),
            ('selected', 'selected', 'pending', verified, False),
            ('selected', 'selected', 'checked', verified, True),
            ('selected', 'selected', 'checked', verified, False),
        ]
        sources = []
        for index, (status, content, dedup, batch, stale_binding) in enumerate(cases):
            item = self.prs(f'fixture/rank-{index}', count=1)[0]
            row = self.a.claim([item], 'fixture')
            sources.append(row['source_id'])
            digest = sha256(str(item).encode()).digest()
            self.a.finish(row, 'passed', 'synthetic scheduling fixture', plan=dict(
                text_sha256=digest, text_location='text/' + digest.hex() + '.txt',
                text_bytes=100000, line_breaks=100, token_count=32000),
                primary_language='Python', domain='Software Engineering')
            text_id = self.a.items([item])[0]['text_id']
            self.a.execute('UPDATE data_candidate SET status=%s WHERE item_id=%s', (status, item))
            self.a.execute('UPDATE data_text SET content_status=%s,dedup_state=%s,batch_id=%s '
                           'WHERE text_id=%s', (content, dedup, batch, text_id))
            if stale_binding:
                self.a.execute('UPDATE data_candidate SET text_id=NULL WHERE item_id=%s', (item,))
        self.assertEqual(self.a._productive_sources(sources), {sources[-1]})
        # A final text cannot lend its winner evidence to another source/kind.
        self.a.execute("UPDATE data_candidate SET kind='repo' WHERE source_id=%s", (sources[-1],))
        self.assertEqual(self.a._productive_sources(sources), set())

    def test_completed_file_concentration_rotates_without_changing_status(self):
        ids = self.prs('org/repeated-files', count=30) + self.prs('org/other-files', count=10)
        with patch.dict(os.environ, DATACOLLECT_SOURCE_CONTINUE='100', DATACOLLECT_COLLECT_KIND='pr'):
            sources = []
            for _ in range(2):
                rows = self.a.claim_batch(ids, 'worker', pr_limit=10)
                sources.append(rows[0]['source_id'])
                for row in rows:
                    digest = sha256(str(row['item_id']).encode()).digest()
                    plan = dict(text_sha256=digest, text_location='text/' + digest.hex() + '.txt',
                                text_bytes=100000, line_breaks=100, token_count=32000)
                    note = json.dumps({'assembly': {'parts': [
                        {'role': 'post-file', 'path': 'shared.py'}]}})
                    self.a.finish(row, 'passed', 'synthetic scheduling fixture', plan=plan,
                                  primary_language='Python', domain='Software Engineering', processing_note=note)
            third = self.a.claim_batch(ids, 'worker', pr_limit=10)
        self.assertEqual(sources[0], sources[1])
        self.assertNotEqual(third[0]['source_id'], sources[1])
        self.assertEqual(len(third), 10)
        self.assertTrue(all(r['status'] == 'passed' for r in self.a.items(ids[:20])))
        self.assertTrue(all(r['status'] == 'queued' for r in self.a.items(ids[20:30])))

    def test_twenty_legacy_trials_do_not_replace_five_native_pages_or_drop_candidates(self):
        ids = self.prs('org/zero-length', count=25)
        other = self.prs('org/other-source', count=1)[0]
        sid = self.a.items([ids[0]])[0]['source_id']
        short = json.dumps({'screened_out': {'token_count': 31999}})
        with patch.dict(os.environ, DATACOLLECT_SOURCE_YIELD_FEEDBACK='1', DATACOLLECT_COLLECT_KIND='pr'):
            self.a.execute("UPDATE data_candidate SET status='rejected',processing_note=%s WHERE item_id IN %s",
                           (short, tuple(ids[:19])))
            self.assertEqual(self.a._source_pr_yield(sid), (19, 0))
            self.a._refresh_source(sid)
            ready = self.a.query('SELECT queue_ready_at<=NOW(6) AS due FROM data_source_registry WHERE source_id=%s', (sid,))[0]
            self.assertTrue(ready['due'])
            self.a.execute("UPDATE data_candidate SET status='rejected',processing_note=%s WHERE item_id=%s", (short, ids[19]))
            self.a._refresh_source(sid)
            self.assertEqual(self.a._source_pr_yield(sid), (20, 0))
            ready = self.a.query('SELECT queue_ready_at<=NOW(6) AS due FROM data_source_registry WHERE source_id=%s', (sid,))[0]
            self.assertTrue(ready['due'])
            self.assertTrue(all(row['status'] == 'queued' for row in self.a.items(ids[20:])))
            resumed = self.a.claim_batch(None, 'worker')[0]
            self.assertEqual(resumed['item_id'], ids[20])
            self.a.finish(resumed, 'rejected', 'long but failed machine screen',
                          processing_note=json.dumps({'screened_out': {'token_count': 32000}}))
            self.assertEqual(self.a._source_pr_yield(sid), (20, 1))
            next_row = self.a.claim_batch(None, 'worker')[0]
            self.assertEqual(next_row['item_id'], ids[21])
            self.a.finish(next_row, 'rejected', 'fixture')
            for expected in ids[22:]:
                row = self.a.claim_batch(None, 'worker')[0]
                self.assertEqual(row['item_id'], expected)
                self.a.finish(row, 'rejected', 'fixture')
            self.assertEqual(self.a.claim_batch(None, 'worker')[0]['item_id'], other)
            meta = json.loads(self.a.query('SELECT repo_meta FROM data_source_registry WHERE source_id=%s',
                                          (sid,))[0]['repo_meta'])
            self.assertEqual(meta['pr_schedule']['pages'], 1)
            self.assertEqual(meta['pr_schedule']['state'], 'validation')

    def test_explicit_zero_yield_hundred_is_not_delayed_by_source_feedback(self):
        ids = self.prs('org/zero-yield', count=100)
        sizes = []
        with patch.dict(os.environ, DATACOLLECT_SOURCE_CONTINUE='100', DATACOLLECT_COLLECT_KIND='pr',
                        DATACOLLECT_SOURCE_YIELD_FEEDBACK='1'):
            while rows := self.a.claim_batch(ids, 'worker', pr_limit=10):
                sizes.append(len(rows))
                for row in rows:
                    self.a.finish(row, 'rejected', 'fixture')
            self.assertEqual(sizes, [10] * 10)
            self.assertIsNone(self.a.queued_delay(ids))
        self.assertTrue(all(r['status'] == 'rejected' and r['attempts'] == 1 for r in self.a.items(ids)))



if __name__ == '__main__':
    unittest.main()
