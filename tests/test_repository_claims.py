"""Repository leases across independent InnoDB sessions. No GitHub or OSS requests."""
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier
from time import time, time_ns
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



if __name__ == '__main__':
    unittest.main()
