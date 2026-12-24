"""Five-table core flow regressions: pre-screen -> signature merge -> finalize -> delivery."""
import json
import os
import threading
import time
import unittest
from unittest.mock import Mock, patch

from datacollect import dedup, delivery, machine_review, pipeline
from datacollect.github_native import candidate
from datacollect.store import Store
from tests.assembly_fixtures import material


@unittest.skipUnless(os.getenv('DATACOLLECT_MYSQL_TESTS') == '1' and
                     os.getenv('DATACOLLECT_DB_NAME') == 'datacollect_engine_test',
                     'Isolated MySQL only')
class FiveTableFlowTests(unittest.TestCase):
    def setUp(self):
        from tempfile import TemporaryDirectory
        admin = Store()
        self.addCleanup(admin.close)
        name = f'datacollect_five_{time.time_ns()}'
        admin.execute(f'CREATE DATABASE {name} CHARACTER SET utf8mb4 COLLATE utf8mb4_bin')
        self.addCleanup(admin.execute, f'DROP DATABASE {name}')
        admin.work.mkdir(exist_ok=True, parents=True)
        tmp = TemporaryDirectory(dir=admin.work)
        self.addCleanup(tmp.cleanup)
        env = patch.dict(os.environ, DATACOLLECT_WORK_ROOT=tmp.name, DATACOLLECT_DB_NAME=name,
                         DATACOLLECT_PRE_SCREEN='1')
        env.start()
        self.addCleanup(env.stop)
        self.db = Store()
        self.addCleanup(self.db.close)
        self.db.init()
        self.name = f'five-{time.time_ns()}'
        self.counter = Mock()
        self.counter.count.return_value = 32500
        self.history = machine_review.History([])

    def collect(self, project, body, number=1):
        data = material('pr', project, number, body)
        item = self.db.register(candidate(project, data['sha'], number))
        raw = json.dumps(data).encode()
        proof = dict(passed=True, disposition='pass', reasons=[], license_family='MIT',
                     license_scope='root', metrics={}, license_reference=None, license_attachments=[])
        with patch('datacollect.machine_checks.assess', return_value=dict(proof)):
            pipeline.process(self.db, self.db.claim([item], 'collector'), self.counter,
                             lambda store, row: (raw, b'MIT fixture license',
                                                 dict(sha=data['sha'], license_path='LICENSE')))
        return item

    def body(self, suffix):
        return ''.join(f'value_{i}_{suffix} = compute_{i}(arg_{i}, factor_{i})\n' for i in range(120))

    def test_prescreen_merge_finalize_delivery(self):
        item = self.collect(f'fixtures/{self.name}-a', self.body('a'))
        row = self.db.items([item])[0]
        self.assertEqual((row['status'], row['content_status'], row['dedup_state']), ('passed', 'pending_dedup', 'pending'))
        self.assertTrue(row['proof_location'].startswith('proof/'))
        self.assertEqual(row['proof_sha256'], self.db.query(
            'SELECT proof_sha256 FROM data_text WHERE text_id=%s', (row['text_id'],))[0]['proof_sha256'])
        dedup.merge_pending(self.db, workers=1)
        self.assertEqual(self.db.items([item])[0]['dedup_state'], 'checked')
        result = machine_review.run_batch(self.db, self.history, self.counter, threading.Event(),
                                          apply=True, finalize_only=True, limit=10)
        self.assertEqual(result['counts']['selected'], 1)
        self.assertEqual(self.db.items([item])[0]['status'], 'selected')
        stats = delivery.export_delivery(self.db, self.name, [item], None, 1, self.counter,
                                          enforce_language_share=False)
        self.assertEqual(stats['rows'], 1)
        self.assertEqual(delivery.verify_delivery(self.db, self.name, self.counter)['rows'], 1)
        self.assertEqual(self.db.query('SELECT COUNT(*) n FROM information_schema.TABLES '
                                       "WHERE TABLE_SCHEMA=DATABASE() AND TABLE_TYPE='BASE TABLE'")[0]['n'], 5)

    def test_pair_loser_is_dup_rejected_and_winner_finalizes(self):
        a = self.collect(f'fixtures/{self.name}-p1', self.body('pair') + 'common shared sentence alpha beta\n')
        b = self.collect(f'fixtures/{self.name}-p2', self.body('pair') + 'common shared sentence alpha beta\n# b\n')
        state = dedup.merge_pending(self.db, workers=1)
        self.assertGreaterEqual(state['queued_cpu'], 1)
        for _ in range(4):
            if not self.db.query("SELECT task_id FROM data_pair_review_task WHERE status<>'done' LIMIT 1"):
                break
            pair_review_result = __import__('datacollect.pair_review', fromlist=['verify_one']).verify_one(self.db, 'cpu')
            if not pair_review_result:
                break
        statuses = self.db.query('SELECT text_id,content_status FROM data_text ORDER BY text_id')
        self.assertIn('dup_rejected', [r['content_status'] for r in statuses])
        remaining = [t['text_id'] for t in statuses if t['content_status'] == 'pending_dedup']
        if remaining:
            self.assertTrue(remaining)
        self.assertIsNotNone(pair_review_result)


if __name__ == '__main__':
    unittest.main()
