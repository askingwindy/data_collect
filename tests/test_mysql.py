"""Opt-in real trial MySQL tests. Fixtures and outcomes are retained, never reset."""
import os
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

from datacollect.pipeline import process, run, write_once
from datacollect.store import Store
from datacollect.store import WORK


@unittest.skipUnless(os.environ.get('DATACOLLECT_MYSQL_TESTS') == '1', 'Set DATACOLLECT_MYSQL_TESTS=1 for trial database tests')
class MySQLTests(unittest.TestCase):
    def setUp(self):
        self.store = Store()
        self.project = f'trial-fixtures/task-{time.time_ns()}'

    def tearDown(self):
        self.store.close()

    def row(self, path='a.py'):
        return dict(channel='Test', project=self.project, kind='code', native_key=path,
                    url='https://example.invalid/not-fetched', rights_url='https://example.invalid/test',
                    domain='Test', primary_language='Python', type='fixture', expected_bytes='1')

    def test_register_case_sensitive_and_rerun(self):
        one = self.store.register(self.row(), 'test')
        self.assertEqual(one, self.store.register(self.row(), 'test'))
        two = self.store.register(self.row('A.py'), 'test')
        self.assertNotEqual(one, two)
        for item_id in (one, two):
            row = self.store.claim([item_id], 'test-register')
            self.store.finish(row, 'rejected', 'Test fixture, never collect or export')
        self.assertIsNone(self.store.claim([one, two], 'test-rerun'))
        self.assertEqual([r['attempts'] for r in self.store.items([one, two])], [1, 1])

    def test_concurrent_workers_claim_once(self):
        ids = [self.store.register(self.row(f'{n}.py'), 'test') for n in range(8)]

        def worker(number):
            store = Store()
            claimed = []
            try:
                while row := store.claim(ids, f'test-worker-{number}'):
                    claimed.append(row['item_id'])
                    store.finish(row, 'rejected', 'Concurrency fixture; no network, not delivery')
                return claimed
            finally:
                store.close()
        with ThreadPoolExecutor(max_workers=4) as pool:
            results = list(pool.map(worker, range(4)))
        claimed = [item_id for group in results for item_id in group]
        self.assertEqual(sorted(claimed), sorted(ids))
        self.assertEqual(len(set(claimed)), len(ids))
        self.assertTrue(all(r['attempts'] == 1 for r in self.store.items(ids)))

    def test_failure_retry_and_recovery_retain_attempts(self):
        item_id = self.store.register(self.row(), 'test')
        row = self.store.claim([item_id], 'test-first')
        self.store.finish(row, 'failed', 'Observed fixture transport failure')
        self.store.retry(item_id, 'Retry same fixture')
        row = self.store.claim([item_id], 'test-stopped')
        with self.assertRaises(ValueError):
            self.store.retry(item_id, 'Wrong owner', 'different-worker')
        self.store.retry(item_id, 'Confirmed test-stopped ended', 'test-stopped')
        row = self.store.claim([item_id], 'test-final')
        self.store.finish(row, 'rejected', 'Test fixture completed; not delivery')
        attempts = self.store.query('SELECT outcome,reason FROM data_collection_attempt WHERE item_id=%s ORDER BY attempt_id', (item_id,))
        self.assertEqual([a['outcome'] for a in attempts], ['failed', 'interrupted', 'rejected'])
        self.assertIn('transport failure', attempts[0]['reason'])
        self.assertEqual(self.store.items([item_id])[0]['attempts'], 3)

    def test_full_text_duplicate_and_equal_length_different_body(self):
        ids = [self.store.register(self.row(f'body-{n}.py'), 'test') for n in range(3)]
        # Real final-body token counts on a synthetic test-only object; never exported.
        from datacollect.text import CounterTokens
        counter = CounterTokens(WORK / 'models/qwen2.5.json')
        bodies = [b'word ' * 33000, b'word ' * 33000, b'code ' * 33000]
        for item_id, body in zip(ids, bodies):
            row = self.store.claim([item_id], 'test-body')
            path = self.store.work / 'tests' / f'{item_id}.raw'
            write_once(path, body)
            with patch('datacollect.pipeline.fetch', return_value=(body, path, {'fixture': True})):
                process(self.store, row, counter)
        rows = self.store.items(ids)
        self.assertEqual([r['status'] for r in rows], ['pending_review', 'duplicate', 'pending_review'])
        self.assertEqual(rows[1]['duplicate_of'], ids[0])
        self.assertEqual(rows[0]['text_bytes'], rows[2]['text_bytes'])
        self.assertEqual(rows[0]['line_breaks'], rows[2]['line_breaks'])
        # Fixtures stay visible in the trial ledger but cannot enter an internal preview.
        for item_id in ids:
            self.store.execute("UPDATE data_candidate SET status='rejected',reason='Synthetic test fixture; never export' WHERE item_id=%s", (item_id,))
            self.store.event(item_id, 'fixture', 'rejected', 'Synthetic fixture retained, not real supply')

    def test_one_failure_continues_other_objects(self):
        ids = [self.store.register(self.row(f'failure-{n}.py'), 'test') for n in range(2)]

        def processing(store, row, counter):
            if row['item_id'] == ids[0]:
                raise ValueError('Simulated per-object download failure')
            store.finish(row, 'rejected', 'Test-only later independent object processed')

        with patch('datacollect.pipeline.process', side_effect=processing):
            results = run(self.store, ids, 'test-isolation', None)
        self.assertEqual([r['status'] for r in results], ['failed', 'rejected'])


if __name__ == '__main__':
    unittest.main()
