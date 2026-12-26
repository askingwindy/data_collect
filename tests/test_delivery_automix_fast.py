"""Unit and real-MySQL concurrency tests for `delivery --auto-mix`."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from hashlib import sha1
import json
import os
import threading
import time
import unittest
from unittest.mock import Mock

from datacollect import delivery
from datacollect.github_native import candidate
from datacollect.pipeline import process
from datacollect.selection import record_quality
from datacollect.store import Store, WORK
from datacollect.text import CounterTokens
from tests.assembly_fixtures import material


def _register_lang_material(store, counter, project, path, body, rights=b'Fixture licence'):
    raw_bytes = body.encode('utf-8')
    blob = sha1(f'blob {len(raw_bytes)}\0'.encode() + raw_bytes).hexdigest()
    data = material(kind='repo', project=project.lower(), text=body)
    data['files'] = [dict(path=path, text=body, blob=blob, size=len(raw_bytes))]
    item_id = store.register(candidate(project, data['sha'], None))
    raw = json.dumps(data).encode()
    proof = dict(sha=data['sha'], license_path='LICENSE')
    process(store, store.claim([item_id], 'fixture'), counter, lambda db, row: (raw, rights, proof))
    store.execute("UPDATE data_text JOIN data_candidate USING(text_id) SET dedup_state='checked' WHERE item_id=%s",
                  (item_id,))
    record_quality(store, item_id, 'passed', 'independent-test-reviewer',
                   'Synthetic decision exercising concurrent auto-mix; no real quality acceptance', counter)
    return item_id


class AutoMixUnitTests(unittest.TestCase):
    def test_export_delivery_rejects_ids_and_auto_mix_together(self):
        store = Mock()
        store.work = WORK
        with self.assertRaisesRegex(ValueError, 'Cannot specify both ids and auto_mix'):
            delivery.export_delivery(store, 'batch-x', [1], None, 10, Mock(), auto_mix=10)

    def test_export_delivery_rejects_invalid_auto_mix_limit(self):
        store = Mock()
        store.work = WORK
        for bad in (0, -1, True, '10'):
            with self.assertRaisesRegex(ValueError, 'positive integer'):
                delivery.export_delivery(store, 'batch-x', None, None, 10, Mock(), auto_mix=bad)


@unittest.skipUnless(os.environ.get('DATACOLLECT_ENGINE_TESTS') == '1', 'Requires isolated engine test database')
class AutoMixConcurrencyTests(unittest.TestCase):
    def setUp(self):
        if os.environ.get('DATACOLLECT_DB_NAME') != 'datacollect_engine_test':
            self.fail('Only datacollect_engine_test is permitted for engine tests')
        self.db = Store()
        self.addCleanup(self.db.close)
        self.db.init()
        self.name = f'automix-{time.time_ns()}'
        self.counter = CounterTokens(WORK / 'models/qwen2.5.json')

    def test_concurrent_auto_mix_exports_disjoint_batches(self):
        # Ensure the test pool has clean unassigned rows so auto-mix picks from our 20 items.
        self.db.execute("UPDATE data_text SET batch_id=999999 WHERE batch_id IS NULL AND content_status='selected'")
        self.addCleanup(lambda: self.db.execute(
            "UPDATE data_text SET batch_id=NULL WHERE batch_id=999999"))

        items = []
        for idx in range(10):
            py_body = f'# {self.name} py {idx}\n' + ('alpha ' * 33000)
            go_body = f'// {self.name} go {idx}\npackage main\n' + ('beta ' * 33000)
            items.append(_register_lang_material(
                self.db, self.counter, f'fixtures/{self.name}-py-{idx}', 'main.py', py_body))
            items.append(_register_lang_material(
                self.db, self.counter, f'fixtures/{self.name}-go-{idx}', 'main.go', go_body))

        barrier = threading.Barrier(2)
        batch_a = f'{self.name}-a'
        batch_b = f'{self.name}-b'

        def run_worker(batch_name):
            with closing(Store()) as worker_store:
                worker_counter = CounterTokens(WORK / 'models/qwen2.5.json')
                barrier.wait(timeout=30)
                stats = delivery.export_delivery(
                    worker_store, batch_name, None, None, 5, worker_counter,
                    fast=True, auto_mix=10)
                verified = delivery.verify_delivery(
                    worker_store, batch_name, worker_counter, fast=True)
                return stats, verified

        with ThreadPoolExecutor(max_workers=2) as pool:
            fut_a = pool.submit(run_worker, batch_a)
            fut_b = pool.submit(run_worker, batch_b)
            stats_a, verified_a = fut_a.result()
            stats_b, verified_b = fut_b.result()

        self.assertEqual(stats_a['rows'], 10)
        self.assertEqual(stats_b['rows'], 10)
        self.assertEqual(verified_a['rows'], 10)
        self.assertEqual(verified_b['rows'], 10)
        self.assertTrue(stats_a['language_share']['passed'])
        self.assertTrue(stats_b['language_share']['passed'])
        self.assertTrue(verified_a['language_share']['passed'])
        self.assertTrue(verified_b['language_share']['passed'])

        row_a = delivery.batch_row(self.db, batch_a)
        row_b = delivery.batch_row(self.db, batch_b)
        ids_a = {m['item_id'] for m in delivery.mappings(self.db, row_a['batch_id'])}
        ids_b = {m['item_id'] for m in delivery.mappings(self.db, row_b['batch_id'])}
        self.assertEqual(len(ids_a), 10)
        self.assertEqual(len(ids_b), 10)
        self.assertFalse(ids_a & ids_b)
        self.assertEqual(ids_a | ids_b, set(items))


if __name__ == '__main__':
    unittest.main()
