"""Unit and real-MySQL concurrency tests for `delivery --auto-mix`."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from hashlib import sha1
import json
import os
import threading
import time
import unittest
from unittest.mock import Mock, patch

from datacollect import delivery
from datacollect.github_native import candidate
from datacollect.pipeline import process
from datacollect.selection import record_quality
from datacollect.store import Store, WORK
from datacollect.text import CounterTokens
from tests.assembly_fixtures import independent_commit, material


def _register_lang_material(store, counter, project, path, body, rights=b'Fixture licence'):
    raw_bytes = body.encode('utf-8')
    blob = sha1(f'blob {len(raw_bytes)}\0'.encode() + raw_bytes).hexdigest()
    data = material(kind='repo', project=project.lower(), text=body, sha=independent_commit(project))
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
        optimistic_lists = threading.Barrier(2)
        batch_a = f'{self.name}-a'
        batch_b = f'{self.name}-b'
        select = delivery.select_balanced_ids
        selections = []

        def overlapping_selection(store, *args, **kwargs):
            result = select(store, *args, **kwargs)
            selections.append(tuple(result))
            if not getattr(store, '_first_mix_list', False):
                store._first_mix_list = True
                optimistic_lists.wait(timeout=30)
            return result

        def run_worker(batch_name):
            with closing(Store()) as worker_store:
                worker_counter = CounterTokens(WORK / 'models/qwen2.5.json')
                query = worker_store.query
                worker_store._mix_lock_held = False
                def measured_query(sql, args=()):
                    result = query(sql, args)
                    if args and isinstance(args[0], str) and args[0].startswith('dc:automix:'):
                        if 'GET_LOCK' in sql and result[0]['acquired'] == 1:
                            worker_store._mix_lock_held = True
                        elif 'RELEASE_LOCK' in sql:
                            worker_store._mix_lock_held = False
                    return result
                def assert_no_locked_io(method):
                    def checked_io(*args, **kwargs):
                        self.assertFalse(worker_store._mix_lock_held, 'Object I/O inside auto-mix lock')
                        return method(*args, **kwargs)
                    return checked_io
                from contextlib import ExitStack
                with ExitStack() as patches:
                    patches.enter_context(patch.object(worker_store, 'query', side_effect=measured_query))
                    for method in ('read', 'exists', 'names', 'put', 'publish_file', 'local'):
                        patches.enter_context(patch.object(worker_store.objects, method,
                                                           side_effect=assert_no_locked_io(getattr(worker_store.objects, method))))
                    barrier.wait(timeout=30)
                    stats = delivery.export_delivery(
                        worker_store, batch_name, None, None, 5, worker_counter,
                        fast=True, auto_mix=10)
                    verified = delivery.verify_delivery(
                        worker_store, batch_name, worker_counter, fast=True)
                    # Same-batch continuation must use its frozen list even once
                    # every remaining pool item belongs to the other batch.
                    resumed = delivery.export_delivery(worker_store, batch_name, None, None, 5,
                                                       worker_counter, fast=True, auto_mix=10)
                    self.assertEqual(resumed['rows'], 10)
                    return stats, verified

        with patch.object(delivery, 'select_balanced_ids', side_effect=overlapping_selection):
            with ThreadPoolExecutor(max_workers=2) as pool:
                fut_a = pool.submit(run_worker, batch_a)
                fut_b = pool.submit(run_worker, batch_b)
                stats_a, verified_a = fut_a.result()
                stats_b, verified_b = fut_b.result()
        self.assertEqual(selections[0], selections[1])
        self.assertGreaterEqual(len(selections), 5)  # 2 first reads + conflict retry + 2 resumes.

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

    def test_failed_atomic_reservation_leaves_no_empty_batch_or_partial_assignment(self):
        self.db.execute("UPDATE data_text SET batch_id=999999 WHERE batch_id IS NULL AND content_status='selected'")
        self.addCleanup(lambda: self.db.execute("UPDATE data_text SET batch_id=NULL WHERE batch_id=999999"))
        items = []
        for idx, lang in enumerate(('py', 'go')):
            body = f'# {self.name} failure {idx}\n' + ('alpha ' if lang == 'py' else 'beta ') * 33000
            items.append(_register_lang_material(self.db, self.counter, f'fixtures/{self.name}-fail-{idx}',
                                                f'main.{lang}', body))
        with patch.object(self.db, 'executemany', side_effect=RuntimeError('injected allocation failure')):
            with self.assertRaisesRegex(RuntimeError, 'injected allocation failure'):
                delivery.export_delivery(self.db, self.name, None, None, 5, self.counter, auto_mix=2)
        self.assertEqual(self.db.query('SELECT batch_id FROM output_delivery_batch WHERE name=%s',
                                      (self.name.encode(),)), [])
        self.assertTrue(all(row['batch_id'] is None for row in self.db.items(items)))

    def test_atomic_reservation_rechecks_language_and_body_identity(self):
        self.db.execute("UPDATE data_text SET batch_id=999999 WHERE batch_id IS NULL AND content_status='selected'")
        self.addCleanup(lambda: self.db.execute("UPDATE data_text SET batch_id=NULL WHERE batch_id=999999"))
        items = []
        for idx, lang in enumerate(('py', 'go')):
            body = f'# {self.name} mutation {idx}\n' + ('alpha ' if lang == 'py' else 'beta ') * 33000
            items.append(_register_lang_material(self.db, self.counter, f'fixtures/{self.name}-mutate-{idx}',
                                                f'main.{lang}', body))
        query = self.db.query
        mutated = False
        def change_after_validation(sql, args=()):
            nonlocal mutated
            if 'GET_LOCK' in sql and args and str(args[0]).startswith('dc:automix:') and not mutated:
                mutated = True
                self.db.execute("UPDATE data_text SET primary_language='Python' WHERE winner_item_id=%s", (items[1],))
            return query(sql, args)
        with patch.object(self.db, 'query', side_effect=change_after_validation):
            with self.assertRaisesRegex(ValueError, 'metadata differs|at least 2 programming languages'):
                delivery.export_delivery(self.db, self.name, None, None, 5, self.counter, auto_mix=2)
        self.assertEqual(self.db.query('SELECT batch_id FROM output_delivery_batch WHERE name=%s',
                                      (self.name.encode(),)), [])
        self.assertTrue(all(row['batch_id'] is None for row in self.db.items(items)))

    def test_auto_mix_skips_bad_objects_and_other_frozen_planning_lists(self):
        self.db.execute("UPDATE data_text SET batch_id=999999 WHERE batch_id IS NULL AND content_status='selected'")
        self.addCleanup(lambda: self.db.execute("UPDATE data_text SET batch_id=NULL WHERE batch_id=999999"))
        items = []
        for idx, lang in enumerate(('py', 'go', 'py', 'go', 'py', 'go')):
            body = f'# {self.name} frozen {idx}\n' + ('alpha ' if lang == 'py' else 'beta ') * 33000
            items.append(_register_lang_material(self.db, self.counter, f'fixtures/{self.name}-frozen-{idx}',
                                                f'main.{lang}', body))
        frozen = self.name + '-held'
        self.db.execute('INSERT INTO output_delivery_batch(name,directory,scope,rows_per_part,requested_ids,status) '
                        "VALUES(%s,%s,'simulation',5,%s,'planning')",
                        (frozen.encode(), ('delivery/' + frozen).encode(), json.dumps(items[:2])))
        original = delivery.checked_source
        def bad_object(store, row, *args, **kwargs):
            if row['item_id'] == items[2]:
                raise ValueError('Injected damaged original')
            return original(store, row, *args, **kwargs)
        with patch.object(delivery, 'checked_source', side_effect=bad_object):
            stats = delivery.export_delivery(self.db, self.name, None, None, 5, self.counter, fast=True, auto_mix=2)
        assigned = {row['item_id'] for row in delivery.mappings(self.db, delivery.batch_row(self.db, self.name)['batch_id'])}
        self.assertEqual(stats['rows'], 2)
        self.assertFalse(assigned.intersection(items[:3]))
        self.assertEqual(json.loads(delivery.batch_row(self.db, frozen)['requested_ids']), items[:2])
        self.assertEqual(delivery.batch_row(self.db, frozen)['status'], 'planning')


if __name__ == '__main__':
    unittest.main()
