"""Real MySQL, synthetic isolated P1/P2 regressions; never touches trial records."""
import json
import os
import time
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

from datacollect.delivery import batch_row, export_delivery, formal_sample, current_qualified, mappings, scan, verify_delivery
from datacollect.pipeline import process, write_once
from datacollect.selection import record_quality
from datacollect.store import Store, WORK
from datacollect.text import CounterTokens, clean, length_status


@unittest.skipUnless(os.environ.get('DATACOLLECT_ENGINE_TESTS') == '1', 'Requires isolated engine test database')
class EngineTests(unittest.TestCase):
    def setUp(self):
        if os.environ.get('DATACOLLECT_DB_NAME') != 'datacollect_engine_test':
            self.fail('Only datacollect_engine_test is permitted for engine tests')
        self.db = Store()
        self.addCleanup(self.db.close)
        self.db.init()
        self.name = f'case-{time.time_ns()}'
        self.folder = self.db.work / 'cases' / self.name
        self.counter = CounterTokens(WORK / 'models/qwen2.5.json')

    def fixture(self, number, word='alpha', short=False, body=None, queued=False):
        raw = (body if body is not None else f'# {self.name}\n' + (word + ' ') * (10 if short else 33000)).encode()
        item_id = self.db.register(dict(channel='Test', project=self.name, kind='code', native_key=f'{number}.py',
                                       url=f'https://example.invalid/{self.name}/{number}', rights_url='https://example.invalid/license',
                                       domain='Simulation', primary_language='Python', type='synthetic', expected_bytes=len(raw)), 'test')
        path = self.folder / f'{item_id}.txt'
        write_once(path, raw)
        self.assertEqual(clean(raw)[0].encode(), raw)
        if queued:
            self.db.execute('UPDATE data_candidate SET raw_location=%s WHERE item_id=%s', (str(path), item_id))
            return item_id
        row = self.db.claim([item_id], 'fixture')
        count = self.counter.count(raw.decode())
        self.db.finish(row, length_status(count), 'Synthetic engine fixture only',
                       raw_location=str(path), text_location=str(path), text_bytes=len(raw), line_breaks=raw.count(b'\n'),
                       token_count=count, boundary_note=json.dumps({'simulation': True}))
        return item_id

    def quality(self, item_id, decision='passed'):
        return record_quality(self.db, item_id, decision, 'independent-test-reviewer',
                              'Synthetic decision exercising flow; no real quality acceptance', self.counter)

    def test_rejected_representative_reselects_qualified_source(self):
        first, second = self.fixture(1), self.fixture(2)
        self.quality(first)
        self.quality(second)
        self.assertEqual(self.db.items([second])[0]['status'], 'duplicate')
        self.quality(first, 'rejected')
        self.assertEqual(self.db.items([second])[0]['status'], 'selected')
        self.assertEqual(self.db.items([first])[0]['status'], 'quality_rejected')
        self.assertEqual(self.db.query("SELECT COUNT(*) AS n FROM data_review WHERE item_id=%s AND check_name='independent_quality'", (first,))[0]['n'], 2)
        self.assertEqual(self.db.query("SELECT COUNT(*) AS n FROM data_selection WHERE item_id IN (%s,%s) AND status='selected'", (first, second))[0]['n'], 1)

    def test_short_and_unreviewed_never_selected(self):
        short, undecided = self.fixture(1, short=True), self.fixture(2)
        with self.assertRaises(ValueError):
            self.quality(short)
        with self.assertRaisesRegex(ValueError, 'No qualified'):
            export_delivery(self.db, self.name, [short, undecided], self.folder / 'delivery', 1, self.counter)
        self.assertFalse(self.db.query('SELECT * FROM output_delivery_sample WHERE item_id IN (%s,%s)', (short, undecided)))

    def test_synthetic_boundary_and_failed_cannot_pass_real_selection(self):
        item_id = self.fixture(1)
        before = self.db.query('SELECT COUNT(*) AS n FROM data_review WHERE item_id=%s', (item_id,))[0]['n']
        self.db.simulation = False
        with self.assertRaisesRegex(ValueError, 'Synthetic'):
            self.quality(item_id)
        self.db.simulation = True
        self.assertEqual(self.db.query('SELECT COUNT(*) AS n FROM data_review WHERE item_id=%s', (item_id,))[0]['n'], before)
        boundary = self.fixture(2, body='alpha ' * 32000)
        self.assertEqual(self.db.items([boundary])[0]['status'], 'boundary')
        with self.assertRaises(ValueError):
            self.quality(boundary)
        failed = self.fixture(3, 'delta')
        self.db.execute("UPDATE data_candidate SET status='failed',reason='Synthetic failure gate' WHERE item_id=%s", (failed,))
        with self.assertRaises(ValueError):
            self.quality(failed)

    def test_same_group_tokenization_runs_outside_mutual_exclusion(self):
        ids = [self.fixture(n, queued=True) for n in (1, 2)]
        claimed = [self.db.claim([item_id], f'parallel-count-{item_id}') for item_id in ids]
        barrier = threading.Barrier(2)
        real_counter = self.counter

        class ParallelCounter:
            def count(self, text):
                # If tokenization were still locked, the first worker could not meet the second.
                barrier.wait(timeout=5)
                return real_counter.count(text)

        def fetch(store, row):
            path = Path(row['raw_location'])
            return path.read_bytes(), path, {'simulation': True}

        def work(row):
            db = Store()
            try:
                process(db, row, ParallelCounter())
            finally:
                db.close()

        with patch('datacollect.pipeline.fetch', side_effect=fetch):
            with ThreadPoolExecutor(max_workers=2) as pool:
                list(pool.map(work, claimed))
        rows = self.db.items(ids)
        self.assertEqual(sorted(r['status'] for r in rows), ['duplicate', 'pending_review'])
        self.assertTrue(all(json.loads(r['processing_note'])['group_wait_s'] >= 0 for r in rows))

    def test_bad_scope_and_occupied_directory_leave_no_assignment(self):
        item_id = self.fixture(1)
        self.quality(item_id)
        folder = self.folder / 'occupied'
        folder.mkdir(parents=True)
        (folder / 'README.md').write_text('Existing internal evidence')
        with self.assertRaises(ValueError):
            export_delivery(self.db, self.name, [item_id], folder, 1, self.counter)
        with self.assertRaises(ValueError):
            export_delivery(self.db, self.name, [item_id, 999999999999], self.folder / 'fresh', 1, self.counter)
        self.assertFalse(self.db.query('SELECT * FROM output_delivery_sample WHERE item_id=%s', (item_id,)))

    def test_post_assignment_rejection_requires_correction_and_keeps_files(self):
        item_id = self.fixture(1)
        self.quality(item_id)
        folder = self.folder / 'delivery'
        export_delivery(self.db, self.name, [item_id], folder, 1, self.counter)
        path = folder / 'data/part-000001.jsonl'
        original = path.read_bytes()
        self.quality(item_id, 'rejected')
        self.assertEqual(batch_row(self.db, self.name)['status'], 'correction_required')
        with self.assertRaises(ValueError):
            verify_delivery(self.db, self.name, self.counter)
        with self.assertRaises(ValueError):
            export_delivery(self.db, self.name, [item_id], folder, 1, self.counter)
        self.assertEqual(path.read_bytes(), original)

    def test_concurrent_same_and_same_length_different_bodies(self):
        ids = [self.fixture(n, 'alpha' if n < 3 else 'bravo') for n in range(1, 5)]

        def review(item_id):
            db = Store()
            try:
                return record_quality(db, item_id, 'passed', 'concurrent-test-reviewer', 'Synthetic isolation check', self.counter)
            finally:
                db.close()
        with ThreadPoolExecutor(max_workers=4) as pool:
            list(pool.map(review, ids))
        self.assertEqual(sum(r['status'] == 'selected' for r in self.db.items(ids)), 2)
        self.assertEqual(len({r['text_bytes'] for r in self.db.items(ids)}), 1)

    def test_streaming_resume_repeat_and_cross_batch_assignments(self):
        ids = [self.fixture(n, word) for n, word in enumerate(['alpha', 'bravo', 'charlie'], 1)]
        undecided = self.fixture(4, 'delta')
        for item_id in ids:
            self.quality(item_id)
        directory = self.folder / 'delivery'

        def stop(part):
            if part == 1:
                raise RuntimeError('Simulated export process stopped after first published part')
        with self.assertRaises(RuntimeError):
            export_delivery(self.db, self.name, [undecided, *reversed(ids)], directory, 2, self.counter, after_part=stop)
        first = directory / 'data/part-000001.jsonl'
        first_bytes, first_time = first.read_bytes(), first.stat().st_mtime_ns
        (directory / 'data/part-000002.partial').write_text('unfinished partial')
        stats = export_delivery(self.db, self.name, [*ids, undecided], directory, 2, self.counter)
        self.assertEqual((stats['rows'], stats['parts'], stats['scope']), (3, 2, 'simulation'))
        self.assertEqual(first.read_bytes(), first_bytes)
        self.assertEqual(first.stat().st_mtime_ns, first_time)
        self.assertEqual(verify_delivery(self.db, self.name, self.counter), stats)
        self.assertEqual(export_delivery(self.db, self.name, [*ids, undecided], directory, 2, self.counter), stats)
        self.quality(undecided)
        other = export_delivery(self.db, self.name + '-next', [*ids, undecided], self.folder / 'next', 2, self.counter)
        self.assertEqual(other['rows'], 1)
        assigned = self.db.query('SELECT * FROM output_delivery_sample WHERE item_id IN (%s,%s,%s,%s)', [*ids, undecided])
        self.assertEqual(len(assigned), 4)
        self.assertEqual(batch_row(self.db, self.name)['external_status'], 'not_submitted')

    def test_readback_detects_missing_wrong_extra_and_changed_metadata(self):
        ids = [self.fixture(n, word) for n, word in enumerate(['alpha', 'bravo'], 1)]
        for item_id in ids:
            self.quality(item_id)
        directory = self.folder / 'delivery'
        export_delivery(self.db, self.name, ids, directory, 1, self.counter)
        first, second = [directory / 'data' / f'part-{n:06d}.jsonl' for n in (1, 2)]
        original = first.read_bytes()
        for content in (b'', second.read_bytes(), original + original):
            first.write_bytes(content)
            with self.assertRaises(ValueError):
                verify_delivery(self.db, self.name, self.counter)
        first.write_bytes(original)
        extra = directory / 'data/part-000003.jsonl'
        extra.write_bytes(original)
        with self.assertRaisesRegex(ValueError, 'extra delivery part'):
            verify_delivery(self.db, self.name, self.counter)
        extra.unlink()
        meta = directory / 'metadata.csv'
        original_meta = meta.read_bytes()
        meta.write_bytes(original_meta + b'bad,row\n')
        with self.assertRaisesRegex(ValueError, 'Metadata'):
            verify_delivery(self.db, self.name, self.counter)
        meta.write_bytes(original_meta)
        self.assertEqual(verify_delivery(self.db, self.name, self.counter)['rows'], 2)

    def test_readback_detects_registered_cross_part_and_cross_batch_same_body(self):
        for split_batches in (False, True):
            body = f'# {self.name}: split {split_batches}\n' + 'alpha ' * 33000
            ids = [self.fixture(n + (10 if split_batches else 20), body=body) for n in (1, 2)]
            # Deliberately inject an erroneous independent selection, bypassing the production arbiter.
            # Each corruption case has its own retained records; no previous assignment is deleted.
            for item_id in ids:
                review_id = self.db.execute("INSERT INTO data_review(item_id,check_name,result,reason) VALUES(%s,'independent_quality','passed','Synthetic corrupt selection test')", (item_id,))
                self.db.execute("INSERT INTO data_selection(item_id,review_id,status) VALUES(%s,%s,'selected')", (item_id, review_id))
                self.db.execute("UPDATE data_candidate SET status='selected' WHERE item_id=%s", (item_id,))
            names = [self.name + ('-cross' if split_batches else '-parts') + str(n) for n in range(2 if split_batches else 1)]
            batches = []
            for name in names:
                folder = self.folder / name
                batch_id = self.db.execute("INSERT INTO output_delivery_batch(name,directory,scope,rows_per_part,requested_ids) VALUES(%s,%s,'simulation',1,%s)",
                                           (name.encode(), str(folder).encode(), json.dumps(ids)))
                batches.append(batch_id)
            for n, item_id in enumerate(ids):
                batch_id = batches[n] if split_batches else batches[0]
                part = 1 if split_batches else n + 1
                q = self.db.query('SELECT review_id FROM data_selection WHERE item_id=%s', (item_id,))[0]['review_id']
                self.db.execute('INSERT INTO output_delivery_part(batch_id,part_no) VALUES(%s,%s)', (batch_id, part))
                self.db.execute('INSERT INTO output_delivery_sample(item_id,batch_id,review_id,part_no,line_no) VALUES(%s,%s,%s,%s,1)', (item_id, batch_id, q, part))
                batch = self.db.query('SELECT directory FROM output_delivery_batch WHERE batch_id=%s', (batch_id,))[0]
                write_once(Path(batch['directory']) / 'data' / f'part-{part:06d}.jsonl',
                           (json.dumps(formal_sample(current_qualified(self.db, self.db.query('SELECT * FROM output_delivery_sample WHERE item_id=%s', (item_id,))[0]))) + '\n').encode())
            with self.assertRaisesRegex(ValueError, 'Same full body'):
                scan(self.db, batch_row(self.db, names[0]), self.counter)


if __name__ == '__main__':
    unittest.main()
