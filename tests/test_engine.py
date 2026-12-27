"""Real MySQL, synthetic isolated P1/P2 regressions; never touches trial records."""
import json
import os
import time
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

from datacollect.delivery import batch_row, export_delivery, verify_delivery
from datacollect.pipeline import process, write_once
from tests.release_fixtures import register_material
from tests.assembly_fixtures import independent_commit, material
from datacollect.github_native import candidate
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
        project = 'fixtures/' + self.name + '-' + str(number)
        if queued:
            data = material(project=project, text=raw.decode(), sha=independent_commit(project))
            item_id = self.db.register(candidate(project, data['sha']))
            write_once(self.folder / f'{item_id}.txt', json.dumps(data).encode())
            return item_id
        return register_material(self.db, self.counter, project, raw.decode())

    def quality(self, item_id, decision='passed'):
        return record_quality(self.db, item_id, decision, 'independent-test-reviewer',
                              'Synthetic decision exercising flow; no real quality acceptance', self.counter)

    def test_short_and_unreviewed_never_selected(self):
        short, undecided = self.fixture(1, short=True), self.fixture(2)
        with self.assertRaises(ValueError):
            self.quality(short)
        with self.assertRaisesRegex(ValueError, 'No qualified'):
            export_delivery(self.db, self.name, [short, undecided], self.db.work / 'delivery' / self.name, 1, self.counter, enforce_language_share=False)
        self.assertFalse(self.db.query('SELECT t.text_id FROM data_candidate c JOIN data_text t USING(text_id) WHERE c.item_id IN (%s,%s) AND t.batch_id IS NOT NULL', (short, undecided)))

    def test_threshold_and_failed_record(self):
        boundary = self.fixture(2, body='alpha ' * 32000)
        self.assertEqual(self.db.items([boundary])[0]['status'], 'pending_review')
        self.quality(boundary)
        failed = self.fixture(3, 'delta')
        self.db.execute("UPDATE data_candidate SET status='failed',reason='Synthetic failure gate' WHERE item_id=%s", (failed,))
        with self.assertRaises(ValueError):
            self.quality(failed)

    def test_parallel_tokenization_runs_outside_mutual_exclusion(self):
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
            path = self.folder / f'{row["item_id"]}.txt'
            return path.read_bytes(), b'Licence', dict(sha=independent_commit(row['project']), license_path='LICENSE')

        def work(row):
            db = Store()
            try:
                process(db, row, ParallelCounter())
            finally:
                db.close()

        with patch('datacollect.pipeline.fetch', side_effect=fetch), \
                patch.dict('os.environ', DATACOLLECT_PRE_SCREEN='0'):
            with ThreadPoolExecutor(max_workers=2) as pool:
                list(pool.map(work, claimed))
        rows = self.db.items(ids)
        self.assertEqual(sorted(r['status'] for r in rows), ['pending_review'] * 2)
        self.assertNotEqual(rows[0]['text_id'], rows[1]['text_id'])
        self.assertEqual(len(self.db.query('SELECT sig_blob FROM data_text WHERE text_id=%s AND sig_blob IS NOT NULL', (rows[0]['text_id'],))), 1)

    def test_bad_scope_and_occupied_directory_leave_no_assignment(self):
        item_id = self.fixture(1)
        self.quality(item_id)
        folder = self.folder / 'occupied'
        folder.mkdir(parents=True)
        (folder / 'README.md').write_text('Existing internal evidence')
        with self.assertRaises(ValueError):
            export_delivery(self.db, self.name, [item_id], folder, 1, self.counter, enforce_language_share=False)
        with self.assertRaises(ValueError):
            export_delivery(self.db, self.name, [item_id, 999999999999], self.folder / 'fresh', 1, self.counter, enforce_language_share=False)
        self.assertFalse(self.db.query('SELECT t.text_id FROM data_candidate c JOIN data_text t USING(text_id) WHERE c.item_id=%s AND t.batch_id IS NOT NULL', (item_id,)))

    def test_post_assignment_rejection_requires_correction_and_keeps_files(self):
        item_id = self.fixture(1)
        self.quality(item_id)
        folder = self.db.work / 'delivery' / self.name
        export_delivery(self.db, self.name, [item_id], folder, 1, self.counter, enforce_language_share=False)
        path = folder / 'part-000001.jsonl'
        original = path.read_bytes()
        self.quality(item_id, 'rejected')
        self.assertEqual(batch_row(self.db, self.name)['status'], 'correction_required')
        with self.assertRaises(ValueError):
            verify_delivery(self.db, self.name, self.counter)
        with self.assertRaises(ValueError):
            export_delivery(self.db, self.name, [item_id], folder, 1, self.counter, enforce_language_share=False)
        self.assertEqual(path.read_bytes(), original)

    def test_concurrent_different_repos_with_same_file_content(self):
        ids = [self.fixture(n, 'alpha' if n < 3 else 'bravo') for n in range(1, 5)]

        def review(item_id):
            db = Store()
            try:
                return record_quality(db, item_id, 'passed', 'concurrent-test-reviewer', 'Synthetic isolation check', self.counter)
            finally:
                db.close()
        with ThreadPoolExecutor(max_workers=4) as pool:
            list(pool.map(review, ids))
        self.assertEqual(sum(r['status'] == 'selected' for r in self.db.items(ids)), 4)
        self.assertEqual(len({r['text_bytes'] for r in self.db.items(ids)}), 1)

    def test_streaming_resume_repeat_and_cross_batch_assignments(self):
        ids = [self.fixture(n, word) for n, word in enumerate(['alpha', 'bravo', 'charlie'], 1)]
        undecided = self.fixture(4, 'delta')
        for item_id in ids:
            self.quality(item_id)
        directory = self.db.work / 'delivery' / self.name

        def stop(part):
            if part == 1:
                raise RuntimeError('Simulated export process stopped after first published part')
        with self.assertRaises(RuntimeError):
            export_delivery(self.db, self.name, [undecided, *reversed(ids)], directory, 2, self.counter, after_part=stop, enforce_language_share=False)
        first = directory / 'part-000001.jsonl'
        first_bytes, first_time = first.read_bytes(), first.stat().st_mtime_ns
        (directory / 'part-000002.partial').write_text('unfinished partial')
        stats = export_delivery(self.db, self.name, [*ids, undecided], directory, 2, self.counter, enforce_language_share=False)
        self.assertEqual((stats['rows'], stats['parts'], stats['scope']), (3, 2, 'simulation'))
        self.assertEqual(stats['excluded_temporary_files'], ['part-000002.partial'])
        self.assertEqual(first.read_bytes(), first_bytes)
        self.assertEqual(first.stat().st_mtime_ns, first_time)
        self.assertEqual(verify_delivery(self.db, self.name, self.counter), stats)
        self.assertEqual(export_delivery(self.db, self.name, [*ids, undecided], directory, 2, self.counter, enforce_language_share=False), stats)
        self.quality(undecided)
        other = export_delivery(self.db, self.name + '-next', [*ids, undecided], self.db.work / 'delivery' / (self.name+'-next'), 2, self.counter, enforce_language_share=False)
        self.assertEqual(other['rows'], 1)
        assigned = self.db.query('SELECT t.text_id FROM data_candidate c JOIN data_text t USING(text_id) WHERE c.item_id IN (%s,%s,%s,%s) AND t.batch_id IS NOT NULL', [*ids, undecided])
        self.assertEqual(len(assigned), 4)
        self.assertEqual(batch_row(self.db, self.name)['external_status'], 'not_submitted')

    def test_readback_detects_missing_wrong_extra_and_changed_metadata(self):
        ids = [self.fixture(n, word) for n, word in enumerate(['alpha', 'bravo'], 1)]
        for item_id in ids:
            self.quality(item_id)
        directory = self.db.work / 'delivery' / self.name
        export_delivery(self.db, self.name, ids, directory, 1, self.counter, enforce_language_share=False)
        first, second = [directory / f'part-{n:06d}.jsonl' for n in (1, 2)]
        original = first.read_bytes()
        for content in (b'', second.read_bytes(), original + original):
            first.write_bytes(content)
            with self.assertRaises(ValueError):
                verify_delivery(self.db, self.name, self.counter)
        first.write_bytes(original)
        extra = directory / 'part-000003.jsonl'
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

    def test_archive_counts_reach_boundary_note_without_inventing_graphql_totals(self):
        import io
        from datacollect.gharchive import scan_hour, pr_rows
        from tests.test_gharchive import archive, event
        measures = dict(commits=2, changed_files=1, comments=0, review_comments=3)
        source = event(17, 'fixtures/' + self.name, base=dict(sha='a'*40), head=dict(sha='b'*40),
                       additions=False, deletions=-1, **measures)
        meta = {}
        _, pulls, _ = scan_hour(io.BytesIO(archive(source)), self.fail, pr_meta=meta)
        item, = self.db.register_group(pr_rows(pulls, meta))
        note = json.loads(self.db.items([item])[0]['boundary_note'])
        self.assertEqual(note, dict(base_sha='a'*40, head_sha='b'*40,
                                    pull_counts=dict(measures, source='gharchive')))
        for key in ('body_bytes', 'reviews', 'reviewThreads', 'closingIssuesReferences', 'observed_at', 'updated_at'):
            self.assertNotIn(key, note['pull_counts'])

    def test_auto_mix_resumes_fully_reserved_planning_batch(self):
        from datacollect.delivery import select_balanced_ids
        item = self.fixture(1)
        self.quality(item)
        original = self.db.execute

        def interrupt(sql, args=()):
            if "SET status='writing'" in sql:
                raise RuntimeError('after assignment')
            return original(sql, args)

        with patch.object(self.db, 'execute', side_effect=interrupt), self.assertRaises(RuntimeError):
            export_delivery(self.db, self.name, [item], None, 1, self.counter, enforce_language_share=False)
        self.assertEqual(batch_row(self.db, self.name)['status'], 'planning')
        ids = select_balanced_ids(self.db, 20, batch_name=self.name)
        self.assertEqual(ids, [item])
        with self.assertRaises(ValueError):
            export_delivery(self.db, self.name, ids, None, 1, self.counter)
        stats = export_delivery(self.db, self.name, None, None, 1, self.counter, auto_mix=20,
                                enforce_language_share=False)
        self.assertEqual(stats['rows'], 1)
        self.assertEqual(select_balanced_ids(self.db, 20, batch_name=self.name), [item])

    def test_sampling_bound_before_documents_and_verify_supplement_is_read_only(self):
        import csv
        from datacollect.sampling import FIELDS
        item = self.fixture(1)
        self.quality(item)
        sample_id = self.db.items([item])[0]['text_sha256'].hex()
        path = self.db.work / (self.name + '.csv')

        def write(reviewer):
            with path.open('w', encoding='utf-8', newline='') as stream:
                writer = csv.writer(stream)
                writer.writerow(FIELDS)
                writer.writerow([self.name, sample_id, 'random', reviewer, 'fixture', 1, 0, 0, '', 'pass', '', ''])

        def export():
            return export_delivery(self.db, self.name, [item], None, 1, self.counter,
                                   sampling_records=path, enforce_language_share=False)

        write('reviewer1')
        with patch('datacollect.delivery.documents', side_effect=RuntimeError), self.assertRaises(RuntimeError):
            export()
        saved = batch_row(self.db, self.name)['sampling_records']
        self.assertEqual(json.loads(saved)[0]['reviewer'], 'reviewer1')
        write('reviewer2')
        with self.assertRaisesRegex(ValueError, 'original sampling'):
            export()
        write('reviewer1')
        stats = export()
        self.assertEqual(stats['sampling']['random']['rows'], 1)
        self.assertEqual(verify_delivery(self.db, self.name, self.counter), stats)
        write('reviewer2')
        with self.assertRaisesRegex(ValueError, 'original sampling'):
            export()
        result = verify_delivery(self.db, self.name, self.counter, sampling_records=path)
        self.assertEqual(result['supplemental_sampling']['random']['rows'], 1)
        self.assertEqual(batch_row(self.db, self.name)['sampling_records'], saved)

    def test_later_pair_does_not_rewrite_report_or_bypass_live_checks(self):
        ids = [self.fixture(n, word) for n, word in enumerate(['alpha', 'bravo'], 1)]
        for item in ids:
            self.quality(item)
        stats = export_delivery(self.db, self.name, ids[:1], None, 1, self.counter, enforce_language_share=False)
        a, b = sorted(self.db.items(ids), key=lambda row: row['text_id'])
        task = self.db.execute("INSERT INTO data_pair_review_task(text_id_a,text_id_b,sha_a,sha_b) "
                               "VALUES(%s,%s,%s,%s)", (a['text_id'], b['text_id'], a['text_sha256'], b['text_sha256']))
        with self.assertRaisesRegex(ValueError, 'Open pair'):
            verify_delivery(self.db, self.name, self.counter)
        self.db.execute("UPDATE data_pair_review_task SET status='done',decision='independent' WHERE task_id=%s",
                        (task,))
        self.assertEqual(verify_delivery(self.db, self.name, self.counter), stats)
        report = self.db.work / 'delivery' / self.name / '质检抽检报告.md'
        old = report.read_bytes()
        report.write_bytes(old.replace('配对决定 '.encode(), '配对决定 1'.encode()))
        with self.assertRaisesRegex(ValueError, 'Report differs'):
            verify_delivery(self.db, self.name, self.counter)
        report.write_bytes(old)
        self.db.execute("UPDATE output_delivery_batch SET sampling_summary=NULL,updated_at=updated_at WHERE name=%s",
                        (self.name.encode(),))
        self.assertEqual(verify_delivery(self.db, self.name, self.counter), stats)

    def test_digest_bound_current_batch_does_not_reread_history(self):
        a, b = self.fixture(1, 'alpha'), self.fixture(2, 'bravo')
        for item in (a, b):
            self.quality(item)
        other = self.name + '-other'
        export_delivery(self.db, self.name, [a], None, 1, self.counter, enforce_language_share=False)
        export_delivery(self.db, other, [b], None, 1, self.counter, enforce_language_share=False)
        path = self.db.work / 'delivery' / self.name / 'part-000001.jsonl'
        original = path.read_bytes()
        try:
            path.write_bytes((self.db.work / 'delivery' / other / 'part-000001.jsonl').read_bytes())
            self.assertEqual(verify_delivery(self.db, other, self.counter)['rows'], 1)
            with self.assertRaisesRegex(ValueError, 'Wrong ID/body/meta'):
                verify_delivery(self.db, self.name, self.counter)
        finally:
            path.write_bytes(original)
        self.assertEqual(verify_delivery(self.db, other, self.counter)['rows'], 1)

if __name__ == '__main__':
    unittest.main()
