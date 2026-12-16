"""Opt-in delivery regressions; keep synthetic evidence in the engine test database.

Run only with DATACOLLECT_MYSQL_TESTS=1 and
DATACOLLECT_DB_NAME=datacollect_engine_test. Every test retains its own directory
under work/engine-test; no real collection, network access or ledger cleanup.
"""
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from datacollect.delivery import export_delivery, verify_delivery
from datacollect.pipeline import process, write_once
from datacollect.selection import record_quality
from datacollect.store import Store, WORK
from datacollect.text import clean


class FixtureCounter:
    """The fixture tests source identity, not tokenizer implementation."""

    def count(self, text):
        return 32768


@unittest.skipUnless(
    os.environ.get('DATACOLLECT_MYSQL_TESTS') == '1'
    and os.environ.get('DATACOLLECT_DB_NAME') == 'datacollect_engine_test',
    'Requires explicit MySQL test opt-in and datacollect_engine_test database',
)
class DeliveryReviewTests(unittest.TestCase):
    def setUp(self):
        # Do not substitute a database name here: a caller targeting a real
        # database must skip before Store can establish any connection.
        self.assertEqual(os.environ.get('DATACOLLECT_DB_NAME'), 'datacollect_engine_test')
        base = WORK / 'engine-test'
        base.mkdir(parents=True, exist_ok=True)
        self.directory = Path(tempfile.mkdtemp(prefix='delivery-review-', dir=base))
        environment = patch.dict(os.environ, {'DATACOLLECT_WORK_ROOT': str(self.directory)})
        environment.start()
        self.addCleanup(environment.stop)
        no_network = patch('datacollect.pipeline.build_opener',
                           side_effect=AssertionError('Regression fixtures cannot fetch from network'))
        no_network.start()
        self.addCleanup(no_network.stop)
        self.store = Store()
        self.addCleanup(self.store.close)
        self.assertEqual(self.store.database, 'datacollect_engine_test')
        self.assertTrue(self.store.simulation)
        self.counter = FixtureCounter()
        self.project = f'fixtures/{self.directory.name}'

    def fixture(self, native_key='body.py', passed=True):
        raw = (f'# Synthetic fixture {self.project}/{native_key}\n'
               'value = "alpha"\n').encode('utf-8')
        item_id = self.store.register({
            'channel': 'GitHub', 'project': self.project, 'kind': 'code',
            'native_key': native_key,
            'url': f'https://raw.githubusercontent.com/{self.project}/main/{native_key}',
            'rights_url': f'https://github.com/{self.project}/blob/main/LICENSE',
            'domain': 'Test', 'primary_language': 'Python', 'type': 'fixture',
            'expected_bytes': len(raw),
        }, sample_group='test')
        raw_path = self.directory / 'raw' / f'{item_id}.txt'
        write_once(raw_path, raw)
        row = self.store.claim([item_id], 'delivery-regression-fixture')
        self.assertIsNotNone(row)
        process(self.store, row, self.counter)
        current = self.store.items([item_id])[0]
        self.assertEqual(current['sample_group'], 'test')
        self.assertEqual(current['status'], 'pending_review')
        self.assertEqual(Path(current['text_location']).read_text(), clean(raw)[0])
        requests = self.store.query('SELECT requests FROM attempt WHERE item_id=%s', (item_id,))
        self.assertEqual([r['requests'] for r in requests], [0])
        if passed:
            self.quality(item_id, 'passed')
        return item_id

    def quality(self, item_id, decision):
        return record_quality(self.store, item_id, decision, 'synthetic-regression-reviewer',
                              'Simulation fixture only; no real quality or procurement acceptance',
                              self.counter)

    def batch_name(self, suffix):
        return f'{self.directory.name}-{suffix}'

    def export(self, item_id, suffix='delivery', directory=None, ids=None):
        return export_delivery(self.store, self.batch_name(suffix),
                               [item_id] if ids is None else ids,
                               directory or self.directory / suffix,
                               1, self.counter)

    def assignments(self, item_id):
        return self.store.query('SELECT * FROM delivery_item WHERE item_id=%s', (item_id,))

    def rewrite_same_size_body(self, item_id):
        row = self.store.items([item_id])[0]
        path = Path(row['text_location'])
        old = path.read_bytes()
        changed = old.replace(b'"alpha"', b'"bravo"')
        self.assertNotEqual(old, changed)
        self.assertEqual(len(old), len(changed))
        self.assertEqual(old.count(b'\n'), changed.count(b'\n'))
        self.assertEqual(self.counter.count(old.decode()), self.counter.count(changed.decode()))
        path.write_bytes(changed)

    def test_unknown_later_id_leaves_no_assignment_and_record_can_export(self):
        item_id = self.fixture()
        unknown = 9223372036854775807
        self.assertEqual(self.store.items([unknown]), [])
        with self.assertRaises(ValueError):
            self.export(item_id, suffix='unknown', ids=[item_id, unknown])
        self.assertEqual(self.assignments(item_id), [])
        stats = self.export(item_id, suffix='corrected')
        self.assertEqual(stats['rows'], 1)
        self.assertEqual(verify_delivery(self.store, self.batch_name('corrected'), self.counter)['rows'], 1)

    def test_nonempty_output_leaves_no_assignment_and_record_can_export(self):
        item_id = self.fixture()
        output = self.directory / 'occupied'
        output.mkdir()
        marker = output / 'existing-evidence.txt'
        marker.write_text('Preserve existing evidence.\n')
        with self.assertRaises(ValueError):
            self.export(item_id, suffix='occupied', directory=output)
        self.assertEqual(marker.read_text(), 'Preserve existing evidence.\n')
        self.assertEqual(self.assignments(item_id), [])
        # A fresh output path corrects the request without deleting old evidence.
        self.assertEqual(self.export(item_id, suffix='corrected')['rows'], 1)

    def test_same_size_body_rewrite_cannot_export_even_after_passed_review(self):
        item_id = self.fixture()
        self.rewrite_same_size_body(item_id)
        with self.assertRaises(ValueError):
            self.export(item_id)

    def test_same_size_body_rewrite_cannot_pass_quality_review(self):
        item_id = self.fixture(passed=False)
        self.rewrite_same_size_body(item_id)
        with self.assertRaises(ValueError):
            self.quality(item_id, 'passed')
        reviews = self.store.query("SELECT review_id FROM review WHERE item_id=%s "
                                   "AND check_name='independent_quality' AND result='passed'", (item_id,))
        self.assertEqual(reviews, [])
        self.assertEqual(self.assignments(item_id), [])

    def test_repeated_pass_stays_verifiable_then_rejection_requires_correction(self):
        item_id = self.fixture()
        self.export(item_id)
        original_assignment = self.assignments(item_id)
        self.assertEqual(len(original_assignment), 1)
        self.quality(item_id, 'passed')
        self.assertEqual(self.assignments(item_id), original_assignment)
        self.assertEqual(verify_delivery(self.store, self.batch_name('delivery'), self.counter)['rows'], 1)
        self.quality(item_id, 'rejected')
        batch = self.store.query('SELECT status FROM delivery_batch WHERE name=%s',
                                 (self.batch_name('delivery').encode(),))[0]
        self.assertEqual(batch['status'], 'correction_required')
        self.assertEqual(self.assignments(item_id), original_assignment)
        with self.assertRaises(ValueError):
            verify_delivery(self.store, self.batch_name('delivery'), self.counter)

    def test_forged_extra_report_detail_is_detected(self):
        item_id = self.fixture()
        self.export(item_id)
        report = self.directory / 'delivery' / '质检报告.md'
        with report.open('a', encoding='utf-8') as stream:
            stream.write('| dc-9223372036854775807 | data/part-000001.jsonl | 2 | 9223372036854775807 |\n')
        with self.assertRaises(ValueError):
            verify_delivery(self.store, self.batch_name('delivery'), self.counter)


if __name__ == '__main__':
    unittest.main()
