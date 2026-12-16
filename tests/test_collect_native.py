import csv
import importlib.util
import io
import json
import tarfile
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

SPEC = importlib.util.spec_from_file_location('collect_native', Path(__file__).resolve().parents[1] / 'scripts/collect_native.py')
native = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(native)


class FakeCounter:
    def count(self, text):
        return 33000 if len(text) >= 64000 else 100


class NativeTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.base = Path(self.tmp.name)
        self.output = self.base / 'work/field/native'
        self.output.mkdir(parents=True)
        self.project = dict(project='example/engine', primary_language='C', release='tag', archive_url='https://example.invalid/source')
        self.folder = self.output / 'projects/example__engine'
        self.folder.mkdir(parents=True)

    def archive(self, members):
        with tarfile.open(self.folder / 'source.tar.gz', 'w:gz') as archive:
            for name, data in members:
                info = tarfile.TarInfo('engine-tag/' + name)
                info.size = len(data)
                archive.addfile(info, io.BytesIO(data))

    def process(self):
        return native.process_project(self.project, self.base, self.output, native.Budget(self.output), FakeCounter(), True)

    def test_census_all_large_and_two_small_controls(self):
        self.archive([('LICENSE', b'MIT license'), ('a.c', b'int a;\n'), ('b.h', b'int b;\n'),
                      ('c.c', b'int c;\n'), ('src/core.c', b'int step(void) { return 1; }\n'*3000)])
        report, rows = self.process()
        self.assertEqual(report['target_source_files'], 4)
        self.assertEqual(report['large_source_files'], 1)
        self.assertEqual(report['small_controls'], 2)
        self.assertEqual(report['length_eligible'], 1)
        self.assertEqual(len(rows), 3)
        self.assertEqual(len(report['license_files']), 1)
        self.assertTrue(report['source_inventory_complete'])
        self.assertEqual(rows[-1]['path'], 'src/core.c')

    def test_failed_member_does_not_abort_other_members(self):
        self.archive([('bad.c', b'\xff'*64000), ('good.c', b'char a;\n'*9000)])
        report, rows = self.process()
        self.assertEqual(report['status'], 'scanned')
        self.assertEqual(report['failed_files'], 1)
        self.assertEqual(rows[0]['status'], 'failed')
        self.assertTrue(rows[0]['raw_path'])
        self.assertEqual(rows[1]['status'], 'counted')

    def test_small_control_records_can_establish_zero_yield(self):
        self.archive([('short.rs', b'fn main() {}\n')])
        report, rows = self.process()
        self.assertTrue(report['zero_length_yield'])
        self.assertEqual(rows[0]['primary_language'], 'Rust')
        self.assertEqual(rows[0]['length_status'], 'below_32000')

    def test_cleaning_tokenization_and_readback(self):
        raw = b'// contact a@example.org\r\nint f(void) { return 0; }\r\n'*2000
        self.archive([('src/engine.c', raw)])
        report, rows = self.process()
        row = rows[0]
        expected, _ = native.clean(raw)
        self.assertEqual((self.base / row['raw_path']).read_bytes(), raw)
        self.assertEqual((self.base / row['clean_path']).read_text(), expected)
        self.assertNotIn('a@example.org', expected)
        self.assertEqual(row['tokens'], 33000)
        self.assertEqual(row['anonymized_values'], 1)

    def test_same_cache_is_offline_and_no_replacement(self):
        self.archive([('src/core.c', b'int i;\n'*10000)])
        first, rows = self.process()
        with patch.object(native.urllib.request, 'urlopen', side_effect=AssertionError('network forbidden')):
            again, more = self.process()
        self.assertEqual(rows, more)
        budget = native.Budget(self.output)
        with self.assertRaisesRegex(ValueError, 'existing_file_differs'):
            budget.write(self.base / rows[0]['raw_path'], b'other')

    def test_missing_archive_failed_project_no_network(self):
        report, rows = self.process()
        self.assertEqual(report['status'], 'failed')
        self.assertFalse(report['zero_length_yield'])
        self.assertIn('offline_archive_missing', report['failure'])
        self.assertFalse(report['source_inventory_complete'])
        self.assertEqual(rows, [])

    def test_wrong_release_not_credited_to_another_project(self):
        self.archive([('a.c', b'int n;')])
        self.project['release'] = 'other'
        report, rows = self.process()
        self.assertIn('archive_root_does_not_match_release', report['failure'])
        self.assertFalse(report['zero_length_yield'])
        self.assertEqual(rows, [])

    def test_failed_large_member_is_unknown_not_zero(self):
        self.archive([('a.c', b'\xff'*64000), ('b.c', b'int n;')])
        report, _ = self.process()
        self.assertEqual(report['failed_files'], 1)
        self.assertFalse(report['zero_length_yield'])

    def test_duplicate_project_not_double_counted(self):
        with self.assertRaisesRegex(ValueError, 'duplicate_project'):
            native.run(self.base, self.output, offline=True, projects=[self.project]*2,
                       counter=FakeCounter())

    def test_risk_flags_are_hints_not_rejections(self):
        self.archive([('vendor/tests/generated/data.c', b'// automatically generated\nint n;\n'*2400)])
        report, rows = self.process()
        row = rows[0]
        self.assertTrue(row['test_hint'])
        self.assertTrue(row['generated_hint'])
        self.assertTrue(row['third_party_hint'])
        self.assertEqual(row['status'], 'counted')
        self.assertIn('explicit_generated_marker', row['quality_rules'])

    def test_archive_path_is_metadata_never_extracted(self):
        self.archive([('../outside.c', b'int x;\n'*10000)])
        report, rows = self.process()
        self.assertEqual(report['status'], 'scanned')
        self.assertFalse((self.base / 'outside.c').exists())
        self.assertTrue((self.base / rows[0]['raw_path']).is_file())

    def test_budget_existing_cache_does_not_charge_network_or_reject(self):
        path = self.output / 'cached'
        path.write_bytes(b'cached')
        budget = native.Budget(self.output, disk_limit=1, network_limit=0)
        receipt = native.download('https://example.invalid', path, budget, True)
        self.assertTrue(receipt['cached'])
        self.assertEqual(budget.network_bytes, 0)
        self.assertEqual(budget.requests, 0)

    def test_size_and_http_completeness(self):
        class Response(io.BytesIO):
            headers = {'Content-Length': '12'}
            def geturl(self): return 'https://example.invalid'
        with patch.object(native.urllib.request, 'urlopen', return_value=Response(b'partial')):
            with self.assertRaisesRegex(ValueError, 'incomplete_http_body'):
                native.download('https://example.invalid', self.output/'bad', native.Budget(self.output))
        self.assertFalse((self.output/'bad').exists())

    def test_corrupt_gzip_trailer_marks_project_failed(self):
        self.archive([('a.c', b'int n;\n'*10000)])
        path = self.folder / 'source.tar.gz'
        data = bytearray(path.read_bytes())
        data[-8] ^= 1
        path.write_bytes(data)
        report, rows = self.process()
        self.assertEqual(report['status'], 'failed')
        self.assertFalse(report['source_inventory_complete'])
        self.assertEqual(rows, [])

    def test_target_language_census_and_nested_test_filename(self):
        self.archive([('a.c', b'int n;\n'), ('b.cpp', b'int n;\n'), ('c.rs', b'fn n() {}\n')])
        report, _ = self.process()
        self.assertEqual(report['target_source_by_language'], {'C': 1, 'C++': 1, 'Rust': 1})
        self.assertTrue(native.risk_flags('src/net_unittest.cc')['test_hint'])
        self.assertTrue(native.risk_flags('fmt/bundled/format.h')['third_party_hint'])

    def test_selected_exact_compare_preserves_same_length_different_body(self):
        rows = []
        for index, body in enumerate([b'abcd', b'abcd', b'efgh']):
            path = self.output / f'{index}.clean.txt'
            path.write_bytes(body)
            rows.append(dict(project=f'project{index}', path='native.c', clean_path=str(path.relative_to(self.base)),
                             tokens=33000, status='counted'))
        groups = native.selected_exact_groups(self.base, rows)
        self.assertEqual(len(groups), 1)
        self.assertEqual([r['project'] for r in groups[0]], ['project0', 'project1'])


if __name__ == '__main__':
    unittest.main()
