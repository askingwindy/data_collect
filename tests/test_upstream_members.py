"""Direct-member checks using actual retained originals; no network or task writes.

Small test streams are assembled from the unchanged real local originals and
licence text. They are function checks only and never become origin evidence.
"""
from io import BytesIO
from pathlib import Path
import tarfile
import tempfile
import unittest

from scripts.verify_upstream_members import ROOT, compare_archive, prepare_targets, verify_project
from scripts.sample_sources import PROJECTS


class UpstreamMemberTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        needed = [ROOT / 'work/scale/acquisition/audit.json',
                  ROOT / 'work/scale/review/logic/evidence.json',
                  ROOT / 'work/scale/review/rights/python.txt',
                  ROOT / 'work/scale/review/rights/golang.txt',
                  ROOT / 'work/raw/305.txt', ROOT / 'work/raw/306.txt',
                  ROOT / 'work/validation/inventory/python_cpython.json']
        if not all(path.exists() for path in needed):
            raise unittest.SkipTest('Real original-member comparison cache is not available in this checkout')
        cls.targets, cls.required, cls.errors = prepare_targets(
            ROOT / 'work/scale/acquisition/audit.json', ROOT / 'work/scale/review/logic/evidence.json')
        cls.target = next(row for row in cls.targets['python/cpython'] if row['item_id'] == 305)
        cls.rights = ROOT / 'work/scale/review/rights/python.txt'

    def real_member_stream(self, duplicate=False):
        stream = BytesIO()
        pairs = [(self.target['native_key'], Path(self.target['raw_path']).read_bytes()),
                 ('LICENSE', self.rights.read_bytes())]
        if duplicate:
            pairs.append(pairs[0])
        with tarfile.open(fileobj=stream, mode='w:gz') as archive:
            for path, body in pairs:
                info = tarfile.TarInfo('cpython-3.12.8/' + path)
                info.size = len(body)
                archive.addfile(info, BytesIO(body))
        stream.seek(0)
        return stream

    def test_actual_registered_scope_has_explicit_unique_mapping(self):
        self.assertEqual(self.errors, [])
        self.assertEqual(len(self.required), 36)
        mapped = [row for rows in self.targets.values() for row in rows]
        self.assertEqual(len(mapped), len({row['item_id'] for row in mapped}))
        self.assertTrue(self.required <= {row['item_id'] for row in mapped})
        self.assertTrue(all(Path(row['raw_path']).stat().st_size == row['expected_bytes'] for row in mapped))

    def test_whole_real_local_file_and_licence_comparison(self):
        result = compare_archive(self.real_member_stream(), [self.target], self.rights, 'LICENSE')
        self.assertTrue(result['records'][0]['passed'])
        self.assertEqual(result['records'][0]['member_occurrences'], 1)
        self.assertTrue(result['rights']['passed'])
        self.assertNotIn('text', result['records'][0])

    def test_duplicate_member_cannot_pass_even_when_bytes_match(self):
        result = compare_archive(self.real_member_stream(duplicate=True), [self.target], self.rights, 'LICENSE')
        self.assertTrue(result['records'][0]['exact_bytes_equal'])
        self.assertEqual(result['records'][0]['member_occurrences'], 2)
        self.assertFalse(result['records'][0]['passed'])

    def test_different_actual_local_object_or_licence_is_detected(self):
        wrong_object = dict(self.target, raw_path=str(ROOT / 'work/raw/306.txt'))
        other_licence = ROOT / 'work/scale/review/rights/golang.txt'
        result = compare_archive(self.real_member_stream(), [wrong_object], other_licence, 'LICENSE')
        self.assertFalse(result['records'][0]['exact_bytes_equal'])
        self.assertFalse(result['records'][0]['passed'])
        self.assertFalse(result['rights']['exact_bytes_equal'])
        self.assertFalse(result['rights']['passed'])

    def test_missing_actual_mapping_is_reported_without_writes(self):
        targets, required, errors = prepare_targets(ROOT / 'work/scale/acquisition/audit.json',
                                                   ROOT / 'work/scale/review/logic/evidence.json', manifests=())
        self.assertEqual(sum(map(len, targets.values())), 0)
        self.assertEqual(required, self.required)
        self.assertTrue(any(row['kind'] == 'missing_manifest_mapping' and row.get('required') for row in errors))

    def test_inventory_tag_mismatch_stops_before_any_request(self):
        spec = dict(PROJECTS[0], tag='not-the-requested-upstream-tag')
        with tempfile.TemporaryDirectory() as folder:
            with self.assertRaisesRegex(ValueError, 'same-tag'):
                verify_project(spec, [self.target], ROOT / 'work/validation/inventory',
                               ROOT / 'work/scale/review/rights', Path(folder))
            self.assertEqual(list(Path(folder).iterdir()), [])


if __name__ == '__main__':
    unittest.main()
