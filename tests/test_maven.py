"""Offline Java discovery checks on actual retained Maven source ranges."""
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import zipfile

from datacollect.text import clean
from scripts.probe_maven import (ARTIFACTS, BASE, ROOT, RangeArchive, Traffic,
                                 guava_preflight, inventory_java, member_path, retain, run)


class MavenDiscoveryTests(unittest.TestCase):
    directory = ROOT / 'work/scale/maven'

    @classmethod
    def setUpClass(cls):
        required = [cls.directory / 'guava.tail', cls.directory / 'guava.headers']
        required += [cls.directory / project / 'summary.json' for project, _ in ARTIFACTS]
        required += [cls.directory / project / 'ranges/ranges.json' for project, _ in ARTIFACTS]
        if all(path.exists() for path in required):
            for project, _ in ARTIFACTS:
                base = cls.directory / project
                metadata = json.loads((base / 'ranges/ranges.json').read_text())
                required += [base / 'ranges' / row['file'] for row in metadata['ranges']]
                report = json.loads((base / 'summary.json').read_text())
                required += [Path(row[field]) for row in report['samples']
                             for field in ('original_path', 'clean_path') if field in row]
        if not all(path.exists() for path in required):
            raise unittest.SkipTest('Real Maven range discovery cache is not available in this checkout')

    def test_late_member_or_rights_failure_keeps_range_accounting(self):
        cached_range = self.directory / 'guava/ranges'
        real_range_class = RangeArchive
        with tempfile.TemporaryDirectory() as temp, \
                patch('scripts.probe_maven.ARTIFACTS', ARTIFACTS[:1]), \
                patch('scripts.probe_maven.Traffic.request', side_effect=AssertionError('Network forbidden')), \
                patch('scripts.probe_maven.RangeArchive', side_effect=lambda url, directory, traffic, initial: real_range_class(url, cached_range, traffic)), \
                patch('scripts.probe_maven.retain', side_effect=ValueError('Expected write conflict')), \
                patch('builtins.print'):
            report = run(Path(temp), object())
        project = report['projects'][0]
        self.assertIn('archive_bytes', project)
        self.assertGreater(project['retained_range_bytes'], 0)
        self.assertIn('failure', project)
        self.assertEqual(project['requests_this_run'], 0)

    def test_preflight_byte_location_and_actual_tail_reads(self):
        initial = guava_preflight(self.directory)
        self.assertIsNotNone(initial)
        start, total, data = initial
        self.assertEqual(start + len(data), total)
        with tempfile.TemporaryDirectory() as temp:
            folder = Path(temp)
            traffic = Traffic(folder)
            archive = RangeArchive(BASE + ARTIFACTS[0][1], folder / 'ranges', traffic, initial)
            archive.seek(-22, 2)
            self.assertEqual(archive.read(), data[-22:])
            archive.seek(total)
            self.assertEqual(archive.read(10), b'')
            self.assertEqual(traffic.requests, 0)
            with self.assertRaises(ValueError):
                archive.seek(-1)

    def test_actual_five_directories_and_ten_native_bodies_reopen_without_network(self):
        all_java, all_large, compared = 0, 0, 0
        with patch('scripts.probe_maven.Traffic.request', side_effect=AssertionError('Network forbidden')):
            for project, path in ARTIFACTS:
                report = json.loads((self.directory / project / 'summary.json').read_text())
                traffic = Traffic(self.directory)
                archive = RangeArchive(BASE + path, self.directory / project / 'ranges', traffic)
                with zipfile.ZipFile(archive) as jar:
                    members = inventory_java(jar.infolist())
                    self.assertEqual(len(members), report['java_members'])
                    all_java += len(members)
                    all_large += sum(row['bytes'] >= 64000 for row in members)
                    for record in report['samples']:
                        raw = jar.read(record['member'])
                        self.assertEqual(raw, Path(record['original_path']).read_bytes())
                        body, _ = clean(raw)
                        self.assertEqual(body, Path(record['clean_path']).read_text())
                        self.assertTrue(record['complete_member_bytes'])
                        compared += 1
                self.assertEqual(traffic.requests, 0)
        self.assertEqual((all_java, all_large, compared), (3818, 32, 10))

    def test_ambiguous_actual_member_names_are_rejected(self):
        project, path = ARTIFACTS[0]
        archive = RangeArchive(BASE + path, self.directory / project / 'ranges', Traffic(self.directory))
        with zipfile.ZipFile(archive) as jar:
            actual = next(info for info in jar.infolist() if info.filename.endswith('.java'))
        with self.assertRaisesRegex(ValueError, 'duplicate native member'):
            inventory_java([actual, actual])

    def test_wrong_original_url_is_rejected_before_network(self):
        with patch('scripts.probe_maven.Traffic.request', side_effect=AssertionError('Network forbidden')):
            with self.assertRaisesRegex(ValueError, 'different original archive'):
                RangeArchive(BASE + 'other-project-sources.jar', self.directory / 'guava/ranges', Traffic(self.directory))



class MavenWriteTests(unittest.TestCase):
    def test_budget_is_checked_before_a_further_request(self):
        with tempfile.TemporaryDirectory() as temp:
            traffic = Traffic(Path(temp), limit=100, historical_bytes=100)
            with patch('scripts.probe_maven.urlopen', side_effect=AssertionError('Network forbidden')):
                with self.assertRaisesRegex(ValueError, 'budget exhausted'):
                    traffic.request(BASE + ARTIFACTS[0][1], 'bytes=0-10')
            self.assertEqual(traffic.requests, 0)


    def test_archive_members_stay_inside_project_directory(self):
        with tempfile.TemporaryDirectory() as temp:
            directory = Path(temp)
            for member in ('/absolute.java', '../escape.java', 'nested/../../escape.java', 'C:/absolute.java', 'nested\\escape.java'):
                with self.subTest(member=member), self.assertRaises(ValueError):
                    member_path(directory, member)
            self.assertEqual(member_path(directory, 'native/Source.java'), directory / 'native/Source.java')
            elsewhere = directory.parent / 'elsewhere'
            (directory / 'linked').symlink_to(elsewhere, target_is_directory=True)
            with self.assertRaises(ValueError):
                member_path(directory, 'linked/Source.java')

    def test_existing_original_and_clean_body_cannot_be_replaced(self):
        with tempfile.TemporaryDirectory() as temp:
            directory = Path(temp)
            # Real project-owned script bytes provide two different local objects.
            original = Path(__file__).read_bytes()
            different = (ROOT / 'scripts/probe_maven.py').read_bytes()
            for name in ('Source.java', 'Source.java.clean.txt'):
                path = directory / name
                retain(path, original)
                retain(path, original)
                with self.assertRaisesRegex(ValueError, 'differs'):
                    retain(path, different)
                self.assertEqual(path.read_bytes(), original)


if __name__ == '__main__':
    unittest.main()
