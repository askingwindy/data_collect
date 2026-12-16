import io
import json
import tarfile
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest.mock import patch

from scripts.probe_registry import (Network, archive_inventory, complete_uniform_cached, defer_history,
                                    metadata, path_risks, process_archive, selected_bodies, size_band, uniform_sample)
from datacollect.store import WORK


class RegistryTests(unittest.TestCase):
    def test_offline_absence_does_not_block_future_metadata_or_archive_collection(self):
        from scripts import probe_registry as probe
        with tempfile.TemporaryDirectory() as folder:
            base = Path(folder)
            probe.save(base / 'project-names.json', [f'pkg-{i}' for i in range(40)])
            path = base / 'projects/pkg-0.json'
            project = dict(name='pkg-0', cohort='uniform', status='metadata_read',
                           latest_sdist={'size': 70000})
            probe.save(path, project)
            with patch.object(probe, 'BASE', base), patch.object(probe, 'CounterTokens'), \
                    patch('sys.argv', ['probe_registry', '--offline', '--count', '40', '--targets']), \
                    patch('builtins.print'), patch.object(probe.Network, 'get') as request:
                probe.main()
                request.assert_not_called()
            self.assertEqual(json.loads(path.read_text()), project)
            self.assertFalse((base / 'projects/pkg-1.json').exists())
            result = json.loads((base / 'summary.json').read_text())
            self.assertEqual(result['cohorts']['uniform']['archive_outcomes']['offline_archive_not_cached'], 1)

    def test_uniform_names_are_reproducible_not_size_selected(self):
        names = [f'project-{i:04d}' for i in range(1000)]
        sample = uniform_sample(names, 60, 20261216)
        self.assertEqual(sample, uniform_sample(list(reversed(names)), 60, 20261216))
        self.assertEqual(len({r['name'] for r in sample}), 60)
        self.assertEqual([r['index'] for r in sample], sorted(r['index'] for r in sample))
        self.assertNotEqual(sample, uniform_sample(names, 60, 1))

    def test_metadata_drops_upstream_comparison_fields_and_authors(self):
        payload = dict(info=dict(name='original-project', version='1.2', summary='Original implementation',
                                 author='Private Author', author_email='author@example.invalid',
                                 project_urls={'Source': 'https://github.com/org/project', 'Email': 'mailto:author@example.invalid'},
                                 classifiers=['License :: OSI Approved :: MIT License'], license='full private notice'),
                       urls=[dict(filename='original-project.tar.gz', size=70000, packagetype='sdist',
                                  url='https://files.pythonhosted.org/original-project.tar.gz',
                                  digests={'sha256': 'DO_NOT_KEEP'}, md5_digest='DO_NOT_KEEP')])
        value = metadata(payload, 'original-project', 'uniform')
        text = json.dumps(value)
        for forbidden in ('DO_NOT_KEEP', 'sha256', 'md5_digest', 'Private Author', 'author@example'):
            self.assertNotIn(forbidden, text)
        self.assertEqual(value['archive_band'], '64k-256k')
        self.assertEqual(value['latest_sdist_count'], 1)

    def test_latest_no_sdist_and_size_bands_are_censored_not_samples(self):
        value = metadata({'info': {'name': 'p', 'version': '2'}, 'urls': [
            {'filename': 'p.whl', 'packagetype': 'bdist_wheel', 'size': 200000}]}, 'p', 'uniform')
        self.assertIsNone(value['latest_sdist'])
        self.assertEqual(size_band(63999), '<64k')
        self.assertEqual(size_band(64000), '64k-256k')
        self.assertEqual(size_band(10000000), '5m-10m')
        self.assertEqual(size_band(10000001), '>10m_censored')

    def test_native_member_inventory_and_read_do_not_extract_or_execute(self):
        base = WORK / 'scale/registry/tests'
        base.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=base) as folder:
            folder = Path(folder)
            archive_path = folder / 'source.tar.gz'
            contents = {'package/PKG-INFO': b'Name: package\nVersion: 1\n\n',
                        'package/vendor/tests/test_original.py': b'raise RuntimeError("MUST_NOT_EXECUTE")\n' + b'# implementation\n' * 5000,
                        'package/ignored.json': b'{}', 'package/small.py': b'pass\n'}
            with tarfile.open(archive_path, 'w:gz') as archive:
                for name, data in contents.items():
                    entry = tarfile.TarInfo(name)
                    entry.size = len(data)
                    archive.addfile(entry, io.BytesIO(data))
                link = tarfile.TarInfo('package/linked.py')
                link.type, link.linkname = tarfile.SYMTYPE, '/outside'
                archive.addfile(link)
            inventory = archive_inventory(archive_path)
            self.assertEqual(inventory['package_identity'], {'name': 'package', 'release': '1'})
            self.assertEqual(inventory['source_members'], 2)
            self.assertEqual(inventory['large_source_members'], 1)
            self.assertEqual(inventory['skipped_members']['nonregular_member'], 1)
            self.assertEqual(set(inventory['large_members'][0]['risks']), {'vendored', 'tests'})
            loaded = list(selected_bodies(archive_path, inventory['large_members']))
            self.assertEqual(loaded[0][1], contents[loaded[0][0]])
            self.assertFalse((folder / 'package').exists())

    def test_zip_members_and_duplicate_native_paths(self):
        base = WORK / 'scale/registry/tests'
        base.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=base) as folder:
            path = Path(folder) / 'source.zip'
            with zipfile.ZipFile(path, 'w') as archive:
                archive.writestr('package/PKG-INFO', 'Name: package\nVersion: 1\n\n')
                archive.writestr('package/implementation.cpp', '// source\n' * 8000)
            inventory = archive_inventory(path)
            self.assertEqual(inventory['source_members'], 1)
            self.assertEqual(len(list(selected_bodies(path, inventory['large_members']))), 1)
            self.assertIn('testdata', path_risks('package/testdata/fixture.c'))
            self.assertIn('tests', path_risks('package/algorithm_test.go'))

    def test_actual_body_budget_is_accounted_and_stops_oversize(self):
        base = WORK / 'scale/registry/tests'
        base.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=base) as folder:
            network = Network(Path(folder))

            class Response(io.BytesIO):
                status = 200
                url = 'https://pypi.org/fixture'
                headers = {}

            with patch('scripts.probe_registry.urllib.request.urlopen', return_value=Response(b'123456')):
                with self.assertRaises(ValueError):
                    network.get('https://pypi.org/fixture', 'test', 5)
            self.assertEqual(network.used, 6)
            self.assertEqual(network.records[0]['error_type'], 'ValueError')
            self.assertEqual(len((Path(folder) / 'requests.jsonl').read_text().splitlines()), 1)

    def test_offline_blocks_network_before_any_request(self):
        base = WORK / 'scale/registry/tests'
        base.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=base) as folder:
            network = Network(Path(folder), offline=True)
            with patch('scripts.probe_registry.urllib.request.urlopen') as opening:
                with self.assertRaisesRegex(ValueError, 'Offline'):
                    network.get('https://pypi.org/fixture', 'test', 100)
            opening.assert_not_called()
            self.assertEqual(network.records, [])

    def test_cached_archive_ignores_network_budget_and_completion_preserves_files(self):
        base = WORK / 'scale/registry/tests'
        base.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=base) as folder:
            base = Path(folder)
            (base / 'archives').mkdir()
            archive_path = base / 'archives/package'
            with tarfile.open(archive_path, 'w:gz') as archive:
                contents = {'package/PKG-INFO': b'Name: package\nVersion: 1\n\n'}
                contents.update({f'package/native{n}.py': (f'# native{n}\n' + 'value = original_input + 1\n' * 3000).encode() for n in range(5)})
                for name, data in contents.items():
                    member = tarfile.TarInfo(name)
                    member.size = len(data)
                    archive.addfile(member, io.BytesIO(data))
            network = Network(base, offline=True)
            network.directory_bytes = 100_000_000  # Already spent traffic never prevents a cached read.
            project = dict(name='package', cohort='uniform', release='1', source_urls={},
                           latest_sdist=dict(size=archive_path.stat().st_size, url='https://files.pythonhosted.org/fixture'))
            class Counter:
                def count(self, text):
                    return 40000
            project['archive'] = process_archive(base, project, network, Counter(), 3)
            self.assertEqual(len(project['archive']['samples']), 3)
            first = [base / 'samples/package' / f'member-{n:03d}.clean.txt' for n in (1, 2, 3)]
            original = [(p.read_bytes(), p.stat().st_mtime_ns) for p in first]
            complete_uniform_cached(base, project, Counter())
            self.assertEqual(len(project['archive']['samples']), 5)
            self.assertEqual(len(list((base / 'samples').rglob('*.clean.txt'))), 5)
            self.assertEqual([(p.read_bytes(), p.stat().st_mtime_ns) for p in first], original)
            self.assertEqual(network.records, [])
            complete_uniform_cached(base, project, Counter())
            self.assertEqual(len(project['archive']['samples']), 5)
            # A different proposed body cannot replace an already saved numbered member.
            first[0].write_bytes(b'preserved independent differing evidence')
            conflicting = process_archive(base, project, network, Counter(), 3)
            self.assertTrue(any(r['status'] == 'cleaning_failed' for r in conflicting['samples']))
            self.assertEqual(first[0].read_bytes(), b'preserved independent differing evidence')

    def test_historical_filesystem_claims_are_explicitly_withdrawn(self):
        project = {'archive': {'large_members': [], 'samples': [{'native_path': 'package/file.py',
                    'exact_historical_matches': ['stale-or-test-path']} ]}}
        defer_history(project)
        record = project['archive']['samples'][0]
        self.assertIsNone(record['exact_historical_matches'])
        self.assertEqual('deferred_to_combined_screening', record['historical_comparison'])

    def test_oversize_uniform_member_is_censored_not_measured(self):
        base = WORK / 'scale/registry/tests'
        base.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=base) as folder:
            base = Path(folder)
            (base / 'archives').mkdir()
            (base / 'archives/package').write_bytes(b'cached')
            project = dict(name='package', cohort='uniform', latest_sdist={'size': 6},
                           archive=dict(publisher_identity_consistent=True, samples=[],
                                        large_members=[dict(native_path='package/data.py', bytes=3000001, risks=[])]))
            with patch('scripts.probe_registry.selected_bodies') as reading:
                complete_uniform_cached(base, project, None)
            reading.assert_not_called()
            self.assertEqual(project['archive']['samples'], [])
            self.assertEqual(project['archive']['unmeasured_large_members'], 1)
            self.assertEqual(project['archive']['censored_large_members'][0]['reason'], 'original_member_limit_3000000')


if __name__ == '__main__':
    unittest.main()
