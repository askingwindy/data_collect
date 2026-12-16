import io
import json
import tarfile
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from scripts.collect_pypi import BASE, canonical, licenses, process, source_choices, project_specific_homepage
from scripts.probe_registry import archive_inventory
from datacollect.store import ROOT


class PyPIFieldTests(unittest.TestCase):
    def setUp(self):
        (BASE / 'tests').mkdir(parents=True, exist_ok=True)
        self.temporary = tempfile.TemporaryDirectory(dir=BASE / 'tests')
        self.base = Path(self.temporary.name)
        self.addCleanup(self.temporary.cleanup)

    def test_repository_aliases_normalize_without_merging_owner_projects(self):
        self.assertEqual(canonical('https://github.com/Owner/Project.git/tree/main'), 'github.com/owner/project')
        self.assertEqual(canonical('https://github.com/OWNER/project/issues'), 'github.com/owner/project')
        self.assertNotEqual(canonical('https://github.com/a/x'), canonical('https://github.com/a/y'))
        self.assertIsNone(canonical('https://github.com/owner'))
        self.assertIsNone(canonical('https://pypi.org/project/pkg'))
        self.assertEqual(canonical('https://gitlab.com/group/sub/repo/-/tree/main'), 'gitlab.com/group/sub/repo')

    def test_company_root_is_not_a_unique_project_homepage(self):
        self.assertFalse(project_specific_homepage('plone.org', 'collective.transform.creole'))
        self.assertFalse(project_specific_homepage('innovosoltech.com', 'minapip1'))
        self.assertTrue(project_specific_homepage('widequran.com', 'widequran-mcp'))
        self.assertTrue(project_specific_homepage('symbolical.pracedru.dk', 'symbolical-app'))
        self.assertTrue(project_specific_homepage('doughellmann.com/projects/commandlineapp', 'CommandLineApp'))

    def test_source_links_take_priority_over_generic_homepage(self):
        choices = source_choices({'home_page': 'https://project.example', 'project_urls': {
            'Source Code': 'https://github.com/org/project', 'Issues': 'https://github.com/org/project/issues'}})
        self.assertEqual(choices[0][3], 'github.com/org/project')
        self.assertIsNone(canonical('mailto:owner@example.org'))

    def fixture(self, identity='demo', content=None):
        (self.base / 'archives').mkdir()
        path = self.base / 'archives/demo'
        body = content or ('def actual_function(x):\n    return x + 1\n' * 2000).encode()
        with tarfile.open(path, 'w:gz') as archive:
            for name, raw in {f'demo/PKG-INFO': f'Name: {identity}\nVersion: 1\n\n'.encode(),
                              'demo/LICENSE': b'MIT license evidence\n',
                              'demo/native.py': body, 'demo/short.py': b'x=1\n'}.items():
                member = tarfile.TarInfo(name)
                member.size = len(raw)
                archive.addfile(member, io.BytesIO(raw))
        metadata_path = self.base / 'metadata.json'
        metadata_path.write_text(json.dumps(dict(name='demo',release='1',archive_band='<64k',
            latest_sdist=dict(size=path.stat().st_size,url='https://files.pythonhosted.org/demo'),
            license_expression='MIT',license_classifiers=[])))
        return dict(project='demo',upstream='github.com/org/demo',metadata_path=metadata_path.relative_to(ROOT).as_posix()), body

    def test_complete_member_and_license_captured_counted_without_execution(self):
        selected, body = self.fixture()
        class Tokens:
            def count(self, text):
                return 40000
        class NoNetwork:
            used = 0
            def request(self, *args):
                raise AssertionError('Cached archive must not cause HTTP')
        row = process(self.base, selected, NoNetwork(), Tokens())
        self.assertEqual(row['status'], 'archive_scanned')
        self.assertEqual((row['large_count'],row['sampled_count'],row['long_count']), (1,1,1))
        item = row['items'][0]
        self.assertEqual((ROOT/item['raw_path']).read_bytes(), body)
        self.assertTrue((ROOT/item['clean_path']).is_file())
        self.assertTrue(row['license_members'][0]['raw_path'])
        self.assertFalse(item['accepted'])
        # A completed retry returns its existing record; it does not call the tokenizer again.
        self.assertEqual(process(self.base, selected, NoNetwork(), None), row)
        with self.assertRaisesRegex(ValueError, 'source evidence'):
            process(self.base, dict(selected,upstream='github.com/other/demo'), NoNetwork(), None)
        meta = ROOT / selected['metadata_path']
        data = json.loads(meta.read_text())
        data['latest_sdist']['url'] += '-other'
        meta.write_text(json.dumps(data))
        with self.assertRaisesRegex(ValueError, 'source evidence'):
            process(self.base, selected, NoNetwork(), None)

    def test_identity_failure_and_no_large_members_are_distinct(self):
        selected, _ = self.fixture(identity='different')
        row = process(self.base, selected, type('Network',(),{'used':0})(), None)
        self.assertEqual(row['status'],'archive_identity_unconfirmed')
        self.assertEqual(row['sampled_count'],0)

    def test_tokenizer_failure_leaves_raw_evidence_without_clean_suffix(self):
        selected, _ = self.fixture()
        class Tokens:
            def count(self, text):
                raise ValueError('fixture count failure')
        row = process(self.base, selected, type('Network',(),{'used':0})(), Tokens())
        self.assertEqual(row['items'][0]['status'],'member_failed')
        self.assertTrue((ROOT/row['items'][0]['raw_path']).is_file())
        self.assertEqual(list((self.base/'samples').rglob('*.clean.txt')),[])

    def test_oversize_archive_is_unknown_not_scanned_zero_yield(self):
        selected, _ = self.fixture()
        path = ROOT/selected['metadata_path']
        metadata = json.loads(path.read_text())
        metadata['latest_sdist']['size'] = 25_000_001
        path.write_text(json.dumps(metadata))
        row = process(self.base, selected, type('Network',(),{'used':0})(), None)
        self.assertEqual(row['status'],'archive_over_25mb_unmeasured')
        self.assertNotIn('archive',row)


if __name__ == '__main__':
    unittest.main()
