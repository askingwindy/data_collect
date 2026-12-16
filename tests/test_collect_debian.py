import importlib.util
import io
import json
from pathlib import Path
import tarfile
import tempfile
import unittest
from unittest.mock import patch

SPEC = importlib.util.spec_from_file_location('collect_debian', Path(__file__).parents[1] / 'scripts/collect_debian.py')
mod = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(mod)


class TestDebianCollection(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        (mod.ROOT / 'work/net/debian').mkdir(parents=True, exist_ok=True)

    def test_upstream_identity_collapses_repository_variants(self):
        self.assertEqual(mod.identity('https://github.com/org/repo/tree/main'), 'github.com/org/repo')
        self.assertEqual(mod.identity('http://www.example.org/tool/index.html'), 'example.org/tool')
        self.assertEqual(mod.identity('https://gitlab.com/scilab/forge/flexdock/-/tree/master'), 'gitlab.com/scilab/forge/flexdock')

    def test_complete_native_member_and_budget_omission(self):
        class Counter:
            def count(self, text):
                return len(text)
        with tempfile.TemporaryDirectory(dir=mod.ROOT / 'work/net/debian') as temp:
            directory = Path(temp)
            path = directory / 'source.tar'
            with tarfile.open(path, 'w') as archive:
                for name, data in [('src/native.c', b'/* complete */\n' + b'int x;\n'*10000),
                                   ('src/small.c', b'int x;'), ('LICENSE', b'Example licence')]:
                    info = tarfile.TarInfo(name)
                    info.size = len(data)
                    archive.addfile(info, io.BytesIO(data))
            inv, items, rights = mod.inventory_archive(path, directory,
                {'project': 'test', 'upstream': 'example.org/test'}, Counter(), 'https://example.org/source.tar')
            self.assertEqual(len(inv), 3)
            self.assertEqual(len(items), 1)
            self.assertEqual(len(rights), 1)
            self.assertEqual((mod.ROOT / items[0]['raw_path']).read_bytes(),
                             b'/* complete */\n' + b'int x;\n'*10000)
            self.assertEqual(items[0]['tokens'], 70015)
            self.assertTrue(items[0]['clean_path'].endswith('.clean.txt'))
            old = mod.MAX_MEMBER
            try:
                mod.MAX_MEMBER = 64000
                inv, items, _ = mod.inventory_archive(path, directory,
                    {'project': 'test', 'upstream': 'example.org/test'}, Counter(), 'https://example.org/source.tar')
                self.assertEqual(items, [])
                self.assertEqual(inv[0]['status'], 'unmeasured_member_budget')
            finally:
                mod.MAX_MEMBER = old

    def test_repacked_release_is_not_guessed_as_upstream(self):
        entry = {'homepage': 'https://github.com/org/repo', 'archive_name': 'repo_1.2+dfsg.orig.tar.xz'}
        self.assertIsNone(mod.direct_url(entry))

    def test_qt_translation_is_reviewed_by_xml_content_not_ts_suffix(self):
        with tempfile.TemporaryDirectory(dir=mod.ROOT / 'work/net/debian') as temp:
            output = Path(temp)
            directory = output / 'qt'
            directory.mkdir()
            (directory / 'rights.json').write_text('[]')
            xml = '<?xml version="1.0"?><TS><context><message><source>Hello</source><translation>Bonjour</translation></message></context></TS>'
            items = []
            for n, text in enumerate([xml, 'export function work() { return 42; }']):
                sample = directory / str(n)
                sample.mkdir()
                raw, cleaned = sample / 'raw.txt', sample / 'body.clean.txt'
                raw.write_text(text)
                cleaned.write_text(text)
                items.append(dict(project='qt', upstream='example.org/qt', path=f'src/{n}.ts', tokens=32768,
                    raw_path=str(raw.relative_to(mod.ROOT)), clean_path=str(cleaned.relative_to(mod.ROOT))))
            mod.save(directory / 'report.json', dict(project='qt', items=items, source_kind='test', repack_risk='test'))
            mod.review_items(output)
            import csv
            with (output / 'review.csv').open() as stream:
                rows = list(csv.DictReader(stream))
            self.assertEqual(rows[0]['review_status'], '非实现')
            self.assertIn('qt_translation_xml', rows[0]['risks'])
            self.assertNotEqual(rows[1]['review_status'], '非实现')

    def test_replay_keeps_different_original_and_rejects_cache_source_change(self):
        with tempfile.TemporaryDirectory(dir=mod.ROOT / 'work/net/debian') as temp:
            directory = Path(temp)
            raw = directory / 'samples/1/raw.txt'
            raw.parent.mkdir(parents=True)
            raw.write_bytes(b'previous complete original')
            archive = directory / 'archive.tar'
            with tarfile.open(archive, 'w') as stream:
                data = b'int changed;\n' * 6000
                m = tarfile.TarInfo('native.c')
                m.size = len(data)
                stream.addfile(m, io.BytesIO(data))
            with self.assertRaisesRegex(ValueError, 'Existing file differs'):
                mod.inventory_archive(archive, directory, {'project': 'p', 'upstream': 'u'}, None, 'https://source')
            self.assertEqual(raw.read_bytes(), b'previous complete original')
            project = directory / 'p'
            project.mkdir()
            report = dict(project='p', homepage='https://original', url='https://original/source', archive_name='a', catalog_archive_bytes=10)
            mod.save(project / 'report.json', report)
            changed = dict(report, url='https://changed/source')
            with self.assertRaisesRegex(ValueError, 'Cached source identity differs'):
                mod.collect(changed, directory, None)
            self.assertEqual(json.loads((project / 'report.json').read_text()), report)

    def test_duplicate_archive_path_is_not_new_sample(self):
        class Counter:
            def count(self, text):
                return len(text)
        with tempfile.TemporaryDirectory(dir=mod.ROOT / 'work/net/debian') as temp:
            directory = Path(temp)
            archive = directory / 'archive.tar'
            with tarfile.open(archive, 'w') as stream:
                for data in [b'int first;\n' * 7000, b'int changed;\n' * 7000]:
                    m = tarfile.TarInfo('src/native.c')
                    m.size = len(data)
                    stream.addfile(m, io.BytesIO(data))
            inv, items, _ = mod.inventory_archive(archive, directory,
                {'project': 'p', 'upstream': 'u'}, Counter(), 'https://source')
            self.assertEqual(len(items), 1)
            self.assertEqual(inv[1]['status'], 'duplicate_path_conflicting_body')
            self.assertEqual(items[0]['archive_path_status'], 'duplicate_path_conflicting_body')
            self.assertEqual((mod.ROOT / items[0]['raw_path']).read_bytes(), b'int first;\n' * 7000)
            self.assertEqual((mod.ROOT / inv[1]['duplicate_raw_path']).read_bytes(), b'int changed;\n' * 7000)

    def test_unbound_existing_response_is_preserved_without_network(self):
        with tempfile.TemporaryDirectory(dir=mod.ROOT / 'work/net/debian') as temp:
            target = Path(temp) / 'archive.tar'
            target.write_bytes(b'previous response')
            requests = []
            with patch.object(mod, 'urlopen', side_effect=AssertionError('network must not run')):
                record = mod.get('https://different/source', target, 100, 'debian_orig_archive', requests)
            self.assertFalse(record['complete'])
            self.assertEqual(record['transferred_body_bytes'], 0)
            self.assertEqual(target.read_bytes(), b'previous response')

    def test_license_variants_and_subtree_notice_scope(self):
        for name in ['LICENSE_1_0.txt', 'COPYING.LESSER', 'COPYING3', 'BSL-1.0.txt', 'boost-license.txt', 'qtmmlwidget-license']:
            self.assertIsNotNone(mod.LICENSE.fullmatch(name), name)
        self.assertIsNone(mod.LICENSE.fullmatch('BoostManager.cpp'))
        root = dict(path='td/LICENSE_1_0.txt', **mod.license_scope('td/LICENSE_1_0.txt', 'td'))
        nested = dict(path='td/td/generate/tl-parser/LICENSE', **mod.license_scope('td/td/generate/tl-parser/LICENSE', 'td'))
        self.assertEqual(root['scope_kind'], 'project_root')
        self.assertEqual(nested['scope_kind'], 'subtree_only')
        self.assertEqual(mod.applicable_licenses('td/td/telegram/ChatManager.cpp', [root,nested]), [root])
        self.assertEqual(mod.applicable_licenses('td/td/generate/tl-parser/tl-parser.c', [root,nested]), [nested])
        self.assertEqual(mod.applicable_licenses('td/td/telegram/ChatManager.cpp', [nested]), [])

    def test_offline_license_audit_detects_technical_comment_damage_and_pecl_root(self):
        raw = ['// < 0x0000 at func1.Entry = 0x0000', '// contact: user@example.org']
        final = ['// < ANON_EMAIL_1 = 0x0000', '// contact: ANON_EMAIL_2']
        self.assertEqual(mod.technical_address_anonymization_lines(raw,final), [1])
        root = mod.project_archive_root([{'path':'redis-6.2.0/library.c'}], ['package.xml','redis-6.2.0/LICENSE','redis-6.2.0/library.c'])
        self.assertEqual(root,'redis-6.2.0')
        self.assertEqual(mod.license_scope('redis-6.2.0/LICENSE',root)['scope_kind'],'project_root')


if __name__ == '__main__':
    unittest.main()
