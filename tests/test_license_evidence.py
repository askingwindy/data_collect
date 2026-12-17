"""Local licensing evidence remains an unsigned input to human review."""
import csv
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from datacollect.license_evidence import directory_materials, member_scope, publisher_terms


class LicenseEvidenceTests(unittest.TestCase):
    def test_scope_uses_actual_ancestors_not_common_prefix_or_archive_metadata(self):
        for declaration, expected in [('LICENSE', 'root'), ('source/LICENSE-CODE', 'ancestor'),
                                      ('source/mock/NOTICE', None), ('source2/NOTICE', None),
                                      ('META-INF/LICENSE', None)]:
            self.assertEqual(member_scope('source/main.py', declaration), expected)
        self.assertEqual(member_scope('source/main.py', 'META-INF/LICENSE', meta_inf=True),
                         'archive_declaration')
        for bad in ('/LICENSE', '../LICENSE', 'src\\LICENSE'):
            with self.assertRaises(ValueError):
                member_scope('source/main.py', bad)

    def test_directory_never_attributes_sibling_or_followed_files(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            evidence = root / 'evidence'
            for name in ('LICENSE', 'src/NOTICE', 'src/demo/LICENSE', 'aux/LICENSE'):
                p = evidence / name
                p.parent.mkdir(parents=True, exist_ok=True)
                p.write_text('retained evidence')
            outside = root / 'outside'
            outside.write_text('different release')
            (evidence / 'src/LICENSE').symlink_to(outside)
            report = directory_materials(root, 'src/object.py', evidence)
            self.assertEqual([(r['native_path'], r['status']) for r in report],
                             [('LICENSE', 'located_unreviewed'), ('src/LICENSE', 'unavailable'),
                              ('src/NOTICE', 'located_unreviewed')])

    def test_publisher_terms_requires_exact_object_binding_and_origin(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)
            (path / 'local.txt').write_text('terms evidence')
            url = 'https://example.org/docs/handbook'
            row = dict(source_url=url, terms_url='https://example.org/terms', local_path='local.txt')
            self.assertEqual(publisher_terms(path, url, row)['status'], 'located_unreviewed')
            for invalid in (dict(row, source_url=url + '-other'),
                            dict(row, terms_url='https://example.org.evil.invalid/terms'),
                            dict(row, terms_url='https://example.org:444/terms')):
                with self.assertRaises(ValueError):
                    publisher_terms(path, url, invalid)

    def test_cli_keeps_wrong_archive_revision_unsigned_and_pins_original_object(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            def write(path, data):
                target = root / path
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_text(data, encoding='utf-8')

            def write_csv(path, rows):
                with (root / path).open('w', newline='', encoding='utf-8') as stream:
                    out = csv.DictWriter(stream, fieldnames=list(rows[0]))
                    out.writeheader()
                    out.writerows(rows)

            archive = 'https://static.crates.io/crates/foo/foo-1.0.crate'
            url = archive + '#foo-1.0/src/base.rs'
            row = dict(batch='supply', source='crates.io', project='foo', path='src/base.rs',
                       raw_path='capture/raw/00001.txt', clean_path='capture/text/00001.txt',
                       tokens='35000', url=url)
            write(row['raw_path'], 'code')
            write('capture/licenses/0001.txt', 'LICENSE evidence')
            write_csv('capture/items.csv', [dict(row, status='counted', raw_bytes=4)])
            write('capture/source.json', json.dumps({'url': archive}))
            write('capture/report.json', json.dumps(dict(project='foo', archive_url=archive,
                   source_inventory_complete=True, license_files=[
                       dict(path='LICENSE', local_path='capture/licenses/0001.txt', bytes=16)])))
            bad = dict(row, raw_path='wrong/raw/00001.txt', clean_path='wrong/text/00001.txt',
                       url=url.replace('-1.0', '-2.0'))
            write(bad['raw_path'], 'code')
            write_csv('wrong/items.csv', [dict(bad, status='counted', raw_bytes=4)])
            # The catalog points at 2.0, but its retained evidence is actually 1.0.
            write('wrong/source.json', json.dumps({'url': archive}))
            write('wrong/report.json', json.dumps(dict(project='foo', archive_url=bad['url'].split('#')[0],
                  source_inventory_complete=True, license_files=[])))
            write_csv('plan.csv', [row, bad])
            write_csv('supply.csv', [row, bad])
            cmd = [sys.executable, 'scripts/prepare_rights_review.py',
                   '--root', folder, '--plan', str(root/'plan.csv'), '--supply', str(root/'supply.csv'),
                   '--output', str(root/'output')]
            report = json.loads(subprocess.check_output(cmd))
            self.assertEqual(report['by_batch']['supply'], {'located_unreviewed': 1, 'missing_or_unbound': 1})
            material = json.loads((root/'output/material-index.json').read_text())
            self.assertEqual(material[1]['issue'], 'archive URL, project or member mismatch')
            claims = list(csv.DictReader((root/'output/rights-labels-blank.csv').read_text().splitlines()))
            self.assertTrue(all(not r['rights_decision'] and not r['reviewer'] for r in claims))
            self.assertEqual(subprocess.check_output(cmd), subprocess.check_output(cmd))
