"""Local licensing evidence remains an unsigned input to human review."""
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
