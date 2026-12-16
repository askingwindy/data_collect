"""Catalog counts and raw official manual processing without network or database."""
import io
import json
import lzma
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from scripts.probe_catalogs import (LibraryIndex, debian_catalog, debian_records,
                                    fetch, inspect_manual, page_band, rfc_catalog)


class CatalogTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.folder = Path(self.temp.name)

    def test_rfc_counts_native_ids_and_pages_not_tokens(self):
        path = self.folder / 'rfc.xml'
        path.write_text('''<rfc-index xmlns="https://www.rfc-editor.org/rfc-index">
        <bcp-entry><doc-id>BCP1</doc-id></bcp-entry>
        <rfc-entry><doc-id>RFC1</doc-id><page-count>200</page-count><format><file-format>TXT</file-format></format><obsoleted-by><doc-id>RFC2</doc-id></obsoleted-by></rfc-entry>
        <rfc-entry><doc-id>RFC2</doc-id><page-count>10</page-count></rfc-entry>
        <rfc-entry><doc-id>RFC3</doc-id></rfc-entry></rfc-index>''')
        report, rows = rfc_catalog(path)
        self.assertEqual(report['entries'], 3)
        self.assertEqual(report['page_bands'], {'200+': 1, '1-10': 1, 'unknown': 1})
        self.assertEqual((report['obsoleted_entries'], report['text_format_entries']), (1, 1))
        self.assertEqual(rows[0]['native_key'], 'RFC1')
        self.assertEqual([page_band(n) for n in (11, 49, 50, 99, 100, 199)], ['11-49', '11-49', '50-99', '50-99', '100-199', '100-199'])

    def test_debian_uses_package_names_and_paths_not_repeated_stanzas(self):
        stanza = '''Package: example
Homepage: https://example.org/
Directory: pool/main/e/example
Files:
 ignored 100000000 example_1.orig.tar.xz
 ignored 100 example_1.debian.tar.xz
Other-Checks:
 ignored 100000000 example_1.orig.tar.xz

'''
        data = stanza + stanza + 'Package: no-home\nDirectory: pool/main/n/no-home\nFiles:\n ignored 1000 no-home_1.orig-extra.tar.xz\n'
        rows = list(debian_records(io.StringIO(data)))
        self.assertNotIn('Other-Checks', rows[0])
        self.assertEqual(rows[0]['Files'][0], {'bytes': 100000000, 'name': 'example_1.orig.tar.xz'})
        path = self.folder / 'Sources.xz'
        with lzma.open(path, 'wt') as stream:
            stream.write(data)
        report, _ = debian_catalog(path)
        self.assertEqual(report['package_stanzas'], 3)
        self.assertEqual(report['unique_source_package_names'], 2)
        self.assertEqual(report['packages_with_homepage'], 1)
        self.assertEqual(report['original_archive_paths'], 2)
        self.assertEqual(report['original_archives_at_least_bytes']['100000000'], 1)
        self.assertEqual(report['original_archive_compressed_bytes'], 100001000)

    def test_library_directory_deduplicates_fragments_and_follows_official_source(self):
        parser = LibraryIndex()
        parser.feed('''<a class="reference internal" href="typing.html">typing</a>
        <a class="reference internal" href="typing.html#section">section</a>
        <a href="../tutorial/index.html">elsewhere</a>
        <a href="https://github.com/python/cpython/blob/3.15/Doc/library/index.rst?plain=1">Show source</a>''')
        result = parser.result()
        self.assertEqual(result['page_keys'], ['typing'])
        self.assertEqual(result['upstream_branch'], '3.15')
        with self.assertRaises(ValueError):
            LibraryIndex().result()

    def test_manual_cleaning_preserves_whole_native_file_and_flags_dependencies(self):
        path = self.folder / 'manual.rst'
        raw = b'Manual\r\n======\r\n\r\n.. include:: child.rst\r\n\r\n.. toctree::\r\n    :maxdepth: 1\r\n\r\nExample :ref:`other`\r\n\r\n.. code-block:: python\r\n\r\n    print("support@example.org")\r\n'
        path.write_bytes(raw)
        class Counter:
            def count(self, text):
                return len(text.split())
        record = inspect_manual(raw, dict(url='https://example.org/manual', status=200, content_length=len(raw)), path, Counter())
        self.assertTrue(all(record['checks'].values()))
        self.assertEqual(record['directives'], [{'kind': 'include', 'target': 'child.rst'}, {'kind': 'toctree', 'target': ''}])
        self.assertEqual(record['references'], 1)
        self.assertEqual(record['example_blocks'], 1)
        cleaned = Path(record['clean_path']).read_text()
        self.assertIn('    print("ANON_EMAIL_1")', cleaned)
        self.assertNotIn('support@example.org', cleaned)
        self.assertTrue(cleaned.endswith('\n'))

    def test_incomplete_response_and_cleaning_changes_cannot_replace_evidence(self):
        path = self.folder / 'manual.rst'
        body = self.folder / 'manual.clean.txt'
        meta = dict(url='https://example.org/manual', status=200, content_length=4)
        with self.assertRaisesRegex(ValueError, 'Incomplete'):
            inspect_manual(b'new', meta, path, None)
        self.assertFalse(body.exists())
        body.write_bytes(b'kept')
        with self.assertRaisesRegex(ValueError, 'differs'):
            inspect_manual(b'text', meta, path, None)
        self.assertEqual(body.read_bytes(), b'kept')

    def test_fetch_offline_uses_retained_url_and_never_network(self):
        path = self.folder / 'manual.rst'
        path.write_bytes(b'text')
        path.with_name(path.name + '.json').write_text(json.dumps(dict(url='https://example.org/a')))
        traffic = {'requests': 0, 'body_bytes': 0}
        with patch('scripts.probe_catalogs.urlopen', side_effect=AssertionError('Network forbidden')):
            raw, _ = fetch('https://example.org/a', path, traffic, offline=True)
            self.assertEqual(raw, b'text')
            with self.assertRaises(ValueError):
                fetch('https://example.org/b', path, traffic, offline=True)
            with self.assertRaises(FileNotFoundError):
                fetch('https://example.org/missing', self.folder / 'missing', traffic, offline=True)
        self.assertEqual(traffic['requests'], 0)


if __name__ == '__main__':
    unittest.main()
