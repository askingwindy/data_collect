import csv
import contextlib
import importlib.util
import io
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location('probe_manuals', ROOT / 'scripts/probe_manuals.py')
probe = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(probe)


class FixedCounter:
    def count(self, text):
        return len(text)


class StandardsTests(unittest.TestCase):
    def test_extract_native_article_keeps_code_and_table_layout(self):
        parser = probe.GoArticle()
        parser.feed('<nav>Site links</nav><article class="Doc Article">'
                    '<ol>Breadcrumb</ol><h1>Manual</h1><div id="nav">Contents</div>'
                    '<p>Before <code>x &lt; y</code>.</p><pre>if x &lt; y {\n\tprintln(x)\n}\n</pre>'
                    '<table><tr><th>A</th><th>B</th></tr><tr><td>1</td><td>2</td></tr></table>'
                    '<script>danger</script><button>Run</button><h2 id="end">End</h2>'
                    '<p>Tail.</p></article><footer>Footer</footer>')
        body = parser.result()
        self.assertTrue(body.startswith('Manual\n'))
        for removed in ('Site links', 'Breadcrumb', 'Contents', 'danger', 'Run', 'Footer'):
            self.assertNotIn(removed, body)
        self.assertIn('if x < y {\n\tprintln(x)\n}\n', body)
        self.assertIn('\tA\tB\n', body)
        self.assertEqual(parser.pres, ['if x < y {\n\tprintln(x)\n}\n'])
        self.assertEqual(parser.headings, ['Manual', 'End'])
        self.assertTrue(body.endswith('Tail.\n'))

    def test_missing_or_unclosed_article_is_not_complete(self):
        for markup in ('<main><h1>Manual</h1></main>',
                       '<article class="Doc Article"><h1>Manual</h1>',
                       '<article class="Doc Article"><p>No title</p></article>',
                       '<article class="Doc Article"><h1>A</h1></article>'
                       '<article class="Doc Article"><h1>B</h1></article>'):
            parser = probe.GoArticle()
            parser.feed(markup)
            with self.subTest(markup=markup), self.assertRaises(ValueError):
                parser.result()

    def test_implicit_paragraph_end_does_not_lose_explicit_article_boundary(self):
        parser = probe.GoArticle()
        parser.feed('<article class="Doc Article"><h1>Manual</h1><p>Tail.</article><footer>Outside</footer>')
        self.assertEqual(parser.result(), 'Manual\n\nTail.\n')

    def fixture(self, directory, content=None):
        row = dict(source='Go', native_key='mem', category='memory_model',
                   url='https://go.dev/ref/mem', rights_url='https://go.dev/LICENSE',
                   start_marker='Manual', end_marker='Tail.')
        raw = content or b'<article class="Doc Article"><h1>Manual</h1><pre>x = 1\n\ty = 2\n</pre><p>Tail.</p></article>'
        (directory / 'mem.html').write_bytes(raw)
        meta = dict(url=row['url'], final_url=row['url'], status=200,
                    content_type='text/html', content_length=len(raw))
        (directory / 'mem.json').write_text(json.dumps(meta))
        return row, raw

    def test_offline_recompute_reads_full_cache_without_request(self):
        with tempfile.TemporaryDirectory() as temp:
            directory = Path(temp)
            row, raw = self.fixture(directory)
            with patch.object(probe, 'urlopen', side_effect=AssertionError('network forbidden')):
                first = probe.inspect(row, directory, FixedCounter(), offline=True)
                second = probe.inspect(row, directory, FixedCounter(), offline=True)
            self.assertEqual(second['request_count'], 0)
            self.assertEqual(second['received_body_bytes_this_run'], 0)
            self.assertEqual(first['tokens'], second['tokens'])
            self.assertTrue(second['clean_recomputed_equal'])
            self.assertTrue(all(second['checks'].values()))
            self.assertTrue(second['extraction']['all_pre_blocks_retained_exactly_before_privacy'])
            self.assertEqual((directory / 'mem.html').read_bytes(), raw)

    def test_cached_wrong_origin_or_partial_response_is_rejected(self):
        with tempfile.TemporaryDirectory() as temp:
            directory = Path(temp)
            row, _ = self.fixture(directory)
            meta_path = directory / 'mem.json'
            original = json.loads(meta_path.read_text())
            for update in ({'final_url': 'https://go.dev/ref/spec'},
                           {'final_url': 'https://example.org/ref/mem'},
                           {'status': 403}, {'content_length': 1}):
                meta_path.write_text(json.dumps(dict(original, **update)))
                with self.subTest(update=update), self.assertRaises(ValueError):
                    probe.inspect(row, directory, FixedCounter(), offline=True)

    def test_offline_missing_original_never_requests(self):
        with tempfile.TemporaryDirectory() as temp:
            row = dict(source='Go', native_key='mem', url='https://go.dev/ref/mem')
            with patch.object(probe, 'urlopen', side_effect=AssertionError('network forbidden')):
                with self.assertRaises(FileNotFoundError):
                    probe.obtain(row, Path(temp), offline=True)

    def test_repeat_does_not_replace_different_retained_clean_file(self):
        with tempfile.TemporaryDirectory() as temp:
            directory = Path(temp)
            row, _ = self.fixture(directory)
            path = directory / 'mem.clean.txt'
            path.write_text('different retained evidence\n')
            with self.assertRaises(ValueError):
                probe.inspect(row, directory, FixedCounter(), offline=True)
            self.assertEqual(path.read_text(), 'different retained evidence\n')

    def test_manifest_has_multiple_independent_document_families(self):
        with (ROOT / 'examples/standards.csv').open() as stream:
            rows = list(csv.DictReader(stream))
        self.assertEqual(len({r['url'] for r in rows}), len(rows))
        self.assertEqual(sum(r['source'] == 'RFC Editor' for r in rows), 8)
        self.assertEqual(sum(r['source'] == 'Go' for r in rows), 4)
        self.assertGreaterEqual(len({r['category'] for r in rows if r['source'] == 'RFC Editor'}), 3)

    def test_failed_object_is_retained_and_next_independent_object_continues(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            directory = root / 'go'
            directory.mkdir()
            row, _ = self.fixture(directory)
            missing = dict(row, native_key='spec', url='https://go.dev/ref/spec')
            manifest = root / 'manifest.csv'
            with manifest.open('w') as stream:
                writer = csv.DictWriter(stream, fieldnames=list(row))
                writer.writeheader()
                writer.writerows([missing, row])
            argv = ['probe_manuals.py', '--manifest', str(manifest), '--work', str(root), '--offline']
            with patch.object(probe.sys, 'argv', argv), patch.object(probe, 'CounterTokens', return_value=FixedCounter()), contextlib.redirect_stdout(io.StringIO()):
                probe.main()
            run = json.loads((root / 'runs.jsonl').read_text().splitlines()[-1])
            self.assertEqual(run['records'][0]['error'], 'FileNotFoundError')
            self.assertIn('candidate', run['records'][1])
            self.assertEqual(run['delivery_count'], 0)


if __name__ == '__main__':
    unittest.main()
