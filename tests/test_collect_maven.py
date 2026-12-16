"""Focused offline checks for the Maven panel's actual collection boundaries."""
import csv
import io
import json
from pathlib import Path
import tempfile
import unittest
import warnings
from unittest.mock import patch
import zipfile

from datacollect.text import clean
from scripts.collect_maven import (ROOT, Traffic, analyze, inventory, load_poms,
                                   pom_values, read_original, run, stratified_order,
                                   validate_saved_selection)


class MavenPanelTests(unittest.TestCase):
    def test_frozen_panel_has_one_hundred_independent_upstream_keys(self):
        with (ROOT / 'examples/maven_panel.csv').open() as stream:
            panel = list(csv.DictReader(stream))
        self.assertEqual(len(panel), 100)
        self.assertEqual(len({p['upstream'].lower().rstrip('/') for p in panel}), 100)
        self.assertFalse({'guava', 'spring', 'lucene', 'netty', 'commons-math', 'hadoop'} & {p['project'] for p in panel})

    def test_inventory_counts_complete_members_and_keeps_zero_large(self):
        data = io.BytesIO()
        with zipfile.ZipFile(data, 'w') as jar:
            jar.writestr('native/Native.java', b' ' * 64000)
            jar.writestr('native/Small.kt', b'package native\n')
            jar.writestr('resource.bin', b' ' * 128000)
        with zipfile.ZipFile(data) as jar:
            members = inventory(jar.infolist())
        source = [m for m in members if m['source']]
        self.assertEqual(len(source), 2)
        self.assertEqual([m['path'] for m in source if m['raw_bytes'] >= 64000], ['native/Native.java'])

    def test_strata_visit_each_candidate_once_without_length_selection(self):
        original = [dict(path=p, raw_bytes=size) for p, size in [('small-z', 64000), ('big', 900000), ('medium', 200000), ('small-a', 70000)]]
        selected = stratified_order(original)
        self.assertEqual([r['path'] for r in selected], ['small-a', 'medium', 'big', 'small-z'])
        self.assertEqual(sorted(r['path'] for r in selected), sorted(r['path'] for r in original))

    def test_repeated_archive_path_is_compared_by_complete_original_bytes(self):
        original = (ROOT / 'scripts/probe_maven.py').read_bytes()
        different = (ROOT / 'datacollect/text.py').read_bytes()
        for second in (original, different):
            data = io.BytesIO()
            with warnings.catch_warnings(), zipfile.ZipFile(data, 'w') as jar:
                warnings.simplefilter('ignore', UserWarning)
                jar.writestr('Original.java', original)
                jar.writestr('Original.java', second)
            with tempfile.TemporaryDirectory() as temp, zipfile.ZipFile(data) as jar:
                members = inventory(jar.infolist())
                self.assertEqual(len(members), 1)
                self.assertEqual(members[0]['occurrence_count'], 2)
                if second == original:
                    self.assertEqual(read_original(jar, members[0], Path(temp)), original)
                else:
                    with self.assertRaisesRegex(ValueError, 'different complete original bytes'):
                        read_original(jar, members[0], Path(temp))
                    self.assertEqual((Path(temp) / 'ambiguous/0/Original.java').read_bytes(), original)
                    self.assertEqual((Path(temp) / 'ambiguous/1/Original.java').read_bytes(), different)

    def test_pom_inheritance_uses_official_parent_and_retains_it(self):
        child = b'<project xmlns="http://maven.apache.org/POM/4.0.0"><parent><groupId>org.example</groupId><artifactId>parent</artifactId><version>1</version></parent></project>'
        parent = b'<project xmlns="http://maven.apache.org/POM/4.0.0"><scm><url>https://example.org/repo</url></scm><licenses><license><name>Example</name><url>https://example.org/license</url></license></licenses></project>'
        traffic = type('Traffic', (), {'fetch': unittest.mock.Mock(side_effect=[(child, {}), (parent, {})])})()
        with tempfile.TemporaryDirectory() as temp:
            directory = Path(temp)
            result = load_poms(dict(group='org.example', artifact='child', release='1', upstream='https://example.org/repo'), directory, traffic)
            self.assertEqual(result['licenses'][0]['name'], 'Example')
            self.assertEqual((directory / 'artifact.pom').read_bytes(), child)
            self.assertEqual((directory / 'parent-1.pom').read_bytes(), parent)
            self.assertEqual(len(result['chain']), 2)

    def test_clean_suffix_only_written_after_token_count_succeeds(self):
        body = (ROOT / 'scripts/probe_maven.py').read_bytes()
        native = dict(path='Original.java', raw_bytes=len(body))
        failing = type('Counter', (), {'count': unittest.mock.Mock(side_effect=ValueError('Tokenizer failed'))})()
        with tempfile.TemporaryDirectory() as temp:
            output = Path(temp)
            with self.assertRaisesRegex(ValueError, 'Tokenizer failed'):
                analyze(body, native, dict(project='probe', upstream='https://example.org/repo'), output, failing, '', 'https://example.org/source.jar')
            self.assertEqual((output / 'raw/Original.java').read_bytes(), body)
            self.assertFalse((output / 'clean/Original.java.clean.txt').exists())

    def test_budget_prevents_next_request_and_does_not_clear_failed_ledger(self):
        with tempfile.TemporaryDirectory() as temp:
            directory = Path(temp)
            entry = dict(url='https://example.org', body_bytes=100, failure='Retained previous failure')
            (directory / 'requests.jsonl').write_text(json.dumps(entry) + '\n')
            traffic = Traffic(directory, 100)
            with patch('scripts.collect_maven.urlopen', side_effect=AssertionError('Network forbidden')):
                with self.assertRaisesRegex(ValueError, 'budget exhausted'):
                    traffic.fetch('https://example.org')
            self.assertEqual(traffic.requests, 1)
            self.assertEqual(traffic.body_bytes, 100)
            self.assertEqual(json.loads((directory / 'requests.jsonl').read_text()), entry)

    def test_changed_frozen_coordinate_cannot_reuse_another_archives_cache(self):
        row = dict(project='original', upstream='https://example.org/project', group='org.example', artifact='native', release='1')
        saved = dict(project='original', upstream=row['upstream'], source_url='https://repo.maven.apache.org/maven2/org/example/native/1/native-1-sources.jar')
        self.assertEqual(validate_saved_selection(row, saved), saved['source_url'])
        changed = dict(row, release='2')
        with self.assertRaisesRegex(ValueError, 'differs from frozen selection'):
            validate_saved_selection(changed, saved)

    def test_partial_retry_only_processes_the_interrupted_member(self):
        row = dict(project='original', upstream='https://example.org/project', group='org.example', artifact='native', release='1')
        body = b'public class Native { int calculate(int x) { return x + 1; } }\n' * 1500
        data = io.BytesIO()
        with zipfile.ZipFile(data, 'w') as jar:
            for name in ('A.java', 'B.java', 'C.java'):
                jar.writestr(name, body)
        source_url = 'https://repo.maven.apache.org/maven2/org/example/native/1/native-1-sources.jar'
        base_item = dict(project='original', upstream=row['upstream'], raw_bytes=len(body), license='Example', url=source_url)
        old_items = [dict(base_item, path='A.java', status='measured', tokens=33000, raw_path='existing/raw/A.java', clean_path='existing/clean/A.java.clean.txt'),
                     dict(base_item, path='B.java', status='failed', failure='UnicodeDecodeError: original encoding', raw_path='existing/raw/B.java'),
                     dict(base_item, path='C.java', status='failed', failure='URLError: interrupted transport')]
        counter = type('Counter', (), {'count': unittest.mock.Mock(return_value=34000)})()
        with tempfile.TemporaryDirectory() as temp:
            out = Path(temp)
            (out / 'original').mkdir()
            with (out / 'selection.csv').open('w', newline='') as stream:
                writer = csv.DictWriter(stream, fieldnames=list(row))
                writer.writeheader()
                writer.writerow(row)
            saved = dict(project='original', upstream=row['upstream'], source_url=source_url, status='partial', body_bytes=100, requests=1, items=old_items)
            (out / 'original/summary.json').write_text(json.dumps(saved))
            with patch('scripts.collect_maven.CounterTokens', return_value=counter), \
                 patch('scripts.collect_maven.load_poms', return_value=dict(licenses=[], identity_clues=[])), \
                 patch('scripts.collect_maven.RangeArchive', return_value=type('Archive', (io.BytesIO,), {'size': len(data.getvalue())})(data.getvalue())), \
                 patch('scripts.collect_maven.urlopen', side_effect=AssertionError('Network forbidden')), patch('builtins.print'):
                result = run(out, Path('not-needed.json'))
            counter.count.assert_called_once()
            final = json.loads((out / 'original/summary.json').read_text())
            self.assertEqual(final['items'][0], old_items[0])
            self.assertEqual(final['items'][1], old_items[1])
            self.assertEqual(final['items'][2]['status'], 'measured')
            self.assertEqual(result['failed_member_count'], 1)
            self.assertIn('interrupted transport', (out / 'original/item_attempts.jsonl').read_text())


if __name__ == '__main__':
    unittest.main()
