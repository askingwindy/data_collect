"""Offline remaining-source discovery: object boundaries, scope and history."""
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from scripts.remaining_sources import FIELDS, PROJECTS, business_key, main, run, select_remaining, source_row
from scripts.sample_sources import write_csv
from datacollect.pipeline import manifest


class RemainingSourcesTests(unittest.TestCase):
    spec = PROJECTS[-1]

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.folder = Path(self.temp.name)
        self.inventory = self.folder / 'inventory'
        self.inventory.mkdir()
        self.output = self.folder / 'remaining.csv'
        self.evidence = self.folder / 'evidence'
        self.history = self.folder / 'historical.csv'
        write_csv(self.history, FIELDS, [])

    def cache(self, entries, spec=None, **changes):
        spec = spec or self.spec
        data = dict(project=spec['project'], tag=spec['tag'],
                    archive_url=f'https://codeload.github.com/{spec["project"]}/tar.gz/refs/tags/{spec["tag"]}',
                    entries=entries)
        data.update(changes)
        (self.inventory / (spec['project'].replace('/', '_') + '.json')).write_text(json.dumps(data), encoding='utf-8')

    @staticmethod
    def entry(path, size=64000, kind='file'):
        return dict(native_key=path, bytes=size, kind=kind)

    def select(self, history=None, minimum=64000):
        with patch('scripts.remaining_sources.PROJECTS', [self.spec]):
            return select_remaining(self.inventory, [self.history] if history is None else history, minimum)

    def test_scope_exact_boundaries_and_history_ignores_tag(self):
        entries = [self.entry('src/short.go', 63999), self.entry('src/minimum.go'),
                   self.entry('src/maximum.go', 2000000), self.entry('src/too_big.go', 2000001),
                   self.entry('src/vendor/external.go'), self.entry('src/testdata/input.go'),
                   self.entry('src/manual.txt'), self.entry('docs/outside.go'),
                   self.entry('src/directory.go', kind='directory'), self.entry('src/old.go')]
        self.cache(list(reversed(entries)))
        old = source_row(self.spec, entries[-1])
        old['url'] = old['url'].replace('go1.23.4', 'go1.22.0')
        write_csv(self.history, FIELDS, [old])
        rows, previous, report = self.select()
        self.assertEqual([row['native_key'] for row in rows], ['src/maximum.go', 'src/minimum.go'])
        self.assertEqual(previous[0]['native_key'], 'src/old.go')
        self.assertIn('/go1.23.4/', rows[0]['url'])
        self.assertIn('/go1.23.4/LICENSE', rows[0]['rights_url'])
        self.assertEqual(rows[0]['domain'], self.spec['domain'])
        self.assertEqual(rows[0]['primary_language'], 'Go')
        totals = report['totals']
        self.assertEqual((totals['inventory_rows'], totals['in_scope_rows'], totals['large_rows']), (10, 4, 3))
        self.assertEqual((totals['historical_rows'], totals['remaining_rows'], totals['remaining_bytes']), (1, 2, 2064000))
        self.assertEqual(report['source_requests'] + report['archive_requests'], 0)

    def test_historical_manifests_are_unioned_by_business_key(self):
        entry = self.entry('src/a.go')
        self.cache([entry])
        write_csv(self.history, FIELDS, [source_row(self.spec, entry)])
        other = self.folder / 'other.csv'
        write_csv(other, FIELDS, [source_row(self.spec, entry)])
        rows, previous, report = self.select([self.history, other])
        self.assertEqual(rows, [])
        self.assertEqual(len(previous), 1)
        self.assertEqual(report['unique_historical_objects'], 1)
        self.assertEqual(report['history'][1]['already_seen'], 1)
        write_csv(other, FIELDS, [source_row(self.spec, entry)] * 2)
        with self.assertRaisesRegex(ValueError, 'Repeated business key'):
            self.select([other])

    def test_bad_cache_keeps_other_independent_project_and_never_fetches(self):
        second = PROJECTS[2]
        self.cache([self.entry('src/a.go')], tag='other-tag')
        self.cache([self.entry('src/a.c')], spec=second)
        with patch('scripts.remaining_sources.PROJECTS', [self.spec, second]), \
                patch('urllib.request.urlopen', side_effect=AssertionError('Network forbidden')):
            rows, _, report = select_remaining(self.inventory, [self.history])
        self.assertEqual([row['project'] for row in rows], [second['project']])
        self.assertEqual(len(report['failures']), 1)
        self.assertEqual(report['failures'][0]['project'], self.spec['project'])

    def test_duplicate_paths_missing_and_invalid_cached_objects_are_reported(self):
        for entries in ([self.entry('src/a.go')] * 2, [self.entry('../src/a.go')],
                        [self.entry('src/a.go', -1)], [self.entry('src/a.go', True)]):
            with self.subTest(entries=entries):
                self.cache(entries)
                rows, _, report = self.select()
                self.assertEqual(rows, [])
                self.assertEqual(len(report['failures']), 1)
        next(self.inventory.iterdir()).unlink()
        self.assertEqual(len(self.select()[2]['failures']), 1)

    def test_cli_readback_evidence_and_idempotent_rerun(self):
        self.cache([self.entry('src/b.go', 128000), self.entry('src/a.go')])
        argv = ['--inventory', str(self.inventory), '--output', str(self.output),
                '--evidence', str(self.evidence), '--history', str(self.history)]
        with patch('scripts.remaining_sources.PROJECTS', [self.spec]), \
                patch('builtins.print'), patch('urllib.request.urlopen', side_effect=AssertionError('Network forbidden')):
            self.assertEqual(main(argv), 0)
            original = self.output.read_bytes()
            modified = self.output.stat().st_mtime_ns
            self.assertEqual(main(argv), 0)
        self.assertEqual(self.output.read_bytes(), original)
        self.assertEqual(self.output.stat().st_mtime_ns, modified)
        rows = manifest(self.output)
        self.assertEqual(len({business_key(row) for row in rows}), 2)
        report = json.loads((self.evidence / 'summary.json').read_text())
        self.assertEqual(report['totals']['remaining_bytes'], 192000)
        self.assertEqual(manifest(self.evidence / 'excluded_previous.csv'), [])

    def test_existing_manifest_and_historical_objects_are_not_overwritten(self):
        self.cache([self.entry('src/a.go')])
        with patch('scripts.remaining_sources.PROJECTS', [self.spec]):
            run(self.output, self.inventory, self.evidence, [self.history])
            original = self.output.read_bytes()
            self.cache([self.entry('src/b.go')])
            with self.assertRaisesRegex(ValueError, 'different manifest'):
                run(self.output, self.inventory, self.evidence, [self.history])
            with self.assertRaisesRegex(ValueError, 'historical source manifest'):
                run(self.history, self.inventory, self.evidence, [self.history])
        self.assertEqual(self.output.read_bytes(), original)
        with self.assertRaisesRegex(ValueError, 'positive'):
            self.select(minimum=0)


if __name__ == '__main__':
    unittest.main()
