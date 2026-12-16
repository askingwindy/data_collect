"""Focused directory-only sampling checks; no network or trial database writes."""
import io
import tarfile
import tempfile
import unittest
from unittest.mock import patch
from pathlib import Path

from datacollect.pipeline import manifest
from scripts.sample_sources import BANDS, FIELDS, PROJECTS, band, evaluate, exclusion, list_archive, run, sample, write_csv


class SourceSamplingTests(unittest.TestCase):
    def test_failed_project_preserves_current_manifest_and_inventory(self):
        available = {'entries': [dict(native_key='src/example.go', bytes=42, kind='file')]}
        with tempfile.TemporaryDirectory() as temp, patch('scripts.sample_sources.PROJECTS', PROJECTS[-2:]), \
                patch('scripts.sample_sources.inventory', side_effect=[OSError('unavailable'), (available, 1, 50)]):
            folder = Path(temp)
            output = folder / 'chosen.csv'
            output.write_text('previous manifest')
            (folder / 'strata.csv').write_text('previous inventory')
            report = run(output, folder, 42, 8)
            self.assertEqual(len(report['failures']), 1)
            self.assertEqual(output.read_text(), 'previous manifest')
            self.assertEqual((folder / 'strata.csv').read_text(), 'previous inventory')
            self.assertEqual(manifest(folder / 'partial/chosen.csv')[0]['native_key'], 'src/example.go')

    def test_exact_byte_boundaries(self):
        for size, expected in [(1, BANDS[3]), (31999, BANDS[3]), (32000, BANDS[2]),
                               (63999, BANDS[2]), (64000, BANDS[1]),
                               (127999, BANDS[1]), (128000, BANDS[0])]:
            self.assertEqual(band(size), expected)
        with self.assertRaises(ValueError):
            band(0)

    def test_reproducible_independent_of_directory_order_no_repeated_objects(self):
        entries = [dict(native_key=f'src/{i:03}.go', bytes=size, kind='file')
                   for i, size in enumerate([1000] * 20 + [32000] * 20 + [64000] * 20 + [128000] * 20)]
        first, stats = sample(entries)
        second, other_stats = sample(list(reversed(entries)))
        self.assertEqual(first, second)
        self.assertEqual(stats, other_stats)
        self.assertEqual(len(first), 32)
        self.assertEqual(len({e['native_key'] for e in first}), 32)
        self.assertEqual([s['population'] for s in stats], [20] * 4)
        self.assertEqual([s['selected'] for s in stats], [8] * 4)
        self.assertNotEqual(first, sample(entries, seed=17)[0])

    def test_rare_and_empty_layers_all_counted(self):
        entries = [dict(native_key='a.c', bytes=128000), dict(native_key='b.c', bytes=1)]
        chosen, stats = sample(entries)
        self.assertEqual(chosen, entries)
        self.assertEqual([s['population'] for s in stats], [1, 0, 0, 1])
        self.assertEqual(sum(s['selected_bytes'] for s in stats), 128001)
        with self.assertRaises(ValueError):
            sample(entries + [entries[0]])

    def test_scope_does_not_remove_generated_or_table_names(self):
        spec = PROJECTS[5]
        for path in ['src/runtime/generated_table.go', 'src/runtime/tables_test.go']:
            self.assertEqual(exclusion(spec, dict(native_key=path, bytes=128000, kind='file')), '')
        for path in ['src/vendor/a/x.go', 'src/cmd/vendor/a/x.go', 'src/runtime/testdata/x.go']:
            self.assertTrue(exclusion(spec, dict(native_key=path, bytes=128000, kind='file')))
        self.assertEqual(exclusion(spec, dict(native_key='src/x.go', bytes=2000001, kind='file')),
                         'over_declared_single_file_limit')

    def test_archive_metadata_and_manifest_readback(self):
        data = io.BytesIO()
        with tarfile.open(fileobj=data, mode='w:gz') as archive:
            member = tarfile.TarInfo('go-go1.23.4/src/a.go')
            member.size = 3
            archive.addfile(member, io.BytesIO(b'abc'))
        data.seek(0)
        self.assertEqual(list_archive(data), [dict(native_key='src/a.go', bytes=3, kind='file')])
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'sample.csv'
            row = dict(channel='GitHub', project='golang/go', kind='code', native_key='src/a.go',
                       url='https://raw.githubusercontent.com/golang/go/go1.23.4/src/a.go',
                       rights_url='https://github.com/golang/go/blob/go1.23.4/LICENSE',
                       domain='Programming Language Toolchain', primary_language='Go',
                       type='完整源码', expected_bytes=3)
            write_csv(path, FIELDS, [row])
            self.assertEqual(manifest(path)[0]['native_key'], 'src/a.go')
            self.assertNotIn(b'\r', path.read_bytes())

    def test_estimation_keeps_failed_and_unregistered_draws(self):
        rows = [dict(channel='GitHub', project='x/y', kind='code', native_key=f'{i}.c',
                     expected_bytes=128000) for i in range(4)]
        strata = [dict(project='x/y', band=BANDS[0], population=100, selected=4)]
        measurements = [dict(rows[0], status='pending_review', token_count=40000),
                        dict(rows[1], status='rejected', token_count=12000),
                        dict(rows[2], status='failed', token_count=None)]
        report = evaluate(rows, strata, measurements)
        total = report['overall']
        self.assertEqual(total['selected'], 4)
        self.assertEqual(total['length_pass_observed'], 1)
        self.assertEqual(total['failed_or_interrupted'], 1)
        self.assertEqual(total['unresolved'], 2)
        self.assertIsNone(total['estimated_length_count'])
        self.assertEqual(total['weighted_observed_length_count'], 25)
        self.assertEqual(total['weighted_with_unknown_upper'], 75)
        self.assertEqual(total['possible_population_upper'], 99)

    def test_unsampled_population_and_broken_inventory_cannot_produce_estimates(self):
        row = dict(project='x/y', native_key='a.c', expected_bytes=128000)
        group = dict(project='x/y', band=BANDS[0], population=100, selected=0)
        self.assertIsNone(evaluate([], [group], [])['overall']['estimated_length_count'])
        self.assertEqual(evaluate([], [dict(group, population=0)], [])['overall']['estimated_length_count'], 0)
        for rows, groups in (([row], []), ([], [group, group]), ([row, row], [dict(group, selected=2)])):
            with self.assertRaises(ValueError):
                evaluate(rows, groups, [])

    def test_zero_sample_hits_do_not_claim_zero_population(self):
        rows = [dict(channel='GitHub', project='x/y', kind='code', native_key='a.c', expected_bytes=128000)]
        strata = [dict(project='x/y', band=BANDS[0], population=100, selected=1)]
        result = evaluate(rows, strata, [dict(rows[0], status='rejected', token_count=12000)])
        self.assertEqual(result['overall']['estimated_length_count'], 0)
        self.assertEqual(result['overall']['possible_population_upper'], 99)
        self.assertEqual(result['overall']['measured_population_fraction'], .01)


if __name__ == '__main__':
    unittest.main()
