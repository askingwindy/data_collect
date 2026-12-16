import csv
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from datacollect.screening import compare_candidates
from datacollect.store import WORK
from datacollect.text import clean
from scripts.reactor_yield import analyze, suffix_match


class FixtureCounter:
    def count(self, text):
        return 100 if text.startswith('SHORT') else 33000


class ReactorYieldTests(unittest.TestCase):
    def setUp(self):
        folder = WORK / 'reactor/yield/tests'
        folder.mkdir(parents=True, exist_ok=True)
        self.temporary = tempfile.TemporaryDirectory(dir=folder)
        self.addCleanup(self.temporary.cleanup)
        self.base = Path(self.temporary.name)
        self.new, self.old = [], []
        self.current = []
        self.files = []

    def body(self, label):
        return f'// Independent {label} implementation\nclass Example {{\n    int calculate() {{ return original_{label}(); }}\n}}\n'

    def new_item(self, text, project='project-a', path=None, module='module-a', **overrides):
        n = len(self.new) + 1
        raw_path, clean_path = f'raw/new-{n}.txt', f'clean/new-{n}.txt'
        for value, data in [(raw_path, text.encode()), (clean_path, clean(text.encode())[0].encode())]:
            target = self.base / value
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(data)
        row = dict(project=project, module=module, path=path or f'tag/{module}/src/main/java/org/new/Item{n}.java',
                   raw_path=raw_path, clean_path=clean_path, tokens=FixtureCounter().count(clean(text.encode())[0]),
                   raw_bytes=len(text.encode()), url=f'https://example.invalid/{project}/native-{n}')
        row.update(overrides)
        self.new.append(row)
        return row

    def historical(self, text, project='project-a', native='org/old/Legacy.java', write=True):
        n = len(self.old) + 1
        target = f'history/old-{n}.txt'
        if write:
            path = self.base / target
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text)
        row = dict(project=project, upstream=f'https://github.com/org/{project}', path=native,
                   clean_path=target, tokens=33000)
        self.old.append(row)
        return row

    def write_csv(self, path, rows, fields):
        path = self.base / path
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open('w', newline='') as stream:
            writer = csv.DictWriter(stream, fieldnames=fields)
            writer.writeheader()
            writer.writerows(rows)
        return path

    def run_analysis(self):
        optional = sorted({key for row in self.new for key in row} - {'project', 'module', 'path', 'raw_path', 'clean_path', 'tokens', 'raw_bytes', 'url'})
        manifest = self.write_csv('work/reactor/collection/items.csv', self.new,
                                  ['project', 'module', 'path', 'raw_path', 'clean_path', 'tokens', 'raw_bytes', 'url'] + optional)
        self.write_csv('work/net/maven/items.csv', self.old, ['project', 'upstream', 'path', 'clean_path', 'tokens'])
        current = self.base / 'work/net/review/current-paths.tsv'
        current.parent.mkdir(parents=True, exist_ok=True)
        current.write_text('item_id\ttext_location\n' + ''.join(f'{n}\t{p}\n' for n, p in self.current))
        (current.parent / 'screen-files.txt').write_text(''.join(p + '\n' for p in self.files))
        self.output = self.base / 'work/reactor/yield/output'
        with patch('scripts.reactor_yield.compare_candidates', wraps=compare_candidates) as comparison:
            summary = analyze(self.base, manifest, self.output, FixtureCounter())
            self.assertEqual(comparison.call_count, 1)
            self.assertTrue(all(c.ref.startswith('new_csv:') for c in comparison.call_args.args[0]))
        self.items = json.loads((self.output / 'items.json').read_text())
        return summary

    def test_exact_history_wins_even_across_projects(self):
        body = self.body('alpha')
        self.historical(body, project='unrelated-history')
        self.new_item(body, project='different-new')
        summary = self.run_analysis()
        self.assertEqual(self.items[0]['status'], 'exact_historical_text')
        self.assertEqual(summary['pending_technical_license_upper_bound'], 0)
        self.assertEqual(summary['comparison']['history_history_comparisons'], 0)

    def test_same_name_same_size_different_full_text_is_not_deduplicated(self):
        self.historical(self.body('alpha'), native='org/old/Item.java')
        row = self.new_item(self.body('bravo'), path='tag/core/src/main/java/org/new/Item.java')
        self.assertEqual(len(self.body('alpha')), len(self.body('bravo')))
        summary = self.run_analysis()
        self.assertFalse(self.items[0]['exact_history'])
        self.assertFalse(self.items[0]['path_history'])
        self.assertTrue(self.items[0]['basename_hints'])
        self.assertEqual(summary['pending_technical_license_upper_bound'], 1)

    def test_source_root_variant_is_deferred_not_declared_duplicate(self):
        self.historical(self.body('alpha'), native='org/same/Item.java')
        self.new_item(self.body('bravo'), project='org/project-a', path='tag/module/src/main/java/org/same/Item.java')
        summary = self.run_analysis()
        self.assertTrue(self.items[0]['path_history'])
        self.assertFalse(self.items[0]['exact_history'])
        self.assertEqual(self.items[0]['status'], 'deferred_path_near_or_quality')
        self.assertEqual(summary['pending_technical_license_upper_bound'], 0)
        self.assertTrue(suffix_match('org/same/Item.java', 'tag/module/src/main/java/org/same/Item.java'))
        self.assertFalse(suffix_match('org/same/item.java', 'org/same/Item.java'))

    def test_same_new_body_one_representative_across_projects(self):
        for project in ('a', 'a', 'b'):
            self.new_item(self.body('alpha'), project=project)
        summary = self.run_analysis()
        self.assertEqual(summary['pending_technical_license_upper_bound'], 1)
        self.assertEqual(sum(r['status'] == 'exact_new_copy_not_counted' for r in self.items), 2)
        self.assertEqual(len({r['exact_new_representative'] for r in self.items}), 1)

    def test_qualified_representative_not_first_path_doubt_copy(self):
        self.historical(self.body('alpha'), native='org/same/Item.java')
        self.new_item(self.body('bravo'), path='tag/core/src/main/java/org/same/Item.java')
        self.new_item(self.body('bravo'), path='tag/other/src/main/java/org/independent/Other.java')
        summary = self.run_analysis()
        self.assertEqual(summary['pending_technical_license_upper_bound'], 1)
        self.assertEqual(self.items[0]['exact_new_representative'], self.items[1]['ref'])

    def test_new_large_literal_overlap_with_history_has_actual_ranges(self):
        rows = [f'    calculation_{n:03d} = original_input_{n:03d} * scaling_factor_{n:03d};' for n in range(140)]
        self.historical('\n'.join(rows) + '\n')
        changed = list(rows)
        changed[70] = '    calculation_070 = revised_input_070 * scaling_factor_070;'
        self.new_item('\n'.join(changed) + '\n')
        summary = self.run_analysis()
        overlap = json.loads((self.output / 'overlap.json').read_text())['pairs'][0]
        self.assertEqual(overlap['relation'], 'suspected_large_shared_body')
        self.assertEqual(overlap['left_difference_ranges'], [[71, 71]])
        self.assertEqual(summary['pending_technical_license_upper_bound'], 0)

    def test_small_shared_header_is_recorded_without_whole_body_deduplication(self):
        header = '\n'.join(f'// Shared license explanatory paragraph line number {n:03d}' for n in range(26))
        self.historical(header + '\n' + self.body('alpha'))
        self.new_item(header + '\n' + self.body('bravo'))
        summary = self.run_analysis()
        pair = json.loads((self.output / 'overlap.json').read_text())['pairs'][0]
        self.assertEqual(pair['relation'], 'shared_header_context')
        self.assertGreaterEqual(pair['blocks'][0]['lines'], 26)
        self.assertEqual(summary['pending_technical_license_upper_bound'], 1)

    def test_history_physical_aliases_read_once_not_recomputed_against_each_other(self):
        old = self.historical(self.body('alpha'))
        self.current.append((1, old['clean_path']))
        self.files.append(old['clean_path'])
        self.new_item(self.body('bravo'))
        summary = self.run_analysis()
        self.assertEqual(summary['history_unique_files'], 1)
        self.assertEqual(summary['comparison']['history_files_read'], 1)
        history = json.loads((self.output / 'history.json').read_text())
        self.assertEqual(len(history[0]['aliases']), 3)

    def test_failure_and_missing_history_are_retained_other_objects_continue(self):
        self.historical(self.body('alpha'), write=False)
        bad = self.new_item(self.body('bravo'))
        (self.base / bad['raw_path']).unlink()
        self.new_item(self.body('delta'))
        summary = self.run_analysis()
        self.assertEqual(self.items[0]['status'], 'verification_failed')
        self.assertEqual(self.items[1]['status'], 'pending_technical_license_review_upper_bound')
        self.assertFalse(summary['historical_scope_complete'])
        self.assertEqual(summary['upper_bound_status'], 'provisional_history_incomplete')
        self.assertEqual(len(summary['history_errors']), 1)

    def test_count_and_final_body_mismatch_not_added_to_upper_bound(self):
        self.new_item(self.body('alpha'), tokens=33001)
        item = self.new_item(self.body('bravo'))
        (self.base / item['clean_path']).write_text(self.body('delta'))
        summary = self.run_analysis()
        self.assertEqual(summary['pending_technical_license_upper_bound'], 0)
        self.assertIn('token_count_mismatch', self.items[0]['errors'])
        self.assertIn('clean_body_differs_from_cleaned_original', self.items[1]['errors'])

    def test_quality_hints_are_holds_not_rejection_and_short_is_separate(self):
        self.new_item('// File generated by example\n' + self.body('alpha'))
        self.new_item('SHORT native original\n')
        summary = self.run_analysis()
        self.assertEqual(self.items[0]['status'], 'deferred_path_near_or_quality')
        self.assertTrue(self.items[0]['quality_findings'])
        self.assertEqual(len(self.items), 1)
        self.assertEqual(summary['by_project']['project-a']['status_counts']['lt32000'], 1)
        self.assertEqual(summary['by_project']['project-a']['reported_short_not_recomputed'], 1)
        self.assertEqual(summary['accepted_or_delivered'], 0)

    def test_conflicting_rows_for_same_original_are_not_new_samples(self):
        self.new_item(self.body('alpha'), path='org/same/Item.java')
        self.new_item(self.body('bravo'), path='org/same/Item.java')
        summary = self.run_analysis()
        self.assertEqual(summary['pending_technical_license_upper_bound'], 0)
        self.assertTrue(all('conflicting_new_records_for_same_native_object' in r['holds'] for r in self.items))

    def test_reported_short_scope_is_reused_without_reopening_missing_body(self):
        row = self.new_item('SHORT original already counted\n')
        (self.base / row['raw_path']).unlink()
        (self.base / row['clean_path']).unlink()
        summary = self.run_analysis()
        project = summary['by_project']['project-a']
        self.assertEqual(project['reported_short_not_recomputed'], 1)
        self.assertEqual(project['token_recomputed'], 0)
        self.assertEqual(summary['comparison']['history_files_read'], 0)
        self.assertEqual(self.items, [])

    def test_input_role_hints_are_preserved_without_rejection_by_filename(self):
        self.new_item(self.body('alpha'), test_hint='True', generated_hint='False', third_party_hint='1')
        summary = self.run_analysis()
        self.assertEqual(self.items[0]['status'], 'pending_technical_license_review_upper_bound')
        self.assertEqual(self.items[0]['collection_hints'], {'test_hint': True, 'generated_hint': False, 'third_party_hint': True})
        project = summary['by_project']['project-a']
        self.assertEqual(project['pending_technical_license_upper_bound'], 1)
        self.assertEqual(project['pending_upper_bound_without_collection_or_path_hints'], 0)

    def test_collection_failure_is_retained_separate_from_revalidation_failure(self):
        self.new_item(self.body('alpha'), status='failed', tokens='', raw_path='', clean_path='',
                      failure='UnicodeDecodeError: source bytes not readable')
        summary = self.run_analysis()
        self.assertEqual(self.items[0]['status'], 'collection_failed')
        self.assertEqual(self.items[0]['failure_category'], 'UnicodeDecodeError')
        self.assertEqual(summary['by_project']['project-a']['collection_reported_failures'], 1)
        self.assertEqual(summary['by_project']['project-a']['verification_failures'], 0)


if __name__ == '__main__':
    unittest.main()
