import json
import tempfile
import unittest
from pathlib import Path

from datacollect.screening import Candidate, compare_candidates, compare_candidate_pair, known_case_validation, retrieve_source_pairs
from scripts.screen_candidates import independent_pair_validation, iter_source_links


def body(name):
    return '\n'.join(f'{name}_{i:03d} = calculate_business_result({i})' for i in range(130))


class PairEvidenceTests(unittest.TestCase):
    def test_manual_labels_distinguish_automatic_miss_from_supplied_pair_hit(self):
        source, moved, distinct = (body(n) for n in ('source', 'moved', 'independent'))
        items = [Candidate('a', source, {'primary_language': 'Python'}),
                 Candidate('b', moved, {'primary_language': 'Python'}),
                 Candidate('c', distinct.replace('calculate_business_result', 'calculate_unrelated_value') + '\n# changed')]
        with tempfile.TemporaryDirectory() as folder:
            label_path = Path(folder) / 'labels.csv'
            label_path.write_text('left,right,label,reviewer,basis\na,b,near,R1,manual reading\n'
                                  'a,c,distinct,R2,manual reading\nb,c,unresolved,,\n'
                                  'a,missing,near,R1,manual reading\n')
            report = compare_candidates(items)
            mapped = retrieve_source_pairs(items, source_links=[('a', 'b', 'project_family')])
            self.assertEqual(mapped['pairs'][0]['action'], 'review_only')
            scored = independent_pair_validation(label_path, report, mapped, {c.ref: c for c in items}.__getitem__)
            self.assertEqual(scored['label_rows'], 4)
            self.assertEqual(scored['assessed_pairs'], 2)
            self.assertEqual(scored['automatic_retrieval']['false_negatives'], 1)
            self.assertEqual(scored['supplied_pair_recognition']['true_positives'], 1)
            self.assertEqual(scored['supplied_pair_recognition']['true_negatives'], 1)
            self.assertEqual([r['reason'] for r in scored['skipped']], ['not_labelled', 'body_not_available'])

    def test_source_link_evidence_stays_out_of_report_and_not_auto_reject(self):
        items = [Candidate('a', body('source'), {'primary_language': 'Python'}),
                 Candidate('b', body('target'), {'primary_language': 'Python'}),
                 Candidate('c', 'a distinct object')]
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / 'links.csv'
            path.write_text('left,right,basis,evidence\na,b,release_build_mapping,private receipt\n'
                            'a,c,dependency_mapping,another receipt\nx,c,project_family,private receipt\n')
            result = retrieve_source_pairs(items, max_pairs=1, source_links=iter_source_links(path))
            self.assertEqual(result['supplied_links_over_budget'], 1)
            self.assertEqual(result['supplied_links_unavailable'], 1)
            self.assertEqual(result['pairs'][0]['reasons'], ['supplied_release_build_mapping'])
            self.assertEqual(result['pairs'][0]['action'], 'review_only')
            self.assertNotIn('receipt', json.dumps(result))

    def test_preserve_literal_baseline_and_separate_retrieval_recognition(self):
        result = known_case_validation()
        self.assertEqual((result['true_positive_hits'], result['false_positives'], result['misses']), (4, 1, 1))
        automatic, paired = result['automatic_retrieval'], result['supplied_pair_recognition']
        self.assertEqual((automatic['true_positives'], automatic['false_positives'], automatic['false_negatives']), (4, 0, 1))
        self.assertEqual((paired['true_positives'], paired['false_positives'], paired['false_negatives']), (5, 0, 0))

    def test_long_comments_are_preserved_but_not_counted_as_logic(self):
        header = '\n'.join(f'/* shared license explanation line {n:03d} */' for n in range(140))
        left = Candidate('a', header + '\nfirst = compute_first_state(source)')
        right = Candidate('b', header + '\nsecond = validate_other_context(other)')
        pair = compare_candidates([left, right])['pairs'][0]
        self.assertEqual(pair['relation'], 'suspected_large_shared_body')
        context = pair['context_evidence']
        self.assertEqual(context['relation'], 'shared_context_only')
        self.assertEqual(context['left']['total_matched_lines'], 140)
        self.assertEqual(context['left']['logic_matched_lines'], 0)

    def test_identifiers_and_critical_numeric_operator_changes_stay_readable(self):
        left = '\n'.join(f'output_{n} = source_{n} * factor_{n} + 10' for n in range(140))
        right = '\n'.join(f'result_{n} = input_{n} * weight_{n} + 10' for n in range(140))
        pair = compare_candidate_pair(Candidate('a', left), Candidate('b', right))
        self.assertTrue(pair['consistent_rename_evidence'])
        self.assertTrue(pair['identifier_occurrences'])
        changed = right.replace('weight_70 + 10', 'weight_70 - 11')
        pair = compare_candidate_pair(Candidate('a', left), Candidate('b', changed))
        self.assertFalse(pair['consistent_rename_evidence'])
        self.assertIn(('10', '11'), {(x.get('left_original'), x.get('right_original')) for x in pair['key_differences']})
        self.assertIn(('+', '-'), {(x.get('left_original'), x.get('right_original')) for x in pair['key_differences']})

    def test_nonbijective_mapping_does_not_explain_renaming(self):
        left = '\n'.join('output = source * factor' for _ in range(140))
        right = '\n'.join('result = input * input' for _ in range(140))
        pair = compare_candidate_pair(Candidate('a', left), Candidate('b', right))
        self.assertTrue(pair['mapping_conflicts'])
        self.assertFalse(pair['consistent_rename_evidence'])

    def test_hex_preprocessor_and_unchanged_identifiers_are_not_renaming(self):
        for before, after in [('x = 0xA', 'y = 0xB'), ('x = x + 1', 'y = x + 1'),
                              ('#define VALUE 10', '#define LIMIT 11')]:
            pair = compare_candidate_pair(Candidate('a', '\n'.join([before] * 140)),
                                          Candidate('b', '\n'.join([after] * 140)))
            self.assertFalse(pair['consistent_rename_evidence'])
            self.assertTrue(pair['key_differences'] or pair['mapping_conflicts'])

    def test_unchanged_mapping_conflict_uses_aligned_line_numbers(self):
        for prefix, suffix in [([], ['// extra line']), (['// extra line', 'anchor()'], [])]:
            with self.subTest(prefix=prefix):
                anchor = ['anchor()'] if prefix else []
                left = '\n'.join(anchor + ['a = x + 1'] * 105 + ['z = x + 2'])
                right = '\n'.join(prefix + ['b = y + 1'] * 105 + ['z = x + 2'] + suffix)
                pair = compare_candidate_pair(Candidate('a', left), Candidate('b', right))
                self.assertTrue(any(
                    (c.get('left_original'), c.get('left_line'), c.get('right_line'))
                    == ('x', 106 + len(anchor), 106 + len(prefix))
                    for c in pair['mapping_conflicts']
                ))

    def test_cpp_include_and_pragma_are_declarations_not_comments(self):
        from datacollect.screening import line_roles
        self.assertEqual(line_roles('#include <stdio.h>\n#pragma once\n// comment\n', 'C++'),
                         ['declaration_context', 'declaration_context', 'comment_or_header'])

    def test_enhanced_output_routes_comment_only_pairs_out_of_large_body_queue(self):
        head = '\n'.join(f'# shared license explanatory sentence {n:03d}' for n in range(140))
        candidates = [Candidate('a', head + '\nx = original_body(one)'),
                      Candidate('b', head + '\ny = other_logic(two)')]
        pair = compare_candidates(candidates, separate_context=True)['pairs'][0]
        self.assertEqual(pair['baseline_relation'], 'suspected_large_shared_body')
        self.assertEqual(pair['relation'], 'shared_comment_template_context')

    def test_same_size_different_text_is_not_full_equal(self):
        result = compare_candidates([Candidate('a', 'value = 123\n'), Candidate('b', 'value = 124\n')])
        self.assertFalse(result['exact_groups'])


class SourcePairTests(unittest.TestCase):
    def test_fully_renamed_path_candidate_and_lookalike(self):
        from datacollect.screening import retrieve_source_pairs
        path = dict(source={'primary_language': 'Python'}, native_path='src/core/worker.py')
        left = '\n'.join(f'output_{n} = source_{n} * factor_{n} + 10' for n in range(140))
        right = '\n'.join(f'result_{n} = input_{n} * weight_{n} + 10' for n in range(140))
        other = right.replace('weight_70 + 10', 'weight_70 - 11')
        rows = retrieve_source_pairs([Candidate('a', left, **path), Candidate('b', right, **path),
                                      Candidate('c', other, **path)])['pairs']
        by_ref = {(r['left'], r['right']): r for r in rows}
        self.assertTrue(by_ref['a', 'b']['consistent_rename_evidence'])
        self.assertFalse(by_ref['a', 'b']['literal_body_evidence'])
        self.assertFalse(by_ref['a', 'c']['consistent_rename_evidence'])
        self.assertEqual(by_ref['a', 'c']['action'], 'path_only_no_body_evidence')
        self.assertNotIn('worker.py', str(rows))
        self.assertNotIn('weight_70', str(rows))

    def test_fanout_bounded_and_shallow_paths_ignored(self):
        from datacollect.screening import retrieve_source_pairs
        candidates = [Candidate(str(n), 'x', native_path='a/b/c') for n in range(3)]
        report = retrieve_source_pairs(candidates, max_bucket=2)
        self.assertEqual((report['oversized_buckets'], report['assessed_pairs']), (1, 0))
        for candidate in candidates:
            candidate.native_path = 'c'
        self.assertEqual(retrieve_source_pairs(candidates)['assessed_pairs'], 0)

class PythonPairLexingTests(unittest.TestCase):
    @staticmethod
    def compare(left, right):
        lang = {'primary_language': 'Python'}
        return compare_candidate_pair(Candidate('left', left, lang), Candidate('right', right, lang))

    def test_multiline_string_is_not_an_unchanged_name_reference(self):
        lhs = ''.join(f'out = name + {n}\n' for n in range(105))
        rhs = ''.join(f'result = renamed + {n}\n' for n in range(105))
        tail = 'evidence = """table.name=orders\nname in literal\n"""\n'
        r = self.compare(lhs + tail, rhs + tail)
        self.assertTrue(r['consistent_rename_evidence'])
        self.assertEqual(r['mapping_conflicts'], [])
        self.assertFalse(self.compare(lhs + tail, rhs + tail.replace('orders', 'items'))
                         ['consistent_rename_evidence'])

    @unittest.skipUnless(hasattr(__import__('tokenize'), 'FSTRING_START'), 'Requires split f-string tokens')
    def test_fstring_expression_names_align_and_literal_segments_do_not(self):
        lhs = ''.join(f'out = f"value {n} {{name}}"\n' for n in range(105))
        rhs = ''.join(f'result = f"value {n} {{renamed}}"\n' for n in range(105))
        self.assertTrue(self.compare(lhs, rhs)['consistent_rename_evidence'])
        self.assertFalse(self.compare(lhs, rhs.replace('value 70', 'other 70'))['consistent_rename_evidence'])
        self.assertFalse(self.compare(lhs, rhs.replace('{renamed}', '{renamed + 1}', 1))
                         ['consistent_rename_evidence'])

    def test_trailing_comment_edits_do_not_inflate_rename_evidence(self):
        lhs = 'out = name + 1\n' + 'z = n  # comment a\n' * 105
        rhs = 'result = renamed + 1\n' + 'z = n  # comment b\n' * 105
        result = self.compare(lhs, rhs)
        self.assertEqual(len(result['identifier_occurrences']), 2)
        self.assertFalse(result['consistent_rename_evidence'])

    def test_multiline_string_body_difference_without_any_rename_is_reported(self):
        lhs = 'data = """fixed start\nold body\nfixed end"""\n'
        rhs = lhs.replace('old body', 'new body')
        result = self.compare(lhs, rhs)
        self.assertEqual(result['identifier_occurrences'], [])
        self.assertTrue(any(diff['kind'] == 'changed_token_sequence' and
                            diff['left'] == [1, 3] and diff['right'] == [1, 3]
                            for diff in result['key_differences']))

    def test_unknown_python_lexing_cannot_assert_a_rename(self):
        lhs = ('out = name + 1\n' * 105) + '"""unclosed'
        rhs = ('result = renamed + 1\n' * 105) + '"""unclosed'
        r = self.compare(lhs, rhs)
        self.assertEqual(r['lexical_mode'], 'python_unresolved')
        self.assertFalse(r['consistent_rename_evidence'])



if __name__ == '__main__':
    unittest.main()
