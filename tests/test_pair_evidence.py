import unittest
from datacollect.screening import Candidate, compare_candidates, compare_candidate_pair, known_case_validation


class PairEvidenceTests(unittest.TestCase):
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


if __name__ == '__main__':
    unittest.main()
