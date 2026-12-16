import json
import tempfile
import unittest
from pathlib import Path

from datacollect.text import clean
from scripts.review_evidence import (change_evidence, changed_ranges, compiled_logic, context_scan,
                                     current_paths, logic_evidence, notices, observe, privacy)
from datacollect.store import WORK


class ReviewEvidenceTests(unittest.TestCase):
    def test_python_actual_definitions_exclude_strings_and_locate_calls_branches(self):
        text = '"def false_function(): return false_call()"\n\ndef helper(x):\n    return x\n\ndef actual(x):\n    if x:\n        return helper(x)\n    return 0\n'
        masked, regions, error = context_scan(text, 'Python')
        result = logic_evidence(text, 'Python', masked)
        self.assertIsNone(error)
        self.assertEqual(result['function_definition_count'], 2)
        self.assertEqual({f['name'] for f in result['functions']}, {'helper', 'actual'})
        self.assertEqual(result['calls'][0]['line'], 8)
        self.assertEqual(result['branches'][0]['line'], 7)
        self.assertEqual(result['reading_examples'][0]['calls'][0]['same_file_name_candidate_definitions'], [3])

    def test_masked_c_go_typescript_java_definitions(self):
        cases = {
            'C': '/* int false_def() { fake(); } */\nstatic int helper(int x) { return x; }\nint actual(int x) { if (x) { return helper(x); } return 0; }\n',
            'Go': 'package example\nfunc helper(x int) int { return x }\nfunc actual(x int) int { if x > 0 { return helper(x) }; return 0 }\n',
            'TypeScript': 'function helper(x: number): number { return x; }\nexport function actual(x: number): number { if (x) { return helper(x); } return 0; }\n',
            'Java': 'class Example {\nstatic int helper(int x) { return x; }\npublic int actual(int x) { if (x > 0) { return helper(x); } return 0; }\n}\n',
        }
        for language, text in cases.items():
            with self.subTest(language=language):
                masked, _, _ = context_scan(text, language)
                result = logic_evidence(text, language, masked)
                self.assertEqual({f['name'] for f in result['functions']}, {'helper', 'actual'})
                self.assertTrue(any(c['target'] == 'helper' and c['owner'] is not None for c in result['calls']))
                self.assertTrue(any(b['kind'] == 'if' for b in result['branches']))

    def test_exact_character_context_distinguishes_code_from_same_line_comment(self):
        raw, final = 'value = 1  # explanation\n', 'value = 2  # explanation\n'
        rm, rr, _ = context_scan(raw, 'Python')
        fm, fr, _ = context_scan(final, 'Python')
        changes = change_evidence(raw, final, rr, fr, notices(raw), rm, fm)
        self.assertEqual(changes[0]['raw_contexts'], ['code'])
        self.assertEqual(changes[0]['character_spans'][0]['raw_columns_zero_based'], [8, 9])

    def test_privacy_candidates_use_actual_token_context_not_trailing_comment(self):
        text = 'value = 13800000000  # unrelated explanation\n'
        _, regions, _ = context_scan(text, 'Python')
        candidates = privacy(text, regions)['candidates']
        number = next(c for c in candidates if c['category'] == 'unlabelled_mobile_candidate')
        self.assertEqual(number['contexts'], {'code_or_unclassified': 1})
        self.assertNotIn('13800000000', json.dumps(candidates))

    def test_privacy_change_inside_copyright_notice_has_no_plaintext(self):
        raw = b'/* Copyright Example Org\n * Contact: alice@example.invalid\n * Permission is hereby granted, free of charge\n */\nint x = 1;\n'
        final, _ = clean(raw)
        raw_text = raw.decode()
        rm, rr, _ = context_scan(raw_text, 'C')
        fm, fr, _ = context_scan(final, 'C')
        changes = change_evidence(raw_text, final, rr, fr, notices(raw_text), rm, fm)
        self.assertTrue(changes[0]['inside_notice_comment_or_string_block'])
        self.assertEqual(changes[0]['raw_contexts'], ['comment'])
        self.assertGreater(changes[0]['new_anonymization_markers'], 0)
        evidence = json.dumps({'changes': changes, 'privacy': privacy(raw_text, rr), 'notices': notices(raw_text)})
        self.assertNotIn('alice', evidence)
        self.assertNotIn('example.invalid', evidence)

    def test_multiline_string_change_and_different_line_count_ranges(self):
        raw = '"""Copyright notice\nContact: private@example.invalid\n"""\nvalue = 1\n'
        final, _ = clean(raw.encode())
        rm, rr, _ = context_scan(raw, 'Python')
        fm, fr, _ = context_scan(final, 'Python')
        change = change_evidence(raw, final, rr, fr, notices(raw), rm, fm)[0]
        self.assertEqual(change['raw_contexts'], ['string'])
        self.assertTrue(change['inside_notice_comment_or_string_block'])
        edits = changed_ranges('start\nend\n', 'start\ninserted\nend\n')
        self.assertEqual(edits[0]['operation'], 'insert')
        self.assertIsNone(edits[0]['raw'])
        self.assertEqual(edits[0]['final'], [2, 2])

    def test_license_families_are_only_notice_hints(self):
        text = '// SPDX-License-Identifier: Apache-2.0\n// This component derives from another implementation.\n// GNU Lesser General Public License\n'
        result = notices(text)
        self.assertEqual(set(result['license_families']), {'Apache-2.0', 'LGPL-family'})
        self.assertEqual(result['markers']['external_derivation']['count'], 1)
        self.assertIn('not a license determination', result['interpretation'])

    def test_numeric_tables_are_not_signature_prefixes(self):
        text = 'static final double[] DATA = {\n' + '    1.23456789012345d,\n' * 3000 + '};\n'
        masked, _, _ = context_scan(text, 'Java')
        result = compiled_logic(masked, 'Java')
        self.assertEqual(result['functions'], [])

    def test_authoritative_current_path_ignores_old_text_location(self):
        base = WORK / 'net/evidence/tests'
        base.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=base) as folder:
            folder = Path(folder)
            raw = folder / 'original.txt'
            target = folder / 'current.txt'
            old = folder / 'old.txt'
            raw.write_bytes(b'def actual():\n    return 1\n')
            target.write_bytes(raw.read_bytes())
            old.write_bytes(b'old different content')
            paths_file = folder / 'paths.tsv'
            paths_file.write_text(f'item_id\ttext_location\n373\t{target}\n')
            paths = current_paths(paths_file)
            obj = dict(id='dc-000000000373', text=target.read_text(), meta=dict(primary_language='Python', token_count=32768))
            audit = dict(item_id=373, project='org/project', native_key='code.py', expected_bytes=raw.stat().st_size, recomputed_tokens=32768)
            screening = {'core': ({}, {}), 'combined': ({}, {})}
            result = observe(obj, 1, audit, None, None, screening, None, raw, paths[373])
            self.assertTrue(result['integrity']['final_file_exactly_equals_preview'])
            self.assertTrue(result['integrity']['clean_raw_exactly_equals_final'])
            self.assertIsNone(result['review_conclusion'])
            missing = observe(obj, 1, audit, None, None, screening, None, raw, None)
            self.assertFalse(missing['integrity']['authoritative_current_path_available'])
            self.assertIsNone(missing['integrity']['final_file_exactly_equals_preview'])
            absent_raw = observe(obj, 1, audit, None, None, screening, None, folder / 'missing-original', paths[373])
            self.assertFalse(absent_raw['integrity']['raw_exists'])
            self.assertTrue(absent_raw['integrity']['final_file_exactly_equals_preview'])


if __name__ == '__main__':
    unittest.main()
