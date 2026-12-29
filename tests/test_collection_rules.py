"""False-positive boundaries and real language labels, without network access."""
import json
import unittest
from unittest.mock import Mock

from datacollect import pr_checks, repo_checks
from datacollect import assembly, reference
from datacollect.source_filter import LANGUAGES, language_for
from datacollect.verify_package import KNOWN_LANGUAGES
from tests.assembly_fixtures import material, row_for


class CollectionRulesTests(unittest.TestCase):
    def reason(self, before, after, *, path='src/main.py', title='Fix typo'):
        diff = '@@ -1 +1 @@\n-' + before + '\n+' + after + '\n'
        return pr_checks.trivial_pr_reason(title, 'developer', [(path, diff)],
                                          {pr_checks.change_kind('modified', diff): 1})

    def test_typo_titles_do_not_prove_code_similarity_or_literal_equivalence(self):
        self.assertIsNone(self.reason('return expected_value', 'return unexpected_value'))
        self.assertIsNone(self.reason('mode = "read"', 'mode = "head"'))
        self.assertIsNone(self.reason('message = "a b"', 'message = "ab"'))
        self.assertIsNone(self.reason('print("yes")', '    print("yes")', title='Format code'))
        self.assertEqual(self.reason('# spelling errror', '# spelling error'), 'trivial_typo_or_comment')
        self.assertEqual(self.reason('print( 1 )', 'print(1)'), 'trivial_whitespace_or_empty')

    def test_non_python_format_proof_preserves_literals_tokens_and_lines(self):
        self.assertEqual(self.reason('const x = call( 1 );', 'const x=call(1);', path='main.ts'),
                         'trivial_whitespace_or_empty')
        for before, after in [('const x="a b";', 'const x="ab";'),
                              ('a + + b;', 'a ++ b;'), ('return\nvalue;', 'return value;'),
                              ('const x = ` a b `;', 'const x = ` ab `;')]:
            self.assertIsNone(self.reason(before, after, path='main.ts', title='Format code'))

    def test_groovy_and_additional_languages_use_own_byte_total(self):
        for path, expected in [('build.groovy', 'Groovy'), ('Jenkinsfile', 'Groovy'),
                               ('logic.fs', 'F#'), ('src/lib.nim', 'Nim'), ('src/main.adb', 'Ada')]:
            with self.subTest(path=path):
                self.assertEqual(language_for(path), expected)
                self.assertIn(expected, LANGUAGES)
                self.assertIn(expected, KNOWN_LANGUAGES)
        data = material()
        data['files'][0].update(path='logic.groovy', text='class Logic { def calculate() { return 42 } }\n')
        data['files'][0]['size'] = len(data['files'][0]['text'].encode())
        _, note = assembly.build(row_for(data), json.dumps(data).encode())
        self.assertEqual(note['primary_language'], 'Groovy')

    def test_post_check_keeps_unknown_noise_and_short_hard_with_low_density_observed(self):
        gate = Mock()
        gate.NZ.residual_noise.return_value = None
        record = dict(text='1 2 3', meta=dict(primary_language='Groovy', token_count=32000))
        self.assertIsNone(repo_checks.post_issue(gate, record))
        self.assertTrue(reference.density_signal(record['text'], 32000))
        record['meta']['primary_language'] = 'made-up-language'
        self.assertIn('unknown_lang:', repo_checks.post_issue(gate, record))
        record['meta']['primary_language'] = 'Groovy'
        record['meta']['token_count'] = 31999
        self.assertEqual(repo_checks.post_issue(gate, record), 'token<min')
        record['meta']['token_count'] = 32000
        gate.NZ.residual_noise.return_value = 'real residue'
        self.assertEqual(repo_checks.post_issue(gate, record), 'noise')
