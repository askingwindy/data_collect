"""Account attribution is checked in the syntax of each rendered region."""
import unittest

from datacollect import pr_checks, repo_checks
from datacollect.source_filter import Mentions


class TwoLineMentions(unittest.TestCase):
    def test_docblock_copyright_tag_preserves_only_the_tag(self):
        source = '/**\n     * @copyright Example Foundation @realuser\n     * Contact @copyright\n     */'
        masked = Mentions('org/project').code(source, 'PHP')
        self.assertEqual(masked, source.replace('@realuser', '@ANON_USER_1')
                         .replace('Contact @copyright', 'Contact @ANON_USER_2'))
        for prefix in ('// ', '; * '):
            line = prefix + '@copyright Copyright (c) Example Foundation @realuser'
            self.assertEqual(Mentions('org/project').document(line, language='Text'),
                             line.replace('@realuser', '@ANON_USER_1'))
        java = ('/**\n     * Contact @realuser about {@code Type<T>} and {@code\n'
                '     * value}. Ping @realuser outside.\n     */')
        self.assertEqual(Mentions('org/project').code(java, 'Java'),
                         java.replace('@realuser', '@ANON_USER_1'))
        self.assertNotIn('@code', Mentions('org/project').code('/** Contact @code */', 'Java'))

    def test_source_and_document_syntax_do_not_hide_real_credits(self):
        source = ('// copyright 2024; import "@babel/core"\n/** @author ANON_USER_1 @license MIT */'
                  '\n/**\n     * @experimental\n     * See {@code value}.\n     */')
        doc = 'Use `@vitejs/plugin-react` and the JSDoc tag `@remarks`.'
        for checks in (repo_checks, pr_checks):
            def residual(code=source, gap='\n', document=doc):
                text = code + gap + document
                note = dict(code_spans=[(0, len(code), 'JavaScript')],
                            document_spans=[(len(code + gap), len(text))])
                return checks._residual_mentions(text, note, 'org/project', ['Markdown'])

            self.assertFalse(residual())
            self.assertTrue(residual(gap='\nCredit: @realuser\n'))
            self.assertTrue(residual(document='Contact `@realuser`.'))
            powershell = '## Maintainer: #team and @realuser'
            self.assertTrue(checks._residual_mentions(
                powershell, dict(code_spans=[(0, len(powershell), 'PowerShell')]), 'org/project', []))
            for line in ('// author: @realuser', 'const author = "@realuser";',
                         'const author = "Jane Doe (@realuser)";', 'const msg = "Contact me via @realuser";',
                         '// Author: Jane Doe'):
                self.assertTrue(residual(source + '\n' + line), line)

    def test_patch_annotations_need_code_context_and_preserve_account_checks(self):
        def residual(path, line, **data):
            diff = '@@ -0,0 +1 @@\n+' + line
            note = dict(patch_spans=[(0, len(diff))], patch_source_paths=[path])
            return pr_checks._residual_mentions(diff, note, 'org/project', [], data)

        for path, line in (('a.py', '@dataclass  # frozen model'),
                           ('A.java', '@Override public String toString() {'),
                           ('A.java', '    * @return the smaller of {@code a} and {@code b}'),
                           ('a.py', '    # Use the ``@wrap`` syntax.'),
                           ('a.ts', '@Injectable() export class Service {}'),
                           ('a.ts', 'import "@scope/pkg";'), ('A.swift', '@MainActor'),
                           ('A.swift', '@available(iOS 15, *)'),
                           ('a.ts', '/** @author ANON_USER_1 @param x */')):
            self.assertFalse(residual(path, line), line)
            self.assertTrue(residual(path, line + '\n+    // Contact @realuser'), line)
            self.assertTrue(residual(path, line + '\n-    // Contact me via @realuser'), line)
        self.assertTrue(residual('A.swift', '@available(*, message: "ask @realuser")'))
        self.assertTrue(residual('a.ts', '@Injectable("@realuser")'))
        self.assertTrue(residual('a.py', '@dataclass', comments=[dict(author='Dataclass')]))
        self.assertTrue(residual('a.ps1', '## Maintainer: #team and @realuser'))
