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

    def test_insta_make_bat_and_inline_directives_positive_and_negative(self):
        # 1. Rust insta inline snapshots
        for line in (
            '    insta::assert_yaml_snapshot!(out, @r#"',
            '        .arg("sleep 3.0"), @r"',
            '        ]), @r"',
        ):
            m = Mentions('org/project')
            m.patch('tests/integration.rs', '+' + line)
            self.assertFalse(m.review_required, line)
        for bad in (
            '    insta::assert_snapshot!(out, @r" // @realuser',
            '    insta::assert_snapshot!(out, @r" // author Alice Smith',
        ):
            m = Mentions('org/project')
            m.patch('tests/integration.rs', '+' + bad)
            self.assertTrue(m.review_required, bad)

        # 2. Makefile and Batchfile silent command prefixes
        for path, line in (
            ('Makefile', '\t@NODE_ENV=test ./node_modules/.bin/mocha \\'),
            ('Makefile', '\t@ln -sf gotestsum bin/gotestsum'),
            ('docs/Makefile', '\t@echo "done"'),
            ('docs/make.bat', '@ECHO OFF'),
            ('scripts/build.cmd', '@set FOO=bar'),
        ):
            m = Mentions('org/project')
            m.patch(path, '+' + line)
            self.assertFalse(m.review_required, (path, line))
        for path, bad in (
            ('Makefile', '\t@echo "author @realuser"'),
            ('Makefile', '\t@echo @realuser'),
            ('docs/make.bat', '@ECHO @realuser'),
        ):
            m = Mentions('org/project')
            m.patch(path, '+' + bad)
            self.assertTrue(m.review_required, (path, bad))

        # 3. JS/TS inline ts directives, eslint config key, CSS dynamic key, type sentinels
        for path, line in (
            ('src/a.ts', '  ? // @ts-expect-error'),
            ('src/a.ts', '  : // @ts-ignore'),
            ('eslint.config.js', "      '@typescript-eslint': plugin,"),
            ('src/css.js', '    o[p] = n(i ? {["@keyframes " + p]: t} : t);'),
            ('src/hash.ts', "      key += '@null'"),
            ('src/hash.ts', "      _hash = '@nil'"),
            ('test/unit.test.tsx', "    expect(hash([undefined])).toEqual('@undefined,')"),
            ('src/vendor.js', '@license MIT'),
        ):
            m = Mentions('org/project')
            m.patch(path, '+' + line)
            self.assertFalse(m.review_required, (path, line))
        for path, bad in (
            ('src/a.ts', '  ? // @ts-expect-error @realuser'),
            ('src/a.ts', "      const handle = '@realuser'"),
            ('src/hash.ts', "      key += '@realuser'"),
        ):
            m = Mentions('org/project')
            m.patch(path, '+' + bad)
            self.assertTrue(m.review_required, (path, bad))

        # 4. YAML DSN, Go sql.Named, Eclipse XML formatter
        for path, line in (
            ('.github/workflows/tests.yml', '        run: DSN="root:@tcp(localhost:3306)/test" go test'),
            ('tests/query_test.go', '\tr = db.Select("COALESCE(age, @default)", sql.Named("default", 42))'),
            ('ide/eclipse.xml', '<setting id="org.eclipse.jdt.core.formatter.disabling_tag" value="@formatter:off"/>'),
        ):
            m = Mentions('org/project')
            m.patch(path, '+' + line)
            self.assertFalse(m.review_required, (path, line))
        for path, bad in (
            ('.github/workflows/tests.yml', '        run: echo @realuser'),
            ('tests/query_test.go', '\tr = db.Select("COALESCE(age, @other)", sql.Named("default", 42))'),
        ):
            m = Mentions('org/project')
            m.patch(path, '+' + bad)
            self.assertTrue(m.review_required, (path, bad))

        # 5. Document backticks and Prettier HTML pragmas
        for lang, line in (
            ('Markdown', '### Pull-secret `@file` references'),
            ('Markdown', '- Made `@before_first_request` into a decorator as intended.'),
            ('Markdown', 'Tool definitions live in the subdirectory `@template`.'),
            ('Markdown', 'Parse declarations in one parent (like in `@page`)'),
            ('Markdown', 'Dates such as `@2020-01-01` are highlighted.'),
            ('HTML', '<!-- @noformat -->'),
            ('HTML', '<!-- @noprettier -->'),
            ('HTML', '<!-- @format -->'),
        ):
            m = Mentions('org/project')
            m.document(line, language=lang)
            self.assertFalse(m.review_required, (lang, line))
        m_rev = Mentions('org/project')
        m_rev.document('See `@realuser` for details', language='Markdown')
        self.assertTrue(m_rev.review_required)
        m_html = Mentions('org/project')
        self.assertIn('@ANON_USER_1', m_html.document('<!-- @realuser -->', language='HTML'))
        m_contact = Mentions('org/project')
        self.assertIn('@ANON_USER_1', m_contact.document('Contact `@realuser` references', language='Markdown'))

        # 6. Python builtin typed decorator at hunk boundary vs custom decorator
        m_ok = Mentions('org/project')
        m_ok.patch('src/app.py', '     @property  # type: ignore[override]')
        self.assertFalse(m_ok.review_required)
        m_bad = Mentions('org/project')
        m_bad.patch('src/app.py', '     @custom_dec  # type: ignore[override]')
        self.assertTrue(m_bad.review_required)

        # 7. _has_source_byline positive and negative cases (both lines independently)
        for checks in (repo_checks, pr_checks):
            self.assertFalse(checks._has_source_byline("const q = 'is:pr state:open author:@me';"))
            self.assertFalse(checks._has_source_byline("msg = `author ${a} is not a GitHub handle like @name`;"))
            self.assertTrue(checks._has_source_byline('Maintainer: #actions-runtime and @TingluoHuang'))
            self.assertTrue(checks._has_source_byline('author: "@dvasdekis"'))
            self.assertTrue(checks._has_source_byline('Thanks, @MattMueller'))
            self.assertTrue(checks._has_source_byline('authors="Login Viktor @batazor"'))
            self.assertTrue(checks._has_source_byline('author:@me thanks @alice'))
