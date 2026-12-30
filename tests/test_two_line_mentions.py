"""Account attribution is checked in the syntax of each rendered region."""
import unittest

from datacollect import pr_checks, repo_checks
from datacollect.source_filter import Mentions


class TwoLineMentions(unittest.TestCase):
    def test_nonhuman_syntax_keeps_attribution_and_known_participants_strict(self):
        for line, language in (('# \t@echo ">> Running"', 'Text'),
                               ('create under the `@scope` scope', 'Markdown'),
                               ('@lru_cache', 'Markdown'), ('@asynccontextmanager', 'reStructuredText'),
                               ('The decorator `@decorator` wraps a function.', 'Markdown'),
                               ('\t@healthCheck `header_regexp(...)`', 'Text')):
            m = Mentions('org/project')
            self.assertEqual(m.document(line, language=language), line)
            self.assertFalse(m.review_required, line)
        for line in ('# @alice please check', 'Contact @scope for review', '@alice wrote this',
                     'Thanks @lru_cache', 'Contact `@scope` scope', 'Contact `key` # @echo please check'):
            m = Mentions('org/project')
            m.participants.add('lru_cache')
            out = m.document(line, language='Markdown')
            self.assertTrue(out != line or m.review_required, line)
        m = Mentions('org/project')
        m.participants.add('echo')
        self.assertNotEqual(m.document('# \t@echo please check', language='Text'), '# \t@echo please check')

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

    def test_decorator_byline_asm_reloc_jsdoc_wgsl_verbatim_and_scopes(self):
        # Decorated/annotated by @ident in _has_source_byline (both lines)
        for checks in (repo_checks, pr_checks):
            self.assertFalse(checks._has_source_byline(
                '"copyright": "Copyright (c) 2022, John Doe -- decorated by @wraps."'))
            self.assertFalse(checks._has_source_byline(
                'description = "Handler annotated by @lru_cache"'))
            self.assertTrue(checks._has_source_byline('"copyright": "Copyright (c) 2022, written by @realuser"'))
            self.assertTrue(checks._has_source_byline('written by @realuser'))
            self.assertTrue(checks._has_source_byline('Maintainer: @realuser'))
            self.assertTrue(checks._has_source_byline('Thanks, @realuser'))

        # Comment pragma via _COMMENT_ACCOUNT in _residual_mentions (both lines)
        for checks in (repo_checks, pr_checks):
            for pragma in ('# @noformat', '# @noprettier', '# @prettier'):
                self.assertFalse(checks._residual_mentions(pragma, {}, 'org/repo', []), pragma)
            self.assertTrue(checks._residual_mentions('# @realuser', {}, 'org/repo', []))

        # Assembly relocation modifiers in comments vs bare handles
        for line in (
            '                // adrp x0, <label>@TLVPPAGE',
            '                // ldr x0, [x0, <label>@TLVPPAGEOFF]',
            '    // add x1, x1, sym@LO12',
        ):
            m = Mentions('org/repo')
            self.assertEqual(m.code(line, 'Rust', path='emit.rs'), line)
            self.assertFalse(m.review_required, line)
        for bad in (
            '                // @TLVPPAGE',
            '                // contact @REALUSER',
            '                // adrp x0, <label>@REALUSER',
        ):
            m = Mentions('org/repo')
            res = m.code(bad, 'Rust', path='emit.rs')
            self.assertTrue(res != bad or m.review_required, bad)

        # JSDoc/TSDoc @category, @module; WGSL @vertex/@fragment/@compute; @verbatim/@endverbatim
        for line in (
            '/**\n * @category Platform\n */',
            '/**\n * @module mod\n */',
            '/**\n *     @vertex\n */',
            '/**\n *     @fragment\n */',
            '@compute @workgroup_size(64)',
        ):
            m = Mentions('org/repo')
            lang = 'TypeScript' if line.startswith('/**') else 'WGSL'
            self.assertEqual(m.code(line, lang, path='a.d.ts' if lang == 'TypeScript' else 'a.wgsl'), line)
            self.assertFalse(m.review_required, line)
        for bad_tag in ('/**\n * @author @realuser\n */', '/**\n * @maintainer @realuser\n */', '/**\n * @reviewer @realuser\n */'):
            m = Mentions('org/repo')
            self.assertNotEqual(m.code(bad_tag, 'TypeScript', path='a.d.ts'), bad_tag)
        for directive in ('   @verbatim', '   @endverbatim'):
            m = Mentions('org/repo')
            self.assertEqual(m.document(directive, language='reStructuredText'), directive)
            self.assertFalse(m.review_required, directive)

        # npm/JSR scopes (`@jsr` scope, `@types` pkg) vs participant/contact
        for line in (
            '- feat(npm): use JSR for `@jsr` scope (#31925)',
            '- fix(check): attempt to resolve types from pkg before `@types` pkg (#24152)',
            '- fix(npm): properly handle getting `@types` package for scoped packages',
        ):
            m = Mentions('org/repo')
            self.assertEqual(m.document(line, language='Markdown'), line)
            self.assertFalse(m.review_required, line)
        m_bad_scope = Mentions('org/repo')
        self.assertNotEqual(m_bad_scope.document('Contact `@types` pkg for review', language='Markdown'),
                            'Contact `@types` pkg for review')

    def test_markdown_fenced_html_profile_link_is_anonymized(self):
        avatar_line = (
            '| [<img src="https://avatars1.githubusercontent.com/u/12345?v=4" width="100px;"/>'
            '<br /><sub><b>Alice</b></sub>](https://github.com/example-alice)<br /> |'
        )
        fenced = '```md\n' + avatar_line + '\n```'
        m = Mentions('prettier/prettier')
        masked = m.document(fenced, language='Markdown')
        self.assertNotIn('github.com/example-alice', masked)
        self.assertIn('ANON_USER_1', masked)
        self.assertFalse(m.review_required)
        for checks in (repo_checks, pr_checks):
            self.assertTrue(checks._credited_profile('## Contributors\n' + avatar_line))
            self.assertFalse(checks._credited_profile('## Contributors\n' + masked))
