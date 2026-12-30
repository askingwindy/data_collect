"""Check the exact text preserved or masked and rescan the final body."""
import unittest

from datacollect.repo_checks import _residual_mentions, _text_contact
from datacollect.source_filter import Mentions
from datacollect.text import anonymize, find_pii_candidates, has_email


class ContactSyntaxTests(unittest.TestCase):
    def test_repo_reserved_example_urls_do_not_hide_real_contacts(self):
        from datacollect import pr_checks
        for url in ('http://example.com/', 'https://example.org/demo', 'https://example.net', 'https://api.example/'):
            self.assertFalse(_text_contact('Contact:<a href="' + url + '">My Website</a>', 'org/project'), url)
        html = '\'<p>Name:John &quot;Johnny&quot; Smith Contact:<a href="http://example.com/">My Website</a></p>\''
        self.assertFalse(_text_contact(html, 'org/project'))
        for name in ('Jane Smith', 'Contact Jane Smith', 'Jane Smith Contact'):
            self.assertTrue(_text_contact('Author: ' + name + ': https://example.org/', 'org/project'), name)
        for name in ('Name Smith', 'Jane Contact', 'Contact Smith'):
            self.assertTrue(_text_contact('Author: ' + name + ' https://example.org/', 'org/project'), name)
        self.assertTrue(pr_checks._text_contact('Contact: https://example.org/demo', 'org/project'))
        self.assertFalse(_text_contact('const endpoint = "http://user:password@localhost/test";', 'org/project'))
        for line in ('Contact: https://realperson.dev/', 'Contact: https://alice@example.com/',
                     'contact: bob at example.org', 'alice at example.com',
                     'Contact: https://example.com.evil.dev/', 'Contact: https://realperson.example.org/'):
            self.assertTrue(_text_contact(line, 'org/project'), line)

    def test_obfuscated_email_is_masked_with_one_shared_identity(self):
        for context in ('({})', '<{}>', 'E-mail: {}'):
            original = context.format('someone DOT user AT sample DOT org')
            for prefix in ('', 'intro\n' * 800):
                text = prefix + original + ' someone.user@sample.org'
                self.assertTrue(has_email(prefix + original))
                self.assertIn('email', find_pii_candidates(prefix + original))
                result = anonymize(text, 'Text')[0]
                self.assertEqual(result, prefix + context.format('ANON_EMAIL_1') + ' ANON_EMAIL_1')
                self.assertFalse(find_pii_candidates(result))
        for text in ('available at sample dot org', 'user_dot_name', '(user at sample dot org',
                     '(docs at sample dot org for more)'):
            self.assertEqual(anonymize(text, 'Text')[0], text)

    def test_rst_reference_and_queue_require_real_target_syntax(self):
        ref = '.. _documented at sqlite.org: https://www.sqlite.org/faq.html#q18'
        queue = '.. _"waiting for author" queue: https://code.example.com/query?has_patch=1&status=new'
        for line in (ref, queue, queue + '&order=changetime&desc=1'):
            self.assertFalse(_text_contact(line, 'example/demo'))
        for line in (ref.replace('_documented', '_someone'), 'Contact: _documented at sqlite.org',
                     queue + '&desc=jane', queue.replace('status=', 'owner='), queue.replace('code.example', 'code.other'),
                     queue.replace('/query', '/users/person'), queue + ' https://x.com/alice',
                     'Author: Jane Doe https://code.example.com/query?status=new'):
            self.assertTrue(_text_contact(line, 'example/demo'), line)

    def test_wrapped_rst_links_require_a_technical_label_and_the_same_host(self):
        link = 'See the `overview at example.org\n<https://example.org/docs/guide/>`_.'
        self.assertFalse(_text_contact(link, 'org/demo'))
        self.assertFalse(_text_contact(link.replace('overview', 'reference'), 'org/demo'))
        for text in (link.replace('overview', 'alice'), link.replace('https://example', 'https://other'),
                     link.replace('See the', 'Contact:'), link.replace('>`_', '>'), link.splitlines()[0]):
            self.assertTrue(_text_contact(text, 'org/demo'), text)

    def test_only_anonymized_credit_with_matching_organization_site(self):
        credit = 'originally written by ANON_USER_6, [Example Consultants](https://www.exampletools.com/)'
        self.assertFalse(_text_contact(credit, 'org/demo'))
        self.assertFalse(_text_contact(credit.replace('exampletools', 'exampleoptimization'), 'org/demo'))
        self.assertFalse(_text_contact(credit + ', see [Guide](https://docs.example.org/pub/guide.pdf).',
                                       'org/demo'))
        for line in (credit + ' https://janedoe.me', credit + ' [site](https://example.com/~jane)',
                     credit + ' (personal website)', 'My homepage, ' + credit,
                     credit.replace('Example Consultants', 'Jane Consultants').replace('exampletools', 'janedoe'),
                     credit.replace('ANON_USER_6', 'Jane Doe'),
                     credit.replace('Example Consultants', 'Jane Doe'),
                     credit.replace('www.exampletools.com', 'johndoe.me'),
                     credit.replace('www.exampletools.com', 'github.com/johndoe'),
                     credit.replace('www.exampletools.com', 't.me/real'),
                     credit.replace('com/', 'com/people/jane'),
                     credit + ' jane@example.org', credit + ' https://linkedin.com/in/alice'):
            self.assertTrue(_text_contact(line, 'org/demo'), line)

    def test_graphql_formatter_pragma_requires_fenced_operation(self):
        def hit(body):
            return _residual_mentions(body, {}, 'org/repo', [])

        body = '```graphql\n# @prettier\n\nquery Browse($n:Int){items(n:$n)}\n```'
        for key in ('prettier', 'format', 'noprettier', 'noformat'):
            self.assertFalse(hit(body.replace('prettier', key)))
        for text in (body.replace('@prettier', '@alice'), body.replace('@prettier', '@prettier please review'),
                     body.replace('@prettier', '@format @alice'),
                     body.replace('\n```', '\n# @alice\n```')):
            self.assertTrue(hit(text), text)

    def test_comment_pragmas_do_not_exempt_direct_address(self):
        for name in ('prettier', 'format', 'nofmt', 'jest-environment', 'vitest-environment',
                     'ts-expect-error', 'ts-ignore', 'ts-nocheck', 'jsx', 'jsxfrag', 'jsxruntime'):
            for token in ('<!-- @{} -->', ' * @{}', '// @{}'):
                line = token.format(name)
                m = Mentions('prettier/example')
                self.assertEqual(m.document(line, language='Markdown'), line)
                self.assertFalse(m.review_required, line)
            line = 'Thanks @' + name
            self.assertNotEqual(Mentions('prettier/example').document(line), line)
        m = Mentions('org/repo')
        m.participants.add('format')
        self.assertNotEqual(m.document('// @format'), '// @format')
        self.assertNotIn('@real_user', m.document('/* @format */ Thanks @real_user'))

    def test_anonymous_directive_does_not_mask_a_second_handle(self):
        for line in ('@ANON_USER_130{}', 'See @ANON_USER_130.', '~~~\n@ANON_USER_130{}'):
            m = Mentions('org/demo')
            self.assertEqual(m.document(line, language='Markdown'), line)
            self.assertFalse(m.review_required)
        for line in ('@person{}', '@ANON_USER_0{}', '@ANON_USER_12{ping @real}', '~~~\n@real',
                     'Thanks @real', 'Author: Jane Doe', '@author Jane Doe'):
            self.assertTrue(_residual_mentions(line, dict(document_spans=[[0, len(line)]]),
                                              'org/repo', ['Markdown']), line)

    def test_rst_examples_require_same_indent_definition_or_matching_heading(self):
        heading = 'Release notes\n~~~~~~~~~~~~~\nSee :ref:`usage <usage>`\n'
        example = '    @cache_response\n    @another\n    async def serve(req): ...'
        for line in (example, '  @wrapper\n  class View:', '  @classmethod\n  def handle(self):'):
            m = Mentions('org/demo')
            self.assertEqual(m.document(heading + line, language='Text'), heading + line)
            self.assertFalse(m.review_required)
        for line in ('    @person', '    @person\n  def serve(req): ...', 'Thanks @person',
                     '    @person\n    # credited', '@person\n    def serve(req): ...'):
            text = heading + line
            self.assertTrue(_residual_mentions(text, dict(document_spans=[[0, len(text)]]),
                                              'org/repo', ['Text']), line)

    def test_yaml_mdx_and_multiline_html_pragmas_require_complete_comment_syntax(self):
        cases = [('YAML', '# @prettier\nvalue: 1\n'),
                 ('Markdown', '{/* @prettier */}\n# Heading\n'),
                 ('Markdown', '<!--\n  formatting directive\n  @format\n-->\n# Heading\n')]
        for language, text in cases:
            for _ in range(2):
                m = Mentions('prettier/example')
                rendered = (m.code(text, language, path='fixture.yml') if language == 'YAML'
                            else m.document(text, language=language))
                self.assertEqual(rendered, text)
                self.assertFalse(m.review_required, text)
        for text in ('<!--\n @format\n Thanks @person\n-->', '<!--\n @person\n-->',
                     '{/* @prettier */} Thanks @person', '{/* @person */}',
                     '# @prettier', '<!--\n @prettier', '<!--\ntext -->\n@prettier\n-->'):
            m = Mentions('prettier/example')
            output = m.document(text, language='Markdown')
            self.assertTrue(output != text or m.review_required, text)
        m = Mentions('org/example')
        m.participants.add('prettier')
        text = '# @prettier\nvalue: 1\n'
        self.assertNotEqual(m.code(text, 'YAML', path='fixture.yml'), text)
        text = '<!--\n @format\n Thanks @person\n-->'
        result = Mentions('org/example').document(text, language='Markdown')
        self.assertIn('@format', result)
        self.assertNotIn('@person', result)
        text = '<!--\n @format\n-->'
        self.assertNotEqual(Mentions('org/example').document(text, language='Markdown',
                                                           participants={'format'}), text)

    def test_pragma_descriptions_keep_only_named_tool_syntax(self):
        text = 'Support @prettier and @format directives in source comments.'
        for _ in range(2):
            m = Mentions('prettier/example')
            self.assertEqual(m.document(text, language='Markdown'), text)
            self.assertFalse(m.review_required)
        for text in ('Thanks @prettier and @format directives',
                     'Support @prettier and @person directives', 'Ask @format for help'):
            m = Mentions('prettier/example')
            self.assertNotEqual(m.document(text, language='Markdown'), text)

    def test_jsdoc_html_tag_reference_does_not_open_an_executable_block(self):
        text = '/**\n * Indent code inside <script> and <style> tags in components.\n * @default false\n */'
        for _ in range(2):
            m = Mentions('org/example')
            self.assertEqual(m.code(text, 'TypeScript', path='index.d.ts'), text)
            self.assertFalse(m.review_required)
        text = '/**\n * <script>\n * @person\n */'
        m = Mentions('org/example')
        m.code(text, 'TypeScript', path='index.d.ts')
        self.assertTrue(m.review_required)
        text = '/**\n * Describe <script> syntax.\n * Contact @person for help.\n */'
        self.assertNotIn('@person', Mentions('org/example').code(text, 'TypeScript', path='index.d.ts'))

    def test_css_at_rule_and_vue_attribute_examples_need_local_grammar_evidence(self):
        css = 'Some at-rules (like `@if` and `@include`) now format correctly.'
        css_directives = 'Do not format contents of `@warn` and `@error` directives.'
        css_usage = 'SCSS can output text at build-time using `@warn` or `@error`:'
        vue = ('The following Vue-specific syntax structures are supported:\n\n'
               '- attribute\n  - `v-something`\n  - `:something`\n  - `@something`\n')
        for text in (css, css_directives, css_usage, vue):
            for _ in range(2):
                m = Mentions('org/example')
                self.assertEqual(m.document(text, language='Markdown'), text)
                self.assertFalse(m.review_required)
        for text in ('Some at-rules (like `@person`) now format correctly.',
                     'Thanks `@warn` and `@error` directives', 'SCSS uses `@person` directives.',
                     'Ask `@if` to review the change.', vue.replace('  - `v-something`\n', ''),
                     vue.replace('Vue-specific syntax', 'contributor names')):
            m = Mentions('org/example')
            result = m.document(text, language='Markdown')
            self.assertTrue(result != text or m.review_required, text)

    def test_dotted_module_path_and_prose_loads_do_not_hide_obfuscated_emails(self):
        from datacollect import pr_checks

        for checks in (type('R', (), {'_text_contact': staticmethod(_text_contact)}), pr_checks):
            # Dotted module path
            self.assertFalse(checks._text_contact(
                '# Note! This file is aimed specifically at pandas.io.formats.printing utility\n',
                'pandas-dev/pandas'))
            # Wrapped reST overview link
            self.assertFalse(checks._text_contact(
                'point is the `overview at djangopackages.org\n'
                '<https://djangopackages.org/grids/g/storage-backends/>`_.\n',
                'django/django'))
            # Ordinary English prose "loads at LiveJournal.com"
            self.assertFalse(checks._text_contact(
                'to handle high loads at LiveJournal.com and subsequently open-sourced by\n',
                'django/django'))
            # Real obfuscated emails must stay blocked
            for email in (
                'alice at example.com',
                'alice at example.com.',
                'contact: bob at example.org',
                'email jane at company.io',
                '<user at domain.com>',
                'foo.bar at example.com',
                'alice (at) example.com',
                'alice [at] example.com',
            ):
                self.assertTrue(checks._text_contact(email, 'org/repo'), email)
