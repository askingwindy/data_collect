"""Assembly masks contacts using the context of each source part."""
import json
import unittest

from datacollect.source_filter import Mentions, anonymous_share, share_links, social_url_safe
from datacollect.machine_checks import _residual_mentions, _text_contact
from datacollect.text import find_pii_candidates, residual_home_path
from tests.assembly_fixtures import material
from tests.test_assembly import render


class StructuredAnonymization(unittest.TestCase):
    def test_review_home_paths_share_aliases_even_in_tracebacks(self):
        data = material('pr')
        data['author'] = 'example-author'
        data['reviews'] = [dict(author='review-42', created_at='2020-01-02', commit={'oid': data['sha']},
                                body='Ask @review-42.\n```text\n  File "/home/Review-42/lib/run.py", line 14\n'
                                     '    at /Users/review-42/lib/a.js:23:4\n'
                                     '    at C:\\Users\\review-42\\lib\\a.js:23:4\n```')]
        data['commits'][0]['message'] = 'Check /home/review-42/lib/a.py'
        text, note = render(data)
        self.assertNotIn('review-42', text.lower())
        self.assertNotIn('review-42', str(note).lower())
        for expected in ('**ANON_USER_2**', '@ANON_USER_2', '/home/ANON_USER_2/lib/run.py',
                         '/Users/ANON_USER_2/lib/a.js', r'C:\Users\ANON_USER_2\lib\a.js'):
            self.assertIn(expected, text)
        self.assertFalse(residual_home_path(text))
        for frame in data['reviews'][0]['body'].splitlines()[2:5]:
            self.assertTrue(residual_home_path(frame))
            self.assertIn('home_path', find_pii_candidates(frame))

    def test_paths_preserve_project_references_and_nonpersonal_technical_examples(self):
        mentions = Mentions('home/review-42')
        doc = ('https://github.com/home/review-42/lib https://example.org/?url=/home/review-42/a '
               'src/home/review-42/lib /home/review-421/lib /Users/example/demo '
               'File "/home/runner/work/run.py", line 10')
        self.assertEqual(mentions.document(doc, participants={'review-42'}), doc)
        self.assertFalse(residual_home_path(doc))
        self.assertEqual(mentions.document(r'C:\\Users\\Review-42\\src', participants={'review-42'}),
                         r'C:\\Users\\ANON_USER_1\\src')

    def test_local_file_uri_and_terminal_home_preserve_remote_and_relative_paths(self):
        m = Mentions('org/demo')
        for path in ('file:///home/sample-42/project/src/a.txt', 'file://localhost/Users/sample-42',
                     'file:///C:/Users/sample-42/project', '(/home/sample-42)', '/Users/sample-42.',
                     r'C:\Users\sample-42', 'at file:///home/sample-42/src/a.js:5:2',
                     'File "/Users/sample-42", line 2'):
            masked = m.document(path, participants={'sample-42'})
            self.assertEqual(masked, path.replace('sample-42', 'ANON_USER_1'))
            self.assertFalse(residual_home_path(masked))
            if path.startswith(('at ', 'File ')):
                self.assertTrue(residual_home_path(path))
        for path in ('file://server/home/sample-42', 'https://example.org/home/sample-42',
                     'https://example.org/?next=file:///home/sample-42', '../home/sample-42',
                     'org/home/sample-42', '/home/sample-42.local', 'file:///home/ANON_USER_2'):
            self.assertEqual(m.document(path, participants={'sample-42', 'anon_user_2'}), path)

    def test_fenced_jsdoc_distinguishes_comments_directives_and_strings(self):
        m = Mentions('org/demo')
        lines = ['const x = 1; // @sample-user please help', '// @ts-ignore', '// @ts-expect-error',
                 '// @ts-expect-error Ask @sample-user', 'const hint = "// Ask @literal"; // @sample-user',
                 'const template = `example', '// @literal', '`;', 'Ask @sample-user']
        source = '/**\n * ```ts\n * ' + '\n * '.join(lines) + '\n * ```\n */'
        self.assertEqual(m.code(source, 'TypeScript'), source.replace('@sample-user', '@ANON_USER_1'))
        self.assertFalse(m.review_required)
        self.assertEqual(m.patch('test.ts', '+// @ts-ignore Ask @sample-user'), '+// @ts-ignore Ask @ANON_USER_1')
        self.assertTrue(_residual_mentions('// @ts-ignore Ask @sample-user', {}, 'org/demo', []))
        self.assertFalse(_residual_mentions('// @ts-ignore', {}, 'org/demo', []))

    def test_direct_address_in_fenced_jsdoc_and_inline_handles(self):
        mentions = Mentions('org/demo')
        source = '/**\n * ```ts\n * // Ask @sample-user\n * @Decorator()\n * ```\n */'
        self.assertEqual(mentions.code(source, 'TypeScript'), source.replace('@sample-user', '@ANON_USER_1'))
        for doc in ('Reviewers: `@sample-user` approved the tsconfig changes.', 'User `@latest`',
                    '`@v1` commented on the issue.'):
            masked = mentions.document(doc, language='Markdown')
            self.assertIn('@ANON_USER_', masked)
            self.assertEqual(Mentions('org/demo').document(masked, language='Markdown'), masked)
        m = Mentions('org/demo')
        m.document('See `@sample-user` about tsconfig.', language='Markdown')
        self.assertTrue(m.review_required)

    def test_bot_suffix_and_manifest_without_proof_remain_under_review(self):
        for surname in ('Talbot', 'Abbot', 'Chabot'):
            self.assertTrue(_text_contact(f'Written by [Jane {surname}](https://example.org)', 'org/demo'))
        for record in ('"author": "Demo (https://demo.org)"',
                       '"author": "Demo <ANON_EMAIL_1> (https://personal.demo.org)"'):
            self.assertTrue(_text_contact(record, 'org/demo'))

    def test_python_decorator_with_type_directive_requires_adjacent_definition(self):
        snippet = '+    @cached  # type: ignore[misc]\n+    def value(self):'
        for text in (snippet, snippet.replace('@cached', '@lib.cached').replace('def', 'async def'),
                     snippet.replace('+    def', '     def')):
            mentions = Mentions('org/demo')
            self.assertEqual(mentions.patch('feature.py', text), text)
            self.assertFalse(mentions.review_required)
        for path, text in [('feature.go', snippet), ('feature.py', snippet.splitlines()[0]),
                           ('feature.py', snippet.replace('+    def', '-    def')),
                           ('feature.py', snippet.replace('+    def', '+  def')),
                           ('feature.py', snippet.replace('ignore[misc]', 'ignore[misc] ask @someone')),
                           ('feature.py', snippet.replace('# type: ignore[misc]', '# Contact Jane Doe'))]:
            mentions = Mentions('org/demo')
            mentions.patch(path, text)
            self.assertTrue(mentions.review_required, text)

    def test_issue_credit_aliases_owner_but_preserves_explicit_organization_and_paths(self):
        mentions = Mentions('demo/package')
        text = ('Fixed #13 (@Demo)\nThanks @demo\nOrganization @demo and @demo/pkg\n'
                'Fixed #21 (@alice and @demo).\nhttps://github.com/demo/package')
        self.assertEqual(mentions.document(text),
                         'Fixed #13 (@ANON_USER_1)\nThanks @ANON_USER_1\nOrganization @demo and @demo/pkg\n'
                         'Fixed #21 (@ANON_USER_2 and @ANON_USER_1).\nhttps://github.com/demo/package')
        self.assertFalse(mentions.review_required)
        self.assertEqual(mentions.document('See @demo'), 'See @demo')
        self.assertTrue(mentions.review_required)
        for text in ('See @demo', 'Fix (#13) for @demo', 'Use #13 (@demo) as a scope'):
            mentions = Mentions('demo/package')
            self.assertEqual(mentions.document(text), text)
            self.assertTrue(mentions.review_required)

    def test_known_decorator_and_jsdoc_tag_require_local_syntax_context(self):
        for line in ('The `@on` decorator now accepts selectors.',
                     'Register a URL with `@route` or `add_url_rule`.',
                     'Use `@route` and other decorators.',
                     'Checks whether a node has a `@this` tag in its comments.',
                     '// Checks `@this` in its leading comments for callbacks,',
                     '// @this tag.', '/** @this Obj */', ' * @this Obj',
                     '/** @this sinon.Sandbox */'):
            mentions = Mentions('demo/app')
            self.assertEqual(mentions.document(line), line)
            self.assertFalse(mentions.review_required, line)
        for line in ('`@on`', 'See `@on` here.', 'See `@this` here.', 'See `@route` here.',
                     'See `@somebody` decorator.'):
            mentions = Mentions('demo/app')
            mentions.document(line)
            self.assertTrue(mentions.review_required, line)
        for line in ('Contact `@on` decorator maintainer.',
                     'Contact `@route` and other decorators.',
                     'Ask `@this` tag maintainer.', 'Contact @this tag maintainer.',
                     '@this tag in the review discussion.',
                     '// @THIS tag.',
                     'The `@on` decorator was reviewed by: Jane Doe; ask @alice.',
                     '// @this tag. Contact Jane Doe or @alice.'):
            mentions = Mentions('demo/app')
            masked = mentions.document(line)
            self.assertNotEqual(masked, line)
            self.assertNotIn('Jane Doe', masked)
            self.assertNotIn('@alice', masked)
        for token in ('on', 'this'):
            mentions = Mentions('demo/app')
            mentions.participants = {token}
            mentions.document(f'The `@{token}` ' + ('decorator.' if token == 'on' else 'tag.'))
            self.assertTrue(mentions.review_required)

    def test_commented_template_decorator_needs_a_matching_function(self):
        note = dict(document_spans=[], assembly={'parts': []})
        example = '+    # @app.template_filter\n+    # def convert():'
        self.assertFalse(_residual_mentions(example, note, 'demo/app', []))
        for text in (example.replace('+    # def', '-    # def'),
                     example.splitlines()[0], example + '\n+    # @somebody',
                     example.replace('@app.template_filter', '@somebody')):
            self.assertTrue(_residual_mentions(text, note, 'demo/app', []), text)

    def test_ts_directive_descriptions_keep_only_technical_tokens(self):
        m = Mentions('org/demo')
        for line in ('// Disallow the @ts-ignore directive in favor of the more strict @ts-expect-error.',
                     'Include a description after the "@ts-expect-error" directive to explain why '
                     'the @ts-expect-error is necessary.',
                     '// Use the `@ts-nocheck` pragma.',
                     '// Use the @ts-check pragma instead of @ts-nocheck.'):
            self.assertEqual(m.document(line), line)
            comment = line if line.startswith('//') else '// ' + line
            self.assertEqual(m.patch('sample.ts', '+' + comment), '+' + comment)
            self.assertEqual(m.code(comment, 'TypeScript'), comment)
        self.assertFalse(m.review_required)
        mixed = '// Use the @ts-ignore directive. Ask @ts-expect-error and @sample-user.'
        self.assertEqual(m.code(mixed, 'TypeScript'),
                         '// Use the @ts-ignore directive. Ask @ANON_USER_1 and @ANON_USER_2.')
        self.assertNotIn('@ts-check', m.document('Ask "@ts-check" directive maintainers.'))
        self.assertNotIn('@ts-ignore', m.document('Use the @ts-ignore directive.', participants={'ts-ignore'}))
        self.assertNotIn('@other', m.document('Use the @ts-ignore directive instead of @other.'))
        self.assertNotIn('@ts-nocheck', m.document('The @ts-ignore directive. @ts-nocheck approved.'))
        self.assertNotIn('@ts-nocheck', m.document('Use the @ts-ignore directive and ask @other instead of @ts-nocheck.'))
        literal = 'const example = "Ask @sample-user about the @ts-ignore directive";'
        self.assertEqual(m.code(literal, 'TypeScript'), literal)

    def test_ts_directive_residual_check_still_checks_its_explanation(self):
        note = dict(document_spans=[], assembly={'parts': []})
        for line in ('// @ts-expect-error the option is a boolean',
                     '+    // @ts-expect-error the length is required',
                     '-    // @ts-expect-error the alphabet is a string'):
            self.assertFalse(_residual_mentions(line, note, 'demo/app', []), line)
        for line in ('// @ts-expect-error ask @alice',
                     '// @ts-expect-error Contact Jane Doe',
                     '// @ts-expect-error\n// @alice',
                     '// @ts-expect-errors explanation', '# @ts-expect-error explanation',
                     '// @unknown the option is a boolean'):
            self.assertTrue(_residual_mentions(line, note, 'demo/app', []), line)

    def test_markdown_directives_survive_post_and_diff_but_mentions_inside_are_masked(self):
        source = ('@tabs{sync-key="platform"}\n@note{type="info" title="Setup"}\n'
                  'Ask @author for details.\n@end\n@end\n'
                  '@linkcard{title="Setup" href="/docs" description="First steps"}\n')
        data = material('pr', text=source)
        data['files'][0]['path'] = 'guide.md'
        data['commits'][0]['patches'][0].update(path='guide.md', diff='@@ -0,0 +1,6 @@\n' +
                                                ''.join('+' + line for line in source.splitlines(True)))
        text, note = render(data)
        self.assertFalse(note['mention_review_required'])
        for line in source.replace('@author', '@' + note['author']).splitlines():
            self.assertIn('\n+' + line + '\n', text)
            self.assertIn('\n' + line + '\n', text)
        self.assertEqual(note['anonymized_users'], 1)
        self.assertEqual(text.count('@' + note['author']), 2)
        for ambiguous in ('@end', '@unknown{title="Example"}', '@note{type="info" title="@somebody"}',
                          '@note{type="info"}\n~~~\n@end\n~~~'):
            mentions = Mentions('demo/cache')
            self.assertEqual(mentions.document(ambiguous, language='Markdown'), ambiguous)
            self.assertTrue(mentions.review_required)
        for diff in ('-@note{type="info"}\n+@end', '+@note{type="info"}\n@@ -1 +8 @@\n+@end'):
            mentions = Mentions('demo/cache')
            self.assertEqual(mentions.patch('doc.md', diff), diff)
            self.assertTrue(mentions.review_required)
        self.assertNotIn('@note', Mentions('demo/cache').document('Contact @note for help.', language='Markdown'))

    def test_share_link_and_inline_participant_reuse_aliases_in_discussion(self):
        data = material('pr')
        target = 'https%3A%2F%2Fgithub.com%2Fdemo%2Fcache%2Fpull%2F9%23discussion_r42'
        share = ('https://twitter.com/intent/tweet?related=Author&text=Try%20(test)%20'
                 '%40AUTHOR%20and%20%40Reviewer&url=' + target)
        data['comments'] = [dict(author='reviewer', body='See `@author` here. [X]('
                                 + share + ')', created_at='2020-01-01')]
        text, note = render(data)
        self.assertFalse(note['mention_review_required'])
        self.assertNotIn('author', text.lower())
        self.assertIn('See `@ANON_USER_1` here.', text)
        line, = (line for line in text.splitlines() if '/intent/tweet?' in line)
        link, = share_links(line)
        url = line[link.start('url'):link.end('url')]
        self.assertTrue(anonymous_share(url))
        self.assertIn('?related=ANON_USER_1&text=Try%20(test)%20%40ANON_USER_1%20and%20%40ANON_USER_2', url)
        self.assertTrue(url.endswith('&url=' + target))
        self.assertFalse(anonymous_share(share))
        self.assertEqual(render(data), (text, note))

    def test_ambiguous_share_links_stay_under_review(self):
        base = 'https://twitter.com/intent/tweet?text=%40author&url=https%3A%2F%2Fdemo.example'
        # Literal accounts in share text, via and related are now washed even
        # when the author was not a PR participant; aliases remain sample-wide.
        for url in (base.replace('author', 'unknown'), base + '&related=someone', base + '&via=someone'):
            mentions = Mentions('demo/cache')
            mentions.participants = {'author'}
            cleaned = mentions.document('[X](' + url + ')', participants=mentions.participants)
            link, = share_links(cleaned)
            self.assertTrue(social_url_safe(link['url']))
            self.assertFalse(mentions.review_required)
        for url in (base + '&text=%40another', base.replace('%40', '%2540'), base.replace('%40', 'mail%40'),
                    base.replace('%40', '%zz%40'), base.replace('%40', 'a%40example.org%20%40')):
            mentions = Mentions('demo/cache')
            mentions.participants = {'author'}
            cleaned = mentions.document('[X](' + url + ')', participants=mentions.participants)
            self.assertTrue(mentions.review_required)
            link, = share_links(cleaned)
            self.assertFalse(social_url_safe(link['url']))
        for original in (base, '[Contact](' + base + ')', '[X](' + base.replace('twitter.com', 'fake.test') + ')'):
            self.assertFalse(list(share_links(original)))

    def test_patch_language_markers_require_matching_syntax_and_do_not_hide_contacts(self):
        for path, body in (
                ('lang.grammar', '+@skip { whitespace | LineComment }\n+  Type[@name=Label]'),
                ('lang.grammar', '+@external tokens names from "./tokens" { Identifier }'),
                ('metrics_test.go', '+  metric{foo="bar"}@st _ -1s -2s'),
                ('args.bats', '+@test "it prints help" {'),
                ('style.css', '+@media (max-width: 500px) {'),
                ('style.ts', '+  @font-face {'),
                ('test.rs', '+    insta::assert_json_snapshot!(resp, @r#"'),
                ('demo.py', '+    @config(\n+        option=True,'),
                ('demo.py', '+    "Use @lib.test instead; both are equivalent."')):
            mentions = Mentions('org/test')
            self.assertEqual(mentions.patch(path, body), body)
            self.assertFalse(mentions.review_required)
            mentions.patch(path, body + '\n+    help = "ask @user"')
            self.assertTrue(mentions.review_required)
        for path, body in (('demo.py', '+@config(\n-   old=True'),
                           ('demo.py', '+@config(\n+   note="@user"'),
                           ('main.go', '+  metric{x="y"}@st _ -1s'),
                           ('args.bats', '+@test "ask @user" {'),
                           ('note.txt.example', '+@test "it prints help" {'),
                           ('style.ts', '+@media (hover: hover) { // @user'),
                           ('test.rs', '+insta::assert_snapshot!("@user", @r#"'),
                           ('lang.grammar', '+@tokens { x @user }'),
                           ('demo.py', '+    "Use @lib.test instead; ask @user."')):
            mentions = Mentions('org/test')
            mentions.patch(path, body)
            self.assertTrue(mentions.review_required)

    def test_text_rst_underlines_require_directives_and_a_matching_heading(self):
        text = '.. method:: call\n\nExample\n~~~~~~~\n\n    @lib.option\n\nThanks @alice'
        mentions = Mentions('org/test')
        rendered = mentions.document(text, language='Text')
        self.assertIn('@lib.option', rendered)
        self.assertNotIn('@alice', rendered)
        self.assertFalse(mentions.review_required)
        for unconfirmed in [text.replace('.. method::', 'see'), text.replace('~~~~~~~', '~~~~~~')]:
            mentions = Mentions('org/test')
            mentions.document(unconfirmed, language='Text')
            self.assertTrue(mentions.review_required)

    def test_multiline_decorator_and_silent_make_loop_require_matching_code_context(self):
        decorator = '+    @suite.mark.parametrize(\n'
        recipe = '+\t@for arch in $(ARCHES); do ' + '\\' + '\n'
        for path, snippet in [('tests/test_a.py', decorator), ('build/Makefile.common', recipe)]:
            mentions = Mentions('demo/cache')
            self.assertEqual(mentions.patch(path, snippet), snippet)
            self.assertFalse(mentions.review_required)
        for path, snippet in [('values.json', decorator), ('a.py', '+    @person(\n'),
                              ('a.py', decorator + '+        user="@someone",\n'),
                              ('a.py', recipe), ('Makefile', '+\t@for help ask @someone\n')]:
            mentions = Mentions('demo/cache')
            mentions.patch(path, snippet)
            self.assertTrue(mentions.review_required, (path, snippet))

    def test_inline_syntax_requires_code_action_and_type_and_preserves_contacts(self):
        data = material('pr')
        data['author'] = 'samplelogin'
        data['body'] = 'Support `@stamp` annotation in `load` blocks. Reverting the `@retry` decorator.'
        text, note = render(data)
        self.assertIn(data['body'], text)
        self.assertFalse(note['mention_review_required'])
        for body in ('Support `@somebody`.', 'See `@someone` annotation.', 'Add `@user-name` annotation.',
                     'Use `@samplelogin` decorator.'):
            data['body'] = body
            self.assertTrue(render(data)[1]['mention_review_required'], body)
        data['body'] = 'Contact `@someone` annotation maintainer.'
        text, note = render(data)
        self.assertNotIn('@someone', text)
        self.assertIn('@ANON_USER_', text)

    def test_approval_owners_and_signing_status_keep_evidence_and_share_aliases(self):
        data = material('pr')
        data['author'] = 'sample-signer'
        proof = 'https://github.com/demo/cache/pull/42#issuecomment-99'
        owners = '- ~~[src/OWNERS](https://github.com/demo/cache/blob/main/src/OWNERS)~~'
        message = ('This pull-request has been approved by: '
                   f'*<a href="{proof}" title="Author self-approved">Sample-Signer</a>*, '
                   f'*<a href="{proof}" title="Approved">future-reviewer</a>*\n'
                   f'{owners} [sample-signer,future-reviewer]\n'
                   'The committers have a signed CLA.<ul><li>:white_check_mark: '
                   'login: Sample-Signer / name: Private Person (abcdef1)</li></ul>')
        data['comments'] = [dict(author='robot', body=message, created_at='2020-01-01')]
        data['reviews'] = [dict(author='future-reviewer', body='Approved.', created_at='2020-01-02',
                                commit={'oid':data['sha']})]
        text, note = render(data)
        for name in ('sample-signer', 'future-reviewer', 'private person'):
            self.assertNotIn(name, (text + str(note)).lower())
        self.assertIn(f'<a href="{proof}" title="Author self-approved">ANON_USER_1</a>', text)
        self.assertIn(f'<a href="{proof}" title="Approved">ANON_USER_3</a>', text)
        self.assertIn(owners + ' [ANON_USER_1,ANON_USER_3]', text)
        self.assertIn('**ANON_USER_3**', text)
        self.assertIn(':white_check_mark: login: ANON_USER_1 / name: ANON_USER_1 (abcdef1)', text)
        self.assertFalse(note['mention_review_required'])
        self.assertEqual(render(data), (text, note))

    def test_profile_labels_and_discussion_code_boundaries(self):
        data = material('pr')
        data['author'] = 'sample-signer'
        url = 'https://github.com/sample-signer'
        data['body'] = (f'[Private Person]({url}) and <a href="{url}">sample-signer</a>.\n'
                        f'Contact {url}?tab=overview\nOrganization [demo](https://github.com/demo) @demo/team')
        text, note = render(data)
        self.assertNotIn('sample-signer', text)
        self.assertNotIn('Private Person', text)
        self.assertIn('ANON_USER_1 and ANON_USER_1.\nContact ANON_USER_1', text)
        self.assertIn('Organization [demo](https://github.com/demo) @demo/team', text)
        self.assertFalse(note['mention_review_required'])
        example = f'print("{url}")'
        data['body'] = f'```python\n{example}\n```'
        data['commits'][0]['patches'][0]['diff'] += '+' + example + '\n'
        text, note = render(data)
        self.assertEqual(text.count(example), 2)
        self.assertFalse(note['mention_review_required'])

    def test_unknown_bot_fields_and_ambiguous_links_are_held(self):
        for source in ('This pull-request has been approved by: *<a href="invalid">unknown</a>*',
                       '- ~~[GROUP](https://github.com/demo/cache/blob/main/GROUP)~~ [unknown]'):
            with self.subTest(source=source):
                data = material('pr')
                data['comments'] = [dict(author='robot', body=source, created_at='2020-01-01')]
                self.assertTrue(render(data)[1]['mention_review_required'])

    def test_generic_fields_profiles_and_code_contexts(self):
        data = material('pr', text='# Contact @reviewer\n@decorator\ndef f(): pass\n')
        data['body'] = ('<ul><li>login: missing / name: Unverified Person</li></ul>\n'
                        '<a href="https://github.com/missing">Unverified Person</a> and `config`\n'
                        '<!-- {"github_login":"reviewer"} -->\n'
                        'See `login: keep`. phone: 13800138000')
        text, note = render(data)
        for value in ('missing', 'Unverified Person', 'reviewer', '13800138000'):
            self.assertNotIn(value, text + str(note))
        self.assertIn('`login: keep`', text)
        self.assertIn('@decorator', text)
        self.assertEqual(text.count('ANON_USER_2'), 3)
        self.assertEqual(text.count('ANON_USER_3'), 2)
        self.assertFalse(note['semantic_change_review_required'])

    def test_confirmed_comment_login_and_ambiguous_roster_credit(self):
        data = material('pr', text='# TODO(author): fix\ns = "TODO(author)"\n')
        data['commits'][0]['patches'][0]['diff'] += '+# TODO(author): fix\n'
        text, note = render(data)
        self.assertEqual(text.count('TODO(ANON_USER_1)'), 2)
        self.assertIn('"TODO(author)"', text)
        self.assertFalse(note['mention_review_required'])
        data['files'][0]['path'] = 'AUTHORS'
        data['files'][0].update(text='Copyright Author\nauthor\n', size=24)
        data['commits'][0]['patches'][0].update(path='AUTHORS', diff='@@ -0 +1 @@\n+author\n')
        text, note = render(data)
        self.assertIn('Copyright Author\nauthor\n', text)
        self.assertTrue(note['mention_review_required'])

    def test_participant_in_alt_label_branch_and_note(self):
        data = material('pr', text='# NOTE(alice): fix\ns = "NOTE(alice)"\n')
        data.update(author='alice', body=(
            '<img alt="Change by Alice · PR" src="https://github.com/demo/cache/images/42" />\n'
            'Branch: `alice/backports/core/release`\n'
            'See https://github.com/alice/project/actions and `alice/action@main`.'))
        text, note = render(data)
        for part in ('Change by ANON_USER_1 · PR', '`ANON_USER_1/backports/core/release`',
                     '# NOTE(ANON_USER_1): fix', '"NOTE(alice)"', 'https://github.com/alice/project/actions',
                     'https://github.com/demo/cache/images/42', '`alice/action@main`'):
            self.assertIn(part, text)
        self.assertFalse(note['mention_review_required'])

    def test_indented_markdown_credit_after_inline_code(self):
        credit = 'by [@devname](https://github.com/devname) in [#42](https://github.com/demo/cache/pull/42)'
        example = '    print("' + credit + '")'
        data = material(text='- Release\n\n    Preserve `call()` - ' + credit + '\n\n' + example)
        data['files'][0]['path'] = 'History.md'
        text, note = render(data)
        self.assertIn('    Preserve `call()` - by @ANON_USER_1 in [#42](https://github.com/demo/cache/pull/42)', text)
        self.assertIn(example, text)
        self.assertFalse(note['mention_review_required'])

    def test_restructured_text_headings_decorators_and_profile_links(self):
        source = ('Decorators\n~~~~~~~~~~\nUse ``@with_context`` to bind the request.\n'
                  'Thanks `@devname <https://github.com/devname>`_.\n'
                  '    @with_context\n')
        data = material(text=source)
        data['files'][0]['path'] = 'guide.rst'
        text, note = render(data)
        self.assertFalse(note['mention_review_required'])
        self.assertEqual(text.count('@with_context'), 2)
        self.assertIn('Thanks @ANON_USER_1.', text)
        self.assertNotIn('devname', text)

    def test_numeric_contact_fields_stay_valid_json(self):
        data = material(text='{"phone": 13800138000, "mobile": 13800138000, "constant": 13800138000}')
        data['files'][0]['path'] = 'settings.json'
        text, note = render(data)
        values = json.loads(text.split('```json\n')[1].split('\n```')[0])
        self.assertEqual(values, dict(phone=1, mobile=1, constant=13800138000))
        self.assertFalse(note['semantic_change_review_required'])

    def test_commit_trailers_share_aliases_and_keep_roles_and_positions(self):
        data = material('pr')
        data['body'] = 'Discuss with @author or write to helper@example.org.'
        message = ('Fix test\r\n\r\nKeep this explanation.\r\n\r\n'
                   'Signed-off-by: Example Person <123+author@users.noreply.github.com>\r\n'
                   'Co-authored-by: Helper Name <helper@example.org>\r\n'
                   'Reviewed-by: Helper Name <helper@example.org>')
        data['commits'][0]['message'] = message
        text, note = render(data)
        self.assertEqual(data['commits'][0]['message'], message)
        for private in ('Example Person', 'Helper Name', 'helper@example.org', 'users.noreply.github.com'):
            self.assertNotIn(private, text + str(note))
        self.assertIn('Fix test\n\nKeep this explanation.\n\n'
                      'Signed-off-by: ANON_USER_1 <ANON_EMAIL_2>\n'
                      'Co-authored-by: ANON_USER_2 <ANON_EMAIL_1>\n'
                      'Reviewed-by: ANON_USER_2 <ANON_EMAIL_1>\n\n', text)
        self.assertFalse(note['semantic_change_review_required'])
        self.assertEqual(note['anonymized_users'], 2)
        self.assertEqual(note['anonymized_unique_values'], {'email': 2})
        self.assertEqual(len(note['anonymization_events']), 4)
        for event in note['anonymization_events']:
            self.assertEqual(event['context'], 'prose')
            self.assertIn('ANON_EMAIL_', text.splitlines()[event['line'] - 1])
        data['commits'][0]['message'] += '\r\n'
        self.assertEqual(render(data), (text, note))

    def test_short_commit_and_other_contexts_remain_separate(self):
        data = material('pr')
        signature = 'Signed-off-by: Helper Name <helper@example.org>'
        data['commits'][0]['message'] = 'Fix test\n\n' + signature
        text, note = render(data)
        self.assertIn('Fix test\n\nSigned-off-by: ANON_USER_2 <ANON_EMAIL_1>', text)
        self.assertFalse(note['semantic_change_review_required'])
        data['commits'][0]['patches'][0]['diff'] += '+' + signature + '\n'
        _, note = render(data)
        self.assertFalse(note['semantic_change_review_required'])
        self.assertEqual([e['context'] for e in note['anonymization_events']], ['prose', 'code'])

    def test_signature_placement_and_footer_do_not_trigger_string_sampling(self):
        signature = 'Signed-off-by: Helper Name <helper@example.org>'
        for message in (signature, 'Fix test\n' + signature, 'Fix test\n\n' + signature + '\nMore content',
                        'Copyright notice\n\n' + signature, 'Title\n\n' + signature + '\n\n-- \nRemoved footer'):
            with self.subTest(message=message):
                data = material('pr')
                data['commits'][0]['message'] = message
                text, note = render(data)
                self.assertNotIn('Helper Name', text + str(note))
                self.assertNotIn('helper@example.org', text + str(note))
                self.assertFalse(note['semantic_change_review_required'])
                self.assertEqual(note['anonymized_users'], 2)

    def test_repository_uses_each_file_language_and_output_lines(self):
        data = material(text='# contact: author@example.org\nprint(1)\n')
        data['files'].append(dict(path='other.js', text='// Contact author@example.org\n'))
        text, note = render(data)
        events = note['anonymization_events']
        self.assertEqual([e['context'] for e in events], ['comment', 'comment'])
        self.assertFalse(note['semantic_change_review_required'])
        self.assertEqual(note['anonymized_unique_values'], {'email': 1})
        self.assertTrue(all('ANON_EMAIL_1' in text.splitlines()[e['line'] - 1] for e in events))

    def test_prose_is_safe_but_embedded_code_is_not(self):
        data = material('pr')
        data['body'] = 'Please contact engineer@example.org about the change.'
        final, note = render(data)
        self.assertNotIn('engineer@example.org', final)
        self.assertEqual([e['context'] for e in note['anonymization_events']], ['prose'])
        self.assertFalse(note['semantic_change_review_required'])
        data['body'] += '\n\n```python\nx = "engineer@example.org"\n```'
        _, note = render(data)
        self.assertTrue(note['semantic_change_review_required'])

    def test_only_code_string_replacements_get_sampling_hint(self):
        for body, context in [
            ('value = "author@example.org"\n', 'string'),
            ('# Copyright author@example.org\nprint(1)\n', 'uncertain'),
        ]:
            with self.subTest(context=context):
                _, note = render(material(text=body))
                self.assertEqual(note['anonymization_events'][0]['context'], context)
                self.assertEqual(note['semantic_change_review_required'], context == 'string')
        data = material('pr')
        data['commits'][0]['patches'][0]['diff'] += '+value = "author@example.org"\n'
        _, note = render(data)
        self.assertEqual(note['anonymization_events'][0]['context'], 'string')
        self.assertTrue(note['semantic_change_review_required'])

    def test_document_mentions_masked_and_spans_follow_rendered_text(self):
        data = material(text='# 多字节联系人 developer@example.org\n')
        data['files'].extend([
            dict(path='manual.md', text='For design coordination see @ExampleMaintainer in the review thread.\n'
                 'Email developer@example.org.\n```py\n@example_decorator\n```\n'),
            dict(path='reference.rst', text='Discuss this with @examplemaintainer.'),
        ])
        text, note = render(data)
        self.assertNotIn('examplemaintainer', text.lower())
        self.assertEqual(text.count('@ANON_USER_1'), 2)
        self.assertEqual(note['anonymized_users'], 2)
        self.assertEqual(note['author'], 'ANON_USER_2 Contributors')
        self.assertFalse(note['mention_review_required'])
        docs = [text[start:end] for start, end in note['document_spans']]
        self.assertEqual(docs, [
            'For design coordination see @ANON_USER_1 in the review thread.\n'
            'Email ANON_EMAIL_1.\n```py\n@example_decorator\n```',
            'Discuss this with @ANON_USER_1.',
        ])
        self.assertEqual(note['retained_patches'], [])
        self.assertEqual(render(data), (text, note))

    def test_preserve_organization_package_annotation_examples_and_indented_code(self):
        original = ('The organization @ProjectOrg supports @demo/team and @npm/package.\n'
                    'See `@myDecorator`, @Override, @param value and @GetMapping("/users").\n'
                    '    @other_annotation\n'
                    '~~~java\n@CustomMapping\npublic class Service {}\n~~~\n'
                    '<code>@keep_inline</code>\n')
        data = material(text=original)
        data['files'][0]['path'] = 'README.md'
        text, note = render(data)
        self.assertIn(original, text)
        self.assertEqual(note['anonymized_users'], 1)
        self.assertEqual(note['author'], 'ANON_USER_1 Contributors')
        self.assertFalse(note['mention_review_required'])
        data = material(text='See @demo for details.\n@MaybeDecorator\n')
        data['files'][0]['path'] = 'manual.txt'
        text, note = render(data)
        self.assertIn('@demo', text)
        self.assertIn('@MaybeDecorator', text)
        self.assertTrue(note['mention_review_required'])

    def test_profile_destination_inline_contact_and_parenthesized_role(self):
        source = ('For design coordination see [@examplemaintainer](https://github.com/ExampleMaintainer) in the review thread.\n'
                  'For design coordination see `@examplemaintainer` in the review thread.\n'
                  'To discuss the limit, ping @examplemaintainer(lead reviewer).\n')
        data = material('pr', text=source)
        data['author'] = 'examplemaintainer'
        data['files'][0]['path'] = 'manual.md'
        data['commits'][0]['patches'][0].update(path='manual.md', diff='@@ -0,0 +1,3 @@\n' +
                                               ''.join('+' + line for line in source.splitlines(True)))
        text, note = render(data)
        self.assertNotIn('examplemaintainer', text.lower())
        self.assertEqual(text.count('@' + note['author']), 6)
        self.assertIn('`@ANON_USER_1` in the review thread', text)
        self.assertIn('ping @ANON_USER_1(lead reviewer)', text)
        self.assertFalse(note['mention_review_required'])

    def test_ambiguous_inline_and_mismatched_profiles_need_review(self):
        for source in ('See `@someone`.', 'See `@SomeOne`.', 'Thanks [@someone](https://github.com/another).'):
            data = material(text=source)
            data['files'][0]['path'] = 'manual.md'
            self.assertTrue(render(data)[1]['mention_review_required'])
        source = ('Organization [@org](https://github.com/org) supports `@org/pkg`.\n'
                  'Example `@custom`. @GetMapping("/users") and `@Override`.\n'
                  '```md\nContact [@someone](https://github.com/someone)\n```\n')
        data = material(text=source)
        data['files'][0]['path'] = 'manual.md'
        text, note = render(data)
        self.assertIn(source, text)
        self.assertFalse(note['mention_review_required'])

    def test_one_alias_across_pr_body_author_review_patch_and_post_file(self):
        data = material('pr', text='See @Alice for details.\n')
        data['author'] = 'alice'
        data['body'] = 'Please ask @ALICE and @bob.\n'
        data['commits'][0]['message'] = 'Fix recommended by @Alice'
        data['files'][0]['path'] = 'README.md'
        patch = data['commits'][0]['patches'][0]
        patch.update(path='README.md', diff='@@ -1 +1,4 @@\n-Ask @alice\n+See @Alice for details.\n'
                     '+```py\n+@preserve\n+```\n')
        data['review_comments'] = [dict(author='Bob', body='Confirmed with @alice.', created_at='2020-01-02',
                                        originalCommit={'oid':data['sha']}, path='README.md',
                                        diff_hunk='@@ -1 +1 @@\n+Ask @alice\n')]
        text, note = render(data)
        self.assertNotIn('alice', text.lower())
        self.assertNotIn('alice', str(note).lower())
        self.assertNotIn('@bob', text.lower())
        self.assertEqual(note['author'], 'ANON_USER_1')
        self.assertIn('**ANON_USER_2**', text)
        self.assertIn('+@preserve', text)
        self.assertEqual(text.count('@ANON_USER_1'), 7)
        self.assertEqual(note['retained_patches'], [[data['sha'], 'README.md']])
        begin, end = note['document_spans'][0]
        self.assertEqual(text[begin:end], 'See @ANON_USER_1 for details.')

    def test_only_retained_rounds_reported_and_source_decorators_preserved(self):
        data = material('pr')
        data['commits'].insert(0, dict(sha='c'*40, message='Setup', patches=[
            dict(path='a.py', diff='', why='oversize'),
            dict(path='temporary.py', diff='@@ -0,0 +1,2 @@\n+# Consult @testcontact\n+@example\n',
                 status='added')]))
        data['commits'][1]['patches'].append(dict(path='temporary.py', status='removed',
            diff='@@ -1,2 +0,0 @@\n-# Consult @testcontact\n-@example\n'))
        text, note = render(data)
        self.assertEqual(note['retained_patches'], [['c'*40, 'temporary.py'],
                         [data['sha'], 'a.py'], [data['sha'], 'temporary.py']])
        self.assertNotIn('@testcontact', text)
        self.assertIn('+@example', text)
        self.assertIn('-@example', text)
        self.assertEqual(note['document_spans'], [])
        self.assertNotIn('retained_patches', note['assembly'])
