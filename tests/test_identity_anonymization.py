"""Identity targets are washed together; terminal scans use the actual body."""
import unittest
from datacollect.source_filter import Mentions, social_url_safe, language_for
from datacollect.repo_checks import _residual_mentions, _text_contact
from datacollect.text import anonymize, find_pii_candidates
from tests.test_machine_checks import evaluate


class IdentityAnonymization(unittest.TestCase):
    def test_emphasized_social_links_share_alias_and_reject_raw_personal_targets(self):
        for wrap in ('_', '**'):
            m = Mentions('org/project')
            body = wrap + 'Author on X: [@alice](https://x.com/alice)' + wrap
            cleaned = m.document(body, language='Markdown')
            self.assertNotIn('alice', cleaned)
            self.assertIn('[@ANON_USER_1](https://x.com/ANON_USER_1)' + wrap, cleaned)
            self.assertFalse(_text_contact(cleaned, 'org/project'))
            self.assertEqual(m.document(cleaned, language='Markdown'), cleaned)
        for url in ('https://x.com/alice_', 'https://twitter.com/bob', 'https://t.me/charlie',
                    'https://linkedin.com/in/dave'):
            self.assertTrue(_text_contact('_[' + url + '](' + url + ')_', 'org/project'))
        self.assertFalse(_text_contact('Project on X: https://x.com/org', 'org/project', owner_type='Organization'))
        for line in ('Author: https://x.com/org', 'Project on X: https://x.com/alice',
                     'Official https://x.com/org?via=alice'):
            self.assertTrue(_text_contact(line, 'org/project', owner_type='Organization'))
        self.assertTrue(_text_contact('Official https://x.com/org', 'org/project', owner_type='User'))
        m = Mentions('org/project')
        notice = '_Copyright 2026 [Alice Smith](https://x.com/alice)_'
        cleaned = m.document(notice, language='Markdown')
        self.assertIn('Copyright 2026 [Alice Smith]', cleaned)
        self.assertIn('https://x.com/ANON_USER_1', cleaned)
        self.assertNotIn('x.com/alice', cleaned)
        self.assertEqual(m.document('Written by Alice Smith'), 'Written by ANON_USER_1')

    def test_explicit_personal_author_links_are_washed_without_changing_code_or_copyright(self):
        m = Mentions('org/project')
        for body in ('* @author alice / http://alice.dev/', '* @author Alice Smith (https://alice.dev/)',
                     '<p>Written by <a href="https://alice.dev">Alice Smith</a></p>',
                     '<p>Authored by <a href="https://alice.dev">alice</a></p>'):
            cleaned = m.document(body, language='HTML')
            self.assertNotIn('alice', cleaned.lower())
            self.assertFalse(_text_contact(cleaned, 'org/project'))
            if body.startswith('<p>'):
                indented = m.document('      ' + body, language='HTML')
                self.assertNotIn('alice', indented.lower())
                self.assertFalse(_text_contact(indented, 'org/project'))
        for body in ('// Copyright (c) 2026 Alice Smith', 'const API = "https://service.dev";',
                     'const HTML = \'Written by <a href="https://alice.dev">Alice Smith</a>\';',
                     '* @author org / https://org.dev/',
                     '<p>Written by <a href="https://org.dev">Project Team</a></p>'):
            self.assertEqual(m._personal_author_links(body), body)
        literal = ('      <script>\nconst HTML = `\n'
                   '      <p>Written by <a href="https://alice.dev">Alice Smith</a></p>\n`;\n'
                   '      </script>')
        self.assertEqual(Mentions('org/project').document(literal, language='HTML'), literal)
        self.assertEqual(Mentions('org/project')._html_author_links(literal.replace('\n', '\u2028', 1)),
                         literal.replace('\n', '\u2028', 1))
        copyright = '      <p>Copyright 2026 Alice Smith. Written by <a href="https://alice.dev">Alice Smith</a></p>'
        self.assertEqual(m._html_author_links(copyright), copyright)
        self.assertTrue(_text_contact('Contact: https://myblog.me', 'org/project'))
        source = ('// The code was written by Alice Smith as part of an upstream implementation.\n'
                  '// Copyright 2026 Alice Smith\n')
        cleaned = m.code(source, 'JavaScript')
        self.assertNotIn('written by Alice Smith', cleaned)
        self.assertIn('Copyright 2026 Alice Smith', cleaned)

    def test_profiles_follow_badges_and_visible_account_share_one_alias(self):
        m = Mentions('alice/project')
        original = ('[Follow @Alice](https://twitter.com/intent/follow?screen_name=Alice) '
                    '[![alice](https://img.shields.io/twitter/follow/alice?style=social)]'
                    '(https://x.com/alice) Ask @alice.')
        result = m.document(original, language='Markdown')
        self.assertNotIn('alice', result.lower())
        self.assertEqual(set(m.users.values()), {'ANON_USER_1'})
        self.assertEqual(Mentions('alice/project').document(result, language='Markdown'), result)
        self.assertFalse(_text_contact(result, 'alice/project'))

    def test_all_parameters_are_checked_after_anonymous_path(self):
        for url in ('https://twitter.com/ANON_USER_1?via=alice',
                    'https://x.com/ANON_USER_1?screen_name=${target}&related=alice',
                    'https://twitter.com/intent/tweet?text=%40alice&via=ANON_USER_1',
                    'https://x.com/intent/follow?screen_name=bad.name'):
            self.assertFalse(social_url_safe(url), url)
        for url in ('https://x.com/ANON_USER_1?via=ANON_USER_2',
                    'https://twitter.com/intent/tweet?text=Share%20this',
                    'https://twitter.com/intent/tweet?url=[[url]]',
                    'https://twitter.com/hashtag/engineering'):
            self.assertTrue(social_url_safe(url), url)
        m = Mentions('org/demo')
        out = m.document('https://x.com/alice?via=alice&related=bob&screen_name=alice')
        self.assertNotIn('alice', out)
        self.assertNotIn('bob', out)
        self.assertTrue(social_url_safe(out))
        encoded = m.document('https://x.com/ANON_USER_1?related=alice%3AJane%20Doe%2Cbob')
        self.assertNotIn('alice', encoded)
        self.assertNotIn('Jane', encoded)
        self.assertNotIn('bob', encoded)
        self.assertTrue(social_url_safe(encoded))

    def test_exact_social_platform_roots_have_no_account_target(self):
        for url in ('https://x.com', 'https://x.com/', 'https://twitter.com/', 'https://www.linkedin.com'):
            self.assertTrue(social_url_safe(url), url)
            self.assertFalse(_text_contact('href="' + url + '"', 'org/demo'), url)
        for url in ('https://x.com?via=alice', 'https://x.com/?via=ANON_USER_1',
                    'https://x.com#alice', 'https://x.com?', 'https://x.com#',
                    'https://alice@x.com', 'https://alice:password@x.com/',
                    'https://x.com:443', 'https://x.com:bad', 'https://x.com/alice'):
            self.assertFalse(social_url_safe(url), url)
            self.assertTrue(_text_contact('href="' + url + '"', 'org/demo'), url)

    def test_share_text_and_localized_linkedin_targets_are_anonymous(self):
        m = Mentions('org/demo')
        text = ('https://twitter.com/intent/tweet?text=Thanks%20%40alice&via=alice '
                'https://co.linkedin.com/in/alice/')
        out = m.document(text)
        self.assertNotIn('alice', out)
        for url in out.split():
            self.assertTrue(social_url_safe(url))

    def test_technical_share_can_precede_a_real_identity(self):
        safe = 'https://twitter.com/intent/tweet?text=Share%20${title}'
        self.assertFalse(_text_contact(safe, 'org/demo'))
        self.assertTrue(_text_contact(safe + ' https://twitter.com/real_account', 'org/demo'))
        self.assertTrue(_text_contact('https://co.linkedin.com/in/alice', 'org/demo'))
        self.assertTrue(_text_contact('Author: <a href="https://someone.example">Jane Doe</a>', 'org/demo'))
        self.assertFalse(_text_contact('<a href="/?author=2">List</a><a href="https://example.net">Next</a>', 'org/demo'))

    def test_metadata_and_contributor_roster_names_are_not_copyright(self):
        m = Mentions('org/demo')
        source = ('## Authors and Contributors\n@alice (Jane Doe, author)\n'
                  '<a href="https://github.com/alice"><img alt="Jane Doe" src="avatar.png">Jane Doe</a>\n'
                  '## License\nCopyright 2026 Jane Doe\n')
        out = m.document(source, language='Markdown')
        self.assertNotIn('@alice', out)
        self.assertNotIn('Jane Doe, author', out)
        self.assertIn('Copyright 2026 Jane Doe', out)
        metadata = '"author": "Kent C. Dodds <me@example.org> (https://personal.example.org)"'
        out = m.code(metadata, 'JSON')
        self.assertNotIn('Kent C. Dodds', out)
        self.assertNotIn('personal.example', out)

    def test_roff_signature_washes_email_without_changing_font_markup(self):
        m = Mentions('org/demo')
        source = r'Written by Jane Doe <\fIjane@vision\-media\.ca\fR>'
        out = m.document(source, language='Text')
        out, _ = anonymize(out, 'Text')
        self.assertNotIn('Jane Doe', out)
        self.assertNotIn('vision', out)
        self.assertIn(r'\fIANON_EMAIL_1\fR', out)
        self.assertFalse(find_pii_candidates(out))

    def test_extensionless_changelog_and_inline_html_do_not_hide_later_credit(self):
        self.assertEqual(language_for('CHANGELOG'), 'Text')
        m = Mentions('owner/project')
        source = 'Use `<script>` here.\nFixed #1 (@owner)\n  - thanks @alice\n'
        out = m.document(source, language='Text')
        self.assertNotIn('@owner', out)
        self.assertNotIn('@alice', out)
        self.assertFalse(m.review_required)
        m = Mentions('org/demo')
        mixed = m.document('The browser event was written by `@alice`.', language='Markdown')
        self.assertNotIn('@alice', mixed)

    def test_lua_and_jsdoc_tags_are_technical_but_neighbors_are_washed(self):
        for language, source in (('Lua', '---@class Widget\n---@return string\n-- Ask @alice'),
                                 ('JavaScript', '/**\n * @private\n * @api public\n * Ask @alice\n */')):
            m = Mentions('org/demo')
            out = m.code(source, language)
            self.assertIn('@ANON_USER_1', out)
            self.assertNotIn('@alice', out)
            self.assertFalse(m.review_required)
            self.assertEqual(Mentions('org/demo').code(out, language), out)

    def test_historic_marker_is_diagnostic_and_final_body_is_scanned(self):
        body = '# Copyright 2026 Jane Doe\n# @param value\n'
        note = dict(mention_review_required=True, document_spans=[], code_spans=[[0, len(body), 'Python']])
        self.assertFalse(_residual_mentions(body, note, 'org/demo', []))
        leaked = body + '# Ask @alice\n'
        note['code_spans'] = [[0, len(leaked), 'Python']]
        self.assertTrue(_residual_mentions(leaked, note, 'org/demo', []))

    def test_post_url_and_unlinked_assertion_are_semantic_risk(self):
        m = Mentions('org/demo')
        m.code('url := "https://twitter.com/alice/status/123"\nexpected := "alice"', 'Go')
        self.assertTrue(m.semantic_review_required)
        m = Mentions('org/demo')
        m.code('const href = "https://twitter.com/alice";', 'TypeScript')
        self.assertFalse(m.semantic_review_required)
        m = Mentions('org/demo')
        m.code('const endpoint = "https://twitter.com/alice";\nfetch(endpoint);', 'TypeScript')
        self.assertTrue(m.semantic_review_required)
        result = evaluate(kind='pr', mutate=lambda body, note: note.update(identity_semantic_review_required=True) or body)
        self.assertIn('redaction_semantic_risk', result['reasons'])
        repo_res = evaluate(kind='repo', mutate=lambda body, note: note.update(identity_semantic_review_required=True) or body)
        self.assertNotIn('redaction_semantic_risk', repo_res['reasons'])
        self.assertIn('identity_semantic_review_required', repo_res['metrics']['observed_redaction_semantic_risk'])

    def test_organization_roles_need_matching_root_and_fixed_org_evidence(self):
        for line in ('Maintainer: Example Foundation <https://example.dev/>',
                     'contact details at https://example.dev/contact/'):
            self.assertFalse(_text_contact(line, 'example/demo', owner_type='Organization'))
        self.assertTrue(_text_contact('Maintainer: Example Foundation <https://example.dev/>', 'unrelated/ordinary', owner_type='User'))
        self.assertTrue(_text_contact('Author: Jane Doe Team <https://janedoe.org/>', 'unrelated/ordinary', owner_type='Organization'))
        self.assertTrue(_text_contact('Maintainer: Jane Doe <https://example.dev/>', 'example/demo', owner_type='Organization'))
        self.assertTrue(_text_contact('contact details at https://example.dev/contact/', 'example/demo', owner_type='User'))

class JsonAuthorSemantics(unittest.TestCase):
    def test_nonmanifest_same_value_fixture_is_anonymous_and_requires_review(self):
        import json
        m = Mentions('org/demo')
        original = json.dumps({'author': 'Jane Doe', 'expected_author': 'Jane Doe'})
        output = json.loads(m.code(original, 'JSON'))
        self.assertNotEqual(output['author'], output['expected_author'])
        self.assertTrue(m.semantic_review_required)
        self.assertTrue(output['author'].startswith('ANON_USER_'))
        # The final decision records semantic risk as an observation on Repos
        # (decoupled from PR holds) while PRs still hold redaction_semantic_risk.
        repo_result = evaluate(kind='repo', extra_files=[dict(path='fixture.json', text=original)])
        self.assertNotIn('redaction_semantic_risk', repo_result['reasons'])
        self.assertIn('identity_semantic_review_required', repo_result['metrics']['observed_redaction_semantic_risk'])
        pr_result = evaluate(kind='pr', mutate=lambda body, note: note.update(identity_semantic_review_required=True) or body)
        self.assertIn('redaction_semantic_risk', pr_result['reasons'])

    def test_fixed_production_manifest_proves_attribution_but_fixtures_do_not(self):
        import json
        from datacollect.text import anonymize
        original = json.dumps({'name': 'demo', 'author': 'Jane Doe <jane@example.org> (https://github.com/alice)'})
        for path, risk in [('package.json', False), ('packages/widget/package.json', False),
                           ('tests/package.json', True), ('tests/fixtures/package.json', True),
                           ('fixture.json', True)]:
            with self.subTest(path=path):
                m = Mentions('org/demo')
                m.learn_sources({'files': [dict(path=path, text=original)]})
                output = m.code(original, 'JSON', path=path)
                self.assertNotIn('Jane Doe', output)
                self.assertNotIn('github.com/alice', output)
                output = anonymize(output, 'JSON')[0]
                self.assertFalse(find_pii_candidates(output))
                self.assertEqual(m.semantic_review_required, risk)
        self.assertTrue(evaluate(extra_files=[dict(path='package.json', text=original)])['passed'])

    def test_manifest_name_cannot_hide_same_value_or_nested_functional_field(self):
        import json
        for fields in ({'expected_author': 'Jane Doe'}, {'config': {'author': 'John Smith'}}):
            original = json.dumps(dict(name='demo', author='Jane Doe', **fields))
            m = Mentions('org/demo')
            m.learn_sources({'files': [dict(path='package.json', text=original)]})
            m.code(original, 'JSON', path='package.json')
            self.assertTrue(m.semantic_review_required)
        original = json.dumps({'name': 'demo', 'author': 'Jane Doe'})
        m = Mentions('org/demo')
        m.learn_sources({'files': [dict(path='package.json', text=original)]})
        m.code(original + '\n', 'JSON', path='package.json')
        self.assertTrue(m.semantic_review_required)

    def test_unrelated_manifest_cannot_supply_evidence_for_a_fixture(self):
        import json
        original = json.dumps({'name': 'demo', 'author': 'Jane Doe'})
        m = Mentions('org/demo')
        m.learn_sources({'files': [dict(path='package.json', text=original)]})
        m.code(original, 'JSON', path='fixtures/copy.json')
        self.assertTrue(m.semantic_review_required)
        m = Mentions('org/demo')
        m.code('{"author":"Example Foundation"}', 'JSON')
        self.assertFalse(m.semantic_review_required)
