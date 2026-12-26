import unittest

from datacollect.source_filter import Mentions


class TechnicalMentions(unittest.TestCase):
    def assert_patch(self, path, line, *, review=False, participants=()):
        diff = '@@ -1 +1 @@\n+' + line + '\n'
        mentions = Mentions('example/project')
        mentions.participants = set(participants)
        result = mentions.patch(path, diff)
        if not review:
            self.assertEqual(result, diff)
        self.assertEqual(mentions.review_required, review)

    def test_xml_macro_names_and_version_values(self):
        for line in (
            '    <token name="@TOOL_VERSION@">482</token>',
            '<token name="@VERSION_SUFFIX@">0</token>',
            '<tool id="analysis" version="@TOOL_VERSION@+galaxy@VERSION_SUFFIX@">',
            '<requirement type="package" version="@TOOL_VERSION@">analysis</requirement>',
            "<token name='@BUILD_NUMBER@'>1</token>",
        ):
            with self.subTest(line=line):
                self.assert_patch('tools/analysis.xml', line)

    def test_xml_requires_paired_variables_in_explicit_template_slots(self):
        for line in (
            '<token name="@TOOL_VERSION">482</token>',
            '<token name="@Tool_Version@">482</token>',
            '<token name="@ALICE@">482</token>',
            '<token name="@alice_smith@">482</token>',
            '<token name="@TOOL_VERSION@@someone">482</token>',
            '<token name="@TOOL_VERSION@">@someone</token>',
            '<tool user="@ALICE_SMITH@" version="@TOOL_VERSION@">',
            '<tool version="@TOOL_VERSION@" note="@someone">',
            '<tool version="@TOOL_VERSION@" author="Alice Smith">',
            '<note>@TOOL_VERSION@</note>',
            '"<token name=\'@TOOL_VERSION@\'>482</token>"',
            '<!-- <token name="@TOOL_VERSION@">482</token> -->',
            '<tool version="@TOOL_VERSION@"> <!-- @someone -->',
            '<tool version="@TOOL_VERSION@" note="bad"tail">',
        ):
            with self.subTest(line=line):
                self.assert_patch('tools/analysis.xml', line, review=True)
        self.assert_patch('src/analysis.py', '<token name="@TOOL_VERSION@">482</token>', review=True)
        self.assert_patch('src/Analysis.java', '<token name="@TOOL_VERSION@">482</token>', review=True)

    def test_xml_participant_collisions_and_mixed_accounts_stay_reviewed(self):
        for line, participant in (
            ('<token name="@TOOL_VERSION@">482</token>', 'tool_version'),
            ('<tool version="@TOOL_VERSION@+galaxy@VERSION_SUFFIX@">', 'version_suffix'),
        ):
            self.assert_patch('tools/analysis.xml', line, review=True, participants={participant})
        self.assert_patch('tools/analysis.xml', '<token name="@TOOL_VERSION@" by="@alice">482</token>',
                          review=True, participants={'alice'})

    def test_xml_multiline_comments_and_cdata_are_not_template_context(self):
        for opening, closing in (('<!--', '-->'), ('<![CDATA[', ']]>')):
            for prefix in ('+', '-', ' '):
                with self.subTest(opening=opening, prefix=prefix):
                    diff = ('@@ -1,3 +1,3 @@\n' + prefix + opening + '\n'
                            + prefix + '<token name="@TOOL_VERSION@">482</token>\n'
                            + prefix + closing + '\n')
                    mentions = Mentions('example/project')
                    self.assertEqual(mentions.patch('tools/analysis.xml', diff), diff)
                    self.assertTrue(mentions.review_required)
        # Removing a comment opener affects only the old side.
        diff = ('@@ -1,3 +1,2 @@\n-<!--\n'
                '+<token name="@TOOL_VERSION@">482</token>\n-plain comment\n--->\n')
        mentions = Mentions('example/project')
        self.assertEqual(mentions.patch('tools/analysis.xml', diff), diff)
        self.assertFalse(mentions.review_required)

    def test_java_parameter_annotations_require_a_complete_declaration(self):
        for line in (
            '      @Path("account") String account,',
            '      @Query("region") String region);',
            '      @example.http.Path("cluster") final String cluster,',
        ):
            self.assert_patch('src/Api.java', line)
        for line in (
            '@Path("@someone") String account,',
            '@Reviewer("Alice Smith") String user,',
            '@Path("") String account,',
            '@Path("https://example.org/account") String account,',
            '@Path("account") String account, // ask @someone',
            '@Path("account") String account, "@someone"',
            '@Path("account") String account, @someone',
            '"A @Path parameter must not come after a @Query. (parameter #6)"',
            '/* @Path("account") String account, @someone */',
            '@Path("account") String',
            '@alice("account") String account,',
            'Ask @Path("account") String account,',
        ):
            with self.subTest(line=line):
                # Comment lines may anonymize accounts rather than set review_required.
                mentions = Mentions('example/project')
                diff = '@@ -1 +1 @@\n+' + line + '\n'
                result = mentions.patch('src/Api.java', diff)
                self.assertTrue(mentions.review_required or result != diff)
        self.assert_patch('src/Api.java', '@Path("account") String account,',
                          review=True, participants={'path'})
        self.assert_patch('src/api.py', '@Path("account") String account,', review=True)

    def test_java_multiline_comments_and_text_blocks_disable_parameter_syntax(self):
        for opening, closing in (('/*', '*/'), ('String message = """', '""";')):
            for prefix in ('+', '-', ' '):
                with self.subTest(opening=opening, prefix=prefix):
                    diff = ('@@ -1,3 +1,3 @@\n' + prefix + opening + '\n'
                            + prefix + '@Path("account") String account,\n'
                            + prefix + closing + '\n')
                    mentions = Mentions('example/project')
                    mentions.patch('src/Api.java', diff)
                    self.assertTrue(mentions.review_required)

    def test_xml_comments_keep_existing_account_and_name_anonymization(self):
        diff = '@@ -1 +1 @@\n+<!-- Ask @someone. Author: Alice Smith. -->\n'
        mentions = Mentions('example/project')
        result = mentions.patch('tools/analysis.xml', diff)
        self.assertNotIn('@someone', result)
        self.assertNotIn('Alice Smith', result)
        self.assertFalse(mentions.review_required)

    def test_technical_patch_does_not_clear_other_machine_checks(self):
        from unittest.mock import patch
        from tests.assembly_fixtures import material
        from tests.test_machine_checks import evaluate

        for path, line in (
            ('tools/analysis.xml', '<token name="@TOOL_VERSION@">482</token>'),
            ('src/Api.java', '@Path("account") String account,'),
        ):
            def source(kind, **options):
                data = material(kind, **options)
                data['files'][0]['path'] = path
                data['commits'][0]['patches'][0].update(
                    path=path, diff='@@ -1 +1 @@\n-old value\n+' + line + '\n')
                return data

            with self.subTest(path=path), patch('tests.test_machine_checks.material', side_effect=source):
                self.assertTrue(evaluate(kind='pr')['passed'])
                pii = evaluate(kind='pr', mutate=lambda text, note: text + ' person@example.org\n')
                self.assertIn('privacy_signal', pii['reasons'])
                self.assertTrue(pii['diagnostics']['privacy_signal']['pii_text'])
                context = evaluate(kind='pr', mutate=lambda text, note:
                                   note.update(context_review_required=True) or text)
                self.assertIn('missing_key_context_review', context['reasons'])


if __name__ == '__main__':
    unittest.main()
