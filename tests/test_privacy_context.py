"""PII candidates and anonymization evidence operate on original text only."""
import json
import unittest
from datacollect.text import clean, find_pii_candidates, context_scan


class PrivacyContextTests(unittest.TestCase):
    def test_technical_paths_require_both_structure_and_filename_and_preserve_other_contacts(self):
        from urllib.parse import quote
        from datacollect.source_filter import content_reason
        for path in ['patches/my-lib@3.2.1.patch', 'src/snapshots/db__run@check_3.yaml.snap',
                     'backlog/tasks/id-42 - Replace-@org-foo-bar-with-other-tool.md',
                     'asset/AppIcon.appiconset/icon-60@2x.png', 'images/icon-20@2x.png', 'notes/a@2x.png']:
            self.assertFalse(find_pii_candidates(path), path)
            self.assertFalse(find_pii_candidates('https://host/a/' + quote(path)), path)
            self.assertEqual(find_pii_candidates(path + ' user@example.org'), {'email'})
        for path in ['notes/author@private.png', 'src/snapshots/name@user.snap',
                     'tasks/id-2 - author@example.md', 'patches/name@private.patch',
                     'icons.appiconset/icon@2x.png.org', 'xpatches/name@2.0.1.patch']:
            self.assertIn('email', find_pii_candidates(path), path)
        snapshot = '---\nsource: src/config.rs\nexpression: config\n---\ndata\n'
        self.assertEqual(content_reason('snapshots/id.snap', snapshot), 'generated')
        self.assertIsNone(content_reason('snapshots/id.snap', 'manual data\n'))
        self.assertIsNone(content_reason('src/input.snap', snapshot))

    def test_all_labels_and_encoded_metadata(self):
        for value in ['phone: 13800138000', 'social_account: @alice_dev', 'social_account: 12345678',
                      '电话：13800138000', '手机：13800138000', 'phone=+8613800138000', '联系电话：13800138000', '手机号：13800138000', '身份证号: 110101199001011234', '银行卡号: 6222021234567890123',
                      '微信号：alice_dev', 'QQ号: 123456789', '"phone": "13800138000"']:
            with self.subTest(value=value):
                self.assertIn('labelled_identifier', find_pii_candidates(value))
                final, _ = clean(value.encode(), 'Python')
                self.assertFalse(find_pii_candidates(final))
        for value in ['https://example.org/?social_account=alice',
                      'https://example.org/?phone=%2B8613800138000',
                      'https://example.invalid/?email=alice%40example.org',
                      'https://example.invalid/?phone%3A%2013800138000',
                      '%E5%BE%AE%E4%BF%A1%E5%8F%B7%EF%BC%9Aalice_dev']:
            with self.subTest(value=value):
                self.assertTrue(find_pii_candidates(value))
                final, note = clean(value.encode(), 'Java')
                self.assertFalse(find_pii_candidates(final))
                self.assertFalse(note['semantic_change_review_required'])

    def test_aliases_and_plain_code_are_not_candidates(self):
        for value in ['phone: ANON_LABELLED_IDENTIFIER_1', 'wechat: ANON_LABELLED_IDENTIFIER_1',
                      'value = 13800138000', '@decorator(module.function)',
                      '0x123456789abcdef@0x12345', 'https://example.org/docs/file',
                      'phone_count = 13800138000', 'phone = 2 * 123456789',
                      'qq = queue.pop()', 'social_account = username', 'phone=1234567-2345678']:
            with self.subTest(value=value):
                self.assertFalse(find_pii_candidates(value))
                self.assertEqual(clean(value.encode(), 'Python')[0], value)

    def test_comment_and_string_semantics_and_no_private_evidence(self):
        for language, raw, risk, context in [
            ('Python', '# contact alice@example.org\n', False, 'comment'),
            ('Python', 'url = "https://example.org/alice@example.org"\n', True, 'string'),
            ('Java', '// contact alice@example.org\n', False, 'comment'),
            ('Java', 'String x = "alice@example.org";\n', True, 'string'),
            (None, '# contact alice@example.org\n', False, 'uncertain'),
            ('Python', 'alice@example.org\n', False, 'code'),
        ]:
            with self.subTest(language=language, raw=raw):
                final, note = clean(raw.encode(), language)
                self.assertTrue('ANON_EMAIL_1' in final)
                self.assertEqual(note['semantic_change_review_required'], risk)
                self.assertEqual(note['anonymization_events'][0]['context'], context)
                self.assertEqual(note['anonymization_events'][0]['line'], 1)
                self.assertNotIn('alice', json.dumps(note))

    def test_rust_and_cpp_apostrophes_do_not_hide_string_redactions(self):
        for language, source in [
            ('Rust', """fn f<'a>(s: &str) { let t = "don't // contact@example.org"; }"""),
            ('Rust', """let _ = r#"text " https://contact@example.org"#;"""),
            ('C++', """auto n = 1'000; auto s = "don't // contact@example.org";"""),
            ('C++', """auto s = R"tag(text " https://contact@example.org)tag";"""),
        ]:
            with self.subTest(language=language, source=source):
                _, note = clean(source.encode(), language)
                self.assertTrue(note['semantic_change_review_required'])
                self.assertEqual(note['anonymization_events'][0]['context'], 'string')

    def test_rust_and_cpp_ordinary_comments_still_work(self):
        for language, prefix in [('Rust', "fn f<'a>(_: &'a str) {}"), ('C++', "auto n = 1'000;")]:
            with self.subTest(language=language):
                _, note = clean((prefix + ' // contact@example.org\n').encode(), language)
                self.assertFalse(note['semantic_change_review_required'])
                self.assertEqual(note['anonymization_events'][0]['context'], 'comment')

    def test_unknown_context_records_event_without_string_hint(self):
        _, note = clean(b"let broken = ' // contact@example.org", 'Rust')
        self.assertFalse(note['semantic_change_review_required'])
        self.assertEqual(note['anonymization_events'][0]['context'], 'uncertain')

    def test_all_contact_forms_use_consistent_alias(self):
        raw = b'# <alice at example dot org>\n# alice@example.org\n# contact: alice_at_example_dot_org\n'
        final, note = clean(raw, 'Python')
        self.assertEqual(final.count('ANON_EMAIL_1'), 3)
        self.assertEqual(note['anonymized_unique_values'], {'email': 1})
        self.assertFalse(note['semantic_change_review_required'])
        self.assertEqual(clean(final.encode(), 'Python')[0], final)

    def test_original_email_extent_and_connected_at_signs_are_idempotent(self):
        for raw in [b'url = "https://example.org/a%20b@example.org"',
                    b'value = "first@middle.test@example.org"']:
            final, note = clean(raw, 'Go')
            self.assertIn('ANON_EMAIL_1', final)
            self.assertFalse(find_pii_candidates(final))
            self.assertEqual(clean(final.encode(), 'Go')[0], final)
            self.assertTrue(note['semantic_change_review_required'])

    def test_alias_numbering_preserves_obfuscated_contact_priority(self):
        raw = b'# direct@example.org\n# <spaced at example dot org>\n'
        final, _ = clean(raw, 'Python')
        self.assertEqual(final, '# ANON_EMAIL_2\n# <ANON_EMAIL_1>\n')

    def test_alias_prefix_in_real_email_is_still_detected(self):
        self.assertEqual(find_pii_candidates('ANON_person@example.org'), {'email'})

    def test_fast_privacy_checks_keep_case_encoded_and_archive_matches(self):
        from datacollect.text import has_email
        cases = [
            ('<ALICE AT EXAMPLE DOT ORG>', True, {'email'}),
            ('archive /PIPERMAIL/group/index.html\nalice AT example.org wrote:', True, {'email'}),
            ('ordinary documentation at example.org', False, set()),
            ('alice%40example.org', False, {'encoded_email'}),
            ('\u624b\u673a\u53f7\uff1a13800138000', False, {'labelled_identifier'}),
            ('<alice\tat\texample.org>', True, {'email'}),
            ('value = 20 % 3; alpha_at_beta_dot_org', False, set()),
        ]
        for value, direct, expected in cases:
            with self.subTest(value=value):
                self.assertEqual(has_email(value), direct)
                self.assertEqual(find_pii_candidates(value), expected)

    def test_unicode_and_escaped_email_literals_keep_valid_syntax(self):
        raw = r'items = ("café@example.net", r"caf\xe9@example.net", "δοκιμή@παράδειγμα.δοκιμή")'
        final, note = clean(raw.encode(), 'Python')
        self.assertEqual(final, 'items = ("ANON_EMAIL_1", r"ANON_EMAIL_2", "ANON_EMAIL_3")')
        self.assertEqual([e['context'] for e in note['anonymization_events']], ['string'] * 3)

    def test_adjacent_comments_do_not_swallow_code(self):
        raw = '// first comment\nString x = "alice@example.org"; // second comment\n'
        final, note = clean(raw.encode(), 'Java')
        self.assertTrue(note['semantic_change_review_required'])
        self.assertEqual(note['anonymization_events'][0]['context'], 'string')

    def test_shared_scanner_preserves_physical_offsets(self):
        text = 'x = "hello"\n# text\ny = 3\n'
        masked, regions, error = context_scan(text, 'Python')
        self.assertIsNone(error)
        self.assertEqual(len(masked), len(text))
        self.assertEqual(masked.count('\n'), text.count('\n'))
        self.assertEqual([r['kind'] for r in regions], ['string', 'comment'])


if __name__ == '__main__':
    unittest.main()
