"""Generic syntax fixes with real-policy counterexamples; no network or scanner."""
from collections import Counter
from pathlib import Path
import os
import textwrap
import time
import unittest
from unittest.mock import patch

from datacollect.machine_checks import _copyright, _family, _license_findings, _restricted_content
from datacollect.repository_licenses import _attribution_holder, _license_words
from datacollect.source_filter import Mentions
from tests.test_machine_checks import MIT, CODE, evaluate
from tests.test_scancode_fallback import detection
from datacollect.repository_licenses import scan_license

APACHE = (Path(__file__).parent / 'fixtures/licenses/Apache-2.0.txt').read_text()


class QualityRecognition(unittest.TestCase):
    def test_holder_initials_preserve_terms_and_extra_clauses(self):
        for holder in ('Copyright 2026 Alice B. Example', 'Copyright J. R. Smith',
                       'Copyright 2020 Alex C. Jones and contributors'):
            self.assertTrue(_copyright(holder.lower()), holder)
            self.assertIsNotNone(_attribution_holder(holder))
            self.assertEqual(_family(MIT.replace(b'Copyright (c) 2025 Example Project', holder.encode())), 'MIT')
        for holder in ('Copyright Alice B. Example. Extra obligations apply.',
                       'Copyright Alice B. Example under private terms',
                       'Copyright J. Extra obligations apply',
                       'Copyright Alice. This code is proprietary',
                       'Copyright Alice B. Example; commercial use only'):
            self.assertFalse(_copyright(holder.lower()), holder)
            self.assertIsNone(_attribution_holder(holder), holder)
            self.assertIsNone(_family(MIT.replace(b'Copyright (c) 2025 Example Project', holder.encode())))

    def test_wrapped_copyright_clauses_remain_operative_words(self):
        clause = 'copyright notice that is included in or attached to the Work'
        self.assertIsNone(_attribution_holder(clause))
        self.assertIn('copyright notice that is included', _license_words(clause))
        for width in (40, 57, 88):
            # Put the operative lower-case copyright clause at the start of a line.
            wrapped = APACHE.replace('a copyright notice', 'a\ncopyright notice')
            self.assertEqual(_license_words(wrapped), _license_words(APACHE))

    def test_scanner_accepts_complete_apache_terms_without_illustrative_appendix(self):
        operative = APACHE.partition('APPENDIX:')[0].strip()
        for body, expected in ((operative, 'allow'),
                               (operative.replace('perpetual, worldwide', 'temporary, worldwide'), 'defer'),
                               (operative[:500], 'defer')):
            payload = detection('Apache-2.0', body)
            payload['license_references'][0]['text'] = APACHE
            result = scan_license(body.encode(), runner=lambda _: payload)
            self.assertEqual(result['status'], expected)
        payload = detection('Apache-2.0', operative)
        payload['license_references'][0]['text'] = APACHE
        result = scan_license((operative + '\nAdditional fees apply.').encode(), runner=lambda _: payload)
        self.assertEqual(result['status'], 'defer')

    def test_whole_apache_notices_allow_only_comma_and_wrapping(self):
        marker = 'Licensed under the Apache License, Version 2.0 (the "License");'
        notice = marker + APACHE.rsplit(marker, 1)[1]
        notice = ' '.join(notice.split()).replace('BASIS,', 'BASIS')
        for width in (42, 75, 120):
            source = '\n'.join('# ' + line for line in textwrap.wrap(notice, width))
            self.assertFalse(_license_findings('src/tool.py', source, 'Apache-2.0')['conflict'])
            for extra in ('\n# License: Custom-License', '\n# Additional license terms apply.',
                          '\n# Licensed under MIT'):
                self.assertTrue(_license_findings('src/tool.py', source + extra, 'Apache-2.0')['conflict'])
        for changed in (notice.replace('except in compliance', 'without compliance'),
                        notice.replace('LICENSE-2.0', 'LICENSE-2.1'),
                        notice.replace('writing,', 'writing'), notice[:250]):
            self.assertTrue(_license_findings('src/tool.py', '# ' + changed, 'Apache-2.0')['conflict'])

    def test_event_references_require_declarations_and_keep_contacts(self):
        data = {'files': [{'path': 'docs/api.mdx', 'text':
            '<Panel @resize="handleResize">\n'
            '| `@active-change` | `Panel` | `(value, details)`: state |\n'},
            {'path': 'src/options.ts', 'text': 'interface Options { onOpenChange?: (open: boolean) => void }'}]}
        for name in ('resize', 'active-change', 'open-change'):
            text = f'Use `@{name}` for the event.'
            mentions = Mentions('example/project'); mentions.learn_sources(data)
            self.assertEqual(mentions.document(text), text)
            self.assertFalse(mentions.review_required)
            unknown = Mentions('example/project')
            unknown.document(text); self.assertTrue(unknown.review_required)
            self.assertNotEqual(mentions.document(f'Contact `@{name}`'), f'Contact `@{name}`')
        known = Mentions('example/project'); known.learn_sources(data); known.participants = {'resize'}
        self.assertNotEqual(known.document('Thanks `@resize`'), 'Thanks `@resize`')
        known.document('Use `@other_account` for details.'); self.assertTrue(known.review_required)

    def test_input_examples_need_exact_paired_assertions(self):
        typed = 'editor.type("hello @xy")'; asserted = 'expect(editor.text).toBe("hello @xy")'
        data = {'files': [{'path': 'src/editor.test.ts', 'text': typed + '\n' + asserted}]}
        for line in (typed, asserted):
            mentions = Mentions('example/project'); mentions.learn_sources(data)
            diff = '@@ -1 +1 @@\n+' + line
            self.assertEqual(mentions.patch('src/editor.test.ts', diff), diff)
            self.assertFalse(mentions.review_required)
        for body in (typed, asserted, typed + '\n' + asserted.replace('@xy', '@other')):
            mentions = Mentions('example/project'); mentions.learn_sources({'files':[{'path':'src/editor.test.ts','text':body}]})
            mentions.patch('src/editor.test.ts', '@@ -1 +1 @@\n+' + typed)
            self.assertTrue(mentions.review_required)
        mentions = Mentions('example/project'); mentions.learn_sources(data); mentions.participants = {'xy'}
        mentions.patch('src/editor.test.ts', '@@ -1 +1 @@\n+' + typed)
        self.assertTrue(mentions.review_required)
        for path, line in (('src/editor.ts', typed),
                           ('src/editor.test.ts', 'account = "hello @xy"'),
                           ('src/editor.test.ts', typed + '; user = "@xy"')):
            mentions = Mentions('example/project'); mentions.learn_sources(data)
            mentions.patch(path, '@@ -1 +1 @@\n+' + line)
            self.assertTrue(mentions.review_required)

    def test_css_literals_keep_other_accounts_and_unknown_strings_reviewed(self):
        for line in ('sheet.css = `@layer app { .item { color: red } }`',
                     "'@layer app { .item { display: none } }'"):
            mentions = Mentions('example/project')
            diff = '@@ -1 +1 @@\n+' + line
            self.assertEqual(mentions.patch('src/style.ts', diff), diff)
            self.assertFalse(mentions.review_required)
        for line in ('sheet.css = `@layer app { color: red }`; const account = "@person"',
                     'sheet.css = `@layer app { /* contact @person */ }`',
                     'sheet.css = `@unknown app { color: red }`',
                     'sheet.css = `@layer app { color: red`'):
            mentions = Mentions('example/project'); mentions.patch('src/style.ts', '@@ -1 +1 @@\n+' + line)
            self.assertTrue(mentions.review_required or mentions.users)

    def test_dns_proprietary_is_a_record_type_only_with_technical_context(self):
        for body in ('// The ALIAS proprietary record type is a DNS extension.',
                     '// A proprietary DNS record type is flattened into CNAME records.',
                     '// A proprietary Top-Level CNAME (TLC) record type is specific to the DNS provider.'):
            self.assertFalse(_restricted_content(body))
        for body in ('// This source is proprietary.',
                     '// A proprietary record type is supported.',
                     '// Proprietary DNS record type; redistribution is forbidden.',
                     '// DNS proprietary record type under commercial license.',
                     '// DNS proprietary record type; this source is proprietary.',
                     '// DNS proprietary record type. This file is proprietary and confidential.'):
            self.assertTrue(_restricted_content(body), body)

    def test_prewarm_result_errors_are_reused_only_inside_one_assessment(self):
        calls = Counter()
        def scanner(raw, **options):
            calls[raw] += 1
            time.sleep(.01)
            return {'status': 'error', 'reason': 'TimeoutError'}
        extra = [{'path':'NOTICE','text':'A component notice needing review'},
                 {'path':'licenses-report.txt','text':'A separate dependency report needing review'}]
        with patch.dict(os.environ, DATACOLLECT_SCANCODE_SOCKET='/unused', DATACOLLECT_SCANCODE_CONCURRENCY='2'), \
             patch('datacollect.machine_checks.scan_component', side_effect=scanner):
            for expected in (1, 2):
                result = evaluate(extra_licenses=extra)
                self.assertIn('additional_license_review', result['reasons'])
                self.assertFalse(result['passed'])
                self.assertEqual(sorted(calls.values()), [expected, expected])

    def test_technical_fix_never_removes_other_policy_reasons(self):
        holder = MIT.replace(b'Copyright (c) 2025 Example Project', b'Copyright 2026 Alice B. Example')
        for tail, reason in (('# No AI training', 'no_training_clause'),
                             ('# Contact person@example.org', None),
                             ('# Copied from https://external.example/code', 'unconfirmed_origin_or_third_party'),
                             ('# License: LicenseRef-Unknown', 'license_conflict')):
            with patch('datacollect.machine_checks.scan_component', return_value={'status':'error'}):
                result = evaluate(rights=holder, text=CODE + tail + '\n')
            if reason:
                self.assertIn(reason, result['reasons'])
        pii = evaluate(rights=holder, mutate=lambda text,note: text+'person@example.org\n')
        self.assertIn('privacy_signal', pii['reasons'])


if __name__ == '__main__':
    unittest.main()
