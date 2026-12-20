import json
import unittest

from datacollect.machine_checks import assess
from datacollect.text import clean


MIT = b"""MIT License

Copyright (c) 2025 Example Project

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
"""

# A compact lexical fixture. The token count is supplied by the upstream counter.
CODE = ''.join(f'def compute_{name}(values):\n    if values:\n        return {name}(values)\n'
               for name in ('sum', 'min', 'max', 'all', 'any', 'list', 'sorted', 'iter', 'tuple', 'len'))
PIN = 'a' * 40


def evaluate(text=CODE, rights=MIT, key='src/model.py', witness='LICENSE', archive=False,
             pin=PIN, rights_pin=PIN, proof_updates=None, **updates):
    body = text.encode()
    raw = f'https://raw.githubusercontent.com/org/repo/{pin}/'
    url = raw + key
    terms = f'https://github.com/org/repo/blob/{rights_pin}/{witness}'
    proof = dict(origin='github_raw', final_url=url, rights_final_url=raw + witness, rights_reference_url=terms)
    if archive:
        base = f'https://codeload.github.com/org/repo/tar.gz/{pin}'
        url, terms = base + '#' + key, base + '#' + witness
        proof = dict(origin='archive', final_url=base, rights_member=witness)
    proof.update(native_key=key, url=url, expected_bytes=len(body), received_bytes=len(body),
                 rights_bytes=len(rights), rights_location='rights/example', rights_url=terms)
    proof.update(proof_updates or {})
    row = dict(channel='GitHub', project='org/repo', kind='code', item_id=1, primary_language='Python',
               native_key=key, url=url, expected_bytes=len(body), rights_location='rights/example',
               rights_url=terms, boundary_note=json.dumps(proof), token_count=32768)
    row.update(updates)
    cleaned, note = clean(body, language=row['primary_language'])
    return assess(row, cleaned, rights, note)


class MachineChecks(unittest.TestCase):
    def hold(self, reason, **kwargs):
        result = evaluate(**kwargs)
        self.assertFalse(result['passed'])
        self.assertIn(reason, result['reasons'])
        return result

    def test_pinned_native_and_archive(self):
        for archive in (False, True):
            for witness, scope in [('LICENSE', 'root'), ('src/LICENSE.md', 'ancestor')]:
                result = evaluate(text='# SPDX-License-Identifier: MIT\n' + CODE, archive=archive, witness=witness)
                self.assertEqual(result['reasons'], [])
                self.assertTrue(result['passed'])
                self.assertEqual((result['license_family'], result['license_scope']), ('MIT', scope))
                self.assertTrue(all(result['metrics']['flow_by_third']))

    def test_source_commit_path_and_complete_bytes(self):
        for options in (dict(pin='main', rights_pin='main'), dict(rights_pin='b' * 40),
                        dict(witness='other/LICENSE'), dict(witness='NOTICE'),
                        dict(boundary_note='bad JSON'), dict(archive=True, proof_updates={'rights_member': 'COPYING'}),
                        dict(proof_updates={'received_bytes': 1}), dict(proof_updates={'rights_bytes': 0}),
                        dict(proof_updates={'rights_final_url': 'https://example.org/LICENSE'})):
            with self.subTest(options=options):
                self.hold('source_or_license_boundary', **options)

    def test_reject_keyword_only_modified_mixed_or_unattributed_grants(self):
        for rights in (b'', b'\xff', b'MIT License', MIT[:500], MIT + b'Except for commercial use.',
                       MIT.replace(b'without restriction', b'with restrictions'),
                       MIT[MIT.index(b'Permission'):], MIT + MIT):
            self.hold('license_unconfirmed', rights=rights)

    def test_file_specific_conflict_even_at_end(self):
        for message in ('SPDX-License-Identifier: MIT OR Apache-2.0', 'GPLv3', 'See LICENSES/QL-LICENSE',
                        'Keep this notice in all copies.', 'Released under the BSD-style license'):
            self.hold('license_conflict', text=CODE + '# ' + message + '\n')

    def test_privacy_signals_and_evidence_are_redacted(self):
        for text in ('# Thanks @sample_contact\n', '# @sample_contact\n', '# sample_contact at example.com\n'):
            result = self.hold('privacy_signal', text=text + CODE)
            self.assertNotIn('sample_contact', json.dumps(result))
        self.hold('privacy_signal', author='user@example.org')
        self.hold('anonymization_review', text='# Copyright user@example.org\n' + CODE)
        self.hold('anonymization_review', text=CODE + 'value = "user@example.org"\n')
        self.assertTrue(evaluate(text='# @param values\n' + CODE + 'value = 1234567890123456\n')['passed'])

    def test_test_third_party_and_generated(self):
        for path in ('tests/core.py', 'lib/autotest/core.py', 'src/UnitTests/core.py', 'src/testserverclient/x.py'):
            self.hold('test_or_example', key=path)
        self.hold('test_or_example', text=CODE + 'def test_parser():\n    pass\n')
        for path in ('third_party/core.py', 'lib/pkg-1.2.3/core.py', 'vendor/core.py'):
            self.hold('unconfirmed_origin_or_third_party', key=path)
        self.hold('generated_or_bundled', text='# Generated by a compiler\n' + CODE)
        self.hold('generated_or_bundled', key='src/generated/core.py')
        self.hold('restricted_or_prohibited', text='# Proprietary and confidential\n' + CODE)
        self.hold('restricted_or_prohibited', text=CODE + '# credential stealer\n')

    def test_generation_and_license_restrictions_are_independent(self):
        for key, prefix in [('some.py', '# Code generated by a compiler. DO NOT EDIT.'),
                            ('old_pb2.py', '# Generated by protoc')]:
            result = self.hold('generated_or_bundled', key=key, text=prefix + '\n' + CODE)
            self.assertNotIn('restricted_or_prohibited', result['reasons'])

    def test_measured_length_content_distribution_and_integrity(self):
        self.hold('below_token_floor', token_count=32767)
        self.hold('language_or_header_review', key='src/model.ts')
        self.hold('uncertain_code_structure', text=CODE + 'broken = (')
        for body in (CODE * 40, 'data = "if x: call(x)"\n' * 200, CODE + '# if f(x)\n' * 200 + CODE):
            self.hold('insufficient_logic_or_repetition', text=body)
