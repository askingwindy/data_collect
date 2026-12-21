import json
import unittest
from unittest.mock import patch

from datacollect.machine_checks import assess
from hashlib import sha256
from datacollect.assembly import build
from tests.assembly_fixtures import material, row_for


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


def evaluate(text=CODE, rights=MIT, key='src/model.py', witness='LICENSE', kind='repo',
             rights_pin=PIN, proof_updates=None, extra_licenses=(), delete_only=False, **updates):
    data = material(kind, text=text)
    data['licenses'] = list(extra_licenses)
    if kind == 'repo':
        data['files'][0]['path'] = key
    if delete_only:
        data['files'] = [dict(path='a.py', status='removed')]
        data['commits'][0]['patches'][0].update(status='removed', diff='@@ -1 +0,0 @@\n' +
                                               ''.join('-' + line + '\n' for line in text.splitlines()))
    raw = json.dumps(data).encode()
    row = row_for(data)
    cleaned, note = build(row, raw)
    terms = f'https://github.com/demo/cache/blob/{rights_pin}/{witness}'
    proof = dict(sha=PIN, license_path=witness, expected_bytes=len(raw), received_bytes=len(raw),
                 kind=kind, project=row['project'], native_key=row['native_key'], url=row['url'],
                 rights_sha256=sha256(rights).hexdigest(), rights_bytes=len(rights),
                 rights_location='rights/example', rights_url=terms)
    proof.update(proof_updates or {})
    row.update(item_id=1, primary_language=note['primary_language'], expected_bytes=len(raw),
               rights_location='rights/example', rights_url=terms, boundary_note=json.dumps(proof), token_count=32000)
    row.update(updates)
    return assess(row, cleaned, rights, note, raw)


class MachineChecks(unittest.TestCase):
    def hold(self, reason, **kwargs):
        result = evaluate(**kwargs)
        self.assertFalse(result['passed'])
        self.assertIn(reason, result['reasons'])
        return result

    def test_pinned_repo_and_pr(self):
        for kind in ('repo', 'pr'):
            result = evaluate(text='# SPDX-License-Identifier: MIT\n' + CODE, kind=kind)
            self.assertEqual(result['reasons'], [])
            self.assertTrue(result['passed'])
            self.assertEqual((result['license_family'], result['license_scope']), ('MIT', 'root'))
            self.assertTrue(all(result['metrics']['flow_by_third']))

    def test_source_commit_path_and_complete_bytes(self):
        for options in (dict(rights_pin='b'*40), dict(witness='other/LICENSE'), dict(witness='NOTICE'),
                        dict(boundary_note='bad JSON'), dict(proof_updates={'rights_sha256': 'a' * 64}),
                        dict(proof_updates={'received_bytes': 1}), dict(proof_updates={'rights_bytes': 0})):
            with self.subTest(options=options):
                self.hold('source_or_license_boundary', **options)
        self.hold('additional_license_review', proof_updates={'license_paths':['LICENSE','src/COPYING']})

    def test_reject_keyword_only_modified_mixed_or_unattributed_grants(self):
        for rights in (b'', b'\xff', b'MIT License', MIT[:500], MIT + b'Except for commercial use.',
                       MIT.replace(b'without restriction', b'with restrictions'),
                       MIT[MIT.index(b'Permission'):], MIT + MIT):
            self.hold('license_unconfirmed', rights=rights)

    def test_file_specific_conflict_even_at_end(self):
        for message in ('SPDX-License-Identifier: MIT OR Apache-2.0', 'GPLv3', 'See LICENSES/QL-LICENSE',
                        'Keep this notice in all copies.', 'Released under the BSD-style license',
                        'Licensed under MIT or GPLv3'):
            self.hold('license_conflict', text=CODE + '# ' + message + '\n')

    def test_privacy_signals_and_evidence_are_redacted(self):
        for text in ('# Thanks @sample_contact\n', '# @sample_contact\n', '# sample_contact at example.com\n'):
            result = self.hold('privacy_signal', text=text + CODE)
            self.assertNotIn('sample_contact', json.dumps(result))
        self.hold('privacy_signal', author='user@example.org')
        self.hold('anonymization_review', text='# Copyright user@example.org\n' + CODE)
        self.assertTrue(evaluate(text='# Contact user@example.org\n' + CODE)['passed'])
        self.hold('anonymization_review', text=CODE + 'value = "user@example.org"\n')
        self.assertTrue(evaluate(text='# @param values\n' + CODE + 'value = 1234567890123456\n')['passed'])

    def test_retain_tests_and_check_third_party_or_prohibited_content(self):
        self.assertTrue(evaluate(key='tests/core.py')['passed'])
        self.hold('unconfirmed_origin_or_third_party', key='lib/pkg-1.2.3/core.py')
        self.hold('restricted_or_prohibited', text=CODE + '# credential stealer\n')

    def test_document_and_deletion_evidence(self):
        doc = ("The scheduler assigns each request to a worker.\n"
               "Workers retain a receipt when changing state.\n"
               "The audit compares receipts against the queue.\n")
        self.assertTrue(evaluate(key='manual.md', text=doc)['passed'])
        self.assertTrue(evaluate(kind='pr', delete_only=True)['passed'])
        self.hold('insufficient_logic_or_repetition', key='manual.md', text='Repeated filler.\n' * 20)

    def test_scoped_licenses_not_discussion_mentions(self):
        self.assertTrue(evaluate(text=CODE + '\n# Compare tools using GPLv3 and Apache License.\n')['passed'])
        records = [{'path':'src/COPYING','text':MIT.decode()},
                   {'path':'other/LICENSE','text':'unknown grant'},
                   {'path':'src/NOTICE','text':'Copyright 2024 Example Authors'}]
        proof = {'license_paths':['LICENSE', *(r['path'] for r in records)]}
        self.assertTrue(evaluate(extra_licenses=records, proof_updates=proof)['passed'])
        records[0] = {'path':'src/COPYING','text':'unverified grant'}
        self.hold('additional_license_review', extra_licenses=records, proof_updates=proof)

    def test_apache_attribution_uses_source_or_notice_not_wrapper(self):
        rights = b'isolated Apache attribution fixture'
        with patch('datacollect.machine_checks._family', return_value='Apache-2.0'):
            body = CODE
            self.hold('attribution_missing', text=body, rights=rights)
            late = '# ' + 'x' * 4200 + '\n' + body + '# Copyright 2024 Example Authors\n'
            self.assertNotIn('attribution_missing', evaluate(text=late, rights=rights)['reasons'])
            notice = [{'path':'src/NOTICE','text':'Copyright 2024 Example Authors'}]
            self.assertTrue(evaluate(text=body, rights=rights, extra_licenses=notice,
                                     proof_updates={'license_paths':['LICENSE','src/NOTICE']})['passed'])
            notice[0]['text'] = 'Copyright [yyyy] [name of copyright owner]'
            self.hold('attribution_missing', text=body, rights=rights, extra_licenses=notice,
                      proof_updates={'license_paths':['LICENSE','src/NOTICE']})

    def test_measured_length_content_distribution_and_integrity(self):
        self.hold('below_token_floor', token_count=31999)
        self.hold('uncertain_code_structure', text=CODE + 'broken = (')
        for body in (CODE * 10, 'data = "if x: call(x)"\n' * 200, CODE + '# if f(x)\n' * 200 + CODE):
            self.hold('insufficient_logic_or_repetition', text=body)
