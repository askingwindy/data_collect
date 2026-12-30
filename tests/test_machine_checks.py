import json
import os
from pathlib import Path
import unittest
from unittest.mock import patch

from datacollect import pr_checks, repo_checks
from datacollect.repo_checks import _text_contact
from hashlib import sha1, sha256
from datacollect.errors import AssemblyRejected
from datacollect.assembly import build
from datacollect.repository_licenses import Grant, GRANTS
from tests.assembly_fixtures import material, row_for
from datacollect.source_filter import Mentions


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

BSD = b"""Copyright (c) Example Project and contributors.
All rights reserved.
Redistribution and use in source and binary forms, with or without modification,
are permitted provided that the following conditions are met:
1. Redistributions of source code must retain the above copyright notice,
this list of conditions and the following disclaimer.
2. Redistributions in binary form must reproduce the above copyright notice,
this list of conditions and the following disclaimer in the documentation
and/or other materials provided with the distribution.
3. Neither the name of Example nor the names of its contributors may be used
to endorse or promote products derived from this software without
specific prior written permission.
THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND
ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED
WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE
DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT OWNER OR CONTRIBUTORS BE LIABLE FOR
ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES
(INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES;
LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON
ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT
(INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE OF THIS
SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
"""

APACHE_HEADER = ('# Copyright 2026 Example Project\n'
                 '# Licensed under the Apache License, Version 2.0 (the "License");\n'
                 '# distributed under the License is distributed on an "AS IS" BASIS,\n')

# A compact lexical fixture. The token count is supplied by the upstream counter.
CODE = ''.join(f'def compute_{name}(values):\n    if values:\n        return {name}(values)\n'
               for name in ('sum', 'min', 'max', 'all', 'any', 'list', 'sorted', 'iter', 'tuple', 'len'))
PIN = 'a' * 40
DOC = ("The scheduler assigns each request to a worker.\n"
       "Workers retain a receipt when changing state.\n"
       "The audit compares receipts against the queue.\n")


def evaluate(text=CODE, rights=MIT, key='src/model.py', witness='LICENSE', kind='repo',
             rights_pin=PIN, proof_updates=None, extra_licenses=(), delete_only=False,
             commits=None, review_comments=(), mutate=None, extra_files=(), **updates):
    data = material(kind, text=text)
    data['licenses'] = [dict(path=witness, text=rights.decode(errors='replace')), *extra_licenses]
    if kind == 'repo':
        data['files'][0]['path'] = key
        data['files'].extend(extra_files)
    if commits:
        data['commits'] = commits
    if review_comments:
        data['review_comments'] = review_comments
    if delete_only:
        data['files'] = [dict(path='a.py', status='removed')]
        data['commits'][0]['patches'][0].update(status='removed', diff='@@ -1 +0,0 @@\n' +
                                               ''.join('-' + line + '\n' for line in text.splitlines()))
    raw = json.dumps(data).encode()
    row = row_for(data)
    cleaned, note = build(row, raw)
    if mutate:
        cleaned = mutate(cleaned, note)
    terms = f'https://github.com/demo/cache/blob/{rights_pin}/{witness}'
    proof = dict(sha=PIN, license_path=witness, expected_bytes=len(raw), received_bytes=len(raw),
                 license_paths=[item['path'] for item in data['licenses']],
                 kind=kind, project=row['project'], native_key=row['native_key'], url=row['url'],
                 rights_sha256=sha256(rights).hexdigest(), rights_bytes=len(rights),
                 rights_location='rights/example', rights_url=terms)
    proof.update(proof_updates or {})
    row.update(item_id=1, primary_language=note['primary_language'], expected_bytes=len(raw),
               rights_location='rights/example', rights_url=terms, boundary_note=json.dumps(proof), token_count=32000)
    row.update(updates)
    rules = pr_checks if kind == 'pr' else repo_checks
    return rules.assess(row, cleaned, rights, note, raw)


class MachineChecks(unittest.TestCase):
    def hold(self, reason, **kwargs):
        result = evaluate(**kwargs)
        self.assertFalse(result['passed'])
        self.assertIn(reason, result['reasons'])
        return result

    def test_protojson_type_keys_and_qualified_java_annotations_keep_other_accounts_reviewed(self):
        valid = {
            'events.log': ['    "@type": "type.googleapis.com/example.events.ErrorInfo",',
                           '{"@type":"type.googleapis.com/another.package.Event", "code": 7}'],
            'src/Model.java': ['  @org.example.meta.Key @net.other.json.JsonString',
                               '@io.example.types.Field @org.acme.model.Value @net.other.meta.Optional'],
        }
        invalid = {
            'events.log': ['"@alice": "type.googleapis.com/example.Person",',
                           '"@type": "https://example.org/Person",',
                           '"@type": "type.googleapis.com/Person",',
                           '"@type": "type.googleapis.com/example.Person?user=alice",',
                           '"@type": "type.googleapis.com/example.Event", "user": "@alice"',
                           '"@type": "type.googleapis.com/example.Event", "contact": "@someone"',
                           'Contact "@type": "type.googleapis.com/example.Event"',
                           '"@type": "type.googleapis.com/example.Event" trailing text'],
            'src/Model.java': ['@org.example.Key @alice',
                               '@org.example.Key @net.other.Value // ask @someone',
                               '@org.example.Key @net.other.Value "@someone"',
                               '@org.example.Key @net.other.Value("@someone")',
                               '@org.example.Key @net.other',
                               'Ask @org.example.Key @net.other.Value'],
        }
        for path, lines in valid.items():
            for line in lines:
                with self.subTest(path=path, line=line):
                    diff = '@@ -1 +1 @@\n+' + line + '\n'
                    mentions = Mentions('demo/cache')
                    self.assertEqual(mentions.patch(path, diff), diff)
                    self.assertFalse(mentions.review_required)
        for path, lines in invalid.items():
            for line in lines:
                with self.subTest(path=path, line=line):
                    mentions = Mentions('demo/cache')
                    mentions.patch(path, '@@ -1 +1 @@\n+' + line + '\n')
                    self.assertTrue(mentions.review_required)
        for path, line, participant in [('events.log', valid['events.log'][0], 'type'),
                                         ('src/Model.java', valid['src/Model.java'][0], 'org')]:
            mentions = Mentions('demo/cache')
            mentions.participants = {participant}
            mentions.patch(path, '@@ -1 +1 @@\n+' + line + '\n')
            self.assertTrue(mentions.review_required)

    def test_patch_technical_syntax_does_not_create_machine_privacy_signal(self):
        factory = material
        for path, line in [('events.log', '"@type": "type.googleapis.com/example.events.ErrorInfo",'),
                           ('src/Model.java', '@org.example.meta.Key @net.other.json.JsonString')]:
            def source(kind, **options):
                data = factory(kind, **options)
                data['files'][0]['path'] = path
                data['commits'][0]['patches'][0].update(path=path,
                    diff='@@ -1 +1 @@\n-old value\n+' + line + '\n')
                return data
            with patch('tests.test_machine_checks.material', side_effect=source):
                self.assertTrue(evaluate(kind='pr')['passed'])
                result = evaluate(kind='pr', mutate=lambda text, note: text + line + ' person@example.org\n')
                self.assertIn('privacy_signal', result['reasons'])
                self.assertTrue(result['diagnostics']['privacy_signal']['pii_text'])
                result = evaluate(kind='pr', review_comments=[dict(path=path, body='Ask @someone for help.',
                    author='reviewer', created_at='2020-01-01', originalCommit=dict(oid=PIN),
                    diff_hunk='@@ -1 +1 @@\n+' + line + ' "@unresolved"\n')])
                self.assertIn('privacy_signal', result['reasons'])

    def test_verified_organization_support_links_keep_personal_and_mixed_contacts_blocked(self):
        link = '[contact Example Labs support](https://support.examplelabs.com/support/s/)'
        self.assertFalse(_text_contact('Read the troubleshooting guide, then ' + link + '.',
                                       'examplelabs/docs', owner_type='Organization'))
        for text, project, owner in [
            (link, 'examplelabs/docs', 'User'), (link, 'other/docs', 'Organization'),
            (link.replace('Example Labs', 'Alice Smith'), 'examplelabs/docs', 'Organization'),
            ('Author Alice Smith: ' + link, 'examplelabs/docs', 'Organization'),
            ('Contact Alice Smith via ' + link, 'examplelabs/docs', 'Organization'),
            (link.replace('support.examplelabs.com', 'support.examplelabs.com[bad'), 'examplelabs/docs', 'Organization'),
            (link.replace('support.examplelabs.com', 'support.examplelabs.com:invalid'), 'examplelabs/docs', 'Organization'),
            ('Employee Alice Smith: ' + link, 'examplelabs/docs', 'Organization'),
            ('Alice Smith: ' + link, 'examplelabs/docs', 'Organization'),
            (link.replace('/support/s/', '/users/alice/'), 'examplelabs/docs', 'Organization'),
            (link.replace('/support/s/', '/support/alice/'), 'examplelabs/docs', 'Organization'),
            (link.replace('/support/s/', '/support/s/?user=alice'), 'examplelabs/docs', 'Organization'),
            (link.replace('/support/s/', '/support/s/#alice'), 'examplelabs/docs', 'Organization'),
            (link.replace('support.examplelabs.com', 'examplelabs.evil.com'), 'examplelabs/docs', 'Organization'),
            (link.replace('support.examplelabs.com', 'twitter.com'), 'examplelabs/docs', 'Organization'),
            (link + ' or person@example.org', 'examplelabs/docs', 'Organization'),
            (link + ' or @someone', 'examplelabs/docs', 'Organization'),
            (link + ' or contact someone at example.org', 'examplelabs/docs', 'Organization'),
            (link + ' [profile](https://other.example.org/)', 'examplelabs/docs', 'Organization'),
        ]:
            with self.subTest(project=project, owner=owner, text=text):
                self.assertTrue(_text_contact(text, project, owner_type=owner))

    def test_pinned_repo_and_pr(self):
        for kind in ('repo', 'pr'):
            result = evaluate(text='# SPDX-License-Identifier: MIT\n' + CODE, kind=kind)
            self.assertEqual(result['reasons'], [])
            self.assertTrue(result['passed'])
            self.assertEqual((result['license_family'], result['license_scope']), ('MIT', 'root'))
            self.assertEqual(result['metrics']['retained_files'], 1)

    def test_contributor_rosters_preserve_attribution_and_check_actual_contacts(self):
        def read_back(cleaned, note):
            self.assertIn('Copyright Example Contributors', cleaned)
            self.assertNotIn('user@example.org', cleaned)
            return cleaned

        self.assertTrue(evaluate(key='docs/AUTHORS.md', text='Copyright Example Contributors <user@example.org>\n',
                                 mutate=read_back)['passed'])
        for leaked in ('user@example.org', 'https://twitter.com/someone', 'Phone: +1 202-555-0100'):
            self.hold('privacy_signal', key='CONTRIBUTORS', text=DOC,
                      mutate=lambda text, note: text.replace('worker.', leaked))
        commit = material('pr')['commits'][0]
        commit['patches'].append(dict(path='AUTHORS', status='removed',
                                      diff='@@ -1 +0,0 @@\n-Fixture Contributor\n'))
        self.assertTrue(evaluate(kind='pr', commits=[commit])['passed'])
        self.assertTrue(evaluate(key='models/authors.py')['passed'])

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
        for message in ('SPDX-License-Identifier: MIT AND LicenseRef-Unknown', 'GPLv9', 'See LICENSES/QL-LICENSE',
                        'Keep this notice in all copies.', 'Released under the BSD-style license',
                        'Licensed under MIT and LicenseRef-Unknown'):
            self.hold('license_conflict', text=CODE + '# ' + message + '\n')
        # Permissive whitelisted SPDX sub-licenses (Apache-2.0) inside MIT repo are allowed.
        self.assertTrue(evaluate(text=CODE + '# SPDX-License-Identifier: MIT AND Apache-2.0\n')['passed'])
        for dual, chosen in (('SPDX-License-Identifier: MIT OR Apache-2.0', ['MIT']),
                             ('Licensed under MIT or GPLv3', ['MIT'])):
            res = evaluate(text=CODE + '# ' + dual + '\n')
            self.assertTrue(res['passed'], (dual, res))
            self.assertEqual(res['metrics'].get('selected_license_options'), chosen)

    def test_attribution_and_serial_comma_variants_still_require_complete_terms(self):
        mit = MIT.replace(b'2025 Example Project', b'2017 to present Sample Services Inc. and individual contributors.')
        bsd = BSD.replace(b'this list of conditions and', b'this list of conditions, and')
        self.assertTrue(evaluate(rights=mit)['passed'])
        self.assertTrue(evaluate(rights=bsd)['passed'])
        for changed in (mit.replace(b'Inc.', b'Inc. No resale.'),
                        mit.replace(b'Inc.', b'Inc. under additional terms'),
                        mit.replace(b'Inc.', b'Inc. Additional fees apply.'),
                        bsd.replace(b'and the following disclaimer', b'if separately approved'),
                        bsd.split(b'THIS SOFTWARE IS PROVIDED')[0], bsd + b' Exclusive terms.'):
            self.hold('license_unconfirmed', rights=changed)
        self.hold('additional_license_review', rights=mit,
                  extra_licenses=[dict(path='LICENSE.other', text='Component terms')],
                  proof_updates={'license_paths': ['LICENSE', 'LICENSE.other']})

    def test_complete_grants_with_standard_preamble_and_project_name(self):
        reordered = MIT.replace(b'MIT License\n\n', b'').replace(b'\n\nPermission', b'\n\nMIT License\n\nPermission')
        self.assertTrue(evaluate(rights=reordered)['passed'])
        self.assertTrue(evaluate(rights=BSD)['passed'])
        for body in (BSD.replace(b'Neither', b'Either'), BSD + b'Not for sale.',
                     b'Private terms\n' + MIT, MIT.replace(b'MIT License', b'BSD 3-Clause License'),
                     MIT.replace(b'Example Project', b'Example Project except commercial use'),
                     MIT.replace(b'Example Project', b'Example Project; redistribution forbidden'),
                     reordered.replace(b'Example Project', b'Example Project under GPLv3'),
                     reordered.replace(b'Example Project', b'Example Project. Additional fees apply'),
                     reordered.replace(b'MIT License', b'BSD 3-Clause License'),
                     reordered.replace(b'MIT License', b'MIT License\nRestricted use only')):
            self.hold('license_unconfirmed', rights=body)
        result = self.hold('additional_license_review', rights=BSD,
                           extra_licenses=[dict(path='LICENSE.other', text='Other component license')],
                           proof_updates={'license_paths': ['LICENSE', 'LICENSE.other']})
        self.assertEqual(result['license_family'], 'BSD-3-Clause')

    def test_local_markdown_grant_must_match_the_verified_root(self):
        statement = 'Licensed under [MIT License](./LICENSE)\n'
        self.assertTrue(evaluate(key='README.md', text=DOC + statement)['passed'])
        self.hold('license_conflict', key='docs/README.md', text=DOC + statement)
        for link in ('[MIT License](./OTHER)', '[MIT License](https://example.org/LICENSE)',
                     '[GPL-3.0-only](./LICENSE)', '[MIT License](./LICENSE) or GPLv3'):
            self.hold('license_conflict', key='README.md', text=DOC + 'Licensed under ' + link)

    def test_github_markdown_grant_requires_fixed_root_file_and_matching_label(self):
        root = dict(path='LICENSE', text=MIT.decode(), mode='100644', blob=sha1(
            f'blob {len(MIT)}\0'.encode() + MIT).hexdigest())
        target = 'https://github.com/demo/cache/blob/master/LICENSE'
        statement = f'Released under the [MIT License]({target})\n'
        params = dict(key='README.md', text=DOC + statement, extra_files=[root])
        self.assertTrue(evaluate(**params)['passed'])
        for ref in ('main', PIN):
            self.assertTrue(evaluate(**dict(params, text=DOC + statement.replace('master', ref)))['passed'])
        for text in (statement.replace('demo/cache', 'other/cache'),
                     statement.replace('/LICENSE)', '/src/LICENSE)'),
                     statement.replace('/LICENSE)', '/COPYING)'),
                     statement.replace('/master/', '/' + 'b' * 40 + '/'),
                     statement.replace('/master/', '/v1/'),
                     statement.replace('MIT License', 'GPL-3.0-only'),
                     statement.rstrip() + ' or GPLv3\n',
                     statement.rstrip() + ' with additional terms\n',
                     statement.replace('/LICENSE)', '/LICENSE?raw=1)'),
                     statement.replace('/LICENSE)', '/LICENSE#terms)')):
            with self.subTest(text=text):
                self.hold('license_conflict', **dict(params, text=DOC + text))
        # A fixed, physically verified root grant also applies to child documentation.
        self.assertTrue(evaluate(**dict(params, key='docs/README.md'))['passed'])
        self.hold('license_conflict', **dict(params, extra_files=[]))
        for changes in (dict(mode='120000'), dict(blob='b' * 40), dict(text=MIT.decode() + 'Extra.')):
            self.hold('license_conflict', **dict(params, extra_files=[dict(root, **changes)]))
        self.hold('no_training_clause', **dict(params, text=params['text'] + 'No AI training.\n'))
        self.hold('prohibited_license', **dict(params, text=DOC + statement.replace('MIT License', 'SSPL-1.0')))
        self.hold('source_or_license_boundary', **dict(params, rights_pin='b' * 40))
        self.hold('license_unconfirmed', **dict(params, rights=MIT + b'\nAdditional terms.\n'))
        self.hold('additional_license_review', **dict(params,
                  extra_licenses=[dict(path='LICENSE.other', text='Other component terms')],
                  proof_updates={'license_paths': ['LICENSE', 'LICENSE.other']}))

    @unittest.skipUnless(
        (Path(__file__).resolve().parents[1] / 'request/pr_pack/pipeline/gate.py').is_file()
        and (Path(__file__).resolve().parents[1] / 'work/models/qwen2.5.json').is_file(),
        'local customer checks')
    def test_github_root_grant_evidence_survives_reference_license_omission(self):
        base = Path(__file__).resolve().parents[1]
        root = dict(path='LICENSE', text=MIT.decode(), mode='100644', blob=sha1(
            f'blob {len(MIT)}\0'.encode() + MIT).hexdigest())
        source = ''.join(f'def calculate_{i}(values):\n'
                         f'    return sum(value * {i + 1} for value in values)\n' for i in range(1200))
        text = DOC + 'Released under the [MIT License](https://github.com/demo/cache/blob/master/LICENSE)\n'

        def verify_omission(body, note):
            self.assertNotIn('LICENSE', [part.get('path') for part in note['assembly']['parts']])
            self.assertIn('LICENSE', note['assembly']['omitted_parts'])
            return body

        with patch.dict(os.environ, DATACOLLECT_REFERENCE_PACK=str(base / 'request/pr_pack'),
                        QWEN_TOKENIZER=str(base / 'work/models/qwen2.5.json')):
            result = evaluate(key='README.md', text=text, extra_files=[root, dict(path='src/main.py', text=source)],
                              mutate=verify_omission)
        self.assertTrue(result['passed'], result)

    def test_apache_boilerplate_and_illustrative_brackets_only(self):
        # Incomplete 2-line Apache fragment in an MIT repo still triggers conflict.
        self.hold('license_conflict', text=APACHE_HEADER + CODE)
        # Use an isolated grant to test full-text matching without storing a copy of a live project.
        root = 'Example grant with fields enclosed by brackets "[]"\nCopyright [yyyy] [name of copyright owner]'
        alternate = root.translate(str.maketrans('[]', '{}'))
        digest = sha256(' '.join(root.lower().split()).encode()).hexdigest()
        with patch.dict('datacollect.repo_checks._TERMS', {digest: 'Apache-2.0'}):
            params = dict(rights=root.encode(), text=APACHE_HEADER + CODE,
                          proof_updates={'license_paths': ['LICENSE', 'src/LICENSE']},
                          extra_licenses=[dict(path='src/LICENSE', text=alternate)])
            self.assertTrue(evaluate(**params)['passed'])
            for extra in ('# SPDX-License-Identifier: LicenseRef-Unknown\n',
                          '# Licensed under the Apache License, Version 2.0 (the "License"); except resale\n'):
                self.hold('license_conflict', **dict(params, text=params['text'] + extra))
            # Ordinary code comments mentioning redistribution no longer block legal-zone restriction check.
            self.assertNotIn('restricted_or_prohibited',
                             evaluate(**dict(params, text=params['text'] + '# No redistribution\n'))['reasons'])
            result = evaluate(**dict(params, text=CODE + '# Copyright {yyyy} {name of copyright owner}\n'))
            self.assertTrue(result['passed'], result)
            self.assertFalse(result['metrics']['apache_attribution']['independent_copyright'])
            params['extra_licenses'][0]['text'] += '\nAdditional restrictions.'
            self.hold('additional_license_review', **params)
            self.hold('additional_license_review', rights=root.encode(), text=APACHE_HEADER + CODE,
                      proof_updates={'license_paths': ['LICENSE', 'NOTICE']},
                      extra_licenses=[dict(path='NOTICE', text='Licensed under the MIT License')])

    def test_apache_filled_example_requires_full_grant_without_inventing_attribution(self):
        placeholder = 'Copyright [yyyy] [name of copyright owner]'
        holder = 'Copyright 2025 Example Author'
        root = ('Apache License\nVersion 2.0, January 2004\nComplete fixture terms.\n'
                'APPENDIX: How to apply the Apache License to your work.\n\n'
                f'   {placeholder}\n\n   Licensed under the Apache License, Version 2.0 (the "License");\n')
        digest = sha256(' '.join(root.lower().split()).encode()).hexdigest()
        with patch.dict('datacollect.repo_checks._TERMS', {digest: 'Apache-2.0'}):
            filled = root.replace(placeholder, holder)
            self.assertTrue(evaluate(rights=filled.encode(), text=APACHE_HEADER + CODE)['passed'])
            self.assertTrue(evaluate(rights=filled.encode())['passed'])
            # Valid complete Apache-2.0 sub-package license with no restrictions is auto-approved.
            res_sub = evaluate(rights=filled.encode(), text=APACHE_HEADER + CODE,
                               proof_updates={'license_paths': ['LICENSE', 'src/LICENSE']},
                               extra_licenses=[dict(path='src/LICENSE', text=filled.replace('Example Author', 'Another Author'))])
            self.assertTrue(res_sub['passed'], res_sub)
            for value in ('Copyright Example Author under exclusive terms', 'Copyright 2025', 'Copyright 2025 Restricted Use',
                          'Copyright 2025 Confidential Material', 'Copyright 2025 Extra Fees',
                          holder + '. Additional terms apply.',
                          holder + '\nCopyright 2024 Another Holder'):
                self.hold('license_unconfirmed', rights=root.replace(placeholder, value).encode())
            for valid_holder in (holder + ' <user@example.org>', 'Copyright 2025 张三', 'Copyright Example Author'):
                res = evaluate(rights=root.replace(placeholder, valid_holder).encode(), text=APACHE_HEADER + CODE)
                self.assertTrue(res['passed'], (valid_holder, res))
                self.assertTrue(evaluate(rights=root.replace(placeholder, valid_holder).encode())['passed'])
            for changed in (filled.replace('Complete fixture terms.', ''), filled.split('Licensed under')[0],
                            filled + 'No redistribution.'):
                self.hold('license_unconfirmed', rights=changed.encode())

    def test_non_net_patch_licenses_and_scope(self):
        path = 'tools/temp.py'
        change = dict(path=path, status='added', diff='@@ -0,0 +1 @@\n+# SPDX-License-Identifier: LicenseRef-Unknown\n')
        undo = dict(path=path, status='removed', diff='@@ -1 +0,0 @@\n-# SPDX-License-Identifier: LicenseRef-Unknown\n')
        commits = [dict(sha='b' * 40, message='Try helper', patches=[change]), material('pr')['commits'][0]]
        commits[-1]['patches'].append(undo)
        self.hold('license_conflict', kind='pr', commits=commits)
        change.update(status='modified', before='c'*40, diff='@@ -1 +1 @@\n-old\n+new\n')
        undo.update(status='modified', after='c'*40,
                    diff='@@ -1,2 +1,2 @@\n # SPDX-License-Identifier: LicenseRef-Unknown\n-new\n+old\n')
        self.hold('license_conflict', kind='pr', commits=commits)
        undo.update(diff='@@ -1 +1 @@\n-new\n+old\n')
        self.assertTrue(evaluate(kind='pr', commits=commits)['passed'])
        self.hold('additional_license_review', kind='pr', commits=commits,
                  proof_updates={'license_paths': ['LICENSE', 'tools/COPYING']},
                  extra_licenses=[dict(path='tools/COPYING', text='unknown grant')])

    def test_same_path_only_one_round_filtered(self):
        omitted = dict(path='a.py', status='modified', why='oversize', diff='')
        retained = dict(path='a.py', status='modified', diff='@@ -1 +1 @@\n-# SPDX-License-Identifier: LicenseRef-Unknown\n+new\n')
        commits = [dict(sha='b' * 40, message='First edit', patches=[omitted]),
                   dict(sha=PIN, message='Last edit', patches=[retained])]
        self.hold('license_conflict', kind='pr', commits=commits)
        retained['diff'], omitted['diff'] = '@@ -1 +1 @@\n-old\n+new\n', retained['diff']
        self.assertTrue(evaluate(kind='pr', commits=commits)['passed'])

    def test_grant_reuse_depends_on_verified_paths_and_exact_bytes(self):
        def oid(body):
            return sha1(f'blob {len(body)}\0'.encode() + body).hexdigest()

        attached = 'Component terms: Licensed under the BSD-3-Clause license'
        notice = dict(path='NOTICE', text=attached, blob=oid(attached.encode()))
        grant = Grant('b' * 40, 'MIT', 'LICENSE', {'LICENSE': oid(MIT), 'NOTICE': notice['blob']})
        with patch.dict(GRANTS, {'demo/cache': grant}):
            params = dict(kind='pr', extra_licenses=[notice])
            result = evaluate(**params)
            self.assertTrue(result['passed'], result)
            self.assertEqual(result['license_reference'], grant.commit)
            self.assertEqual(result['license_attachments'], ['LICENSE', 'NOTICE'])
            self.hold('additional_license_review', **params, rights=MIT.replace(b'2025', b'2026'))
            self.hold('additional_license_review', **params, witness='COPYING')
            self.hold('additional_license_review', kind='pr')
            self.hold('additional_license_review', extra_licenses=[dict(notice, text=attached + ' No sales')])
            self.hold('additional_license_review', extra_licenses=[notice, dict(path='LICENSE.new', text='Other')])
            self.hold('license_conflict', **params, text=CODE + '# SPDX-License-Identifier: LicenseRef-Unknown\n')
            # Code comments mentioning "Proprietary SDK" are outside legal zones.
            self.assertNotIn('restricted_or_prohibited',
                             evaluate(**params, text=CODE * 8 + '# Proprietary SDK\n')['reasons'])
        self.hold('additional_license_review', **params)

    def test_changed_or_deleted_grants_even_when_filtered_or_reverted(self):
        for path in ('LICENSE', 'tools/COPYING', 'src/LICENSE.sdk', 'vendor/tool/LICENSE'):
            commit = material('pr')['commits'][0]
            commit['patches'].append(dict(path=path, status='removed', why='binary', diff=''))
            self.hold('additional_license_review', kind='pr', commits=[commit])
        # Standard NOTICE file touch without prohibited/no-training clauses is auto-allowed.
        notice_commit = material('pr')['commits'][0]
        notice_commit['patches'].append(dict(path='NOTICE', status='removed', why='binary', diff=''))
        self.assertNotIn('additional_license_review', evaluate(kind='pr', commits=[notice_commit])['reasons'])
        self.hold('license_conflict', kind='pr', delete_only=True,
                  text='# SPDX-License-Identifier: Proprietary\n' + CODE)
        self.assertNotIn('restricted_or_prohibited',
                         evaluate(kind='pr', delete_only=True, text=CODE + '# internal use only\n')['reasons'])

    def test_review_hunk_rights_and_unmatched_origin(self):
        review = dict(body='Review requested', author='test', path='ghost.py', created_at='2020-01-01',
                      originalCommit={'oid': 'b' * 40},
                      diff_hunk='@@ -4 +5 @@\n+# SPDX-License-Identifier: LicenseRef-Unknown\n')
        self.hold('license_conflict', kind='pr', review_comments=[review])
        review['diff_hunk'] = '@@ -4 +5 @@\n+print(1)\n'
        def check_discussion(text, note):
            self.assertEqual(text.count('Review requested'), 1)
            self.assertIn('Review requested', text.split('## 评审讨论')[1].split('## 变更轮次')[0])
            self.assertIn(dict(role='review-comment', path='pull/42/review-comments', n=1), note['assembly']['parts'])
            return text

        for path in ('ghost.py', 'a.py'):
            review['path'] = path
            result = evaluate(kind='pr', review_comments=[review], mutate=check_discussion)
            self.assertTrue(result['passed'], result)
            self.assertEqual(result['metrics']['discussion_hunks'], 1)
        review['originalCommit'] = {'oid': PIN}
        self.assertTrue(evaluate(kind='pr', review_comments=[review])['passed'])
        review['diff_hunk'] = '@@ -4 +5 @@\n # SPDX-License-Identifier: LicenseRef-Unknown\n+print(1)\n'
        self.hold('license_conflict', kind='pr', review_comments=[review])

    def test_only_rendered_review_hunks_affect_license(self):
        review = dict(body='Review requested', author='test', path='ghost.py', created_at='2020-01-01',
                      originalCommit=None, diff_hunk='@@ -4 +5 @@\n+# SPDX-License-Identifier: LicenseRef-Unknown\n')
        for changes in (dict(diff_hunk=None), dict(path='Cargo.lock'), dict(body=' ')):
            with self.subTest(changes=changes):
                self.assertTrue(evaluate(kind='pr', review_comments=[dict(review, **changes)])['passed'])
        omitted = dict(path='a.py', status='modified', why='oversize', diff='')
        commits = [dict(sha='b' * 40, message='First edit', patches=[omitted]), material('pr')['commits'][0]]
        review.update(path='a.py', originalCommit={'oid': 'b' * 40})
        self.assertTrue(evaluate(kind='pr', commits=commits, review_comments=[review])['passed'])

    def test_privacy_signals_and_evidence_are_redacted(self):
        for text in ('# Thanks @sample_contact\n', '# sample_contact at example.com\n', '# @sample_contact\n',
                     '# Author: <https://someone.example.org>\n', '# Contact: https://gitlab.com/someone\n',
                     '// https://www.linkedin.com/in/username\n'):
            result = self.hold('privacy_signal', mutate=lambda value, note: text + value)
            self.assertNotIn('sample_contact', json.dumps(result))
        self.hold('privacy_signal', author='user@example.org')
        self.assertTrue(evaluate(text='# Copyright user@example.org\n' + CODE)['passed'])
        self.assertTrue(evaluate(text='# Contact user@example.org\n' + CODE)['passed'])
        def old_marker(cleaned, note):
            note['semantic_change_review_required'] = True
            return cleaned

        self.assertTrue(evaluate(text=CODE + 'value = "user@example.org"\n', mutate=old_marker)['passed'])
        self.assertTrue(evaluate(text='# @param values\n' + CODE + 'value = 1234567890123456\n')['passed'])

    def test_documentation_references_require_matching_technical_context_and_host(self):
        link = 'https://demo.org/docs/rules/guide/#examples'
        metric = f'[Labels for metrics created by recording rules]({link}).\n'
        target = 'https://demo.org/docs/concepts/process/#definitions'
        field = f'"description": "Set by a task author. More info: {target}",\n'
        reference = f'"help": "{target}",\n'
        valid = metric + field + reference
        self.assertTrue(evaluate(text=valid + CODE)['passed'])
        for suspect in (metric.replace('recording rules', 'A. Person'),
                        metric.replace('demo.org', 'another.org'),
                        metric.replace('/rules/', '/profiles/'),
                        metric.replace('Labels for metrics', 'Guide'),
                        field, field.replace('a task', 'A. Example,') + reference,
                        valid + '# Author: https://person.dev/contact\n'):
            with self.subTest(suspect=suspect):
                self.hold('privacy_signal', text=suspect + CODE)
        self.hold('privacy_signal', author=metric.strip())

    def test_project_hostname_needs_explicit_site_sentence_and_matching_link(self):
        site = 'The Cache project site at docs.demo.org has moved.\n'
        link = '[Section](https://docs.demo.org/guide/)\n'
        self.assertTrue(evaluate(key='manual.md', text=DOC + site + link)['passed'])
        for suspect in (site, site + link.replace('demo.org', 'different.org'),
                        site.replace('site at', 'author at') + link,
                        site.replace('site at', 'site [at]') + link,
                        site + link + 'Contact: site at docs.demo.org\n'):
            self.hold('privacy_signal', key='manual.md', text=DOC + suspect)

    def test_technical_host_status_requires_fetch_evidence_per_contact_hit(self):
        status = '          echo "Triggering Go module reindex at proxy.golang.org"\n'
        fetch = '          curl -sSf "https://proxy.golang.org/github.com/project/module/@v/v1.info"\n'
        valid = status + fetch
        self.assertFalse(_text_contact(valid, 'demo/cache'))
        self.assertFalse(_text_contact(valid.replace('Go module reindex', 'package publish'), 'demo/cache'))
        self.assertTrue(evaluate(text=CODE + valid)['passed'])
        for suspect in (status, valid.replace('https://proxy.golang.org/', 'https://other.example.org/'),
                        valid.replace('curl -sSf', 'echo'),
                        status + '          curl https://other.example.org/ # https://proxy.golang.org/\n',
                        status + '          curl https://other.example.org/; echo https://proxy.golang.org/\n',
                        valid.replace('reindex at', 'sample_contact at'),
                        valid.replace('reindex at', 'reindex [at]'),
                        valid.replace('reindex at', 'reindex (at)'),
                        valid.replace('golang.org"\n', 'golang dot org"\n', 1),
                        valid.replace('Triggering Go module', 'Contact Go module'),
                        valid.replace('Triggering Go module', 'Author Go module'),
                        valid.replace('Triggering Go module', 'Email Go module'),
                        valid.replace('Triggering Go module', 'Mail Go module'),
                        valid.replace('Triggering Go module', '联系 Go module'),
                        valid.replace('Triggering Go module', '署名 Go module'),
                        valid + '# sample_contact at example.com\n',
                        status.rstrip() + '; echo "sample_contact at example.com"\n' + fetch,
                        valid + '# Author: https://someone.example.org\n'):
            with self.subTest(suspect=suspect):
                self.assertTrue(_text_contact(suspect, 'demo/cache'))
        self.hold('privacy_signal', text=CODE + valid,
                  mutate=lambda cleaned, note: cleaned + '# sample_contact at example.com\n')
        self.hold('privacy_signal', text=CODE + valid, author=status.strip())

    def test_retain_tests_and_check_third_party_or_prohibited_content(self):
        self.assertTrue(evaluate(key='tests/core.py')['passed'])
        # Bundled/dependency files are excluded per-file in assembly before repo evaluation.
        with self.assertRaises(AssemblyRejected):
            evaluate(key='lib/pkg-1.2.3/core.py')
        self.hold('restricted_or_prohibited', text=CODE + '# credential stealer\n')

    def test_private_key_delimiters_are_held_without_exposing_contents(self):
        def delimiters(label):
            return f'-----BEGIN {label}-----\n-----END {label}-----\n'

        # Empty/placeholder delimiters are no longer whole-repo blockers; real keys remain blocked.
        for label in ('PRIVATE KEY', 'RSA PRIVATE KEY', 'OPENSSH PRIVATE KEY', 'ENCRYPTED PRIVATE KEY'):
            self.assertTrue(evaluate(key='tests/example.py', text=CODE + delimiters(label))['passed'])
        real_key = ('-----BEGIN RSA PRIVATE KEY-----\n'
                    'MIIEowIBAAKCAQEA0Z3VS5JJcds3xfn/ygWyF8PbnGy0AHB7MhgHcTz6sE2I2yQ\n'
                    '-----END RSA PRIVATE KEY-----\n')
        result = self.hold('private_key_block', key='tests/example.py', text=CODE + 'x' * 0,
                           mutate=lambda cleaned, note: cleaned + real_key)
        self.assertNotIn('BEGIN', json.dumps(result))
        self.assertTrue(evaluate(text=CODE + delimiters('PUBLIC KEY'))['passed'])

    def test_external_code_origin_in_comments_only(self):
        # Open-source provenance comments no longer block whole repos/PRs.
        for comment in ('# Methods copied from Go 1.7 in net/http.',
                        '# Ported from another library, source:\n# https://example.org/project',
                        '# Taken from https://example.org/project'):
            self.assertNotIn('unconfirmed_origin_or_third_party',
                             evaluate(text=comment + '\n' + CODE)['reasons'])
        self.assertTrue(evaluate(text=CODE + 'label = "# Ported from https://example.org/lib"\n'
                                     '# Bytes copied from the request buffer.\n')['passed'])
        commit = material('pr')['commits'][0]
        commit['patches'][0]['diff'] = '@@ -1 +1 @@\n-# Copied from https://example.org/lib\n+pass\n'
        self.assertNotIn('unconfirmed_origin_or_third_party',
                         evaluate(kind='pr', commits=[commit])['reasons'])

    def test_profile_attribution_and_organization_repository_links(self):
        profile = 'https://github.com/exampleperson'
        for line in ('Originally written by [Example Person]({})', '## Credits\n* [Example]({})',
                     '最初由 [示例]({}) 编写', '## 致谢\n* [示例]({})', '版权所有 (c) [示例]({})'):
            result = self.hold('privacy_signal', key='README.md', text=DOC + line.format('X' * len(profile)),
                               mutate=lambda text, note: text.replace('X' * len(profile), profile))
            self.assertNotIn('exampleperson', json.dumps(result))
        rights = MIT.replace(b'Example Project', f'Example Person ({profile})'.encode())
        self.assertNotIn('privacy_signal', evaluate(rights=rights)['reasons'])
        self.assertTrue(evaluate(key='README.md', text=DOC + 'Thanks to [Org](https://github.com/org/repo)\n'
                                 'See https://github.com/example for projects.\n')['passed'])

    def test_document_and_deletion_evidence(self):
        self.assertTrue(evaluate(key='manual.md', text=DOC)['passed'])
        self.assertTrue(evaluate(kind='pr', delete_only=True)['passed'])
        self.hold('repeated_padding', key='manual.md', text='Repeated filler.\n' * 20)

    def test_document_residual_mentions_and_code_examples(self):
        safe = DOC + 'See organization @demo and @demo/team. Example `@example`.\n```java\n@Override\n```\n'
        self.assertTrue(evaluate(key='manual.md', text=safe)['passed'])
        self.assertTrue(evaluate(key='manual.md', text=DOC + 'Discuss this with @demo.\n')['passed'])
        source = DOC + 'For design coordination see @examplemaintainer in the review thread.\n'

        def leak(cleaned, note):
            self.assertIn('@ANON_USER_1', cleaned)
            return cleaned.replace('@ANON_USER_1', '@accountname')

        result = self.hold('privacy_signal', key='manual.md', text=source, mutate=leak)
        self.assertNotIn('accountname', json.dumps(result))
        self.assertTrue(evaluate(key='manual.md', text=DOC + 'Thanks @examplemaintainer.\n')['passed'])

    def test_scoped_licenses_not_discussion_mentions(self):
        self.assertTrue(evaluate(text=CODE + '\n# Compare tools using GPLv3 and Apache License.\n')['passed'])
        records = [{'path':'src/COPYING','text':MIT.decode()},
                   {'path':'other/LICENSE','text':'unknown grant'},
                   {'path':'src/NOTICE','text':'Copyright 2024 Example Authors'}]
        proof = {'license_paths':['LICENSE', *(r['path'] for r in records)]}
        self.assertTrue(evaluate(extra_licenses=records, proof_updates=proof)['passed'])
        records[0] = {'path':'src/COPYING','text':'unverified grant'}
        self.hold('additional_license_review', extra_licenses=records, proof_updates=proof)

    def test_apache_attribution_is_observed_without_requiring_a_new_statement(self):
        rights = b'isolated Apache attribution fixture'
        with patch('datacollect.repo_checks._family', return_value='Apache-2.0'):
            result = evaluate(rights=rights)
            self.assertTrue(result['passed'], result)
            self.assertEqual(result['metrics']['apache_attribution'],
                             dict(notice_count=0, independent_copyright=False))
            late = '# ' + 'x' * 4200 + '\n' + CODE + '# Copyright 2024 Example Authors\n'
            result = evaluate(text=late, rights=rights)
            self.assertTrue(result['passed'], result)
            self.assertTrue(result['metrics']['apache_attribution']['independent_copyright'])
            notice = [dict(path='src/NOTICE', text='Copyright 2024 Example Authors')]
            result = evaluate(rights=rights, extra_licenses=notice)
            self.assertTrue(result['passed'], result)
            self.assertEqual(result['metrics']['apache_attribution'],
                             dict(notice_count=1, independent_copyright=True))

    def test_measured_length_content_distribution_and_integrity(self):
        self.hold('below_token_floor', token_count=31999)
        self.assertTrue(evaluate(key='config.yaml', text='pattern: "[{"\n')['passed'])
        self.assertTrue(evaluate(key='types.go', text='package sample\ntype F struct { Name string }\n')['passed'])
        for body in (CODE * 10, 'data = "if x: call(x)"\n' * 200, '  \n' + CODE * 10 + '  \n',
                     '# Small heading\n' + '# repeated words\n' * 200):
            self.hold('repeated_padding', text=body)
        for mutate in (lambda text, note: '', lambda text, note: text[:-5],
                       lambda text, note: text.replace('compute', '\ufffd')):
            self.hold('invalid_or_truncated_text', mutate=mutate)
