import json
from pathlib import Path
import unittest
from unittest.mock import patch

from datacollect.machine_checks import assess
from hashlib import sha256
from datacollect.assembly import build
from datacollect.git_material import GitObjects, patch_ancestors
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
             commits=None, patch_licenses=(), review_comments=(), mutate=None, **updates):
    data = material(kind, text=text)
    data['licenses'] = list(extra_licenses)
    if kind == 'repo':
        data['files'][0]['path'] = key
    if commits:
        data['commits'] = commits
    if review_comments:
        data['review_comments'] = review_comments
    data['patch_licenses'] = list(patch_licenses)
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

    def test_contributor_rosters_need_attribution_and_privacy_review(self):
        self.hold('contributor_roster', key='docs/AUTHORS.md', text=DOC)
        commit = material('pr')['commits'][0]
        commit['patches'].append(dict(path='AUTHORS', status='removed',
                                      diff='@@ -1 +0,0 @@\n-Fixture Contributor\n'))
        self.hold('contributor_roster', kind='pr', commits=[commit])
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
        for message in ('SPDX-License-Identifier: MIT OR Apache-2.0', 'GPLv3', 'See LICENSES/QL-LICENSE',
                        'Keep this notice in all copies.', 'Released under the BSD-style license',
                        'Licensed under MIT or GPLv3'):
            self.hold('license_conflict', text=CODE + '# ' + message + '\n')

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
                     '[Apache-2.0](./LICENSE)', '[MIT License](./LICENSE) or GPLv3'):
            self.hold('license_conflict', key='README.md', text=DOC + 'Licensed under ' + link)

    def test_apache_boilerplate_and_illustrative_brackets_only(self):
        self.hold('license_conflict', text=APACHE_HEADER + CODE)
        # Use an isolated grant to test full-text matching without storing a copy of a live project.
        root = 'Example grant with fields enclosed by brackets "[]"\nCopyright [yyyy] [name of copyright owner]'
        alternate = root.translate(str.maketrans('[]', '{}'))
        digest = sha256(' '.join(root.lower().split()).encode()).hexdigest()
        with patch.dict('datacollect.machine_checks._TERMS', {digest: 'Apache-2.0'}):
            params = dict(rights=root.encode(), text=APACHE_HEADER + CODE,
                          proof_updates={'license_paths': ['LICENSE', 'src/LICENSE']},
                          extra_licenses=[dict(path='src/LICENSE', text=alternate)])
            self.assertTrue(evaluate(**params)['passed'])
            for extra in ('# Licensed under the MIT License\n', '# SPDX-License-Identifier: GPL-3.0-only\n',
                          '# Licensed under the Apache License, Version 2.0 (the "License"); except resale\n'):
                self.hold('license_conflict', **dict(params, text=params['text'] + extra))
            self.hold('restricted_or_prohibited', **dict(params, text=params['text'] + '# No redistribution\n'))
            self.hold('attribution_missing', **dict(params, text=CODE + '# Copyright {yyyy} {name of copyright owner}\n'))
            params['extra_licenses'][0]['text'] += '\nAdditional restrictions.'
            self.hold('additional_license_review', **params)
            self.hold('additional_license_review', rights=root.encode(), text=APACHE_HEADER + CODE,
                      proof_updates={'license_paths': ['LICENSE', 'NOTICE']},
                      extra_licenses=[dict(path='NOTICE', text='Licensed under the MIT License')])

    def test_non_net_patch_licenses_and_scope(self):
        path = 'tools/temp.py'
        change = dict(path=path, status='added', diff='@@ -0,0 +1 @@\n+# SPDX-License-Identifier: GPL-3.0-only\n')
        undo = dict(path=path, status='removed', diff='@@ -1 +0,0 @@\n-# SPDX-License-Identifier: GPL-3.0-only\n')
        commits = [dict(sha='b' * 40, message='Try helper', patches=[change]), material('pr')['commits'][0]]
        commits[-1]['patches'].append(undo)
        self.hold('license_conflict', kind='pr', commits=commits)
        change.update(status='modified', before='c'*40, diff='@@ -1 +1 @@\n-old\n+new\n')
        undo.update(status='modified', after='c'*40,
                    diff='@@ -1,2 +1,2 @@\n # SPDX-License-Identifier: GPL-3.0-only\n-new\n+old\n')
        self.hold('license_conflict', kind='pr', commits=commits)
        undo.update(diff='@@ -1 +1 @@\n-new\n+old\n')
        self.assertTrue(evaluate(kind='pr', commits=commits)['passed'])
        self.hold('additional_license_review', kind='pr', commits=commits,
                  proof_updates={'license_paths': ['LICENSE', 'tools/COPYING']},
                  extra_licenses=[dict(path='tools/COPYING', text='unknown grant')])

    def test_same_path_only_one_round_filtered(self):
        omitted = dict(path='a.py', status='modified', why='oversize', diff='')
        retained = dict(path='a.py', status='modified', diff='@@ -1 +1 @@\n-# SPDX-License-Identifier: GPL-3.0-only\n+new\n')
        commits = [dict(sha='b' * 40, message='First edit', patches=[omitted]),
                   dict(sha=PIN, message='Last edit', patches=[retained])]
        self.hold('license_conflict', kind='pr', commits=commits)
        retained['diff'], omitted['diff'] = '@@ -1 +1 @@\n-old\n+new\n', retained['diff']
        self.assertTrue(evaluate(kind='pr', commits=commits)['passed'])

    def test_parent_license_for_deleted_path_and_filtered_grant(self):
        parent, head = 'b' * 40, PIN
        commit = material('pr')['commits'][0]
        commit.update(parent=parent)
        commit['patches'].extend([
            dict(path='tools/temp.py', status='removed', diff='@@ -1 +0,0 @@\n-old\n'),
            dict(path='media/skip.png', status='removed', why='binary', diff='')])
        scopes = patch_ancestors([commit])
        self.assertEqual(scopes, {head: {'.'}, parent: {'.', 'tools'}})
        trees = {parent: b'100644 blob root\tLICENSE\x00040000 tree tools\ttools\x00040000 tree media\tmedia\x00',
                 'tools': b'100644 blob child\tCOPYING\x00'}
        cache = GitObjects(Path('.'), 'demo/cache')
        with patch.object(cache, 'git', side_effect=lambda cmd, opt, oid: trees[oid]):
            grants = cache.patch_licenses(head, scopes, [dict(path='LICENSE', blob='root')])
        self.assertEqual(len(grants), 1)
        self.assertEqual(grants[0]['path'], 'tools/COPYING')
        self.assertEqual(grants[0]['revisions'], [parent])
        grants[0]['text'] = 'unverified grant'
        self.hold('additional_license_review', kind='pr', commits=[commit], patch_licenses=grants)
        for tree in (b'120000 blob link\tCOPYING\0', b'100644 blob child\tLICENSES\0'):
            trees['tools'] = tree
            with patch.object(cache, 'git', side_effect=lambda cmd, opt, oid: trees[oid]):
                extra = cache.patch_licenses(head, scopes, [])
            self.assertTrue(any(x['path'].startswith('tools/') for x in extra))
            self.hold('additional_license_review', kind='pr', commits=[commit], patch_licenses=extra)
        commit['patches'][1]['why'] = 'generated'
        self.assertTrue(evaluate(kind='pr', commits=[commit], patch_licenses=grants)['passed'])

    def test_review_hunk_rights_and_unmatched_origin(self):
        review = dict(body='Review requested', author='test', path='ghost.py', created_at='2020-01-01',
                      originalCommit={'oid': 'b' * 40},
                      diff_hunk='@@ -4 +5 @@\n+# SPDX-License-Identifier: GPL-3.0-only\n')
        self.hold('license_conflict', kind='pr', review_comments=[review])
        review['diff_hunk'] = '@@ -4 +5 @@\n+print(1)\n'
        self.hold('source_or_license_boundary', kind='pr', review_comments=[review])
        review['path'] = 'a.py'
        self.hold('source_or_license_boundary', kind='pr', review_comments=[review])
        review['originalCommit'] = {'oid': PIN}
        self.assertTrue(evaluate(kind='pr', review_comments=[review])['passed'])
        review['diff_hunk'] = '@@ -4 +5 @@\n # SPDX-License-Identifier: GPL-3.0-only\n+print(1)\n'
        self.hold('license_conflict', kind='pr', review_comments=[review])

    def test_only_rendered_review_hunks_affect_license(self):
        review = dict(body='Review requested', author='test', path='ghost.py', created_at='2020-01-01',
                      originalCommit=None, diff_hunk='@@ -4 +5 @@\n+# SPDX-License-Identifier: GPL-3.0-only\n')
        for changes in (dict(diff_hunk=None), dict(path='Cargo.lock'), dict(body=' ')):
            with self.subTest(changes=changes):
                self.assertTrue(evaluate(kind='pr', review_comments=[dict(review, **changes)])['passed'])
        omitted = dict(path='a.py', status='modified', why='oversize', diff='')
        commits = [dict(sha='b' * 40, message='First edit', patches=[omitted]), material('pr')['commits'][0]]
        review.update(path='a.py', originalCommit={'oid': 'b' * 40})
        self.assertTrue(evaluate(kind='pr', commits=commits, review_comments=[review])['passed'])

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

    def test_private_key_delimiters_are_held_without_exposing_contents(self):
        def delimiters(label):
            return f'-----BEGIN {label}-----\n-----END {label}-----\n'

        for label in ('PRIVATE KEY', 'RSA PRIVATE KEY', 'OPENSSH PRIVATE KEY', 'ENCRYPTED PRIVATE KEY'):
            result = self.hold('private_key_block', key='tests/example.py', text=CODE + delimiters(label))
            self.assertNotIn('BEGIN', json.dumps(result))
        self.assertTrue(evaluate(text=CODE + delimiters('PUBLIC KEY'))['passed'])

    def test_external_code_origin_in_comments_only(self):
        for comment in ('# Methods copied from Go 1.7 in net/http.',
                        '# Ported from another library, source:\n# https://example.org/project',
                        '# Taken from https://example.org/project'):
            self.hold('unconfirmed_origin_or_third_party', text=comment + '\n' + CODE)
        self.assertTrue(evaluate(text=CODE + 'label = "# Ported from https://example.org/lib"\n'
                                     '# Bytes copied from the request buffer.\n')['passed'])
        commit = material('pr')['commits'][0]
        commit['patches'][0]['diff'] = '@@ -1 +1 @@\n-# Copied from https://example.org/lib\n+pass\n'
        self.hold('unconfirmed_origin_or_third_party', kind='pr', commits=[commit])

    def test_profile_attribution_and_organization_repository_links(self):
        profile = 'https://github.com/exampleperson'
        for line in ('Originally written by [Example Person]({})', '## Credits\n* [Example]({})',
                     '最初由 [示例]({}) 编写', '## 致谢\n* [示例]({})', '版权所有 (c) [示例]({})'):
            result = self.hold('privacy_signal', key='README.md', text=DOC + line.format(profile))
            self.assertNotIn('exampleperson', json.dumps(result))
        rights = MIT.replace(b'Example Project', f'Example Person ({profile})'.encode())
        self.hold('privacy_signal', rights=rights)
        self.assertTrue(evaluate(key='README.md', text=DOC + 'Thanks to [Org](https://github.com/org/repo)\n'
                                 'See https://github.com/example for projects.\n')['passed'])

    def test_document_and_deletion_evidence(self):
        self.assertTrue(evaluate(key='manual.md', text=DOC)['passed'])
        self.assertTrue(evaluate(kind='pr', delete_only=True)['passed'])
        self.hold('insufficient_logic_or_repetition', key='manual.md', text='Repeated filler.\n' * 20)

    def test_document_residual_mentions_and_code_examples(self):
        safe = DOC + 'See organization @demo and @demo/team. Example `@example`.\n```java\n@Override\n```\n'
        self.assertTrue(evaluate(key='manual.md', text=safe)['passed'])
        self.hold('privacy_signal', key='manual.md', text=DOC + 'Discuss this with @demo.\n')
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
