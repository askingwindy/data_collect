"""Unit coverage for P0-1 through P1 supplement rules (no network, no production DB)."""
from collections import Counter
from hashlib import sha256
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from datacollect import assembly, delivery, reference, supply_report
from datacollect.git_material import MissingRootLicense
from datacollect.machine_checks import _copyright, assess
from datacollect.pipeline import limit_reason
from datacollect.repository_licenses import evaluate_spdx, license_hint, scan_license
from datacollect.source_filter import DOCUMENTS, find_residual_author_names, language_category
from datacollect.source_filter import language_for
from datacollect.text import anonymize, find_pii_candidates
from scripts import reference_delivery, verify_delivery_datatrove
from tests.assembly_fixtures import material, row_for
from tests.test_machine_checks import CODE, MIT, evaluate


class LicenseSupplementTests(unittest.TestCase):
    def test_no_train_and_prohibited_licenses_en_and_zh(self):
        for snippet in (
            '# This project prohibits AI model training.\n',
            '# No-AI-training clause applies.\n',
            '# 本项目禁止用于大模型训练。\n',
            '# 不得用于人工智能模型微调。\n',
        ):
            res = evaluate(text=snippet + CODE)
            self.assertFalse(res['passed'], snippet)
            self.assertEqual(res['disposition'], 'reject', res)
            self.assertIn('no_training_clause', res['reasons'])
        for header in (
            '# License: SSPL-1.0\n',
            '# License: BUSL-1.1\n',
            '# License: Elastic-2.0\n',
            '# License: Server Side Public License\n',
            '# License: Business Source License 1.1\n',
            '# SPDX-License-Identifier: SSPL-1.0\n',
            '# SPDX-License-Identifier: BUSL-1.1\n',
            '# SPDX-License-Identifier: Elastic-2.0\n',
            '# License: proprietary\n',
        ):
            res = evaluate(text=header + CODE)
            self.assertFalse(res['passed'], header)
            self.assertEqual(res['disposition'], 'reject', res)
            self.assertIn('prohibited_license', res['reasons'])
        # Standard GPL-3.0 prose mentioning "proprietary programs" must NOT be flagged as prohibited_license.
        gpl_like = 'GNU GENERAL PUBLIC LICENSE Version 3\nThis License does not permit incorporating your program into proprietary programs.\n'
        res_gpl = evaluate(rights=gpl_like.encode('utf-8'))
        self.assertNotIn('prohibited_license', res_gpl['reasons'])
        self.assertEqual(res_gpl['disposition'], 'review')

    def test_documentation_examples_do_not_false_reject(self):
        doc = (
            'Documentation guide.\n'
            'For example, do not use License: SSPL-1.0 or BUSL-1.1.\n'
            '例如禁止用于模型训练只是说明示例。\n'
            'Inline `License: Elastic-2.0` and:\n'
            '```\nLicense: SSPL-1.0\nNo AI training\n```\n'
        )
        res = evaluate(key='docs/guide.md', text=doc)
        self.assertTrue(res['passed'], res)
        fixture = CODE + 'EXAMPLE = "License: SSPL-1.0"\nNO_TRAIN = "prohibits AI model training"\n'
        res_code = evaluate(text=fixture)
        self.assertTrue(res_code['passed'], res_code)

    def test_vlang_is_distinguished_from_verilog_and_coq(self):
        self.assertEqual(language_for('vlib/v/transform/comptime.v',
                                      'module transform\nimport os\nfn helper() {}\n'), 'V')
        self.assertNotEqual(language_for('rtl/top.v', 'module top(input a);\nalways @(*) begin\nendmodule\n'),
                            'V')
        self.assertNotEqual(language_for('proof.v', 'Theorem t : True.\nProof.\nQed.\n'), 'V')
        self.assertIsNone(language_for('rtl/top.v'))

    def test_package_patch_filename_is_not_a_private_email_path(self):
        self.assertEqual(assembly._path('patches/@vscode__test-cli@0.0.15.patch'),
                         'patches/@vscode__test-cli@0.0.15.patch')
        with self.assertRaisesRegex(ValueError, 'Private file path'):
            assembly._path('tests/fixtures/gpg/user1@gitsecret.io/public.key')

    def test_no_training_clause_is_not_dropped_because_it_mentions_an_example(self):
        for line in (
            '# This is not a fixture; this file may not be used for AI training.\n',
            '# No AI training. For example, not for ML training.\n',
        ):
            res = evaluate(text=CODE + line)
            self.assertEqual(res['disposition'], 'reject', (line, res))
            self.assertIn('no_training_clause', res['reasons'], line)

    def test_spdx_boolean_expressions_and_whitelist_families(self):
        for fam in ('MIT', 'Apache-2.0', 'BSD-2-Clause', 'BSD-3-Clause', 'MPL-2.0', 'MPL-1.1',
                    'GPL-2.0-only', 'GPL-3.0-or-later', 'LGPL-2.1-only', 'AGPL-3.0-only',
                    'MS-PL', 'MS-RL', 'OFL-1.1', 'CC-BY-4.0', 'CC-BY-SA-4.0', 'CC-BY-3.0'):
            self.assertEqual(evaluate_spdx(fam)['status'], 'allow', fam)
        ev_or = evaluate_spdx('MIT OR SSPL-1.0')
        self.assertEqual((ev_or['status'], ev_or['selected']), ('allow', ['MIT']))
        ev_and_bad = evaluate_spdx('MIT AND SSPL-1.0')
        self.assertEqual(ev_and_bad['status'], 'block')
        ev_nested_ok = evaluate_spdx('(MIT AND Apache-2.0) OR BUSL-1.1')
        self.assertEqual(ev_nested_ok['status'], 'allow')
        self.assertEqual(set(ev_nested_ok['selected']), {'MIT', 'Apache-2.0'})
        ev_nested_bad = evaluate_spdx('(MIT OR Apache-2.0) AND Elastic-2.0')
        self.assertEqual(ev_nested_bad['status'], 'block')
        ev_with_bad = evaluate_spdx('GPL-2.0-only WITH Commons-Clause-1.0')
        self.assertEqual(ev_with_bad['status'], 'block')
        ev_with_ok = evaluate_spdx('GPL-2.0-only WITH Classpath-exception-2.0')
        self.assertEqual(ev_with_ok['status'], 'allow')
        self.assertEqual(license_hint('BSL-1.0'), 'allow')
        self.assertEqual(license_hint('BUSL-1.1'), 'block')

    def test_scancode_adapter_cache_and_dispositions(self):
        calls = []

        from tests.test_scancode_fallback import detection

        def fake_runner(payload):
            calls.append(payload)
            return detection('MIT', MIT, start_line=2)

        # A real complete MIT grant with a non-license project heading.
        # The exact-template classifier must defer, then ScanCode verifies the grant.
        unknown = b'Example Project\n' + MIT
        data = material('repo', text=CODE)
        data['licenses'] = [dict(path='LICENSE', text=unknown.decode())]
        raw = json.dumps(data).encode()
        row = row_for(data)
        cleaned, note = assembly.build(row, raw)
        terms = f"https://github.com/demo/cache/blob/{'a'*40}/LICENSE"
        proof = dict(sha='a'*40, license_path='LICENSE', expected_bytes=len(raw), received_bytes=len(raw),
                     license_paths=['LICENSE'], kind='repo', project=row['project'], native_key=row['native_key'],
                     url=row['url'], rights_sha256=sha256(unknown).hexdigest(), rights_bytes=len(unknown),
                     rights_location='rights/example', rights_url=terms)
        row.update(item_id=1, primary_language=note['primary_language'], expected_bytes=len(raw),
                   rights_location='rights/example', rights_url=terms, boundary_note=json.dumps(proof), token_count=32000)
        res = assess(row, cleaned, unknown, note, raw, scancode_runner=fake_runner)
        self.assertTrue(res['passed'], res)
        self.assertEqual(res['metrics']['scancode']['expression'], 'MIT')
        res_block = assess(row, cleaned, unknown, note, raw, scancode_runner=lambda _: 'SSPL-1.0')
        self.assertEqual(res_block['disposition'], 'review')
        self.assertIn('license_unconfirmed', res_block['reasons'])
        self.assertNotIn('prohibited_license', res_block['reasons'])
        res_none = assess(row, cleaned, unknown, note, raw, scancode_runner=lambda _: '')
        self.assertEqual(res_none['disposition'], 'review')
        self.assertIn('license_unconfirmed', res_none['reasons'])
        self.assertNotIn('no_license_grant', res_none['reasons'])
        with TemporaryDirectory() as tmp:
            with patch('datacollect.repository_licenses.shutil.which', return_value=None), \
                 patch.dict(os.environ, DATACOLLECT_SCANCODE_BIN=''):
                unavailable = scan_license(b'unique-unrecognized-license-bytes', cache_dir=tmp)
                self.assertEqual(unavailable['status'], 'unavailable')
        self.assertTrue(issubclass(MissingRootLicense, ValueError))

    def test_copyright_accepts_chinese_and_email(self):
        self.assertTrue(_copyright('copyright (c) 2023 john smith <john@example.com>'))
        self.assertTrue(_copyright('copyright 2025 张三'))
        self.assertTrue(_copyright('版权所有 2025 上海示例科技有限公司'))
        mit_zh = MIT.replace(b'2025 Example Project', '2025 张三'.encode())
        mit_email = MIT.replace(b'2025 Example Project', b'2023 John Smith <john@example.com>')
        self.assertTrue(evaluate(rights=mit_zh)['passed'])
        self.assertTrue(evaluate(rights=mit_email)['passed'])


class PrivacyAndSecretTests(unittest.TestCase):
    def test_core_secret_detection_in_default_and_equal_length_modes(self):
        samples = (
            'AKIA' + '1' * 16,
            'ghp_' + 'a' * 36,
            'xoxb-' + '1234567890-abc',
            'sk-' + 'a' * 24,
            'AIza' + 'a' * 35,
            '-----BEGIN RSA PRIVATE KEY-----\n' + 'A' * 64 + '\n-----END RSA PRIVATE KEY-----',
        )
        for secret in samples:
            self.assertIn('secret', find_pii_candidates(secret), secret)
            default_masked, _ = anonymize(secret, 'Text', equal_length=False)
            self.assertNotIn(secret[:12] if 'BEGIN' not in secret else 'A' * 20, default_masked)
            self.assertFalse(find_pii_candidates(default_masked), default_masked)
            eq_masked, _ = anonymize(secret, 'Text', equal_length=True)
            self.assertFalse(find_pii_candidates(eq_masked), eq_masked)

    def test_copyright_email_masked_without_privacy_conflict_and_author_aliases_shared(self):
        line = '# Copyright (c) 2023 John Smith <john@example.com>\n'
        res = evaluate(text=line + CODE)
        self.assertTrue(res['passed'], res)
        self.assertFalse(find_pii_candidates('# Copyright (c) 2023 John Smith <xxxx@xxxxxxx.xxx>\n'))
        data = material('pr', text='# Author: John Smith\n# 作者: 张三\n' + CODE)
        data['comments'] = [dict(author='alice', created_at='2020-01-02', body='Thanks to John Smith and 感谢张三。')]
        data['commits'][0]['message'] = 'Fix by Author: John Smith\n\nSigned-off-by: 张三\n'
        raw = json.dumps(data, ensure_ascii=False).encode()
        text, note = assembly.build(row_for(data), raw)
        self.assertNotIn('John Smith', text)
        self.assertNotIn('张三', text)
        desc = next(p['desc'] for p in note['assembly']['parts'] if p['role'] == 'commit')
        self.assertNotIn('John Smith', desc)
        self.assertIn('ANON_USER_', desc)
        self.assertFalse(find_residual_author_names(desc))
        self.assertEqual(find_residual_author_names('dijkstra_search(graph); // Author: Dijkstra'), [])


class ContextAndDistributionTests(unittest.TestCase):
    def test_key_omission_vs_benign_omission(self):
        # Title references core.py; oversize omits both file and patch -> AssemblyRejected.
        data = material('pr', text='x' * 500_000)
        data['title'] = 'Refactor core.py scheduler'
        data['files'].append(dict(path='core.py', text='x' * 500_001, blob='b' * 40))
        data['commits'][0]['patches'].append(dict(path='core.py', diff='diff core'))
        with self.assertRaisesRegex(assembly.AssemblyRejected, 'Missing key PR context'):
            assembly.build(row_for(data), json.dumps(data).encode())
        # Ambiguous large omission (not in title) sets context_review_required.
        data['title'] = 'General refactor'
        _, note = assembly.build(row_for(data), json.dumps(data).encode())
        self.assertTrue(note.get('context_review_required'))
        # Image-only omission keeps is_truncated=True without key context hold.
        img_pr = material('pr', text=CODE)
        img_pr['files'].append(dict(path='logo.png', size=100, why='asset'))
        img_pr['commits'][0]['patches'].append(dict(path='logo.png', status='added', why='asset', diff=''))
        _, img_note = assembly.build(row_for(img_pr), json.dumps(img_pr).encode())
        self.assertTrue(img_note['is_truncated'])
        self.assertFalse(img_note.get('context_review_required'))

    def test_restricted_file_omission_requires_context_review(self):
        data = material('pr', text=CODE)
        data['files'].append(dict(
            path='src/proprietary.py', text='# proprietary sdk\n' + 'x' * 5000, blob='c' * 40))
        data['commits'][0]['patches'].append(dict(
            path='src/proprietary.py', diff='@@ -1 +1 @@\n-print(9)\n+# proprietary sdk\n' + '+' + 'x' * 5000 + '\n'))
        _, note = assembly.build(row_for(data), json.dumps(data).encode())
        self.assertTrue(note.get('context_review_required'))
        self.assertTrue(any(p.get('why') == 'restricted' for p in note['assembly'].get('omitted_parts', [])))

    def test_dual_denominator_language_share_and_ipynb_category(self):
        self.assertIn('Jupyter Notebook', DOCUMENTS)
        self.assertNotIn('IPYNB', DOCUMENTS)
        self.assertEqual(language_category('Jupyter Notebook'), 'document')
        self.assertEqual(language_category('JSON'), 'config')
        self.assertEqual(language_category('Go'), 'programming')
        self.assertTrue(delivery.language_share_report(Counter(Go=4, Rust=1))['passed'])
        self.assertFalse(delivery.language_share_report(Counter(Go=5, Rust=1))['passed'])
        mixed = delivery.language_share_report(Counter(Go=3, Markdown=1))
        self.assertTrue(mixed['all_denom_passed'])
        self.assertFalse(mixed['programming_denom_passed'])
        self.assertFalse(mixed['passed'])
        docs_only = delivery.language_share_report(Counter(Markdown=5, Text=1))
        self.assertTrue(docs_only['passed'])
        compat = reference_delivery.check_language_compatibility(
            delivery.language_share_report(Counter(Markdown=5, Text=1)), 'fail')
        self.assertTrue(compat['non_programming_exceeds_80'])
        self.assertTrue(compat['procurement_dual_denom_passed'])

    def test_supply_report_splits_limit_kinds(self):
        stats = supply_report._stats()
        base = dict(status='rejected', token_count=None, raw_location='r', rights_location='l',
                    expected_bytes=10, text_id=None, reason='Reference quality: record_too_big',
                    _note={'limit_kind': 'record_too_big'})
        self.assertEqual(supply_report._candidate(stats, base, [], False, [], [], None, None), 'over_limit')
        self.assertEqual(stats['record_too_big'], 1)
        stats2 = supply_report._stats()
        bud = dict(base, status='failed', reason='ResourceLimitError: x', _note={'limit_kind': 'process_budget'})
        supply_report._candidate(stats2, bud, [], False, [], [], None, None)
        self.assertEqual(stats2['process_budget'], 1)
        stats3 = supply_report._stats()
        miss = dict(base, status='failed', raw_location=None, rights_location=None,
                    _note={'missing_root_license': True})
        supply_report._candidate(stats3, miss, [], False, [], [], None, None)
        self.assertEqual(stats3['missing_root_license'], 1)
        self.assertIsNone(limit_reason('repo', 100, 32000))

    def test_all_pairs_same_project_pr_overlap_breakdown(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / 'part-1.jsonl'
            common = ' '.join(f'tok{i}' for i in range(40))
            t1 = f'# PR: a/b#1 — First\n\n## 变更后的文件\n\n{common} extra1\n'
            t2 = f'# PR: a/b#2 — Second\n\n## 变更后的文件\n\n{common} extra2\n'
            rows = [dict(id=sha256(t.encode()).hexdigest(), text=t, meta=dict(source=s))
                    for t, s in ((t1, 'GitHub PR: a/b#1'), (t2, 'GitHub PR: a/b#2'))]
            path.write_text(''.join(json.dumps(r) + '\n' for r in rows))
            ids, pos, idents = [], [], []
            list(verify_delivery_datatrove.records([path], ids, {}, {}, pos, idents))
            _, diag = verify_delivery_datatrove._all_pairs(pos, idents, ids, set(), 10)
            pr_diag = diag['same_project_pr_overlap']
            self.assertEqual(pr_diag['pairs'], 1)
            self.assertIn('a/b', pr_diag['by_project'])
            self.assertGreater(pr_diag['by_project']['a/b'][0]['post_file_section_containment'], 0.7)


if __name__ == '__main__':
    unittest.main()
