"""Whitelist compatibility keeps complete-grant and uncertainty requirements."""
from pathlib import Path
import unittest
from unittest.mock import patch

from datacollect import repository_licenses as licenses
from datacollect.machine_checks import _cargo_conflict, _license_findings
from tests.test_machine_checks import BSD, CODE, MIT, evaluate
from tests.test_scancode_fallback import detection


class LicenseWhitelistTests(unittest.TestCase):
    def test_rust_implementation_requires_evidence_beyond_a_source_suffix(self):
        from datacollect.machine_checks import _is_non_license_code_file
        path = 'src/gc/copying.rs'
        body = 'pub fn copy_cell(value: u32) -> u32 { value }\n'
        self.assertTrue(_is_non_license_code_file(path, body, {path}, 'MIT'))
        self.assertFalse(_is_non_license_code_file(path, body, set(), 'MIT'))
        result = evaluate(key=path, text=body, extra_licenses=[dict(path=path, text=body)])
        self.assertTrue(result['passed'], result)
        for terms in ('Unknown external terms', 'No AI training.', 'For non-commercial use only',
                      'SPDX-License-Identifier: SSPL-1.0', 'Copyright 2025 Other', 'Confidential'):
            self.assertFalse(_is_non_license_code_file(path, '// ' + terms + '\n' + body, {path}, 'MIT'))
        self.assertFalse(_is_non_license_code_file(path, 'Other conditions', {path}, 'MIT'))
        catalog = 'LICENSES/copying.rs'
        self.assertFalse(_is_non_license_code_file(catalog, body, {catalog}, 'MIT'))

    def test_catalog_evidence_takes_priority_over_fixture_spelling(self):
        path = 'LiCenSes/vendor/fixtures/terms.txt'
        for kind in ('repo', 'pr'):
            result = evaluate(kind=kind, rights=BSD, extra_licenses=[dict(path=path, text=MIT.decode())])
            self.assertTrue(result['passed'], result)
            self.assertIn('MIT', result['metrics']['selected_license_options'])
            with patch('datacollect.machine_checks.scan_component', return_value=dict(status='defer')):
                for text in ('No AI training.', 'Custom unknown terms', 'SSPL-1.0', 'For non-commercial use only'):
                    result = evaluate(kind=kind, extra_licenses=[dict(path=path, text=text)])
                    self.assertFalse(result['passed'], result)
                    self.assertIn('additional_license_review', result['reasons'])
                    if text == 'No AI training.':
                        self.assertIn('no_training_clause', result['reasons'])

    def test_catalog_in_pinned_tree_requires_full_blob_and_grant(self):
        from datacollect.machine_checks import _blob
        extra = dict(path='LICENSES/Component.txt', mode='100644', text=MIT.decode(),
                     size=len(MIT), blob=_blob(MIT))
        result = evaluate(rights=BSD, extra_files=[extra])
        self.assertTrue(result['passed'], result)
        self.assertIn('MIT', result['metrics']['selected_license_options'])
        with patch('datacollect.machine_checks.scan_component', return_value=dict(status='defer')):
            for content in (b'Custom license', b'Only for non-commercial use', b'No AI training.'):
                entry = dict(extra, text=content.decode(), size=len(content), blob=_blob(content))
                result = evaluate(rights=BSD, extra_files=[entry])
                self.assertFalse(result['passed'])
                self.assertIn('additional_license_review', result['reasons'])
            self.assertFalse(evaluate(rights=BSD, extra_files=[dict(extra, blob='0' * 40)])['passed'])

    def test_fixed_source_credit_does_not_replace_scan_coverage(self):
        grant = b'Permission to use this software is granted without restriction.\n'
        credit = b'modified from https://example.org/team/library/blob/' + b'a' * 40 + b'/src/core.js'
        payload = detection('MIT', grant, start_line=2)

        def scan(prefix, body=grant):
            return licenses.scan_component(prefix + b'\n' + body, runner=lambda _: payload)['status']

        self.assertEqual(scan(credit), 'allow')
        for extra in (b' only for research', b' No AI training', b' additional fee applies',
                      b' extra obligations', b' unknown text'):
            self.assertNotEqual(scan(credit + extra), 'allow')
        self.assertNotEqual(scan(credit, b''), 'allow')
        self.assertNotEqual(scan(credit.replace(b'a' * 40, b'main')), 'allow')

    def test_shared_whitelist_versions_exceptions_and_prohibited_families(self):
        for expression in ('MIT', 'Apache-2.0', 'BSD-3-Clause', 'MPL-1.1', 'GPL-3.0-only',
                           'LGPL-2.1-or-later', 'AGPL-3.0', 'MS-PL', 'MS-RL', 'OFL-1.1',
                           'CC-BY-4.0', 'CC-BY-SA-4.0', 'ISC', 'Zlib', 'PSF-2.0', 'Python-2.0',
                           'GPL-2.0 WITH Classpath-exception-2.0'):
            with self.subTest(expression=expression):
                self.assertTrue(licenses.allowed_spdx_options([expression]))
        for expression in ('SSPL-1.0', 'BUSL-1.1', 'Elastic-2.0', 'CC-BY-NC-4.0',
                           'CC-BY-ND-4.0', 'BSD-3-Clause-No-Nuclear-License',
                           'BSD-3-Clause-No-Nuclear-License-2014', 'LicenseRef-Unknown',
                           'MIT WITH LicenseRef-Unknown', 'MIT AND SSPL-1.0'):
            with self.subTest(expression=expression):
                self.assertFalse(licenses.allowed_spdx_options([expression]))
        self.assertFalse(licenses.allowed_spdx_options([]))

    def test_file_and_cargo_keep_every_selected_allowed_obligation(self):
        for expression in ('MIT AND LGPL-2.1-or-later', 'OFL-1.1', 'CC-BY-SA-4.0',
                           'PSF-2.0', 'GPL-2.0 WITH Classpath-exception-2.0',
                           '(MIT AND SSPL-1.0) OR GPL-3.0-only'):
            with self.subTest(expression=expression):
                expected = licenses.evaluate_spdx(expression)['selected']
                found = _license_findings('src/lib.py', '# SPDX-License-Identifier: ' + expression, 'BSD-3-Clause')
                self.assertFalse(found['conflict'], found)
                self.assertEqual(found['selected'], expected)
                choices = []
                self.assertIsNone(_cargo_conflict('[package]\nlicense="' + expression + '"\n', 'MIT', choices))
                self.assertEqual(choices, expected)
                result = evaluate(text=CODE + '# SPDX-License-Identifier: ' + expression + '\n')
                self.assertTrue(result['passed'], result)
                self.assertTrue(set(expected) <= set(result['metrics']['selected_license_options']))

    def test_mixed_catalog_and_child_grants_approve_and_audit_actual_options(self):
        apache = (Path(__file__).parent / 'fixtures/licenses/Apache-2.0.txt').read_text()
        terms = 'Permission to use this software is granted without restriction.\n'
        extra = [dict(path='LICENSES/MIT-LICENSE', text=MIT.decode()),
                 dict(path='LICENSE.apache', text=apache), dict(path='LICENSE.python', text=terms)]
        def scan(raw, **kwargs):
            return licenses.scan_component(raw, runner=lambda body: detection('PSF-2.0', body))
        for kind in ('repo', 'pr'):
            with self.subTest(kind=kind), patch('datacollect.machine_checks.scan_component', side_effect=scan):
                result = evaluate(kind=kind, rights=BSD, extra_licenses=extra)
            self.assertTrue(result['passed'], result)
            self.assertEqual(set(result['metrics']['selected_license_options']),
                             {'BSD-3-Clause', 'MIT', 'Apache-2.0', 'PSF-2.0'})
            self.assertEqual(set(result['metrics']['auto_approved_additional_licenses']),
                             {entry['path'] for entry in extra})
            self.assertEqual(result['metrics']['scancode_components'][0]['selected_options'], ['PSF-2.0'])

    def test_additional_scan_uncertainty_and_uncovered_terms_are_never_approved(self):
        terms = 'Permission to use this software is granted without restriction.\n'
        extra = [dict(path='src/LICENSE', text=terms)]
        for status in ('unavailable', 'error', 'defer'):
            with self.subTest(status=status), patch('datacollect.machine_checks.scan_component',
                    return_value=dict(status=status, expression='LGPL-2.1', evaluation=licenses.evaluate_spdx('LGPL-2.1'))):
                result = evaluate(extra_licenses=extra)
                self.assertFalse(result['passed'])
                self.assertIn('additional_license_review', result['reasons'])
        for info in (dict(status='allow', expression='MIT'),
                     dict(status='allow', evaluation=licenses.evaluate_spdx('LicenseRef-Unknown')),
                     dict(status='allow', evaluation=licenses.evaluate_spdx('MIT AND SSPL-1.0'))):
            with self.subTest(info=info), patch('datacollect.machine_checks.scan_component', return_value=info):
                self.assertIn('additional_license_review', evaluate(extra_licenses=extra)['reasons'])
        def incomplete(raw, **kwargs):
            payload = detection('LGPL-2.1', terms)
            payload['files'][0]['license_detections'][0]['matches'][0]['match_coverage'] = 20
            return licenses.scan_component(raw, runner=lambda body: payload)
        for suffix in ('', 'Additional restrictions apply.\n'):
            with self.subTest(suffix=suffix), patch('datacollect.machine_checks.scan_component', side_effect=incomplete):
                result = evaluate(extra_licenses=[dict(extra[0], text=terms + suffix)])
                self.assertFalse(result['passed'])
                self.assertIn('additional_license_review', result['reasons'])

    def test_allowed_component_still_rejects_restriction_no_training_and_missing_grant(self):
        for suffix, reason in (('No AI training.', 'no_training_clause'),
                               ('Non-commercial use only.', 'restricted_or_prohibited'),
                               ('Academic use only.', 'restricted_or_prohibited'),
                               ('No permission is granted.', 'no_license_grant')):
            body = MIT.decode() + '\n' + suffix
            with self.subTest(suffix=suffix), patch('datacollect.machine_checks.scan_component',
                    return_value=dict(status='allow', expression='MIT', evaluation=licenses.evaluate_spdx('MIT'))):
                result = evaluate(extra_licenses=[dict(path='LICENSES/extra.txt', text=body)])
                self.assertFalse(result['passed'], result)
                self.assertIn(reason, result['reasons'])
        for expression in ('SSPL-1.0', 'BUSL-1.1', 'Elastic-2.0', 'CC-BY-NC-4.0',
                           'CC-BY-ND-4.0', 'BSD-3-Clause-No-Nuclear-License'):
            with self.subTest(expression=expression):
                result = evaluate(text=CODE + '# SPDX-License-Identifier: ' + expression + '\n')
                self.assertIn('prohibited_license', result['reasons'])

    def test_complete_license_path_still_requires_fixed_object_scope(self):
        extra = dict(path='src/LICENSE', text=MIT.decode(), blob='f' * 40)
        self.assertIn('additional_license_review', evaluate(extra_licenses=[extra])['reasons'])
        self.assertIn('additional_license_review', evaluate(extra_licenses=[dict(extra, text='')])['reasons'])
        self.assertIn('additional_license_review', evaluate(extra_licenses=[dict(extra, blob=None, mode='160000')])['reasons'])
