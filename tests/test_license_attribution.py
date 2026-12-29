"""Review evidence for complete Apache copies; no additional release rule."""
from pathlib import Path
import json
import unittest
from unittest.mock import patch

from datacollect.machine_checks import _apache_attribution_relation
from tests.test_machine_checks import CODE, evaluate


class ApacheAttributionEvidenceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.template = (Path(__file__).parent / 'fixtures/licenses/Apache-2.0.txt').read_text()
        cls.root = cls.template.replace('Copyright [yyyy] [name of copyright owner]',
                                        'Copyright 2016 Example Corporation')

    def child(self, body):
        return dict(path='src/LICENSE.txt', text=body)

    def test_attribution_comparison_preserves_year_holder_case_and_punctuation(self):
        same = self.root.replace('Copyright 2016 Example Corporation',
                                 '  Copyright   2016 Example Corporation  ')
        self.assertEqual(_apache_attribution_relation(self.root, same), 'same')
        wrapped = self.root.replace('copyright license to reproduce', '\n   copyright license to reproduce')
        wrapped = wrapped.replace('copyright notice for easier', '\n   copyright notice for easier')
        self.assertEqual(_apache_attribution_relation(self.root, wrapped), 'same')
        for changed in ('Copyright: 2024 Example Corporation and contributors',
                        'Copyright 2014 Example Corporation',
                        'Copyright 2016 Another Corporation',
                        'Copyright 2016 EXAMPLE Corporation',
                        'Copyright 2016 Example Corporation.'):
            with self.subTest(changed=changed):
                body = self.root.replace('Copyright 2016 Example Corporation', changed)
                self.assertEqual(_apache_attribution_relation(self.root, body), 'different')
        for template in (self.template, self.template.replace('[yyyy]', '{yyyy}').replace(
                '[name of copyright owner]', '{name of copyright owner}')):
            self.assertEqual(_apache_attribution_relation(self.root, template), 'template_or_missing')

    @patch('datacollect.machine_checks.scan_component')
    def test_complete_same_grant_with_different_attribution_is_approved(self, scan):
        # Complete whitelisted same-family grants with different holders are now
        # auto-approved while preserving actual component attribution metrics.
        for changed in ('Copyright: 2024 Example Corporation and contributors',
                        'Copyright 2014 Example Corporation',
                        'Copyright 2016 Another Corporation'):
            with self.subTest(changed=changed):
                body = self.root.replace('Copyright 2016 Example Corporation', changed)
                body = body.replace('brackets "[]"', 'brackets "{}"')
                result = evaluate(rights=self.root.encode(), extra_licenses=[self.child(body)])
                self.assertTrue(result['passed'], result)
                self.assertEqual(result['license_scope'], 'root')
                self.assertIn('src/LICENSE.txt', result['metrics'].get('auto_approved_additional_licenses', []))
        scan.assert_not_called()

    @patch('datacollect.machine_checks.scan_component')
    def test_unfilled_appendix_is_distinct_and_other_reasons_remain(self, scan):
        scan.return_value = dict(status='defer', reason='unconfirmed')
        result = evaluate(rights=self.root.encode(), extra_licenses=[self.child(self.template)],
                          text=CODE + '# SPDX-License-Identifier: LicenseRef-Unknown\n', author='@someone')
        self.assertFalse(result['passed'])
        self.assertTrue({'additional_license_review', 'license_conflict', 'privacy_signal'}
                        <= set(result['reasons']))
        self.assertEqual(result['diagnostics']['additional_license_review']['standard_apache_attribution'],
                         {'template_or_missing': 1})

    @patch('datacollect.machine_checks.scan_component')
    def test_modified_terms_and_notice_still_need_component_review(self, scan):
        scan.return_value = dict(status='defer', reason='unconfirmed')
        for extra in (self.child(self.root.replace('Copyright 2016', 'Copyright: 2016 only for research by')),
                      self.child(self.root + '\nAdditional license terms apply.\n'),
                      self.child(self.root + '\nNo AI training.\n'),
                      dict(path='src/NOTICE', text='Additional license terms apply.')):
            with self.subTest(path=extra['path'], body_end=extra['text'][-45:]):
                scan.reset_mock()
                result = evaluate(rights=self.root.encode(), extra_licenses=[extra])
                self.assertIn('additional_license_review', result['reasons'])
                self.assertNotIn('standard_apache_attribution',
                                 result['diagnostics']['additional_license_review'])
                scan.assert_called_once()
                if 'No AI training.' in extra['text']:
                    self.assertIn('no_training_clause', result['reasons'])

    @patch('datacollect.machine_checks.scan_component')
    def test_identical_complete_copies_keep_existing_scope_result(self, scan):
        result = evaluate(rights=self.root.encode(), extra_licenses=[self.child(self.root)])
        self.assertTrue(result['passed'], result)
        self.assertEqual(result['license_scope'], 'root')
        self.assertNotIn('diagnostics', result)
        scan.assert_not_called()


if __name__ == '__main__':
    unittest.main()
