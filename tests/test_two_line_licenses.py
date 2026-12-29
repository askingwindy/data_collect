"""A3: both independent reviewers require the same fixed, complete grant evidence."""
import unittest
from unittest.mock import patch

from datacollect import pr_checks, repo_checks
from datacollect.repository_licenses import scan_license
from tests.test_machine_checks import BSD, CODE, MIT, evaluate
from tests.test_scancode_fallback import detection


class TwoLineLicenseTests(unittest.TestCase):
    def test_named_headers_keep_unknown_or_restricted_neighbors(self):
        for rules in (repo_checks, pr_checks):
            def findings(line):
                return rules._license_findings('src/lib.rs', '// ' + line, 'MIT')

            for name, selected in (('GPLv2', 'GPL-2.0'), ('GNU Lesser General Public License v2.1', 'LGPL-2.1'),
                                   ('Mozilla Public License Version 2.0', 'MPL-2.0'),
                                   ('Released under the New BSD License.', 'BSD-3-Clause')):
                self.assertEqual(findings(name), dict(conflict=False, selected=[selected], prohibited=[]))
            self.assertFalse(findings('LGPL')['conflict'])
            for name in ('GPLv9', 'Additional license terms apply', 'License: LicenseRef-Local',
                         'Additional fees apply.', 'Extra obligations apply.', 'LicenseRef-Other',
                         'SSPL-1.0', 'BUSL-1.1', 'CC-BY-NC-4.0'):
                self.assertTrue(findings('GPLv2\n// ' + name)['conflict'], name)

    def test_full_source_header_requires_retention(self):
        header = ''.join('# ' + line + '\n' for line in BSD.decode().splitlines())
        for kind in ('repo', 'pr'):
            with patch(f'datacollect.{kind}_checks.scan_component', return_value=dict(status='defer')):
                result = evaluate(kind=kind, text=header + CODE)
                self.assertTrue(result['passed'], result)
                self.assertIn('BSD-3-Clause', result['metrics']['selected_license_options'])
                for text in (header[:400] + '\n' + CODE, header + '# License: LicenseRef-Unknown\n' + CODE):
                    self.assertIn('license_conflict', evaluate(kind=kind, text=text)['reasons'])
                removed = evaluate(kind=kind, text=header + CODE,
                                   mutate=lambda text, note: text.replace('Example Project', ''))
                self.assertIn('license_conflict', removed['reasons'])

    def test_relative_cargo_and_catalog_require_verified_blob(self):
        for rules in (repo_checks, pr_checks):
            entry = dict(path='LICENSES/MIT.txt', text=MIT.decode(), mode='100644', blob=rules._blob(MIT))
            data = dict(sha='a' * 40, licenses=[entry], files=[])
            for changes, ok in (({}, True), (dict(blob='b' * 40), False), (dict(mode='120000'), False),
                                (dict(sha='c' * 40), False), (dict(status='removed'), False)):
                data['licenses'] = [dict(entry, **changes)]
                paths = rules._verified_license_paths(data, {entry['path']: entry['text']}, BSD.decode(), 'BSD-3-Clause')
                for target in ('../LICENSES/MIT.txt', '../../LICENSES/MIT.txt', '/LICENSES/MIT.txt', 'missing'):
                    issue = rules._cargo_conflict('[package]\nlicense-file="' + target + '"', 'BSD-3-Clause',
                                                  path='crate/Cargo.toml', verified_paths=paths)
                    self.assertEqual(issue is None, ok and target == '../LICENSES/MIT.txt')
                found = rules._license_findings('x.c', '// See LICENSES/MIT.txt', 'BSD-3-Clause', verified_paths=paths)
                self.assertEqual(found['conflict'], not ok)

    def test_repeated_grants_require_complete_scan_coverage(self):
        second = MIT.replace(b'Example Project', b'Example Contributors')
        payload = detection('MIT', MIT)
        payload['files'][0]['license_detections'] += detection(
            'MIT', second, start_line=len(MIT.splitlines()) + 1)['files'][0]['license_detections']

        def scan(raw, **kwargs):
            return scan_license(raw, runner=lambda _: payload)

        for kind in ('repo', 'pr'):
            with patch(f'datacollect.{kind}_checks.scan_license', side_effect=scan):
                result = evaluate(kind=kind, rights=MIT + second)
                self.assertTrue(result['passed'], result)
                self.assertEqual(result['metrics']['selected_license_options'], ['MIT'])
                for suffix in (b'Additional fees apply.', b'Permission is hereby granted subject to approval.'):
                    self.assertIn('additional_license_review',
                                  evaluate(kind=kind, rights=MIT + second + suffix)['reasons'])

        entry = payload['files'][0]
        match = entry['license_detections'][1]['matches'][0]
        match['license_expression_spdx'] = 'LicenseRef-Unknown'
        self.assertEqual(scan(MIT + second)['reason'], 'scancode_unlisted_grant')
        match['license_expression_spdx'] = 'BSD-3-Clause'
        entry['detected_license_expression_spdx'] = 'MIT OR BSD-3-Clause'
        self.assertEqual(scan(MIT + second)['status'], 'allow')
