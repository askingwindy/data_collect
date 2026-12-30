"""Complete-grant classification and bounded source-header formatting checks."""
from pathlib import Path
import unittest

from datacollect.repo_checks import (_cargo_conflict, _copyright, _external_comment, _family,
                                         _license_findings)
from tests.test_machine_checks import BSD, MIT
from datacollect.pr_checks import _external_comment as pr_external_comment


APACHE = (Path(__file__).parent / 'fixtures/licenses/Apache-2.0.txt').read_text()
PLACEHOLDER = 'Copyright [yyyy] [name of copyright owner]'
WRAPPED = '''// Licensed under the Apache License, Version 2.0 <LICENSE-APACHE or
// http://www.apache.org/licenses/LICENSE-2.0> or the MIT license
// <LICENSE-MIT or http://opensource.org/licenses/MIT>, at your
// option. This file may not be copied, modified, or distributed
// except according to those terms.
'''


class LicenseForms(unittest.TestCase):
    def test_explicit_unknown_file_license_declarations_require_review(self):
        for label in ('LicenseRef-Custom', 'CustomTerms-1.0'):
            for prefix in ('License: ', 'Licensed under ', 'SPDX-License-Identifier: '):
                found = _license_findings('src/lib.rs', '// ' + prefix + label, 'MIT')
                self.assertTrue(found['conflict'], (prefix, label))
                self.assertEqual(found['selected'], [])
        self.assertFalse(_license_findings('src/lib.rs', '// License:', 'MIT')['conflict'])
        self.assertFalse(_license_findings('src/lib.rs',
                         'let example = "License: CustomTerms-1.0";', 'MIT')['conflict'])

    def test_and_records_every_obligation_and_checks_all_against_root(self):
        for prefix in ('License: ', 'Licensed under ', 'SPDX-License-Identifier: '):
            # Permissive whitelisted sub-licenses (MIT AND Apache-2.0) are compatible with MIT root.
            for family, conflict in (('MIT', False), ('MIT OR Apache-2.0', False),
                                     ('MIT AND Apache-2.0', False)):
                found = _license_findings('src/lib.rs', '// ' + prefix + 'MIT AND Apache-2.0', family)
                self.assertEqual(found['selected'], ['MIT', 'Apache-2.0'])
                self.assertEqual(found['conflict'], conflict)
            # Whitelisted copyleft is compatible with a separately verified permissive root.
            gpl = _license_findings('src/lib.rs', '// ' + prefix + 'MIT AND GPL-3.0-only', 'MIT')
            self.assertFalse(gpl['conflict'])

    def test_mixed_or_uses_only_the_selected_legal_branch(self):
        for prefix in ('License: ', 'Licensed under ', 'SPDX-License-Identifier: '):
            label = '(MIT AND SSPL-1.0) OR Apache-2.0'
            for family, conflict in (('MIT', False), ('Apache-2.0', False)):
                found = _license_findings('src/lib.rs', '// ' + prefix + label, family)
                self.assertEqual(found['selected'], ['Apache-2.0'])
                self.assertEqual(found['conflict'], conflict)
                self.assertEqual(found['prohibited'], [])
            gpl_or = _license_findings('src/lib.rs', '// ' + prefix + '(MIT AND SSPL-1.0) OR GPL-3.0-only', 'MIT')
            self.assertFalse(gpl_or['conflict'])
            self.assertEqual(gpl_or['selected'], ['GPL-3.0'])
            found = _license_findings('src/lib.rs', '// ' + prefix +
                                     '(MIT AND Apache-2.0) OR SSPL-1.0', 'MIT OR Apache-2.0')
            self.assertFalse(found['conflict'])
            self.assertEqual(found['selected'], ['MIT', 'Apache-2.0'])

    def test_ordinary_or_and_spdx_have_the_same_prohibited_branch_behavior(self):
        for prefix in ('License: ', 'Licensed under ', 'SPDX-License-Identifier: '):
            allowed = _license_findings('src/lib.rs', '// ' + prefix + 'MIT OR SSPL-1.0', 'MIT')
            self.assertEqual(allowed, dict(conflict=False, prohibited=[], selected=['MIT']))
            blocked = _license_findings('src/lib.rs', '// ' + prefix + 'MIT AND SSPL-1.0', 'MIT')
            self.assertTrue(blocked['conflict'])
            self.assertEqual(blocked['prohibited'], ['SSPL-1.0'])
            separate = _license_findings('src/lib.rs', '// ' + prefix + 'MIT OR SSPL-1.0\n'
                                         '// License: LicenseRef-Independent', 'MIT')
            self.assertTrue(separate['conflict'])
            self.assertEqual(separate['selected'], ['MIT'])

    def test_with_obligations_are_not_trimmed_to_an_atom(self):
        obligation = 'GPL-2.0 WITH Classpath-exception-2.0'
        for prefix in ('License: ', 'Licensed under ', 'SPDX-License-Identifier: '):
            found = _license_findings('src/lib.rs', '// ' + prefix + obligation + ' AND MIT',
                                     obligation + ' AND MIT')
            self.assertFalse(found['conflict'])
            self.assertEqual(found['selected'], [obligation, 'MIT'])
            mismatch = _license_findings('src/lib.rs', '// ' + prefix + obligation, 'GPL-2.0')
            self.assertFalse(mismatch['conflict'])
            self.assertEqual(mismatch['selected'], [obligation])

    def test_cargo_checks_all_obligations_of_the_selected_branch(self):
        for expr, family, expected in (
                ('MIT AND Apache-2.0', 'MIT', None),
                ('MIT AND GPL-3.0-only', 'MIT', None),
                ('MIT AND Apache-2.0', 'MIT OR Apache-2.0', None),
                ('MIT AND Apache-2.0', 'MIT AND Apache-2.0', None),
                ('(MIT AND SSPL-1.0) OR Apache-2.0', 'MIT', None),
                ('(MIT AND SSPL-1.0) OR GPL-3.0-only', 'MIT', None),
                ('(MIT AND SSPL-1.0) OR Apache-2.0', 'Apache-2.0', None),
                ('MIT OR SSPL-1.0', 'MIT', None), ('MIT AND SSPL-1.0', 'MIT', 'prohibited'),
                ('LicenseRef-Custom', 'MIT', 'conflict'), ('CustomTerms-1.0', 'MIT', 'conflict')):
            self.assertEqual(_cargo_conflict('[package]\nlicense="' + expr + '"\n', family),
                             expected, (expr, family))

    def test_cargo_reports_all_selected_whitelisted_obligations(self):
        selected = []
        self.assertEqual(_cargo_conflict('[package]\nlicense="MIT AND GPL-3.0-only"\n',
                                        'MIT', selected), None)
        self.assertEqual(selected, ['MIT', 'GPL-3.0'])

    def test_apache_official_urls_require_complete_unchanged_terms(self):
        secure = APACHE.replace('http://www.apache.org/licenses/', 'https://www.apache.org/licenses/')
        self.assertEqual(_family(secure.encode()), 'Apache-2.0')
        for changed in (secure.replace('apache.org/', 'apache.org.example/'),
                        secure.replace('perpetual, worldwide', 'temporary, worldwide'),
                        secure + '\nAdditional fees apply.', secure[:400]):
            self.assertIsNone(_family(changed.encode()))

    def test_apache_appendix_range_and_undated_holder(self):
        self.assertIn(PLACEHOLDER, APACHE)
        for holder in ('Copyright 2017-2020 Example developers', 'Copyright Individual contributors',
                       'Copyright Example Author'):
            self.assertEqual(_family(APACHE.replace(PLACEHOLDER, holder).encode()), 'Apache-2.0')
        for holder in ('Copyright 2025', 'Copyright Individual contributors under special terms',
                       'Copyright Individual contributors. Additional fees apply.',
                       'Copyright Example Author\nCopyright Another Author'):
            self.assertIsNone(_family(APACHE.replace(PLACEHOLDER, holder).encode()))

    def test_mit_corporate_punctuation_and_holder_web_reference(self):
        for holder in ('Copyright (c) 2021-Present Example Inc. and project contributors',
                       'Copyright Foundation and other contributors, <www.example.org>'):
            body = MIT.decode().replace('Copyright (c) 2025 Example Project', holder)
            self.assertEqual(_family(body.encode()), 'MIT')
            self.assertIsNone(_family((body + '\nAdditional restrictions apply.').encode()))
            self.assertIsNone(_family(body.replace('free of charge', 'for a fee').encode()))
        for holder in ('Copyright Example Inc. Extra obligations apply.',
                       'Copyright Foundation and other contributors under proprietary terms',
                       'Copyright [Example](https://example.org/) except redistribution'):
            self.assertFalse(_copyright(holder.lower()))

    def test_bsd_markdown_holder_and_unordered_clauses(self):
        body = BSD.decode().replace('Copyright (c) Example Project and contributors.',
                                   'Copyright © 2019, [Example Ltd](https://www.example.org/).')
        for num in range(1, 4):
            body = body.replace(f'\n{num}. ', '\n* ')
        self.assertEqual(_family(body.encode()), 'BSD-3-Clause')
        for changed in (body.replace('Neither', 'Either'), body + '\nAdditional fees apply.',
                        body.replace('specific prior written permission', 'no permission'),
                        body.replace('* Redistributions in binary', '2. Redistributions in binary')):
            self.assertIsNone(_family(changed.encode()))

    def test_complete_wrapped_or_header_and_adjacent_terms(self):
        for family in ('MIT', 'Apache-2.0', 'Apache-2.0 OR MIT'):
            result = _license_findings('src/lib.rs', WRAPPED, family)
            self.assertFalse(result['conflict'])
            self.assertEqual(len(result['selected']), 1)
        for body in (WRAPPED.replace('or the MIT', 'and the MIT'), WRAPPED.rsplit('// except', 1)[0],
                     WRAPPED.replace('apache.org/', 'example.org/'),
                     WRAPPED + '// Licensed under proprietary terms\n'):
            self.assertTrue(_license_findings('src/lib.rs', body, 'Apache-2.0 OR MIT')['conflict'])
        self.assertTrue(_license_findings('src/lib.rs', WRAPPED, 'ISC')['conflict'])

    def test_third_party_complete_grant_stays_for_review(self):
        source = '/* Initially extracted from another package.\n' + MIT.decode() + '*/\n'
        self.assertTrue(_license_findings('tests/types.test.mts', source, 'MIT')['conflict'])

    def test_external_test_data_origin_requires_assertion_and_foreign_file(self):
        source = ('# URL test cases from...\n'
                  '# https://github.com/vendor/corpus/blob/main/url/cases.json\n'
                  'cases = load_cases()\n')
        for body in (source, source.replace('from...\n# ', 'from ')):
            self.assertFalse(_external_comment('tests/url.py', body, project='own/app'))
            self.assertTrue(pr_external_comment('tests/url.py', body, project='own/app'))
        for body in (source.replace('vendor/corpus', 'own/app'),
                     source.replace('URL test cases from...', 'See the reference cases:'),
                     source.replace('github.com/vendor/corpus/blob/main/url/cases.json',
                                    'datatracker.ietf.org/doc/html/rfc3986'),
                     'value = """' + source + '"""\n'):
            self.assertFalse(_external_comment('tests/url.py', body, project='Own/App'))
            self.assertFalse(pr_external_comment('tests/url.py', body, project='Own/App'))
        self.assertFalse(_external_comment('README.md', source, project='own/app'))
        body = source.replace('vendor/corpus', 'own/app') + '# Copied from https://external.example/library\n'
        self.assertFalse(_external_comment('tests/url.py', body, project='own/app'))
        self.assertTrue(pr_external_comment('tests/url.py', body, project='own/app'))
        self.assertTrue(_external_comment('tests/url.py', source + '# Extracted from proprietary corpus without license.\n', project='own/app'))


if __name__ == '__main__':
    unittest.main()
