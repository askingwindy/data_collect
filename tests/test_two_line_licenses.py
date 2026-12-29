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

    def test_markdown_bold_license_cli_doc_and_dual_license_rules(self):
        for rules in (repo_checks, pr_checks):
            # Markdown bold license declaration
            m = rules._LICENSE_DECL.match('**License:** Apache 2.0')
            self.assertIsNotNone(m)
            self.assertEqual(m[1], 'Apache 2.0')
            m2 = rules._LICENSE_DECL.match('__License:__ MIT')
            self.assertIsNotNone(m2)
            self.assertEqual(m2[1], 'MIT')

            # CLI command help page is not a license grant
            cli_doc = (
                '## tool license\n\n### Synopsis\n\nOutputs dependency licenses.\n\n'
                '### Options\n\n  -d, --dir string   Output dir\n'
            )
            self.assertTrue(rules._is_cli_command_doc('site/content/en/docs/commands/license.md', cli_doc))
            self.assertFalse(rules._is_cli_command_doc('images/logo/LICENSE', '# Logo is Apache-2.0 or CC-BY-4.0'))
            self.assertFalse(rules._is_cli_command_doc(
                'site/content/en/docs/commands/license.md',
                cli_doc + '\nLicensed under Proprietary Terms. No redistribution.',
            ))

            # Copyright-less exact standard MIT grant only allowed when explicitly requested
            bare_mit = MIT[MIT.index(b'Permission is hereby granted'):]
            self.assertIsNone(rules._family(bare_mit))
            self.assertEqual(rules._family(bare_mit, allow_copyrightless_mit=True), 'MIT')
            self.assertIsNone(rules._family(bare_mit + b'\nAdditional fees apply.', allow_copyrightless_mit=True))

            # Provenance header with complete MIT grant passes; restricted preamble fails
            php_header = (
                '/*\n'
                ' * This file contains parts of https://example.com/pkg.\n'
                ' *\n'
                ' * (c) Example Org <info@example.com>\n'
                ' *\n'
                ' * For the full copyright and license information, please review its LICENSE:\n'
                ' *\n'
                ' * The MIT License (MIT)\n'
                ' *\n'
                + ''.join(' * ' + ln.decode() + '\n' for ln in MIT.splitlines() if ln.strip() != b'MIT License')
                + ' */'
            )
            self.assertEqual(rules._header_grant(php_header), 'MIT')
            bad_header = php_header.replace('The MIT License (MIT)', 'Non-commercial use only')
            self.assertIsNone(rules._header_grant(bad_header))

            # Capnp-style "Licensed under the MIT License:" between copyright and grant
            capnp_header = (
                '# Copyright (c) 2020 Example Org\n'
                '# Licensed under the MIT License:\n'
                '#\n'
                + ''.join('# ' + ln.decode() + '\n' for ln in MIT[MIT.index(b'Permission is hereby granted'):].splitlines())
            )
            self.assertEqual(rules._header_grant(capnp_header), 'MIT')

            # Docblock /** with @license MIT and benign fork provenance footer
            css_header = (
                '/**\n'
                + ''.join(' * ' + ln.decode() + '\n' for ln in MIT.splitlines()[:1])
                + ' * Copyright (c) 2020 Example Contributor (MIT License)\n'
                ' * https://github.com/example/repo\n'
                ' * @license MIT\n'
                ' *\n'
                + ''.join(' * ' + ln.decode() + '\n' for ln in MIT[MIT.index(b'Permission is hereby granted'):].splitlines())
                + ' *\n'
                ' * Originally forked from (with the author\'s permission):\n'
                ' *   Example upstream\n'
                ' */'
            )
            self.assertEqual(rules._header_grant(css_header), 'MIT')
            self.assertIsNone(rules._header_grant(css_header.replace('Example upstream', 'No commercial use allowed.')))
            self.assertIsNone(rules._header_grant(css_header.replace('Example upstream', 'SSPL-1.0 terms apply.')))
            self.assertIsNone(rules._header_grant(css_header.replace('Example upstream', 'x' * 450)))

            # Prohibited / no-training / extra terms in prefix before MIT grant
            for bad_prefix in (
                'This file contains parts of Foo under SSPL-1.0\n\n',
                'No AI training is permitted.\n\n',
                'Additional fees apply.\n\n',
            ):
                self.assertIsNone(rules._family((bad_prefix + MIT.decode()).encode()), bad_prefix)

            # Leading <?php / #!... marker before header block vs code before comment
            self.assertTrue(rules._starts_with_header_block('<?php\n\n/* MIT */\n', '/* MIT */'))
            self.assertTrue(rules._starts_with_header_block('#!/usr/bin/env python3\n# MIT\n', '# MIT'))
            self.assertFalse(rules._starts_with_header_block('<?php\n\n$x = 1;\n/* MIT */\n', '/* MIT */'))
            self.assertFalse(rules._starts_with_header_block('import os\n# MIT\n', '# MIT'))

            # Standard Rust Markdown dual-license block
            rust_md = (
                '## License\n\n'
                'Licensed under either of\n\n'
                ' * Apache License, Version 2.0\n'
                '   ([LICENSE-APACHE](LICENSE-APACHE) or http://www.apache.org/licenses/LICENSE-2.0)\n'
                ' * MIT license\n'
                '   ([LICENSE-MIT](LICENSE-MIT) or http://opensource.org/licenses/MIT)\n\n'
                'at your option.\n'
            )
            ok = rules._license_findings('lib/a/README.md', rust_md, 'Apache-2.0 OR MIT', prose=True)
            self.assertFalse(ok['conflict'], ok)
            self.assertFalse(ok['prohibited'], ok)
            # Negative: repo root only MIT must NOT consume dual block
            mit_only = rules._license_findings('lib/a/README.md', rust_md, 'MIT', prose=True)
            self.assertTrue(mit_only['conflict'], mit_only)
            # Negative: prohibited/extra clause inside or adjacent to block
            bad_md = rust_md.replace('MIT license', 'CC-BY-NC-4.0 license')
            bad_res = rules._license_findings('lib/a/README.md', bad_md, 'Apache-2.0 OR MIT', prose=True)
            self.assertTrue(bad_res['conflict'], bad_res)
            fee_res = rules._license_findings('lib/a/README.md', rust_md + '\nAdditional fees apply.\n',
                                              'Apache-2.0 OR MIT', prose=True)
            self.assertTrue(fee_res['conflict'], fee_res)

    def test_all_rights_reserved_anywhere_and_prose_semicolon_license(self):
        multi_bsd = (
            b'BSD 3-Clause License\n\n'
            b'Copyright (c) 2008-2011, Example Management, LLC.\n'
            b'All rights reserved.\n\n'
            b'Copyright (c) 2011-2026, Open source contributors.\n\n'
        ) + BSD[BSD.index(b'Redistribution and use in source'):]
        for rules in (repo_checks, pr_checks):
            self.assertEqual(rules._family(multi_bsd), 'BSD-3-Clause')
            # Must still reject if no copyright remains after stripping All rights reserved
            no_holder = (
                b'BSD 3-Clause License\n\nAll rights reserved.\n\n'
                + BSD[BSD.index(b'Redistribution and use in source'):]
            )
            self.assertIsNone(rules._family(no_holder))
            # Must still reject restricted prefix
            restricted = multi_bsd.replace(
                b'All rights reserved.\n',
                b'All rights reserved.\nFor non-commercial use only.\n',
            )
            self.assertIsNone(rules._family(restricted))

            # Prose semicolon license declaration
            ok_prose = (
                "Django and many Django-compatible apps are distributed under the BSD license; "
                "however, you're free to pick your own license."
            )
            ok = rules._license_findings('docs/intro/reusable-apps.txt', ok_prose, 'BSD-3-Clause', prose=True)
            self.assertFalse(ok['conflict'], ok)
            self.assertFalse(ok['prohibited'], ok)

            # Negative: prohibited/conflicting clause after semicolon must still block
            for bad_tail in (
                'distributed under the BSD license; some parts are GPL-3.0.',
                'distributed under the BSD license; however, AGPL-3.0 applies.',
                'distributed under the BSD license; commercial use requires a CC-BY-NC-4.0 license.',
                'distributed under the BSD license; additional fees apply.',
            ):
                res = rules._license_findings('docs/intro/reusable-apps.txt', bad_tail, 'BSD-3-Clause', prose=True)
                self.assertTrue(res['conflict'], (bad_tail, res))
