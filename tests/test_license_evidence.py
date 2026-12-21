"""Local license evidence only. No Git cache or network is required."""
from pathlib import Path
import unittest
from unittest.mock import patch

from datacollect.machine_checks import _blob
from datacollect.repository_licenses import Grant, GRANTS, LICENSE_SOURCE
from tests.test_machine_checks import CODE, MIT, PIN, evaluate


class LicenseEvidenceTests(unittest.TestCase):
    def test_nested_cargo_license_cannot_silently_override_root_terms(self):
        apache = (Path(__file__).parent / 'fixtures/licenses/Apache-2.0.txt').read_bytes()
        root = dict(path='Cargo.toml', text='[workspace.package]\nlicense = "MIT OR Apache-2.0"\n')
        for declaration, passed in [('license.workspace = true', True), ('license = "MIT"', True),
                                    ('license = "GPL-3.0-only"', False), ('license-file = "terms"', False)]:
            child = dict(path='crates/demo/Cargo.toml', text='[package]\n' + declaration)
            result = evaluate(witness='LICENSE-APACHE', rights=apache, extra_files=[root, child],
                              extra_licenses=[dict(path='LICENSE-MIT', text=MIT.decode())])
            self.assertEqual(result['passed'], passed, result)
            if not passed:
                self.assertIn('license_conflict', result['reasons'])

    def test_workspace_pair_and_pr_commit_bound_declaration(self):
        apache = (Path(__file__).parent / 'fixtures/licenses/Apache-2.0.txt').read_bytes()
        cargo = '[workspace.package]\nlicense = "MIT OR Apache-2.0"\n'
        opts = dict(witness='LICENSE-APACHE', rights=apache,
                    extra_licenses=[dict(path='LICENSE-MIT', text=MIT.decode())])
        manifest = dict(path='Cargo.toml', text=cargo)
        self.assertTrue(evaluate(**opts, extra_files=[manifest])['passed'])
        for changed in (cargo + '[package]\nlicense="GPL-3.0"\n', cargo.replace(' OR ', ' AND '),
                        cargo + 'license-file="other-terms"\n'):
            self.assertFalse(evaluate(**opts, extra_files=[dict(manifest, text=changed)])['passed'])
        self.assertFalse(evaluate(kind='pr', **opts)['passed'])
        grant = Grant('b'*40, 'Apache-2.0 OR MIT', 'LICENSE-APACHE',
                      {'LICENSE-APACHE': _blob(apache), 'LICENSE-MIT': _blob(MIT)}, {PIN: _blob(cargo.encode())})
        with patch.dict(GRANTS, {'demo/cache': grant}):
            result = evaluate(kind='pr', **opts)
            self.assertTrue(result['passed'], result)
            self.assertEqual(result['license_reference'], PIN)
            self.assertEqual(result['metrics']['cargo_blob'], _blob(cargo.encode()))
            self.assertEqual(result['metrics']['license_blobs'], grant.blobs)
            self.assertFalse(evaluate(**opts)['passed'])
            with patch.dict(grant.cargo_manifests, {}, clear=True):
                self.assertFalse(evaluate(kind='pr', **opts)['passed'])
            for extra in ([dict(path='LICENSE-MIT', text=MIT.decode()+'Restricted.')],
                          opts['extra_licenses']+[dict(path='NOTICE', text='Other terms')]):
                self.assertFalse(evaluate(kind='pr', **dict(opts, extra_licenses=extra))['passed'])

    def test_known_rust_source_does_not_supply_attribution_or_hide_edits(self):
        path = 'src/license.rs'
        source = '#[test]\nfn check_license() {}\n'
        with patch.dict(LICENSE_SOURCE, {path: _blob(source.encode())}):
            result = evaluate(extra_licenses=[dict(path=path, text=source)])
            self.assertTrue(result['passed'], result)
            self.assertNotIn(path, result['license_attachments'])
            apache = (Path(__file__).parent / 'fixtures/licenses/Apache-2.0.txt').read_bytes()
            result = evaluate(rights=apache, extra_licenses=[dict(path=path, text=source)])
            self.assertEqual(result['reasons'], ['attribution_missing'])
            for item in (dict(path=path, text=source+'Other terms'), dict(path='src/LICENSE', text=source)):
                self.assertIn('additional_license_review', evaluate(extra_licenses=[item])['reasons'])
        mixed = evaluate(rights=MIT+b'\n'+MIT)
        self.assertEqual(mixed['metrics']['permission_blocks_for_review'], 2)
        self.assertIn('additional_license_review', mixed['reasons'])
        self.assertIn('license_unconfirmed', mixed['reasons'])

    def test_distinct_subtree_attribution_must_match_and_travel_with_source(self):
        local = MIT.replace(b'Example Project', b'Local Project')
        grant = Grant('b'*40, 'MIT', 'LICENSE',
                      {'LICENSE': _blob(MIT), 'src/LICENSE': _blob(local)})
        with patch.dict(GRANTS, {'demo/cache': grant}):
            self.assertFalse(evaluate()['passed'])
            self.assertTrue(evaluate(key='other/code.py')['passed'])
            extra = [dict(path='src/LICENSE', text=local.decode())]
            result = evaluate(extra_licenses=extra)
            self.assertTrue(result['passed'])
            self.assertEqual(result['license_attachments'], ['LICENSE', 'src/LICENSE'])
            result = evaluate(extra_licenses=extra, text=CODE+'# SPDX-License-Identifier: GPL-3.0\n')
            self.assertIn('license_conflict', result['reasons'])
