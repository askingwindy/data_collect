"""Local license evidence only. No Git cache or network is required."""
from pathlib import Path
import copy
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from datacollect.git_material import GitObjects
from datacollect.machine_checks import _blob, _dual_license, _family, _scope
from datacollect.repository_licenses import Grant, GRANTS, LICENSE_SOURCE, evaluate_spdx
from tests.assembly_fixtures import material
from tests.test_machine_checks import CODE, MIT, PIN, evaluate


class LicenseEvidenceTests(unittest.TestCase):
    @patch('datacollect.machine_checks.scan_license')
    def test_selected_or_grant_must_be_rooted_and_identical_in_subtrees(self, scanner):
        root = dict(path='LICENSE.txt', mode='100644', blob=_blob(MIT), text=MIT.decode())
        child = dict(root, path='src/COPYING')
        terms = b'SPDX-License-Identifier: MIT OR Apache-2.0'
        choice = evaluate_spdx('MIT OR Apache-2.0')
        result = evaluate(rights=terms, witness='COPYING', extra_licenses=[root, child])
        self.assertTrue(result['passed'], result)
        self.assertEqual(result['metrics']['license_blobs'], {f['path']: f['blob'] for f in [root, child]})
        scanner.assert_not_called()
        opts = dict(rights=b'Two alternative terms in prose.', witness='COPYING', extra_licenses=[root, child])
        scanner.return_value = dict(status='allow', evaluation=choice, expression='MIT OR Apache-2.0')
        self.assertTrue(evaluate(**opts)['passed'])
        self.assertEqual(scanner.call_count, 1)
        scanner.return_value = dict(status='defer', evaluation=choice)
        self.assertIn('additional_license_review', evaluate(**opts)['reasons'])

        other = MIT.replace(b'Example Project', b'Someone Else')
        for entries in ([child], [root, dict(root, path='LICENSE.md')], [dict(root, mode='160000')],
                        [root, dict(child, text=other.decode(), blob=_blob(other))],
                        [root, dict(child, blob='a' * 40)], [root, dict(path='src/NOTICE')],
                        [dict(root, path='NOTICE')]):
            self.assertIn('additional_license_review', evaluate(rights=terms, witness='COPYING',
                                                                extra_licenses=entries)['reasons'])
        for license_text in (b'MIT AND Apache-2.0', b'BSD-3-Clause OR Apache-2.0'):
            self.assertFalse(evaluate(rights=license_text, witness='COPYING', extra_licenses=[root])['passed'])
        denied = evaluate(rights=terms, witness='COPYING', extra_licenses=[root, child],
                          text=CODE + '# No AI training\n')
        self.assertIn('no_training_clause', denied['reasons'])
        self.assertIn('license_conflict', evaluate(rights=terms, witness='COPYING', extra_licenses=[root, child],
                      extra_files=[dict(path='src/Cargo.toml', text='[package]\nlicense="GPL-2.0-only"\n')])['reasons'])

    def test_copied_foreign_symbol_needs_its_own_evidence(self):
        code = 'use widget::{Tool, Other};\n// Copied from Tool::render().\nfn render() {}\n'
        res = evaluate(key='src/output.rs', text=code)
        self.assertIn('unconfirmed_origin_or_third_party', res['reasons'])
        self.assertTrue(evaluate(key='src/output.rs', text=code.replace('widget::', 'crate::'))['passed'])

    def test_explicit_root_choices_and_independent_prohibitions(self):
        self.assertTrue(evaluate(rights=b'MIT OR SSPL-1.0')['passed'])
        unresolved = 'LicenseRef-Local OR SSPL-1.0'
        for args in (dict(rights=('License: ' + unresolved).encode()),
                     dict(text=CODE + '# License: ' + unresolved + '\n')):
            self.assertEqual(evaluate(**args)['disposition'], 'review')
        for prefix in ('SPDX-License-Identifier: ', 'Licensed under ', 'License: '):
            res = evaluate(rights=(prefix + 'SSPL-1.0 OR MIT').encode())
            self.assertTrue(res['passed'], res)
            self.assertEqual(res['metrics']['selected_license_options'], ['MIT'])
            for other in ('SSPL-1.0 AND MIT', 'MIT OR SSPL-1.0\nNo AI training'):
                self.assertEqual(evaluate(rights=(prefix + other).encode())['disposition'], 'reject')

    @patch('datacollect.machine_checks.scan_license')
    def test_missing_authorization_is_distinct_from_unknown_and_scan_failure(self, scan):
        denied = evaluate(rights=b'No permission is granted.')
        self.assertEqual(denied['disposition'], 'reject')
        self.assertNotIn('license_unconfirmed', denied['reasons'])
        scan.assert_not_called()
        scan.return_value = dict(status='error', reason='timeout')
        unknown = evaluate(rights=b'Unrecognized grant.', text=CODE + '# License: SSPL-1.0\n')
        self.assertIn('license_unconfirmed', unknown['reasons'])
        self.assertEqual(unknown['metrics']['scancode']['reason'], 'timeout')
        self.assertEqual(unknown['disposition'], 'reject')
        scan.reset_mock()
        repeated = evaluate(rights=MIT + MIT)
        scan.assert_called_once()
        self.assertEqual(repeated['disposition'], 'review')
        self.assertIn('additional_license_review', repeated['reasons'])

    @patch('datacollect.machine_checks.scan_component')
    def test_only_relevant_children_scanned_and_no_blanket_approval(self, scan):
        scan.return_value = dict(status='allow', expression='MIT')
        extra = [dict(path='src/LICENSE', text='Copyright Example\nOther terms'),
                 dict(path='unused/LICENSE', text='SSPL-1.0')]
        res = evaluate(extra_licenses=extra)
        self.assertEqual(res['disposition'], 'review')
        self.assertIn('additional_license_review', res['reasons'])
        scan.assert_called_once()
        self.assertEqual(res['metrics']['scancode_components'][0]['path'], 'src/LICENSE')
        extra[0]['text'] = 'No AI training'
        self.assertEqual(evaluate(extra_licenses=extra)['disposition'], 'reject')

    @patch('datacollect.machine_checks.scan_component')
    def test_complete_component_requires_retained_notice_and_other_terms_still_apply(self, scan):
        grant = '\n'.join('# ' + line for line in MIT.decode().splitlines())
        body = CODE + '\n' + grant + '\n'
        scan.return_value = dict(status='allow', expression='MIT', evaluation={'selected': ['MIT']})
        res = evaluate(text=body)
        self.assertTrue(res['passed'], res)
        self.assertEqual(scan.call_args.args[0], grant.encode())
        contact = body.replace('Example Project', 'Example Project <holder@example.org>')
        self.assertTrue(evaluate(text=contact)['passed'])
        self.assertEqual(evaluate(text=body + '\n# No permission is granted.\n')['disposition'], 'reject')
        self.assertFalse(evaluate(text=body, mutate=lambda t,n: t.replace('Example Project', ''))['passed'])
        self.assertEqual(evaluate(text=body + '\n# License: BUSL-1.1\n')['disposition'], 'reject')
        scan.return_value = dict(status='defer', reason='incomplete')
        self.assertIn('license_conflict', evaluate(text=body)['reasons'])

    @patch('datacollect.machine_checks.scan_component')
    @patch('datacollect.machine_checks.scan_license')
    def test_exact_mit_with_parenthesized_holder_avoids_scan_and_keeps_subtree_review(self, root_scan, component_scan):
        owner = b'Yuxi (Evan) You and Vue contributors'
        rights = MIT.replace(b'Example Project', owner)
        self.assertEqual(_family(rights), 'MIT')
        result = evaluate(rights=rights)
        self.assertTrue(result['passed'], result)
        child = MIT.replace(b'Example Project', b'Yuxi (Evan) You')
        result = evaluate(rights=rights, extra_licenses=[dict(path='src/LICENSE', text=child.decode())])
        self.assertEqual(result['disposition'], 'review')
        self.assertIn('additional_license_review', result['reasons'])
        self.assertNotIn('src/LICENSE', result['license_attachments'])
        self.assertEqual(result['metrics']['component_templates']['src/LICENSE']['expression'], 'MIT')
        root_scan.assert_not_called()
        component_scan.assert_not_called()

    @patch('datacollect.machine_checks.scan_license', return_value=dict(status='defer', reason='unknown'))
    def test_attribution_changes_cannot_hide_extra_or_modified_terms(self, scan):
        for owner in (b'Yuxi (Evan) You (internal use only)', b'Yuxi (Evan You'):
            rights = MIT.replace(b'Example Project', owner)
            self.assertIsNone(_family(rights))
            self.assertFalse(evaluate(rights=rights)['passed'])
        altered = MIT.replace(b'Example Project', b'Yuxi (Evan) You').replace(b'free of charge', b'for a fee')
        self.assertIsNone(_family(altered))
        self.assertFalse(evaluate(rights=altered)['passed'])
        self.assertEqual(scan.call_count, 3)
        self.assertEqual(evaluate(rights=MIT.replace(b'Example Project', b'Yuxi (Evan) You') + b'\nNo AI training')['disposition'], 'reject')

    @patch('datacollect.machine_checks.scan_component', return_value=dict(status='defer', reason='unknown'))
    @patch('datacollect.machine_checks.scan_license', return_value=dict(status='defer', reason='unknown'))
    def test_known_reference_without_grant_stays_unresolved_without_whole_code_scan(self, root_scan, component_scan):
        body = ('// Copyright(c) 2015-present, Example contributors.\n'
                '// Distributed under the MIT License (http://opensource.org/licenses/MIT)\n'
                'int compute(int n) { return n + 1; }\n')
        result = evaluate(key='src/model.cpp', text=body, rights=b'Unrecognized grant.')
        self.assertEqual(result['disposition'], 'review')
        self.assertIn('license_conflict', result['reasons'])
        self.assertIn('license_unconfirmed', result['reasons'])
        root_scan.assert_called_once()
        component_scan.assert_not_called()
        result = evaluate(key='src/model.cpp', text=body + '// License: LicenseRef-Local\n')
        self.assertIn('license_conflict', result['reasons'])
        component_scan.assert_called_once()
        self.assertEqual(component_scan.call_args.args[0], (body + '// License: LicenseRef-Local\n').encode())
        for denied in ('No permission is granted.', 'No AI training', 'License: BUSL-1.1'):
            self.assertEqual(evaluate(key='src/model.cpp', text=body + '// ' + denied + '\n')['disposition'], 'reject')

    def test_unchanged_manifests_supply_terms_but_preserve_conflicts(self):
        apache = (Path(__file__).parent / 'fixtures/licenses/Apache-2.0.txt').read_bytes()
        root = '[workspace.package]\nlicense="MIT OR Apache-2.0"\n'
        for child, conflict in [('license.workspace=true', None), ('license="GPL-3.0-only"', 'license_conflict'),
                                ('license-file="other"', 'license_conflict'), ('', 'additional_license_review')]:
            def source(kind, **kwargs):
                data = material(kind, **kwargs)
                data['license_manifests'] = [dict(path=path, text=text, blob=_blob(text.encode()), sha=PIN, mode='100644')
                    for path, text in [('Cargo.toml', root), ('src/Cargo.toml', '[package]\nname="demo"\n' + child)]]
                return data
            with patch('tests.test_machine_checks.material', side_effect=source):
                result = evaluate(kind='pr', witness='LICENSE-APACHE', rights=apache,
                                  extra_licenses=[dict(path='LICENSE-MIT', text=MIT.decode())])
            if conflict:
                self.assertIn(conflict, result['reasons'], result)
                self.assertFalse(result['passed'])
            else:
                self.assertTrue(result['passed'], result)
                self.assertEqual(result['metrics']['cargo_blob'], _blob(root.encode()))
                self.assertEqual(result['license_reference'], PIN)

    def test_fixed_tree_supplement_keeps_body_and_verifies_subpackage_links(self):
        apache = (Path(__file__).parent / 'fixtures/licenses/Apache-2.0.txt').read_text()
        with tempfile.TemporaryDirectory() as tmp:
            git = GitObjects(Path(tmp), 'demo/cache')
            git.root.mkdir(parents=True)
            def command(*args):
                return subprocess.check_output(['git', *args], cwd=git.root).decode().strip()
            command('init', '-q')
            command('config', 'user.email', 'fixture@example.invalid')
            command('config', 'user.name', 'Fixture')
            (git.root / 'Cargo.toml').write_text('[workspace.package]\nlicense="MIT OR Apache-2.0"\n')
            (git.root / 'LICENSE-MIT').write_bytes(MIT)
            (git.root / 'LICENSE-APACHE').write_text(apache)
            child = git.root / 'crates/demo'
            child.mkdir(parents=True)
            (child / 'Cargo.toml').write_text('[package]\nname="demo"\nlicense.workspace=true\n')
            (child / 'code.rs').write_text('pub fn compute() {}\n')
            for name in ('LICENSE-MIT', 'LICENSE-APACHE'):
                (child / name).symlink_to('../../' + name)
            command('add', '.')
            command('commit', '-qm', 'fixture')
            head = command('rev-parse', 'HEAD')
            data = dict(kind='pr', project='demo/cache', sha=head)
            git.read(data, [], [dict(path='crates/demo/code.rs', changeType='MODIFIED')])
            self.assertEqual(git.fetches, 0)
            self.assertEqual([f['path'] for f in data['files']], ['crates/demo/code.rs'])
            self.assertEqual([f['path'] for f in data['license_manifests']], ['Cargo.toml', 'crates/demo/Cargo.toml'])
            body = copy.deepcopy((data['files'], data['commits']))
            with patch.object(git, 'ensure', side_effect=AssertionError('No fetching on replay')):
                git.license_evidence(data)
            self.assertEqual((data['files'], data['commits']), body)
            proof = dict(license_path='LICENSE-APACHE', sha=head, received_bytes=1,
                         license_paths=[l['path'] for l in data['licenses']])
            row = dict(expected_bytes=1, project='demo/cache')
            approved = {}
            self.assertEqual(_scope(row, apache.encode(), data, {'crates/demo/code.rs'}, proof, None, approved), 'root')
            self.assertEqual(set(approved), {'LICENSE-MIT', 'LICENSE-APACHE', 'crates/demo/LICENSE-MIT', 'crates/demo/LICENSE-APACHE'})
            inventory = {l['path']: l.get('text') or l['resolved']['text'] for l in data['licenses']}
            self.assertTrue(_dual_license(data, inventory))
            for field, value in [('blob', '0'*40), ('sha', '0'*40), ('mode', '120000')]:
                corrupt = copy.deepcopy(data)
                corrupt['license_manifests'][0][field] = value
                self.assertFalse(_dual_license(corrupt, inventory))
            for value in ('../../../../outside', '/outside'):
                corrupt = copy.deepcopy(data)
                corrupt['licenses'][2]['link_target'] = value
                self.assertEqual(_scope(row, apache.encode(), corrupt, {'crates/demo/code.rs'}, proof, None, {}), 'multiple')
            original = copy.deepcopy(data)
            original.pop('license_manifests')
            self.assertFalse(_dual_license(original, inventory))
            corrupt = copy.deepcopy(data)
            corrupt['license_manifests'][1]['text'] = '[package]\nname="demo"\n'
            corrupt['license_manifests'][1]['blob'] = _blob(corrupt['license_manifests'][1]['text'].encode())
            self.assertFalse(_dual_license(corrupt, inventory))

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
