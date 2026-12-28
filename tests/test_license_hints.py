"""Offline parity of discovery, grouped fetch and fixed-commit licence review."""
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

from datacollect import github_native as gh
from datacollect.engineering import SourceRejected
from datacollect.repository_licenses import evaluate_spdx, license_hint
from scripts import mining_daemon as daemon
from tests.assembly_fixtures import material
from tests.test_machine_checks import CODE, evaluate
from tests import test_mining_repo_filters as filters
from tests.test_repo_only_mining import repo_node


class FixedReadReached(Exception):
    pass


class LicenseHintTests(unittest.TestCase):
    def test_discovery_and_hint_share_boolean_expression_and_suffix_rules(self):
        expressions = {
            'MIT-0': 'allow', 'MPL-1.1': 'allow', 'ZPL-2.1': 'allow',
            'GPL-3.0-only': 'allow', 'LGPL-2.1-or-later': 'allow',
            'Apache-2.0 OR MIT': 'allow', 'MIT OR SSPL-1.0': 'allow',
            '(MIT AND Apache-2.0) OR BUSL-1.1': 'allow',
            'MIT AND SSPL-1.0': 'block', '(MIT OR Apache-2.0) AND BUSL-1.1': 'block',
            'NONE': 'block', 'SSPL-1.0': 'block', 'LicenseRef-custom': 'defer',
            'NOASSERTION': 'defer', 'CustomTerms-1.0': 'defer', '': 'defer',
            'MIT AND LicenseRef-custom': 'defer', 'MIT OR': 'defer',
        }
        for expression, status in expressions.items():
            with self.subTest(expression=expression):
                self.assertEqual(evaluate_spdx(expression)['status'], status)
                self.assertEqual(license_hint(expression), status)
                node = dict(repo_node(5), licenseInfo={'spdxId': expression, 'name': expression})
                record, logged, reason = daemon.evaluate_search_repo_node(node)
                self.assertEqual(record['verdict'], 'exclude' if status == 'block' else 'keep')
                self.assertEqual(reason, 'blocked_license' if status == 'block' else None)
                if status == 'defer':
                    self.assertTrue(logged['reason'].startswith('license_requires_fixed_review:'))
                self.assertNotIn('_repo_inventory', logged)
        self.assertEqual(license_hint(None), 'defer')
        unknown_named_restriction = dict(repo_node(5),
            licenseInfo={'spdxId': 'NOASSERTION', 'name': 'Business Source License'})
        self.assertEqual(daemon.evaluate_search_repo_node(unknown_named_restriction)[2], 'blocked_license')
        for expression, name, blocked in (
                ('MIT', 'Business Source License 1.1', True),
                ('MIT OR SSPL-1.0', 'Business Source License 1.1', True),
                ('MIT OR SSPL-1.0', 'Server Side Public License', False),
                ('MIT OR SSPL-1.0', 'MIT OR SSPL-1.0', False)):
            node = dict(repo_node(5), licenseInfo={'spdxId': expression, 'name': name})
            self.assertEqual(daemon.evaluate_search_repo_node(node)[2],
                             'blocked_license' if blocked else None)

    def test_grouped_fetch_defers_unknown_hints_to_fixed_git_without_network(self):
        for hint in (None, '', 'NOASSERTION', 'LicenseRef-custom', 'MIT-0',
                     'GPL-3.0-only', 'Apache-2.0 OR MIT', 'MIT OR SSPL-1.0',
                     'NONE', 'MIT AND SSPL-1.0'):
            with self.subTest(hint=hint), TemporaryDirectory() as temp:
                store = Mock(work=Path(temp))
                node = dict(repo_node(5), licenseInfo={'spdxId': hint})
                row = gh.candidate('org/repo', sha='a' * 40)
                row['_registry_github_repo_id'] = node['id']
                git = Mock(fetches=0)
                with patch.dict(os.environ, DATACOLLECT_GROUPED='1', DATACOLLECT_REPO_TRANSPORT='git'), \
                     patch.object(gh, '_repo_source', return_value=(node, None)), \
                     patch('datacollect.git_material.GitObjects', return_value=git), \
                     patch('datacollect.git_material.prescreen_repo_cost'), \
                     patch('datacollect.repo_stream.read_git_repo', side_effect=FixedReadReached) as read_repo, \
                     patch.object(gh, 'graphql', side_effect=AssertionError('network forbidden')):
                    error = SourceRejected if license_hint(hint) == 'block' else FixedReadReached
                    with self.assertRaises(error):
                        gh.collect(store, row)
                    self.assertEqual(read_repo.called, error is FixedReadReached)

    def test_fixed_grant_still_controls_machine_review_for_unknown_or_allowed_hint(self):
        for hint in (None, '', 'NOASSERTION', 'LicenseRef-custom', 'MIT-0',
                     'GPL-3.0-only', 'Apache-2.0 OR MIT', 'NONE', 'SSPL-1.0'):
            def hinted(kind, *, text):
                return dict(material(kind, text=text), repository_spdx=hint)
            with self.subTest(hint=hint), patch('tests.test_machine_checks.material', side_effect=hinted):
                result = evaluate()
                self.assertEqual(result['metrics']['license_hint'], license_hint(hint))
                self.assertEqual(result['passed'], license_hint(hint) != 'block', result)
                for body, rights, reason in (
                        (CODE, b'No permission is granted.', 'no_license_grant'),
                        (CODE, b'License: SSPL-1.0', 'prohibited_license'),
                        (CODE + '# This project prohibits AI model training.\n', None, 'no_training_clause')):
                    options = dict(text=body)
                    if rights is not None:
                        options['rights'] = rights
                    rejected = evaluate(**options)
                    self.assertFalse(rejected['passed'])
                    self.assertIn(reason, rejected['reasons'])
                component = evaluate(text=CODE + '# SPDX-License-Identifier: SSPL-1.0\n')
                self.assertIn('prohibited_license', component['reasons'])
                with patch('datacollect.machine_checks.scan_license', return_value={'status': 'defer'}):
                    unresolved = evaluate(rights=b'Unrecognized custom terms require review.')
                self.assertFalse(unresolved['passed'])
                self.assertIn('license_unconfirmed', unresolved['reasons'])

    def test_current_hint_rechecks_old_exclusion_without_rewriting_history(self):
        encounter = filters.RepositoryCacheTests().encounter
        with TemporaryDirectory() as temp:
            root = Path(temp)
            old = dict(input='org/repo', project='org/repo', repo_id='R_repo',
                       verdict='exclude', reason='unverified_license:NOASSERTION')
            original = json.dumps(old) + '\n'
            (root / 'screen').write_text(original)
            cache = daemon.load_screened(root / 'screen', identities=True)
            node = dict(repo_node(5), licenseInfo={'spdxId': 'NOASSERTION'})
            self.assertEqual(len(encounter(root, node, cache)[0]), 1)
            self.assertTrue((root / 'screen').read_text().startswith(original))
        with TemporaryDirectory() as temp:
            root = Path(temp)
            excluded = {('id', 'R_repo'): ('R_repo', 'confirmed_non_engineering')}
            self.assertEqual(encounter(root, node, excluded_sources=excluded)[0], [])
            self.assertEqual(json.loads((root / 'screen').read_text())['reason'], 'source_explicitly_excluded')


if __name__ == '__main__':
    unittest.main()
