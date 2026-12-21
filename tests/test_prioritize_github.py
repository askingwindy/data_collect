"""Offline inventory ordering and preservation of native business identities."""
from contextlib import redirect_stderr, redirect_stdout
import csv
import io
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from datacollect.github_native import FIELDS, candidate
from datacollect.pipeline import manifest
from scripts.discover_gharchive import write_csv
from scripts.discover_github import projects
from scripts.prioritize_github import main


class PrioritizeTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.enterContext(patch('datacollect.store.Store.__init__', side_effect=AssertionError('Unexpected DB access')))
        self.enterContext(patch('datacollect.github_native.Opener', side_effect=AssertionError('Unexpected network')))

    def history(self, kind, rows, scope='simulation'):
        header = 'project,kind,scope,registered,finished,reached_min,internal_verified\n'
        (self.root / (kind + '.csv')).write_text(header + ''.join(
            f'{p},{kind},{scope},{n},{n},{reached},{verified}\n' for p, n, reached, verified in rows))

    def invoke(self, name, *options):
        self.out = self.root / name
        with redirect_stdout(io.StringIO()) as output, redirect_stderr(io.StringIO()) as errors:
            main(['--leads-dir', str(self.root), '--output-dir', str(self.out),
                  '--pr-yield', str(self.root / 'pr.csv'), '--repo-yield', str(self.root / 'repo.csv'), *options])
        self.errors = errors.getvalue()
        return json.loads(output.getvalue())

    def test_aggregate_history_is_not_a_pr_identity_and_known_repo_is_never_selected_twice(self):
        self.history('pr', [('Org/Best', 10, 9, 8), ('org/big', 100, 65, 23)])
        self.history('repo', [('org/best', 1, 0, 0)])
        first, second = (candidate('org/best', number=i) for i in (1, 2))
        known = self.root / 'known.csv'
        write_csv(known, FIELDS, [first, candidate('org/old', 'd' * 40)])
        write_csv(self.root / 'a.pr.csv', FIELDS, [first, second, dict(first, url=second['url'])])
        write_csv(self.root / 'b.pr.csv', FIELDS, [dict(second, project='ORG/Best'), candidate('org/old', number=3)])
        report = self.invoke('plan', '--known-manifest', str(known))
        self.assertEqual((report['invalid'], report['known_pr'], report['duplicate_pr']), (1, 1, 1))
        self.assertIn('a.pr.csv:4', self.errors)
        self.assertEqual(manifest(self.out / 'pr-manifest.csv'), [second, candidate('org/old', number=3)])
        self.assertEqual(list(projects(self.out / 'repo-projects.csv', {})), ['org/big'])
        self.assertEqual(list(projects(self.out / 'pr-projects.csv', {})), ['org/best', 'org/big', 'org/old'])

    def test_unseen_sample_reserved_and_dense_projects_batched_without_losing_tail(self):
        self.history('pr', [(f'org/h{i}', 10, 8, i) for i in range(1, 6)])
        self.history('repo', [])
        write_csv(self.root / 'a.projects.csv', ['project'], [dict(project='org/push')])
        write_csv(self.root / 'a.pr.csv', FIELDS, [candidate('org/a', number=1)] +
                  [candidate('org/dense', number=n) for n in range(1, 13)])
        options = ['--projects', '5', '--pr-limit', '10', '--batch-size', '10', '--seed', 'field']
        report = self.invoke('plan', *options)
        self.assertEqual((report['eligible_pr'], report['direct_pr'], report['first_requests_planned']), (13, 10, 1))
        self.assertEqual(report['pr_inventory']['unseen'], 1)
        self.assertEqual(report['repo_inventory']['unseen'], 1)
        original = (self.out / 'pr-projects.csv').read_text()
        rows = list(csv.DictReader(io.StringIO(original)))
        self.assertEqual([row['basis'] for row in rows], ['history'] * 4 + ['sample'])
        self.assertEqual(rows[-1]['pr_finished'], '')
        self.invoke('again', *options)
        self.assertEqual((self.out / 'pr-projects.csv').read_text(), original)
        self.invoke('whole')
        self.assertEqual(len(manifest(self.out / 'pr-manifest.csv')), 13)
        self.assertIn('org/push', list(projects(self.out / 'repo-projects.csv', {})))

    def test_catalog_match_prioritizes_activity_without_inventing_new_pr_or_filtering_profiles(self):
        self.history('pr', [])
        self.history('repo', [])
        catalog = self.root / 'formula.json'
        catalog.write_text(json.dumps([dict(homepage=f'https://github.com/Org/{name}')
                                       for name in ('Core', 'Absent')]))
        write_csv(self.root / 'a.pr.csv', FIELDS, [candidate('org/core', number=4),
                  candidate('org/misc', number=3)] + [candidate('org/org', number=i) for i in (1, 2)])
        report = self.invoke('plan', '--catalog', str(catalog), '--catalog', str(self.root/'missing.json'))
        self.assertEqual((report['catalog_errors'], report['catalog_matches'], report['direct_catalog_pr']), (1, 1, 1))
        self.assertEqual(list(projects(self.out / 'repo-projects.csv', {})), ['org/core', 'org/misc', 'org/org'])
        self.assertEqual([r['project'] for r in manifest(self.out / 'pr-manifest.csv')],
                         ['org/core', 'org/misc', 'org/org', 'org/org'])

    def test_mixed_scope_is_not_merged(self):
        self.history('pr', [('org/project', 5, 4, 3)])
        self.history('repo', [('org/other', 1, 1, 0)], scope='real')
        with self.assertRaises(SystemExit):
            self.invoke('mixed')
        self.assertFalse(self.out.exists())

    def test_expensive_pages_and_a_full_batch_without_output_rank_later(self):
        self.history('repo', [])
        (self.root / 'pr.csv').write_text(
            'project,kind,scope,registered,finished,reached_min,internal_verified,'
            'graphql_cost,graphql_unknown,unmetered_attempts\n'
            'org/long,pr,simulation,20,20,20,0,50,0,3\n'
            'org/economical,pr,simulation,20,20,10,8,2,0,0\n'
            'org/pages,pr,simulation,20,20,19,12,18,1,0\n')
        write_csv(self.root / 'a.pr.csv', FIELDS, [candidate('org/' + name, number=21)
                  for name in ('long', 'economical', 'pages', 'new')])
        self.invoke('plan', '--projects', '4', '--batch-size', '10')
        rows = list(csv.DictReader(io.StringIO((self.out / 'pr-projects.csv').read_text())))
        self.assertEqual([row['project'] for row in rows],
                         ['org/economical', 'org/pages', 'org/new', 'org/long'])
        self.assertEqual([row['pr_graphql_cost'] for row in rows], ['2', '18', '', '50'])
        self.assertEqual(rows[-1]['pr_unmetered_attempts'], '3')
        self.assertEqual(len(manifest(self.out / 'pr-manifest.csv')), 4)

    def test_catalog_license_hint_does_not_exclude_unknown_terms(self):
        self.history('pr', [])
        self.history('repo', [])
        catalog = self.root / 'formula.json'
        catalog.write_text(json.dumps([dict(homepage='https://github.com/org/z', license='MIT'),
                                       dict(homepage='https://github.com/org/a')]))
        write_csv(self.root / 'a.pr.csv', FIELDS, [candidate('org/a', number=1), candidate('org/z', number=2)])
        self.invoke('plan', '--catalog', str(catalog))
        rows = list(csv.DictReader(io.StringIO((self.out / 'pr-projects.csv').read_text())))
        self.assertEqual([(r['project'],r['catalog_license']) for r in rows], [('org/z','MIT'),('org/a','')])
