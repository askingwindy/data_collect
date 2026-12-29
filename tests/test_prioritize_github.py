"""Offline inventory ordering and preservation of native business identities."""
from contextlib import redirect_stderr, redirect_stdout
import csv
import io
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

from datacollect.github_native import FIELDS, candidate, order_by_signals
from datacollect.pipeline import manifest
from scripts.discover_gharchive import write_csv
from scripts.discover_github import collected_paths, prefer_uncollected, projects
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

    def test_collected_large_path_changes_order_without_rejecting_or_mutating(self):
        signals = {1: dict(paths=['core.py'], path_bytes={'core.py': 300000},
                           post_bytes=300000, changedFiles=1),
                   2: dict(paths=['module.py'], path_bytes={'module.py': 160000},
                           post_bytes=160000, changedFiles=1),
                   3: dict(paths=['core.py'], path_bytes={'core.py': 300000},
                           post_bytes=300000, changedFiles=1)}
        levels = {1: 'large_post', 2: 'large_post', 3: 'audit'}
        before = json.dumps(signals, sort_keys=True)
        covered = {'core.py'}
        self.assertEqual(order_by_signals([1, 2, 3], levels, signals, covered_paths=covered), [3, 2, 1])
        self.assertEqual(covered, {'core.py'})
        self.assertEqual(json.dumps(signals, sort_keys=True), before)
        self.assertEqual(levels[1], 'large_post')

    def test_history_query_is_bounded_selected_source_and_exact_file_role(self):
        store = Mock()
        store.query.return_value = [dict(path='Core.py')]
        signals = {1: dict(path_bytes={'Core.py': 300000, 'mid.py': 32000, 'small.py': 500}),
                   2: dict(paths=['unknown.py'])}
        self.assertEqual(collected_paths(store, 'Org/Repo', signals), {'Core.py'})
        sql, args = store.query.call_args.args
        self.assertEqual(args, ('GitHub', 'org/repo', '["Core.py", "mid.py"]'))
        self.assertIn('FORCE INDEX (source_queue)', sql)
        for status in ('selected', 'pending_review'):
            self.assertIn(f"AND status='{status}'", sql)
        self.assertEqual(sql.count('ORDER BY item_id DESC LIMIT 128'), 3)
        narrow, wide = sql.split('JOIN data_candidate recent FORCE INDEX (PRIMARY)')
        self.assertNotIn('processing_note', narrow)
        self.assertIn('recent.processing_note', wide)
        self.assertLess(sql.index('LIMIT 128'), sql.index('JOIN JSON_TABLE'))
        self.assertIn('recent.text_id IS NOT NULL', sql)
        self.assertIn("recent.kind='pr' AND part.role='post-file'", sql)
        self.assertIn('BINARY part.path=BINARY hint.path', sql)
        self.assertNotIn('raw_location', sql)
        self.assertNotIn('data_text ', sql)
        store.query.reset_mock()
        self.assertEqual(collected_paths(store, 'org/repo', {1: dict(paths=['unknown.py'])}), set())
        store.query.assert_not_called()
        self.assertEqual(collected_paths(None, 'org/repo', signals), set())

    def test_each_page_reuses_selected_evidence_without_reserving_uncollected_rows(self):
        store = Mock()
        store.query.side_effect = [[], [dict(path='shared.py')], [dict(path='shared.py')]]
        page = dict(project='org/repo', priorities={1: 'large_post', 2: 'large_post'},
                    signals={1: dict(paths=['shared.py'], path_bytes={'shared.py': 300000},
                                     post_bytes=300000, changedFiles=1),
                             2: dict(paths=['new.py'], path_bytes={'new.py': 200000},
                                     post_bytes=200000, changedFiles=1)})
        rows = [candidate('org/repo', number=n) for n in (1, 2)]
        self.assertEqual(prefer_uncollected(store, page, rows), rows)
        # A previous page has now actually entered selected text. Both peers
        # remain eligible, and querying again never reserves the uncollected new.py.
        for _ in range(2):
            self.assertEqual(prefer_uncollected(store, page, rows), rows[::-1])
        self.assertEqual(store.query.call_count, 3)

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
        self.assertEqual(manifest(self.out / 'pr-manifest.csv'),
                         [candidate('org/dense', number=n) for n in range(1, 11)])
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

    def test_discover_github_concurrent_workers_preserve_manifest_and_state(self):
        from scripts import discover_github
        manifest_path = self.root / 'manifest.csv'
        state_path = self.root / 'state.json'

        def fake_inventory(name, cursor, line, errors, page_info, **kwargs):
            page_info.update(project=name, repo_id='R_' + name, total=1, decisions={}, pull_counts={})
            return [candidate(name, number=1)], None

        with patch.object(discover_github, 'check_graphql'), \
                patch.object(discover_github, 'inventory', side_effect=fake_inventory), \
                redirect_stdout(io.StringIO()) as out:
            rc = discover_github.main([
                '--project', 'org/a', '--project', 'org/b', '--project', 'org/c',
                '--line', 'pr', '--workers', '3',
                '--manifest', str(manifest_path), '--state', str(state_path),
            ])
        self.assertEqual(rc, 0)
        saved_state = json.loads(state_path.read_text())
        self.assertEqual(set(saved_state['progress'].keys()), {'org/a', 'org/b', 'org/c'})
        self.assertTrue(all(info['complete'] for info in saved_state['progress'].values()))
        found_rows = manifest(manifest_path)
        self.assertEqual({r['project'] for r in found_rows}, {'org/a', 'org/b', 'org/c'})
        summary = json.loads(out.getvalue().strip().splitlines()[-1])
        self.assertEqual(summary['discovered']['manifest_new'], 3)
        self.assertEqual(summary['errors'], [])
