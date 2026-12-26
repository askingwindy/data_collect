"""Offline regressions for Repo-only mining and historical priority metadata."""
from contextlib import ExitStack
import csv
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
import urllib.error

from scripts import import_repo_volume as volume
from scripts import mining_daemon as daemon


def repo_node(count=0):
    return dict(id='R_repo', nameWithOwner='org/repo', owner={'__typename': 'Organization'},
                isPrivate=False, isFork=False, isMirror=False, isArchived=False,
                isDisabled=False, description='engineering library',
                licenseInfo={'spdxId': 'MIT', 'name': 'MIT License'},
                defaultBranchRef={'target': {'oid': 'a' * 40}},
                repositoryTopics={'nodes': []}, stargazerCount=1, diskUsage=800,
                primaryLanguage={'name': 'Python'}, pullRequests={'totalCount': count})


class FakeStore:
    def __init__(self, sources):
        self.sources = sources
        self.counts = {}
        self.volume_calls = []
        self.queries = []
        self.candidates = {'queued-pr': {'status': 'queued', 'attempts': 3}}

    def query(self, sql, args=()):
        self.queries.append((sql, args))
        if 'data_source_registry' not in sql or 'data_candidate' in sql:
            raise AssertionError(sql)
        return self.sources

    def set_repo_volume(self, source_id, count):
        self.volume_calls.append((source_id, count))
        self.counts[source_id] = count
        for row in self.sources:
            if row['source_id'] == source_id:
                meta = json.loads(row.get('repo_meta') or '{}')
                meta['merged_prs'] = count
                row['repo_meta'] = json.dumps(meta)

    def set_source_identity(self, source_id, *, github_repo_id):
        for row in self.sources:
            if row['source_id'] == source_id:
                row['github_repo_id'] = github_repo_id

    def close(self):
        pass


class RepoOnlyMiningTests(unittest.TestCase):
    def test_search_requests_real_merged_count_and_preserves_unknown(self):
        self.assertIn('pullRequests(states:[MERGED]){totalCount}', daemon.SEARCH_REPO_FIELDS)
        for count in (0, 7, None):
            node = repo_node(count)
            kept, logged, excluded = daemon.evaluate_search_repo_node(node)
            self.assertIsNone(excluded)
            self.assertEqual(kept['merged_prs'], count)
            self.assertEqual(logged['merged_prs_known'], count is not None)
        node.pop('pullRequests')
        self.assertIsNone(daemon.evaluate_search_repo_node(node)[0]['merged_prs'])

    def test_low_pr_count_does_not_reject_compliant_repo(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            with patch.object(daemon, '_fetch_screen_chunk',
                              return_value=([{'project': 'org/repo'}], {'r0': 'org/repo'},
                                            {'r0': repo_node(0)}, 1.0, 0.1)):
                kept, excluded, screened = daemon.screen_batch(
                    [{'project': 'org/repo'}], root / 'screen.jsonl', 0, 50, 500,
                    {'stop': False}, root / 'log.jsonl')
            self.assertEqual(len(kept), 1)
            self.assertEqual(screened, 1)
            self.assertEqual(dict(excluded), {})
            self.assertEqual(kept[0]['merged_prs'], 0)

    def test_discovered_repo_size_is_metadata_and_both_paths_keep_real_total(self):
        self.assertIn('pullRequests(states:[MERGED]){totalCount}', daemon.SCREEN_REPO_FIELDS)
        for disk in ('missing', None, 1):
            with self.subTest(disk=disk), TemporaryDirectory() as temp:
                root = Path(temp)
                node = repo_node(10000)
                if disk == 'missing':
                    node.pop('diskUsage')
                else:
                    node['diskUsage'] = disk
                kept, logged, excluded = daemon.evaluate_search_repo_node(node, min_size=500)
                self.assertIsNone(excluded)
                self.assertEqual(kept['merged_prs'], 10000)
                self.assertEqual(logged['merged_prs'], 10000)
                self.assertEqual(kept['disk_kb'], None if disk == 'missing' else disk)
                with patch.object(daemon, '_fetch_screen_chunk', return_value=(
                        [{'project': 'org/repo'}], {'r0': 'org/repo'}, {'r0': node}, 1.0, 0.1)):
                    kept, excluded, _ = daemon.screen_batch(
                        [{'project': 'org/repo'}], root / 'screen.jsonl', 0, 50, 500,
                        {'stop': False}, root / 'log.jsonl')
                self.assertEqual(len(kept), 1)
                self.assertEqual(dict(excluded), {})
                self.assertEqual(kept[0]['merged_prs'], 10000)
                logged = json.loads((root / 'screen.jsonl').read_text())
                self.assertEqual(logged['merged_prs'], 10000)
                self.assertTrue(logged['merged_prs_known'])

    def test_registration_ignores_old_pr_maps_and_saves_verified_volume(self):
        store = FakeStore([dict(source_id=42, project='org/repo', github_repo_id='R_repo')])
        kept = daemon.evaluate_search_repo_node(repo_node(700))[0]
        with TemporaryDirectory() as temp, patch.object(daemon, 'Store', return_value=store), \
                patch.object(daemon, 'register_rows', return_value=([101], {})) as register:
            result = daemon.register_screened_repos(
                Path(temp), [kept], (1,), {'org/repo': {1, 2, 3}}, Path(temp) / 'log')
        self.assertEqual(result, (1, 0))
        self.assertEqual(register.call_count, 1)
        self.assertTrue(all(row['kind'] == 'repo' for row in register.call_args.args[1]))
        self.assertEqual(store.counts, {42: 700})

    def test_registration_does_not_bind_volume_to_different_repository(self):
        store = FakeStore([dict(source_id=42, project='org/repo', github_repo_id='R_other')])
        kept = daemon.evaluate_search_repo_node(repo_node(700))[0]
        with TemporaryDirectory() as temp, patch.object(daemon, 'Store', return_value=store), \
                patch.object(daemon, 'register_rows', return_value=([101], {})):
            daemon.register_screened_repos(Path(temp), [kept], (1,), {}, Path(temp) / 'log')
        self.assertEqual(store.counts, {})

    def test_both_registration_paths_match_renamed_ids_and_preserve_higher_counts(self):
        for method in ('screened', 'verified'):
            for count in (700, 900, 1000):
                with self.subTest(method=method, count=count), TemporaryDirectory() as temp:
                    root = Path(temp)
                    store = FakeStore([
                        dict(source_id=42, project='org/previous-name', github_repo_id='R_repo',
                             repo_meta='{"merged_prs":900,"aliases":["org/older-name"]}'),
                        dict(source_id=43, project='org/repo', github_repo_id='R_unrelated',
                             repo_meta='{"merged_prs":3}'),
                    ])
                    identities = [(r['source_id'], r['project'], r['github_repo_id']) for r in store.sources]
                    kept = daemon.evaluate_search_repo_node(repo_node(count))[0]
                    with patch.object(daemon, 'Store', return_value=store), \
                            patch.object(daemon, 'register_rows', return_value=([101], {})), \
                            patch.object(daemon, '_run_discover_subprocess', return_value=(
                                {'discovered': {'registered': 1}}, 0, '')):
                        if method == 'screened':
                            daemon.register_screened_repos(root, [kept], (1,), {}, root / 'log')
                        else:
                            daemon.register_verified_repos(root, [kept], (1,), 0, {},
                                                           {'stop': False}, root / 'log')
                    self.assertEqual(store.volume_calls, [(42, count)] if count > 900 else [])
                    self.assertEqual([(r['source_id'], r['project'], r['github_repo_id'])
                                      for r in store.sources], identities)
                    self.assertEqual(len(store.queries), 1)
                    sql, args = store.queries[0]
                    self.assertIn('github_repo_id, repo_meta', sql)
                    self.assertIn('OR github_repo_id IN %s', sql)
                    self.assertIn('R_repo', args[2])

    def test_source_mapping_does_not_choose_ambiguous_immutable_identity(self):
        store = FakeStore([
            dict(source_id=1, project='org/repo', github_repo_id='R_repo'),
            dict(source_id=2, project='org/other', github_repo_id='R_repo'),
        ])
        self.assertEqual(daemon._registered_sources_for_rows(store, [
            dict(project='org/repo', repo_id='R_repo')]), {})

    def test_search_reduces_page_size_without_changing_cursor_and_logs_cost_neutral_timing(self):
        calls = []

        def query(_query, **kwargs):
            calls.append(kwargs)
            if kwargs['first'] > 10:
                raise urllib.error.HTTPError('https://api.github.com/graphql', 502, 'Bad Gateway', {}, None)
            return {'search': {'repositoryCount': 1, 'nodes': [repo_node(700)]}}

        with TemporaryDirectory() as temp, patch.object(daemon, 'graphql', side_effect=query):
            log = Path(temp) / 'log'
            payload, _, _ = daemon._fetch_search_page('license:mit', 'original-cursor', 50,
                                                     {'stop': False}, log)
            events = [json.loads(line) for line in log.read_text().splitlines()]
        self.assertEqual([c['first'] for c in calls], [50, 25, 12, 10])
        self.assertTrue(all(c['after'] == 'original-cursor' for c in calls))
        self.assertEqual(payload['nodes'][0]['pullRequests']['totalCount'], 700)
        self.assertEqual([e['event'] for e in events], ['search_page_halve'] * 3 + ['search_page'])
        self.assertEqual(events[-1]['attempts'], 4)
        self.assertEqual(events[-1]['page_size'], 10)
        self.assertTrue(all(e['elapsed_s'] >= 0 for e in events))

    def test_search_logs_terminal_failure_and_defer_without_additional_requests(self):
        for error in (TimeoutError('timed out'), daemon.HostDeferred('api.github.com', 60)):
            with self.subTest(error=type(error).__name__), TemporaryDirectory() as temp, \
                    patch.object(daemon, 'graphql', side_effect=error) as query, \
                    patch.object(daemon, 'sleep_interruptible'):
                log = Path(temp) / 'log'
                with self.assertRaises(type(error)):
                    daemon._fetch_search_page('license:mit', 'original-cursor', 10, {'stop': False}, log)
                events = [json.loads(line) for line in log.read_text().splitlines()]
                self.assertEqual(events[-1]['event'], 'search_page_failed')
                self.assertGreaterEqual(events[-1]['elapsed_s'], 0)
                self.assertEqual(query.call_count, 1 if isinstance(error, daemon.HostDeferred) else 2)

    def test_archive_only_discovers_names_never_registers_prs(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            state = root / 'archive.json'
            state.write_text(json.dumps({'next_end_date': '2024-01-01', 'old': 'preserved'}))
            with patch.object(daemon, 'read_hour', return_value=(
                    {'known/repo', 'new/library', 'new/project'},
                    {'known/repo': {1, 2}, 'new/library': {9}}, {'events': 3, 'pr': 3})), \
                    patch.object(daemon, 'Store', side_effect=AssertionError('DB forbidden')):
                repos, ack, pr_map, _ = daemon.backfill_gharchive(
                    root, state, 1, {'known/repo'}, set(), (1,), {'stop': False}, root / 'log')
            self.assertEqual(ack, 0)
            self.assertEqual(pr_map, {})
            self.assertEqual({r['project'] for r in repos}, {'new/library', 'new/project'})
            self.assertEqual(json.loads(state.read_text())['old'], 'preserved')

    def test_all_legacy_targets_stay_repo_only_and_preserve_history(self):
        for target in (None, 1, 100):
            with self.subTest(target=target), TemporaryDirectory() as temp, ExitStack() as stack:
                root = Path(temp)
                old = {}
                for name in ('track1-backfill-cursor.json', 'daemon-mega-pr.state.json',
                             'daemon-pr-rr.json', 'daemon-gharchive.state.json'):
                    old[name] = json.dumps({'checkpoint': name, 'failed': [1, 2]}).encode()
                    (root / name).write_bytes(old[name])
                stack.enter_context(patch.dict(os.environ, {'DATACOLLECT_HTTP_PACE_DIR': str(root / 'pace')}))
                stack.enter_context(patch.object(daemon.signal, 'signal'))
                stack.enter_context(patch.object(daemon, 'load_registered',
                                                return_value=({'org/repo'}, {'org/repo'}, 1, [])))
                stack.enter_context(patch.object(daemon, 'graphql_quota', return_value=None))
                stack.enter_context(patch.object(daemon, 'load_repo_search_state', return_value={
                    'tier_idx': 0, 'pending': [], 'exhausted': False}))
                stats = dict(pages=1, skipped_known=0, tier=0, pending_slices=0, completed_slices=1)
                search = stack.enter_context(patch.object(daemon, 'search_repos_batch',
                                                         return_value=([], {}, 0, stats)))
                forbidden = []
                for method in ('run_track1_backfill_chunk', 'prepare_track1',
                               'find_unregistered_compliant', 'backfill_gharchive'):
                    forbidden.append(stack.enter_context(patch.object(
                        daemon, method, side_effect=AssertionError('historical PR path forbidden'))))
                argv = ['--work-dir', str(root), '--repo-source', 'search', '--once',
                        '--gharchive-rolling', '--gharchive-retry-failed',
                        '--gharchive-expand-history', '--pr-expand-repos', '99', '--pr-pages', '99']
                if target is not None:
                    argv.extend(['--target-repos', str(target)])
                self.assertEqual(daemon.main(argv), 0)
                if target == 1:
                    search.assert_not_called()
                    self.assertEqual(json.loads((root / 'daemon.status.json').read_text())['stop_reason'],
                                     'repo_target_reached')
                else:
                    search.assert_called_once()
                for call in forbidden:
                    call.assert_not_called()
                for name, content in old.items():
                    self.assertEqual((root / name).read_bytes(), content)
                self.assertEqual(json.loads((root / 'daemon.status.json').read_text())['mode'], 'repo_only')


class RepoVolumeImportTests(unittest.TestCase):
    def test_import_is_offline_idempotent_identity_bound_and_preserves_candidates(self):
        sources = [dict(source_id=i, project=f'org/repo{i}', github_repo_id=f'R_{i}', repo_meta='{}')
                   for i in range(1, 6)]
        store = FakeStore(sources)
        records = [
            dict(project='org/repo1', repo_id='R_1', merged_prs=120),
            dict(project='org/repo1', repo_id='R_1', merged_prs=100),
            dict(project='org/repo2', repo_id='R_2', merged_prs=0, discovery_source='graphql_search'),
            dict(project='org/repo3', repo_id='R_wrong', merged_prs=900),
            dict(project='org/repo4', repo_id='R_4', merged_prs=0,
                 discovery_source='graphql_search', merged_prs_known=True),
        ]
        with TemporaryDirectory() as temp, patch.object(daemon, 'graphql',
                                                       side_effect=AssertionError('network forbidden')):
            root = Path(temp)
            screen = root / 'screen.jsonl'
            screen.write_text('\n'.join(json.dumps(r) for r in records) + '\nnot json\n')
            flagship = root / 'flagship.csv'
            with flagship.open('w', newline='') as stream:
                writer = csv.DictWriter(stream, ['project', 'merged_prs'])
                writer.writeheader()
                writer.writerows([dict(project='org/repo1', merged_prs=150),
                                  dict(project='org/repo5', merged_prs=800)])
            before = json.dumps(store.candidates, sort_keys=True)
            args = dict(screen_path=screen, flagship_path=flagship)
            first = volume.import_repo_volumes(store, **args)
            counts = dict(store.counts)
            calls = list(store.volume_calls)
            second = volume.import_repo_volumes(store, **args)
            self.assertEqual(store.counts, counts)
            self.assertEqual(counts, {1: 120, 4: 0, 5: 800})
            self.assertEqual(store.volume_calls, calls)
            self.assertEqual(first['flagship_name_fallback'], 1)
            self.assertEqual(first['updated_sources'], 3)
            self.assertEqual(second['updated_sources'], 0)
            self.assertEqual(json.dumps(store.candidates, sort_keys=True), before)
            self.assertEqual(first['queried_sources'], 0)

    def test_import_does_not_lower_existing_valid_count(self):
        store = FakeStore([dict(source_id=1, project='org/repo', github_repo_id='R_repo',
                                repo_meta='{"merged_prs": 900, "aliases": ["old/repo"]}')])
        with TemporaryDirectory() as temp:
            screen = Path(temp) / 'screen'
            screen.write_text(json.dumps(dict(project='org/repo', repo_id='R_repo', merged_prs=100)))
            volume.import_repo_volumes(store, screen_path=screen)
        self.assertEqual(store.counts, {})
        self.assertEqual(store.volume_calls, [])

    def test_flagship_unique_name_hint_preserves_actual_counts_and_rejects_conflicts(self):
        sources = [
            dict(source_id=1, project='org/flagship', github_repo_id='R_1'),
            dict(source_id=2, project='org/actual', github_repo_id='R_2', repo_meta='{"merged_prs": 20}'),
            dict(source_id=3, project='org/conflict', github_repo_id='R_3'),
            dict(source_id=4, project='org/no-identity', github_repo_id=None),
            dict(source_id=5, project='org/ambiguous', github_repo_id='R_5'),
            dict(source_id=6, project='ORG/AMBIGUOUS', github_repo_id='R_6'),
            dict(source_id=7, project='org/screen-actual', github_repo_id='R_7'),
            dict(source_id=8, project='org/csv-conflict', github_repo_id='R_8'),
        ]
        store = FakeStore(sources)
        with TemporaryDirectory() as temp:
            root = Path(temp)
            screen = root / 'screen.jsonl'
            screen.write_text('\n'.join(json.dumps(r) for r in [
                dict(project='org/conflict', repo_id='R_wrong', merged_prs=50),
                dict(project='org/screen-actual', repo_id='R_7', merged_prs=30),
            ]))
            flagship = root / 'flagship-both.csv'
            with flagship.open('w', newline='') as stream:
                writer = csv.DictWriter(stream, ['project', 'repo_id', 'merged_prs'])
                writer.writeheader()
                writer.writerows(dict(project=source['project'], merged_prs=1000,
                                      repo_id='R_wrong' if source['source_id'] == 8 else '')
                                 for source in sources)
            before_candidates = json.dumps(store.candidates)
            before_identity = [(r['source_id'], r['project'], r['github_repo_id']) for r in sources]
            stats = volume.import_repo_volumes(store, screen_path=screen, flagship_path=flagship)
            self.assertEqual(store.counts, {1: 1000, 7: 30})
            self.assertEqual(stats['flagship_name_fallback'], 1)
            self.assertEqual(stats['ambiguous_registry_names'], 1)
            self.assertEqual(json.dumps(store.candidates), before_candidates)
            self.assertEqual([(r['source_id'], r['project'], r['github_repo_id']) for r in sources],
                             before_identity)
            calls = list(store.volume_calls)
            second = volume.import_repo_volumes(store, screen_path=screen, flagship_path=flagship)
            self.assertEqual(second['updated_sources'], 0)
            self.assertEqual(store.volume_calls, calls)


if __name__ == '__main__':
    unittest.main()
