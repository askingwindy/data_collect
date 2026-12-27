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


def repo_node(count=1):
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
        self.fact_calls = []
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

    def set_repo_facts_batch(self, records):
        self.fact_calls.extend(records)
        for record in records:
            source_id = record['source_id']
            if record.get('merged_prs') is not None:
                self.set_repo_volume(source_id, record['merged_prs'])
            for row in self.sources:
                if row['source_id'] == source_id:
                    meta = json.loads(row.get('repo_meta') or '{}')
                    meta.update({k: v for k, v in record.items() if k != 'source_id'})
                    row['repo_meta'] = json.dumps(meta)
        return len(records)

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
            self.assertEqual(excluded, 'zero_merged_prs' if count == 0 else None)
            self.assertEqual(kept['merged_prs'], count)
            self.assertEqual(logged['merged_prs_known'], count is not None)
        node.pop('pullRequests')
        self.assertIsNone(daemon.evaluate_search_repo_node(node)[0]['merged_prs'])

    def test_true_zero_pr_count_defers_this_encounter(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            with patch.object(daemon, '_fetch_screen_chunk',
                              return_value=([{'project': 'org/repo'}], {'r0': 'org/repo'},
                                            {'r0': repo_node(0)}, 1.0, 0.1)):
                kept, excluded, screened = daemon.screen_batch(
                    [{'project': 'org/repo'}], root / 'screen.jsonl', 0, 50, 500,
                    {'stop': False}, root / 'log.jsonl')
            self.assertEqual(len(kept), 0)
            self.assertEqual(screened, 1)
            self.assertEqual(dict(excluded), {'zero_merged_prs': 1})
            record = json.loads((root / 'screen.jsonl').read_text())
            self.assertEqual(record['verdict'], 'defer')
            self.assertEqual(record['merged_prs'], 0)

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
        self.assertEqual(store.fact_calls, [])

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
            return {'search': {'repositoryCount': 1, 'nodes': [repo_node(700)],
                               'pageInfo': {'hasNextPage': False, 'endCursor': None}}}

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


class HighStarSearchTests(unittest.TestCase):
    def test_new_plan_starts_with_high_stars_and_has_no_size_filter(self):
        from datetime import date
        with TemporaryDirectory() as temp:
            state = daemon.load_repo_search_state(Path(temp) / 'state', date(2026, 12, 27))
        self.assertEqual(state['star_bands'], [
            'stars:>=100000', 'stars:50000..99999', 'stars:10000..49999',
            'stars:1000..9999', 'stars:0..999'])
        self.assertEqual(len(state['pending']), 1)
        self.assertNotIn('license:', daemon.build_search_query(state['pending'][0]))
        self.assertIn('sort:stars-desc', daemon.build_search_query(state['pending'][0]))
        self.assertNotIn('size:', daemon.build_search_query(state['pending'][0]))

    def test_legacy_checkpoint_keeps_exact_query_and_cursor_behind_supplement(self):
        old_slice = dict(tier=2, license='mit', start='2025-01-01', end='2025-01-02',
                         size=None, cursor='cursor-old', fetched=50)
        old = dict(tier_idx=2, end_day='2025-12-01', pending=[old_slice], completed_slices=123)
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'state'
            path.write_text(json.dumps(old))
            state = daemon.load_repo_search_state(path)
            self.assertEqual(state['pending'][0]['cursor'], 'cursor-old')
            query = daemon.build_search_query(state['pending'][0])
            self.assertIn('stars:5..9 size:>=500', query)
            self.assertNotIn('sort:', query)
            self.assertEqual(state['completed_slices'], 123)
            self.assertEqual(len(state['priority_pending']), 4)
            daemon.save_repo_search_state(path, state)
            again = daemon.load_repo_search_state(path)
            self.assertEqual(again['priority_pending'], state['priority_pending'])

    def test_legacy_tail_covers_small_zero_star_repos_then_exhausts(self):
        tail = [dict(tier=4, stars='stars:0..999', license='mit', start='2008-01-01',
                     end='2026-12-27', size=None, cursor=None, fetched=0)]
        state = dict(tier_idx=4, pending=[], legacy_search=True, remaining_pending=tail)
        daemon._advance_search_tiers_if_needed(state)
        self.assertFalse(state['exhausted'])
        self.assertEqual(state['pending'], tail)
        self.assertNotIn('size:', daemon.build_search_query(state['pending'][0]))
        state['pending'] = []
        daemon._advance_search_tiers_if_needed(state)
        self.assertTrue(state['exhausted'])

    def test_invalid_checkpoint_is_retained_without_restart(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'state'
            path.write_text('{broken')
            with self.assertRaisesRegex(ValueError, 'retained'):
                daemon.load_repo_search_state(path)
            self.assertEqual(path.read_text(), '{broken')

    def test_known_nodes_log_facts_and_new_nodes_have_durable_registration(self):
        from datetime import date
        with TemporaryDirectory() as temp:
            root = Path(temp)
            state = daemon.load_repo_search_state(root / 'state', date(2026, 12, 27))
            known = repo_node(100)
            known['nameWithOwner'] = 'org/known'
            new = repo_node(200)
            new['id'] = 'R_new'
            with patch.object(daemon, '_fetch_search_page', return_value=(
                    dict(repositoryCount=2, nodes=[known, new],
                         pageInfo=dict(hasNextPage=False)), 1, 0)):
                kept, _, _, stats = daemon.search_repos_batch(
                    state, root / 'state', root / 'screen', 1, 50, 1,
                    {'org/known'}, {'stop': False}, root / 'log',
                    registered_projects={'org/known'})
            saved = json.loads((root / 'state').read_text())
            self.assertEqual(stats['skipped_known'], 1)
            self.assertEqual(saved['pending_facts'][0]['merged_prs'], 100)
            self.assertEqual(saved['pending_registration'][0]['project'], kept[0]['project'])
            self.assertEqual(len((root / 'screen').read_text().splitlines()), 2)

    def test_persistent_search_failure_stops_this_batch_with_cursor_retained(self):
        from datetime import date
        with TemporaryDirectory() as temp:
            root = Path(temp)
            state = daemon.load_repo_search_state(root / 'state', date(2026, 12, 27))
            before = len(state['pending'])
            deferred = {}
            with patch.object(daemon, '_run_search_slice_turn', side_effect=ValueError('bad')) as fetch:
                daemon.search_repos_batch(state, root / 'state', root / 'screen', 1, 50, 1,
                    set(), {'stop': False}, root / 'log', deferred_out=deferred)
            self.assertEqual(fetch.call_count, 1)
            self.assertEqual(len(state['pending']), before)
            self.assertIsInstance(deferred['exc'], ValueError)

    def test_unknown_stars_and_disk_are_not_zero(self):
        node = repo_node()
        node.pop('stargazerCount')
        node.pop('diskUsage')
        record = daemon.evaluate_search_repo_node(node)[0]
        self.assertIsNone(record['stars'])
        self.assertIsNone(record['disk_kb'])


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


class SearchRecoveryTests(unittest.TestCase):
    def test_screen_keep_without_checkpoint_commit_is_registered_on_restart(self):
        from datetime import date
        with TemporaryDirectory() as temp:
            root = Path(temp)
            node = repo_node(24000)
            node['diskUsage'] = 1
            node['licenseInfo'] = dict(spdxId='GPL-3.0', name='GNU General Public License v3.0')
            record = daemon.evaluate_search_repo_node(node)[1]
            (root / 'ecosystem-screen.jsonl').write_text(json.dumps(record) + '\n')
            daemon.load_repo_search_state(root / 'daemon-repo-search.state.json', date(2026, 12, 27))
            store = FakeStore([])
            def registered(*args, **kwargs):
                store.sources.append(dict(source_id=1, project='org/repo', github_repo_id='R_repo'))
                return [101], {}
            def registry(*args, **kwargs):
                names = {r['project'].lower() for r in store.sources}
                return names, names, len(names), []
            with patch.dict(os.environ, {'DATACOLLECT_HTTP_PACE_DIR': str(root / 'pace')}), \
                    patch.object(daemon.signal, 'signal'), \
                    patch.object(daemon, 'Store', return_value=store), \
                    patch.object(daemon, 'load_registered', side_effect=registry), \
                    patch.object(daemon, 'register_rows', side_effect=registered) as register, \
                    patch.object(daemon, 'graphql_quota', return_value=None), \
                    patch.object(daemon, '_fetch_search_page', return_value=(
                        dict(repositoryCount=1, nodes=[node], pageInfo=dict(hasNextPage=False)), 1, 0)) as fetch:
                self.assertEqual(daemon.main(['--work-dir', str(root), '--once',
                    '--search-batch-kept', '1', '--screen-workers', '1']), 0)
            self.assertEqual(fetch.call_count, 1)
            self.assertEqual(register.call_count, 1)
            self.assertEqual(store.counts, {1: 24000})
            saved = json.loads((root / 'daemon-repo-search.state.json').read_text())
            self.assertEqual(saved['pending_registration'], [])

    def test_partial_registration_retries_only_failed_rows_and_counts_each_once(self):
        from datetime import date
        with TemporaryDirectory() as temp:
            root = Path(temp)
            first, second = repo_node(100), repo_node(200)
            first.update(nameWithOwner='org/first', id='R_first', stargazerCount=200000)
            second.update(nameWithOwner='org/second', id='R_second', stargazerCount=100000)
            daemon.load_repo_search_state(root / 'daemon-repo-search.state.json', date(2026, 12, 27))
            store = FakeStore([])
            attempts = []
            def register_rows(_store, rows, **kwargs):
                attempts.append([row['project'] for row in rows])
                if len(attempts) == 1:
                    store.sources.append(dict(source_id=1, project='org/first', github_repo_id='R_first'))
                    return [101, None], {1: 'temporary write failure'}
                store.sources.append(dict(source_id=2, project='org/second', github_repo_id='R_second'))
                return [102], {}
            def registry(*args, **kwargs):
                names = {r['project'].lower() for r in store.sources}
                return names, names, len(names), []
            with patch.dict(os.environ, {'DATACOLLECT_HTTP_PACE_DIR': str(root / 'pace')}), \
                    patch.object(daemon.signal, 'signal'), \
                    patch.object(daemon, 'Store', return_value=store), \
                    patch.object(daemon, 'load_registered', side_effect=registry), \
                    patch.object(daemon, 'register_rows', side_effect=register_rows), \
                    patch.object(daemon, 'graphql_quota', return_value=None), \
                    patch.object(daemon, '_fetch_search_page', return_value=(
                        dict(repositoryCount=2, nodes=[first, second], pageInfo=dict(hasNextPage=False)), 1, 0)) as fetch:
                daemon.main(['--work-dir', str(root), '--once', '--search-batch-kept', '2', '--screen-workers', '1'])
                state = json.loads((root / 'daemon-repo-search.state.json').read_text())
                self.assertEqual([r['project'] for r in state['pending_registration']], ['org/second'])
                self.assertEqual(json.loads((root / 'daemon.status.json').read_text())['totals']['registered_repos'], 1)
                daemon.main(['--work-dir', str(root), '--once', '--target-repos', '2'])
                self.assertEqual(fetch.call_count, 1)
            self.assertEqual(attempts, [['org/first', 'org/second'], ['org/second']])
            self.assertEqual(json.loads((root / 'daemon-repo-search.state.json').read_text())['pending_registration'], [])
            self.assertEqual(json.loads((root / 'daemon.status.json').read_text())['totals']['registered_repos'], 1)

    def test_permanent_pending_registration_preserves_failures_and_other_search_progress(self):
        from datetime import datetime, timezone
        with TemporaryDirectory() as temp:
            root = Path(temp)
            path = root / 'daemon-repo-search.state.json'
            state = daemon.load_repo_search_state(path, datetime.now(timezone.utc).date())
            old, bad, good = repo_node(1), repo_node(2), repo_node(3)
            old.update(nameWithOwner='org/old-failure', id='R_old', stargazerCount=300000)
            bad.update(nameWithOwner='org/new-failure', id='R_bad', stargazerCount=200000)
            good.update(nameWithOwner='org/new-success', id='R_good', stargazerCount=100000)
            state.update(tier_idx=4, pending=daemon.seed_tier_slices(4),
                         pending_registration=[daemon.evaluate_search_repo_node(old)[0]])
            daemon.save_repo_search_state(path, state)
            store = FakeStore([])
            attempts = []
            def registry(*args, **kwargs):
                names = {r['project'] for r in store.sources}
                return names, names, len(names), []
            def register_rows(_store, rows, **kwargs):
                attempts.append([row['project'] for row in rows])
                ids, errors = [], {}
                for index, row in enumerate(rows):
                    if row['project'] == 'org/new-success':
                        store.sources.append(dict(source_id=3, project=row['project'], github_repo_id='R_good'))
                        ids.append(103)
                    else:
                        ids.append(None)
                        errors[index] = 'permanent fixture failure: ' + row['project']
                return ids, errors
            with patch.dict(os.environ, {'DATACOLLECT_HTTP_PACE_DIR': str(root / 'pace')}), \
                    patch.object(daemon.signal, 'signal'), \
                    patch.object(daemon, 'Store', return_value=store), \
                    patch.object(daemon, 'load_registered', side_effect=registry), \
                    patch.object(daemon, 'register_rows', side_effect=register_rows), \
                    patch.object(daemon, 'graphql_quota', return_value=None), \
                    patch.object(daemon, 'sleep_interruptible'), \
                    patch.object(daemon, '_fetch_search_page', return_value=(
                        dict(repositoryCount=3, nodes=[old, bad, good], pageInfo=dict(hasNextPage=False)), 1, 0)) as fetch:
                self.assertEqual(daemon.main(['--work-dir', str(root), '--search-batch-kept', '2',
                                              '--screen-workers', '1']), 0)
            self.assertEqual(fetch.call_count, 1)
            self.assertEqual(attempts, [['org/old-failure'], ['org/new-failure', 'org/new-success'],
                                        ['org/old-failure', 'org/new-failure']])
            saved = json.loads(path.read_text())
            pending = saved['pending_registration']
            self.assertEqual([r['project'] for r in pending], ['org/old-failure', 'org/new-failure'])
            self.assertTrue(all('permanent fixture failure' in r['_registration_error'] for r in pending))
            status = json.loads((root / 'daemon.status.json').read_text())
            self.assertEqual(status['stop_reason'], 'search_exhausted_with_pending_registration')
            self.assertEqual(status['pending_registration'], 2)
            self.assertEqual(status['totals']['registered_repos'], 1)
            self.assertEqual(status['cycles'], 2)

    def test_new_policy_checkpoint_appends_only_new_days_and_keeps_old_cursor(self):
        from datetime import date
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'state'
            state = daemon.load_repo_search_state(path, date(2026, 12, 25))
            state['pending'][0]['cursor'] = 'old-policy-cursor'
            daemon.save_repo_search_state(path, state)
            state = daemon.load_repo_search_state(path, date(2026, 12, 27))
            self.assertEqual(state['pending'][0]['cursor'], 'old-policy-cursor')
            self.assertEqual(len(state['priority_pending']), 5)
            self.assertTrue(all(sl['start'] == '2026-12-26' and sl['end'] == '2026-12-27'
                                for sl in state['priority_pending']))
            daemon.save_repo_search_state(path, state)
            self.assertEqual(daemon.load_repo_search_state(path, date(2026, 12, 27))['priority_pending'],
                             state['priority_pending'])

    def test_old_end_date_supplements_through_today_without_changing_cursor(self):
        from datetime import date
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'state'
            old_slice = dict(tier=0, license='mit', start='2026-12-12', end='2026-12-25',
                             size=None, cursor='old-cursor', fetched=50)
            path.write_text(json.dumps(dict(tier_idx=0, end_day='2026-12-25', pending=[old_slice])))
            state = daemon.load_repo_search_state(path, date(2026, 12, 27))
        self.assertEqual(state['pending'][0]['cursor'], 'old-cursor')
        self.assertEqual(state['pending'][0]['end'], '2026-12-25')
        self.assertEqual(state['end_day'], '2026-12-25')
        self.assertTrue(all(sl['end'] == '2026-12-27' for sl in state['priority_pending']))
        self.assertTrue(all('license:' not in daemon.build_search_query(sl) for sl in state['priority_pending']))

    def test_high_star_known_repo_fills_unknown_pr_without_extra_graphql_or_registration(self):
        from datetime import date
        with TemporaryDirectory() as temp:
            root = Path(temp)
            daemon.load_repo_search_state(root / 'daemon-repo-search.state.json', date(2026, 12, 27))
            known, new = repo_node(30000), repo_node(100)
            known['stargazerCount'] = 200000
            known['licenseInfo'] = dict(spdxId='GPL-3.0', name='GPL-3.0')
            new.update(nameWithOwner='org/new', id='R_new')
            store = FakeStore([dict(source_id=1, project='org/repo', github_repo_id='R_repo',
                                    repo_meta=json.dumps(dict(stars=200000)))])
            def registry(*args, **kwargs):
                names = {r['project'] for r in store.sources}
                return names, names, len(names), []
            def register_rows(_store, rows, **kwargs):
                self.assertEqual([row['project'] for row in rows], ['org/new'])
                store.sources.append(dict(source_id=2, project='org/new', github_repo_id='R_new'))
                return [101], {}
            with patch.dict(os.environ, {'DATACOLLECT_HTTP_PACE_DIR': str(root / 'pace')}), \
                    patch.object(daemon.signal, 'signal'), \
                    patch.object(daemon, 'Store', return_value=store), \
                    patch.object(daemon, 'load_registered', side_effect=registry), \
                    patch.object(daemon, 'register_rows', side_effect=register_rows), \
                    patch.object(daemon, 'graphql_quota', return_value=None), \
                    patch.object(daemon, '_fetch_search_page', return_value=(
                        dict(repositoryCount=2, nodes=[known, new], pageInfo=dict(hasNextPage=False)), 1, 0)) as fetch, \
                    patch.object(daemon, 'graphql', side_effect=AssertionError('extra network')):
                daemon.main(['--work-dir', str(root), '--once', '--search-batch-kept', '1', '--screen-workers', '1'])
            self.assertEqual(fetch.call_count, 1)
            self.assertEqual(store.counts[1], 30000)


class RepoFactsImportTests(unittest.TestCase):
    def test_all_facts_batch_latest_stars_preserve_known_count_and_unknowns(self):
        source = dict(source_id=1, project='org/current', github_repo_id='R_repo',
                      repo_meta=json.dumps(dict(merged_prs=900, disk_kb=700, aliases=['org/old'])))
        store = FakeStore([source])
        records = [dict(project='org/old', repo_id='R_repo', stars=100000, disk_kb=800),
                   dict(project='org/current', repo_id='R_repo', stars=99999, merged_prs=50),
                   dict(project='org/current', repo_id='R_repo', stars=None, disk_kb=None)]
        with TemporaryDirectory() as temp:
            screen = Path(temp) / 'screen'
            screen.write_text('\n'.join(map(json.dumps, records)))
            stats = volume.import_repo_volumes(store, screen_path=screen)
            self.assertEqual(stats['updated_sources'], 1)
            self.assertEqual(store.fact_calls, [dict(source_id=1, stars=99999, disk_kb=800)])
            again = volume.import_repo_volumes(store, screen_path=screen)
            self.assertEqual(again['updated_sources'], 0)
            self.assertEqual(len(store.fact_calls), 1)
        self.assertEqual(json.loads(source['repo_meta'])['merged_prs'], 900)
        self.assertEqual(json.loads(source['repo_meta'])['aliases'], ['org/old'])

    def test_unknown_screen_pr_count_allows_flagship_soft_hint(self):
        store = FakeStore([dict(source_id=1, project='org/repo', github_repo_id='R_repo')])
        with TemporaryDirectory() as temp:
            root = Path(temp)
            (root / 'screen').write_text(json.dumps(dict(project='org/repo', repo_id='R_repo',
                stars=100, merged_prs=0, discovery_source='graphql_search')))
            (root / 'csv').write_text('project,merged_prs\norg/repo,1000\norg/repo,2000\n')
            volume.import_repo_volumes(store, screen_path=root / 'screen', flagship_path=root / 'csv')
        self.assertEqual(store.counts, {1: 2000})
        self.assertEqual(store.fact_calls[0]['stars'], 100)


if __name__ == '__main__':
    unittest.main()
