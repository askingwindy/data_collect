"""Offline archive registration recovery and worker cache regressions."""
from contextlib import ExitStack
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

from datacollect import github_native as gh
from scripts import mining_daemon as daemon


def repo_node(name='org/repo', repo_id='R_repo', sha='a' * 40):
    return dict(id=repo_id, nameWithOwner=name, owner={'__typename': 'Organization'},
                isPrivate=False, isFork=False, isMirror=False, isArchived=False,
                isDisabled=False, description='engineering library',
                licenseInfo={'spdxId': 'MIT', 'name': 'MIT License'},
                defaultBranchRef={'target': {'oid': sha}}, repositoryTopics={'nodes': []},
                stargazerCount=1, diskUsage=800, primaryLanguage={'name': 'Python'},
                pullRequests={'totalCount': 12})


class ArchiveRegistrationTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.state_path = self.root / 'daemon-gharchive-registration.state.json'
        self.screen = self.root / 'ecosystem-screen.jsonl'
        self.queue = self.root / 'daemon-queue.csv'
        self.sources = []
        self.attempts = []

    def registry(self, **kwargs):
        names = {r['project'].lower() for r in self.sources}
        if kwargs.get('registered_ids') is not None:
            kwargs['registered_ids'].update(r['github_repo_id'] for r in self.sources)
        if kwargs.get('registered_names') is not None:
            kwargs['registered_names'].update((r['project'].lower(), r['github_repo_id']) for r in self.sources)
        return names, names, len(names), []

    def register(self, _store, rows, **kwargs):
        self.attempts.append([dict(row) for row in rows])
        ids = []
        for row in rows:
            if not any(r['github_repo_id'] == row['github_repo_id'] for r in self.sources):
                self.sources.append(dict(project=row['project'], github_repo_id=row['github_repo_id'],
                                         source_id=len(self.sources) + 1))
            ids.append(next(r['source_id'] for r in self.sources if r['github_repo_id'] == row['github_repo_id']))
        return ids, {}

    def run_archive(self, nodes=(), register=None, stop_after_screen=False, target=0):
        def fetch(chunk, stop_flag, _log):
            if stop_after_screen:
                stop_flag['stop'] = True
            aliases = {f'r{i}': row['project'] for i, row in enumerate(chunk)}
            by_name = {node['nameWithOwner'].lower(): node for node in nodes}
            response = {alias: by_name[name.lower()] for alias, name in aliases.items()}
            return chunk, aliases, response, 1.0, 0.0

        store = Mock()
        store.query.side_effect = lambda _sql, _args=(): self.sources
        with ExitStack() as stack:
            stack.enter_context(patch.dict(os.environ, DATACOLLECT_HTTP_PACE_DIR=str(self.root / 'pace')))
            stack.enter_context(patch.object(daemon.signal, 'signal'))
            stack.enter_context(patch.object(daemon, 'Store', return_value=store))
            stack.enter_context(patch.object(daemon, 'load_registered', side_effect=self.registry))
            stack.enter_context(patch.object(daemon, 'register_rows', side_effect=register or self.register))
            stack.enter_context(patch.object(daemon, 'save_repo_volumes'))
            stack.enter_context(patch.object(daemon, 'graphql_quota', return_value=None))
            stack.enter_context(patch.object(daemon, 'backfill_gharchive', return_value=([], 0, {}, {'exhausted': True})))
            fetched = stack.enter_context(patch.object(daemon, '_fetch_screen_chunk', side_effect=fetch))
            self.assertEqual(daemon.main(['--work-dir', str(self.root), '--repo-source', 'gharchive',
                '--once', '--batch-screen', '20', '--screen-workers', '1', '--interval', '0',
                '--target-repos', str(target)]), 0)
        return fetched.call_count

    def test_stop_after_screen_recovers_original_id_commit_without_refetch(self):
        daemon.save_queue(self.queue, [dict(project='org/repo', archive_prs=1)])
        progress = self.root / 'daemon-gharchive.state.json'
        progress.write_text(json.dumps({'next_end_date': '2022-01-01', 'completed_windows': 91}))
        self.assertEqual(self.run_archive([repo_node()], stop_after_screen=True), 1)
        pending = json.loads(self.state_path.read_text())['pending_registration']
        self.assertEqual(pending[0]['_repository_id'], 'R_repo')
        self.assertEqual(pending[0]['_head_oid'], 'a' * 40)
        self.assertEqual(pending[0]['reason'], 'MIT')
        self.assertEqual(daemon.load_queue(self.queue), [])
        self.assertEqual(self.run_archive(target=1), 0)
        self.assertEqual(self.attempts[0][0]['url'], 'https://github.com/org/repo/tree/' + 'a' * 40)
        self.assertEqual(json.loads(self.state_path.read_text())['pending_registration'], [])
        self.assertEqual(json.loads(progress.read_text())['completed_windows'], 91)

    def test_partial_failure_retries_only_failed_row_over_multiple_restarts(self):
        nodes = [repo_node('org/first', 'R_first'), repo_node('org/second', 'R_second', 'b' * 40)]
        daemon.save_queue(self.queue, [dict(project=n['nameWithOwner'], archive_prs=1) for n in nodes])

        def partial(store, rows, **kwargs):
            self.register(store, rows[:1], **kwargs)
            return [1, None], {1: 'temporary write failure'}

        self.run_archive(nodes, register=partial)
        pending = json.loads(self.state_path.read_text())['pending_registration']
        self.assertEqual([p['project'] for p in pending], ['org/second'])
        self.assertEqual(pending[0]['_registration_error'], 'temporary write failure')

        def failure(_store, rows, **kwargs):
            self.attempts.append([dict(row) for row in rows])
            return [None], {0: 'still unavailable'}

        self.assertEqual(self.run_archive(register=failure), 0)
        pending = json.loads(self.state_path.read_text())['pending_registration']
        self.assertEqual(pending[0]['_head_oid'], 'b' * 40)
        self.assertEqual(pending[0]['_registration_error'], 'still unavailable')
        self.assertEqual(self.run_archive(target=2), 0)
        self.assertEqual([[r['project'] for r in rows] for rows in self.attempts],
                         [['org/first'], ['org/second'], ['org/second']])
        self.assertEqual(len(self.sources), 2)

    def test_registration_interruption_after_write_is_idempotent_on_restart(self):
        daemon.save_queue(self.queue, [dict(project='org/repo', archive_prs=1)])

        def interrupted(store, rows, **kwargs):
            self.register(store, rows, **kwargs)
            raise KeyboardInterrupt()

        self.run_archive([repo_node()], register=interrupted)
        self.assertEqual(len(json.loads(self.state_path.read_text())['pending_registration']), 1)
        self.assertEqual(self.run_archive(target=1), 0)
        self.assertEqual(len(self.sources), 1)
        self.assertEqual(len(self.attempts), 2)
        self.assertEqual(json.loads(self.state_path.read_text())['pending_registration'], [])

    def test_renamed_pending_skips_old_input_and_duplicate_queue_entries(self):
        pending = daemon.evaluate_search_repo_node(repo_node('org/current', 'R_repo'))[0]
        pending['input'] = 'org/previous'
        daemon._checkpoint_archive_registration(self.state_path, {}, [pending])
        daemon.save_queue(self.queue, [dict(project=name, archive_prs=1) for name in
                                      ('org/previous', 'ORG/PREVIOUS', 'org/current', 'org/independent', 'ORG/INDEPENDENT')])
        self.assertEqual(self.run_archive([repo_node('org/independent', 'R_other')]), 1)
        self.assertEqual([[r['project'] for r in rows] for rows in self.attempts],
                         [['org/current'], ['org/independent']])
        self.assertEqual(len(self.sources), 2)

    def test_seed_uses_pending_names_and_never_historical_name_exclusions(self):
        pending = daemon.evaluate_search_repo_node(repo_node('org/current', 'R_repo'))[0]
        pending['input'] = 'org/previous'
        daemon._checkpoint_archive_registration(self.state_path, {}, [pending])
        (self.root / 'ecosystem-pool-raw.csv').write_text(
            'project,archive_prs\norg/previous,1\norg/current,1\norg/new,1\n')
        self.screen.write_text(json.dumps(dict(input='org/new', project='org/new', verdict='exclude',
                                              reason='archived_or_disabled')) + '\n')
        self.assertEqual(self.run_archive([repo_node('org/new', 'R_new')]), 1)
        self.assertEqual(len(self.sources), 2)

    def test_completed_chunk_survives_next_chunk_interruption_and_prefetch_progress(self):
        state = {}
        progress = self.root / 'daemon-gharchive.state.json'
        nodes = [repo_node(f'org/repo{i}', f'R_{i}') for i in range(21)]
        candidates = [dict(project=n['nameWithOwner'], archive_prs=1) for n in nodes]
        daemon.save_queue(self.queue, candidates)

        def fetch(chunk, *_):
            if chunk[0]['project'] == 'org/repo20':
                raise KeyboardInterrupt()
            aliases = {f'r{i}': r['project'] for i, r in enumerate(chunk)}
            return chunk, aliases, {f'r{i}': nodes[i] for i in range(20)}, 1.0, 0.0

        def checkpoint(records):
            daemon._checkpoint_archive_registration(self.state_path, state, records)
            daemon.atomic_write_json(progress, {'next_end_date': '2021-12-31', 'completed_windows': 92})

        with patch.object(daemon, '_fetch_screen_chunk', side_effect=fetch), self.assertRaises(KeyboardInterrupt):
            daemon.screen_batch(candidates, self.screen, 0, 0, 0, {'stop': False}, self.root / 'log',
                                checkpoint_kept=checkpoint)
        self.assertEqual(len(json.loads(self.state_path.read_text())['pending_registration']), 20)
        self.assertEqual(len(daemon.load_queue(self.queue)), 21)
        self.assertEqual(json.loads(progress.read_text())['completed_windows'], 92)
        # Repeated checkpointing uses ID, preserving the first unresolved fixed commit.
        changed = daemon.evaluate_search_repo_node(repo_node('org/repo0', 'R_0', 'b' * 40))[0]
        checkpoint([changed])
        pending = json.loads(self.state_path.read_text())['pending_registration']
        self.assertEqual(len(pending), 20)
        self.assertEqual(next(r for r in pending if r['repo_id'] == 'R_0')['_head_oid'], 'a' * 40)
        with patch.object(daemon, '_fetch_screen_chunk', return_value=(
                [dict(project='org/repo0')], {'r0': 'org/repo0'}, {'r0': repo_node('org/repo0', 'R_0', 'c' * 40)}, 1.0, 0.0)):
            kept, _, _ = daemon.screen_batch([dict(project='org/repo0')], self.screen, 0, 0, 0,
                {'stop': False}, self.root / 'log', checkpoint_kept=lambda records:
                    daemon._checkpoint_archive_registration(self.state_path, state, records))
        self.assertEqual(kept[0]['_head_oid'], 'a' * 40)

    def test_historical_name_exclusion_does_not_block_new_id_or_new_compliance(self):
        old = dict(project='org/repo', input='org/repo', verdict='exclude', reason='archived_or_disabled')
        self.screen.write_text(json.dumps(old) + '\n')
        daemon.save_queue(self.queue, [dict(project='org/repo', archive_prs=1)])
        self.run_archive([repo_node()])
        self.assertEqual(len(self.sources), 1)
        # Current identical exclusions reuse evidence, and changed verdicts still pass.
        cache = daemon.load_screened(self.screen, identities=True)
        blocked = repo_node('org/other', 'R_other')
        blocked['isArchived'] = True
        candidates = [dict(project='org/other', archive_prs=1)]
        with patch.object(daemon, '_fetch_screen_chunk', return_value=(
                candidates, {'r0': 'org/other'}, {'r0': blocked}, 1.0, 0.0)):
            daemon.screen_batch(candidates, self.screen, 0, 0, 0, {'stop': False}, self.root / 'log',
                                exclusion_cache=cache)
            _, excluded, count = daemon.screen_batch(candidates, self.screen, 0, 0, 0,
                {'stop': False}, self.root / 'log', exclusion_cache=cache)
        self.assertEqual((dict(excluded), count), ({}, 0))
        daemon.save_queue(self.queue, candidates)
        self.run_archive([repo_node('org/other', 'R_other')])
        self.assertEqual(len(self.sources), 2)


class NativeCacheTests(unittest.TestCase):
    def test_prefetch_checks_selected_pr_cache_before_querying_nearby(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            selected = root / 'git-grouped'
            selected.mkdir()
            (selected / 'HEAD').touch()
            git = Mock(root=root / 'wrong-cache')
            git.select_pr_cache.side_effect = lambda: setattr(git, 'root', selected)
            git.git.return_value = b'a commit 1\n'
            store = Mock()
            gh._prefetch(store, dict(source_id=1, _prefetch_ids=[]), git, 1, 'a' * 40)
            git.select_pr_cache.assert_called_once_with()
            store.prefetch_prs.assert_not_called()
            git.prefetch.assert_not_called()

    def test_prefetch_does_not_mistake_legacy_cache_for_selected_pr_cache(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            (root / 'HEAD').touch()
            git = Mock(root=root)
            git.select_pr_cache.side_effect = lambda: setattr(git, 'root', root / 'selected')
            store = Mock()
            store.prefetch_prs.return_value = [dict(native_key='pull/2')]
            gh._prefetch(store, dict(source_id=1, _prefetch_ids=[]), git, 1, 'a' * 40)
            git.git.assert_not_called()
            git.prefetch.assert_called_once_with([1, 2], head='a' * 40)

    def test_repository_metadata_cache_uses_registry_identity(self):
        cached = repo_node()
        with patch.object(gh, '_read_repo_meta', return_value=cached) as read, \
                patch.object(gh, 'graphql', return_value={'repository': dict(id='R_repo', nameWithOwner='org/repo')}) as query:
            result = gh._repository('org/repo', [1], [dict(_registry_github_repo_id='R_repo')])
        read.assert_called_once_with('org/repo', 'R_repo', None)
        self.assertEqual(result['description'], 'engineering library')
        self.assertIn(gh.REPO_LIGHT, query.call_args.args[0])

    def test_conflicting_row_identities_never_borrow_metadata_cache(self):
        cases = [[dict(_registry_github_repo_id='R_repo', boundary_note=json.dumps({'repository_id': 'R_old'}))],
                 [dict(_registry_github_repo_id='R_repo'), dict(_registry_github_repo_id='R_old')]]
        for rows in cases:
            with self.subTest(rows=rows), patch.object(gh, '_read_repo_meta') as read, \
                    patch.object(gh, '_write_repo_meta'), \
                    patch.object(gh, 'graphql', return_value={'repository': repo_node()}) as query:
                gh._repository('org/repo', list(range(1, len(rows) + 1)), rows)
                read.assert_not_called()
                self.assertIn(gh.REPO, query.call_args.args[0])

    def test_cached_metadata_is_discarded_when_current_identity_changes(self):
        with patch.object(gh, '_read_repo_meta', return_value=repo_node()), \
                patch.object(gh, 'graphql', return_value={'repository': dict(id='R_new', nameWithOwner='org/repo')}):
            result = gh._repository('org/repo', [1], [dict(_registry_github_repo_id='R_repo')])
        self.assertEqual(result['id'], 'R_new')
        self.assertNotIn('description', result)


if __name__ == '__main__':
    unittest.main()
