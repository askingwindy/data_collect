"""Offline mining registration, fixed commits and restart recovery regressions."""
from copy import deepcopy
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import threading
from time import time_ns
import unittest
from unittest.mock import patch

from datacollect.store import Store
from datacollect import repo_origin
from scripts import mining_daemon as daemon
from tests.test_mining_search_coverage import leaf, search_state
from tests.test_repo_only_mining import FakeStore, repo_node


def record(project='org/repo', repo_id='R_repo', commit='a' * 40, stars=10):
    node = dict(repo_node(25), nameWithOwner=project, id=repo_id, stargazerCount=stars)
    node['defaultBranchRef'] = dict(target=dict(oid=commit, tree=dict(oid='b' * 40)))
    return daemon.evaluate_search_repo_node(node)[0]


class MiningCommitRecoveryTests(unittest.TestCase):
    def test_pending_rename_keeps_fixed_commit_and_latest_observation(self):
        original = record()
        latest = record('org/renamed', commit='c' * 40, stars=200)
        before = deepcopy(original)
        result = daemon._merge_pending_registration([original], [latest])
        self.assertEqual(len(result), 1)
        self.assertEqual(result[0]['project'], original['project'])
        self.assertEqual(result[0]['_head_oid'], 'a' * 40)
        self.assertEqual(result[0]['_repo_inventory'], original['_repo_inventory'])
        self.assertEqual(result[0]['discovery_commit_sha'], 'c' * 40)
        self.assertEqual(result[0]['stars'], 200)
        self.assertEqual(original, before)

    def test_pending_facts_follow_latest_alias_without_preserving_old_head(self):
        latest = record('org/renamed', commit='c' * 40, stars=200)
        result = daemon._merge_pending_registration([record()], [latest], preserve_commit=False)
        self.assertEqual(result, [latest])

    def test_platform_id_case_and_different_repositories_are_distinct(self):
        records = [record(), record('org/other', 'R_other'), record('org/case', 'R_Repo')]
        self.assertEqual(len(daemon._merge_pending_registration(records)), 3)

    def test_search_return_cannot_bypass_fixed_pending_commit_after_rename(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            state = search_state([leaf()])
            state['pending_registration'] = [record()]
            node = record('org/renamed', commit='c' * 40, stars=200)['_repo_inventory']['repository']
            node.update(stargazerCount=200, diskUsage=800, pullRequests=dict(totalCount=25))
            with patch.object(daemon, '_fetch_search_page', return_value=(dict(repositoryCount=1,
                    nodes=[node], pageInfo=dict(hasNextPage=False)), 1, 0)):
                kept, _, _, _ = daemon.search_repos_batch(state, root / 'state', root / 'screen',
                    10, 50, 1, {'org/repo'}, {'stop': False}, root / 'log')
            self.assertEqual(len(kept), 1)
            self.assertEqual(kept[0]['_head_oid'], 'a' * 40)
            self.assertEqual(kept[0]['stars'], 200)
            self.assertEqual(kept[0]['discovery_commit_sha'], 'c' * 40)
            self.assertEqual(state['pending_registration'], kept)

    def test_single_batch_aliases_register_one_fixed_repo_with_latest_facts(self):
        store = FakeStore([dict(source_id=1, project='org/repo', github_repo_id='R_repo')])
        records = [record(), record('org/renamed', commit='c' * 40, stars=200)]
        with TemporaryDirectory() as temp, patch.object(daemon, 'Store', return_value=store), \
                patch.object(daemon, 'save_repo_volumes'), \
                patch.object(daemon, 'register_rows', return_value=([101], {})) as register:
            root = Path(temp)
            self.assertEqual(daemon.register_screened_repos(root, records, (1,), {}, root / 'log'), (1, 0))
        rows = register.call_args.args[1]
        self.assertEqual(len(rows), 1)
        self.assertTrue(rows[0]['url'].endswith('/tree/' + 'a' * 40))
        self.assertEqual(rows[0]['_mining_facts'], dict(stars=200, merged_prs=25, disk_kb=800))

    def test_absent_facts_are_empty_and_unknown_is_not_zero(self):
        pending = record()
        for key in ('stars', 'merged_prs', 'disk_kb'):
            pending[key] = None
        store = FakeStore([])
        with TemporaryDirectory() as temp, patch.object(daemon, 'Store', return_value=store), \
                patch.object(daemon, 'save_repo_volumes'), \
                patch.object(daemon, 'register_rows', return_value=([101], {})) as register:
            root = Path(temp)
            daemon.register_screened_repos(root, [pending], (1,), {}, root / 'log')
        self.assertEqual(register.call_args.args[1][0]['_mining_facts'], {})

    def test_failed_registration_restart_keeps_original_commit(self):
        with TemporaryDirectory() as temp:
            root, remaining = Path(temp), []
            store = FakeStore([])
            with patch.object(daemon, 'Store', return_value=store), \
                    patch.object(daemon, 'register_rows', return_value=([None], {0: 'transient failure'})):
                self.assertEqual(daemon.register_screened_repos(root, [record()], (1,), {}, root / 'log',
                    remaining_out=remaining), (0, 0))
            state = dict(pending_registration=remaining)
            daemon.save_repo_search_state(root / 'state', state)
            restored = json.loads((root / 'state').read_text())['pending_registration']
            retried = daemon._merge_pending_registration(restored, [record(commit='d' * 40, stars=500)])
            with patch.object(daemon, 'Store', return_value=store), \
                    patch.object(daemon, 'save_repo_volumes'), \
                    patch.object(daemon, 'register_rows', return_value=([101], {})) as register:
                self.assertEqual(daemon.register_screened_repos(root, retried, (1,), {}, root / 'log'), (1, 0))
            self.assertTrue(register.call_args.args[1][0]['url'].endswith('/tree/' + 'a' * 40))
            self.assertEqual(register.call_args.args[1][0]['_mining_facts']['stars'], 500)

    def test_superseded_registry_is_known_but_not_part_of_mining_target(self):
        class Registry:
            def query(self, sql):
                if 'data_source_registry' in sql:
                    return [dict(project='org/repo', github_repo_id='R_repo', superseded_by='2'),
                            dict(project='org/main', github_repo_id='R_main')]
                return []

            def close(self):
                pass

        ids, names = set(), {}
        with patch.object(daemon, 'Store', return_value=Registry()):
            all_names, eligible, total, _ = daemon.load_registered(registered_ids=ids, registered_names=names)
        self.assertEqual(total, 2)
        self.assertEqual(all_names, {'org/repo', 'org/main'})
        self.assertEqual(eligible, {'org/main'})
        self.assertEqual(ids, {'R_repo', 'R_main'})
        self.assertEqual(names['org/repo'], 'R_repo')
        self.assertEqual(daemon.select_mining_phase(daemon._verified_repo_count(eligible), 2), 'repo_expand')


@unittest.skipUnless(os.getenv('DATACOLLECT_MYSQL_TESTS') == '1' and
                     os.getenv('DATACOLLECT_DB_NAME') == 'datacollect_engine_test', 'Isolated MySQL only')
class MiningCommitMySQLTests(unittest.TestCase):
    def setUp(self):
        self.admin = Store()
        self.addCleanup(self.admin.close)
        name = f'datacollect_mining_commit_{time_ns()}'
        self.admin.execute(f'CREATE DATABASE {name} CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci')
        self.addCleanup(self.admin.execute, f'DROP DATABASE {name}')
        self.enterContext(patch.dict(os.environ, DATACOLLECT_DB_NAME=name, DATACOLLECT_GROUPED='1',
                                    DATACOLLECT_MERGED_BEFORE='2026-01-01T00:00:00Z'))
        self.db = Store()
        self.addCleanup(self.db.close)
        self.db.init()

    def register_records(self, records, **kwargs):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            return daemon.register_screened_repos(root, records, (1,), {}, root / 'log', **kwargs)

    def sources(self):
        rows = self.db.query('SELECT * FROM data_source_registry ORDER BY source_id')
        for row in rows:
            row['repo_meta'] = json.loads(row.get('repo_meta') or '{}')
        return {row['project']: row for row in rows}

    def assert_representative(self, winner, *losers):
        sources = self.sources()
        winner_id = sources[winner]['source_id']
        self.assertFalse((sources[winner]['repo_meta'].get('source_identity') or {}).get('superseded_by'))
        for project in losers:
            source = sources[project]
            self.assertEqual(source['repo_meta']['source_identity']['superseded_by'], winner_id)
            self.assertEqual(source['queue_state'], 'idle')
            for field in ('queue_ready_at', 'repo_queue_at', 'pr_queue_at', 'pr_refill_at'):
                self.assertIsNone(source[field], (project, field))
        _, eligible, _, _ = daemon.load_registered(include_alias=False)
        self.assertIn(winner, eligible)
        self.assertTrue(set(losers).isdisjoint(eligible))
        return sources

    def test_same_batch_identical_fixed_commit_chooses_higher_star_before_collection(self):
        self.assertEqual(self.register_records([record('org/low', 'R_low', stars=10),
                                                record('org/high', 'R_high', stars=200)]), (2, 0))
        sources = self.assert_representative('org/high', 'org/low')
        self.assertEqual(self.db.query('SELECT COUNT(*) AS n FROM data_candidate')[0]['n'], 2)
        for source in sources.values():
            identity = source['repo_meta']['source_identity']
            self.assertEqual(identity['pinned_commit_sha'], 'a' * 40)
            self.assertEqual(identity['commit_sha'], 'a' * 40)
        self.assertEqual(daemon.load_registered(include_alias=False)[1], {'org/high'})

    def test_ordinary_mixed_page_elects_fixed_commit_before_publication(self):
        first, second, pr = self.db.register_group([
            dict(daemon.candidate('org/ordinary-first', 'a' * 40), github_repo_id='R_first'),
            dict(daemon.candidate('org/ordinary-second', 'a' * 40), github_repo_id='R_second'),
            daemon.candidate('org/ordinary-second', number=7)])
        self.assert_representative('org/ordinary-first', 'org/ordinary-second')
        self.assertEqual([row['item_id'] for row in self.db.items([first, second, pr])], [first, second, pr])
        self.assertEqual(self.db.claim_batch([second, pr], 'superseded'), [])

    def test_pure_pr_registration_does_not_take_repo_named_lock(self):
        with patch.object(repo_origin, 'mining_lookup', side_effect=AssertionError('Repo lock taken')):
            item = self.db.register(daemon.candidate('org/pr-only', number=1))
        self.assertEqual(self.db.items([item])[0]['kind'], 'pr')

    def test_ordinary_repo_holds_lock_through_commit_across_a_visible_pr_gap(self):
        inserted, release, second_started = threading.Event(), threading.Event(), threading.Event()
        # Warm the incremental cache before the concurrent registration sequence.
        self.db.register(daemon.candidate('org/warm-cache', 'f' * 40))

        def publish_first():
            db = Store()
            execute = db.executemany
            def paused(sql, values):
                result = execute(sql, values)
                if 'INSERT IGNORE INTO data_candidate' in sql:
                    inserted.set()
                    if not release.wait(10):
                        raise TimeoutError('fixture first Repo release')
                return result
            try:
                with patch.object(db, 'executemany', side_effect=paused):
                    return db.register(dict(daemon.candidate('org/late-first', 'a' * 40), github_repo_id='R_first'))
            finally:
                db.close()

        def publish_second():
            db = Store()
            try:
                second_started.set()
                return db.register(dict(daemon.candidate('org/later-second', 'a' * 40), github_repo_id='R_second'))
            finally:
                db.close()

        with ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(publish_first)
            try:
                self.assertTrue(inserted.wait(5))
                pr = self.db.register(daemon.candidate('org/independent-pr', number=1))
                second = pool.submit(publish_second)
                self.assertTrue(second_started.wait(5))
                self.assertFalse(second.done())
            finally:
                release.set()
            first_id, second_id = first.result(timeout=15), second.result(timeout=15)
        self.assertLess(first_id, pr)
        self.assertLess(pr, second_id)
        self.assert_representative('org/late-first', 'org/later-second')

    def test_new_higher_star_batch_replaces_uncollected_representative(self):
        self.register_records([record('org/old', 'R_old', stars=100)])
        first = self.db.query('SELECT * FROM data_candidate')[0]
        self.register_records([record('org/new', 'R_new', stars=200)])
        self.assert_representative('org/new', 'org/old')
        old = self.db.items([first['item_id']])[0]
        self.assertEqual((old['item_id'], old['status'], old['attempts'], old['url']),
                         (first['item_id'], first['status'], first['attempts'], first['url']))

    def test_moving_default_head_updates_observation_without_moving_fixed_group(self):
        self.register_records([record('org/first', 'R_first', stars=10),
                               record('org/second', 'R_second', stars=20)])
        before = self.db.query('SELECT item_id,source_id,url FROM data_candidate ORDER BY item_id')
        self.register_records([record('org/first', 'R_first', commit='c' * 40, stars=30)])
        self.register_records([record('org/other', 'R_other', commit='c' * 40, stars=1000)])
        sources = self.assert_representative('org/first', 'org/second')
        first = sources['org/first']
        self.assertEqual(first['repo_meta']['source_identity']['pinned_commit_sha'], 'a' * 40)
        self.assertEqual(first['repo_meta']['discovery']['commit_sha'], 'c' * 40)
        self.assertFalse((sources['org/other']['repo_meta'].get('source_identity') or {}).get('superseded_by'))
        self.assertEqual(self.db.query('SELECT item_id,source_id,url FROM data_candidate '
                                      'WHERE item_id IN %s ORDER BY item_id',
                                      (tuple(row['item_id'] for row in before),)), before)
        self.assertEqual(daemon.load_registered(include_alias=False)[1], {'org/first', 'org/other'})

    def test_equal_stars_choose_smallest_source_id_across_batches(self):
        self.register_records([record('org/z-first', 'R_first', stars=100)])
        self.register_records([record('org/a-later', 'R_later', stars=100)])
        sources = self.assert_representative('org/z-first', 'org/a-later')
        self.assertLess(sources['org/z-first']['source_id'], sources['org/a-later']['source_id'])

    def test_zero_pr_pending_is_consumed_without_registration(self):
        pending = record('org/zero', 'R_zero', stars=10000)
        pending.update(merged_prs=0, merged_prs_known=True)
        remaining = []
        self.assertEqual(self.register_records([pending], remaining_out=remaining), (0, 0))
        self.assertEqual(remaining, [])
        self.assertEqual(self.db.query('SELECT COUNT(*) AS n FROM data_candidate')[0]['n'], 0)
        self.assertEqual(self.db.query('SELECT COUNT(*) AS n FROM data_source_registry')[0]['n'], 0)

    def test_old_zero_pr_high_star_cannot_displace_positive_pr_repository(self):
        zero = self.db.register(dict(daemon.candidate('org/zero', 'a' * 40), github_repo_id='R_zero'))
        zero_source = self.db.items([zero])[0]['source_id']
        self.db.set_repo_facts_batch([dict(source_id=zero_source, stars=10000, merged_prs=0)])
        self.register_records([record('org/positive', 'R_positive', stars=5)])
        self.assert_representative('org/positive', 'org/zero')

    def test_explicitly_excluded_old_high_star_source_cannot_win(self):
        excluded = self.db.register(dict(daemon.candidate('org/excluded', 'a' * 40),
                                        github_repo_id='R_excluded'))
        source = self.db.items([excluded])[0]['source_id']
        self.db._meta_set(source, 'source_identity', dict(excluded=True, exclusion_reason='confirmed_non_engineering'))
        self.db.set_repo_facts_batch([dict(source_id=source, stars=100000, merged_prs=1000)])
        before = self.db.items([excluded])[0]
        self.register_records([record('org/positive', 'R_positive', stars=5)])
        sources = self.sources()
        self.assertFalse((sources['org/positive']['repo_meta'].get('source_identity') or {}).get('superseded_by'))
        self.assertEqual(sources['org/excluded']['repo_meta']['source_identity'],
                         dict(excluded=True, exclusion_reason='confirmed_non_engineering'))
        self.assertEqual(daemon.load_registered(include_alias=False)[1], {'org/positive'})
        self.assertEqual(self.db.items([excluded])[0], before)

    def test_ordinary_existing_candidate_is_matched_and_keeps_its_original_id(self):
        old_id = self.db.register(dict(daemon.candidate('org/legacy', 'a' * 40), github_repo_id='R_legacy'))
        old_source = self.db.items([old_id])[0]['source_id']
        self.db.set_repo_facts_batch([dict(source_id=old_source, stars=300, merged_prs=25)])
        before = self.db.items([old_id])[0]
        self.register_records([record('org/new', 'R_new', stars=200)])
        self.assert_representative('org/legacy', 'org/new')
        self.assertEqual(self.db.items([old_id])[0], before)
        self.assertEqual(self.db.query('SELECT COUNT(*) AS n FROM data_candidate')[0]['n'], 2)

    def test_replay_after_publication_preserves_two_business_objects_and_failed_history(self):
        records = [record('org/low', 'R_low', stars=10), record('org/high', 'R_high', stars=200)]
        self.register_records(records)
        self.db.execute("UPDATE data_candidate SET status='failed',reason='transport_failure',attempts=3 "
                        'WHERE source_id=%s', (self.sources()['org/high']['source_id'],))
        before = self.db.query('SELECT * FROM data_candidate ORDER BY item_id')
        self.register_records(records)
        self.assert_representative('org/high', 'org/low')
        self.assertEqual(self.db.query('SELECT * FROM data_candidate ORDER BY item_id'), before)
        self.assertEqual(len(self.sources()), 2)

    def test_only_conclusive_rejection_promotes_the_other_repository(self):
        high, low = record('org/high', 'R_high', stars=200), record('org/low', 'R_low', stars=10)
        self.register_records([high, low])
        source = self.sources()['org/high']['source_id']
        self.db.execute("UPDATE data_candidate SET status='failed',reason='transport_failure' WHERE source_id=%s",
                        (source,))
        self.register_records([low])
        self.assert_representative('org/high', 'org/low')
        self.db.execute("UPDATE data_candidate SET status='rejected',reason='too_short' WHERE source_id=%s",
                        (source,))
        self.register_records([low])
        self.assert_representative('org/low', 'org/high')

    def test_concurrent_connections_register_then_replay_without_duplicate_candidates(self):
        start = threading.Barrier(2)
        connection_ids = []
        records = [record('org/low', 'R_low', stars=10), record('org/high', 'R_high', stars=200)]

        def connect():
            store = Store()
            connection_ids.append(store.query('SELECT CONNECTION_ID() AS id')[0]['id'])
            return store

        def publish(pending):
            start.wait(timeout=5)
            return self.register_records([pending])

        with patch.object(daemon, 'Store', side_effect=connect), ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(publish, pending) for pending in records]
            self.assertEqual([future.result(timeout=30) for future in futures], [(1, 0), (1, 0)])
        self.assertEqual(len(set(connection_ids)), 2)
        self.assert_representative('org/high', 'org/low')
        before = self.db.query('SELECT * FROM data_candidate ORDER BY item_id')
        self.register_records(records)
        self.assertEqual(self.db.query('SELECT * FROM data_candidate ORDER BY item_id'), before)
        self.assert_representative('org/high', 'org/low')
        self.assertEqual(len(self.sources()), 2)

    def test_registration_reencounter_keeps_candidate_id_fixed_head_and_history(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            daemon.register_screened_repos(root, [record()], (1,), {}, root / 'log')
            original = self.db.query('SELECT * FROM data_candidate')[0]
            self.db.execute("UPDATE data_candidate SET status='failed',reason='transport_failure',attempts=3 "
                            'WHERE item_id=%s', (original['item_id'],))
            daemon.register_screened_repos(root, [record('org/renamed', commit='c' * 40, stars=200)],
                                           (1,), {}, root / 'log')
        rows = self.db.query('SELECT * FROM data_candidate')
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]['item_id'], original['item_id'])
        self.assertEqual(rows[0]['url'], original['url'])
        self.assertEqual((rows[0]['status'], rows[0]['reason'], rows[0]['attempts']),
                         ('failed', 'transport_failure', 3))
        self.assertEqual(self.db.query('SELECT COUNT(*) AS n FROM data_source_registry')[0]['n'], 1)
        meta = json.loads(self.db.query('SELECT repo_meta FROM data_source_registry')[0]['repo_meta'])
        self.assertEqual(meta['discovery']['commit_sha'], 'c' * 40)
        self.assertEqual(meta['stars'], 200)

    def test_known_superseded_natural_search_encounter_only_updates_facts(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            daemon.register_screened_repos(root, [record()], (1,), {}, root / 'log')
            source = self.db.query('SELECT source_id FROM data_source_registry')[0]['source_id']
            self.db._meta_set(source, 'source_identity', dict(superseded_by=999))
            ids, names = set(), {}
            all_names, eligible, _, _ = daemon.load_registered(registered_ids=ids, registered_names=names)
            self.assertEqual(eligible, set())
            node = record('org/renamed', commit='c' * 40)['_repo_inventory']['repository']
            node.update(stargazerCount=200, diskUsage=800, pullRequests=dict(totalCount=25))
            state = search_state([leaf()])
            with patch.object(daemon, '_fetch_search_page', return_value=(dict(repositoryCount=1,
                    nodes=[node], pageInfo=dict(hasNextPage=False)), 1, 0)):
                kept, _, _, _ = daemon.search_repos_batch(state, root / 'state', root / 'screen',
                    10, 50, 1, set(), {'stop': False}, root / 'log', registered_ids=ids,
                    registered_projects=all_names, registered_names=names)
            self.assertEqual(kept, [])
            self.assertEqual(state['pending_registration'], [])
            self.assertEqual(len(state['pending_facts']), 1)
            self.assertEqual(self.db.query('SELECT COUNT(*) AS n FROM data_candidate')[0]['n'], 1)


if __name__ == '__main__':
    unittest.main()
