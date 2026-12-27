"""Offline regressions for metadata screening, identity caches and tree observations."""
from copy import deepcopy
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from time import time_ns
import unittest
from unittest.mock import patch

from datacollect.store import Store
from scripts import mining_daemon as daemon
from scripts.import_repo_volume import save_repo_volumes
from tests.test_mining_search_coverage import leaf, search_state
from tests.test_repo_only_mining import FakeStore, repo_node


def language_connection(sizes, **changes):
    result = dict(totalCount=len(sizes), totalSize=sum(sizes.values()),
                  edges=[dict(size=size, node=dict(name=name)) for name, size in sizes.items()],
                  pageInfo=dict(hasNextPage=False))
    result.update(changes)
    return result


def topics(node, *names):
    node['repositoryTopics'] = dict(nodes=[dict(topic=dict(name=name)) for name in names])
    return node


class RepositoryScreenTests(unittest.TestCase):
    def test_both_queries_fetch_distribution_and_commit_tree_together(self):
        for query in (daemon.SEARCH_REPO_FIELDS, daemon.SCREEN_REPO_FIELDS):
            self.assertIn('... on Commit{oid tree{oid}}', query)
            self.assertIn('languages(first:10', query)
            self.assertIn('totalCount totalSize edges{size node{name}} pageInfo{hasNextPage}', query)

    def test_document_only_requires_complete_consistent_positive_language_evidence(self):
        base = repo_node(8)
        base.update(primaryLanguage=dict(name='Markdown'),
                    languages=language_connection({'Markdown': 90, 'Text': 10}))
        self.assertEqual(daemon.evaluate_search_repo_node(base)[2], 'pure_documentation')
        variants = [dict(languages=None), dict(languages={}),
                    dict(languages=language_connection({})),
                    dict(languages=language_connection({'Markdown': 100}, totalCount=11)),
                    dict(languages=language_connection({'Markdown': 100}, totalSize=200)),
                    dict(languages=language_connection({'Markdown': 100}, pageInfo={'hasNextPage': True})),
                    dict(primaryLanguage={'name': 'Rust'}),
                    dict(languages=language_connection({'Markdown': 90, 'HTML': 10})),
                    dict(languages=language_connection({'Markdown': 90, 'Unrecognized Language': 10}))]
        for change in variants:
            with self.subTest(change=change):
                self.assertIsNone(daemon.evaluate_search_repo_node(dict(base, **change))[2])

    def test_specific_topic_and_material_purpose_work_with_old_missing_languages(self):
        cases = [('curated-list', '📚 A curated list of terminal frameworks and plugins.'),
                 ('lecture-notes', 'Lecture Notes for distributed systems.'),
                 ('research-notes', 'Research notes on query planning.'),
                 ('leetcode', 'LeetCode solutions in Python.'),
                 ('interview-questions', 'Collection of technical interview questions.'),
                 ('study-guide', 'Study guide for a systems engineering examination.'),
                 ('tutorial', 'A collection of Python tutorials.'),
                 ('roadmap', 'Learning roadmap for systems programming.'),
                 ('cheatsheet', 'A collection of shell cheat sheets.')]
        for topic, description in cases:
            with self.subTest(topic=topic):
                node = topics(repo_node(5), topic)
                node['description'] = description
                record, _, reason = daemon.evaluate_search_repo_node(node)
                self.assertEqual(reason, 'non_engineering_topics')
                self.assertEqual(record['screen_evidence']['topics'], [topic])

    def test_tools_real_projects_and_single_tutorial_tag_are_not_materials(self):
        cases = [('leetcode', 'Automatically sync your LeetCode solutions to GitHub.'),
                 ('lecture-notes', 'Turn YouTube recordings into Markdown lecture notes.'),
                 ('coding-interview', 'AI Technical Interview Coach powered by multi-agent tools.'),
                 ('interview-questions', 'A Flutter app that visualizes coding interview questions.'),
                 ('leetcode', 'Practice and multiplayer coding software.'),
                 ('study-notes', 'A renderer and plugin for study notes.'),
                 ('learning-resources', 'A platform to manage learning resources.'),
                 ('tutorial', 'A distributed database with tutorials and a study guide.'),
                 ('research-notes', 'A compiler with research notes about optimization.'),
                 ('interview-questions', 'A curated list rendering engine and client.'),
                 ('tutorial', 'A client tool that generates tutorials.'),
                 ('roadmap', 'Product roadmap for a production database.'),
                 ('cheatsheet', 'A cheat sheet rendering plugin and editor.')]
        for topic, description in cases:
            with self.subTest(description=description):
                node = topics(repo_node(5), topic)
                node['description'] = description
                self.assertIsNone(daemon.evaluate_search_repo_node(node)[2])

    def test_existing_name_and_license_boundaries_are_preserved(self):
        for changes, expected in [({'nameWithOwner': 'org/tutorial'}, 'prohibited_or_non_engineering'),
                                  ({'nameWithOwner': 'org/sqlmap'}, 'prohibited_or_non_engineering'),
                                  ({'licenseInfo': {'spdxId': 'BUSL-1.1'}}, 'blocked_license')]:
            self.assertEqual(daemon.evaluate_search_repo_node(dict(repo_node(5), **changes))[2], expected)

    def test_both_metadata_paths_have_equal_decisions_and_archive_conflict_is_unknown(self):
        cases = [repo_node(0), repo_node(None), repo_node(2),
                 topics(dict(repo_node(5), description='Study notes for Go.'), 'study-notes')]
        for node in cases:
            with self.subTest(node=node), TemporaryDirectory() as temp:
                root = Path(temp)
                expected = daemon.evaluate_search_repo_node(node)[1]
                with patch.object(daemon, '_fetch_screen_chunk', return_value=(
                        [{'project': 'org/repo'}], {'r0': 'org/repo'}, {'r0': node}, 12, 0)):
                    daemon.screen_batch([{'project': 'org/repo'}], root / 'screen', 0, 50, 500,
                                        {'stop': False}, root / 'log')
                logged = json.loads((root / 'screen').read_text())
                self.assertEqual((logged['verdict'], logged['reason']),
                                 (expected['verdict'], expected['reason']))
        record, _, reason = daemon.evaluate_search_repo_node(repo_node(0), archive_prs=2)
        self.assertIsNone(reason)
        self.assertIsNone(record['merged_prs'])
        self.assertTrue(record['merged_prs_conflict'])


class RepositoryCacheTests(unittest.TestCase):
    def encounter(self, root, node, cache=None, **kwargs):
        with patch.object(daemon, '_fetch_search_page', return_value=(dict(
                repositoryCount=1, nodes=[node], pageInfo=dict(hasNextPage=False)), 1, 0)):
            return daemon.search_repos_batch(search_state([leaf()]), root / 'state', root / 'screen',
                10, 50, 1, set() if cache is None else cache, {'stop': False}, root / 'log', **kwargs)

    def test_restart_same_id_renamed_cache_skips_once_without_duplicate_statistics(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            blocked = dict(repo_node(2), isPrivate=True)
            self.encounter(root, blocked)
            cache = daemon.load_screened(root / 'screen', identities=True)
            blocked['nameWithOwner'] = 'org/renamed'
            kept, rejected, count, stats = self.encounter(root, blocked, cache)
            self.assertEqual((kept, dict(rejected), count, stats['skipped_known']), ([], {}, 0, 1))
            self.assertEqual(len((root / 'screen').read_text().splitlines()), 1)

    def test_same_name_different_id_and_changed_current_reason_do_not_reuse_cache(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            self.encounter(root, dict(repo_node(2), isPrivate=True))
            cache = daemon.load_screened(root / 'screen', identities=True)
            node = dict(repo_node(2), id='R_reused')
            self.assertEqual(len(self.encounter(root, node, cache)[0]), 1)
            # The old ID's actual public metadata also supersedes its old private verdict.
            self.assertEqual(len(self.encounter(root, repo_node(2), cache)[0]), 1)

    def test_legacy_name_requires_current_matching_evidence_and_zero_never_persists(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            (root / 'screen').write_text(json.dumps(dict(input='org/repo', verdict='exclude',
                reason='not_original_public_or_empty')) + '\n')
            cache = daemon.load_screened(root / 'screen', identities=True)
            self.assertEqual(self.encounter(root, dict(repo_node(2), isPrivate=True), cache)[2], 0)
            self.assertEqual(len(self.encounter(root, repo_node(2), cache)[0]), 1)
        with TemporaryDirectory() as temp:
            root = Path(temp)
            self.assertEqual(self.encounter(root, repo_node(0))[2], 1)
            cache = daemon.load_screened(root / 'screen', identities=True)
            self.assertEqual(cache, set())
            self.assertEqual(self.encounter(root, repo_node(0), cache)[2], 1)
            self.assertEqual(len(self.encounter(root, repo_node(2), cache)[0]), 1)

    def test_registered_name_collision_is_deferred_without_pending_or_rebinding(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            kept, _, count, _ = self.encounter(root, dict(repo_node(2), id='R_new'),
                registered_projects={'org/repo'}, registered_ids={'R_old'},
                registered_names={'org/repo': 'R_old'})
            self.assertEqual((kept, count), ([], 0))
            self.assertEqual(json.loads((root / 'state').read_text())['pending_registration'], [])
            self.assertEqual(json.loads((root / 'screen').read_text())['reason'],
                             'registered_name_identity_conflict')

    def test_registered_zero_still_provides_facts_without_new_registration(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            self.encounter(root, repo_node(0), registered_ids={'R_repo'})
            self.assertEqual(json.loads((root / 'state').read_text())['pending_facts'][0]['merged_prs'], 0)
            with patch.object(daemon, 'Store', side_effect=AssertionError('no registration')):
                self.assertEqual(daemon.register_screened_repos(root,
                    [dict(project='org/repo', merged_prs=0, merged_prs_known=True)], (1,), {}, root / 'log'), (0, 0))

    def test_case_distinct_id_for_different_name_passes_search_and_registration(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            node = dict(repo_node(2), id='R_CASE', nameWithOwner='org/new-name')
            kept, _, _, _ = self.encounter(root, node, registered_ids={'R_case'},
                                          registered_names={'org/old-name': 'R_case'})
            self.assertEqual([r['repo_id'] for r in kept], ['R_CASE'])
            state = json.loads((root / 'state').read_text())
            self.assertEqual([r['repo_id'] for r in state['pending_registration']], ['R_CASE'])
            remaining = []
            with patch.object(daemon, 'Store', return_value=FakeStore([])), \
                    patch.object(daemon, 'register_rows', return_value=([101], {})) as register:
                self.assertEqual(daemon.register_screened_repos(root,
                    kept, (1,), {}, root / 'log', remaining_out=remaining,
                    registered_names={'org/old-name': 'R_case'}), (1, 0))
            self.assertEqual(register.call_args.args[1][0]['github_repo_id'], 'R_CASE')
            self.assertEqual(remaining, [])

    def test_case_distinct_id_passes_archive_screening_with_exact_id_exclusions(self):
        node = dict(repo_node(2), id='R_CASE', nameWithOwner='org/new-name')
        batch = [dict(project='org/new-name')]
        for exclusions, expected in (({('id', 'R_case'): ('org/old-name', 'excluded')}, 1),
                                     ({('id', 'R_CASE'): ('org/new-name', 'excluded')}, 0)):
            with self.subTest(exclusions=exclusions), TemporaryDirectory() as temp, \
                    patch.object(daemon, '_fetch_screen_chunk', return_value=(batch,
                        {'r0': 'org/new-name'}, {'r0': node}, 1, 0)):
                root = Path(temp)
                kept, _, _ = daemon.screen_batch(batch, root / 'screen', 0, 0, 0,
                    {'stop': False}, root / 'log', registered_ids={'R_case'},
                    registered_names={'org/old-name': 'R_case'}, excluded_sources=exclusions)
                self.assertEqual(len(kept), expected)

    def test_zero_then_positive_on_later_page_can_register_in_same_batch(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            page0 = dict(repositoryCount=1, nodes=[repo_node(0)],
                         pageInfo=dict(hasNextPage=True, endCursor='next'))
            page1 = dict(repositoryCount=1, nodes=[repo_node(5)], pageInfo=dict(hasNextPage=False))
            with patch.object(daemon, '_fetch_search_page', side_effect=[(page0, 1, 0), (page1, 2, 0)]):
                kept, _, _, _ = daemon.search_repos_batch(search_state([leaf()]), root / 'state',
                    root / 'screen', 10, 50, 1, set(), {'stop': False}, root / 'log')
            self.assertEqual([row['merged_prs'] for row in kept], [5])

    def test_archive_cached_tuple_still_consumes_queue_and_continues_independent_repo(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            bad = dict(repo_node(2), isPrivate=True)
            cache = {daemon._exclusion_key(daemon.evaluate_search_repo_node(bad)[1])}
            good = dict(repo_node(3), id='R_good', nameWithOwner='org/good')
            batch = [dict(project='org/repo'), dict(project='org/good')]
            processed = set()
            with patch.object(daemon, '_fetch_screen_chunk', return_value=(batch,
                    {'r0': 'org/repo', 'r1': 'org/good'}, {'r0': bad, 'r1': good}, 1, 0)):
                kept, rejected, count = daemon.screen_batch(batch, root / 'screen', 0, 50, 0,
                    {'stop': False}, root / 'log', exclusion_cache=cache, screened_inputs=processed)
            self.assertEqual((dict(rejected), count), ({}, 1))
            self.assertEqual([row['project'] for row in kept], ['org/good'])
            # These are the same processed-name removal and persistence used by main.
            remaining = [row for row in batch if row['project'].lower() not in processed]
            daemon.save_queue(root / 'queue', remaining)
            self.assertEqual(daemon.load_queue(root / 'queue'), [])
            self.assertEqual(len((root / 'screen').read_text().splitlines()), 1)


class DiscoveryTreeTests(unittest.TestCase):
    def test_observed_pair_is_bound_by_id_and_does_not_change_verified_identity(self):
        class DiscoveryStore(FakeStore):
            def set_repo_discovery_batch(self, records):
                self.discoveries = records
        identity = dict(commit_sha='c' * 40, tree_sha='d' * 40)
        source = dict(source_id=42, project='org/old', github_repo_id='R_repo',
                      repo_meta=json.dumps(dict(source_identity=identity, pr_inventory={'cursor': 'keep'})))
        store = DiscoveryStore([source])
        before = deepcopy(source)
        node = repo_node(2)
        node['defaultBranchRef']['target']['tree'] = dict(oid='b' * 40)
        record = daemon.evaluate_search_repo_node(node)[0]
        save_repo_volumes(store, [record], {'org/repo': source})
        self.assertEqual(store.discoveries, [dict(source_id=42, github_repo_id='R_repo',
                                                 commit_sha='a' * 40, tree_sha='b' * 40)])
        meta = json.loads(source['repo_meta'])
        self.assertEqual(meta['source_identity'], identity)
        self.assertEqual(meta['pr_inventory'], {'cursor': 'keep'})
        self.assertEqual(source['github_repo_id'], before['github_repo_id'])
        other = DiscoveryStore([dict(before, github_repo_id='R_other')])
        save_repo_volumes(other, [record], {'org/repo': other.sources[0]})
        self.assertFalse(hasattr(other, 'discoveries'))

    def test_batch_tree_write_uses_id_case_sensitive_match_and_only_discovery_path(self):
        class Writer:
            def __init__(self):
                self.calls = []
            def execute(self, sql, args):
                self.calls.append((sql, args))
        writer = Writer()
        records = [dict(source_id=i, github_repo_id=f'R_{i}', commit_sha='a' * 40, tree_sha='b' * 40)
                   for i in range(1, 2002)]
        self.assertEqual(Store.set_repo_discovery_batch(writer, records), 2001)
        self.assertEqual(len(writer.calls), 3)
        for sql, _ in writer.calls:
            self.assertIn('BINARY s.github_repo_id=BINARY f.github_repo_id', sql)
            self.assertIn("'$.discovery'", sql)
            self.assertNotIn('source_identity', sql)
            self.assertNotIn('ALTER', sql)


class ExplicitExclusionMiningTests(unittest.TestCase):
    encounter = RepositoryCacheTests.encounter
    def exclusions(self):
        return {('id', 'R_repo'): ('R_repo', 'confirmed_non_engineering'),
                ('name', 'org/repo'): ('R_repo', 'confirmed_non_engineering')}

    def test_registry_keeps_excluded_identity_but_removes_it_from_verified_target(self):
        class Registry:
            def __init__(self):
                self.calls = []
            def query(self, sql):
                self.calls.append(sql)
                return ([dict(project='org/repo', github_repo_id='R_repo', explicitly_excluded='true',
                              exclusion_reason='confirmed_non_engineering'),
                         dict(project='org/good', github_repo_id='R_good', explicitly_excluded='false')]
                        if 'data_source_registry' in sql else [])
            def close(self):
                pass
        registry, ids, names, excluded = Registry(), set(), {}, {}
        with patch.object(daemon, 'Store', return_value=registry):
            all_names, verified, total, _ = daemon.load_registered(registered_ids=ids,
                registered_names=names, excluded_sources=excluded)
        self.assertEqual((all_names, verified, total), ({'org/repo', 'org/good'}, {'org/good'}, 2))
        self.assertEqual(ids, {'R_repo', 'R_good'})
        self.assertEqual(daemon._registered_exclusion('org/renamed', 'R_repo', excluded),
                         'confirmed_non_engineering')
        self.assertIsNone(daemon._registered_exclusion('org/repo', 'R_new', excluded))
        self.assertEqual(len(registry.calls), 2)

    def test_excluded_renamed_id_has_no_new_pending_facts_registration_or_duplicate_log(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            node = dict(repo_node(100), nameWithOwner='org/renamed')
            for cache in (set(), None):
                current = daemon.load_screened(root / 'screen', identities=True) if cache is None else cache
                self.encounter(root, node, current, registered_ids={'R_repo'},
                    registered_names={'org/repo': 'R_repo'}, excluded_sources=self.exclusions())
                state = json.loads((root / 'state').read_text())
                self.assertEqual((state['pending_registration'], state['pending_facts']), ([], []))
            records = (root / 'screen').read_text().splitlines()
            self.assertEqual(len(records), 1)
            self.assertEqual(json.loads(records[0])['exclusion_reason'], 'confirmed_non_engineering')
            node.update(id='R_new', nameWithOwner='org/repo')
            self.encounter(root, node, registered_projects={'org/repo'}, registered_ids={'R_repo'},
                registered_names={'org/repo': 'R_repo'}, excluded_sources=self.exclusions())
            self.assertEqual(json.loads((root / 'screen').read_text().splitlines()[-1])['reason'],
                             'registered_name_identity_conflict')

    def test_archive_excluded_id_does_not_repeat_log_or_write_facts(self):
        with TemporaryDirectory() as temp:
            root, cache, facts, processed = Path(temp), set(), [], set()
            node = dict(repo_node(100), nameWithOwner='org/renamed')
            batch = [dict(project='org/renamed')]
            for _ in range(2):
                with patch.object(daemon, '_fetch_screen_chunk', return_value=(batch,
                        {'r0': 'org/renamed'}, {'r0': node}, 1, 0)):
                    kept, _, _ = daemon.screen_batch(batch, root / 'screen', 0, 0, 0, {'stop': False},
                        root / 'log', registered_ids={'R_repo'}, excluded_sources=self.exclusions(),
                        exclusion_cache=cache, facts_out=facts, screened_inputs=processed)
                    self.assertEqual(kept, [])
            self.assertEqual(facts, [])
            self.assertEqual(processed, {'org/renamed'})
            self.assertEqual(len((root / 'screen').read_text().splitlines()), 1)

    def test_old_pending_exclusion_is_consumed_once_without_store_registration(self):
        with TemporaryDirectory() as temp:
            root, remaining = Path(temp), []
            record = daemon.evaluate_search_repo_node(dict(repo_node(100), nameWithOwner='org/renamed'))[0]
            with patch.object(daemon, 'Store', side_effect=AssertionError('must not register')):
                self.assertEqual(daemon.register_screened_repos(root, [record], (1,), {}, root / 'log',
                    remaining_out=remaining, excluded_sources=self.exclusions()), (0, 0))
            self.assertEqual(remaining, [])
            self.assertEqual(json.loads((root / 'log').read_text())['exclusion_reason'],
                             'confirmed_non_engineering')

    def test_pending_fact_source_mapping_rereads_current_exclusion(self):
        source = dict(source_id=1, project='org/repo', github_repo_id='R_repo',
                      repo_meta=json.dumps(dict(source_identity=dict(excluded=True,
                          exclusion_reason='confirmed_non_engineering'))))
        store = FakeStore([source])
        record = daemon.evaluate_search_repo_node(repo_node(100))[0]
        sources = daemon._registered_sources_for_rows(store, [record])
        self.assertEqual(sources, {})
        save_repo_volumes(store, [record], sources)
        self.assertEqual(store.fact_calls, [])


@unittest.skipUnless(os.getenv('DATACOLLECT_MYSQL_TESTS') == '1' and
                     os.getenv('DATACOLLECT_DB_NAME') == 'datacollect_engine_test', 'Isolated MySQL only')
class DiscoveryTreeMySQLTests(unittest.TestCase):
    def setUp(self):
        self.admin = Store()
        self.addCleanup(self.admin.close)
        name = f'datacollect_discovery_test_{time_ns()}'
        self.admin.execute(f'CREATE DATABASE {name} CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci')
        self.addCleanup(self.admin.execute, f'DROP DATABASE {name}')
        self.enterContext(patch.dict(os.environ, DATACOLLECT_DB_NAME=name, DATACOLLECT_GROUPED='0'))
        self.db = Store()
        self.addCleanup(self.db.close)
        self.db.init()
        row = dict(daemon.candidate('org/original', 'a' * 40), github_repo_id='R_Case')
        self.item = self.db.register(row)
        self.source = self.db.items([self.item])[0]['source_id']

    def test_actual_discovery_refresh_preserves_verified_origin_and_candidate(self):
        identity = dict(commit_sha='c' * 40, tree_sha='d' * 40,
                        root_commit_sha='e' * 40, verified=True)
        self.db.set_source_identity(self.source, github_repo_id='R_Case', source_identity=identity)
        self.db._meta_set(self.source, 'pr_inventory', dict(cursor='unchanged'))
        before = self.db.query('SELECT repo_meta FROM data_source_registry WHERE source_id=%s', (self.source,))[0]
        verified_before = json.loads(before['repo_meta'])['source_identity']
        candidate_before = self.db.query('SELECT * FROM data_candidate')
        with TemporaryDirectory() as temp:
            root = Path(temp)
            for commit, tree in [('a' * 40, 'b' * 40), ('f' * 40, '1' * 40)]:
                node = dict(repo_node(12), id='R_Case', nameWithOwner='org/renamed')
                node['defaultBranchRef'] = dict(target=dict(oid=commit, tree=dict(oid=tree)))
                with patch.object(daemon, '_fetch_search_page', return_value=(dict(repositoryCount=1,
                        nodes=[node], pageInfo=dict(hasNextPage=False)), 1, 0)):
                    state = search_state([leaf()])
                    daemon.search_repos_batch(state, root / 'state', root / 'screen', 10, 50, 1,
                        set(), {'stop': False}, root / 'log', registered_ids={'R_Case'},
                        registered_projects={'org/original'}, registered_names={'org/original': 'R_Case'})
                facts = state['pending_facts']
                self.assertEqual(state['pending_registration'], [])
                save_repo_volumes(self.db, facts, daemon._registered_sources_for_rows(self.db, facts))
                stored = json.loads(self.db.query('SELECT repo_meta FROM data_source_registry '
                                    'WHERE source_id=%s', (self.source,))[0]['repo_meta'])
                self.assertEqual(stored['discovery'], dict(commit_sha=commit, tree_sha=tree))
                self.assertEqual(stored['source_identity'], verified_before)
                self.assertEqual(stored['pr_inventory'], dict(cursor='unchanged'))
                self.assertEqual(self.db.query('SELECT * FROM data_candidate'), candidate_before)

    def test_actual_batch_id_comparison_is_case_sensitive(self):
        record = dict(source_id=self.source, github_repo_id='R_case',
                      commit_sha='a' * 40, tree_sha='b' * 40)
        self.db.set_repo_discovery_batch([record])
        stored = self.db.query('SELECT repo_meta FROM data_source_registry WHERE source_id=%s', (self.source,))[0]
        self.assertNotIn('discovery', json.loads(stored['repo_meta'] or '{}'))
        record['github_repo_id'] = 'R_Case'
        self.db.set_repo_discovery_batch([record])
        stored = self.db.query('SELECT repo_meta FROM data_source_registry WHERE source_id=%s', (self.source,))[0]
        self.assertEqual(json.loads(stored['repo_meta'])['discovery']['tree_sha'], 'b' * 40)

    def test_actual_excluded_id_stays_out_of_known_refresh_and_old_pending(self):
        evidence = dict(commit_sha='c' * 40, tree_sha='d' * 40, excluded=True,
                        exclusion_reason='confirmed_non_engineering')
        self.db._meta_set(self.source, 'source_identity', evidence)
        before = self.db.query('SELECT * FROM data_candidate')
        ids, names, exclusions = set(), {}, {}
        all_names, verified, _, _ = daemon.load_registered(registered_ids=ids,
            registered_names=names, excluded_sources=exclusions)
        self.assertIn('org/original', all_names)
        self.assertNotIn('org/original', verified)
        node = dict(repo_node(100), id='R_Case', nameWithOwner='org/renamed')
        node['defaultBranchRef']['target']['tree'] = dict(oid='b' * 40)
        record = daemon.evaluate_search_repo_node(node)[0]
        with TemporaryDirectory() as temp:
            root = Path(temp)
            with patch.object(daemon, '_fetch_search_page', return_value=(dict(repositoryCount=1,
                    nodes=[node], pageInfo=dict(hasNextPage=False)), 1, 0)):
                state = search_state([leaf()])
                daemon.search_repos_batch(state, root / 'state', root / 'screen', 10, 50, 1,
                    set(), {'stop': False}, root / 'log', registered_ids=ids,
                    registered_projects=all_names, registered_names=names, excluded_sources=exclusions)
            self.assertEqual((state['pending_facts'], state['pending_registration']), ([], []))
            remaining = []
            self.assertEqual(daemon.register_screened_repos(root, [record], (1,), {}, root / 'log',
                remaining_out=remaining, registered_names=names, excluded_sources=exclusions), (0, 0))
            self.assertEqual(remaining, [])
        sources = daemon._registered_sources_for_rows(self.db, [record])
        self.assertEqual(sources, {})
        save_repo_volumes(self.db, [record], sources)
        meta = json.loads(self.db.query('SELECT repo_meta FROM data_source_registry WHERE source_id=%s',
                                       (self.source,))[0]['repo_meta'])
        self.assertEqual(meta['source_identity'], evidence)
        self.assertNotIn('discovery', meta)
        self.assertNotIn('stars', meta)
        self.assertEqual(self.db.query('SELECT * FROM data_candidate'), before)


if __name__ == '__main__':
    unittest.main()
