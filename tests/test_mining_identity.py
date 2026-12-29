"""Exact GitHub identity checks on an isolated MySQL schema, without network."""
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from time import time, time_ns
import unittest
from unittest.mock import Mock, patch

from datacollect import github_native as gh
from datacollect.github_native import RefillUnavailable, candidate
from datacollect.store import Store
from scripts import mining_daemon as daemon


@unittest.skipUnless(os.getenv('DATACOLLECT_MYSQL_TESTS') == '1' and
                     os.getenv('DATACOLLECT_DB_NAME') == 'datacollect_engine_test', 'Isolated MySQL only')
class MiningIdentityTests(unittest.TestCase):
    def setUp(self):
        self.admin = Store()
        self.addCleanup(self.admin.close)
        name = f'datacollect_identity_test_{time_ns()}'
        self.admin.execute(f'CREATE DATABASE {name} CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci')
        self.addCleanup(self.admin.execute, f'DROP DATABASE {name}')
        self.enterContext(patch.dict(os.environ, DATACOLLECT_DB_NAME=name, DATACOLLECT_GROUPED='0'))
        self.db = Store()
        self.addCleanup(self.db.close)
        self.db.init()
        self.original = self.row('org/original', 'R_kgDOCase')
        self.item = self.db.register(self.original)
        self.source = self.db.items([self.item])[0]['source_id']

    def row(self, project, repo, number=None):
        return dict(candidate(project, 'a' * 40, number), github_repo_id=repo)

    def assert_original_only(self):
        sources = self.db.query('SELECT project,github_repo_id,repo_meta FROM data_source_registry')
        self.assertEqual(len(sources), 1)
        self.assertEqual(sources[0]['github_repo_id'], 'R_kgDOCase')
        self.assertFalse(json.loads(sources[0]['repo_meta'] or '{}').get('aliases'))
        self.assertEqual(self.db.query('SELECT item_id FROM data_candidate'), [{'item_id': self.item}])

    def test_case_collation_collision_cannot_create_alias_or_candidate(self):
        self.legacy_case_insensitive_id()
        collation = self.db.query("SELECT COLLATION_NAME FROM information_schema.COLUMNS WHERE "
            "TABLE_SCHEMA=DATABASE() AND TABLE_NAME='data_source_registry' AND COLUMN_NAME='github_repo_id'")[0]
        self.assertEqual(collation['COLLATION_NAME'], 'utf8mb4_0900_ai_ci')
        with self.assertRaisesRegex(RefillUnavailable, 'different source identity'):
            self.db.register(self.row('org/other', 'R_kgDOcase'))
        self.assert_original_only()
        # An unrelated repository still registers normally after the single failure.
        self.assertNotEqual(self.db.register(self.row('org/independent', 'R_independent')), self.item)

    def legacy_case_insensitive_id(self):
        # Only this disposable fixture is changed; init must leave an old schema alone.
        self.db.execute('ALTER TABLE data_source_registry MODIFY github_repo_id '
                        'VARCHAR(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci NULL')
        self.db.init()

    def test_new_schema_keeps_ids_that_differ_only_by_case_distinct(self):
        collation = self.db.query("SELECT COLLATION_NAME FROM information_schema.COLUMNS WHERE "
            "TABLE_SCHEMA=DATABASE() AND TABLE_NAME='data_source_registry' AND COLUMN_NAME='github_repo_id'")[0]
        self.assertEqual(collation['COLLATION_NAME'], 'utf8mb4_bin')
        other = self.row('org/other', 'R_kgDOcase')
        other['url'] = other['url'].replace('a' * 40, 'b' * 40)
        item = self.db.register(other)
        self.assertNotEqual(item, self.item)
        self.assertEqual(self.db.lookup(other), item)
        self.assertEqual(self.db.lookup(self.original), self.item)
        self.assertEqual(self.db.query('SELECT COUNT(*) AS n FROM data_source_registry')[0]['n'], 2)

    def test_same_id_rename_keeps_source_and_registered_object(self):
        renamed = self.row('org/renamed', 'R_kgDOCase')
        self.assertEqual(self.db.register(renamed), self.item)
        self.assertEqual(self.db.lookup(renamed), self.item)
        self.assertEqual(self.db.query('SELECT COUNT(*) AS n FROM data_source_registry')[0]['n'], 1)
        meta = self.db.query('SELECT repo_meta FROM data_source_registry')[0]['repo_meta']
        self.assertIn('org/renamed', json.loads(meta)['aliases'])

    def test_same_name_new_identity_is_rejected(self):
        with self.assertRaises(RefillUnavailable):
            self.db.register(self.row('org/original', 'R_rebuilt'))
        self.assert_original_only()

    def test_registered_batch_lowercases_names_and_keeps_platform_ids_exact(self):
        found = daemon._registered_sources_for_rows(self.db, [dict(project='Org/Original')])
        self.assertEqual(found['org/original']['source_id'], self.source)
        for repo_id in ('R_kgDOcase', 'R_other'):
            self.assertEqual(daemon._registered_sources_for_rows(self.db, [
                dict(project='Org/Original', github_repo_id=repo_id)]), {})
        alias = daemon._registered_sources_for_rows(self.db, [
            dict(project='Org/New-Name', github_repo_id='R_kgDOCase')])
        self.assertEqual(alias['org/new-name']['source_id'], self.source)
        self.db._meta_set(self.source, 'source_identity', {'excluded': True})
        self.assertEqual(daemon._registered_sources_for_rows(self.db, [
            dict(project='Org/Original', github_repo_id='R_kgDOCase')]), {})

    def race_register(self, row):
        query = self.db.query
        calls = 0

        def miss_before_insert(sql, args=()):
            nonlocal calls
            if 'SELECT source_id,github_repo_id FROM data_source_registry' in sql and calls < 2:
                calls += 1
                return []
            return query(sql, args)

        with patch.object(self.db, 'query', side_effect=miss_before_insert):
            return self.db.register(row)

    def test_duplicate_key_id_fallback_rechecks_case_sensitive_identity(self):
        self.legacy_case_insensitive_id()
        with self.assertRaisesRegex(RefillUnavailable, 'different source identity'):
            self.race_register(self.row('org/racing', 'R_kgDOcase'))
        self.assert_original_only()

    def test_duplicate_key_project_fallback_rechecks_identity(self):
        with self.assertRaisesRegex(RefillUnavailable, 'different GitHub identity'):
            self.race_register(self.row('org/original', 'R_rebuilt'))
        self.assert_original_only()

    def test_duplicate_key_same_identity_rename_remains_valid(self):
        self.assertEqual(self.race_register(self.row('org/racing', 'R_kgDOCase')), self.item)
        self.assertEqual(self.db.lookup(self.row('org/racing', 'R_kgDOCase')), self.item)

    def test_page_does_not_silently_choose_first_conflicting_identity(self):
        with self.assertRaisesRegex(RefillUnavailable, 'conflicting GitHub identities'):
            self.db.register_group([self.row('org/page', 'R_first', 1), self.row('org/page', 'R_second', 2)])
        self.assert_original_only()

    def test_lookup_checks_name_id_fallback_and_historical_alias(self):
        self.legacy_case_insensitive_id()
        self.db._alias_add(self.source, 'org/historical-wrong-alias')
        for project in ('org/original', 'org/not-known', 'org/historical-wrong-alias'):
            with self.subTest(project=project), self.assertRaises(RefillUnavailable):
                self.db.lookup(self.row(project, 'R_kgDOcase'))
        self.assertEqual(self.db.lookup(self.original), self.item)

    def test_alias_lookup_without_platform_evidence_is_unresolved(self):
        self.db._alias_add(self.source, 'org/historical-wrong-alias')
        with self.assertRaisesRegex(RefillUnavailable, 'requires a verified'):
            self.db.lookup(candidate('org/historical-wrong-alias', 'a' * 40))
        self.assertEqual(self.db.lookup(self.row('org/historical-wrong-alias', 'R_kgDOCase')), self.item)

    def test_lookup_missing_names_and_missing_native_object_stay_unregistered(self):
        self.db._alias_add(self.source, 'org/renamed')
        for project, repo in (('org/unknown', 'R_missing'),
                              ('org/original', None), ('org/original', 'R_kgDOCase'),
                              ('org/renamed', 'R_kgDOCase')):
            row = candidate(project, 'b' * 40, number=77)
            if repo is not None:
                row['github_repo_id'] = repo
            with self.subTest(project=project, repo=repo), self.assertRaisesRegex(ValueError, 'Object not registered'):
                self.db.lookup(row)
        with self.assertRaisesRegex(RefillUnavailable, 'requires a verified'):
            self.db.lookup(candidate('org/unknown', 'a' * 40))
        # A forged immutable ID never authorizes the canonical object.
        for repo in ('R_forged', 'R_kgDOcase'):
            with self.subTest(repo=repo), self.assertRaises(RefillUnavailable):
                self.db.lookup(self.row('org/original', repo))
        self.assertEqual(self.db.lookup(self.row('org/renamed', 'R_kgDOCase')), self.item)

    def test_known_same_identity_registration_does_not_recheck_database(self):
        with patch.object(self.db, 'set_source_identity', wraps=self.db.set_source_identity) as update:
            self.assertEqual(self.db.register(self.original), self.item)
            update.assert_not_called()

    def test_set_source_identity_does_not_write_root_or_evidence_on_mismatch(self):
        with self.assertRaises(RefillUnavailable):
            self.db.set_source_identity(self.source, github_repo_id='R_kgDOcase',
                root_commit_sha='b' * 40, source_identity={'commit_sha': 'c' * 40})
        row = self.db.query('SELECT github_repo_id,root_commit_sha,repo_meta FROM data_source_registry')[0]
        self.assertEqual(row['github_repo_id'], 'R_kgDOCase')
        self.assertIsNone(row['root_commit_sha'])
        self.assertNotIn('source_identity', json.loads(row['repo_meta'] or '{}'))
        self.db.set_source_identity(self.source, github_repo_id='R_kgDOCase')
        self.db.set_source_identity(self.source, github_repo_id='R_kgDOCase')

    def test_historical_repo_candidate_has_source_id_for_inventory_validation(self):
        row = self.db.items([self.item])[0]
        self.assertEqual(row['_registry_github_repo_id'], 'R_kgDOCase')
        row['boundary_note'] = json.dumps({'inventory': {'checked_at': time(),
            'repository': {'id': 'R_kgDOcase', 'nameWithOwner': 'org/original',
                           'defaultBranchRef': {'target': {'oid': 'a' * 40}}}}})
        with patch.object(gh, '_repository') as request:
            with self.assertRaisesRegex(ValueError, 'registered source identity'):
                gh._repo_source(row)
            request.assert_not_called()

    def test_fresh_repository_response_checks_registry_identity(self):
        row = self.db.items([self.item])[0]
        with patch.object(gh, '_repository', return_value={'id': 'R_kgDOcase'}):
            with self.assertRaisesRegex(ValueError, 'registered source identity'):
                gh._repo_source(row)

    def test_pr_response_identity_is_checked_before_reading_git(self):
        item = self.db.register(self.row('org/original', 'R_kgDOCase', 1))
        row = self.db.claim([item], 'identity-fixture')
        row['_detail'] = ({'id': 'R_kgDOcase'}, {'number': 1})
        git = Mock(fetches=0)
        with patch('datacollect.git_material.GitObjects', return_value=git), \
                patch.object(self.db, 'record_traffic'):
            with self.assertRaisesRegex(ValueError, 'registered source identity'):
                gh.collect(self.db, row)
        git.read.assert_not_called()

    def test_same_id_saved_inventory_still_uses_normal_cached_path(self):
        row = self.db.items([self.item])[0]
        repository = {'id': 'R_kgDOCase', 'nameWithOwner': 'org/original', 'isPrivate': False,
            'isFork': False, 'isMirror': False, 'defaultBranchRef': {'target': {'oid': 'a' * 40}}}
        row['boundary_note'] = json.dumps({'inventory': {'checked_at': time(), 'repository': repository}})
        with patch.object(gh, '_repository') as request:
            self.assertEqual(gh._repo_source(row)[0]['id'], 'R_kgDOCase')
            request.assert_not_called()

    def collect_with_unknown_root(self, shallow):
        from datacollect.git_material import GitObjects
        with TemporaryDirectory() as work:
            git = GitObjects(Path(work), 'org/original')
            git.root.mkdir(parents=True, exist_ok=True)
            git.git('init', '--bare')
            tree = git.git('mktree', data=b'').decode().strip()

            def commit(message, parents=()):
                header = 'tree ' + tree + '\n' + ''.join('parent ' + parent + '\n' for parent in parents)
                raw = (header + 'author Fixture <fixture@example.invalid> 1 +0000\n'
                    'committer Fixture <fixture@example.invalid> 1 +0000\n\n' + message + '\n').encode()
                return git.git('hash-object', '-t', 'commit', '-w', '--stdin', data=raw).decode().strip()

            first = commit('first root')
            head = commit('shallow head', [first]) if shallow else commit('merge roots', [first, commit('second root')])
            if shallow:
                (git.root / 'shallow').write_text(head + '\n')
            self.assertIsNone(git.root_commit(head))
            identity = git.source_identity(head)
            self.assertEqual(identity, dict(commit_sha=head, tree_sha=tree, root_commit_sha=None))
            row = self.db.claim([self.item], 'identity-fixture')
            row['url'] = 'https://github.com/org/original/tree/' + head
            repository = dict(id='R_kgDOCase', nameWithOwner='org/original', isPrivate=False,
                isFork=False, isMirror=False, description='fixture', repositoryTopics={'nodes': []},
                defaultBranchRef={'target': {'oid': head}})
            row['boundary_note'] = json.dumps({'inventory': {'checked_at': time(), 'repository': repository}})

            def material(git, source):
                source.update(files=[{'path': 'src/runtime.py', 'text': 'def run(): return 1\n'}],
                    licenses=[{'path': 'LICENSE', 'text': 'fixture license'}], first_date_basis='fixture')
                return Mock()

            with patch.dict(os.environ, DATACOLLECT_GROUPED='1', DATACOLLECT_REPO_TRANSPORT='git'), \
                    patch('datacollect.git_material.GitObjects', return_value=git), \
                    patch('datacollect.repo_stream.read_git_repo', side_effect=material), \
                    patch.object(gh, '_repository') as discovery, \
                    patch.object(self.db, 'record_traffic'), \
                    patch.object(self.db, 'elect_source_origin', wraps=self.db.elect_source_origin) as election:
                raw, _, proof = gh.collect(self.db, row)
                discovery.assert_not_called()
                election.assert_called_once_with(self.source)
            saved = self.db.query('SELECT root_commit_sha,repo_meta,origin_commit_sha,origin_tree_sha '
                'FROM data_source_registry WHERE source_id=%s', (self.source,))[0]
            self.assertIsNone(saved['root_commit_sha'])
            self.assertEqual(json.loads(saved['repo_meta'])['source_identity'], identity)
            self.assertEqual(saved['origin_commit_sha'], head)
            self.assertEqual(saved['origin_tree_sha'], tree)
            self.assertEqual(json.loads(raw)['source_identity'], identity)
            self.assertEqual(proof['source_identity'], identity)

    def test_shallow_repository_retains_identity_and_triggers_commit_election(self):
        self.collect_with_unknown_root(shallow=True)

    def test_multiple_root_repository_retains_identity_and_triggers_commit_election(self):
        self.collect_with_unknown_root(shallow=False)


if __name__ == '__main__':
    unittest.main()
