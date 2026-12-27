"""Retain exact, evidenced exclusions after removing wrong historical aliases."""
import csv
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from time import time_ns
import unittest
from unittest.mock import Mock, patch

from datacollect import repo_origin
from datacollect.github_native import FIELDS, RefillUnavailable, candidate
from datacollect.pipeline import register_manifest
from datacollect.store import Store
from scripts import mining_daemon as daemon
from tests.test_mining_search_coverage import leaf, search_state
from tests.test_repo_only_mining import repo_node


REASON = 'repository_identity_mismatch'


def conflict():
    return dict(source_id=7, github_repo_id='R_Case',
        repo_meta={'source_identity': {'excluded': True, 'exclusion_reason': REASON}},
        boundary_note={'inventory': {'repository': {'id': 'R_case', 'nameWithOwner': 'org/original'}}},
        url='https://github.com/org/original/tree/' + 'a' * 40)


class EvidenceStore:
    def __init__(self, rows=None, database='fixture', server='server'):
        self.rows = [conflict()] if rows is None else rows
        self.database, self.server, self.calls = database, server, []

    def query(self, sql, args=()):
        self.calls.append((sql, args))
        if sql == 'SELECT @@server_uuid AS server':
            return [{'server': self.server}]
        if 's.source_id IN %s' in sql:
            return [row for row in self.rows if row['source_id'] in args[0]]
        if "'repository_identity_mismatch'" in sql:
            return self.rows
        raise AssertionError(sql)


class IdentityExclusionEvidenceTests(unittest.TestCase):
    def setUp(self):
        repo_origin.clear_identity_exclusions()
        self.addCleanup(repo_origin.clear_identity_exclusions)

    def test_only_confirmed_pair_is_excluded_and_names_come_from_fixed_candidate(self):
        rows = repo_origin.identity_exclusions(EvidenceStore())
        self.assertEqual(set(rows), {('id', 'R_Case'), ('id', 'R_case'), ('name', 'org/original')})
        for repo_id in ('R_Case', 'R_case'):
            self.assertEqual(daemon._registered_exclusion('org/renamed', repo_id, rows), REASON)
        self.assertEqual(daemon._registered_exclusion('ORG/ORIGINAL', None, rows), REASON)
        for repo_id in ('R_CASE', 'R_third'):
            self.assertIsNone(daemon._registered_exclusion('org/original', repo_id, rows))
        self.assertIsNone(daemon._registered_exclusion('org/unknown', None, rows))

    def test_missing_or_unrelated_evidence_does_not_expand_exclusion(self):
        for field, value in (('boundary_note', {}), ('url', 'https://github.com/org/original'),
                             ('github_repo_id', 'R_different'),
                             ('repo_meta', {'source_identity': {'excluded': False, 'exclusion_reason': REASON}}),
                             ('repo_meta', {'source_identity': {'excluded': True, 'exclusion_reason': 'other'}})):
            with self.subTest(field=field, value=value):
                row = dict(conflict(), **{field: value})
                self.assertEqual(repo_origin._identity_exclusion_keys([row]), {})

    def test_json_fields_and_original_manifest_url_without_inventory_name(self):
        row = conflict()
        row['boundary_note']['inventory']['repository'].pop('nameWithOwner')
        for key in ('repo_meta', 'boundary_note'):
            row[key] = json.dumps(row[key])
        rows = repo_origin.identity_exclusions(EvidenceStore([row]))
        self.assertIn(('name', 'org/original'), rows)

    def test_new_connections_share_one_scan_and_matches_reread_only_affected_source(self):
        first, second = EvidenceStore(), EvidenceStore()
        repo_origin.identity_exclusions(first)
        repo_origin.identity_exclusions(second)
        self.assertEqual(len(first.calls), 2)
        self.assertEqual(len(second.calls), 1)
        repo_origin.identity_exclusions(second, [('id', 'R_case')])
        self.assertEqual(second.calls[-1][1], ((7,),))
        self.assertIn('s.source_id IN %s', second.calls[-1][0])
        second.rows[0]['repo_meta']['source_identity']['excluded'] = False
        self.assertEqual(repo_origin.identity_exclusions(second, [('id', 'R_case')]), {})

    def test_database_and_server_boundaries_never_reuse_another_ledger(self):
        repo_origin.identity_exclusions(EvidenceStore())
        self.assertEqual(repo_origin.identity_exclusions(EvidenceStore([], database='other')), {})
        self.assertTrue(repo_origin.identity_exclusions(EvidenceStore()))
        self.assertEqual(repo_origin.identity_exclusions(EvidenceStore([], server='other-server')), {})

    def test_concurrent_reader_keeps_full_cached_mapping_during_matched_refresh(self):
        evidence = EvidenceStore()
        repo_origin.identity_exclusions(evidence)
        query = evidence.query

        def refresh(sql, args=()):
            if 's.source_id IN %s' in sql:
                concurrent = repo_origin.identity_exclusions(EvidenceStore())
                self.assertIn(('id', 'R_case'), concurrent)
                self.assertIn(('name', 'org/original'), concurrent)
            return query(sql, args)

        evidence.query = refresh
        self.assertIn(('id', 'R_case'), repo_origin.identity_exclusions(evidence, [('id', 'R_case')]))

    def test_source_resolution_rejects_before_writes_for_repo_pr_rename_and_no_id_original(self):
        db = Store.__new__(Store)
        evidence = EvidenceStore()
        db.database, db.query = evidence.database, evidence.query
        db.execute = Mock(side_effect=AssertionError('must not write'))
        for project, repo_id, number in (('org/renamed', 'R_case', None),
                                         ('org/renamed', 'R_case', 12),
                                         ('org/renamed', 'R_Case', 13),
                                         ('org/original', None, None)):
            row = candidate(project, 'a' * 40, number)
            if repo_id:
                row['github_repo_id'] = repo_id
            with self.subTest(project=project, repo_id=repo_id, number=number):
                with self.assertRaisesRegex(RefillUnavailable, 'source_excluded'):
                    db._resolve_sources([row], (1,))
        db.execute.assert_not_called()

    def test_inventory_id_is_checked_when_top_level_id_is_missing(self):
        db = Store.__new__(Store)
        evidence = EvidenceStore()
        db.database, db.query = evidence.database, evidence.query
        row = candidate('org/renamed', 'a' * 40)
        row['_repo_inventory'] = {'repository': {'id': 'R_case'}}
        with self.assertRaisesRegex(RefillUnavailable, 'source_excluded'):
            db._resolve_sources([row], (1,))

    def test_third_explicit_id_and_unknown_name_without_id_retain_existing_resolution(self):
        for project, repo_id in (('org/original', 'R_CASE'), ('org/unknown', None)):
            with self.subTest(project=project, repo_id=repo_id):
                db, evidence = Store.__new__(Store), EvidenceStore()
                db.database = evidence.database
                query = evidence.query

                def current(sql, args=()):
                    if 'WHERE channel=%s AND project=%s' in sql:
                        return [dict(source_id=31, github_repo_id=repo_id)]
                    return query(sql, args)

                db.query = current
                row = candidate(project, 'a' * 40)
                if repo_id:
                    row['github_repo_id'] = repo_id
                self.assertEqual(db._resolve_sources([row], (1,)), {('GitHub', project): 31})

    def test_load_registered_enriches_existing_search_archive_and_pending_exclusions(self):
        class Registry(EvidenceStore):
            def query(self, sql, args=()):
                if 'AS explicitly_excluded' in sql:
                    return [dict(project='org/main', github_repo_id='R_Case',
                                 explicitly_excluded='true', exclusion_reason=REASON)]
                if 'COUNT(*)' in sql:
                    return []
                return super().query(sql, args)

            def close(self):
                pass
        exclusions = {}
        with patch.object(daemon, 'Store', return_value=Registry()):
            daemon.load_registered(excluded_sources=exclusions)
        self.assertEqual(daemon._registered_exclusion('org/renamed', 'R_case', exclusions), REASON)
        self.assertEqual(daemon._registered_exclusion('org/main', None, exclusions), REASON)
        with TemporaryDirectory() as temp:
            log = Path(temp) / 'log'
            with patch.object(daemon, 'Store', side_effect=AssertionError('must not register')):
                self.assertEqual(daemon.register_screened_repos(Path(temp), [dict(project='org/renamed',
                    github_repo_id='R_case')], (1,), {}, log, excluded_sources=exclusions), (0, 0))
            self.assertEqual(json.loads(log.read_text())['exclusion_reason'], REASON)

    def test_search_and_archive_counterpart_never_enters_pending_registration_or_facts(self):
        exclusions = repo_origin.identity_exclusions(EvidenceStore())
        node = dict(repo_node(100), id='R_case', nameWithOwner='org/renamed')
        with TemporaryDirectory() as temp:
            root, facts = Path(temp), []
            with patch.object(daemon, '_fetch_search_page', return_value=(dict(repositoryCount=1,
                    nodes=[node], pageInfo=dict(hasNextPage=False)), 1, 0)):
                kept, _, _, _ = daemon.search_repos_batch(search_state([leaf()]), root / 'state',
                    root / 'search', 10, 50, 1, set(), {'stop': False}, root / 'log',
                    excluded_sources=exclusions)
            self.assertEqual(kept, [])
            state = json.loads((root / 'state').read_text())
            self.assertEqual((state['pending_registration'], state['pending_facts']), ([], []))
            self.assertEqual(json.loads((root / 'search').read_text())['exclusion_reason'], REASON)
            batch = [{'project': 'org/renamed'}]
            with patch.object(daemon, '_fetch_screen_chunk', return_value=(batch,
                    {'r0': 'org/renamed'}, {'r0': node}, 1, 0)):
                kept, _, _ = daemon.screen_batch(batch, root / 'archive', 0, 0, 0,
                    {'stop': False}, root / 'log', excluded_sources=exclusions, facts_out=facts)
            self.assertEqual((kept, facts), ([], []))
            self.assertEqual(json.loads((root / 'archive').read_text())['exclusion_reason'], REASON)


@unittest.skipUnless(os.getenv('DATACOLLECT_MYSQL_TESTS') == '1' and
                     os.getenv('DATACOLLECT_DB_NAME') == 'datacollect_engine_test', 'Isolated MySQL only')
class IdentityExclusionMigrationTests(unittest.TestCase):
    def setUp(self):
        admin = Store()
        self.addCleanup(admin.close)
        name = f'datacollect_identity_exclusion_test_{time_ns()}'
        admin.execute(f'CREATE DATABASE {name} CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci')
        self.addCleanup(admin.execute, f'DROP DATABASE {name}')
        self.enterContext(patch.dict(os.environ, DATACOLLECT_DB_NAME=name, DATACOLLECT_GROUPED='0'))
        self.db = Store()
        self.addCleanup(self.db.close)
        self.db.init()
        row = dict(candidate('org/main', 'a' * 40), github_repo_id='R_Case')
        row['_repo_inventory'] = conflict()['boundary_note']['inventory']
        self.item = self.db.register(row)
        self.source = self.db.items([self.item])[0]['source_id']
        self.db._meta_set(self.source, 'source_identity', conflict()['repo_meta']['source_identity'])
        self.db._meta_set(self.source, 'pr_inventory', {'cursor': 'keep-original-cursor'})
        self.before = self.db.query('SELECT * FROM data_candidate')
        self.meta = self.db.query('SELECT repo_meta FROM data_source_registry')[0]['repo_meta']

    def test_exact_pair_cannot_reenter_under_any_name_or_lane_and_state_stays_intact(self):
        for number in (None, 17):
            for repo_id in ('R_Case', 'R_case'):
                for project in ('org/original', 'org/renamed'):
                    with self.subTest(number=number, repo_id=repo_id, project=project):
                        with self.assertRaisesRegex(RefillUnavailable, 'source_excluded'):
                            self.db.register(dict(candidate(project, 'b' * 40, number), github_repo_id=repo_id))
        with self.assertRaisesRegex(RefillUnavailable, 'source_excluded'):
            self.db.register(candidate('org/original', 'a' * 40))
        self.assertEqual(self.db.query('SELECT * FROM data_candidate'), self.before)
        self.assertEqual(self.db.query('SELECT repo_meta FROM data_source_registry')[0]['repo_meta'], self.meta)

    def test_unproven_third_case_variant_is_an_independent_identity(self):
        row = dict(candidate('org/original', 'b' * 40), github_repo_id='R_CASE')
        self.assertNotEqual(self.db.register(row), self.item)
        self.assertEqual(self.db.query('SELECT github_repo_id FROM data_source_registry ORDER BY source_id'),
                         [{'github_repo_id': 'R_Case'}, {'github_repo_id': 'R_CASE'}])

    def test_original_manifest_without_id_cannot_recreate_removed_alias(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'original.csv'
            with path.open('w', newline='') as stream:
                writer = csv.DictWriter(stream, FIELDS)
                writer.writeheader()
                row = candidate('org/original', 'a' * 40)
                writer.writerow({key: row.get(key) for key in FIELDS})
            ids, errors = register_manifest(self.db, path)
        self.assertEqual(ids, [])
        self.assertEqual(len(errors), 1)
        self.assertIn('source_excluded', errors[0]['reason'])
        self.assertEqual(self.db.query('SELECT * FROM data_candidate'), self.before)


if __name__ == '__main__':
    unittest.main()
