"""Repo budget deferrals never spend an attempt before retrieval starts."""
import json
import os
import re
import time
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from datacollect.github_native import candidate
from datacollect.store import Store, TaskOwnershipError
from tests.assembly_fixtures import independent_commit
from datacollect.throughput import project_yield, star_coverage
from datacollect.supply_report import supply_report
from datacollect.git_material import RepoCostDeferred


class RepoCostTrafficTests(unittest.TestCase):
    def test_actual_cost_stop_is_deferred_traffic_not_a_failed_download(self):
        with TemporaryDirectory() as directory:
            from pathlib import Path
            store = Store.__new__(Store)
            store.work = Path(directory)
            try:
                raise RepoCostDeferred('actual transfer budget reached', budget_limit=100)
            except RepoCostDeferred:
                store.record_traffic(dict(item_id=1, attempts=1, kind='repo'), 1, 101,
                                     usage=dict(graphql_cost=0, graphql_requests=0, graphql_unknown=0))
            usage = json.loads((store.work / 'logs' / 'traffic.jsonl').read_text())['usage']
            self.assertEqual(usage['status'], 'deferred')
            self.assertEqual(usage['error_type'], 'RepoCostDeferred')


@unittest.skipUnless(os.getenv('DATACOLLECT_MYSQL_TESTS') == '1' and
                     os.getenv('DATACOLLECT_DB_NAME') == 'datacollect_engine_test',
                     'Requires explicitly isolated MySQL')
class RepoCostSqlTests(unittest.TestCase):
    def setUp(self):
        self.admin = Store()
        self.addCleanup(self.admin.close)
        database = f'datacollect_repo_cost_{os.getpid()}_{time.time_ns()}'
        self.admin.execute(f'CREATE DATABASE `{database}` CHARACTER SET utf8mb4')
        self.addCleanup(self.admin.execute, f'DROP DATABASE `{database}`')
        root = self.enterContext(TemporaryDirectory())
        self.enterContext(patch.dict(os.environ, DATACOLLECT_DB_NAME=database,
            DATACOLLECT_WORK_ROOT=root, DATACOLLECT_COLLECT_KIND='repo',
            DATACOLLECT_REPO_MAX_DISK_KB='20', DATACOLLECT_REPO_FETCH_MAX_BYTES='100'))
        self.db = Store()
        self.addCleanup(self.db.close)
        self.db.init()

    def repo(self, name='fixture/repo', disk=21):
        item = self.db.register(candidate(name, independent_commit(name)))
        source = self.db.items([item])[0]['source_id']
        if disk is not None:
            self.db.set_repo_facts(source, disk_kb=disk)
        return item, source

    def test_estimate_never_claims_repeats_or_consumes_prior_failure_evidence(self):
        item, source = self.repo()
        self.db.execute("UPDATE data_candidate SET attempts=2,last_error='old network failure',"
                        "processing_note=JSON_OBJECT('existing','keep') WHERE item_id=%s", (item,))
        self.assertEqual(self.db.claim_batch(None, 'worker'), [])
        self.assertEqual(self.db.claim_batch([item], 'worker'), [])
        row = self.db.items([item])[0]
        self.assertEqual((row['status'], row['attempts'], row['last_error']),
                         ('cost_deferred', 2, 'old network failure'))
        self.assertEqual(json.loads(row['processing_note'])['existing'], 'keep')
        with patch.object(self.db, 'query', wraps=self.db.query) as query:
            self.assertEqual(self.db.claim_batch(None, 'worker'), [])
        self.assertFalse(any(re.search(r"WHERE (?:c\.)?status='cost_deferred'", c.args[0])
                             for c in query.call_args_list))
        with patch.dict(os.environ, DATACOLLECT_REPO_MAX_DISK_KB='30'):
            claimed = self.db.claim_batch([item], 'worker')
        self.assertEqual(claimed[0]['item_id'], item)
        self.assertEqual(claimed[0]['attempts'], 3)
        self.assertEqual(claimed[0]['last_error'], 'old network failure')

    def test_changed_estimate_single_and_batch_updates_restore_original_ids(self):
        first, source = self.repo('fixture/first')
        second, other = self.repo('fixture/second')
        self.assertEqual(self.db.claim_batch(None, 'worker'), [])
        self.db.set_repo_facts(source, disk_kb=10)
        self.db.set_repo_facts_batch([dict(source_id=other, disk_kb=15)])
        for item in (first, second):
            row = self.db.claim_batch([item], 'worker')[0]
            self.assertEqual((row['item_id'], row['attempts']), (item, 1))

    def test_unknown_and_retained_originals_bypass_estimate_deferral(self):
        unknown, _ = self.repo('fixture/unknown', disk=None)
        saved, _ = self.repo('fixture/saved')
        self.db.execute("UPDATE data_candidate SET raw_location='raw/saved',rights_location='rights/saved' "
                        'WHERE item_id=%s', (saved,))
        for item in (unknown, saved):
            self.assertEqual(self.db.claim_batch([item], 'worker')[0]['item_id'], item)

    def test_fact_recovery_participates_in_callers_transaction_and_rollback(self):
        item, source = self.repo()
        self.assertEqual(self.db.claim_batch(None, 'worker'), [])
        self.db.conn.begin()
        self.db.set_repo_facts_batch([dict(source_id=source, disk_kb=10)])
        self.assertEqual(self.db.items([item])[0]['status'], 'queued')
        self.db.conn.rollback()
        self.assertEqual(self.db.items([item])[0]['status'], 'cost_deferred')
        self.db.set_repo_facts(source, disk_kb=10)
        self.assertEqual(self.db.claim_batch([item], 'worker')[0]['attempts'], 1)

    def test_same_policy_new_process_filters_deferrals_without_source_locks(self):
        item, _ = self.repo()
        self.assertEqual(self.db.claim_batch(None, 'worker'), [])
        peer = Store()
        self.addCleanup(peer.close)
        with patch.object(peer, 'query', wraps=peer.query) as query:
            peer.restore_repo_cost()
        self.assertFalse(any('FOR UPDATE' in c.args[0] for c in query.call_args_list))
        self.assertEqual(peer.items([item])[0]['attempts'], 0)

    def test_automatic_policy_restore_only_current_shard_and_cache_is_shard_scoped(self):
        local, _ = self.repo('fixture/local')
        remote, source = self.repo('fixture/remote')
        self.assertEqual(self.db.claim_batch(None, 'worker'), [])
        self.db.execute('UPDATE data_source_registry SET shard_id=2 WHERE source_id=%s', (source,))
        with patch.dict(os.environ, DATACOLLECT_REPO_MAX_DISK_KB='30'):
            self.db.restore_repo_cost()
            self.assertEqual(self.db.items([local])[0]['status'], 'queued')
            self.assertEqual(self.db.items([remote])[0]['status'], 'cost_deferred')
            with patch.object(self.db, 'query', wraps=self.db.query) as query:
                self.db.restore_repo_cost()
            self.assertEqual(query.call_count, 0)
            self.db.shard_id = 2
            self.db.restore_repo_cost()
            self.assertEqual(self.db.items([remote])[0]['status'], 'queued')

    def test_shard_is_rechecked_under_source_lock_but_explicit_id_remains_cross_shard(self):
        item, source = self.repo()
        self.assertEqual(self.db.claim_batch(None, 'worker'), [])
        real_query = self.db.query
        moved = False
        def move_after_probe(sql, args=()):
            nonlocal moved
            rows = real_query(sql, args)
            if sql.startswith('SELECT c.item_id,c.source_id,c.next_run_at') and rows and not moved:
                self.db.execute('UPDATE data_source_registry SET shard_id=2 WHERE source_id=%s', (source,))
                moved = True
            return rows
        with patch.dict(os.environ, DATACOLLECT_REPO_MAX_DISK_KB='30'):
            with patch.object(self.db, 'query', side_effect=move_after_probe):
                self.db.restore_repo_cost()
            self.assertTrue(moved)
            self.assertEqual(self.db.items([item])[0]['status'], 'cost_deferred')
            self.assertEqual(self.db.claim_batch([item], 'explicit')[0]['item_id'], item)

    def test_large_deferred_set_restores_in_pages_without_empty_claim_loops(self):
        items = [self.repo(f'fixture/repo{n}')[0] for n in range(260)]
        self.assertEqual(self.db.claim_batch(None, 'worker'), [])
        with patch.dict(os.environ, DATACOLLECT_REPO_MAX_DISK_KB='30'):
            self.db.restore_repo_cost()
        rows = self.db.items(items)
        self.assertEqual(len(rows), 260)
        self.assertTrue(all(r['status']=='queued' and r['attempts']==0 for r in rows))

    def test_mixed_queue_does_not_hide_pr_behind_deferred_repo(self):
        repo, _ = self.repo()
        pr = self.db.register(candidate('fixture/repo', number=1))
        with patch.dict(os.environ, DATACOLLECT_COLLECT_KIND=''):
            claimed = self.db.claim_batch(None, 'worker')
        self.assertEqual([r['item_id'] for r in claimed], [pr])
        self.assertEqual(self.db.items([repo])[0]['attempts'], 0)

    def test_pr_only_claim_never_reads_repo_budgets_or_restores_repo(self):
        pr = self.db.register(candidate('fixture/pr', number=1))
        with patch.dict(os.environ, DATACOLLECT_COLLECT_KIND='pr', DATACOLLECT_REPO_MAX_DISK_KB='invalid',
                        DATACOLLECT_REPO_FETCH_MAX_BYTES='invalid'), \
                patch.object(self.db, 'restore_repo_cost', side_effect=AssertionError('Repo-only action')):
            self.assertEqual(self.db.claim_batch([pr], 'worker')[0]['item_id'], pr)

    def test_actual_budget_preserves_attempts_failures_and_network_retry_allowance(self):
        item, _ = self.repo(disk=10)
        self.db.execute("UPDATE data_candidate SET attempts=2,last_error='prior failure',"
                        "processing_note=JSON_OBJECT('existing','keep') WHERE item_id=%s", (item,))
        row = self.db.claim_batch([item], 'worker')[0]
        self.db.defer_repo_cost(row, 'actual bytes over limit', budget_limit=100)
        deferred = self.db.items([item])[0]
        self.assertEqual((deferred['status'], deferred['attempts'], deferred['last_error']),
                         ('cost_deferred', 3, 'prior failure'))
        self.assertEqual(self.db.claim_batch([item], 'worker'), [])
        with self.assertRaises(TaskOwnershipError):
            self.db.defer_repo_cost(row, 'stale worker cannot replace evidence', budget_limit=1)
        with patch.dict(os.environ, DATACOLLECT_REPO_FETCH_MAX_BYTES='200'):
            claimed = self.db.claim_batch(None, 'worker')[0]
        self.assertEqual((claimed['item_id'], claimed['attempts']), (item, 4))
        self.assertEqual(self.db.failed_download_counts([claimed]), {item: 2})
        self.assertEqual(json.loads(claimed['processing_note'])['existing'], 'keep')

    def test_actual_deferral_uses_explicit_budget_without_hidden_archive_ceiling(self):
        item, source = self.repo(disk=10)
        row = self.db.claim_batch([item], 'worker')[0]
        self.db.defer_repo_cost(row, 'codeload ceiling', budget_kind='codeload_bytes', budget_limit=134217728)
        self.db.set_repo_facts(source, disk_kb=1)
        with patch.dict(os.environ, DATACOLLECT_REPO_MAX_DISK_KB='0', DATACOLLECT_REPO_FETCH_MAX_BYTES='268435456'):
            self.assertEqual(self.db.claim_batch([item], 'worker')[0]['item_id'], item)
        self.assertEqual(self.db.items([item])[0]['attempts'], 2)

    def test_historical_extracted_deferrals_require_explicit_original_id(self):
        item, _ = self.repo(disk=10)
        row = self.db.claim_batch([item], 'worker')[0]
        self.db.defer_repo_cost(row, 'extracted bytes', budget_kind='extracted_bytes', budget_limit=100)
        with patch.dict(os.environ, DATACOLLECT_PROCESS_MAX_BYTES='200', DATACOLLECT_REPO_FETCH_MAX_BYTES='200'):
            self.assertEqual(self.db.claim_batch(None, 'worker'), [])
            self.db.restore_repo_cost(ids=[item])
        self.assertEqual(self.db.items([item])[0]['status'], 'queued')

    def test_processing_deferral_ignores_retained_raw_and_fetch_budget_changes(self):
        item, source = self.repo(disk=10)
        row = self.db.claim_batch([item], 'worker')[0]
        self.db.defer_repo_cost(row, 'insufficient SSD', budget_kind='process_resources', budget_limit=100)
        self.db.execute("UPDATE data_candidate SET raw_location='raw/retained',rights_location='rights/retained',"
                        "last_error='keep prior failure' WHERE item_id=%s", (item,))
        with patch.dict(os.environ, DATACOLLECT_PROCESS_MAX_BYTES='100', DATACOLLECT_REPO_FETCH_MAX_BYTES='200'):
            self.db.set_repo_facts(source, disk_kb=1)
            self.db.restore_repo_cost()
            self.assertEqual(self.db.items([item])[0]['status'], 'cost_deferred')
        with patch.dict(os.environ, DATACOLLECT_PROCESS_MAX_BYTES='200'):
            self.db.restore_repo_cost()
        saved = self.db.items([item])[0]
        self.assertEqual((saved['status'], saved['attempts'], saved['last_error']),
                         ('queued', 1, 'keep prior failure'))
        self.assertEqual(json.loads(saved['processing_note'])['repo_cost']['kind'], 'process_resources')

    def test_default_unbounded_policy_does_not_resume_historical_fetch_ids(self):
        item, _ = self.repo(disk=10)
        row = self.db.claim_batch([item], 'worker')[0]
        self.db.defer_repo_cost(row, 'old transfer budget', budget_limit=100)
        env = dict(os.environ)
        for key in ('DATACOLLECT_REPO_MAX_DISK_KB', 'DATACOLLECT_REPO_FETCH_MAX_BYTES', 'DATACOLLECT_PROCESS_MAX_BYTES'):
            env.pop(key, None)
        env['DATACOLLECT_GROUPED'] = '1'
        with patch.dict(os.environ, env, clear=True):
            self.db.restore_repo_cost()
            self.assertEqual(self.db.items([item])[0]['status'], 'cost_deferred')
            self.db.restore_repo_cost(ids=[item])
        self.assertEqual(self.db.items([item])[0]['status'], 'queued')

    def test_reports_separate_estimate_and_actual_cost_deferrals_from_finished(self):
        estimate, _ = self.repo('fixture/estimated')
        actual, _ = self.repo('fixture/actual', disk=10)
        process, _ = self.repo('fixture/process', disk=10)
        row = self.db.claim_batch([actual], 'worker')[0]
        self.db.defer_repo_cost(row, 'actual budget reached', budget_limit=100)
        row = self.db.claim_batch([process], 'worker')[0]
        self.db.defer_repo_cost(row, 'SSD unavailable', budget_kind='process_resources', budget_limit=100)
        self.assertEqual(self.db.claim_batch([estimate], 'worker'), [])
        reports = {r['project']: r for r in project_yield(self.db, 'repo')}
        self.assertEqual(reports['fixture/estimated']['estimate_deferred'], 1)
        self.assertEqual(reports['fixture/estimated']['finished'], 0)
        self.assertEqual(reports['fixture/actual']['fetch_deferred'], 1)
        self.assertEqual(reports['fixture/actual']['finished'], 0)
        self.assertEqual(reports['fixture/process']['process_deferred'], 1)
        self.assertEqual(reports['fixture/process']['finished'], 0)
        coverage = next(r for r in star_coverage(self.db, 'simulation')
                        if r['kind']=='repo' and r['star_band']=='unknown')
        self.assertEqual((coverage['attempted_candidates'], coverage['estimate_deferred_candidates'],
                          coverage['fetch_deferred_candidates'], coverage['process_deferred_candidates']), (2, 1, 1, 1))
        supply = supply_report(self.db)['total']
        self.assertEqual((supply['finished'], supply['cost_deferred']), (0, 3))
