"""Registry-denominated star coverage and measured (or explicitly unknown) costs."""
from datetime import datetime
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock

from datacollect.throughput import star_band, star_coverage, project_yield, throughput
from tests.test_traffic_costs import TrafficStore


class StarCoverageTests(unittest.TestCase):
    def test_tier_boundaries_unknown_and_registry_without_any_candidates(self):
        stars = (100000, 99999, 50000, 49999, 10000, 9999, 1000, 999, 0, None, -1, True)
        expected = ('ge_100000', '50000_99999', '50000_99999', '10000_49999', '10000_49999',
                    '1000_9999', '1000_9999', 'lt_1000', 'lt_1000', 'unknown', 'unknown', 'unknown')
        self.assertEqual(tuple(map(star_band, stars)), expected)
        store = Mock()
        store.query.return_value = [
            dict(star_band='ge_100000', kind='pr', registered_repositories=2, attempted_repositories=1,
                 collected_repositories=1, internal_verified_repositories=1, registered_candidates=2,
                 attempted_candidates=2, collected_candidates=1, internal_verified=1,
                 failed_candidates=1, pending_review_candidates=0),
            dict(star_band='ge_100000', kind='repo', registered_repositories=2, attempted_repositories=1,
                 collected_repositories=0, registered_candidates=1, attempted_candidates=1,
                 collected_candidates=0, internal_verified=0, pending_review_candidates=1),
            dict(star_band='unknown', kind='repo', registered_repositories=1)]
        result = {(r['star_band'], r['kind']): r for r in star_coverage(store, 'real')}
        self.assertEqual(len(result), 12)
        high = result['ge_100000', 'pr']
        self.assertEqual(high['registered_repositories'], 2)
        self.assertEqual(high['registered_candidates'], 2)
        self.assertEqual(high['attempted_coverage_pct'], 50)
        self.assertEqual(high['collected_coverage_pct'], 50)
        self.assertEqual(high['internal_verified_coverage_pct'], 50)
        self.assertEqual(result['ge_100000', 'repo']['collected_coverage_pct'], 0)
        self.assertEqual(result['unknown', 'repo']['registered_repositories'], 1)
        self.assertIsNone(result['lt_1000', 'pr']['collected_coverage_pct'])
        self.assertIn('FROM data_source_registry r', store.query.call_args.args[0])
        self.assertIn('t.winner_item_id=c.item_id', store.query.call_args.args[0])

    def test_window_net_hourly_efficiency_cost_and_time_include_refill_once(self):
        with TemporaryDirectory() as directory:
            store = TrafficStore(directory)
            path = Path(directory) / 'traffic.jsonl'
            rows = [dict(event_id='one', at=50, item_id=7, requests=1, bytes_in=500_000_000,
                         usage=dict(graphql_cost=2, graphql_requests=1, graphql_unknown=0,
                                    elapsed_s=3, bytes_complete=True)),
                    dict(event_id='page', at=51, item_id=None, source_id=1, stage='pr_refill',
                         requests=1, bytes_in=500_000_000,
                         usage=dict(graphql_cost=3, graphql_requests=1, graphql_unknown=0,
                                    elapsed_s=7, bytes_complete=True))]
            path.write_text(''.join(json.dumps(r)+'\n' for r in rows))
            copy = Path(directory) / 'traffic-copy.jsonl'
            copy.write_text(json.dumps(rows[1])+'\n')
            previous = dict(scope=dict(environment='dev', database='fixture', server_uuid='fixture', time_zone='SYSTEM'),
                            observed_at='2025-12-31T23:00:00', observed_epoch=-3500,
                            total=dict(internal_verified=1), lines=dict(pr=dict(internal_verified=1), repo=dict(internal_verified=0)))
            result = throughput(store, previous=previous, traffic_paths=[path, copy])
            self.assertEqual(result['total']['graphql_cost'], 5)
            self.assertEqual(result['total']['elapsed_s'], 10)
            self.assertEqual(result['total']['net_per_hour'], 2)
            self.assertEqual(result['total']['internal_verified_per_thousand_points'], 400)
            self.assertEqual(result['total']['internal_verified_per_gb'], 2)
            self.assertEqual(result['metering']['duplicate_records'], 1)
            self.assertEqual(len(result['star_coverage']), 12)
            rows[0]['usage'].pop('bytes_complete')
            rows[0]['usage'].pop('elapsed_s')
            rows[0]['usage']['graphql_unknown'] = 1
            path.write_text(''.join(json.dumps(r)+'\n' for r in rows))
            unknown = throughput(store, previous=previous, traffic_paths=[path])
            for key in ('elapsed_s', 'internal_verified_per_gb', 'internal_verified_per_thousand_points'):
                self.assertIsNone(unknown['total'][key])
            self.assertEqual(unknown['total']['bytes_in'], 1_000_000_000)
            self.assertEqual(unknown['total']['elapsed_s_known'], 7)

    def test_project_csv_values_preserve_unknown_legacy_cost_coverage(self):
        with TemporaryDirectory() as directory:
            store = TrafficStore(directory)
            path = Path(directory) / 'traffic.jsonl'
            path.write_text(json.dumps(dict(at=50, item_id=7, requests=1, bytes_in=10,
                usage=dict(graphql_cost=2, graphql_requests=1, graphql_unknown=0)))+'\n')
            row = project_yield(store, 'pr', traffic_paths=[path])[0]
            self.assertEqual(row['star_band'], 'unknown')
            self.assertIsNone(row['stars'])
            self.assertIsNone(row['elapsed_s'])
            self.assertIsNone(row['internal_verified_per_gb'])


import os
import time
from unittest.mock import patch
from datacollect.store import Store
from datacollect.github_native import candidate


@unittest.skipUnless(os.getenv('DATACOLLECT_MYSQL_TESTS') == '1' and
                     os.getenv('DATACOLLECT_DB_NAME') == 'datacollect_engine_test',
                     'Requires explicitly isolated MySQL')
class StarSqlTests(unittest.TestCase):
    def test_registered_denominator_and_winner_verified_rows_in_real_sql(self):
        admin = Store()
        self.addCleanup(admin.close)
        database = f'datacollect_star_checks_{os.getpid()}_{time.time_ns()}'
        admin.execute(f'CREATE DATABASE `{database}` CHARACTER SET utf8mb4')
        self.addCleanup(admin.execute, f'DROP DATABASE `{database}`')
        with TemporaryDirectory() as directory, patch.dict(os.environ, DATACOLLECT_DB_NAME=database,
                                                          DATACOLLECT_WORK_ROOT=directory):
            store = Store()
            self.addCleanup(store.close)
            store.init()
            first = store.register(candidate('fixture/first', number=1))
            source = store.items([first])[0]['source_id']
            store.set_repo_facts(source, stars=100000)
            store.execute("INSERT INTO data_source_registry(channel,project,repo_meta) VALUES('GitHub','fixture/untouched',%s)",
                          (json.dumps(dict(stars=100000)),))
            store.execute("INSERT INTO data_source_registry(channel,project,repo_meta) VALUES('GitHub','fixture/unknown',NULL)")
            batch = store.execute("INSERT INTO output_delivery_batch(name,directory,scope,status) "
                                  "VALUES('fixture','fixture','simulation','internal_verified')")
            text = store.execute("INSERT INTO data_text(text_sha256,winner_item_id,source_id,kind,primary_language,"
                                 "domain,text_bytes,line_breaks,token_count,text_location,proof_location,batch_id) "
                                 "VALUES(%s,%s,%s,'pr','Python','Other',1000,10,32000,'text/fixture','proof/fixture',%s)",
                                 (b'x'*32, first, source, batch))
            store.execute("UPDATE data_candidate SET status='selected',attempts=1,text_id=%s,raw_location='raw/fixture',"
                          "rights_location='rights/fixture' WHERE item_id=%s", (text, first))
            rows = {(r['star_band'], r['kind']): r for r in star_coverage(store, 'simulation')}
            self.assertEqual(rows['ge_100000', 'pr']['registered_repositories'], 2)
            self.assertEqual(rows['ge_100000', 'pr']['internal_verified_coverage_pct'], 50)
            self.assertEqual(rows['ge_100000', 'pr']['collected_coverage_pct'], 50)
            self.assertEqual(rows['unknown', 'pr']['registered_repositories'], 1)
            report = project_yield(store, 'pr')
            self.assertEqual(report[0]['stars'], 100000)
            self.assertEqual(report[0]['internal_verified'], 1)
            self.assertIsNone(report[0]['elapsed_s'])
            final = throughput(store)
            self.assertEqual(final['total']['internal_verified'], 1)
