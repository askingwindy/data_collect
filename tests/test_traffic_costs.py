"""Incremental traffic accounting keeps repository refill, retries and gaps visible."""
from datetime import datetime
import json
import math
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock

from datacollect.store import Store
from datacollect.throughput import traffic_costs, throughput, project_yield, PROJECT_TRAFFIC


class TrafficStore:
    def __init__(self, work):
        self.work, self.conn = Path(work), Mock()
        self.mode, self.database, self.simulation = 'dev', 'fixture', False
        self.queries = []

    def query(self, sql, args=()):
        self.queries.append((sql, args))
        if 'observed_at' in sql:
            return [dict(observed_at=datetime(2026, 1, 1), observed_epoch=100,
                         server_uuid='fixture', time_zone='SYSTEM')]
        if 'SELECT item_id,source_id,kind' in sql:
            return [dict(item_id=7, source_id=2, kind='pr')] if 7 in args[0] else []
        if 'SELECT source_id,project' in sql:
            return [dict(source_id=n, project=f'fixture/repo-{n}') for n in args[0] if n in (1, 2)]
        if 'AS registered_repositories' in sql:
            return []
        if 'COUNT(*) AS registered' in sql:
            return [dict(source_id=2, project='fixture/repo-2', registered=1, finished=1, failed=0,
                         pending_review=0, reached_min=1, machine_selected=0, machine_passed=1,
                         internal_verified=0, languages='[null]')]
        if 'c.reason_code' in sql:
            return []
        if 'COUNT(*) AS internal_verified' in sql:
            return [dict(kind='pr', internal_verified=3)]
        if sql.startswith(('SET ', 'START ')):
            return []
        raise AssertionError(sql)


class TrafficCostsTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.store = TrafficStore(self.root)

    def write(self, name, rows):
        path = self.root / name
        path.write_text(''.join(json.dumps(r) + '\n' for r in rows))
        return path

    def row(self, at=50, **fields):
        return dict(at=at, item_id=7, worker='one', attempts=1, requests=1, bytes_in=10,
                    usage=dict(graphql_cost=1, graphql_requests=1, graphql_unknown=0)) | fields

    def test_legacy_item_mapping_refill_copies_and_independent_increments(self):
        old = self.row()
        refill = self.row(51, item_id=None, attempts=None, source_id=1, stage='pr_refill',
                          usage=dict(graphql_cost=2, graphql_requests=3, graphql_unknown=1,
                                     status='failed', page_attempts=3, retries=2))
        later = self.row(52, attempts=2)
        zero = self.row(53, requests=0, bytes_in=0,
                        usage=dict(graphql_cost=0, graphql_requests=0, graphql_unknown=0,
                                   local_git_before_checked=10))
        a = self.write('traffic.jsonl', [old, refill, later, zero])
        b = self.write('traffic-copy.jsonl', [old, refill])
        report = traffic_costs(self.store, [a, b, a])
        self.assertEqual(report['metadata']['duplicate_records'], 2)
        self.assertEqual(report['groups'][2, 'pr']['graphql_cost'], 2)
        self.assertEqual(report['groups'][2, 'pr']['attempts'], 2)
        self.assertEqual(report['groups'][2, 'pr']['retries'], 1)
        self.assertEqual(report['groups'][1, 'pr']['graphql_cost'], 2)
        self.assertEqual(report['groups'][1, 'pr']['graphql_unknown'], 1)
        self.assertEqual(report['groups'][1, 'pr']['failed'], 1)
        self.assertEqual(report['groups'][1, 'pr']['retries'], 2)
        self.assertEqual(report['metadata']['unattributed_records'], 0)

    def test_unknown_identity_and_missing_metering_are_preserved(self):
        path = self.write('traffic.jsonl', [self.row(item_id=999),
                                           self.row(51, source_id=1),  # conflicting item/source
                                           self.row(52, usage={'graphql_requests': 2}),
                                           self.row(53, usage={}, requests=1)])
        with path.open('a') as stream:
            stream.write('{truncated\n')
        report = traffic_costs(self.store, [path])
        self.assertEqual(report['metadata']['malformed_records'], 1)
        self.assertEqual(report['metadata']['unattributed_records'], 2)
        self.assertEqual(report['groups'][None, 'unknown']['graphql_cost'], 1)
        self.assertEqual(report['groups'][None, 'pr']['graphql_cost'], 1)
        self.assertEqual(report['groups'][2, 'pr']['graphql_unknown'], 2)
        self.assertEqual(report['groups'][2, 'pr']['unmetered_attempts'], 2)

    def test_event_id_deduplicates_independent_of_json_order_and_time_window(self):
        row = self.row(event_id='event-a')
        rows = [row, dict(reversed(list(row.items()))), self.row(49), self.row(101)]
        path = self.write('traffic.jsonl', rows)
        copy = self.write('traffic-copy.jsonl', [])
        result = traffic_costs(self.store, [path, copy], start=50, end=100)
        self.assertEqual(result['groups'][2, 'pr']['graphql_cost'], 1)
        self.assertEqual(result['metadata']['duplicate_records'], 1)

    def test_throughput_populates_costs_including_unattributed_and_failure(self):
        path = self.write('traffic.jsonl', [self.row(), self.row(51, item_id=None, source_id=1, stage='pr_refill',
                              usage=dict(graphql_cost=2, graphql_requests=2, graphql_unknown=0,
                                         status='failed', retries=1, page_attempts=2)),
                              self.row(52, item_id=999), self.row(-4000)])
        result = throughput(self.store, hours=1, traffic_paths=[path])
        self.assertEqual(result['lines']['pr']['graphql_cost'], 3)
        self.assertEqual(result['total']['graphql_cost'], 4)
        self.assertEqual(result['unattributed']['graphql_cost'], 1)
        self.assertEqual(result['total']['failed'], 1)
        self.assertEqual(result['total']['internal_verified'], 3)
        self.store.conn.rollback.assert_called_once()

    def test_adjacent_windows_include_start_and_exclude_end_without_double_count(self):
        path = self.write('traffic.jsonl', [self.row(at=0), self.row(at=1), self.row(at=2)])
        first = traffic_costs(self.store, [path], start=0, end=1)
        second = traffic_costs(self.store, [path], start=1, end=2)
        whole = traffic_costs(self.store, [path], start=0, end=2)
        self.assertEqual(first['groups'][2, 'pr']['graphql_cost'], 1)
        self.assertEqual(second['groups'][2, 'pr']['graphql_cost'], 1)
        self.assertEqual(whole['groups'][2, 'pr']['graphql_cost'], 2)
        self.assertEqual(first['groups'][2, 'pr']['graphql_cost'] + second['groups'][2, 'pr']['graphql_cost'],
                         whole['groups'][2, 'pr']['graphql_cost'])

    def test_previous_epoch_is_reused_exactly_and_old_report_remains_compatible(self):
        boundary = math.nextafter(99.9, math.inf)
        path = self.write('traffic.jsonl', [self.row(at=99.9), self.row(at=boundary), self.row(at=100)])
        previous = dict(scope=dict(environment='dev', database='fixture', server_uuid='fixture', time_zone='SYSTEM'),
                        observed_at='2025-12-31T23:59:59.900000', observed_epoch=boundary,
                        total=dict(internal_verified=0),
                        lines={kind: dict(internal_verified=0) for kind in ('repo', 'pr')})
        current = throughput(self.store, previous=previous, traffic_paths=[path])
        self.assertEqual(current['total']['graphql_cost'], 1)
        self.assertEqual(current['window_seconds'], 100 - boundary)
        previous.pop('observed_epoch')
        legacy = throughput(self.store, previous=previous, traffic_paths=[path])
        self.assertEqual(legacy['total']['graphql_cost'], 2)

    def test_project_report_includes_refill_only_repository_and_unknown_row(self):
        path = self.write('traffic.jsonl', [self.row(), self.row(51, item_id=None, source_id=1, stage='pr_refill'),
                                           self.row(52, item_id=999)])
        result = project_yield(self.store, 'pr', traffic_paths=[path])
        self.assertEqual(len(result), 3)
        self.assertEqual(sum(r['graphql_cost'] for r in result), 3)
        self.assertEqual(result[0]['machine_passed'], 1)
        self.assertEqual(result[1]['registered'], 0)
        self.assertEqual(result[2]['project'], '__unattributed__')
        self.assertEqual(result[2]['kind'], 'unknown')
        for row in result:
            self.assertTrue(all(field in row for field in PROJECT_TRAFFIC))
            self.assertIn('traffic_note', row)

    def test_streams_batches_and_new_records_include_identity_and_failure(self):
        rows = [self.row(at=n) for n in range(2001)]
        path = self.write('traffic.jsonl', rows)
        report = traffic_costs(self.store, [path])
        self.assertEqual(report['groups'][2, 'pr']['graphql_cost'], 2001)
        probes = [args[0] for sql, args in self.store.queries if 'SELECT item_id,source_id,kind' in sql]
        self.assertEqual(len(probes), 3)
        self.assertTrue(all(len(ids) <= 1000 for ids in probes))
        writer = Store.__new__(Store)
        writer.work = self.root
        try:
            raise ConnectionError('synthetic')
        except ConnectionError:
            writer.record_traffic(dict(item_id=7, source_id=2, kind='pr', attempts=2), 1, 10,
                                  usage=dict(graphql_cost=0, graphql_requests=1, graphql_unknown=1))
        row = json.loads((self.root / 'logs' / 'traffic.jsonl').read_text())
        self.assertEqual((row['kind'], row['source_id']), ('pr', 2))
        self.assertEqual(row['usage']['status'], 'failed')
        self.assertEqual(row['usage']['error_type'], 'ConnectionError')
        self.assertTrue(row['event_id'])

    def test_default_missing_log_is_reported_and_explicit_missing_log_errors(self):
        report = traffic_costs(self.store)
        self.assertTrue(report['metadata']['missing'])
        with self.assertRaises(FileNotFoundError):
            traffic_costs(self.store, [self.root / 'absent.jsonl'])


if __name__ == '__main__':
    unittest.main()
