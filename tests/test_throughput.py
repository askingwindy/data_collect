"""Small isolated fixtures for the SQL observation window, never production counts."""
import csv
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import time_ns
import unittest
from unittest.mock import Mock, patch

from datacollect.delivery import export_delivery
from datacollect.github_native import candidate
from datacollect.selection import record_quality
from datacollect.store import Store
from datacollect.supply_report import supply_report
from datacollect.throughput import project_yield, throughput
from scripts.discover_github import projects
from tests.release_fixtures import register_material


@unittest.skipUnless(os.getenv('DATACOLLECT_MYSQL_TESTS') == '1' and
                     os.getenv('DATACOLLECT_DB_NAME') == 'datacollect_engine_test', 'Isolated MySQL only')
class ThroughputTests(unittest.TestCase):
    def setUp(self):
        admin = Store()
        self.addCleanup(admin.close)
        name = f'datacollect_supply_test_{time_ns()}'
        admin.execute(f'CREATE DATABASE {name} CHARACTER SET utf8mb4 COLLATE utf8mb4_bin')
        self.addCleanup(admin.execute, f'DROP DATABASE {name}')
        self.folder = Path(self.enterContext(TemporaryDirectory()))
        self.enterContext(patch.dict(os.environ, DATACOLLECT_WORK_ROOT=str(self.folder), DATACOLLECT_DB_NAME=name))
        self.db = Store()
        self.addCleanup(self.db.close)
        self.db.init()

    def test_detail_and_yield_require_matching_scope_and_completed_position(self):
        counter = Mock()
        counter.count.return_value = 32000
        item = register_material(self.db, counter, 'example/complete', 'print("complete")\n')
        record_quality(self.db, item, 'passed', 'test', 'Isolated test fixture', counter)
        export_delivery(self.db, 'sample', [item], None, 1, counter, enforce_language_share=False)
        for table, field, value, restore in [('output_delivery_part', 'status', 'writing', 'complete'),
                                              ('output_delivery_part', 'row_count', 0, 1),
                                              ('output_delivery_batch', 'scope', 'real', 'simulation')]:
            with self.subTest(field=field):
                self.db.execute(f'UPDATE {table} SET {field}=%s', (value,))
                detail = supply_report(self.db)['total']
                self.assertEqual(detail['assigned'], 1)
                self.assertEqual(detail['internal_verified'], 0)
                self.assertEqual(sum(detail['files_internal_verified'].values()), 0)
                self.assertEqual(project_yield(self.db, 'repo')[0]['internal_verified'], 0)
            self.db.execute(f'UPDATE {table} SET {field}=%s', (restore,))

    def test_token_ceiling_is_not_a_qualified_project_yield(self):
        counter = Mock()
        counter.count.return_value = 34000
        with patch.dict(os.environ, DATACOLLECT_PR_MAX_TOKENS='33000'):
            register_material(self.db, counter, 'example/ceiling', 'print("large")\n', kind='pr')
        detail = supply_report(self.db)['total']
        self.assertEqual((detail['over_limit'], detail['qualified']), (1, 0))
        project = project_yield(self.db, 'pr')[0]
        self.assertEqual((project['finished'], project['reached_min']), (1, 0))

    def test_verified_rows_and_correction_are_net_changes_across_readings(self):
        counter = Mock()
        counter.count.return_value = 32000
        items = []
        for kind in ('repo', 'pr'):
            item = register_material(self.db, counter, 'example/demo', 'print("example")\n', kind=kind)
            record_quality(self.db, item, 'passed', 'test', 'Isolated test fixture', counter)
            items.append(item)
        baseline = self.folder / 'start.json'
        cmd = [sys.executable, str(Path(__file__).resolve().parents[1] / 'scripts/daily_status.py'), '--throughput']
        subprocess.run([*cmd, '--hours', '1', '--output', baseline], check=True)
        start = json.loads(baseline.read_text())
        self.assertEqual(start['total']['attempts'], 2)
        self.assertIsNone(start['total']['net_per_day'])
        with self.assertRaisesRegex(ValueError, 'same database'):
            throughput(self.db, previous=dict(start, scope={}))
        export_delivery(self.db, 'sample', items, None, 1, counter, enforce_language_share=False)
        report = json.loads(subprocess.check_output([*cmd, '--since-report', baseline]))
        self.assertEqual(report['total']['attempts'], 0)
        self.assertEqual(report['total']['net_internal_verified'], 2)
        self.assertEqual(report['remaining_to_internal_target'], 16_000_000)
        for kind in ('repo', 'pr'):
            self.assertEqual(report['lines'][kind]['internal_verified'], 1)
        export_delivery(self.db, 'sample', items, None, 1, counter, enforce_language_share=False)
        self.assertEqual(throughput(self.db, previous=report)['total']['net_internal_verified'], 0)
        self.db.execute("UPDATE output_delivery_batch SET status='correction_required'")
        after = throughput(self.db, previous=report)
        self.assertEqual(after['total']['internal_verified'], 0)
        self.assertEqual(after['total']['net_internal_verified'], -2)
        self.assertLess(after['total']['net_per_day'], 0)

    def test_project_yield_is_line_specific_and_uses_finished_candidates_once(self):
        counter = Mock()
        counter.count.return_value = 32000
        item = register_material(self.db, counter, 'example/ready', 'print("ready")\n', kind='pr')
        record_quality(self.db, item, 'passed', 'test', 'Isolated test fixture', counter)
        export_delivery(self.db, 'sample', [item], None, 1, counter, enforce_language_share=False)
        self.db.register(candidate('example/ready', number=7))
        self.db.register(candidate('example/ready', 'a'*40))
        self.db.register(candidate('example/new', number=1))
        failed = self.db.register(candidate('example/ready', number=8))
        self.db.execute("UPDATE data_candidate SET attempts=3,status='failed' WHERE item_id=%s", (failed,))
        counter.count.return_value = 31999
        register_material(self.db, counter, 'example/short', 'print("short")\n', kind='pr')
        dest = self.folder / 'projects.csv'
        subprocess.run([sys.executable, 'scripts/daily_status.py', '--project-yield', 'pr', '--output', dest],
                       check=True)
        with dest.open() as f:
            first, short, new = list(csv.DictReader(f))
        self.assertEqual(list(projects(dest, {})), ['example/ready', 'example/short', 'example/new'])
        self.assertEqual([first[k] for k in ('registered','finished','failed','reached_min','internal_verified')],
                         ['3','2','1','1','1'])
        self.assertEqual(float(first['internal_verified_pct']), 50)
        self.assertEqual(json.loads(first['machine_selected_languages']), {})
        # Use this body's actual language, and only the selection-bound machine
        # pass. An independent pass must not contribute to the machine mix.
        language = self.db.items([item])[0]['primary_language']
        self.db.execute("UPDATE data_review q JOIN data_selection x USING(review_id) "
                        "SET q.check_name='machine_quality' WHERE x.item_id=%s", (item,))
        selected = project_yield(self.db, 'pr')[0]
        mix = json.loads(selected['machine_selected_languages'])
        self.assertEqual(mix, {language: 1})
        self.assertEqual(sum(mix.values()), selected['machine_selected'])
        self.db.execute("UPDATE data_candidate SET status='pending_review' WHERE item_id=%s", (item,))
        pending = project_yield(self.db, 'pr')[0]
        self.assertEqual((pending['machine_selected'], json.loads(pending['machine_selected_languages'])), (0, {}))
        self.db.execute("UPDATE data_candidate SET status='selected' WHERE item_id=%s", (item,))
        self.assertEqual((short['reached_min'], new['reached_min_pct']), ('0', ''))
        self.assertEqual(project_yield(self.db, 'repo')[0]['registered'], 1)
        self.db.execute("UPDATE output_delivery_batch SET status='correction_required'")
        self.assertEqual(project_yield(self.db, 'pr')[0]['internal_verified'], 0)

    def test_project_feedback_reports_current_reasons_without_free_form_evidence(self):
        counter = Mock()
        counter.count.return_value = 32000
        item = register_material(self.db, counter, 'example/feedback', 'print("review")\n', kind='pr')
        short = self.db.register(candidate('example/feedback', number=7))
        self.db.execute("UPDATE data_candidate SET status='rejected',reason='Final body below 32000 tokens' "
                        "WHERE item_id=%s", (short,))
        failed = self.db.register(candidate('example/feedback', number=8))
        private = 'Do not export this exception, account@example.invalid'
        self.db.execute("UPDATE data_candidate SET status='failed',reason=%s WHERE item_id=%s", (private, failed))
        for number, reason in enumerate(('Reference quality: fragmented_parts:219/1350',
                                         'Reference quality: fragmented_parts:30/1338',
                                         'Reference quality: fragmentedXparts:' + private,
                                         'Reference noise or format',
                                         'Reference quality: bytes<min'), 9):
            screened = self.db.register(candidate('example/feedback', number=number))
            self.db.execute("UPDATE data_candidate SET status='rejected',reason=%s WHERE item_id=%s",
                            (reason, screened))
        self.db.event(item, 'machine_screen', 'needs_review', json.dumps(dict(
            reasons=['privacy_signal', 'license_unconfirmed'], evidence=private)))
        # A new screen supersedes earlier findings, and duplicated codes count once per item.
        self.db.event(item, 'machine_screen', 'needs_review', json.dumps(dict(
            reasons=['additional_license_review', 'additional_license_review',
                     'unresolved_or_missing_evidence', private], evidence=private)))
        report, = project_yield(self.db, 'pr')
        self.assertEqual(json.loads(report['status_counts']), dict(pending_review=1, rejected=6, failed=1))
        self.assertEqual(json.loads(report['reason_counts']), {
            'pending_review/reviews_pending': 1, 'rejected/below_32000': 1, 'failed/recorded_other': 1,
            'rejected/fragmented_parts': 2, 'rejected/recorded_other': 1,
            'rejected/reference_noise_or_format': 1, 'rejected/bytes_below_min': 1})
        self.assertEqual(json.loads(report['machine_reason_counts']), {
            'additional_license_review': 1, 'unresolved_or_missing_evidence': 1, 'recorded_other': 1})
        output = self.folder / 'feedback.csv'
        subprocess.run([sys.executable, 'scripts/daily_status.py', '--project-yield', 'pr', '--output', output],
                       check=True)
        feedback = output.read_text(encoding='utf-8')
        self.assertNotIn(private, feedback)
        self.assertNotIn('219/1350', feedback)
        self.assertNotIn('30/1338', feedback)
        self.db.event(item, 'independent_quality', 'rejected', private)
        self.assertEqual(json.loads(project_yield(self.db, 'pr')[0]['machine_reason_counts']), {})

    def test_costs_include_failed_retries_and_previous_open_attempt_not_reused_proof(self):
        item = self.db.register(candidate('example/app', number=1))

        def attempt(status, requests, note):
            return self.db.execute("INSERT INTO data_collection_attempt(item_id,worker,outcome,ended_at,"
                                   "requests,boundary_note) VALUES(%s,'test',%s,IF(%s,NOW(6),NULL),%s,%s)",
                                   (item, status, status != 'working', requests, json.dumps(note)))

        metered = dict(graphql_cost=3, graphql_requests=2, graphql_unknown=1)
        attempt('failed', 1, dict(graphql_cost=5))
        active = attempt('working', 2, metered)
        attempt('interrupted', 1, {})
        before = throughput(self.db)
        self.assertEqual(before['total']['attempts'], 2)
        self.assertEqual(before['total']['graphql_cost'], 5)
        self.assertEqual(before['total']['unmetered_attempts'], 2)
        self.db.execute("UPDATE data_collection_attempt SET outcome='failed',ended_at=NOW(6) WHERE attempt_id=%s",
                        (active,))
        attempt('deferred', 1, dict(graphql_cost=1, graphql_requests=1, graphql_unknown=0))
        attempt('rejected', 0, metered)
        window = throughput(self.db, previous=before)['lines']['pr']
        self.assertEqual(window['attempts'], 3)
        self.assertEqual((window['failed'], window['deferred'], window['interrupted']), (1, 1, 0))
        self.assertEqual((window['graphql_cost'], window['graphql_requests'], window['graphql_unknown']), (4, 3, 1))
        self.assertEqual(window['unmetered_attempts'], 0)
        totals, = project_yield(self.db, 'pr')
        self.assertEqual(totals['registered'], 1)
        self.assertEqual((totals['graphql_cost'], totals['graphql_unknown'], totals['unmetered_attempts']),
                         (9, 1, 2))

    def test_smaller_attempt_id_committed_after_opening_read_is_not_lost(self):
        repo = self.db.register(candidate('example/first', 'a' * 40))
        pr = self.db.register(candidate('example/second', number=3))
        slow = Store()
        self.addCleanup(slow.close)
        slow.conn.begin()
        slow.execute("INSERT INTO data_collection_attempt(item_id,worker,ended_at,outcome) "
                     "VALUES(%s,'slow',NOW(6),'failed')", (repo,))
        later = self.db.execute("INSERT INTO data_collection_attempt(item_id,worker,ended_at,outcome) "
                                "VALUES(%s,'fast',NOW(6),'failed')", (pr,))
        start = throughput(self.db)
        self.assertEqual(start['attempts_through'], later)
        slow.conn.commit()
        end = throughput(self.db, previous=start)
        self.assertEqual(end['total']['attempts'], 1)
        self.assertEqual(end['lines']['repo']['failed'], 1)
        self.assertEqual(end['settled_attempts'], 2)
        self.assertEqual(throughput(self.db, previous=end)['total']['attempts'], 0)
