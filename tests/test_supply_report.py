"""No network, isolated MySQL. Exercise discovery, first losses and one-at-a-time adjudication."""
from concurrent.futures import ThreadPoolExecutor
from threading import Event
import json
import os
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
import time
import unittest
from unittest.mock import Mock, patch

from datacollect import dedup, pair_review, machine_review
import csv
from datacollect.github_native import candidate, FIELDS
from tests.release_fixtures import register_material
from datacollect.selection import QualityHoldError, eligible, record_quality
from datacollect.store import Store
from datacollect.supply_report import _review_routes, supply_report
from datacollect.text_review import list_text_reviews, resolve_text, text_issues


@unittest.skipUnless(os.getenv('DATACOLLECT_MYSQL_TESTS') == '1' and
                     os.getenv('DATACOLLECT_DB_NAME') == 'datacollect_engine_test', 'Isolated MySQL only')
class SupplyTests(unittest.TestCase):
    def setUp(self):
        admin = Store()
        self.addCleanup(admin.close)
        name = f'datacollect_supply_test_{time.time_ns()}'
        admin.execute(f'CREATE DATABASE {name} CHARACTER SET utf8mb4 COLLATE utf8mb4_bin')
        self.addCleanup(admin.execute, f'DROP DATABASE {name}')
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        env = patch.dict(os.environ, DATACOLLECT_WORK_ROOT=tmp.name, DATACOLLECT_DB_NAME=name)
        env.start()
        self.addCleanup(env.stop)
        self.db = Store()
        self.addCleanup(self.db.close)
        self.db.init()
        self.counter = Mock()
        self.counter.count.return_value = 32000
        self.folder = Path(tmp.name)

    def test_registered_cli_empty_then_verified_and_short_document_inventory(self):
        from datacollect.delivery import export_delivery, verify_delivery
        from datacollect.pipeline import process
        from tests.assembly_fixtures import material

        def registered():
            root = Path(__file__).resolve().parents[1]
            return json.loads(subprocess.check_output([sys.executable, 'scripts/daily_status.py', '--registered'],
                                                      cwd=root, encoding='utf-8'))

        def repo(project, count):
            data = material(project=project)
            data['files'].extend([dict(path='tests/test_db.py', text='def test_read(): pass\n'),
                                  dict(path='setup.sql', text='CREATE TABLE demo (n int);\n'),
                                  dict(path='docs/API.md', text='# Service API\n'),
                                  dict(path='logo.png', size=18, why='asset')])
            item = self.db.register(candidate(project, data['sha']))
            self.counter.count.return_value = count
            process(self.db, self.db.claim([item], 'fixture'), self.counter,
                    lambda db, row: (json.dumps(data).encode(), b'Fixture licence',
                                     dict(sha=data['sha'], license_path='LICENSE')))
            return item

        empty = registered()
        self.assertEqual(empty['total']['registered'], 0)
        self.assertEqual(empty['short_document_repos'], [])
        short = repo('demo/short', 31999)
        accepted = repo('demo/long', 32000)
        pull = register_material(self.db, self.counter, 'demo/long', 'print(1)\n', kind='pr')
        self.db.execute("UPDATE data_text SET dedup_state='checked'")
        for item in (accepted, pull):
            self.quality(item)
        export_delivery(self.db, 'files', [accepted, pull], None, 1, self.counter)
        stats = verify_delivery(self.db, 'files', self.counter)
        self.assertEqual(stats['file_counts']['repo'], dict(documents=1, tests=1, ddl=1, other=1))
        self.assertEqual(stats['file_counts']['pr'], dict(documents=0, tests=0, ddl=0, other=1))
        with (self.folder / 'delivery/files/metadata.csv').open(encoding='utf-8') as stream:
            records = [r for r in csv.DictReader(stream) if r['dimension'] == 'file_category']
        self.assertEqual(len(records), 8)
        for r in records:
            self.assertEqual(r['unit'], 'file_occurrences')
            self.assertEqual(int(r['value']), stats['file_counts'][r['metric']][r['category']])
        result = registered()
        self.assertEqual(result['total']['files_internal_verified'], dict(documents=1, tests=1, ddl=1, other=2))
        self.assertEqual(result['total']['files_below_32000'], dict(documents=1, tests=1, ddl=1, other=1))
        self.assertEqual(result['lines']['pr']['files_internal_verified']['other'], 1)
        self.assertEqual([r['item_id'] for r in result['short_document_repos']], [short])
        self.db.execute("UPDATE data_candidate SET processing_note=JSON_REMOVE(processing_note, '$.file_stats') "
                        "WHERE item_id=%s", (short,))
        incomplete = supply_report(self.db)
        self.assertEqual(incomplete['total']['file_stats_missing'], dict(below_32000=1))
        self.assertFalse(incomplete['short_document_repos'])

    def test_two_line_manifest_includes_queued_and_reports_unregistered_or_changed_refs(self):
        targets = [candidate('demo/app', 'a'*40), candidate('demo/app', number=42),
                   candidate('demo/app', number=43), candidate('demo/other', 'a'*40)]
        with (self.folder / 'manifest.csv').open('w', newline='') as stream:
            writer = csv.DictWriter(stream, fieldnames=FIELDS)
            writer.writeheader()
            writer.writerows(targets)
        register_material(self.db, self.counter, 'demo/app', 'print(1)\n')
        self.db.register(targets[1])
        self.db.register(candidate('demo/other', 'b'*40))
        report = supply_report(self.db, self.folder)
        self.assertEqual(report['total']['outcomes'], dict(queued=1, unique_text=1, not_registered=1,
                                                              registration_conflict=1))
        self.assertEqual(report['lines']['pr']['target'], 2)
        self.assertEqual(report['lines']['repo']['qualified'], 1)
        self.assertEqual(report['total']['attempted'], 1)
        self.assertEqual(report['languages']['unknown']['target'], 3)
        self.assertEqual(supply_report(self.db)['total']['target'], 3)

    def test_byte_and_token_overflow_reported_separately_from_qualified(self):
        with patch.dict(os.environ, DATACOLLECT_REPO_MAX_BYTES='1', DATACOLLECT_PR_MAX_TOKENS='31999'):
            for kind in ('repo', 'pr'):
                register_material(self.db, self.counter, 'demo/app', 'print(1)\n', kind=kind)
        report = supply_report(self.db)
        self.assertEqual(report['lines']['repo']['no_count'], 1)
        self.assertEqual(report['lines']['pr']['counted'], 1)
        self.assertEqual(report['total']['over_limit'], 2)
        self.assertEqual(report['total']['outcomes'], dict(over_limit=2))
        self.assertEqual(report['total']['qualified'], 0)

    def test_report_verifies_only_current_passes_and_excludes_stale_licences(self):
        ids = [register_material(self.db, self.counter, 'org/demo', f'x = {i}\n', kind='pr', number=i)
               for i in range(1, 7)]
        for item in ids[:-1]:
            self.quality(item)
        rows = self.db.items(ids)
        (self.folder / rows[1]['rights_location']).write_bytes(b'other')
        (self.folder / rows[2]['rights_location']).unlink()
        self.db.execute("UPDATE data_review SET reason='{}' WHERE item_id=%s AND check_name='independent_quality'",
                        (ids[3],))
        self.db.execute("UPDATE data_review SET reason=JSON_SET(reason,'$.rights_url','wrong') "
                        "WHERE item_id=%s AND check_name='independent_quality'", (ids[4],))
        with patch.object(self.db.objects, 'read', wraps=self.db.objects.read) as read:
            result = supply_report(self.db)
        self.assertCountEqual([c.args[0] for c in read.call_args_list], [r['rights_location'] for r in rows[:-1]])
        for stats in (result['total'], result['projects'][0]['stats'], result['languages']['Python']):
            self.assertEqual((stats['quality_passed'], stats['selected'], stats['pending_rights']), (1, 1, 5))
            self.assertEqual(stats['rights_issues'], dict(missing=1, missing_or_changed_binding=3))
        self.assertEqual([r['item_id'] for r in result['targets'] if r['quality'] == 'passed'], ids[:1])
        self.assertEqual(len(self.db.query('SELECT * FROM data_selection')), 5)

    def add(self, name, suffix=''):
        raw = (''.join(f'x_{n}=compute(input_{n})\n' for n in range(100)) + '# ' + suffix).encode()
        item = register_material(self.db, self.counter, 'fixture/' + name, raw.decode())
        return item, self.db.items([item])[0]['text_id']

    def quality(self, item, decision='passed'):
        return record_quality(self.db, item, decision, 'fixture', 'synthetic check', self.counter)

    def pair(self, a, b):
        # Protect both current selections so the overlap requires an explicit human decision.
        for row in self.db.items():
            if row['text_id'] in (a, b) and row['status'] != 'selected':
                self.quality(row['item_id'])
        dedup.dispatch(self.db, {(a, b): dict(logic=5)})
        result = pair_review.verify_one(self.db, 'cpu')
        self.assertEqual(result['status'], 'queued')
        return result['task_id']

    @patch('datacollect.machine_checks.assess')
    def test_machine_selection_rechecks_new_pairs_and_never_counts_as_human(self, assess):
        from datacollect.delivery import export_delivery, verify_delivery
        from datacollect.observation import supply_metrics
        assess.side_effect = lambda *args: dict(passed=True, reasons=[], license_family='fixture')
        item, a = self.add('first')
        history = machine_review.History([])
        def run(apply, items=None):
            return machine_review.run_batch(self.db, history, self.counter, Event(), items=items, apply=apply)
        self.assertEqual(run(False)['counts'], {'would_select': 1})
        self.assertFalse(self.db.query('SELECT * FROM data_selection'))
        self.assertEqual(run(True)['counts'], {'selected': 1})
        self.assertFalse(run(True)['items'])
        metrics = supply_metrics(supply_report(self.db))
        self.assertEqual((metrics['selected_sources'], metrics['machine_selected'], metrics['independent_selected']),
                         (1, 1, 0))
        self.assertFalse(self.db.query("SELECT * FROM data_review WHERE check_name='independent_quality'"))
        q = self.db.query("SELECT * FROM data_review WHERE check_name='machine_quality'")[0]
        self.assertEqual(json.loads(q['reason'])['machine_checks']['license_family'], 'fixture')
        second, b = self.add('second','other')
        dedup.dispatch(self.db, {(a,b): dict(logic=1)})
        self.assertEqual(run(True)['suspended'], 1)
        self.assertFalse(self.db.query('SELECT * FROM data_selection'))
        self.assertEqual(run(True, [item])['counts'], {'blocked': 1})
        self.db.execute("UPDATE data_pair_review_task SET status='done'")
        self.assertEqual(run(True, [item])['counts'], {'selected': 1})
        export_delivery(self.db, 'machine', [item], self.folder/'delivery'/'machine', 10, self.counter)
        verify_delivery(self.db, 'machine', self.counter)
        self.assertEqual(supply_report(self.db)['total']['internal_verified'], 1)

    @patch('datacollect.machine_checks.assess')
    def test_machine_screen_defers_history_and_respects_rejection(self, assess):
        assess.side_effect = lambda *args: dict(passed=True, reasons=[])
        first, a = self.add('one')
        second, b = self.add('two', 'other')
        self.quality(second, 'rejected')
        history = machine_review.History([])
        history.exact.add(self.db.items([first])[0]['text_sha256'])
        r = machine_review.run_batch(self.db, history, self.counter, Event(), apply=True)
        self.assertEqual(r['counts'], {'needs_review': 1})
        self.assertEqual(r['items'][0]['reasons'], ['historical_exact'])
        self.assertFalse(machine_review.candidates(self.db, 5))
        self.assertFalse(self.db.query('SELECT * FROM data_selection'))
        self.assertEqual(supply_report(self.db)['total']['quality_rejected'], 1)
        self.assertEqual(supply_report(self.db)['total']['machine_deferred'], 1)

    @patch('datacollect.machine_checks.assess')
    def test_machine_review_one_bad_source_does_not_stop_others(self, assess):
        assess.side_effect = lambda *args: dict(passed=True, reasons=[])
        bad, a = self.add('bad')
        good, b = self.add('good', 'other')
        self.db.event(bad, 'semantic_change', 'hold', 'unresolved')
        result = machine_review.run_batch(self.db, machine_review.History([]), self.counter, Event(), apply=True)
        self.assertEqual(result['counts'], {'blocked': 1, 'selected': 1})
        self.assertEqual(self.db.query('SELECT item_id FROM data_selection'), [{'item_id': good}])
        self.assertFalse(machine_review.candidates(self.db, 3))

    def test_all_registered_counts_native_identities_and_cross_batch_pairs_once(self):
        first, a = self.add('first')
        alias, alias_body = self.add('alias')
        other, b = self.add('other','other')
        self.assertNotEqual(a, alias_body)
        dedup.dispatch(self.db, {(a,b): dict(logic=1)})
        total = supply_report(self.db)['total']
        self.assertEqual((total['target'], total['registered'], total['unique_texts']), (3, 3, 3))
        self.assertEqual(total['llm_recommendation']['total_pairs'], 1)

    def test_full_comparison_is_a_marker_without_model_dispatch(self):
        first, a = self.add('first')
        second, b = self.add('second', 'second')
        dedup.dispatch(self.db, {(a, b): dict(logic=5)})
        def summary():
            tasks = self.db.query("SELECT p.*, r.check_name FROM data_pair_review_task p "
                                  "LEFT JOIN data_review r ON r.review_id=p.result_review_id")
            return _review_routes(self.db, {a: tasks, b: tasks})
        self.assertEqual(summary()['routes'], {'awaiting_cpu': 1})
        self.assertIsNone(summary()['recommended_fraction'])
        result = pair_review.verify_one(self.db, 'cpu')
        self.assertEqual(result['status'], 'done')
        self.assertEqual(result['decision'], 'duplicate')
        self.assertEqual(summary()['routes'], {'cpu_closed': 1})
        self.assertEqual(summary()['full_comparisons'], 1)
        self.assertEqual(summary()['recommended'], 0)
        self.assertFalse(self.db.query("SELECT * FROM data_review WHERE check_name IN ('pair_llm_call','pair_model')"))
        self.assertEqual(sum(r['content_status'] == 'rejected' for r in self.db.items([first, second])), 1)

    def test_model_and_hot_bucket_require_separate_decisions_and_new_quality_for_both_sources(self):
        first, a = self.add('a')
        other, b = self.add('b', 'other')
        self.quality(first)
        self.pair(a, b)
        model = pair_review.consume(self.db, 'model', lambda *args, **kwargs: dict(decision='duplicate', reason='fixture'))
        dedup.hold(self.db, b, None, 'hot_bucket', 'fixture bucket')
        reviews = list_text_reviews(self.db, b)['reviews']
        hot = next(r['review_id'] for r in reviews if r['check_name'] == 'hot_bucket')
        with self.assertRaises(ValueError):
            resolve_text(self.db, a, 'independent', 'fixture', 'wrong text', review_id=hot)
        result = resolve_text(self.db, b, 'independent', 'fixture', 'both distinct', review_id=model['review_id'])
        self.assertEqual([r['content_status'] for r in result['texts']], ['pending_review', 'pending_human'])
        self.assertEqual(text_issues(self.db, b)[0][0]['review_id'], hot)
        self.assertEqual(self.db.query('SELECT * FROM data_selection'), [])
        with self.assertRaises(QualityHoldError):
            eligible(self.db, self.db.items([first])[0])
        with self.assertRaises(QualityHoldError):
            self.quality(other)
        self.assertEqual(self.quality(first)['selected_item_id'], first)
        resolve_text(self.db, b, 'reject', 'fixture', 'bucket duplicate', review_id=hot)
        self.quality(other, 'rejected')
        self.assertEqual(self.db.items([other])[0]['content_status'], 'rejected')
        with self.assertRaises(QualityHoldError):
            self.quality(other)
        self.assertEqual(list_text_reviews(self.db), dict(reviews=[], pairs=[]))

    def test_model_queue_reject_requires_intact_evidence_and_does_not_clear_other_pairs(self):
        _, a = self.add('a')
        _, b = self.add('b', 'b')
        _, c = self.add('c', 'c')
        task = self.pair(a, b)
        self.pair(b, c)
        key = list_text_reviews(self.db, a)['pairs'][0]['evidence_key']
        evidence = (self.folder / key).read_bytes()
        (self.folder / key).write_bytes(b'wrong')
        with self.assertRaises(ValueError):
            resolve_text(self.db, a, 'reject', 'fixture', 'bad evidence', task_id=task)
        (self.folder / key).write_bytes(evidence)
        result = resolve_text(self.db, a, 'reject', 'fixture', 'confirmed duplicate', task_id=task)
        self.assertEqual([r['content_status'] for r in result['texts']], ['rejected', 'pending_model'])
        active = pair_review.claim(self.db, 'model')
        with self.assertRaises(ValueError):
            resolve_text(self.db, b, 'independent', 'fixture', 'already claimed', task_id=active['task_id'])

    def test_concurrent_resolution_removes_selection_and_marks_assigned_batch(self):
        item, a = self.add('a')
        decision = self.quality(item)
        batch = self.db.execute("INSERT INTO output_delivery_batch(name,directory,scope,rows_per_part,requested_ids) "
                                "VALUES('fixture','fixture','simulation',1,'[]')")
        self.db.execute("INSERT INTO output_delivery_sample VALUES (%s,%s,%s,%s,1,1)",
                        (item, a, batch, decision['review_id']))
        dedup.hold(self.db, a, None, 'hot_bucket', 'fixture')
        hold = text_issues(self.db, a)[0][0]['review_id']

        def submit(n):
            db = Store()
            try:
                resolve_text(db, a, 'reject', str(n), 'confirmed duplicate', review_id=hold)
                return True
            except ValueError:
                return False
            finally:
                db.close()

        with ThreadPoolExecutor(max_workers=2) as pool:
            self.assertEqual(sum(pool.map(submit, [1, 2])), 1)
        self.assertFalse(self.db.query('SELECT * FROM data_selection'))
        self.assertEqual(self.db.query('SELECT status FROM output_delivery_batch')[0]['status'], 'correction_required')

    def test_permission_cannot_be_substituted_after_review(self):
        item, _ = self.add('a')
        self.quality(item)
        row = self.db.items([item])[0]
        (self.folder / row['rights_location']).write_bytes(b'other')
        with self.assertRaises(QualityHoldError):
            eligible(self.db, row)
