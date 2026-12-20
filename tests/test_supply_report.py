"""No network, isolated MySQL. Exercise discovery, first losses and one-at-a-time adjudication."""
from concurrent.futures import ThreadPoolExecutor
from threading import Event
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import time
import unittest
from unittest.mock import Mock, patch

from datacollect import dedup, discovery, pair_review, machine_review
from datacollect.pipeline import process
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
        self.counter.count.return_value = 32768
        self.folder = Path(tmp.name)

    def test_discovery_ledger_attempts_and_first_losses(self):
        inputs = self.folder / 'projects.csv'
        inputs.write_text('project,domain,commit\n' + ''.join(
            f'org/{project},test,{"a"*40}\n' for project in ['good', 'zero', 'bad', 'good', 'partial'])
            + 'org/good,,\n')
        blobs = {'LICENSE': (20, True), **{f'{n}.py': (128000, True) for n in range(6)}}
        inventories = [dict(blobs=blobs, truncated=False), dict(blobs={'lost.py': (128000, True)}, truncated=False),
                       OSError('fixture'), dict(blobs={'a.py': (128000, True)}, truncated=True)]
        with patch.object(discovery, '_directory', side_effect=inventories):
            report = discovery.discover(inputs, self.folder, register=True, limits=dict(main=5, small=0, large=0))
        ids = report['ids']
        self.assertEqual(len(ids), 5)
        before = self.db.claim([ids[0]], 'fixture')
        self.db.fail_downloads([before], 'fixture cooldown', {ids[0]: 0}, deferred=True)
        first = self.db.claim([ids[0]], 'fixture')
        self.db.execute('UPDATE data_collection_attempt SET requests=1,bytes_in=500 WHERE attempt_id=%s',
                        (first['attempt_id'],))
        self.db.finish(first, 'failed', 'fixture transport')
        self.db.retry(ids[0], 'fixture retry')
        for i, item in enumerate(ids):
            row = self.db.claim([item], 'fixture')
            if i == 4:
                self.db.finish(row, 'failed', 'fixture unavailable')
                continue
            if i == 0:
                self.db.execute('UPDATE data_collection_attempt SET requests=1,bytes_in=17000,rights_requests=1,'
                                'rights_bytes_in=19 WHERE attempt_id=%s', (row['attempt_id'],))
            self.counter.count.return_value = [32768, 32768, 31999, 32000][i]
            raw = f'x = {max(1,i)}'.encode().ljust(128000)
            process(self.db, row, self.counter, lambda db, r: (raw, b'terms', {}))
        result = supply_report(self.db, self.folder)
        json.dumps(result)
        total = result['total']
        self.assertTrue(result['simulation'])
        self.assertEqual(result['project_count'], 6)
        self.assertEqual(result['zero_target_projects'], ['org/zero'])
        self.assertEqual(result['discovery_statuses'], dict(complete=2, duplicate=1, error=2, truncated=1))
        self.assertEqual(total['outcomes'], {'discovery:unsupported_language': 1, 'discovery:limit': 1,
                         'discovery:no_license': 1, 'discovery:truncated': 1, 'unique_text': 1, 'exact_excess': 1,
                         'below_32000': 1, 'boundary': 1, 'failed': 1})
        self.assertEqual((total['registered'], total['complete'], total['counted'], total['failed_no_count']),
                         (5, 4, 4, 1))
        self.assertEqual((total['attempts'], total['retries'], total['network_requests'], total['network_bytes'],
                          total['retry_bytes']), (7, 1, 3, 17519, 17019))
        self.assertEqual(total['deferred_attempts'], 1)
        self.assertEqual(total['rights_cache_hits'], 0)
        # A retry using existing raw material is not a new cache hit, even with inherited evidence.
        self.db.execute("UPDATE data_collection_attempt SET boundary_note=JSON_OBJECT('rights_cache_hit',true), "
                        "requests=IF(item_id=%s,1,0) WHERE item_id IN (%s,%s)", (ids[1], ids[1], ids[2]))
        updated = supply_report(self.db, self.folder)
        self.assertEqual(updated['total']['rights_cache_hits'], 1)
        self.assertEqual(updated['total']['rights_requests'], 1)
        self.assertEqual(updated['total']['network_requests'], 4)
        self.assertEqual(sum(a['rights_cache_hit'] for t in updated['targets'] for a in t['attempts']), 1)
        self.assertEqual(total['pending_merge'], 1)
        for axis in ('channels', 'languages', 'bands'):
            for field in ('discovered', 'unique_texts', 'network_bytes', 'counted'):
                self.assertEqual(sum(s[field] for s in result[axis].values()), total[field])
        number = self.db.items([ids[0]])[0]['text_id']
        dedup.hold(self.db, number, None, 'hot_bucket', 'fixture')
        held = supply_report(self.db, self.folder)['total']
        self.assertEqual((held['pending_human'], held['pending_quality'], held['ready_for_quality']), (1, 2, 0))
        self.assertEqual(held['text_holds'], dict(hot_bucket=1))
        self.db.execute('UPDATE data_candidate SET url="different" WHERE item_id=%s', (ids[0],))
        self.assertEqual(supply_report(self.db, self.folder)['total']['outcomes']['registration_conflict'], 1)

    def test_report_verifies_only_current_passes_and_excludes_stale_licences(self):
        inputs = self.folder / 'projects.csv'
        inputs.write_text(f'project,domain,commit\norg/demo,test,{"a"*40}\n')
        blobs = {'LICENSE': (5, True), **{f'{i}.py': (128000, True) for i in range(6)}}
        with patch.object(discovery, '_directory', return_value=dict(blobs=blobs, truncated=False)):
            ids = discovery.discover(inputs, self.folder, register=True, limits=dict(main=6, small=0, large=0))['ids']
        for i, item in enumerate(ids):
            raw = f'x = {i}'.encode().ljust(128000)
            process(self.db, self.db.claim([item], 'fixture'), self.counter, lambda db, r: (raw, b'terms', {}))
        self.db.execute("UPDATE data_text SET dedup_state='checked'")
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
            result = supply_report(self.db, self.folder)
        self.assertCountEqual([c.args[0] for c in read.call_args_list], [r['rights_location'] for r in rows[:-1]])
        for stats in (result['total'], result['projects'][0]['stats'], result['languages']['Python']):
            self.assertEqual((stats['quality_passed'], stats['selected'], stats['pending_rights']), (1, 1, 5))
            self.assertEqual(stats['rights_issues'], dict(missing=1, missing_or_changed_binding=3))
        self.assertEqual([r['item_id'] for r in result['targets'] if r['quality'] == 'passed'], ids[:1])
        self.assertEqual(len(self.db.query('SELECT * FROM data_selection')), 5)

    def add(self, name, suffix=''):
        raw = (''.join(f'x_{n}=compute(input_{n})\n' for n in range(100)) + '# ' + suffix).encode()
        item = self.db.register(dict(channel='Test', project='fixture', kind='code', native_key=name,
                                url='fixture', rights_url='fixture', domain='Test', primary_language='Python',
                                type='fixture', expected_bytes=len(raw)))
        process(self.db, self.db.claim([item], 'fixture'), self.counter, lambda db, r: (raw, b'terms', {}))
        number = self.db.items([item])[0]['text_id']
        self.db.execute("UPDATE data_text SET dedup_state='checked' WHERE text_id=%s", (number,))
        return item, number

    def quality(self, item, decision='passed'):
        return record_quality(self.db, item, decision, 'fixture', 'synthetic check', self.counter)

    def pair(self, a, b):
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

    def test_all_registered_counts_source_aliases_and_cross_batch_pairs_once(self):
        first, a = self.add('first')
        alias, alias_body = self.add('alias')
        other, b = self.add('other','other')
        self.assertEqual(a, alias_body)
        dedup.dispatch(self.db, {(a,b): dict(logic=1)})
        total = supply_report(self.db)['total']
        self.assertEqual((total['target'], total['registered'], total['unique_texts']), (3, 3, 2))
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
        self.assertEqual(result['status'], 'queued')
        self.assertEqual(result['triage']['review_route'], 'llm_candidate')
        self.assertEqual(summary()['recommended_fraction'], 1)
        self.assertEqual(summary()['pending_recommended'], 1)
        self.assertFalse(self.db.query("SELECT * FROM data_review WHERE check_name IN ('pair_llm_call','pair_model')"))
        for row in self.db.items([first, second]):
            with self.assertRaises(QualityHoldError):
                eligible(self.db, row, require_fresh_quality=False)
        # A note from unrelated evidence must neither double count nor override the current suggestion.
        proof = dict(task_id=result['task_id'], evidence_key='stale', review_route='low_overlap', metrics_complete=True)
        self.db.execute("INSERT INTO data_review(text_id,related_text_id,check_name,result,reason) "
                        "VALUES(%s,%s,'pair_triage','low_overlap',%s)", (a,b,json.dumps(proof)))
        self.assertEqual(summary()['routes'], {'llm_candidate': 1})
        resolve_text(self.db, a, 'independent', 'fixture', 'synthetic test', task_id=result['task_id'])
        self.assertEqual((summary()['recommended'], summary()['pending_recommended']), (1,0))

    def test_model_and_hot_bucket_require_separate_decisions_and_new_quality_for_both_sources(self):
        first, a = self.add('a')
        same, _ = self.add('same')
        other, b = self.add('b', 'other')
        self.quality(first)
        self.quality(same)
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
            eligible(self.db, self.db.items([same])[0])
        with self.assertRaises(QualityHoldError):
            self.quality(other)
        self.assertEqual(self.quality(same)['selected_item_id'], same)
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
