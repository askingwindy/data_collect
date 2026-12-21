"""Priority estimates and primary-key claiming; no business DB or model calls."""
import json
import os
from tempfile import TemporaryDirectory
import time
import unittest
from unittest.mock import patch

from datacollect.pair_priority import rank_tasks, priority_tasks
from datacollect.pair_review import claim
from datacollect.store import Store


def text(n):
    return dict(text_id=n, token_count=32768+n, dedup_state='checked', content_status='pending_model')


def source(n, item=None, note=None):
    return dict(text_id=n, item_id=item or n, status='pending_review', processing_note=json.dumps(note or {}),
                raw_location='raw', rights_location='rights')


def task(n, a, b, **kw):
    return dict(task_id=n, text_id_a=a, text_id_b=b, status='queued', evidence_key=f'pair/{n}', **kw)


def review(n, check, result, proof, *, item=None, a=None, b=None):
    return dict(review_id=n, check_name=check, result=result, reason=json.dumps(proof),
                item_id=item, text_id=a, related_text_id=b)


class PriorityTests(unittest.TestCase):
    def rank(self, tasks, *, sources=None, reviews=(), pairs=None, texts=None):
        numbers = sorted({n for t in tasks for n in (t['text_id_a'], t['text_id_b'])})
        return rank_tasks(tasks, texts or [text(n) for n in numbers], sources or [source(n) for n in numbers],
                          list(reviews), tasks if pairs is None else pairs)

    def test_hub_with_201_pairs_does_not_occupy_release_front(self):
        tasks = [task(n, 1, n+1) for n in range(1, 202)] + [task(999, 1000, 1001)]
        sources = [source(n, note={'semantic_change_review_required': True}) for n in range(2, 203)]
        sources += [source(1), source(1000), source(1001)]
        ranked = self.rank(tasks, sources=sources)
        self.assertEqual((ranked[0]['task_id'], ranked[0]['release_count']), (999, 2))
        self.assertTrue(all(not r['release_count'] for r in ranked[1:]))
        self.assertEqual(ranked[-1]['sides'][0]['open_pairs'], 201)

    def test_all_unfinished_cpu_leased_and_delayed_relations_block(self):
        tasks = [task(1, 1, 2)]
        rows = self.rank(tasks, pairs=tasks + [task(2, 2, 3, due_at='2099')])
        self.assertEqual(rows[0]['release_text_ids'], [1])

    def test_semantic_requires_matching_resolved_observation(self):
        note = dict(semantic_change_review_required=True, anonymization_events=[{'context': 'code'}])
        tasks = [task(1, 1, 2)]
        sources = [source(1, note=note), source(2)]
        observation = review(1, 'semantic_change', 'hold', {'processing_note': note}, item=1)
        resolution = review(2, 'hold_resolution', 'resolved',
                            dict(blocking_review_id=1, item_id=1, reviewer='human', basis='checked'), item=1)
        self.assertEqual(self.rank(tasks, sources=sources)[0]['release_text_ids'], [2])
        self.assertEqual(self.rank(tasks, sources=sources, reviews=[observation])[0]['release_text_ids'], [2])
        self.assertEqual(self.rank(tasks, sources=sources, reviews=[observation, resolution])[0]['release_text_ids'], [1, 2])
        observation['reason'] = '{}'
        self.assertEqual(self.rank(tasks, sources=sources, reviews=[observation, resolution])[0]['release_text_ids'], [2])

    def test_source_holds_require_one_clean_source_and_text_hold_blocks_all(self):
        tasks = [task(1, 1, 2)]
        hold = review(1, 'rights', 'rights_hold', {}, item=1)
        rows = self.rank(tasks, reviews=[hold])
        self.assertEqual(rows[0]['release_text_ids'], [2])
        sources = [source(1), source(1, item=3), source(2)]
        self.assertEqual(self.rank(tasks, sources=sources, reviews=[hold])[0]['release_text_ids'], [1, 2])
        text_hold = review(2, 'hot_bucket', 'hold', {}, a=1)
        self.assertEqual(self.rank(tasks, sources=sources, reviews=[hold, text_hold])[0]['release_text_ids'], [2])

    def test_low_overlap_release_then_risk_and_stale_observation(self):
        tasks = [task(1, 1, 2), task(2, 3, 4), task(3, 5, 6)]
        reviews = [review(1, 'pair_triage', 'risk', dict(task_id=1, strong_risk=True, evidence_key='pair/1'), a=1,b=2),
                   review(2, 'pair_triage', 'low_overlap', dict(task_id=2, evidence_key='pair/2'), a=3,b=4)]
        self.assertEqual([r['task_id'] for r in self.rank(tasks, reviews=reviews)], [2, 1, 3])
        reviews[0]['reason'] = json.dumps(dict(task_id=1, evidence_key='stale', strong_risk=True))
        self.assertEqual([r['task_id'] for r in self.rank(tasks, reviews=reviews)], [2, 3, 1])


    def test_zero_yield_risks_do_not_precede_low_overlap_release(self):
        tasks = [task(1, 1, 2), task(2, 3, 4), task(3, 5, 6), task(4, 7, 8)]
        reviews = [review(1, 'pair_triage', 'risk', dict(task_id=1, evidence_key='pair/1', strong_risk=True), a=1,b=2),
                   review(2, 'pair_triage', 'low_overlap', dict(task_id=2, evidence_key='pair/2', eligible=True), a=3,b=4),
                   review(3, 'pair_triage', 'audit', dict(task_id=3, evidence_key='pair/3', eligible=True, audit_selected=True), a=5,b=6)]
        pairs = tasks + [task(5, 1, 9), task(6, 2, 10)]
        ranked = self.rank(tasks, reviews=reviews, pairs=pairs)
        self.assertEqual([r['task_id'] for r in ranked], [3, 2, 1, 4])
        self.assertEqual(ranked[2]['release_count'], 0)

    def test_source_states_and_current_quality_decisions_do_not_inflate_yield(self):
        tasks = [task(1, 1, 2)]
        for status in ('quality_rejected', 'boundary', 'failed', 'future_unknown'):
            sources = [dict(source(1), status=status), source(2)]
            self.assertEqual(self.rank(tasks, sources=sources)[0]['release_text_ids'], [2])
        for status in ('pending_review', 'duplicate', 'selected'):
            self.assertEqual(self.rank(tasks, sources=[dict(source(1), status=status), source(2)])
                             [0]['release_text_ids'], [1, 2])
        for result in ('passed', 'rejected'):
            quality = review(1, 'independent_quality', result, {}, item=1, a=1)
            ranked = self.rank(tasks, reviews=[quality])[0]
            self.assertEqual(ranked['release_text_ids'], [2])
            self.assertEqual(ranked['sides'][0]['sources'][0]['quality'], result)
            # Old quality bound to a different body must not affect this body.
            quality['text_id'] = 999
            self.assertEqual(self.rank(tasks, reviews=[quality])[0]['release_text_ids'], [1, 2])

    def test_floor_is_inclusive_in_priority_estimates(self):
        ranked = self.rank([task(1,1,2)], texts=[dict(text(1),token_count=31999), dict(text(2),token_count=32000)])
        self.assertEqual(ranked[0]['release_text_ids'], [2])

    def test_stale_quality_pass_after_resolution_requires_new_review(self):
        tasks = [task(1, 1, 2)]
        quality = review(1, 'independent_quality', 'passed', {}, item=1, a=1)
        hold = review(2, 'rights', 'rights_hold', {}, item=1)
        resolved = review(3, 'hold_resolution', 'resolved',
                          dict(blocking_review_id=2, item_id=1, reviewer='human', basis='checked'), item=1)
        ranked = self.rank(tasks, reviews=[quality, hold, resolved])[0]
        self.assertEqual(ranked['release_text_ids'], [1, 2])
        self.assertIsNone(ranked['sides'][0]['sources'][0]['quality'])
        quality['result'] = 'rejected'
        self.assertEqual(self.rank(tasks, reviews=[quality, hold, resolved])[0]['release_text_ids'], [2])

    def test_audit_stratum_remains_low_overlap_and_latest_observation_wins(self):
        tasks = [task(1, 1, 2), task(2, 3, 4)]
        observations = [review(1, 'pair_triage', 'risk',
                               dict(task_id=1, evidence_key='pair/1', strong_risk=True), a=1, b=2),
                        review(2, 'pair_triage', 'audit',
                               dict(task_id=1, evidence_key='pair/1', eligible=True, audit_selected=True), a=1, b=2)]
        first = self.rank(tasks, reviews=observations)[0]
        self.assertEqual(first['task_id'], 1)
        self.assertTrue(first['low_overlap'])
        self.assertTrue(first['audit_selected'])
        self.assertFalse(first['strong_risk'])


@unittest.skipUnless(os.getenv('DATACOLLECT_MYSQL_TESTS') == '1' and
                     os.getenv('DATACOLLECT_DB_NAME') == 'datacollect_engine_test', 'Isolated MySQL only')
class MysqlPriorityTests(unittest.TestCase):
    def setUp(self):
        admin = Store()
        self.addCleanup(admin.close)
        name = f'datacollect_priority_test_{time.time_ns()}'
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
        for a, b in [(1, 2), (3, 4)]:
            self.db.execute('INSERT INTO data_pair_review_task(text_id_a,text_id_b,sha_a,sha_b,evidence_key) '
                            'VALUES(%s,%s,%s,%s,%s)', (a, b, bytes([a])*32, bytes([b])*32, f'pair/{a}'))

    def test_priority_claim_skip_locked_expiry_and_cpu_separation(self):
        other = Store()
        self.addCleanup(other.close)
        self.db.conn.begin()
        self.db.query('SELECT * FROM data_pair_review_task WHERE task_id=1 FOR UPDATE')
        self.assertEqual(claim(other, 'other', priority='release')['task_id'], 2)
        self.db.conn.rollback()
        first = claim(self.db, 'first', priority='release')
        self.assertEqual(first['task_id'], 1)
        self.assertIsNone(claim(other, 'wait', priority='release'))
        self.assertIsNone(claim(other, 'cpu', priority='release', cpu=True))
        self.db.execute('UPDATE data_pair_review_task SET lease_until=NOW(6)-INTERVAL 1 SECOND WHERE task_id=1')
        reclaimed = claim(other, 'reclaim', priority='release')
        self.assertEqual((reclaimed['task_id'], reclaimed['attempt_no']), (1, 2))
        self.db.execute("UPDATE data_pair_review_task SET status='queued_cpu' WHERE task_id=1")
        self.assertEqual(claim(other, 'cpu', priority='release', cpu=True)['task_id'], 1)

    def test_due_and_evidence_filters_and_fifo_remain(self):
        self.db.execute('UPDATE data_pair_review_task SET next_run_at=NOW(6)+INTERVAL 1 HOUR WHERE task_id=1')
        self.db.execute('UPDATE data_pair_review_task SET evidence_key=NULL WHERE task_id=2')
        self.assertEqual(priority_tasks(self.db), [])
        self.assertIsNone(claim(self.db, 'model', priority='release'))
        self.db.execute('UPDATE data_pair_review_task SET next_run_at=NOW(6),evidence_key=%s WHERE task_id=1', ('pair/1',))
        self.assertEqual(claim(self.db, 'fifo')['task_id'], 1)
