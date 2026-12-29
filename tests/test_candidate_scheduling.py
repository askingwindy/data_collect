"""Offline queue scheduling and opt-in window ordering; no MySQL or network."""
import json
import os
from collections import Counter
import unittest
from unittest.mock import Mock, patch

from datacollect.store import Store, collection_kind, order_candidate_window, source_continue_limit, segment_feedback


class QueueFixture(Store):
    def __init__(self, rows):
        self.rows = rows
        self.conn = Mock()
        self.shard_id = 1
        self.worker_index = self._last_source = 0
        self.pages = []
        self.refreshes = []
        self.statements = []
        self.blocked_sources = set()
        self.productive_sources = set()
        self.yield_counts = {}
        self.repo_facts = {}
        self.page_counts = {}
        self.rotations = {}

    def _defer_repo_estimate(self, item_id, repo_meta):
        return False

    def restore_repo_cost(self, **kwargs):
        return 0

    def _source_pr_yield(self, source):
        return self.yield_counts.get(source, (0,0))

    def query(self, sql, args=()):
        self.statements.append((sql, args))
        kind = collection_kind()
        if 'JOIN LATERAL' in sql:
            return [dict(source_id=s) for s in args[0] if s in self.productive_sources]
        if 'LEFT JOIN data_text t' in sql:
            return [r for r in self.rows if r['item_id'] in args[0]]
        if 'JOIN data_text t' in sql:
            return [r for r in self.rows if r['item_id'] in args[0] and r['status'] in ('passed', 'selected')
                    and r.get('text_id') and r.get('winner_item_id') == r['item_id']
                    and r.get('content_status') in ('pending_dedup', 'eligible', 'selected')][:1]
        if 'TIMESTAMPDIFF' in sql:
            eligible = [r.get('next_run_at', 0) for r in self.rows if r['item_id'] in args[0]
                        and r['status'] == 'queued' and (not kind or r['kind'] == kind)]
            return [dict(remaining=min(eligible) * 1_000_000 if eligible else None)]
        if sql.startswith('SELECT source_id,repo_star_sort,'):
            if 'pr_reprobe_at>0' in sql:
                return []
            from datacollect.scheduling import merged_band, star_band
            sources = sorted({r['source_id'] for r in self.rows if r['kind'] == kind
                              and r['status'] == 'queued' and r.get('next_run_at',0)<=0})
            result=[]
            for source in sources:
                fact=self.repo_facts.get(source,{})
                band=star_band(fact.get('stars'))
                merged=fact.get('merged_prs')
                result.append(dict(source_id=source,repo_star_sort=fact.get('stars',-1),
                    repo_star_band='SABCD'.index(band) if band else 5,
                    repo_pr_band=merged_band(merged),
                    repo_pr_sort=merged if type(merged) is int and merged>=0 else -1,
                    pr_priority=fact.get('priority',0),
                    pr_rotation=self.rotations.get(source,0),schedule_at=source))
            def key(row):
                ties=() if kind=='repo' else (row['pr_rotation'],row['pr_priority'])
                return (row['repo_star_band'],-row['repo_pr_sort'],-row['repo_star_sort'],*ties,row['schedule_at'],row['source_id'])
            result.sort(key=key)
            if 'source_id>%s' in sql:
                length=7 if kind!='repo' else 5
                cursor=args[-length:]
                bound=tuple(-v if i in (1,2) else v for i,v in enumerate(cursor))
                result=[row for row in result if key(row)>bound]
            result=result[:32]
            if result:self.pages.append(result)
            return result
        if 'queue_ready_at FROM data_source_registry' in sql:
            sources = sorted({r['source_id'] for r in self.rows if not kind or
                              (r['kind'] == kind and r['status'] == 'queued')})
            cursor = args[3] if 'queue_ready_at>%s' in sql else 0
            result = [dict(source_id=s, queue_ready_at=s) for s in sources if s > cursor][:32]
            self.pages.append(result)
            return result
        if 'SELECT DISTINCT source_id' in sql:
            return [dict(source_id=s) for s in sorted({r['source_id'] for r in self.rows
                                                      if r['item_id'] in args[0]
                                                      and (not kind or r['kind'] == kind)})]
        if 'FROM data_source_registry' in sql:
            if len(args) > 1 and args[0] in self.blocked_sources:
                return []
            return [dict(source_id=args[0],repo_meta=json.dumps(self.repo_facts.get(args[0],{})))]
        if "status='working'" in sql:
            return [r for r in self.rows if r['source_id'] == args[0]
                    and r['status'] == 'working' and r['raw_location'] is None
                    and (len(args)<2 or r['kind']==args[1])][:1]
        if 'SELECT item_id,status,kind' in sql:
            assert 'FORCE INDEX (PRIMARY)' in sql and 'ORDER BY' not in sql
            return self.items(args[0])
        if sql.startswith('SELECT item_id FROM data_candidate ') and 'FOR UPDATE SKIP LOCKED' in sql:
            explicit = 'item_id IN %s' in sql
            return [dict(item_id=r['item_id']) for r in self.rows
                    if r['source_id'] == args[0] and r['status'] == 'queued'
                    and (not kind or r['kind'] == kind)
                    and (not explicit or r['item_id'] in args[1 + bool(kind)])][:args[-1]]
        if 'SELECT item_id,attempts' in sql:
            return self.items(args[0])
        raise AssertionError(sql)

    def execute(self, sql, args=()):
        assert "SET status='working'" in sql, sql
        worker, ids = args
        for row in self.rows:
            if row['item_id'] in ids:
                row.update(status='working', worker=worker, attempts=row['attempts'] + 1)

    def _assign_schedule_page(self, source, ids):
        number=self.page_counts.get(source,0)+1
        self.page_counts[source]=number
        for row in self.rows:
            if row['item_id'] in ids:row['schedule_page']=number
        return number

    def _refresh_source(self, source, **kwargs):
        self.refreshes.append(source)

    def items(self, ids):
        return [dict(r) for r in self.rows if r['item_id'] in ids]


def queued(item, source, *, status='queued', raw_location=None):
    return dict(item_id=item, source_id=source, status=status, raw_location=raw_location,
                kind='pr', boundary_note=None, attempts=0, schedule_page=None)


class CandidateSchedulingTests(unittest.TestCase):
    def test_another_ready_source_is_claimed_without_touching_busy_peers(self):
        rows = [queued(1, 1, status='working'), queued(2, 1), queued(3, 2)]
        db = QueueFixture(rows)
        self.assertEqual([r['item_id'] for r in db.claim_batch(None, 'peer')], [3])
        self.assertEqual((rows[1]['status'], rows[1]['attempts']), ('queued', 0))
        db.conn.rollback.assert_called_once()

    def test_busy_sources_do_not_hide_later_ready_pages(self):
        rows = [queued(s * 2, s, status='working') for s in range(1, 33)]
        rows += [queued(s * 2 + 1, s) for s in range(1, 33)] + [queued(100, 33)]
        db = QueueFixture(rows)
        self.assertEqual([r['item_id'] for r in db.claim_batch(None, 'peer')], [100])
        self.assertEqual([len(p) for p in db.pages], [32, 1])

    def test_only_same_source_or_stale_working_does_not_freeze_independent_items(self):
        rows = [queued(1, 1, status='working'), queued(2, 1)]
        rows[0].update(lease_until='2000-01-01', worker='stopped', attempts=8)
        db = QueueFixture(rows)
        self.assertEqual([r['item_id'] for r in db.claim_batch([1, 2], 'peer')], [2])
        self.assertEqual((rows[0]['status'], rows[0]['worker'], rows[0]['attempts']),
                         ('working', 'stopped', 8))

    def test_retained_work_and_custom_fetchers_do_not_defer(self):
        for retained, bundle in [('raw/1/1.bin', True), (None, False)]:
            with self.subTest(retained=retained, bundle=bundle):
                db = QueueFixture([queued(1, 1, status='working', raw_location=retained),
                                   queued(2, 1), queued(3, 2)])
                self.assertEqual([r['item_id'] for r in db.claim_batch(None, 'peer', bundle=bundle)], [2])
                db.conn.rollback.assert_not_called()

    def test_explicit_subset_is_preserved_on_both_passes(self):
        db = QueueFixture([queued(1, 1, status='working'), queued(2, 1), queued(3, 2)])
        self.assertEqual([r['item_id'] for r in db.claim_batch([2], 'peer')], [2])
        self.assertEqual(db.rows[-1]['status'], 'queued')

    def test_opt_in_ordering_reuses_counts_and_cached_bytes_without_dropping_unknowns(self):
        rows = [dict(item_id=1, boundary_note=None),
                dict(item_id=2, boundary_note=json.dumps({'pull_counts':
                     dict(changed_files=1, additions=1, deletions=0)})),
                dict(item_id=3, boundary_note={'pull_counts':
                     dict(changed_files=8, additions=500, deletions=100)}),
                dict(item_id=4, boundary_note='{bad json')]
        before = json.dumps(rows, sort_keys=True)
        ordered = order_candidate_window(rows)
        self.assertEqual([r['item_id'] for r in ordered], [3, 2, 1, 4])
        signals = {1: dict(post_bytes=160000, path_bytes={'new.py': 160000}, paths=['new.py'])}
        self.assertEqual([r['item_id'] for r in order_candidate_window(rows, signals=signals)], [1, 3, 2, 4])
        self.assertEqual(json.dumps(rows, sort_keys=True), before)
        self.assertEqual({id(r) for r in ordered}, {id(r) for r in rows})

    def test_priority_is_opt_in_and_only_claims_a_bounded_window(self):
        rows = [queued(i, 1) for i in range(1, 7)]
        rows[3]['boundary_note'] = json.dumps({'pull_counts': dict(changed_files=8)})
        for enabled, expected in [('0', [1, 2]), ('1', [4, 1])]:
            db = QueueFixture([dict(r) for r in rows])
            with patch.dict(os.environ, DATACOLLECT_PR_PRIORITY=enabled):
                self.assertEqual([r['item_id'] for r in db.claim_batch(None, 'peer', pr_limit=2)], expected)
            self.assertEqual([r['item_id'] for r in db.rows if r['attempts']], expected if enabled == '0' else [1, 4])
            self.assertEqual(db.rows[-1]['status'], 'queued')

    def test_two_positive_counts_only_defer_the_observed_low_signal_group(self):
        def row(item, **counts):
            return dict(item_id=item, boundary_note={'pull_counts': counts})
        rows = [row(1, changed_files=4, commits=1), row(2),
                row(3, changed_files=4, commits=2), row(4, changed_files=5, commits=1)]
        self.assertEqual([r['item_id'] for r in order_candidate_window(rows)], [4, 3, 2, 1])
        for bad in (None, True, False, 0, -1, 1.5, '1', {}, []):
            for field in ('changed_files', 'commits'):
                counts = dict(changed_files=1, commits=1)
                counts[field] = bad
                unknown = row(2, **counts)
                with self.subTest(field=field, bad=bad):
                    ordered = order_candidate_window([rows[0], unknown])
                    self.assertEqual([r['item_id'] for r in ordered], [2, 1])

    def test_file_byte_and_pagination_hints_remain_stronger_than_dual_counts(self):
        rows = [dict(item_id=1, boundary_note={'pull_counts': dict(changed_files=1, commits=1)}),
                dict(item_id=2, boundary_note={'pull_counts': dict(changed_files=5, commits=2)}),
                dict(item_id=3, boundary_note={'pull_counts': dict(changed_files=101, commits=2)})]
        signals = {1: dict(post_bytes=120000, path_bytes={'large.py': 120000}, paths=['large.py']),
                   3: dict(post_bytes=500000, path_bytes={'bulk.py': 500000}, paths=['bulk.py'])}
        self.assertEqual([r['item_id'] for r in order_candidate_window(rows, signals=signals)], [1, 2, 3])
        self.assertEqual({r['item_id'] for r in order_candidate_window(rows, signals=signals)}, {1, 2, 3})

    def test_global_source_priority_applies_to_both_lanes_but_not_explicit(self):
        for enabled, kind, ids, expected in [('0', 'pr', None, 1), ('1', 'both', None, 1),
                                               ('1', 'repo', None, 1), ('1', 'pr', [1, 2], 1),
                                               ('1', 'pr', None, 1)]:
            with self.subTest(enabled=enabled, kind=kind, ids=ids), patch.dict(
                    os.environ, DATACOLLECT_PR_PRIORITY=enabled, DATACOLLECT_COLLECT_KIND=kind):
                rows = [queued(1, 1), queued(2, 2)]
                if kind == 'repo':
                    for row in rows:
                        row['kind'] = 'repo'
                db = QueueFixture(rows)
                db.productive_sources.add(2)
                self.assertEqual(db.claim_batch(ids, 'worker')[0]['source_id'], expected)
                probes = [sql for sql, _ in db.statements if 'JOIN LATERAL' in sql]
                self.assertEqual(len(probes), 0)

    def test_star_priority_is_stable_across_turns_and_legacy_yield_does_not_override(self):
        with patch.dict(os.environ,DATACOLLECT_COLLECT_KIND='pr'):
            db=QueueFixture([queued(i,i) for i in range(1,5)])
            db.repo_facts={1:{'stars':1000},2:{'stars':50000},3:{'stars':10},4:{'stars':100}}
            db.productive_sources={3,4};db.yield_counts={2:(20,0)}
            ordered=[list(db._ready_sources()) for _ in range(4)]
            self.assertEqual(ordered,[[2,1,4,3]]*4)
            self.assertFalse(any('JOIN LATERAL' in sql for sql,_ in db.statements))

    def test_exact_stars_precede_rotation_and_feedback_within_same_band(self):
        with patch.dict(os.environ,DATACOLLECT_COLLECT_KIND='pr'):
            db=QueueFixture([queued(i,i) for i in range(1,5)])
            db.repo_facts={1:{'stars':1000000,'priority':5},
                           2:{'stars':900000,'priority':0},
                           3:{'stars':500000,'priority':5},
                           4:{'stars':1000,'priority':0}}
            db.rotations={1:8,2:1,3:0}
            self.assertEqual(list(db._ready_sources()),[1,2,3,4])
            self.assertEqual(db.claim_batch(None,'worker')[0]['source_id'],1)

    def test_equal_stars_rank_pr_volume_before_rotation_and_feedback(self):
        with patch.dict(os.environ,DATACOLLECT_COLLECT_KIND='pr'):
            db=QueueFixture([queued(i,i) for i in range(1,5)])
            db.repo_facts={1:{'stars':1000000,'priority':0,'merged_prs':20001},
                           2:{'stars':1000000,'priority':5,'merged_prs':20001},
                           3:{'stars':1000000,'priority':0,'merged_prs':1},
                           4:{'stars':1000000,'priority':0,'merged_prs':20001}}
            db.rotations={1:2,2:0,3:0,4:0}
            self.assertEqual(list(db._ready_sources()),[4,2,1,3])

    def test_exact_merged_count_precedes_conflicting_stars_in_both_lanes(self):
        for kind in ('pr','repo'):
            with self.subTest(kind=kind), patch.dict(os.environ,DATACOLLECT_COLLECT_KIND=kind):
                rows=[dict(queued(i,i),kind=kind) for i in range(1,7)]
                db=QueueFixture(rows)
                db.repo_facts={1:dict(stars=90000,merged_prs=1001),
                               2:dict(stars=50000,merged_prs=4999),
                               3:dict(stars=70000,merged_prs=4999),
                               4:dict(stars=100000,merged_prs=1),
                               5:dict(stars=90000),
                               6:dict(stars=50000,merged_prs=0)}
                self.assertEqual(list(db._ready_sources()),[4,3,2,1,6,5])

    def test_keyset_keeps_exact_merged_and_star_order_after_more_than_one_page(self):
        for kind in ('pr','repo'):
            with self.subTest(kind=kind), patch.dict(os.environ,DATACOLLECT_COLLECT_KIND=kind):
                db=QueueFixture([dict(queued(i,i),kind=kind) for i in range(1,71)])
                db.repo_facts={i:{'stars':1000000-i%7,'merged_prs':5001+i%11,'priority':i%3}
                               for i in range(1,71)}
                db.rotations={i:i%5 for i in range(1,71)}
                expected=sorted(range(1,71),key=lambda i:(-(5001+i%11),-(1000000-i%7),
                                *((i%5,i%3) if kind=='pr' else ()),i))
                self.assertEqual(list(db._ready_sources()),expected)
                self.assertEqual([len(page) for page in db.pages],[32,32,6])
                followups=[(sql,args) for sql,args in db.statements if 'source_id>%s' in sql]
                self.assertEqual(len(followups),2)
                self.assertTrue(all('repo_pr_sort<%s' in sql and 'repo_star_sort<%s' in sql
                                    for sql,_ in followups))
                if kind=='pr':
                    self.assertTrue(all('repo_star_sort=%s AND pr_rotation>%s' in sql
                                        for sql,_ in followups))

    def test_custom_single_claim_and_single_source_skip_output_probes(self):
        with patch.dict(os.environ, DATACOLLECT_PR_PRIORITY='1', DATACOLLECT_COLLECT_KIND='pr'):
            db = QueueFixture([queued(1, 1), queued(2, 2)])
            db.productive_sources.add(2)
            self.assertEqual(db.claim_batch(None, 'custom', bundle=False)[0]['source_id'], 1)
            self.assertFalse(any('JOIN LATERAL' in sql for sql, _ in db.statements))
            db = QueueFixture([queued(1, 1)])
            self.assertEqual(list(db._ready_sources(prioritize=True)), [1])
            self.assertFalse(any('JOIN LATERAL' in sql for sql, _ in db.statements))

    def test_source_output_ranking_keeps_exact_page_cursor_and_bounded_probes(self):
        with patch.dict(os.environ, DATACOLLECT_PR_PRIORITY='1', DATACOLLECT_COLLECT_KIND='pr'):
            db = QueueFixture([queued(i, i) for i in range(1, 36)])
            db.productive_sources.update((31, 35))
            db.repo_facts={31:{'stars':1000},35:{'stars':1000}}
            ordered = list(db._ready_sources(prioritize=True))
            self.assertEqual(ordered[:2], [31, 35])
            self.assertEqual(sorted(ordered), list(range(1, 36)))
            self.assertEqual([len(p) for p in db.pages], [32, 3])
            scheduling = [(sql, args) for sql, args in db.statements if 'FORCE INDEX (pr_star_queue)' in sql]
            self.assertTrue(all('ORDER BY repo_star_band,repo_pr_sort DESC,repo_star_sort DESC,pr_rotation,pr_priority,pr_queue_at,source_id LIMIT 32' in sql for sql, _ in scheduling))
            # Output verification stays bounded, but happens when updating a
            # materialized hint rather than for every queue page at claim time.
            self.assertEqual(db._productive_sources([31, 35]), {31, 35})
            probes = [(sql, args) for sql, args in db.statements if 'JOIN LATERAL' in sql]
            self.assertEqual([len(args[0]) for _, args in probes], [2])
            self.assertTrue(all('FORCE INDEX (by_source_kind)' in sql and 'LIMIT 32' in sql
                                and "b.status='internal_verified'" in sql
                                and 'c.item_id=recent.winner_item_id' in sql
                                and 'c.text_id=recent.text_id' in sql
                                and 'c.source_id=s.source_id' in sql
                                and "recent.dedup_state='checked'" in sql for sql, _ in probes))

    def test_priority_does_not_cross_repo_or_retained_original(self):
        for middle in [dict(kind='repo'), dict(raw_location='raw/2/1.bin')]:
            db = QueueFixture([queued(i, 1) for i in range(1, 5)])
            db.rows[1].update(middle)
            db.rows[2]['boundary_note'] = json.dumps({'pull_counts': dict(changed_files=8)})
            with patch.dict(os.environ, DATACOLLECT_PR_PRIORITY='1'):
                self.assertEqual([r['item_id'] for r in db.claim_batch(None, 'peer', pr_limit=2)], [1])
            self.assertEqual(db.rows[1]['status'], 'queued')

    def test_collection_kind_is_optional_and_bypasses_other_kind_head(self):
        rows = [dict(queued(1, 1), kind='repo'), queued(2, 1), queued(3, 2)]
        for kind, expected in [('both', 1), ('pr', 2), ('repo', 1)]:
            for ids in (None, [1, 2, 3]):
                with self.subTest(kind=kind, ids=ids), patch.dict(os.environ, DATACOLLECT_COLLECT_KIND=kind):
                    db = QueueFixture([dict(r) for r in rows])
                    self.assertEqual([r['item_id'] for r in db.claim_batch(ids, 'worker')], [expected])
                    self.assertEqual(sum(r['attempts'] for r in db.rows), 1)

    def test_kind_absence_does_not_refresh_other_queues_or_keep_waiting(self):
        db = QueueFixture([dict(queued(i, i), kind='repo', next_run_at=600) for i in range(1, 101)])
        with patch.dict(os.environ, DATACOLLECT_COLLECT_KIND='pr'):
            self.assertEqual(db.claim_batch(None, 'worker'), [])
            self.assertEqual(db.claim_batch(list(range(1, 101)), 'worker'), [])
            self.assertIsNone(db.queued_delay(list(range(1, 101))))
        self.assertEqual(db.refreshes, [])
        self.assertEqual(sum(r['attempts'] for r in db.rows), 0)
        probes = [sql for sql, _ in db.statements if 'EXISTS' in sql]
        self.assertEqual(len(probes), 0)
        self.assertEqual(sum('FORCE INDEX (pr_star_queue)' in sql for sql, _ in db.statements), 2)

    def test_repo_lane_probes_existing_native_object_index(self):
        db = QueueFixture([dict(queued(1, 1), kind='repo'), queued(2, 1)])
        with patch.dict(os.environ, DATACOLLECT_COLLECT_KIND='repo'):
            self.assertEqual([r['item_id'] for r in db.claim_batch(None, 'worker')], [1])
        sql = [s for s, _ in db.statements if 'FORCE INDEX (repo_star_queue)' in s][0]
        self.assertIn('repo_queue_at<=NOW(6)', sql)
        sql = next(s for s, _ in db.statements if 'FOR UPDATE SKIP LOCKED' in s and 'data_candidate' in s)
        self.assertIn('FORCE INDEX (native_object)', sql)
        self.assertNotIn('boundary_note', sql)
        self.assertTrue(any('FORCE INDEX (PRIMARY)' in s and 'boundary_note' in s for s, _ in db.statements))

    @staticmethod
    def settle(db, claimed, *, profitable=False, content_status='pending_dedup', winner=True):
        ids = {r['item_id'] for r in claimed}
        for row in db.rows:
            if row['item_id'] in ids:
                row.update(status='passed' if profitable else 'rejected',
                           text_id=row['item_id'] if profitable else None,
                           winner_item_id=row['item_id'] if winner else 99999,
                           content_status=content_status)

    def test_profitable_source_continues_then_yields_at_limit(self):
        db = QueueFixture([queued(i, 1 if i <= 30 else 2) for i in range(1, 61)])
        with patch.dict(os.environ, DATACOLLECT_SOURCE_CONTINUE='20'):
            sources = []
            for _ in range(3):
                claimed = db.claim_batch(list(range(1, 61)), 'worker', pr_limit=10)
                self.assertEqual(len(claimed), 10)
                sources.append(claimed[0]['source_id'])
                self.settle(db, claimed, profitable=True)
        self.assertEqual(sources, [1, 1, 2])
        profits = [(s, a) for s, a in db.statements if 'JOIN data_text' in s]
        self.assertEqual(len(profits), 1)
        self.assertEqual(len(profits[0][1][0]), 10)

    def test_continuation_never_exceeds_configured_burst_on_partial_batch(self):
        db = QueueFixture([queued(i, 1 if i <= 30 else 2) for i in range(1, 61)])
        with patch.dict(os.environ, DATACOLLECT_SOURCE_CONTINUE='15'):
            sizes, sources = [], []
            for _ in range(3):
                claimed = db.claim_batch(None, 'worker', pr_limit=10)
                sizes.append(len(claimed))
                sources.append(claimed[0]['source_id'])
                self.settle(db, claimed, profitable=True)
        self.assertEqual(sizes, [10, 5, 10])
        self.assertEqual(sources, [1, 1, 2])

    def test_no_profit_duplicate_or_held_text_gives_other_source_a_turn(self):
        for content_status, winner in [('pending_review', True), ('held', True), ('rejected', True),
                                        ('dup_rejected', True), ('pending_dedup', False)]:
            with self.subTest(content_status=content_status, winner=winner), patch.dict(
                    os.environ, DATACOLLECT_SOURCE_CONTINUE='100'):
                db = QueueFixture([queued(i, 1 if i <= 20 else 2) for i in range(1, 41)])
                first = db.claim_batch(None, 'worker', pr_limit=10)
                self.settle(db, first, profitable=True, content_status=content_status, winner=winner)
                self.assertEqual(db.claim_batch(None, 'worker', pr_limit=10)[0]['source_id'], 2)

    def test_positive_feedback_states_are_actual_existing_states(self):
        for state in ('pending_dedup', 'eligible', 'selected'):
            with self.subTest(state=state), patch.dict(os.environ, DATACOLLECT_SOURCE_CONTINUE='100'):
                db = QueueFixture([queued(i, 1 if i <= 20 else 2) for i in range(1, 41)])
                first = db.claim_batch(None, 'worker', pr_limit=10)
                self.settle(db, first, profitable=True, content_status=state)
                self.assertEqual(db.claim_batch(None, 'worker', pr_limit=10)[0]['source_id'], 1)

    def test_explicit_hundred_per_source_finishes_zero_and_positive_yield_in_ten_batches(self):
        for profitable in (False, True):
            with self.subTest(profitable=profitable), patch.dict(os.environ, DATACOLLECT_SOURCE_CONTINUE='100',
                                                               DATACOLLECT_SOURCE_YIELD_FEEDBACK='1'):
                db = QueueFixture([queued(i, 1 if i <= 100 else 2) for i in range(1, 201)])
                completed, batches = [], Counter()
                while claimed := db.claim_batch(list(range(1, 201)), 'worker', pr_limit=10):
                    self.assertEqual(len(claimed), 10)
                    completed.extend(r['item_id'] for r in claimed)
                    batches[claimed[0]['source_id']] += 1
                    self.settle(db, claimed, profitable=profitable)
                self.assertEqual(sorted(completed), list(range(1, 201)))
                self.assertEqual(batches, {1: 10, 2: 10})
                self.assertFalse(db._explicit_claim)
                # The real refresh does not apply an hour delay to this finite scope.
                actual = object.__new__(Store)
                actual.conn = Mock(server_status=1)  # The caller already owns the source transaction.
                actual._explicit_claim = True
                actual.query = Mock(return_value=[dict(queued=1, ready_at=None)])
                actual.execute = Mock()
                actual._source_pr_yield = Mock(side_effect=AssertionError('No full-source feedback scan'))
                actual._refresh_source(1)
                self.assertNotIn('3600', actual.execute.call_args.args[0])

    def test_continuation_respects_source_due_state_and_busy_peer(self):
        for profitable in (False, True):
            with self.subTest(profitable=profitable), patch.dict(os.environ, DATACOLLECT_SOURCE_CONTINUE='100'):
                db = QueueFixture([queued(i, 1) for i in range(1, 21)])
                first = db.claim_batch(None, 'worker', pr_limit=10)
                self.settle(db, first, profitable=profitable)
                db.blocked_sources.add(1)
                self.assertEqual(db.claim_batch(None, 'worker', pr_limit=10), [])
                guarded = [s for s, a in db.statements if 'FOR UPDATE SKIP LOCKED' in s
                           and 'FROM data_source_registry' in s and len(a) > 1]
                self.assertTrue(guarded)
                self.assertIn("queue_ready_at<=NOW(6)", guarded[-1])
        with patch.dict(os.environ, DATACOLLECT_SOURCE_CONTINUE='100'):
            db = QueueFixture([queued(i, 1 if i <= 20 else 2) for i in range(1, 41)])
            first = db.claim_batch(None, 'worker', pr_limit=10)
            self.settle(db, first, profitable=True)
            db.rows.append(queued(1000, 1, status='working'))
            self.assertEqual(db.claim_batch(None, 'worker', pr_limit=10)[0]['source_id'], 2)

    def test_repeated_completed_files_rotate_without_rejecting_or_hiding_queue(self):
        db = QueueFixture([queued(i, 1 if i <= 40 else 2) for i in range(1, 61)])
        with patch.dict(os.environ, DATACOLLECT_SOURCE_CONTINUE='100'):
            for _ in range(2):
                rows = db.claim_batch(None, 'worker', pr_limit=10)
                self.assertEqual(rows[0]['source_id'], 1)
                self.settle(db, rows, profitable=True)
                for row in db.rows:
                    if row['item_id'] in {r['item_id'] for r in rows}:
                        row['processing_note'] = json.dumps({'assembly': {'parts': [
                            {'role': 'post-file', 'path': 'shared.py'},
                            {'role': 'patch', 'path': str(row['item_id'])}]}})
            self.assertEqual(db.claim_batch(None, 'worker', pr_limit=10)[0]['source_id'], 2)
            self.assertTrue(all(r['status'] == 'passed' for r in db.rows[:20]))
            self.assertTrue(all(r['status'] == 'queued' for r in db.rows[20:40]))

    def test_declining_segment_rotates_with_full_batch_and_unknown_paths_remain_explorable(self):
        db = QueueFixture([queued(i, 1 if i <= 40 else 2) for i in range(1, 61)])
        with patch.dict(os.environ, DATACOLLECT_SOURCE_CONTINUE='100'):
            first = db.claim_batch(None, 'worker', pr_limit=10)
            self.settle(db, first, profitable=True)
            second = db.claim_batch(None, 'worker', pr_limit=10)
            self.settle(db, second, profitable=False)
            self.settle(db, second[:2], profitable=True)
            third = db.claim_batch(None, 'worker', pr_limit=10)
            self.assertEqual(len(third), 10)
            self.assertEqual(third[0]['source_id'], 2)
            # The decision used one bounded primary-key query per segment.
            probes = [(sql, args) for sql, args in db.statements if 'LEFT JOIN data_text' in sql]
            self.assertEqual([len(args[0]) for _, args in probes], [10, 10])

    def test_first_zero_segment_does_not_abandon_later_productive_candidates(self):
        db = QueueFixture([queued(i, 1 if i <= 30 else 2) for i in range(1, 51)])
        with patch.dict(os.environ, DATACOLLECT_SOURCE_CONTINUE='100'):
            first = db.claim_batch(None, 'worker', pr_limit=10)
            self.settle(db, first)
            other = db.claim_batch(None, 'worker', pr_limit=10)
            self.assertEqual(other[0]['source_id'], 2)
            self.settle(db, other)
            later = db.claim_batch(None, 'worker', pr_limit=10)
            self.assertEqual(later[0]['source_id'], 1)
            self.settle(db, later, profitable=True)
            self.assertEqual(db.claim_batch(None, 'worker', pr_limit=10)[0]['source_id'], 1)

    def test_path_hint_is_exact_and_does_not_treat_patch_or_missing_paths_as_covered(self):
        rows = [dict(item_id=1, status='passed', text_id=1, winner_item_id=1,
                     content_status='eligible', processing_note={'assembly': {'parts': [
                         {'role': 'patch', 'path': 'new.py'},
                         {'role': 'post-file', 'path': 'Core.py'}]}}),
                dict(item_id=2, status='selected', text_id=2, winner_item_id=2,
                     content_status='selected', processing_note=None)]
        result = segment_feedback(rows, {'core.py'})
        self.assertEqual(result['novel'], 2)
        self.assertEqual(result['covered'], {'Core.py', 'core.py'})
        self.assertEqual(segment_feedback(rows[:1], {'Core.py'})['novel'], 0)

    def test_sorting_consumes_oldest_even_with_continuous_stronger_arrivals(self):
        rows = [queued(i, 1) for i in range(1, 9)]
        for row in rows[1:]:
            row['boundary_note'] = json.dumps({'pull_counts': {'changed_files': 8}})
        db = QueueFixture(rows)
        with patch.dict(os.environ, DATACOLLECT_PR_PRIORITY='1'):
            claimed = db.claim_batch(None, 'worker', pr_limit=2)
        self.assertIn(1, [r['item_id'] for r in claimed])
        self.assertEqual(len(claimed), 2)

    def test_adaptive_smaller_batch_keeps_oldest_after_signal_ordering(self):
        rows = [queued(i, 1) for i in range(1, 41)]
        for row in rows[1:]:
            row['boundary_note'] = json.dumps({'pull_counts': {'changed_files': 8}})
        db = QueueFixture(rows)
        with patch.dict(os.environ, DATACOLLECT_PR_PRIORITY='1'), patch(
                'datacollect.store.pr_batch_size', side_effect=lambda rows=None: 10 if rows is None else 2):
            claimed = db.claim_batch(None, 'worker', pr_limit=None)
        self.assertEqual(len(claimed), 2)
        self.assertIn(1, [r['item_id'] for r in claimed])
        probe = [args for sql, args in db.statements if 'FOR UPDATE SKIP LOCKED' in sql and 'data_candidate' in sql]
        self.assertEqual(probe[0][-1], 100)

    def test_candidate_known_signals_can_deprioritize_only_known_covered_paths(self):
        rows = [dict(item_id=1, boundary_note={'pull_signals': dict(
                    post_bytes=200000, path_bytes={'old.py': 200000}, paths=['old.py'])}),
                dict(item_id=2, boundary_note={'pull_signals': dict(
                    post_bytes=150000, path_bytes={'new.py': 150000}, paths=['new.py'])}),
                dict(item_id=3, boundary_note=None)]
        self.assertEqual([r['item_id'] for r in order_candidate_window(rows, covered_paths={'old.py'})],
                         [2, 1, 3])

    def test_priority_historical_output_cannot_override_recent_zero_length_trial(self):
        db = QueueFixture([queued(i, 1 if i <= 30 else 2) for i in range(1,61)])
        db.productive_sources = {1}
        db.yield_counts = {1: (20,0)}
        with patch.dict(os.environ, DATACOLLECT_COLLECT_KIND='pr', DATACOLLECT_PR_PRIORITY='1',
                        DATACOLLECT_SOURCE_YIELD_FEEDBACK='1', DATACOLLECT_SOURCE_CONTINUE='100'):
            first = db.claim_batch(None, 'worker', pr_limit=10)
            self.assertEqual(first[0]['source_id'], 1)
            self.settle(db, first, profitable=False)
            self.assertEqual(len([r for r in db.rows if r['source_id']==1 and r['status']=='queued']), 20)
            # Exploratory turns still reach the deprioritized repository.
            db._source_rank_turn = 3
            self.assertIn(1, list(db._ready_sources(prioritize=True)))
        self.assertEqual(sum(r['attempts'] for r in db.rows if r['source_id']==1), 10)

    def test_large_slim_batch_never_exceeds_twenty_and_continuation_rotates_zero_output(self):
        db = QueueFixture([queued(i, 1 if i <= 40 else 2) for i in range(1,81)])
        with patch.dict(os.environ, DATACOLLECT_PR_SLIM='1', DATACOLLECT_SOURCE_CONTINUE='100',
                        DATACOLLECT_COLLECT_KIND='pr', DATACOLLECT_PR_PRIORITY='1'):
            with self.assertRaises(ValueError):
                db.claim_batch(None, 'worker', pr_limit=21)
            first = db.claim_batch(None, 'worker', pr_limit=20)
            self.assertEqual(len(first),20)
            self.settle(db, first, profitable=False)
            self.assertEqual(db.claim_batch(None,'worker',pr_limit=20)[0]['source_id'],1)

    def test_invalid_lane_and_continuation_settings_fail_before_claim(self):
        for value in ('0', 'other', 'PR'):
            with patch.dict(os.environ, DATACOLLECT_COLLECT_KIND=value), self.assertRaises(ValueError):
                collection_kind()
        for value in ('-1', '101', '1.5', ''):
            with patch.dict(os.environ, DATACOLLECT_SOURCE_CONTINUE=value), self.assertRaises(ValueError):
                source_continue_limit()


class MixedQueueStreamTests(unittest.TestCase):
    def test_mixed_local_only_omits_null_kind_and_repo_reprobe(self):
        db = object.__new__(Store)
        db.shard_id = 1
        db.worker_index = 0
        db.query = Mock(return_value=[])
        self.assertEqual(list(db._ranked_sources(None, include_empty=True, local_only=True)), [])
        calls = db.query.call_args_list
        self.assertEqual(len(calls), 5)
        repo = [call for call in calls if 'FORCE INDEX (repo_star_queue)' in call.args[0]]
        self.assertEqual(len(repo), 1)
        self.assertTrue(all('q.kind=%s' not in call.args[0] and None not in call.args[1] for call in calls))

    def test_repo_stream_uses_constant_pr_ties_when_merged(self):
        db = object.__new__(Store)
        db.worker_index = 0
        def stream(lane, **kwargs):
            if kwargs.get('reprobe'):
                return iter(())
            ids = [1, 3] if lane == 'repo_queue' else [2, 4]
            return iter(dict(source_id=sid, repo_star_band=2, repo_pr_band=1, repo_pr_sort=10001,
                             repo_star_sort=10000, pr_rotation=100 if lane == 'repo_queue' else 0,
                             pr_priority=5 if lane == 'repo_queue' else 0,
                             schedule_at=sid, lane=lane) for sid in ids)
        db._schedule_stream = stream
        self.assertEqual(list(db._ranked_sources(None)), [1, 2, 3, 4])

    def test_both_merges_repo_queue_refill_and_reprobe_by_exact_merged_count(self):
        db = object.__new__(Store)
        db.worker_index = 0
        # All PR counts share their former volume band. Star order conflicts
        # across streams, so an unchanged heap merge would return the wrong ID.
        streams = {
            ('repo_queue',False): [(1,1001,90000),(6,1001,80000)],
            ('pr_queue',False): [(2,4999,50000),(7,1001,70000)],
            ('pr_queue',True): [(3,4500,60000)],
            ('pr_refill',False): [(4,4000,65000)],
            ('pr_refill',True): [(5,4000,55000)],
        }
        def stream(lane, **kwargs):
            return iter(dict(source_id=sid,repo_star_band=1,repo_pr_sort=merged,
                             repo_pr_band=3,repo_star_sort=stars,pr_rotation=0,
                             pr_priority=0,schedule_at=sid,lane=lane)
                        for sid,merged,stars in streams[(lane,kwargs['reprobe'])])
        db._schedule_stream = stream
        self.assertEqual(list(db._ranked_sources(None,include_empty=True)),[2,3,4,5,1,6,7])


if __name__ == '__main__':
    unittest.main()
