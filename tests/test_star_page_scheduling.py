"""Star ordering and page feedback, in disposable databases and pure policy cases."""
import json
from hashlib import sha256
import os
import time
import unittest
from unittest.mock import patch

from datacollect.github_native import candidate
from datacollect import github_native as gh
from datacollect.scheduling import evaluate, page_feedback, merged_band, star_band, settings
from datacollect.store import Store, TaskOwnershipError
from tests.assembly_fixtures import independent_commit


class PagePolicyTests(unittest.TestCase):
    config = dict(validation_pages=5, rolling_pages=5, reevaluate_pages=1, reprobe_seconds=100)

    def page(self, accepted=0, rejected=100, pending=0, failed=0):
        return dict(size=accepted+rejected+pending+failed, accepted=accepted, rejected=rejected,
                    pending=pending, failed=failed, effective=accepted+rejected)

    def decision(self, stars, rate, **kwargs):
        return evaluate(stars, [self.page(rate, 100-rate)] * 5, pages_seen=5,
                        config=self.config, now=1000, **kwargs)

    def test_exact_star_and_strict_merged_boundaries_unknown_distinct_from_zero(self):
        self.assertEqual([star_band(x) for x in (None, 0, 999, 1000, 10000, 50000, 100000)],
                         [None, 'D', 'D', 'C', 'B', 'A', 'S'])
        self.assertEqual([merged_band(x) for x in (None, 0, 1, 1000, 1001, 5001, 10001, 20001)],
                         [5, 6, 4, 4, 3, 2, 1, 0])

    def test_five_page_floor_and_tail_history_exhaustion(self):
        for count in range(5):
            result = evaluate(1000, [self.page()] * count, pages_seen=count, config=self.config)
            self.assertEqual(result['state'], 'validation')
        result = evaluate(1000, [self.page(rejected=7)], pages_seen=1, exhausted=True,
                          config=self.config, now=1000)
        self.assertEqual((result['size'], result['rate'], result['state']), (7, 0, 'paused'))

    def test_high_star_zero_gets_an_extra_five_then_recoverable_pause(self):
        first = self.decision(100000, 0)
        self.assertEqual((first['state'], first['zero_probe_until']), ('extra_validation', 10))
        for count in (6, 9):
            self.assertEqual(evaluate(100000, [self.page()] * 5, pages_seen=count,
                previous=first, config=self.config)['state'], 'extra_validation')
        last = evaluate(100000, [self.page()] * 5, pages_seen=10, previous=first,
                        config=self.config, now=1000)
        self.assertEqual((last['state'], last['retry_at']), ('paused', 1100))
        self.assertEqual(self.decision(10000, 0)['state'], 'later')
        self.assertEqual(self.decision(1000, 0)['state'], 'paused')

    def test_positive_rates_map_all_star_tiers(self):
        self.assertEqual([self.decision(s, 15)['state'] for s in (100000,10000,1000,0)], ['deep']*4)
        self.assertEqual([self.decision(s, 10)['state'] for s in (100000,10000,1000,0)],
                         ['deep','deep','priority','priority'])
        self.assertEqual([self.decision(s, 5)['state'] for s in (100000,10000,1000,0)],
                         ['deep','priority','normal','normal'])
        self.assertEqual([self.decision(s, 1)['state'] for s in (100000,10000,1000,0)],
                         ['priority','normal','later','later'])

    def test_pending_and_failed_are_not_negative_or_fake_output(self):
        rows = [dict(item_id=1, status='passed', content_status='eligible'),
                dict(item_id=2, status='failed'), dict(item_id=3, status='needs_review'),
                dict(item_id=4, status='rejected')]
        feedback = page_feedback(rows + rows)
        self.assertEqual((feedback['size'], feedback['accepted'], feedback['rejected'],
                          feedback['pending'], feedback['failed']), (4,0,1,2,1))
        result = evaluate(1000, [self.page(rejected=499,pending=1)], pages_seen=5,config=self.config)
        self.assertIsNone(result['rate'])
        self.assertEqual(result['state'], 'later')
        self.assertEqual(result['retry_at'], 0)
        self.assertEqual(evaluate(0, [self.page(rejected=0,failed=100)], pages_seen=5,
                                  config=self.config)['state'], 'awaiting_feedback')
        partial=evaluate(100000,[self.page(accepted=1,rejected=0,pending=99)],pages_seen=5,config=self.config)
        self.assertEqual((partial['state'],partial['rate'],partial['effective_rate']),('priority',1,100))

    def test_only_winner_in_internal_verified_package_counts_as_output(self):
        row = dict(item_id=1,status='selected',winner_item_id=1,dedup_state='checked',
                   content_status='selected',batch_status='internal_verified')
        self.assertEqual(page_feedback([row])['accepted'],1)
        for key,value in [('winner_item_id',2),('dedup_state','pending'),
                          ('batch_status','exported'),('content_status','eligible')]:
            self.assertEqual(page_feedback([dict(row,**{key:value})])['accepted'],0)

    def test_page_size_accepts_one_through_hundred_and_rejects_invalid_values(self):
        for value in ('0','101','-1','1.5','', 'True'):
            with self.subTest(value=value), patch.dict(os.environ,DATACOLLECT_PR_PAGE_SIZE=value):
                with self.assertRaisesRegex(ValueError,'PR_PAGE_SIZE'):settings()
        for value in ('1','100'):
            with patch.dict(os.environ,DATACOLLECT_PR_PAGE_SIZE=value):
                self.assertEqual(settings()['page_size'],int(value))

    def test_configured_graphql_page_size_keeps_real_cursor_pagination(self):
        def repository(number, more, cursor):
            pr=dict(number=number,title='Implement feature',mergedAt='2020-01-01T00:00:00Z',
                    headRefOid='a'*40,additions=100,deletions=0,changedFiles=2,body='feature')
            return dict(id='R_fixture',nameWithOwner='fixture/page',isPrivate=False,isFork=False,
                isMirror=False,pullRequests=dict(nodes=[pr],totalCount=2,
                pageInfo=dict(hasNextPage=more,endCursor=cursor)))
        with patch.dict(os.environ,DATACOLLECT_PR_PAGE_SIZE='1'), patch.object(gh,'graphql',
                side_effect=[dict(node=repository(2,True,'next')),dict(node=repository(1,False,None))]) as request:
            first=gh.merged_pr_page('fixture/page',repository_id='R_fixture')
            last=gh.merged_pr_page('fixture/page',first['next_cursor'],repository_id='R_fixture')
            self.assertEqual([first['rows'][0]['native_key'],last['rows'][0]['native_key']],['pull/2','pull/1'])
            self.assertTrue(last['exhausted'])
            self.assertTrue(all('first:1,' in call.args[0] for call in request.call_args_list))
            self.assertEqual(request.call_args.kwargs['after'],'next')

    def test_selected_dedup_winners_get_only_bounded_package_grace(self):
        winner=dict(item_id=1,status='selected',winner_item_id=1,dedup_state='checked',
                    content_status='selected',batch_status=None)
        page=dict(page=5,**page_feedback([dict(winner,item_id=i,winner_item_id=i) for i in range(1,16)] +
                    [dict(item_id=i,status='rejected') for i in range(16,101)]))
        first=evaluate(1000,[page]*5,pages_seen=5,config=self.config)
        self.assertEqual((first['state'],first['accepted'],first['awaiting_package']),('awaiting_package',0,75))
        self.assertTrue(first['continuous'])
        during=evaluate(1000,[page]*5,pages_seen=9,previous=first,config=self.config)
        self.assertEqual((during['state'],during['verification_lag_pages']),('awaiting_package',4))
        expired=evaluate(1000,[page]*5,pages_seen=10,previous=during,config=self.config)
        self.assertFalse(expired['continuous'])
        self.assertEqual(expired['verification_lag_pages'],5)
        self.assertNotEqual(expired['state'],'deep')
        for changes in ({'winner_item_id':99},{'dedup_state':'pending'},
                        {'content_status':'eligible'},{'status':'needs_review'},
                        {'batch_status':'correction_required'},{'status':'failed'}):
            feedback=page_feedback([dict(winner,**changes)])
            self.assertEqual(feedback['awaiting_package'],0)
        checked=dict(page=10,**page_feedback([dict(winner,batch_status='internal_verified')]))
        recovered=evaluate(1000,[checked],pages_seen=10,previous=expired,config=self.config)
        self.assertEqual((recovered['state'],recovered['accepted']),('deep',1))

    def test_partial_package_feedback_does_not_restart_the_grace_window(self):
        page=self.page(accepted=0,rejected=85,pending=15) | dict(awaiting_package=15,page=5)
        previous=evaluate(1000,[page]*5,pages_seen=5,config=self.config)
        for number in range(6,11):
            partial=page | dict(page=number,accepted=1,rejected=84,effective=85,
                                pending=15,awaiting_package=15)
            previous=evaluate(1000,[partial]*5,pages_seen=number,previous=previous,config=self.config)
            self.assertEqual(previous['package_wait_since'],5)
            self.assertEqual(previous['verification_lag_pages'],number-5)
            if number<10:self.assertTrue(previous['continuous'])
        self.assertFalse(previous['continuous'])
        for _ in range(3):
            previous=evaluate(1000,[partial]*5,pages_seen=10,previous=previous,config=self.config)
            self.assertFalse(previous['continuous'])
            self.assertEqual(previous['package_wait_since'],5)

    def test_potential_yield_uses_same_star_specific_deep_threshold(self):
        for stars,threshold in ((100000,5),(50000,5),(10000,10),(1000,15),(0,15),(None,15)):
            for count in (threshold-1,threshold):
                page=self.page(rejected=100-count,pending=count) | dict(awaiting_package=count)
                result=evaluate(stars,[page]*5,pages_seen=5,config=self.config)
                self.assertEqual(result['state']=='awaiting_package',count==threshold)
                self.assertEqual(result['accepted'],0)


@unittest.skipUnless(os.environ.get('DATACOLLECT_ENGINE_TESTS') == '1', 'Requires isolated MySQL')
class StarPageStoreTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if os.environ.get('DATACOLLECT_DB_NAME') != 'datacollect_engine_test':
            raise RuntimeError('Use isolated engine environment')
        cls.admin=Store()
        cls.database=f'datacollect_star_test_{os.getpid()}_{time.time_ns()%1000000}'
        cls.admin.execute(f'CREATE DATABASE `{cls.database}` CHARACTER SET utf8mb4')
        cls.env=patch.dict(os.environ,DATACOLLECT_DB_NAME=cls.database,
                           DATACOLLECT_COLLECT_KIND='pr',DATACOLLECT_SOURCE_CONTINUE='0')
        cls.env.start(); cls.db=Store(); cls.db.init()

    @classmethod
    def tearDownClass(cls):
        cls.db.close();cls.env.stop();cls.admin.execute(f'DROP DATABASE `{cls.database}`');cls.admin.close()

    def setUp(self):
        for table in ('data_candidate','data_text','data_source_registry','output_delivery_batch'):
            self.db.execute('DELETE FROM '+table)
        self.seq=0

    def source(self, stars=None, merged=None, disk=None):
        self.seq+=1
        sid=self.db.execute('INSERT INTO data_source_registry(channel,project) VALUES(%s,%s)',
                            ('GitHub',f'fixture/star-{self.seq}'))
        self.db.set_repo_facts(sid,stars=stars,merged_prs=merged,disk_kb=disk)
        return sid

    def pr(self, sid, number=1, **values):
        project=self.db.query('SELECT project FROM data_source_registry WHERE source_id=%s',(sid,))[0]['project']
        item=self.db.register(candidate(project,number=number))
        if values:
            self.db.execute('UPDATE data_candidate SET '+','.join(k+'=%s' for k in values)+' WHERE item_id=%s',
                            (*values.values(),item))
        return item

    def meta(self,sid):
        return json.loads(self.db.query('SELECT repo_meta FROM data_source_registry WHERE source_id=%s',
                                       (sid,))[0]['repo_meta'] or '{}')

    def _selected_repo(self, source):
        project = self.db.query('SELECT project FROM data_source_registry WHERE source_id=%s', (source,))[0]['project']
        repo = self.db.register(candidate(project, sha=independent_commit(project)))
        text = self.db.execute("INSERT INTO data_text(text_sha256,winner_item_id,source_id,kind,primary_language,domain,text_bytes,line_breaks,token_count,text_location,dedup_state,content_status) VALUES(%s,%s,%s,'repo','Python','Software',100,1,32000,'objects/test','checked','selected')",
                               (sha256(str(repo).encode()).digest(), repo, source))
        self.db.execute("UPDATE data_candidate SET status='selected',text_id=%s WHERE item_id=%s", (text, repo))
        self.db._refresh_source(source, refresh_priority=False)
        return repo

    def test_grouped_gate_and_mode_repair_preserve_old_candidates_and_closed_inventory(self):
        cutoff = '2026-01-01T00:00:00Z'
        source = self.source(10000, 100)
        old = self.pr(source)
        with patch.dict(os.environ, DATACOLLECT_GROUPED='1', DATACOLLECT_MERGED_BEFORE=cutoff):
            self.db.init()
            self.assertEqual(list(self.db._ranked_sources('pr', include_empty=True)), [])
            self._selected_repo(source)
            self.db._meta_set(source, 'pr_inventory', dict(merged_before=cutoff))
            row = self.db.query('SELECT pr_queue_at,pr_refill_at FROM data_source_registry WHERE source_id=%s', (source,))[0]
            self.assertIsNone(row['pr_queue_at'])
            self.assertIsNotNone(row['pr_refill_at'])
            self.db.execute("UPDATE data_candidate SET boundary_note=JSON_OBJECT('inventory_merged_before',%s) WHERE item_id=%s", (cutoff, old))
            self.db._meta_set(source, 'pr_inventory', dict(merged_before=cutoff, closed_reason='low_yield'))
            row = self.db.query('SELECT pr_queue_at,pr_refill_at FROM data_source_registry WHERE source_id=%s', (source,))[0]
            self.assertIsNotNone(row['pr_queue_at'])
            self.assertIsNone(row['pr_refill_at'])
            with patch.dict(os.environ, DATACOLLECT_MERGED_BEFORE='2026-01-02T00:00:00Z'):
                with self.assertRaises(gh.RefillUnavailable):
                    self.db.claim_batch([old], 'wrong-cutoff')
            self.assertEqual(self.db.items([old])[0]['status'], 'queued')
            self.db._meta_set(source, 'pr_inventory', dict(merged_before=cutoff, closed_reason='low_yield', sealed=42))
            self.assertEqual(list(self.db._ranked_sources('pr', include_empty=True)), [])
            self.db.execute("UPDATE data_source_registry SET repo_meta=JSON_REMOVE(repo_meta,'$.queue_grouped') WHERE source_id=%s", (source,))
            self.db.init()
            self.assertEqual(list(self.db._ranked_sources('pr', include_empty=True)), [])
        for mode in ('0', '1', '0', '1'):
            with patch.dict(os.environ, DATACOLLECT_GROUPED=mode):
                self.db.init()
                self.db.init()
                self.assertEqual(self.db.items([old])[0]['status'], 'queued')
                self.assertEqual(list(self.db._ranked_sources('pr', include_empty=True)), [])
                queues = self.db.query('SELECT queue_state,queue_ready_at,pr_queue_at,repo_queue_at,pr_refill_at '
                                       'FROM data_source_registry WHERE source_id=%s', (source,))[0]
                self.assertEqual(queues, dict(queue_state='idle', queue_ready_at=None, pr_queue_at=None,
                                             repo_queue_at=None, pr_refill_at=None))

    def test_grouped_local_hint_and_git_prefetch_use_current_inventory_only(self):
        cutoff = '2026-01-01T00:00:00Z'
        source = self.source(10000, 100)
        old = self.pr(source, 1, raw_location='raw/old', rights_location='rights/old')
        current = self.pr(source, 2)
        nearby = self.pr(source, 3)
        self.db.execute("UPDATE data_candidate SET boundary_note=JSON_OBJECT('inventory_merged_before',%s) WHERE item_id IN %s", (cutoff, (current, nearby)))
        with patch.dict(os.environ, DATACOLLECT_GROUPED='1', DATACOLLECT_MERGED_BEFORE=cutoff):
            self._selected_repo(source)
            self.db._meta_set(source, 'pr_inventory', dict(merged_before=cutoff))
            self.assertEqual(list(self.db._ranked_sources('pr', local_only=True)), [])
            self.db.execute('UPDATE data_candidate SET raw_location=%s,rights_location=%s WHERE item_id=%s', ('raw/current', 'rights/current', current))
            self.assertEqual(list(self.db._ranked_sources('pr', local_only=True)), [source])
            self.db.execute('UPDATE data_candidate SET raw_location=NULL,rights_location=NULL WHERE item_id IN %s', ((old, current),))
            working = self.db.claim_batch([current], 'prefetch-test')[0]
            for ids in (None, [old, current, nearby]):
                self.assertEqual(self.db.prefetch_prs(working, ids), [dict(native_key='pull/3')])
            self.assertEqual(self.db.items([old])[0]['status'], 'queued')

    def test_interrupted_cache_repair_recovers_ready_fields_before_marking_mode(self):
        source = self.source(10000, 100)
        self.pr(source)
        self.db.execute("UPDATE data_source_registry SET pr_queue_at=NULL,repo_queue_at=NULL,queue_ready_at=NULL,queue_state='active' WHERE source_id=%s", (source,))
        execute = self.db.execute
        def interrupt(sql, args=()):
            if sql.startswith('UPDATE data_source_registry SET queue_ready_at=CASE'):
                raise RuntimeError('simulated interruption after lane repair')
            return execute(sql, args)
        with patch.object(self.db, 'execute', side_effect=interrupt):
            with self.assertRaisesRegex(RuntimeError, 'simulated interruption'):
                self.db.init()
        self.db.init()
        row = self.db.query('SELECT queue_state,queue_ready_at,pr_queue_at FROM data_source_registry WHERE source_id=%s', (source,))[0]
        self.assertEqual(row['queue_state'], 'active')
        self.assertIsNotNone(row['pr_queue_at'])
        self.assertEqual(row['queue_ready_at'], row['pr_queue_at'])
        with patch.object(self.db, 'execute', wraps=self.db.execute) as execute:
            self.db.init()
        self.assertFalse(any(call.args[0].startswith('UPDATE') for call in execute.call_args_list))

    def test_bulk_facts_have_numeric_json_generated_index_and_keep_other_state(self):
        sid=self.source()
        self.db._meta_set(sid,'pr_inventory',dict(cursor='saved',exhausted=False))
        self.db.set_repo_facts_batch([dict(source_id=sid,stars=100000,merged_prs=5001,disk_kb=7),
                                      dict(source_id=sid,merged_prs=1000)])
        row=self.db.query('SELECT repo_star_sort,repo_pr_sort,repo_pr_band FROM data_source_registry WHERE source_id=%s',
                          (sid,))[0]
        self.assertEqual((row['repo_star_sort'],row['repo_pr_sort'],row['repo_pr_band']),(100000,5001,2))
        before=self.meta(sid);self.db.set_repo_facts(sid,stars=None,merged_prs=1)
        self.assertEqual(self.meta(sid),before)
        self.assertEqual(self.meta(sid)['pr_inventory']['cursor'],'saved')
        for key in ('stars','merged_prs','disk_kb'):
            self.assertIs(type(before[key]),int)
        unknown=self.source()
        self.assertNotIn('stars',self.meta(unknown))

    def test_generated_merged_sort_accepts_only_nonnegative_integer_facts(self):
        sid=self.source(1000)
        for value,expected in ((None,-1),(-1,-1),('5001',-1),(True,-1),
                               (1.5,-1),({},-1),(0,0),(5001,5001),
                               (5_000_000_000,5_000_000_000),
                               (9223372036854775807,9223372036854775807),
                               (9223372036854775808,-1)):
            with self.subTest(value=value):
                self.db._meta_set(sid,'merged_prs',value)
                row=self.db.query('SELECT repo_pr_sort FROM data_source_registry WHERE source_id=%s',
                                  (sid,))[0]
                self.assertEqual(row['repo_pr_sort'],expected)
        self.db.execute("UPDATE data_source_registry SET repo_meta=JSON_REMOVE(repo_meta,'$.merged_prs') "
                        'WHERE source_id=%s',(sid,))
        self.assertEqual(self.db.query('SELECT repo_pr_sort FROM data_source_registry WHERE source_id=%s',
                                       (sid,))[0]['repo_pr_sort'],-1)

    def test_facts_update_participates_in_existing_transaction(self):
        sid=self.source(100)
        self.db.conn.begin();self.db.set_repo_volume(sid,999);self.db.conn.rollback()
        self.assertNotIn('merged_prs',self.meta(sid))

    def test_feedback_keeps_outer_transaction_and_source_lock_and_rolls_back_own_failure(self):
        sid=self.source(1000)
        before=self.meta(sid)
        self.db.conn.begin()
        self.db.refresh_repo_priority([sid])
        self.assertTrue(self.db.conn.server_status & 1)
        peer=Store()
        try:
            peer.conn.begin()
            with self.assertRaises(Exception) as blocked:
                peer.query('SELECT source_id FROM data_source_registry WHERE source_id=%s FOR UPDATE NOWAIT',(sid,))
            self.assertEqual(blocked.exception.args[0],3572)
            peer.conn.rollback()
        finally:peer.close()
        self.db.conn.rollback()
        self.assertEqual(self.meta(sid),before)
        with patch.object(self.db,'_apply_pr_cooldown',side_effect=RuntimeError('synthetic write failure')):
            with self.assertRaisesRegex(RuntimeError,'synthetic'):
                self.db.refresh_repo_priority([sid])
        self.assertFalse(self.db.conn.server_status & 1)
        self.assertEqual(self.meta(sid),before)

    def test_star_is_primary_even_across_more_than_one_page_and_merged_bands(self):
        for _ in range(35):
            sid=self.source(1,100000);self.pr(sid)
        high=self.source(50000,1,disk=321);item=self.pr(high)
        row=self.db.claim_batch(None,'owner')[0]
        self.assertEqual(row['item_id'],item)
        self.assertEqual(row['repo_disk_kb'],321)
        self.assertEqual(row['repo_stars'],50000)

    def test_equal_star_merged_order_and_unknown_not_zero(self):
        sources=[self.source(1000,n) for n in (0,None,1,1001,5001,10001,20001)]
        for sid in sources:self.pr(sid)
        self.assertEqual(list(self.db._ranked_sources('pr')),
                         [sources[i] for i in (6,5,4,3,2,0,1)])

    def test_repo_lane_is_independent_of_pr_output_cooldown(self):
        low=self.source(1000,20001);high=self.source(50000,1)
        for sid in (low,high):
            project=self.db.query('SELECT project FROM data_source_registry WHERE source_id=%s',(sid,))[0]['project']
            self.db.register(candidate(project,sha=independent_commit(project)))
        self.db.execute('UPDATE data_source_registry SET pr_priority=5 WHERE source_id=%s',(high,))
        with patch.dict(os.environ,DATACOLLECT_COLLECT_KIND='repo'):
            self.assertEqual(self.db.claim_batch(None,'repo')[0]['source_id'],high)

    def test_full_page_sorting_is_separate_from_two_detail_downloads(self):
        sid=self.source(1000)
        for number in range(1,101):
            self.pr(sid,number,boundary_note=json.dumps({'pull_counts':{'changed_files':8 if number==100 else 1}}))
        rows=self.db.claim_batch(None,'small',pr_limit=2)
        self.assertEqual([r['native_key'] for r in rows],['pull/100','pull/1'])
        assigned=self.db.query('SELECT COUNT(*) n FROM data_candidate WHERE source_id=%s AND schedule_page=1',(sid,))[0]['n']
        self.assertEqual(assigned,100)
        self.assertEqual(self.meta(sid)['pr_schedule']['pages'],1)

    def test_changed_page_size_only_affects_next_legacy_inventory_page(self):
        sid=self.source(1000)
        for number in range(1,8):self.pr(sid,number)
        with patch.dict(os.environ,DATACOLLECT_PR_PAGE_SIZE='3'):
            rows=self.db.claim_batch(None,'worker',pr_limit=2)
        self.assertEqual(len(rows),2)
        for row in rows:self.db.finish(row,'rejected','synthetic')
        with patch.dict(os.environ,DATACOLLECT_PR_PAGE_SIZE='1'):
            last=self.db.claim_batch(None,'worker',pr_limit=2)
            self.assertEqual([row['native_key'] for row in last],['pull/3'])
            self.db.finish(last[0],'rejected','synthetic')
            next_page=self.db.claim_batch(None,'worker',pr_limit=2)
            self.assertEqual([row['native_key'] for row in next_page],['pull/4'])
        counts=self.db.query('SELECT schedule_page,COUNT(*) n FROM data_candidate WHERE source_id=%s '
                             'GROUP BY schedule_page ORDER BY schedule_page',(sid,))
        self.assertEqual({row['schedule_page']:row['n'] for row in counts},{None:3,1:3,2:1})

    def test_first_four_completed_pages_record_results_without_demotion(self):
        sid=self.source(1000)
        with patch.dict(os.environ,DATACOLLECT_PR_PAGE_SIZE='1'):
            for page in range(1,5):
                self.pr(sid,page)
                row=self.db.claim_batch(None,'worker')[0]
                self.db.finish(row,'rejected','synthetic')
                feedback=self.meta(sid)['pr_schedule']
                self.assertEqual((feedback['completed_pages'],feedback['size'],feedback['rejected']),
                                 (page,page,page))
                self.assertEqual(feedback['state'],'validation')

    def test_refill_replay_overlap_preserves_page_counts_and_tail_real_denominator(self):
        sid=self.source(1000);state=self.db.claim_refill_source(sid,'refill')
        rows=[candidate(state['project'],number=n) for n in (1,1,2)]
        ids=self.db.commit_refill_page(sid,'refill',None,rows,'next',False)
        self.assertEqual(len(set(ids)),2)
        self.assertEqual(self.meta(sid)['pr_schedule']['pages'],1)
        with self.assertRaises(TaskOwnershipError):
            self.db.commit_refill_page(sid,'refill',None,rows,'next',False)
        self.db.execute("UPDATE data_candidate SET status='rejected' WHERE source_id=%s",(sid,))
        self.db.commit_refill_page(sid,'refill','next',rows,None,True)
        self.assertEqual(self.meta(sid)['pr_schedule']['pages'],1)
        self.db.refresh_repo_priority([sid])
        feedback=self.meta(sid)['pr_schedule']
        self.assertEqual((feedback['size'],feedback['effective'],feedback['rate']),(2,2,0))
        self.db.release_refill_source(sid,'refill')

    def test_legacy_results_cannot_demote_a_new_less_than_five_page_window(self):
        sid=self.source(1000)
        self.db.execute('UPDATE data_source_registry SET pr_priority=2 WHERE source_id=%s',(sid,))
        for n in range(1,101):self.pr(sid,n,status='rejected' if n<100 else 'queued')
        self.db.claim_batch(None,'legacy')
        self.db.refresh_repo_priority([sid])
        self.assertEqual(self.meta(sid)['pr_schedule']['state'],'validation')

    def test_defer_repo_cost_keeps_original_and_failure_evidence_and_old_attempt_cannot_defer(self):
        sid=self.source(1000,disk=1)
        project=self.db.query('SELECT project FROM data_source_registry WHERE source_id=%s',(sid,))[0]['project']
        item=self.db.register(candidate(project,sha=independent_commit(project)))
        with patch.dict(os.environ,DATACOLLECT_COLLECT_KIND='repo'):
            row=self.db.claim_batch(None,'repo')[0]
        self.db.execute("UPDATE data_candidate SET last_error='historic network fault' WHERE item_id=%s",(item,))
        self.db.defer_repo_cost(row,'over download budget',retry_after=60)
        current=self.db.items([item])[0]
        self.assertEqual((current['status'],current['reason_code'],current['last_error']),
                         ('cost_deferred','repo_cost_deferred','historic network fault'))
        with self.assertRaises(TaskOwnershipError):self.db.defer_repo_cost(row,'stale')

    def test_init_recovery_is_idempotent_and_retains_page_and_priority(self):
        sid=self.source(1000);item=self.pr(sid)
        self.db.execute('UPDATE data_source_registry SET pr_queue_at=NULL,repo_queue_at=NULL WHERE source_id=%s',(sid,))
        self.db.init()
        self.assertIsNotNone(self.db.query('SELECT pr_queue_at FROM data_source_registry WHERE source_id=%s',(sid,))[0]['pr_queue_at'])
        self.db._meta_set(sid,'pr_schedule',dict(pages=7,state='deep'))
        self.db.execute('UPDATE data_source_registry SET pr_priority=3 WHERE source_id=%s',(sid,))
        self.db.init();self.assertEqual(self.meta(sid)['pr_schedule']['pages'],7)
        self.assertEqual(self.db.items([item])[0]['status'],'queued')
        self.assertEqual(self.db.query('SELECT pr_priority FROM data_source_registry WHERE source_id=%s',(sid,))[0]['pr_priority'],3)

    def test_claim_index_order_has_no_filesort_and_no_completed_source_scan(self):
        sid=self.source(1000);self.pr(sid)
        project=self.db.query('SELECT project FROM data_source_registry WHERE source_id=%s',(sid,))[0]['project']
        self.db.register(candidate(project,sha=independent_commit(project)))
        self.source(1000)
        for index,ready,due in (('pr_star_queue','pr_scheduled','pr_queue_at'),
                                ('repo_star_queue','repo_scheduled','repo_queue_at'),
                                ('pr_star_refill','refill_scheduled','pr_refill_at')):
            with self.subTest(index=index):
                pr=index!='repo_star_queue'
                rows=self.db.query('EXPLAIN SELECT source_id FROM data_source_registry FORCE INDEX ('+index+') '
                    'WHERE shard_id=1 AND '+ready+'=1 '+('AND pr_reprobe_at=0 ' if pr else '')+
                    'AND '+due+'<=NOW(6) ORDER BY repo_star_band,repo_pr_sort DESC,repo_star_sort DESC,'+
                    ('pr_rotation,pr_priority,' if pr else '')+due+',source_id LIMIT 32')
                self.assertEqual(rows[0]['key'],index)
                self.assertNotIn('filesort',rows[0]['Extra'])

    def prepare_history(self, source, accepted):
        project=self.db.query('SELECT project FROM data_source_registry WHERE source_id=%s',(source,))[0]['project']
        ids=self.db.register_group([candidate(project,number=n) for n in range(1,501)])
        batch=self.db.execute("INSERT INTO output_delivery_batch(name,directory,scope,status) "
                              "VALUES(%s,%s,'all','internal_verified')",(f'batch-{source}',f'/fixture/{source}'))
        self.db.execute("UPDATE data_candidate SET status='rejected',schedule_page=1+((item_id-%s) DIV 100) "
                        'WHERE source_id=%s',(ids[0],source))
        for page in range(5):
            for item in ids[page*100:page*100+accepted]:
                text=self.db.execute("INSERT INTO data_text(text_sha256,winner_item_id,source_id,kind,"
                    "primary_language,domain,text_bytes,line_breaks,token_count,text_location,"
                    "dedup_state,content_status,batch_id) VALUES(%s,%s,%s,'pr','Python','General Library',"
                    "128000,100,32000,'fixture','checked','selected',%s)",
                    (sha256(str(item).encode()).digest(),item,source,batch))
                self.db.execute("UPDATE data_candidate SET status='selected',text_id=%s WHERE item_id=%s",(text,item))
        self.db._meta_set(source,'pr_schedule',dict(pages=5))
        for n in range(501,506):self.pr(source,n)
        self.db.refresh_repo_priority([source])

    def test_completed_noncontinuous_page_yields_once_to_same_star_peer(self):
        high=self.source(70000);low=self.source(70000)
        self.prepare_history(high,1);self.pr(low)
        self.assertEqual(self.meta(high)['pr_schedule']['state'],'priority')
        self.assertEqual(self.db.claim_batch(None,'worker')[0]['source_id'],low)
        self.db.execute("UPDATE data_candidate SET status='rejected' WHERE source_id=%s",(low,))
        self.assertEqual(self.db.claim_batch(None,'worker')[0]['source_id'],high)

    def test_new_positive_package_feedback_removes_previous_zero_output_cooldown(self):
        sid=self.source(70000)
        self.prepare_history(sid,1)
        previous=self.meta(sid)['pr_schedule'] | dict(state='paused',rate=0,retry_at=time.time()+1000)
        self.db._meta_set(sid,'pr_schedule',previous)
        self.db._apply_pr_cooldown(sid)
        self.assertFalse(self.db.query('SELECT pr_queue_at<=NOW(6) due FROM data_source_registry WHERE source_id=%s',(sid,))[0]['due'])
        self.db.refresh_repo_priority([sid],force=True)
        self.assertTrue(self.db.query('SELECT pr_queue_at<=NOW(6) due FROM data_source_registry WHERE source_id=%s',(sid,))[0]['due'])
        self.assertEqual(self.meta(sid)['pr_schedule']['retry_at'],0)

    def test_continuous_page_keeps_high_star_after_rotation_with_lower_star_ready(self):
        high=self.source(70000);low=self.source(60000)
        self.prepare_history(high,15);low_item=self.pr(low)
        self.assertEqual(self.meta(high)['pr_schedule']['state'],'deep')
        self.assertEqual(self.db.claim_batch(None,'worker')[0]['source_id'],high)

        self.db.execute("UPDATE data_candidate SET status='rejected' WHERE source_id=%s AND status='working'",(high,))
        self.db.execute('UPDATE data_source_registry SET pr_rotation=1 WHERE source_id=%s',(high,))
        self.assertEqual(self.db.items([low_item])[0]['status'],'queued')
        self.assertEqual(self.db.claim_batch(None,'worker')[0]['source_id'],high)
        self.assertEqual(self.db.items([low_item])[0]['status'],'queued')

    def test_reevaluation_interval_starts_at_validation_and_verified_feedback_excludes_active_page(self):
        high=self.source(70000)
        with patch.dict(os.environ,DATACOLLECT_PR_REEVALUATE_PAGES='3'):
            self.prepare_history(high,0)
            self.assertEqual(self.meta(high)['pr_schedule']['evaluated_pages'],5)
            project=self.db.query('SELECT project FROM data_source_registry WHERE source_id=%s',(high,))[0]['project']
            for page in range(6,9):
                ids=self.db.register_group([candidate(project,number=n) for n in range((page-1)*100+1,page*100+1)])
                self.db._assign_schedule_page(high,ids)
                if page==6:
                    self.db.refresh_repo_priority([high],force=True)
                    during=self.meta(high)['pr_schedule']
                    self.assertEqual((during['pages'],during['completed_pages'],during['size']),(6,5,500))
                self.db.execute("UPDATE data_candidate SET status='rejected' WHERE source_id=%s AND schedule_page=%s",(high,page))
                self.db.refresh_repo_priority([high])
                after=self.meta(high)['pr_schedule']
                self.assertEqual(after['completed_pages'],page)
                self.assertEqual(after['evaluated_pages'],8 if page==8 else 5)
                self.assertEqual(after['recent_pages'][-1]['page'],page)

    def test_cooldown_stream_only_revives_due_sources_and_respects_other_retries(self):
        future=self.source(100000);expired=self.source(70000);delayed=self.source(60000);normal=self.source(1000)
        for sid in (future,expired,delayed,normal):self.pr(sid)
        for sid,retry in ((future,time.time()+1000),(expired,time.time()-10),(delayed,time.time()-10)):
            self.db._meta_set(sid,'pr_schedule',dict(retry_at=retry))
            self.db._refresh_source(sid,refresh_priority=False)
        self.db.execute('UPDATE data_candidate SET next_run_at=TIMESTAMPADD(HOUR,1,NOW(6)) WHERE source_id=%s',(delayed,))
        self.db._refresh_source(delayed,refresh_priority=False)
        self.assertEqual(list(self.db._ranked_sources('pr')),[expired,normal])
        row=self.db.claim_batch(None,'worker')[0]
        self.assertEqual(row['source_id'],expired)
        self.db._meta_set(future,'pr_schedule',dict(retry_at=0))
        self.db._refresh_source(future,refresh_priority=False)
        self.assertEqual(list(self.db._ranked_sources('pr')),[future,normal])
        self.db.execute("UPDATE data_candidate SET status='rejected' WHERE source_id IN %s",((future,expired,delayed),))
        for sid in (future,expired,delayed):self.db._refresh_source(sid,refresh_priority=False)
        self.db._meta_set(expired,'pr_schedule',dict(retry_at=time.time()-10))
        self.db._meta_set(delayed,'pr_schedule',dict(retry_at=time.time()-10))
        self.db._meta_set(delayed,'pr_inventory',dict(retry_at=time.time()+1000))
        self.assertEqual(list(self.db._ranked_sources('pr',include_empty=True)),[future,expired,normal])
        self.assertIsNone(self.db.claim_refill_source(delayed,'refill'))

    def test_generated_reprobe_uses_valid_positive_numeric_values_only(self):
        sid=self.source(1000);self.pr(sid)
        for retry in (None,-1,0,'12345',True,{},253402300800):
            self.db._meta_set(sid,'pr_schedule',dict(retry_at=retry))
            self.db._refresh_source(sid,refresh_priority=False)
            self.assertEqual(self.db.query('SELECT pr_reprobe_at FROM data_source_registry WHERE source_id=%s',(sid,))[0]['pr_reprobe_at'],0)
            self.assertEqual(list(self.db._ranked_sources('pr')),[sid])
        retry=time.time()+1000
        self.db._meta_set(sid,'pr_schedule',dict(retry_at=retry))
        self.db._refresh_source(sid,refresh_priority=False)
        self.assertGreater(self.db.query('SELECT pr_reprobe_at FROM data_source_registry WHERE source_id=%s',(sid,))[0]['pr_reprobe_at'],0)
        self.assertEqual(list(self.db._ranked_sources('pr')),[])

    def test_upgrade_old_five_table_indexes_retains_schedule_and_is_idempotent(self):
        sid=self.source(70000);item=self.pr(sid)
        self.db._meta_set(sid,'pr_schedule',dict(pages=7,state='priority',retry_at=time.time()+1000))
        self.db.execute('UPDATE data_source_registry SET pr_rotation=7,pr_priority=2 WHERE source_id=%s',(sid,))
        self.db._refresh_source(sid,refresh_priority=False)
        before=self.meta(sid)
        self.db.execute('ALTER TABLE data_source_registry DROP INDEX pr_star_queue,DROP INDEX pr_star_refill, '
                        'DROP INDEX repo_star_queue,DROP COLUMN repo_pr_sort, '
                        'DROP COLUMN repo_star_band,DROP COLUMN pr_reprobe_at, '
                        'MODIFY COLUMN pr_rotation TINYINT UNSIGNED NOT NULL DEFAULT 0')
        self.db.execute('ALTER TABLE data_source_registry ADD INDEX pr_star_queue '
            '(shard_id,pr_scheduled,pr_rotation,repo_star_sort DESC,repo_pr_band,pr_priority,pr_queue_at,source_id), '
            'ADD INDEX pr_star_refill (shard_id,refill_scheduled,pr_rotation,repo_star_sort DESC,repo_pr_band,pr_priority,pr_refill_at,source_id)')
        changes=self.db._queue_ddl()
        self.assertEqual(len(changes),1)
        self.assertIn('MODIFY COLUMN pr_rotation BIGINT UNSIGNED',changes[0])
        self.assertIn('ADD COLUMN repo_star_band ',changes[0])
        self.assertIn('ADD COLUMN repo_pr_sort BIGINT GENERATED ALWAYS AS',changes[0])
        self.assertIn('ADD COLUMN pr_reprobe_at ',changes[0])
        self.assertEqual(changes[0].count('DROP INDEX'),2)
        self.assertEqual(changes[0].count('repo_star_band,repo_pr_sort DESC,repo_star_sort DESC'),3)
        with patch.object(self.db,'execute',wraps=self.db.execute) as executed:
            self.db.init();self.db.init()
        alterations=[call.args[0] for call in executed.call_args_list if call.args[0].startswith('ALTER TABLE')]
        self.assertEqual(alterations,changes)
        self.assertEqual(self.db._queue_ddl(),[])
        self.assertEqual(self.meta(sid),before)
        self.assertEqual(self.db.items([item])[0]['attempts'],0)
        row=self.db.query('SELECT pr_rotation,pr_priority FROM data_source_registry WHERE source_id=%s',(sid,))[0]
        self.assertEqual((row['pr_rotation'],row['pr_priority']),(7,2))
        self.assertEqual(list(self.db._ranked_sources('pr')),[])
        # A same-name index with the wrong direction must also be repaired.
        self.db.execute('ALTER TABLE data_source_registry DROP INDEX pr_star_queue,ADD INDEX pr_star_queue '
            '(shard_id,pr_scheduled,pr_reprobe_at,repo_star_sort,pr_rotation,pr_priority,repo_pr_band,pr_queue_at,source_id)')
        self.assertTrue(any('DROP INDEX pr_star_queue' in ddl for ddl in self.db._queue_ddl()))
        self.db.init();self.assertEqual(self.db._queue_ddl(),[])

    def test_merged_band_indexes_upgrade_once_without_writing_business_rows(self):
        sid=self.source(100000,5001);self.pr(sid)
        self.db.execute('UPDATE data_source_registry SET pr_rotation=7,pr_priority=2 WHERE source_id=%s',(sid,))
        before=[self.db.query('SELECT * FROM '+table) for table in ('data_source_registry','data_candidate')]
        self.db.execute('ALTER TABLE data_source_registry '
            'DROP INDEX pr_star_queue,DROP INDEX pr_star_refill,DROP INDEX repo_star_queue,DROP COLUMN repo_pr_sort, '
            'ADD INDEX pr_star_queue (shard_id,pr_scheduled,pr_reprobe_at,repo_star_band,repo_pr_band,repo_star_sort DESC,pr_rotation,pr_priority,pr_queue_at,source_id), '
            'ADD INDEX pr_star_refill (shard_id,refill_scheduled,pr_reprobe_at,repo_star_band,repo_pr_band,repo_star_sort DESC,pr_rotation,pr_priority,pr_refill_at,source_id), '
            'ADD INDEX repo_star_queue (shard_id,repo_scheduled,repo_star_band,repo_pr_band,repo_star_sort DESC,repo_queue_at,source_id)')
        changes=self.db._queue_ddl()
        self.assertEqual(len(changes),1)
        self.assertEqual(changes[0].count('DROP INDEX'),3)
        self.assertIn('ADD COLUMN repo_pr_sort BIGINT GENERATED ALWAYS AS',changes[0])
        self.assertEqual(changes[0].count('repo_star_band,repo_pr_sort DESC,repo_star_sort DESC'),3)
        with patch.object(self.db,'execute',wraps=self.db.execute) as executed:
            self.db.init()
        statements=[call.args[0] for call in executed.call_args_list]
        self.assertEqual([sql for sql in statements if sql.startswith('ALTER TABLE')],changes)
        self.assertFalse(any(sql.startswith('UPDATE') for sql in statements))
        self.assertEqual(self.db._queue_ddl(),[])
        with patch.object(self.db,'execute',wraps=self.db.execute) as executed:
            self.db.init()
        self.assertFalse(any(call.args[0].startswith(('ALTER TABLE','UPDATE')) for call in executed.call_args_list))
        self.assertEqual([self.db.query('SELECT * FROM '+table)
                          for table in ('data_source_registry','data_candidate')],before)

    def test_waiting_for_package_is_bounded_even_between_reevaluation_pages(self):
        sid=self.source(70000)
        self.prepare_history(sid,15)
        batch=self.db.query('SELECT batch_id FROM data_text WHERE source_id=%s LIMIT 1',(sid,))[0]['batch_id']
        self.db.execute("UPDATE output_delivery_batch SET status='writing' WHERE batch_id=%s",(batch,))
        with patch.dict(os.environ,DATACOLLECT_PR_REEVALUATE_PAGES='10'):
            self.db.refresh_repo_priority([sid],force=True)
            first=self.meta(sid)['pr_schedule']
            self.assertEqual((first['state'],first['accepted'],first['awaiting_package']),('awaiting_package',0,75))
            # The original five completed pages remain the observation window;
            # moving page numbers models five further completed pages with the
            # same selected/pending package conclusions.
            for page in range(6,11):
                self.db.execute('UPDATE data_candidate SET schedule_page=schedule_page+1 '
                                'WHERE source_id=%s AND schedule_page IS NOT NULL',(sid,))
                schedule=self.meta(sid)['pr_schedule'] | dict(pages=page)
                self.db._meta_set(sid,'pr_schedule',schedule)
                self.db.refresh_repo_priority([sid])
                after=self.meta(sid)['pr_schedule']
                self.assertEqual(after['verification_lag_pages'],page-5)
                if page<10:self.assertEqual(after['state'],'awaiting_package')
            self.assertFalse(after['continuous'])
            self.assertNotEqual(after['state'],'deep')
            self.db.execute("UPDATE output_delivery_batch SET status='internal_verified' WHERE batch_id=%s",(batch,))
            self.db.promote_batch_sources(batch)
            self.assertEqual(self.meta(sid)['pr_schedule']['state'],'deep')

    def test_exact_merged_then_stars_precede_feedback_and_rotation_within_star_band(self):
        low=self.source(90000,1001);high=self.source(55000,4999);top=self.source(1000000,1)
        for sid in (low,high,top):self.pr(sid)
        self.db.execute('UPDATE data_source_registry SET pr_priority=2 WHERE source_id=%s',(high,))
        self.db.execute('UPDATE data_source_registry SET pr_priority=5 WHERE source_id=%s',(top,))
        self.assertEqual(list(self.db._ranked_sources('pr')),[top,high,low])
        self.db.execute('UPDATE data_source_registry SET pr_rotation=2 WHERE source_id=%s',(top,))
        self.assertEqual(list(self.db._ranked_sources('pr')),[top,high,low])

    def test_all_queue_refill_and_expired_streams_rank_exact_merged_before_stars(self):
        high_sources=[];low_sources=[]
        for inventory in (False,True):
            for reprobe in (False,True):
                high=self.source(900000,4999);low=self.source(1000000,1001)
                high_sources.append(high);low_sources.append(low)
                for sid in (high,low):
                    if inventory:self.pr(sid)
                    if reprobe:
                        self.db._meta_set(sid,'pr_schedule',dict(retry_at=time.time()-10))
                        self.db._refresh_source(sid,refresh_priority=False)
                self.db.execute('UPDATE data_source_registry SET pr_rotation=8,pr_priority=5 WHERE source_id=%s',(high,))
                self.db.execute('UPDATE data_source_registry SET pr_rotation=0,pr_priority=0 WHERE source_id=%s',(low,))
        ranked=list(self.db._ranked_sources('pr',include_empty=True))
        self.assertEqual(set(ranked[:4]),set(high_sources))
        self.assertEqual(set(ranked[4:]),set(low_sources))
        inventory=list(self.db._ranked_sources('pr'))
        self.assertEqual(set(inventory[:2]),set(high_sources[2:]))
        self.assertEqual(set(inventory[2:]),set(low_sources[2:]))

    def test_keyset_covers_many_rotations_priorities_and_both_lane_streams(self):
        expected=[]
        for i in range(160):
            stars=(None,0,800,1000,15000,60000,110000)[i%7]
            merged=(None,0,1,1001,4999,5001,9999,20001)[i%8]
            sid=self.source(stars,merged)
            if i%2:self.pr(sid)
            if i%4>=2:
                self.db._meta_set(sid,'pr_schedule',dict(retry_at=time.time()-10))
                self.db._refresh_source(sid,refresh_priority=False)
            rotation=(i//4)%4;priority=(i//4)%6
            self.db.execute('UPDATE data_source_registry SET pr_rotation=%s,pr_priority=%s WHERE source_id=%s',
                            (rotation,priority,sid))
            expected.append(((('SABCD'.index(star_band(stars)) if star_band(stars) else 5),
                              -(merged if merged is not None else -1),
                              -(stars if stars is not None else -1),rotation,priority,sid),sid))
        actual=list(self.db._ranked_sources('pr',include_empty=True))
        self.assertEqual(actual,[sid for _,sid in sorted(expected)])
        self.assertEqual(len(set(actual)),160)

    def test_rotated_source_claim_never_updates_a_locked_peer(self):
        high=self.source(70000);low=self.source(60000)
        self.pr(high);self.pr(low)
        self.db.execute('UPDATE data_source_registry SET pr_rotation=3 WHERE source_id IN %s',((high,low),))
        peer=Store()
        try:
            peer.conn.begin()
            peer.query('SELECT source_id FROM data_source_registry WHERE source_id=%s FOR UPDATE',(low,))
            self.db.execute('SET SESSION innodb_lock_wait_timeout=1')
            self.assertEqual(self.db.claim_batch(None,'worker')[0]['source_id'],high)
            self.assertEqual(self.db.query('SELECT pr_rotation FROM data_source_registry WHERE source_id=%s',(low,))[0]['pr_rotation'],3)
        finally:
            peer.conn.rollback();peer.close()
            self.db.execute('SET SESSION innodb_lock_wait_timeout=50')

    def test_cooldown_changed_after_stream_read_is_rechecked_under_lock(self):
        high=self.source(70000);low=self.source(60000)
        self.pr(high);target=self.pr(low)
        original=self.db._ready_sources
        def delayed(**kwargs):
            for sid in original(**kwargs):
                if sid==high:
                    self.db._meta_set(high,'pr_schedule',dict(retry_at=time.time()+1000))
                    self.db._apply_pr_cooldown(high)
                yield sid
        with patch.object(self.db,'_ready_sources',side_effect=delayed):
            self.assertEqual(self.db.claim_batch(None,'worker')[0]['item_id'],target)
        self.assertIsNone(self.db.claim_refill_source(high,'refill'))

    def test_full_noncontinuous_page_yields_and_small_batches_keep_turn(self):
        high=self.source(70000,20001);low=self.source(70000,1)
        self.prepare_history(high,1);self.prepare_history(low,1)
        # Replace each next small tail by a full page, while preserving the five
        # real verified pages used by the feedback policy.
        for sid in (high,low):
            for n in range(506,601):self.pr(sid,n)
        for batch in range(10):
            claimed=self.db.claim_batch(None,'worker',pr_limit=10)
            self.assertEqual((claimed[0]['source_id'],len(claimed)),(high,10))
            for row in claimed:self.db.finish(row,'rejected','synthetic')
            rotation=self.db.query('SELECT pr_rotation FROM data_source_registry WHERE source_id=%s',(high,))[0]['pr_rotation']
            self.assertEqual(rotation,2 if batch==9 else 1)
        self.assertEqual(self.db.claim_batch(None,'worker',pr_limit=10)[0]['source_id'],low)

    def test_deep_promotion_clears_once_and_yields_after_five_complete_pages(self):
        high=self.source(70000);low=self.source(70000)
        self.prepare_history(high,15);self.pr(low)
        self.db.execute('UPDATE data_source_registry SET pr_rotation=8 WHERE source_id=%s',(high,))
        self.db.refresh_repo_priority([high],force=True)
        self.assertEqual(self.db.query('SELECT pr_rotation FROM data_source_registry WHERE source_id=%s',(high,))[0]['pr_rotation'],8)
        previous=self.meta(high)['pr_schedule'] | dict(state='priority')
        self.db._meta_set(high,'pr_schedule',previous)
        self.db.refresh_repo_priority([high],force=True)
        self.assertEqual(self.db.query('SELECT pr_rotation FROM data_source_registry WHERE source_id=%s',(high,))[0]['pr_rotation'],0)
        template=self.db.query('SELECT * FROM data_text WHERE source_id=%s LIMIT 1',(high,))[0]
        project=self.db.query('SELECT project FROM data_source_registry WHERE source_id=%s',(high,))[0]['project']
        for page in range(6,11):
            ids=self.db.register_group([candidate(project,number=n) for n in range((page-1)*100+1,page*100+1)])
            self.db._assign_schedule_page(high,ids)
            self.db.execute("UPDATE data_candidate SET status='rejected' WHERE item_id IN %s",(tuple(ids),))
            for item in ids[:15]:
                text=self.db.execute("INSERT INTO data_text(text_sha256,winner_item_id,source_id,kind,primary_language,"
                    "domain,text_bytes,line_breaks,token_count,text_location,dedup_state,content_status,batch_id) "
                    "VALUES(%s,%s,%s,'pr','Python','General Library',128000,100,32000,'fixture','checked','selected',%s)",
                    (sha256(str(item).encode()).digest(),item,high,template['batch_id']))
                self.db.execute("UPDATE data_candidate SET status='selected',text_id=%s WHERE item_id=%s",(text,item))
            self.db.refresh_repo_priority([high],force=True)
            self.assertEqual(self.meta(high)['pr_schedule']['state'],'deep')
            turn=self.db.query('SELECT pr_rotation FROM data_source_registry WHERE source_id=%s',(high,))[0]['pr_rotation']
            self.assertEqual(turn,1 if page==10 else 0)
        self.pr(high,1001)
        self.assertEqual(self.db.claim_batch(None,'worker')[0]['source_id'],low)

    def test_two_lanes_do_not_delay_each_other_when_the_other_kind_is_working(self):
        for busy_kind in ('repo','pr'):
            with self.subTest(busy_kind=busy_kind):
                sid=self.source(1000)
                project=self.db.query('SELECT project FROM data_source_registry WHERE source_id=%s',(sid,))[0]['project']
                repo=self.db.register(candidate(project,sha=independent_commit(project)));pr=self.pr(sid)
                busy=repo if busy_kind=='repo' else pr
                target=pr if busy_kind=='repo' else repo
                self.db.execute("UPDATE data_candidate SET status='working' WHERE item_id=%s",(busy,))
                self.db._refresh_source(sid,refresh_priority=False)
                with patch.dict(os.environ,DATACOLLECT_COLLECT_KIND='pr' if busy_kind=='repo' else 'repo'):
                    self.assertEqual(self.db.claim_batch([target],'independent')[0]['item_id'],target)


if __name__=='__main__':unittest.main()
