"""Long-run observations keep failures, gaps and throughput denominators explicit."""
import json
from io import StringIO
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
from threading import Event
import unittest
from unittest.mock import Mock, patch

from datacollect.observation import run_cycle, summarize, supply_metrics, read_events


class ObservationTests(unittest.TestCase):
    def test_failure_then_recovery_and_per_thousand_denominator(self):
        with TemporaryDirectory() as folder:
            root=Path(folder)
            config=dict(commands=[dict(name='fetch',argv=['python','-m','datacollect','run']),
                                  dict(name='cpu',argv=['python','scripts/verify_pairs.py'],kind='cpu')])
            runner=Mock(side_effect=[subprocess.CompletedProcess([],1,'','temporary failure in name resolution'),
                subprocess.CompletedProcess([],0,'{"task_id":1,"elapsed_ms":25}\n',''),
                subprocess.CompletedProcess([],0,'{}',''),subprocess.CompletedProcess([],0,'{"task_id":2,"elapsed_ms":75}\n','')])
            first=run_cycle(config,root,runner=runner,now=iter([0,0,1,1,2,2]).__next__)
            second=run_cycle(config,root,runner=runner,now=iter([500,500,501,501,502,502]).__next__)
            result=summarize([first,second],60,86400)
            self.assertEqual(first['stages'][0]['failure_kind'],'dns')
            self.assertEqual(len(result['command_recoveries']),1)
            self.assertFalse(result['coverage_complete'])
            self.assertGreater(result['uncovered_seconds'],400)
            self.assertEqual(result['milliseconds_per_thousand_pairs'],50000)
            self.assertEqual(result['distinct_observed_pairs'],2)
            self.assertFalse(result['stable_production_claim'])
            self.assertEqual(len(read_events(root/'observations.jsonl')[0]),2)

    def test_source_recovery_and_unique_ready_are_not_selected_or_pack(self):
        targets=[dict(item_id=1,text_id=10,token_count=40000,dedup_state='checked',status='pending_review',
                    content_status='pending_review',attempts=[dict(outcome='failed',reason='getaddrinfo failed'),dict(outcome='pending_review',reason='')]),
                 dict(item_id=2,text_id=10,token_count=40000,dedup_state='checked',status='pending_review',content_status='pending_review',attempts=[]),
                 dict(item_id=3,text_id=20,token_count=40000,dedup_state='checked',status='pending_review',content_status='pending_review',open_pair=True,attempts=[])]
        result=supply_metrics(dict(total=dict(selected=0,assigned=0),targets=targets))
        self.assertEqual(result['ready_unique_bodies'],1)
        self.assertEqual(result['selected_sources'],0)
        self.assertEqual(result['assigned_sources'],0)
        self.assertEqual(result['retry_recovery_rate'],1)
        self.assertEqual(result['network_recovery_rate'],1)

    def test_stock_separates_raw_rights_exact_merge_pending_pairs_and_effective_selection(self):
        targets=[dict(text_id=1,dedup_state='checked',open_pair=True,status='selected'),
                 dict(text_id=1,dedup_state='checked',open_pair=True),
                 dict(text_id=2,dedup_state='pending',open_pair=True),
                 dict(text_id=3,dedup_state='checked',open_pair=False)]
        total=dict(complete=6,counted=5,qualified=4,screen_passed=4,exact_excess=1,unique_texts=3,
                   checked=2,pending_merge=1,selected=0,pair_states={'queued':5,'queued_cpu':2})
        reading=supply_metrics(dict(total=total,targets=targets))
        self.assertEqual([reading[k] for k in ('complete','counted','qualified','screen_passed',
                         'exact_excess','unique_bodies','checked','pending_merge')],[6,5,4,4,1,3,2,1])
        self.assertEqual((reading['checked_open_pair_bodies'],reading['pair_backlog']),(1,7))
        self.assertEqual((reading['selected_unique_bodies'],reading['selected_sources']),(1,0))

    def test_timeout_continues_next_stage_and_empty_readback_is_not_success(self):
        with TemporaryDirectory() as folder:
            runner=Mock(side_effect=[subprocess.TimeoutExpired(['x'],1,output=b'partial'),subprocess.CompletedProcess([],0,'','')])
            result=run_cycle(dict(commands=[dict(name='collect',argv=['x']),dict(name='readback',argv=['y'],kind='supply')]),folder,runner=runner)
            self.assertEqual(result['stages'][0]['failure_kind'],'timeout')
            self.assertEqual(result['stages'][1]['failure_kind'],'missing_supply_readback')
            self.assertEqual(runner.call_count,2)

    def test_ready_split_excludes_deferred_origins_and_counts_same_body_once(self):
        row=dict(token_count=40000,dedup_state='checked',status='pending_review',content_status='pending_review')
        targets=[dict(row,item_id=1,text_id=1,machine_deferred=True),
                 dict(row,item_id=2,text_id=1,machine_deferred=False,source_holds=[1]),
                 dict(row,item_id=3,text_id=2,machine_deferred=True),
                 dict(row,item_id=4,text_id=2,machine_deferred=False),
                 dict(row,item_id=5,text_id=3,machine_deferred=True,open_pair=True),
                 dict(row,item_id=6,text_id=4,machine_deferred=True,excluded_reasons=['privacy_signal'])]
        result=supply_metrics(dict(total={},targets=targets))
        self.assertEqual(result['ready_unique_bodies'],2)
        self.assertEqual(result['unscreened_ready_bodies'],1)
        self.assertEqual(result['deferred_ready_bodies'],1)

    def test_continuous_disallowed_before_any_command(self):
        with TemporaryDirectory() as folder:
            runner=Mock()
            for option in ('--continuous','--interval','--interval=30'):
                with self.assertRaises(ValueError):
                    run_cycle(dict(commands=[dict(name='first',argv=['x']),dict(name='cpu',argv=['x',option])]),folder,runner=runner)
            runner.assert_not_called()

    def test_pending_review_excludes_reviewed_selected_eligible_and_holds(self):
        targets=[]
        for number in range(1,7):
            targets.append(dict(item_id=number,text_id=number,token_count=40000,dedup_state='checked',
                content_status='pending_review',status='pending_review',quality=None,attempts=[]))
        targets[1]['quality']='passed'
        targets[2]['quality']='rejected'
        targets[3]['content_status']='selected'
        targets[4]['content_status']='eligible'
        targets[5]['source_holds']=[12]
        result=supply_metrics(dict(total=dict(unique_texts=6,pair_states={'queued':2,'done':1}),targets=targets))
        self.assertEqual(result['ready_text_ids'],[1])
        self.assertEqual(result['reviewed_unique_bodies'],2)
        self.assertEqual(result['selected_unique_bodies'],1)
        self.assertEqual(result['pair_tasks'],3)

    def test_pair_generation_uses_ledger_deltas_and_zero_denominator_is_unknown(self):
        def event(t,unique,pairs,ok=True):
            sample=dict(unique_bodies=unique,pair_tasks=pairs,ready_text_ids=[],ready_unique_bodies=0)
            return dict(start=t,end=t+1,stages=[dict(name='supply',start=t,end=t+1,ok=ok,supply=sample)])
        result=summarize([event(0,100,20),event(60,110,50)],60,60)
        self.assertEqual(result['pairs_per_thousand_new_unique_bodies'],3000)
        self.assertEqual(result['new_unique_body_delta'],10)
        self.assertEqual(result['new_pair_task_delta'],30)
        self.assertTrue(result['coverage_complete'])
        result=summarize([event(0,100,20),event(60,100,50)],60,60)
        self.assertIsNone(result['pairs_per_thousand_new_unique_bodies'])
        result=summarize([event(0,100,20),event(60,110,50,False)],60,60)
        self.assertFalse(result['coverage_complete'])
        result=summarize([event(0,100,20),event(120,110,50)],60,60)
        self.assertFalse(result['coverage_complete'])
        self.assertTrue(result['readback_gaps'])
        long_sample=event(60,110,50)
        long_sample['end']=90000
        long_sample['stages'][0]['end']=90000
        result=summarize([event(0,100,20),long_sample],60,86400)
        self.assertFalse(result['coverage_complete'])
        self.assertTrue(result['readback_gaps'])
        bare=[dict(start=0,end=1,stages=[]),dict(start=60,end=61,stages=[])]
        self.assertFalse(summarize(bare,60,60)['coverage_complete'])

    def test_recent_throughput_uses_actual_time_and_separates_queues(self):
        def ledger(t, counted, selected, cpu, pending, **extra):
            supply = dict(counted=counted, selected_sources=selected,
                          pair_states={'queued_cpu':cpu,'queued':pending}, **extra)
            return dict(start=t, end=t, stages=[dict(name='ledger', start=t, end=t, ok=True, supply=supply)])
        events = [ledger(0, 0, 0, 900, 0), ledger(60, 2, 3, 4, 7, rights_cache_hits=0),
                  ledger(720, 9, 4, 16, 9), ledger(961, 18, 2, 1, 10, rights_cache_hits=14, rights_requests=5)]
        result = summarize(events, 60)['recent_throughput']
        self.assertEqual((result['seconds'], result['counted'], result['selected']), (901, 16, -1))
        self.assertAlmostEqual(result['counted_per_minute'], 16*60/901)
        self.assertEqual(result['longest_interval'], 660)
        self.assertEqual((result['cpu_backlog_peak'],result['cpu_change'],result['review_change']), (16,-3,3))
        self.assertEqual(result['rights_cache_hits'], 14)
        self.assertIsNone(result['rights_requests'])
        self.assertIsNone(summarize(events[:1],60)['recent_throughput'])

    def test_supply_persists_compact_cycle_without_large_status_log(self):
        with TemporaryDirectory() as folder:
            payload=dict(total=dict(unique_texts=2,pair_states={'queued':3}),targets=[],huge='x'*760000)
            runner=Mock(return_value=subprocess.CompletedProcess([],0,json.dumps(payload),''))
            cycle=run_cycle(dict(commands=[dict(name='supply',argv=['status'],kind='supply')]),folder,runner=runner)
            path=Path(folder)
            self.assertFalse((path/'supply.log').exists())
            self.assertLess((path/'observations.jsonl').stat().st_size,10000)
            self.assertEqual(cycle['stages'][0]['supply']['pair_tasks'],3)

    def test_partial_record_and_full_duration_with_single_sample_never_complete(self):
        with TemporaryDirectory() as folder:
            path=Path(folder)/'observations.jsonl'
            path.write_text('{"start":0,"end":90000,"stages":[]}\n{"start"')
            events,bad=read_events(path)
            self.assertEqual(bad,1)
            result=summarize(events,60,86400,bad)
            self.assertFalse(result['coverage_complete'])

    def test_poll_retains_per_task_failure_without_losing_other_pairs(self):
        with TemporaryDirectory() as folder:
            payload='{"task_id":1,"error":"TimeoutError"}\n{"task_id":2,"elapsed_ms":4}\n'
            runner=Mock(return_value=subprocess.CompletedProcess([],0,payload,''))
            cycle=run_cycle(dict(commands=[dict(name='cpu',argv=['cpu'],kind='cpu')]),folder,runner=runner)
            result=summarize([cycle],60)
            self.assertEqual(result['failed_stage_observations'],0)
            self.assertEqual(result['failed_pair_attempts'],1)
            self.assertEqual(result['pair_observations'],1)
            self.assertEqual(result['latest_stages']['cpu']['failed_pair_ids'],[1])

    def test_interrupt_stops_new_stages_and_invalidates_continuous_run(self):
        with TemporaryDirectory() as folder:
            stop=Event()
            def done(*args,**kwargs):
                stop.set()
                return subprocess.CompletedProcess([],0,'{}','')
            runner=Mock(side_effect=done)
            config=dict(commands=[dict(name='first',argv=['x']),dict(name='next',argv=['y'])])
            cycle=run_cycle(config,folder,runner=runner,stop=stop)
            runner.assert_called_once()
            self.assertEqual(summarize([cycle],60)['interrupted_cycles'],1)

    def test_readback_deltas_distinguish_lines_gaps_and_failures(self):
        def event(t,pr,repo,failed):
            summary=supply_metrics(dict(total=dict(internal_verified=pr+repo,failed_attempts=failed),
                lines=dict(pr=dict(internal_verified=pr),repo=dict(internal_verified=repo))))
            return dict(start=t,end=t,stages=[dict(name='poll',start=t,end=t,ok=True,supply=summary)])
        report=summarize([event(0,1,2,1),event(3600,4,1,4)],60)
        self.assertEqual(report['internally_verified_change'],2)
        self.assertEqual(report['line_verified_change'],dict(pr=3,repo=-1))
        self.assertEqual(report['failed_attempt_change'],3)
        self.assertFalse(report['coverage_complete'])
        self.assertGreater(report['uncovered_seconds'],0)

    def test_wall_clock_deadline_uses_first_successful_readback_and_actual_backlog(self):
        def event(start,end,states,ready):
            total=dict(registered=20,counted=15,qualified=11,unique_texts=10,statuses={'failed':2},
                       pair_states=states,pair_comparisons={'count':1})
            sample=supply_metrics(dict(total=total,targets=[]))
            sample['ready_unique_bodies']=ready
            return dict(start=start,end=end,stages=[dict(name='status',start=start,end=end,ok=True,supply=sample)])
        first=event(0,4,dict(queued_cpu=6,queued=4,done=5),8)
        last=event(1800,1804,dict(queued_cpu=2,queued=5,done=15),6)
        incomplete=summarize([first,event(1790,1800,{},0)],1800,1800)
        self.assertFalse(incomplete['coverage_complete'])
        self.assertEqual(incomplete['remaining_seconds'],4)
        result=summarize([first,last],1800,1800)
        self.assertTrue(result['coverage_complete'])
        self.assertEqual(result['readback_elapsed_seconds'],1800)
        self.assertEqual(result['new_pair_tasks_per_hour'],14)
        self.assertEqual(result['pair_backlog_change_per_hour'],-6)
        self.assertEqual(result['cpu_backlog_change'],-4)
        self.assertEqual(result['review_backlog_change'],1)
        self.assertEqual(result['latest_supply']['review_backlog'],5)
        self.assertEqual(result['net_ready_bodies_per_hour'],-4)
        self.assertEqual(result['latest_supply']['pair_comparisons'],{'count':1})
        self.assertEqual(result['latest_supply']['failed'],2)
        self.assertIsNone(summarize([first],1800)['net_ready_bodies_per_hour'])

    def test_recorded_pause_runs_no_commands_and_is_not_a_failure(self):
        from scripts import observe_single
        with TemporaryDirectory() as folder:
            path=Path(folder)
            config=path/'commands.json'
            config.write_text(json.dumps(dict(commands=[dict(name='read',argv=['status'])])))
            with (patch.object(observe_single,'run_cycle') as run,
                  patch('sys.argv',['observe_single.py','--config',str(config),'--output',folder,
                                    '--mark-pause']),patch('builtins.print')):
                observe_single.main()
            run.assert_not_called()
            summary=json.loads((path/'summary.json').read_text())
            self.assertEqual(summary['paused_cycles'],1)
            self.assertFalse(summary['coverage_complete'])
            self.assertEqual(summary['failed_stage_observations'],0)

    def test_already_complete_resume_does_not_start_new_commands(self):
        from scripts import observe_single
        with TemporaryDirectory() as folder:
            path=Path(folder)
            config=path/'commands.json'
            config.write_text(json.dumps(dict(commands=[dict(name='collect',argv=['x'])])))
            events=[dict(start=t,end=t+1,stages=[dict(name='supply',start=t,end=t+1,ok=True,
                    supply=dict(unique_bodies=1,pair_tasks=0))]) for t in (0,60)]
            (path/'observations.jsonl').write_text(''.join(json.dumps(e)+'\n' for e in events))
            with (patch.object(observe_single,'run_cycle') as run,
                  patch('sys.argv',['observe_single.py','--config',str(config),'--output',folder,
                                    '--duration-seconds','60']),patch('builtins.print')):
                observe_single.main()
            run.assert_not_called()
            self.assertTrue(json.loads((path/'summary.json').read_text())['coverage_complete'])

    def test_report_only_preserves_active_summary_and_partial_log_and_reads_saved_interval(self):
        from scripts import observe_single
        with TemporaryDirectory() as folder:
            path=Path(folder)
            config=path/'commands.json'
            spec=dict(commands=[dict(name='read',argv=['status'])])
            config.write_text(json.dumps(spec))
            (path/'config.json').write_text(json.dumps(dict(spec,interval_seconds=90)))
            (path/'summary.json').write_text('{"cycles":4}')
            (path/'observations.jsonl').write_bytes(b'{"start":0,"end":1,"stages":[]}\n{"a":"\xe4')
            contents={file:file.read_bytes() for file in path.iterdir()}
            with (patch('sys.argv',['observe_single.py','--config',str(config),'--output',folder,'--report-only']),
                  patch('sys.stdout',StringIO()) as output):
                observe_single.main()
            result=json.loads(output.getvalue())
            self.assertEqual(result['cycles'],1)
            self.assertEqual(result['malformed_lines'],1)
            self.assertEqual(contents,{file:file.read_bytes() for file in path.iterdir()})


if __name__=='__main__':
    unittest.main()
