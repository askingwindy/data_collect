"""Long-run observations keep failures, gaps and throughput denominators explicit."""
import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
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

    def test_timeout_continues_next_stage_and_empty_readback_is_not_success(self):
        with TemporaryDirectory() as folder:
            runner=Mock(side_effect=[subprocess.TimeoutExpired(['x'],1,output=b'partial'),subprocess.CompletedProcess([],0,'','')])
            result=run_cycle(dict(commands=[dict(name='collect',argv=['x']),dict(name='readback',argv=['y'],kind='supply')]),folder,runner=runner)
            self.assertEqual(result['stages'][0]['failure_kind'],'timeout')
            self.assertEqual(result['stages'][1]['failure_kind'],'missing_supply_readback')
            self.assertEqual(runner.call_count,2)

    def test_auto_closure_and_continuous_disallowed_before_any_command(self):
        with TemporaryDirectory() as folder:
            runner=Mock()
            for option in ('--allow-low-overlap','--continuous'):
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


if __name__=='__main__':
    unittest.main()
