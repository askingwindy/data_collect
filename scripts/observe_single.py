"""Append one-pass collection/merge/CPU/readback observations; resume in the same directory."""
import argparse
import json
import os
from pathlib import Path
import sys
import time

if not __package__:
    sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from datacollect.observation import run_cycle, summarize, read_events
from datacollect.worker import stop_on_signal


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config',type=Path,required=True,help='JSON {cwd,commands:[{name,argv,kind?,timeout_seconds?}]}')
    parser.add_argument('--output',type=Path,required=True)
    parser.add_argument('--interval-seconds',type=float,help='Pause between cycles, default 60 or the saved interval')
    parser.add_argument('--duration-seconds',type=float,default=86400)
    mode=parser.add_mutually_exclusive_group()
    mode.add_argument('--once',action='store_true')
    mode.add_argument('--mark-pause',action='store_true',help='Record a planned gap after stopping this observer. Does not stop workers.')
    mode.add_argument('--report-only',action='store_true',help='Print the full summary without modifying any files')
    args=parser.parse_args()
    if os.getenv('DATACOLLECT_MODE','dev')!='dev':
        parser.error('Single-machine dev observations only')
    config=json.loads(args.config.read_text(encoding='utf-8'))
    saved=args.output/'config.json'
    previous=json.loads(saved.read_text(encoding='utf-8')) if saved.exists() else None
    if args.interval_seconds is None:
        args.interval_seconds=(previous or config).get('interval_seconds',60)
    if args.interval_seconds<=0 or args.duration_seconds<=0:
        parser.error('Use positive interval and duration')
    config['interval_seconds']=args.interval_seconds
    if not config.get('commands'):
        parser.error('Supply explicit existing one-pass commands')
    if previous is not None and previous!=config:
        parser.error('Observation commands differ; preserve this directory and choose another run directory')
    path=args.output/'observations.jsonl'
    if args.report_only:
        events,malformed=read_events(path)
        result=summarize(events,args.interval_seconds,args.duration_seconds,malformed)
        print(json.dumps(result,ensure_ascii=False,indent=2))
        return
    args.output.mkdir(parents=True,exist_ok=True)
    if previous is None:
        saved.write_text(json.dumps(config,ensure_ascii=False,indent=2),encoding='utf-8')
    # Keep an interrupted partial record as an explicit malformed observation.
    if path.exists() and path.stat().st_size:
        with path.open('rb') as stream:
            stream.seek(-1,2)
            ended=stream.read(1)==b'\n'
        if not ended:
            with path.open('ab') as stream:
                stream.write(b'\n')
    if args.mark_pause:
        now=time.time()
        with path.open('a',encoding='utf-8') as stream:
            stream.write(json.dumps(dict(start=now,end=now,paused=True,stages=[]))+'\n')
    events,malformed=read_events(path)
    result=summarize(events,args.interval_seconds,args.duration_seconds,malformed)
    with stop_on_signal() as stop:
        while not stop.is_set():
            if not args.mark_pause and result.get('remaining_seconds',args.duration_seconds)>0:
                events.append(run_cycle(config,args.output,stop=stop))
                result=summarize(events,args.interval_seconds,args.duration_seconds,malformed)
            temporary=args.output/'summary.json.partial'
            temporary.write_text(json.dumps(result,ensure_ascii=False,indent=2),encoding='utf-8')
            temporary.replace(args.output/'summary.json')
            keys=('cycles','elapsed_seconds','readback_elapsed_seconds','uncovered_seconds','coverage_complete',
                  'internally_verified_change','internally_verified_per_hour','line_verified_change',
                  'failed_attempt_change','failed_stage_observations','interrupted_cycles','paused_cycles',
                  'net_ready_body_change','net_ready_bodies_per_hour','pair_backlog_change_per_hour')
            print(json.dumps({k:v for k,v in result.items() if k in keys},ensure_ascii=False),flush=True)
            if args.once or args.mark_pause or result['remaining_seconds']<=0:
                return
            stop.wait(min(args.interval_seconds,result['remaining_seconds']))


if __name__=='__main__':
    main()
