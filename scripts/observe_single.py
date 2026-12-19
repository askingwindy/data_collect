"""Append one-pass collection/merge/CPU/readback observations; resume in the same directory."""
import argparse
import json
import os
from pathlib import Path
import signal
import sys
import time
from threading import Event

if not __package__:
    sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from datacollect.observation import run_cycle, summarize, read_events


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config',type=Path,required=True,help='JSON {cwd,commands:[{name,argv,kind?,timeout_seconds?}]}')
    parser.add_argument('--output',type=Path,required=True)
    parser.add_argument('--interval-seconds',type=float,default=60)
    parser.add_argument('--duration-seconds',type=float,default=86400)
    parser.add_argument('--once',action='store_true')
    parser.add_argument('--report-only',action='store_true')
    args=parser.parse_args()
    if os.getenv('DATACOLLECT_MODE','dev')!='dev':
        parser.error('Single-machine dev observations only')
    if args.interval_seconds<=0 or args.duration_seconds<=0:
        parser.error('Use positive interval and duration')
    config=json.loads(args.config.read_text(encoding='utf-8'))
    config['interval_seconds']=args.interval_seconds
    if not config.get('commands'):
        parser.error('Supply explicit existing one-pass commands')
    args.output.mkdir(parents=True,exist_ok=True)
    saved=args.output/'config.json'
    if saved.exists() and json.loads(saved.read_text())!=config:
        parser.error('Observation commands differ; preserve this directory and choose another run directory')
    if not saved.exists():
        saved.write_text(json.dumps(config,ensure_ascii=False,indent=2),encoding='utf-8')
    path=args.output/'observations.jsonl'
    # Keep an interrupted partial record as an explicit malformed observation.
    if path.exists() and path.stat().st_size:
        with path.open('rb') as stream:
            stream.seek(-1,2)
            ended=stream.read(1)==b'\n'
        if not ended:
            with path.open('ab') as stream:
                stream.write(b'\n')
    stop=Event()
    for sig in (signal.SIGINT,signal.SIGTERM):
        signal.signal(sig,lambda *_:stop.set())
    while True:
        if not args.report_only:
            run_cycle(config,args.output)
        events,malformed=read_events(path)
        result=summarize(events,args.interval_seconds,args.duration_seconds,malformed)
        temporary=args.output/'summary.json.partial'
        temporary.write_text(json.dumps(result,ensure_ascii=False,indent=2),encoding='utf-8')
        temporary.replace(args.output/'summary.json')
        print(json.dumps({k:v for k,v in result.items() if k in ('cycles','elapsed_seconds','uncovered_seconds','coverage_complete','net_ready_body_change')},ensure_ascii=False),flush=True)
        if args.once or args.report_only or stop.is_set() or result.get('elapsed_seconds',0)>=args.duration_seconds:
            return
        stop.wait(args.interval_seconds)
        if stop.is_set():
            return


if __name__=='__main__':
    main()
