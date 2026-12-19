"""Single-machine command observations; append facts and expose uncovered time."""
import json
import os
from pathlib import Path
import re
import subprocess
import time


def failure_kind(text):
    lower = text.lower()
    for kind, pattern in [('dns', r'name or service not known|temporary failure in name|nodename nor servname|getaddrinfo|name resolution'),
                          ('timeout', r'timed? ?out|timeout'), ('rate_limit', r'http.? (?:429|403)|rate limit'),
                          ('connection', r'connection reset|connection refused|connection aborted|network is unreachable'),
                          ('server', r'http.? 5\d\d')]:
        if re.search(pattern, lower):
            return kind
    return 'command_error'


def supply_metrics(report):
    """Keep unique quality-ready bodies separate from source selections and pack assignments."""
    total, targets = report.get('total', {}), report.get('targets', [])
    reviewed = {r['text_id'] for r in targets if r.get('text_id') and r.get('quality') is not None}
    selected = {r['text_id'] for r in targets if r.get('text_id') and
                (r.get('status') == 'selected' or r.get('content_status') == 'selected')}
    ready = {r['text_id'] for r in targets if r.get('text_id') and r.get('token_count', 0) >= 32768
             and r.get('dedup_state') == 'checked' and not r.get('open_pair')
             and not r.get('text_holds') and not r.get('source_holds') and not r.get('rights_issue')
             and r.get('content_status') == 'pending_review' and r.get('status') == 'pending_review'
             and r.get('quality') is None} - reviewed - selected
    states = total.get('pair_states')
    pair_count = sum(states.values()) if isinstance(states, dict) else None
    retry_items, recovered, network_retry, network_recovered = set(), set(), set(), set()
    for row in targets:
        attempts = row.get('attempts', [])
        failed = [i for i, a in enumerate(attempts) if a['outcome'] in ('failed','deferred','interrupted')]
        if not failed:
            continue
        number = row['item_id']
        retry_items.add(number)
        complete = any(a['outcome'] not in ('failed','deferred','interrupted','working') for a in attempts[failed[0]+1:])
        if complete:
            recovered.add(number)
        if any(failure_kind(attempts[i].get('reason') or '') != 'command_error' for i in failed):
            network_retry.add(number)
            if complete:
                network_recovered.add(number)
    return dict(ready_text_ids=sorted(ready), ready_unique_bodies=len(ready),
                reviewed_unique_bodies=len(reviewed),selected_unique_bodies=len(selected),
                unique_bodies=total.get('unique_texts'),pair_states=states,pair_tasks=pair_count,
                pairs_per_thousand_unique_bodies=pair_count/total['unique_texts']*1000
                    if pair_count is not None and total.get('unique_texts',0)>0 else None,
                selected_sources=total.get('selected', 0),assigned_sources=total.get('assigned', 0),
                internally_verified_sources=total.get('internal_verified', 0),
                retry_items=len(retry_items),recovered_items=len(recovered),
                retry_recovery_rate=len(recovered)/len(retry_items) if retry_items else None,
                network_retry_items=len(network_retry),network_recovered_items=len(network_recovered),
                network_recovery_rate=len(network_recovered)/len(network_retry) if network_retry else None,
                attempts=total.get('attempts'), network_requests=total.get('network_requests'),
                limitations='内部清单。待审仅含pending_review且无已有质审或选中、无阻塞的唯一正文。配对累计量为真实pair_states各状态任务数之和，按批内unique_texts换算。入包分片须独立回读。恢复分母按有失败尝试的原对象。')


def parse_output(text):
    try:
        result = json.loads(text)
        rows = [result]
    except ValueError:
        rows=[]
        for line in text.splitlines():
            try:
                rows.append(json.loads(line))
            except ValueError:
                pass
    return rows


def run_cycle(config, output, *, runner=subprocess.run, now=time.time):
    """Run explicitly supplied existing one-pass commands, continuing independent stages."""
    if os.getenv('DATACOLLECT_MODE','dev') != 'dev':
        raise ValueError('Single-machine dev only')
    for spec in config['commands']:
        argv=spec.get('argv')
        if (not isinstance(argv,list) or not argv or not all(isinstance(v,str) for v in argv)
                or any(v in argv for v in ('--allow-low-overlap','--continuous'))
                or not re.fullmatch('[A-Za-z0-9_-]+',spec.get('name',''))):
            raise ValueError('Use named one-pass argv commands with automatic closure disabled')
    output=Path(output)
    output.mkdir(parents=True,exist_ok=True)
    cycle=dict(start=now(),stages=[],interval_seconds=config.get('interval_seconds'))
    for spec in config['commands']:
        argv=spec['argv']
        if not isinstance(argv,list) or not argv or not all(isinstance(v,str) for v in argv):
            raise ValueError('Each command requires a literal argv array')
        if any(v in argv for v in ('--allow-low-overlap','--continuous')):
            raise ValueError('Use one-pass commands with automatic closure disabled')
        name=spec['name']
        if not re.fullmatch('[A-Za-z0-9_-]+',name):
            raise ValueError('Use a simple stage name')
        stage=dict(name=name,start=now())
        try:
            process=runner(argv,cwd=config.get('cwd'),capture_output=True,text=True,
                           timeout=spec.get('timeout_seconds',300),check=False)
            stdout,stderr=process.stdout or '',process.stderr or ''
            stage.update(returncode=process.returncode,ok=process.returncode==0)
        except subprocess.TimeoutExpired as error:
            stdout,stderr=error.stdout or '',error.stderr or ''
            stdout=stdout.decode(errors='replace') if isinstance(stdout,bytes) else stdout
            stderr=stderr.decode(errors='replace') if isinstance(stderr,bytes) else stderr
            stage.update(returncode=None,ok=False,error='timeout')
        except OSError as error:
            stdout,stderr='',str(error)
            stage.update(returncode=None,ok=False,error=type(error).__name__)
        stage['end']=now()
        stage['seconds']=max(0,stage['end']-stage['start'])
        rows=parse_output(stdout)
        # Commands may emit JSON errors while exiting zero; retain their failure state.
        logical_errors=[r for r in rows if isinstance(r,dict) and r.get('error')]
        if logical_errors:
            stage['ok']=False
        if not stage['ok']:
            stage['failure_kind']=failure_kind(stderr+'\n'+stdout)
            if stage.get('error')=='timeout':
                stage['failure_kind']='timeout'
        if spec.get('kind')=='supply':
            if rows and isinstance(rows[-1],dict) and isinstance(rows[-1].get('targets'),list):
                stage['supply']=supply_metrics(rows[-1])
                if not all(type(stage['supply'].get(k)) is int and stage['supply'][k]>=0
                           for k in ('unique_bodies','pair_tasks')):
                    stage.update(ok=False,failure_kind='invalid_supply_readback')
            else:
                stage.update(ok=False,failure_kind='missing_supply_readback')
        if spec.get('kind')=='cpu':
            pairs=[r for r in rows if isinstance(r,dict) and r.get('task_id') and not r.get('error')]
            stage['pairs_observed']=len(pairs)
            stage['pair_elapsed_ms']=sum(r.get('elapsed_ms',0) for r in pairs)
            stage['milliseconds_per_thousand_pairs']=stage['pair_elapsed_ms']/len(pairs)*1000 if pairs else None
            stage['pair_ids']=[r['task_id'] for r in pairs]
        # Supply JSON can be megabytes. Persist its compact derived ledger facts only.
        if spec.get('kind') != 'supply':
            with (output/(name+'.log')).open('a',encoding='utf-8') as log:
                log.write(f'\n[{stage["start"]}] {json.dumps(argv,ensure_ascii=False)}\n{stdout}\n{stderr}\n')
        elif not stage['ok']:
            stage['error_excerpt']=(stderr or stdout)[:1000]
        cycle['stages'].append(stage)
    cycle['end']=now()
    with (output/'observations.jsonl').open('a',encoding='utf-8') as stream:
        stream.write(json.dumps(cycle,ensure_ascii=False)+'\n')
        stream.flush()
        os.fsync(stream.fileno())
    return cycle


def summarize(events, interval, duration=86400, malformed_lines=0):
    if not events:
        return dict(observed_seconds=0,coverage_complete=False,malformed_lines=malformed_lines)
    events=sorted(events,key=lambda e:e['start'])
    gaps=[]
    for a,b in zip(events,events[1:]):
        step=a.get('interval_seconds') or interval
        gap=max(0,b['start']-a['end']-step*1.5)
        if gap:
            gaps.append(dict(start=a['end']+step,end=b['start'],seconds=b['start']-a['end']-step))
    elapsed=max(0,events[-1]['end']-events[0]['start'])
    missing=sum(g['seconds'] for g in gaps)
    last,failed,recoveries={}, {}, []
    samples=[]
    timed_samples=[]
    failed_stages=0
    for event in events:
        for stage in event['stages']:
            name=stage['name']
            if not stage['ok']:
                failed_stages+=1
                failed.setdefault(name,stage['start'])
            elif name in failed:
                recoveries.append(dict(stage=name,failure_start=failed.pop(name),recovered_at=stage['end']))
            last[name]=stage
            if 'supply' in stage and stage['ok']:
                samples.append(stage['supply'])
                timed_samples.append(stage)
    start=samples[0] if samples else {}
    latest=samples[-1] if samples else {}
    readback_gaps=[]
    for a,b in zip(timed_samples,timed_samples[1:]):
        if b['end']-a['end']>interval*1.5:
            readback_gaps.append(dict(start=a['end'],end=b['end'],seconds=b['end']-a['end']))
    valid_endpoints=bool(timed_samples and timed_samples[0] in events[0]['stages']
                         and timed_samples[-1] in events[-1]['stages']
                         and timed_samples[-1]['end']-timed_samples[0]['end']>=duration
                         and all(type(s['supply'].get(k)) is int and s['supply'][k]>=0
                                 for s in (timed_samples[0],timed_samples[-1])
                                 for k in ('unique_bodies','pair_tasks')))
    delta_unique = latest.get('unique_bodies',0)-start.get('unique_bodies',0) if samples and all(s.get('unique_bodies') is not None for s in (start,latest)) else None
    delta_pairs = latest.get('pair_tasks',0)-start.get('pair_tasks',0) if samples and all(s.get('pair_tasks') is not None for s in (start,latest)) else None
    pair_generation = delta_pairs/delta_unique*1000 if delta_unique is not None and delta_unique>0 and delta_pairs is not None and delta_pairs>=0 else None
    cpu=[s for e in events for s in e['stages'] if 'pairs_observed' in s]
    count=sum(s['pairs_observed'] for s in cpu)
    milliseconds=sum(s['pair_elapsed_ms'] for s in cpu)
    return dict(scope='single_machine_observation_not_production_acceptance', cycles=len(events),
        window_start=events[0]['start'],window_end=events[-1]['end'],elapsed_seconds=elapsed,
        observed_seconds=max(0,elapsed-missing),uncovered_seconds=missing,gaps=gaps,malformed_lines=malformed_lines,
        target_seconds=duration,remaining_seconds=max(0,duration-elapsed),
        coverage_complete=elapsed>=duration and len(events)>1 and not gaps and not malformed_lines
                          and not failed_stages and valid_endpoints and not readback_gaps,
        valid_initial_final_readbacks=valid_endpoints,readback_gaps=readback_gaps,failed_stage_observations=failed_stages,
        stable_production_claim=False,unresolved_command_failures=failed,command_recoveries=recoveries,
        latest_stages=last,latest_supply=latest,
        net_ready_body_change=latest.get('ready_unique_bodies',0)-start.get('ready_unique_bodies',0) if samples else None,
        newly_ready_text_ids=sorted(set(latest.get('ready_text_ids',[]))-set(start.get('ready_text_ids',[]))) if samples else [],
        selected_source_change=latest.get('selected_sources',0)-start.get('selected_sources',0) if samples else None,
        assigned_source_change=latest.get('assigned_sources',0)-start.get('assigned_sources',0) if samples else None,
        new_unique_body_delta=delta_unique,new_pair_task_delta=delta_pairs,
        pairs_per_thousand_new_unique_bodies=pair_generation,
        pair_generation_derivation='(末次pair_states合计-初次pair_states合计)/(末次批内unique_texts-初次批内unique_texts)*1000。分母不为正或任务量回退时为未知。CPU观察数和耗时另报。',
        pair_observations=count,pair_elapsed_ms=milliseconds,
        milliseconds_per_thousand_pairs=milliseconds/count*1000 if count else None,
        distinct_observed_pairs=len({p for s in cpu for p in s['pair_ids']}),
        limitation='定时采样之间非连续探针。超1.5采样间隔记缺口，断进程后从同一目录续记。有失败、无有效初末读数或有读数长中断均不认连续覆盖。24小时有缺口不可声称稳定。HTTP/DNS恢复仅来自实际命令或原对象尝试。')


def read_events(path):
    events, malformed=[],0
    if Path(path).exists():
        for line in Path(path).read_text(encoding='utf-8').splitlines():
            try:
                events.append(json.loads(line))
            except ValueError:
                malformed+=1
    return events,malformed
