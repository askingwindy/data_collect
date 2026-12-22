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


def pair_metrics(states):
    """Use ledger states for both live and replayed readbacks."""
    if not isinstance(states,dict) or not all(type(n) is int and n>=0 for n in states.values()):
        return dict(pair_tasks=None,pair_backlog=None,cpu_backlog=None,review_backlog=None)
    total=sum(states.values())
    return dict(pair_tasks=total,pair_backlog=total-states.get('done',0),
                cpu_backlog=states.get('queued_cpu',0)+states.get('running_cpu',0),
                review_backlog=states.get('queued',0)+states.get('running',0))


def supply_metrics(report):
    """Keep unique quality-ready bodies separate from source selections and pack assignments."""
    total, targets = report.get('total', {}), report.get('targets', [])
    reviewed = {r['text_id'] for r in targets if r.get('text_id') and r.get('quality') is not None}
    selected = {r['text_id'] for r in targets if r.get('text_id') and
                (r.get('status') == 'selected' or r.get('content_status') == 'selected')}
    clear = [r for r in targets if r.get('text_id') and (r.get('token_count') or 0) >= 32000
             and r.get('dedup_state') == 'checked' and not r.get('open_pair')
             and not r.get('text_holds') and not r.get('source_holds') and not r.get('rights_issue')
             and not r.get('excluded_reasons')
             and r.get('content_status') == 'pending_review' and r.get('status') == 'pending_review'
             and r['text_id'] not in reviewed and r['text_id'] not in selected]
    ready = {r['text_id'] for r in clear}
    # A deferred origin does not rule out a different, as yet unscreened origin of the same body.
    unscreened = {r['text_id'] for r in clear if not r.get('machine_deferred')}
    # Each body can have multiple origins and many pending relations. Count it once
    # among merged bodies, independently of any later quality or selection state.
    checked_open = {r['text_id'] for r in targets if r.get('text_id')
                    and r.get('dedup_state') == 'checked' and r.get('open_pair')}
    states = total.get('pair_states')
    pair_counts=pair_metrics(states)
    pair_count=pair_counts['pair_tasks']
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
    line_keys = ('registered','complete','qualified','checked','machine_selected',
                 'independent_selected','assigned','internal_verified','failed_attempts')
    lines = {kind: {k: values.get(k) for k in line_keys}
             for kind,values in report.get('lines',{}).items() if kind in ('pr','repo')}
    return dict(ready_text_ids=sorted(ready), ready_unique_bodies=len(ready),
                unscreened_ready_bodies=len(unscreened), deferred_ready_bodies=len(ready - unscreened),
                reviewed_unique_bodies=len(reviewed),selected_unique_bodies=len(selected),
                complete=total.get('complete'), screen_passed=total.get('screen_passed'),
                exact_excess=total.get('exact_excess'), pending_merge=total.get('pending_merge'),
                checked=total.get('checked'), checked_open_pair_bodies=len(checked_open),
                unique_bodies=total.get('unique_texts'),pair_states=states,**pair_counts,
                pair_comparisons=total.get('pair_comparisons'),
                lines=lines,
                target=total.get('target'),registered=total.get('registered'),counted=total.get('counted'),
                qualified=total.get('qualified'),over_limit=total.get('over_limit', 0),failed=total.get('statuses',{}).get('failed',0),
                failed_attempts=total.get('failed_attempts'),statuses=total.get('statuses'),
                pairs_per_thousand_unique_bodies=pair_count/total['unique_texts']*1000
                    if pair_count is not None and total.get('unique_texts',0)>0 else None,
                selected_sources=total.get('selected', 0),assigned_sources=total.get('assigned', 0),
                machine_selected=total.get('machine_selected', 0),
                independent_selected=total.get('independent_selected', 0),
                machine_deferred=total.get('machine_deferred', 0),
                machine_excluded=total.get('machine_excluded', 0),
                internally_verified_sources=total.get('internal_verified'),
                retry_items=len(retry_items),recovered_items=len(recovered),
                retry_recovery_rate=len(recovered)/len(retry_items) if retry_items else None,
                network_retry_items=len(network_retry),network_recovered_items=len(network_recovered),
                network_recovery_rate=len(network_recovered)/len(network_retry) if network_retry else None,
                attempts=total.get('attempts'), network_requests=total.get('network_requests'),
                source_requests=total.get('requests'), rights_requests=total.get('rights_requests'),
                rights_cache_hits=total.get('rights_cache_hits'),
                limitations='内部清单。complete 统计原件和许可均有存储位置的来源，unique_bodies 按清洗正文全等去重，待终审。checked 仅指已归并，checked_open_pair_bodies 按其中涉及未结配对的正文去重。待审仅含 pending_review 且无已有质审或选中、无阻塞的唯一正文。配对累计量为 pair_states 各状态任务数之和，按批内 unique_texts 换算。入包分片须独立回读。恢复分母按有失败尝试的原对象。')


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


def run_cycle(config, output, *, runner=subprocess.run, now=time.time, stop=None):
    """Run explicitly supplied existing one-pass commands, continuing independent stages."""
    if os.getenv('DATACOLLECT_MODE','dev') != 'dev':
        raise ValueError('Single-machine dev only')
    for spec in config['commands']:
        argv=spec.get('argv')
        if (not isinstance(argv,list) or not argv or not all(isinstance(v,str) for v in argv)
                or any(v.split('=',1)[0] in ('--continuous','--interval') for v in argv)
                or not re.fullmatch('[A-Za-z0-9_-]+',spec.get('name',''))):
            raise ValueError('Use named one-pass argv commands')
    output=Path(output)
    output.mkdir(parents=True,exist_ok=True)
    cycle=dict(start=now(),stages=[],interval_seconds=config.get('interval_seconds'))
    for spec in config['commands']:
        if stop is not None and stop.is_set():
            cycle['interrupted']=True
            break
        argv=spec['argv']
        name=spec['name']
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
        # A task-level retry is a ledger outcome, not a failure of the poll itself.
        logical_errors=[r for r in rows if isinstance(r,dict) and r.get('error')]
        failed_ids=[r['task_id'] for r in logical_errors if r.get('task_id')]
        if failed_ids:
            stage['failed_pair_ids']=failed_ids
        if len(logical_errors)>len(failed_ids):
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
            pairs=[r for r in rows if isinstance(r,dict) and r.get('task_id')
                   and not r.get('error') and r.get('status')!='superseded']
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


def recent_throughput(samples, times, duration=900):
    """Compare the two ledger readings nearest the window boundaries, using actual time."""
    if len(times) < 2 or times[-1] <= times[0]:
        return None
    i = min(range(len(times)-1), key=lambda k: abs(times[-1]-times[k]-duration))
    start, end = samples[i], samples[-1]
    span = times[-1] - times[i]

    def change(key):
        if all(type(s.get(key)) is int for s in (start, end)):
            return end[key] - start[key]
        return None

    counted = change('counted')
    cpu = [s['cpu_backlog'] for s in samples[i:] if type(s.get('cpu_backlog')) is int]
    return dict(start=times[i], end=times[-1], seconds=span,
                registered=change('registered'), complete=change('complete'), counted=counted,
                qualified=change('qualified'), exact_excess=change('exact_excess'),
                counted_per_minute=60*counted/span if span > 0 and counted is not None else None,
                unique_bodies=change('unique_bodies'), selected=change('selected_sources'),
                internally_verified=change('internally_verified_sources'),
                network_requests=change('network_requests'), source_requests=change('source_requests'),
                rights_requests=change('rights_requests'), rights_cache_hits=change('rights_cache_hits'),
                cpu_backlog_peak=max(cpu, default=None), cpu_change=change('cpu_backlog'),
                review_change=change('review_backlog'), failed_attempts=change('failed_attempts'),
                longest_interval=max(b-a for a,b in zip(times[i:],times[i+1:])))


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
            if 'supply' in stage and stage['ok']:
                sample=stage['supply']
                if 'pair_states' in sample:
                    sample={k:v for k,v in sample.items() if not k.endswith('_backlog')}
                    sample.update(pair_metrics(sample['pair_states']))
                samples.append(sample)
                timed_samples.append(stage)
                last[name]=dict(stage,supply=sample)
            else:
                last[name]=stage
    start=samples[0] if samples else {}
    latest=samples[-1] if samples else {}
    interrupted=sum(bool(e.get('interrupted')) for e in events)
    # Absence of a readback is not proof that sampling was intentionally paused.
    pauses = sum(event.get('paused') is True for event in events)
    span=timed_samples[-1]['end']-timed_samples[0]['end'] if samples else 0
    # A successful first readback may finish seconds after the process started.
    # If an endpoint failed, still end the run at its deadline and flag coverage.
    first_ok=bool(samples and timed_samples[0] in events[0]['stages'])
    last_ok=bool(samples and timed_samples[-1] in events[-1]['stages'])
    baseline=timed_samples[0]['end'] if first_ok else events[0]['start']
    endpoint=timed_samples[-1]['end'] if last_ok else events[-1]['end']
    readback_gaps=[]
    for a,b in zip(timed_samples,timed_samples[1:]):
        if b['end']-a['end']>interval*1.5:
            readback_gaps.append(dict(start=a['end'],end=b['end'],seconds=b['end']-a['end']))
    valid_endpoints=bool(first_ok and last_ok and span>=duration
                         and all(type(s['supply'].get(k)) is int and s['supply'][k]>=0
                                 for s in (timed_samples[0],timed_samples[-1])
                                 for k in ('unique_bodies','pair_tasks')))
    def delta(key):
        return latest[key]-start[key] if all(s.get(key) is not None for s in (start,latest)) else None

    def per_hour(change):
        return change*3600/span if span>0 and change is not None else None

    delta_unique,delta_pairs=delta('unique_bodies'),delta('pair_tasks')
    delta_ready,delta_backlog=delta('ready_unique_bodies'),delta('pair_backlog')
    pair_generation = delta_pairs/delta_unique*1000 if delta_unique is not None and delta_unique>0 and delta_pairs is not None and delta_pairs>=0 else None
    cpu=[s for e in events for s in e['stages'] if 'pairs_observed' in s]
    count=sum(s['pairs_observed'] for s in cpu)
    milliseconds=sum(s['pair_elapsed_ms'] for s in cpu)
    return dict(scope='single_machine_observation_not_production_acceptance', cycles=len(events),
        window_start=events[0]['start'],window_end=events[-1]['end'],elapsed_seconds=elapsed,
        observed_seconds=max(0,elapsed-missing),uncovered_seconds=missing,gaps=gaps,malformed_lines=malformed_lines,
        readback_elapsed_seconds=span,target_seconds=duration,remaining_seconds=max(0,duration-(endpoint-baseline)),
        coverage_complete=elapsed>=duration and len(events)>1 and not gaps and not malformed_lines
                          and not interrupted and not pauses and not failed_stages and valid_endpoints and not readback_gaps,
        interrupted_cycles=interrupted,paused_cycles=pauses,
        valid_initial_final_readbacks=valid_endpoints,readback_gaps=readback_gaps,failed_stage_observations=failed_stages,
        stable_production_claim=False,unresolved_command_failures=failed,command_recoveries=recoveries,
        latest_stages=last,latest_supply=latest,
        recent_throughput=recent_throughput(samples,[stage['end'] for stage in timed_samples]),
        net_ready_body_change=delta_ready,net_ready_bodies_per_hour=per_hour(delta_ready),
        newly_ready_text_ids=sorted(set(latest.get('ready_text_ids',[]))-set(start.get('ready_text_ids',[]))) if samples else [],
        selected_source_change=delta('selected_sources'),assigned_source_change=delta('assigned_sources'),
        internally_verified_change=delta('internally_verified_sources'),
        internally_verified_per_hour=per_hour(delta('internally_verified_sources')),
        failed_attempt_change=delta('failed_attempts'),
        line_verified_change={kind: latest['lines'][kind]['internal_verified']-start['lines'][kind]['internal_verified']
            for kind in ('pr','repo') if all(type(sample.get('lines',{}).get(kind,{}).get('internal_verified')) is int
                                              for sample in (start,latest))},
        new_unique_body_delta=delta_unique,new_pair_task_delta=delta_pairs,
        new_pair_tasks_per_hour=per_hour(delta_pairs),pair_backlog_change=delta_backlog,
        pair_backlog_change_per_hour=per_hour(delta_backlog),
        cpu_backlog_change=delta('cpu_backlog'),review_backlog_change=delta('review_backlog'),
        failed_pair_attempts=sum(len(s.get('failed_pair_ids',[])) for e in events for s in e['stages']),
        pairs_per_thousand_new_unique_bodies=pair_generation,
        pair_generation_derivation='(末次pair_states合计-初次pair_states合计)/(末次批内unique_texts-初次批内unique_texts)*1000。分母不为正或任务量回退时为未知。CPU观察数和耗时另报。',
        pair_observations=count,pair_elapsed_ms=milliseconds,
        milliseconds_per_thousand_pairs=milliseconds/count*1000 if count else None,
        distinct_observed_pairs=len({p for s in cpu for p in s['pair_ids']}),
        limitation='定时采样之间非连续探针。超1.5采样间隔记缺口，断进程后从同一目录续记。有失败、无有效初末读数或有读数长中断均不认连续覆盖。24小时有缺口不可声称稳定。HTTP/DNS恢复仅来自实际命令或原对象尝试。')


def read_events(path):
    events, malformed=[],0
    if Path(path).exists():
        for line in Path(path).read_bytes().splitlines():
            try:
                event=json.loads(line)
                if not isinstance(event,dict) or not isinstance(event.get('stages'),list) or not {'start','end'}<=event.keys():
                    raise ValueError('Incomplete observation')
                events.append(event)
            except ValueError:
                malformed+=1
    return events,malformed
