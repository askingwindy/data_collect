#!/usr/bin/env python3
"""Read-only collection-ledger reconciliation; no network or automatic quality decisions."""
import argparse
import csv
import json
import re
import sys
from collections import Counter, defaultdict
from pathlib import Path
from urllib.parse import urlsplit

sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from datacollect.store import ROOT,WORK
from datacollect.text import CounterTokens

CHANNELS=('debian','pypi','maven')


def canonical_upstream(value):
    value=(value or '').strip()
    value=re.sub(r'^scm:(?:git|hg|svn):','',value,flags=re.I)
    value=re.sub(r'^git@([^:]+):',r'https://\1/',value)
    parsed=urlsplit(value if '://' in value else 'https://'+value)
    host=(parsed.hostname or '').lower().removeprefix('www.')
    path=parsed.path.lower().rstrip('/').removesuffix('.git').rstrip('/')
    # A CRAN package or GitWeb project can be identified by its meaningful query.
    query=('?'+parsed.query.lower()) if parsed.query else ''
    return host+path+query if host else ''


def read_csv(path):
    with path.open(encoding='utf-8',newline='') as stream:
        return list(csv.DictReader(stream))


def integer(value):
    try:
        if value is None or str(value).strip()=='':return None
        result=int(value)
        return result if result>=0 else None
    except (ValueError,TypeError):
        return None


def collect(base=WORK/'net',repository=ROOT,channels=CHANNELS,expected_projects=100,identities=None,recount=False):
    projects,items,errors=[],[],[]
    manual=identities or {}
    counter=CounterTokens(WORK/'models/qwen2.5.json') if recount else None
    for channel in channels:
        for kind,destination in (('projects',projects),('items',items)):
            path=base/channel/(kind+'.csv')
            if not path.is_file():
                errors.append(dict(channel=channel,kind='missing_input',path=str(path)))
                continue
            for record in read_csv(path):
                destination.append(dict(channel=channel,**record))
    by_project={}
    by_upstream=defaultdict(list)
    for project in projects:
        key=(project['channel'],project.get('project',''))
        if not key[1] or key in by_project:
            errors.append(dict(kind='missing_or_duplicate_project',channel=key[0],project=key[1]))
        by_project[key]=project
        derived=manual.get(key) or project.get('derived_upstream') or project.get('upstream_family') or project.get('upstream')
        canonical=canonical_upstream(derived)
        project['canonical_upstream']=canonical
        project['identity_basis']='manual_override' if key in manual else 'derived_upstream' if project.get('derived_upstream') else 'upstream_family' if project.get('upstream_family') else 'declared_upstream'
        if not canonical:
            errors.append(dict(kind='missing_upstream',channel=key[0],project=key[1]))
        else:
            by_upstream[canonical].append(dict(channel=key[0],project=key[1]))
    duplicate_upstreams={key:value for key,value in by_upstream.items() if len(value)>1}
    for key,value in duplicate_upstreams.items():
        errors.append(dict(kind='duplicate_upstream',upstream=key,projects=value))
    for channel in channels:
        count=sum(p['channel']==channel for p in projects)
        if count!=expected_projects:
            errors.append(dict(kind='project_count_mismatch',channel=channel,expected=expected_projects,actual=count))
    grouped=defaultdict(list)
    item_keys=set()
    bands={'<128000':dict(raw_members=0,counted=0,long_count=0,raw_bytes=0),'>=128000':dict(raw_members=0,counted=0,long_count=0,raw_bytes=0)}
    for item in items:
        key=(item['channel'],item.get('project',''))
        group=by_project.get(key)
        if group is None:
            errors.append(dict(kind='orphan_item',channel=key[0],project=key[1],path=item.get('path')))
        item['canonical_upstream']=group.get('canonical_upstream','') if group else canonical_upstream(item.get('upstream'))
        if group and canonical_upstream(item.get('upstream'))!=canonical_upstream(group.get('upstream')):
            errors.append(dict(kind='item_project_upstream_mismatch',channel=key[0],project=key[1],path=item.get('path'),item_upstream=item.get('upstream'),project_upstream=group.get('upstream')))
        native_key=(*key,item.get('path',''))
        if native_key in item_keys or not native_key[-1]:
            errors.append(dict(kind='missing_or_duplicate_native_path',channel=key[0],project=key[1],path=native_key[-1]))
        item_keys.add(native_key)
        grouped[key].append(item)
        tokens=integer(item.get('tokens'))
        declared_bytes=integer(item.get('raw_bytes'))
        raw_path=repository/item.get('raw_path','')
        clean_path=repository/item.get('clean_path','')
        item['raw_exists']=bool(item.get('raw_path')) and raw_path.is_file()
        item['clean_exists']=bool(item.get('clean_path')) and clean_path.is_file()
        item['count_success']=tokens is not None and item['clean_exists']
        item['length_only_long']=bool(item['count_success'] and tokens>=32768)
        if not item['raw_exists']:
            errors.append(dict(kind='missing_raw_file',channel=key[0],project=key[1],path=item.get('raw_path')))
        elif declared_bytes is None or raw_path.stat().st_size!=declared_bytes:
            errors.append(dict(kind='raw_size_mismatch',channel=key[0],project=key[1],path=item.get('raw_path'),declared=declared_bytes,actual=raw_path.stat().st_size))
        if tokens is not None and not item['clean_exists']:
            errors.append(dict(kind='count_without_clean_file',channel=key[0],project=key[1],path=item.get('clean_path')))
        if tokens is None and item.get('clean_path'):
            errors.append(dict(kind='clean_path_without_integer_count',channel=key[0],project=key[1],path=item.get('clean_path')))
        if counter is not None and item['count_success']:
            try:
                actual=counter.count(clean_path.read_text(encoding='utf-8'))
                if actual!=tokens:
                    errors.append(dict(kind='token_recount_mismatch',channel=key[0],project=key[1],path=item.get('clean_path'),declared=tokens,actual=actual))
                    item['count_success']=False
                    item['length_only_long']=False
            except Exception as exc:
                errors.append(dict(kind='token_recount_failed',channel=key[0],project=key[1],error=str(exc)))
                item['count_success']=False
                item['length_only_long']=False
        if declared_bytes is not None:
            band=bands['<128000' if declared_bytes<128000 else '>=128000']
            band['raw_members']+=bool(item['raw_exists'])
            band['raw_bytes']+=declared_bytes if item['raw_exists'] else 0
            band['counted']+=bool(item['count_success'])
            band['long_count']+=bool(item['length_only_long'])
    for key,project in by_project.items():
        rows=grouped[key]
        raw_count=sum(i['raw_exists'] for i in rows)
        count=sum(i['count_success'] for i in rows)
        long_count=sum(i['length_only_long'] for i in rows)
        # Maven's existing sampled_count means successful measured members; its failed entries still have item rows.
        sampled_actual=count if key[0]=='maven' else len(rows)
        for field,actual in (('sampled_count',sampled_actual),('counted_count',count),('long_count',long_count)):
            declared=integer(project.get(field))
            if field=='counted_count' and field not in project:continue
            if declared is None or declared!=actual:
                errors.append(dict(kind='project_item_count_mismatch',channel=key[0],project=key[1],field=field,declared=project.get(field),actual=actual))
        omitted=max(integer(project.get('omitted_count')) or 0,integer(project.get('unmeasured_count')) or 0)
        failed=max(integer(project.get('failed_count')) or 0,len(rows)-count)
        large=integer(project.get('large_count'))
        status=(project.get('status') or '').lower()
        scanned=status in ('complete','inventoried','archive_scanned','no_large')
        ledger_error=any(e.get('channel')==key[0] and e.get('project')==key[1] for e in errors)
        fully_measured=bool(scanned and large is not None and large==len(rows) and count==len(rows) and raw_count==len(rows) and not omitted and not failed and not ledger_error)
        if scanned and large is not None and large<len(rows):
            errors.append(dict(kind='more_sampled_than_large_inventory',channel=key[0],project=key[1],large_count=large,items=len(rows)))
            fully_measured=False
        project.update(measured_raw_count=raw_count,successful_counted_count=count,measured_long_count=long_count,
                       observed_item_rows=len(rows),counting_failures=failed,unmeasured_members=omitted,
                       fully_measured_in_declared_frame=fully_measured,
                       zero_long_in_fully_measured_frame=fully_measured and long_count==0,
                       coverage='fully_measured_in_declared_frame' if fully_measured else 'unknown_or_incomplete')
    successful=sum(bool(i['count_success']) for i in items)
    longs=sum(bool(i['length_only_long']) for i in items)
    all_full=all(p.get('fully_measured_in_declared_frame',False) for p in projects)
    summary=dict(scope='collection and length reconciliation only; no quality or rights acceptance',
        expected_projects_per_channel=expected_projects,channels={},projects=len(projects),unique_upstreams=len(by_upstream),
        duplicate_upstreams=duplicate_upstreams,item_rows=len(items),raw_count=sum(i['raw_exists'] for i in items),
        clean_count=sum(i['clean_exists'] for i in items),counted_count=successful,long_count=longs,
        zero_long_projects_in_fully_measured_frame=sum(p.get('zero_long_in_fully_measured_frame',False) for p in projects),
        unknown_or_incomplete_projects=sum(not p.get('fully_measured_in_declared_frame',False) for p in projects),
        raw_byte_bands=bands,errors=errors,ledger_consistent=not errors,
        measurement_complete=bool(projects) and not errors and all_full,
        sampled_column_basis={'maven':'successfully measured item count; failures remain separate rows','pypi':'attempted captured member rows','debian':'attempted captured member rows'},
        token_verification='Qwen2.5 full-text recount' if recount else 'stored nonnegative integer count and referenced file presence; no retokenization',
        accepted_count=None,
        caveat='No automatic quality decisions. Failures, no archive, censored or omitted members remain unknown. A zero refers only to the per-channel declared source/file-size frame, not all possible native originals or accepted supply.')
    for channel in channels:
        ps=[p for p in projects if p['channel']==channel]
        its=[i for i in items if i['channel']==channel]
        summary['channels'][channel]=dict(projects=len(ps),unique_upstreams=len({p['canonical_upstream'] for p in ps if p['canonical_upstream']}),
            raw_count=sum(i['raw_exists'] for i in its),clean_count=sum(i['clean_exists'] for i in its),
            counted_count=sum(i['count_success'] for i in its),long_count=sum(i['length_only_long'] for i in its),
            zero_long_in_fully_measured_frame=sum(p.get('zero_long_in_fully_measured_frame',False) for p in ps),
            unknown_or_incomplete_projects=sum(not p.get('fully_measured_in_declared_frame',False) for p in ps),
            statuses=dict(Counter(p.get('status','') for p in ps)))
    ranked=sorted(((p.get('measured_long_count',0),p['channel'],p['project']) for p in projects),reverse=True)
    summary['concentration']={f'top{n}':dict(long_count=sum(p[0] for p in ranked[:n]),share=sum(p[0] for p in ranked[:n])/longs if longs else None,
        projects=[dict(channel=p[1],project=p[2],long_count=p[0]) for p in ranked[:n]]) for n in (1,5,10)}
    return summary,projects,items


def emit(output,summary,projects,items):
    output.mkdir(parents=True,exist_ok=True)
    (output/'summary.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
    for name,rows in (('projects',projects),('items',items)):
        fields=['channel']+sorted({key for row in rows for key in row if key!='channel'})
        with (output/(name+'.csv')).open('w',encoding='utf-8',newline='') as stream:
            writer=csv.DictWriter(stream,fieldnames=fields)
            writer.writeheader();writer.writerows(rows)


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--base',type=Path,default=WORK/'net')
    parser.add_argument('--output',type=Path,default=WORK/'net/rollup')
    parser.add_argument('--expected-projects',type=int,default=100)
    parser.add_argument('--identity-file',type=Path,help='manual CSV channel,project,upstream; preserves declared identity alongside canonical identity')
    parser.add_argument('--recount',action='store_true')
    args=parser.parse_args()
    identities={(r['channel'],r['project']):r['upstream'] for r in read_csv(args.identity_file)} if args.identity_file else {}
    summary,projects,items=collect(args.base,expected_projects=args.expected_projects,identities=identities,recount=args.recount)
    emit(args.output,summary,projects,items)
    print(json.dumps({k:summary[k] for k in ('projects','unique_upstreams','item_rows','counted_count','long_count','ledger_consistent','measurement_complete')},ensure_ascii=False))
    return 0 if summary['measurement_complete'] else 1


if __name__=='__main__':
    raise SystemExit(main())
