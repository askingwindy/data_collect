"""Offline inventory differences, preserving first facts; no network or task DB."""
import argparse
import csv
import json
from collections import Counter
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

FIELDS = ['channel','project','kind','native_key','status','raw_bytes','tokens','raw_path','clean_path','url','failure']
KEY = ('channel','project','kind','native_key')


def read_csv(path):
    if not path.exists():
        return []
    with path.open(newline='', encoding='utf-8') as stream:
        return list(csv.DictReader(stream))


def key(row):
    return tuple(row[k] for k in KEY)


def object_row(row, apache=False):
    project = row['project']
    channel = 'GitHub'
    if apache:
        project = 'apache/' + project
    elif project.startswith('crates.io/'):
        channel, project = 'crates.io', project.removeprefix('crates.io/')
    return dict(channel=channel, project=project, kind='code', native_key=row['path'],
                status=row['status'], raw_bytes=str(row.get('raw_bytes','')), tokens=str(row.get('tokens','')),
                raw_path=row.get('raw_path',''), clean_path=row.get('clean_path',''),
                url=row.get('url',''), failure=row.get('failure',''))


def inventory(work):
    required=['asf/items.csv','asf/projects.csv','native/items.csv','native/summary.json']
    for name in required:
        if not (work/name).is_file(): raise ValueError('Missing input evidence: '+name)
    objects, projects = [], []
    for name, apache in [('asf',True),('native',False)]:
        rows = read_csv(work/name/'items.csv')
        objects.extend(object_row(r,apache) for r in rows)
        if apache:
            reports = read_csv(work/name/'projects.csv')
        else:
            path = work/name/'summary.json'
            reports = json.loads(path.read_text())['projects'] if path.exists() else []
        names=[r['repository_name'] if apache else r['project'] for r in reports]
        if not names or len(names)!=len(set(names)):
            raise ValueError('Missing or repeated project denominator: '+name)
        if not {r['project'] for r in rows} <= set(names):
            raise ValueError('Object outside project denominator: '+name)
        for item in rows:
            if item['status'] not in {'counted','failed','not_measured_budget'} or int(item['raw_bytes'])<=0:
                raise ValueError('Invalid object state/size: '+name)
            if item['status']=='counted' and (not item.get('tokens') or int(item['tokens'])<0):
                raise ValueError('Counted object lacks token evidence')
        for report in reports:
            project = report['repository_name'] if apache else report['project']
            own = [r for r in rows if r['project']==project]
            counted = [r for r in own if r['status']=='counted']
            for column,expected in ((('measured' if apache else 'counted'),len(counted)),
                                    (('failed' if apache else 'failed_files'),sum(r['status']=='failed' for r in own))):
                if column in report and int(report[column])!=expected:
                    raise ValueError('Project/object measured denominator differs: '+project)
            complete = str(report.get('inventory_complete') if apache else report.get('source_inventory_complete')).lower()=='true'
            long = sum(int(r.get('tokens') or 0)>=32768 for r in counted)
            projects.append(dict(channel='GitHub' if apache or not project.startswith('crates.io/') else 'crates.io',
                                 project='apache/'+project if apache else project.removeprefix('crates.io/'),
                                 inventory_complete=complete, directory_incomplete=not complete,
                                 tail_unverified=apache and not bool(report.get('archive_integrity')),
                                 complete_tail_unverified=apache and complete and not bool(report.get('archive_integrity')),
                                 no_measured=not bool(counted),
                                 measured=len(counted), measured_zero_long=bool(counted) and long==0,
                                 long_candidates=long, not_measured_budget=sum(r['status']=='not_measured_budget' for r in own),
                                 failures=sum(r['status']=='failed' for r in own),
                                 scope='measured_subset_not_supply_or_acceptance'))
    return objects, projects


def reconcile(incoming, previous):
    """First facts remain current; changed observations become explicit conflicts."""
    records, conflicts, added = {}, [], []
    for row in previous:
        if key(row) in records:
            raise ValueError('Repeated business key in previous inventory')
        records[key(row)] = dict(row)
    for row in incoming:
        identity = key(row)
        if identity not in records:
            records[identity] = dict(row)
            added.append(identity)
        elif records[identity] != row:
            conflicts.append(dict(business_key=list(identity), first=records[identity], observed=row))
    return list(records.values()), added, conflicts


def resolve_gap_observations(first_rows, incoming, previous, evidence_root):
    """Keep first observations; resolve pending measurements only with retained evidence."""
    first = {key(r): r for r in first_rows}
    resolutions = {key(r): r for r in previous}
    added = 0
    for row in incoming:
        identity = key(row)
        initial = first[identity]
        if (identity in resolutions or initial['status'] not in {'failed', 'not_measured_budget'}
                or row['status'] != 'counted' or initial['raw_bytes'] != row['raw_bytes']
                or initial['url'] != row['url'] or not row['url']):
            continue
        paths = [row.get('raw_path'), row.get('clean_path')]
        if not all(paths):
            continue
        raw, clean = (evidence_root / v for v in paths)
        if (raw.is_file() and clean.is_file() and raw.stat().st_size == int(row['raw_bytes'])
                and clean.stat().st_size > 0):
            resolutions[identity] = dict(row)
            added += 1
    return resolutions, added


def gap_actions(projects, pending):
    actions = []
    for row in pending:
        actions.append({**{k: row[k] for k in KEY}, 'action': 'retry_failed' if row['status'] == 'failed'
                        else 'measure_budget_deferred', 'reason': row['failure']})
    for project in projects:
        for flag, action in [('directory_incomplete', 'complete_directory'),
                             ('tail_unverified', 'verify_archive_tail')]:
            if project[flag]:
                actions.append(dict(channel=project['channel'], project=project['project'], kind='',
                                    native_key='', action=action, reason=flag))
    return sorted(actions, key=lambda x: (x['channel'], x['project'], x['action'], x['native_key']))


def table(path, rows, fields):
    with path.open('w',newline='',encoding='utf-8') as stream:
        writer=csv.DictWriter(stream,fields);writer.writeheader();writer.writerows(rows)


def run(work, output, evidence_root=ROOT):
    incoming, projects = inventory(work)
    output.mkdir(parents=True,exist_ok=True)
    previous=read_csv(output/'items.csv')
    rows, added, conflicts = reconcile(incoming,previous)
    # Preserve first directory/completeness observations; derive counts from retained objects.
    previous_projects=read_csv(output/'projects.csv')
    old_projects={(r['channel'],r['project']):r for r in previous_projects}
    for project in projects:
        old=old_projects.get((project['channel'],project['project']))
        for field in ['inventory_complete','directory_incomplete','tail_unverified','complete_tail_unverified']:
            if old and field in old and str(project[field]).lower()!=old[field].lower():
                conflicts.append(dict(project=project['project'],field=field,first=old[field],observed=project[field]))
                project[field]=old[field].lower()=='true'
        own=[r for r in rows if (r['channel'],r['project'])==(project['channel'],project['project'])]
        counted=[r for r in own if r['status']=='counted']
        project.update(measured=len(counted),long_candidates=sum(int(r.get('tokens') or 0)>=32768 for r in counted),
                       failures=sum(r['status']=='failed' for r in own),
                       not_measured_budget=sum(r['status']=='not_measured_budget' for r in own),
                       no_measured=not bool(counted),
                       measured_zero_long=bool(counted) and not any(int(r.get('tokens') or 0)>=32768 for r in counted))
    current_keys={(p['channel'],p['project']) for p in projects}
    if set(old_projects)-current_keys:
        raise ValueError('Input project denominator omits historical projects; preserve previous outputs')
    resolutions, newly_resolved = resolve_gap_observations(rows, incoming, read_csv(output/'resolved.csv'),
                                                           evidence_root)
    effective = [resolutions.get(key(r), r) for r in rows]
    table(output/'items.csv',rows,FIELDS)
    table(output/'resolved.csv',resolutions.values(),FIELDS)
    table(output/'projects.csv',projects,list(projects[0]) if projects else ['project'])
    pending=[r for r in effective if r['status'] in {'failed','not_measured_budget'}]
    table(output/'pending.csv',pending,FIELDS)
    actions = gap_actions(projects, pending)
    table(output/'actions.csv',actions,[*KEY, 'action', 'reason'])
    with (output/'conflicts.jsonl').open('a',encoding='utf-8') as stream:
        for record in conflicts: stream.write(json.dumps(record,ensure_ascii=False)+'\n')
    summary=dict(observed_objects=len(incoming),registered_objects=len(rows),new_inventory_records=len(added),
                 existing_records=len(incoming)-len(added),
                 historical_only_records=len({key(r) for r in rows}-{key(r) for r in incoming}),
                 conflicts=len(conflicts),projects=len(projects),
                 object_status=dict(Counter(r['status'] for r in rows)),
                 effective_object_status=dict(Counter(r['status'] for r in effective)),
                 project_flags={f:sum(bool(p[f]) for p in projects) for f in
                                ['directory_incomplete','tail_unverified','complete_tail_unverified','no_measured','measured_zero_long']},
                 resolved_measurement_gaps=len(resolutions), newly_resolved_measurement_gaps=newly_resolved,
                 next_action_counts=dict(Counter(r['action'] for r in actions)),
                 new_qualified_supply=0,formal_selected=0,submitted=0,customer_accepted=0,
                 limitations=['Existing retained originals are inventory, never new qualified supply',
                              'Zero measured long objects is not a complete small-file census',
                              'Directory and compressed-tail gaps are separate overlapping flags',
                              'First observations stay in items/projects; resolved and effective counts are separate',
                              'No source refresh, tokenization, rights review or global deduplication performed'])
    with (output/'runs.jsonl').open('a',encoding='utf-8') as stream:
        stream.write(json.dumps(dict(summary=summary,projects=projects),ensure_ascii=False)+'\n')
    (output/'summary.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2)+'\n')
    return summary


def queue_manifest(pending_path, candidate_path, output):
    """Join item gaps to an explicit main-engine manifest; never retry or mutate the queue."""
    import io
    from datacollect.pipeline import FIELDS as manifest_fields, manifest, write_once

    if not pending_path.is_file():
        raise ValueError('Missing pending inventory')
    pending = {}
    for row in read_csv(pending_path):
        identity = key(row)
        if row['status'] not in {'failed', 'not_measured_budget'} or identity in pending:
            raise ValueError('Expected distinct pending item gaps, not a project action ledger')
        pending[identity] = row
    candidates, matched = set(), []
    for row in manifest(candidate_path):
        identity = key(row)
        if identity in candidates:
            raise ValueError('Repeated business key in supplied main-engine manifest')
        candidates.add(identity)
        old = pending.get(identity)
        if old and old['url'] == row['url'] and int(old['raw_bytes']) == int(row['expected_bytes']):
            matched.append(row)
    content = io.StringIO(newline='')
    writer = csv.DictWriter(content, fieldnames=manifest_fields)
    writer.writeheader()
    writer.writerows(matched)
    write_once(output, content.getvalue().encode('utf-8'))
    return dict(pending=len(pending), ready_manifest_rows=len(matched),
                unmatched=len(pending)-len(matched), scope='manifest_only_no_queue_changes')


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--work',type=Path,default=ROOT/'work/field')
    parser.add_argument('--output',type=Path,default=ROOT/'work/supply')
    parser.add_argument('--evidence-root',type=Path,default=ROOT,
                        help='Base directory for relative retained raw/body paths in input inventories')
    parser.add_argument('--queue-pending', type=Path, help='Select already recorded item gaps from pending.csv')
    parser.add_argument('--frozen-manifest', type=Path, help='Existing fixed inventory of native URLs for this pilot')
    parser.add_argument('--queue-output', type=Path, help='Separate output manifest for explicit main-engine use')
    args=parser.parse_args()
    queue = (args.queue_pending, args.frozen_manifest, args.queue_output)
    if any(queue) and not all(queue):
        parser.error('--queue-pending, --frozen-manifest, --queue-output are required together')
    result = queue_manifest(*queue) if all(queue) else run(args.work, args.output, args.evidence_root)
    print(json.dumps(result, ensure_ascii=False, indent=2))
