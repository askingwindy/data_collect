"""Replay pinned discovery evidence locally; produce next manifests without fetching or registering."""
import argparse
from collections import Counter, defaultdict
import csv
import json
from pathlib import Path
import sys

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from datacollect.discovery import LIMITS, _manifest_row, history_keys, select_band
from datacollect.pipeline import FIELDS


def replay(directory, output, *, limits=None, hinted_controls=1, history_objects=()):
    directory, output = Path(directory), Path(output)
    limits = LIMITS if limits is None else limits
    if limits.keys() != LIMITS.keys() or any(type(n) is not int or n < 0 for n in limits.values()):
        raise ValueError('Invalid band limits')
    # Exclude this batch's original selected locators from next discovery as well.
    excluded = history_keys([directory, *history_objects])
    report = json.loads((directory / 'discovery.json').read_text())
    projects = {p['project']: p for p in report['projects'] if p.get('commit') and p['status'] == 'complete'}
    groups, candidates, counts = defaultdict(list), [], Counter()
    with (directory / 'objects.jsonl').open(encoding='utf-8') as stream:
        for line_number, line in enumerate(stream, 1):
            row = json.loads(line)
            if row['reason'] not in ('limit', 'selected'):
                continue
            stats = projects.get(row['project'])
            if not stats:
                counts['incomplete_project'] += 1
                continue
            row.update(commit=stats['commit'], inventory_line=line_number,
                       inventory_file=str((directory / 'objects.jsonl').resolve()), original_reason=row['reason'])
            key = row['project'].casefold(), row['commit'], row['native_key']
            row['next_reason'] = 'historical_selected' if key in excluded else 'untested_inventory_only'
            candidates.append(row)
            counts[row['next_reason']] += 1
            if key not in excluded:
                groups[row['project'], row['band']].append(row)
                counts['untested_' + row['band']] += 1
                counts['untested_' + row['band'] + ('_hinted' if row['flags'] else '_clean')] += 1
    manifests, selected = {}, {}
    for strategy in ('baseline', 'clean_controls'):
        manifests[strategy], selected[strategy] = [], set()
        for (project, band), group in groups.items():
            for row in select_band(group, band, limits[band], strategy, hinted_controls):
                manifests[strategy].append(_manifest_row(dict(projects[project]), row))
                selected[strategy].add((project, row['native_key']))
    output.mkdir(parents=True, exist_ok=True)
    if (output / 'replay.json').exists():
        raise FileExistsError('Replay report exists; preserve prior evidence and use another work directory')
    fields = ['project','commit','native_key','expected_bytes','primary_language','band','flags','witness',
              'inventory_file','inventory_line','original_reason','next_reason','baseline_selected','priority_selected','priority_role','url','rights_url']
    with (output / 'candidates.csv').open('w',encoding='utf-8-sig',newline='') as stream:
        writer = csv.DictWriter(stream,fieldnames=fields,extrasaction='ignore')
        writer.writeheader()
        for row in candidates:
            key = row['project'], row['native_key']
            row.update(baseline_selected=key in selected['baseline'], priority_selected=key in selected['clean_controls'])
            row['priority_role'] = ('hinted_control' if row['flags'] else 'clean_priority') if row['priority_selected'] else ''
            locator = _manifest_row(dict(projects[row['project']]),row)
            row.update(url=locator['url'],rights_url=locator['rights_url'])
            writer.writerow(dict(row, flags=';'.join(row['flags'])))
    for strategy, rows in manifests.items():
        with (output / f'{strategy}.csv').open('w',encoding='utf-8',newline='') as stream:
            writer=csv.DictWriter(stream,fieldnames=FIELDS)
            writer.writeheader(); writer.writerows(rows)
    summary = dict(scope='offline_inventory_replay_not_collection_or_acceptance', counts=dict(counts), limits=limits,
        hinted_controls=hinted_controls, historical_selected_keys=len(excluded),
        baseline_selected=len(manifests['baseline']),priority_selected=len(manifests['clean_controls']),
        shared_selected=len(selected['baseline'] & selected['clean_controls']),
        priority_clean=sum(not r['flags'] for r in candidates if r['priority_selected']),
        priority_hinted=sum(bool(r['flags']) for r in candidates if r['priority_selected']),
        network_requests=0,database_writes=0,downloaded=0,ready_for_quality=0,selected=0,in_pack=0,
        limitation='历史 selected 仅证明曾入采集清单，不证明已下载；未测库存不能计入产量，两个清单是对照方案，勿重复注册。')
    (output/'replay.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2),encoding='utf-8')
    return summary


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--discovery',type=Path,required=True)
    parser.add_argument('--output',type=Path,required=True)
    parser.add_argument('--history-objects',action='append',default=[])
    parser.add_argument('--hinted-controls',type=int,default=1)
    for band,count in LIMITS.items():
        parser.add_argument(f'--{band}-limit',type=int,default=count)
    args=parser.parse_args()
    print(json.dumps(replay(args.discovery,args.output,history_objects=args.history_objects,
        hinted_controls=args.hinted_controls,limits={b:getattr(args,b+'_limit') for b in LIMITS}),ensure_ascii=False,indent=2))


if __name__=='__main__':
    main()
