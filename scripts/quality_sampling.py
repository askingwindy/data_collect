#!/usr/bin/env python3
"""Offline review plans and independent-label accounting, never quality opinions or admission."""
import argparse
import csv
import io
import json
import math
import random
import sys
from collections import Counter, defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from datacollect.pipeline import write_once
from datacollect.text import CounterTokens, clean, find_pii_candidates, length_status

SEED = 20261216
DIVERTED = {'near_or_quality_review', 'source_path_review', 'additional_material_review'}


def rows(path):
    with Path(path).open(encoding='utf-8', newline='') as handle:
        return list(csv.DictReader(handle))


def business_key(row):
    return (row.get('source') or row.get('channel') or '', row['project'], row['path'])


def allocate(populations, count):
    """At least one per observed stratum, then proportional remaining capacity."""
    keys = sorted(populations)
    total = sum(populations.values())
    if count > total or count < len(keys):
        raise ValueError('Sample size must cover every stratum and cannot exceed its population')
    quotas = {k: 1 for k in keys}
    remaining = count-len(keys)
    capacity = total-len(keys)
    fractions = {}
    for key in keys:
        ideal = remaining*(populations[key]-1)/capacity if capacity else 0
        quotas[key] += math.floor(ideal)
        fractions[key] = ideal-math.floor(ideal)
    for key in sorted(keys, key=lambda k: (-fractions[k], k))[:count-sum(quotas.values())]:
        quotas[key] += 1
    return quotas


def plan(retention, panel, supply, seed=SEED, postgres_count=15, diverted_count=60):
    lookup = {str(Path(r['clean_path']).resolve()): r for r in panel}
    if len(lookup) != len(panel):
        raise ValueError('Duplicate panel clean_path')
    for name, records in (('retention',retention),('panel',panel),('supply',supply)):
        if len({business_key(r) for r in records}) != len(records):
            raise ValueError(f'Duplicate business key across {name} groups')
        for record in records:
            for field in ('project','path','raw_path','clean_path','tokens'):
                if not str(record.get(field,'')).strip():
                    raise ValueError(f'Missing {name} {field}')
            if not str(record['tokens']).isdigit():
                raise ValueError(f'Invalid {name} tokens')
    if {str(Path(r['clean_path']).resolve()) for r in retention} != set(lookup):
        raise ValueError('Retention and panel coverage differs')
    if any(r.get('retention') not in {'keep','hold','exclude'} for r in retention):
        raise ValueError('Unknown retention status')
    if any(r.get('stage') not in DIVERTED|{'priority_review','exact_baseline','exact_new_copy'} for r in supply):
        raise ValueError('Unknown supply stage')
    selected, strata = [], []
    rng = random.Random(seed)

    def add(batch, name, population, method, count=None):
        population = sorted(population, key=business_key)
        if len({business_key(r) for r in population}) != len(population):
            raise ValueError('Repeated native business object in stratum')
        n = len(population) if count is None else count
        if n > len(population):
            raise ValueError(f'Not enough originals for {name}')
        chosen = population if n == len(population) else sorted(rng.sample(population,n), key=business_key)
        strata.append(dict(batch=batch, stratum=name, method=method, population=len(population), selected=n,
                           inclusion_probability=n/len(population) if population else None))
        for row in chosen:
            selected.append(dict(batch=batch, method=method, stratum=name, population=len(population), selected=n,
                source=row.get('source') or row.get('channel',''), project=row['project'], path=row['path'],
                primary_language=row.get('primary_language',''), stage=row.get('stage',row.get('retention','')),
                raw_path=row.get('raw_path',''), clean_path=row['clean_path'], tokens=row.get('tokens',''),
                prior_recommendation=row.get('quality',''),
                evidence=row.get('comparison_evidence','') or row.get('quality_reason',''),
                inverse_probability=len(population)/n if method=='random' and n else ''))

    merged = []
    for row in retention:
        source = lookup.get(str(Path(row['clean_path']).resolve()))
        if source is None:
            raise ValueError('Retention object missing from panel')
        for field in ('project','path','tokens'):
            if row[field] != source[field]:
                raise ValueError(f'Retention {field} differs from panel')
        if Path(row['raw_path']).resolve() != Path(source['raw_path']).resolve():
            raise ValueError('Retention raw_path differs from panel')
        merged.append(dict(source, **{k:v for k,v in row.items() if k not in ('channel','primary_language')}))
    keep = [r for r in merged if r['retention']=='keep']
    postgres = [r for r in keep if r['project']=='postgres/postgres']
    add('retention', 'postgres-retained', postgres, 'random', postgres_count)
    add('retention', 'other-retained', [r for r in keep if r['project']!='postgres/postgres'], 'directed_census')
    add('retention', 'held-controls', [r for r in merged if r['retention']=='hold'], 'directed_hold_control')
    add('supply', 'priority', [r for r in supply if r['stage']=='priority_review'], 'priority_census')
    groups = defaultdict(list)
    for row in supply:
        if row['stage'] in DIVERTED:
            groups[(row['stage'], row['source'], row['primary_language'])].append(row)
    quotas = allocate({k:len(v) for k,v in groups.items()}, diverted_count)
    for key in sorted(groups):
        add('supply', json.dumps(key, ensure_ascii=False), groups[key], 'random', quotas[key])
    return selected, strata


def label_key(row):
    return (row['batch'], *business_key(row), str(Path(row['clean_path']).resolve()))


def evaluate(selected, labels):
    expected = {label_key(r):r for r in selected}
    if len(expected) != len(selected):
        raise ValueError('Duplicate planned object')
    indexed, seen = {}, set()
    for label in labels:
        key=label_key(label)
        if key not in expected or key in seen:
            raise ValueError('Label is duplicated or does not belong to selected objects')
        seen.add(key)
        # Empty template rows are not independent observations.
        if not any(label.get(k,'').strip() for k in ('reference_result','reviewer','minutes','recommendation','reference_kind','basis')):
            continue
        if (label.get('reference_result') not in {'keep','exclude','hold'} or not label.get('reviewer','').strip()
                or label.get('reference_kind') not in {'human','independent_reference'} or not label.get('basis','').strip()):
            raise ValueError('Reference label requires reviewer, basis, independent reference kind and keep/exclude/hold')
        if label.get('recommendation','') not in {'','keep','exclude','hold'}:
            raise ValueError('Invalid recommendation')
        if label.get('minutes',''):
            minutes=float(label['minutes'])
            if not math.isfinite(minutes) or minutes < 0:
                raise ValueError('Minutes must be finite and nonnegative')
        indexed[key]=label
    def statistics(observed):
        known=[r for r in observed if r['reference_result'] in {'keep','exclude'}]
        accepts=[r for r in known if r.get('recommendation')=='keep']
        rejects=[r for r in known if r.get('recommendation')=='exclude']
        fa=sum(r['reference_result']=='exclude' for r in accepts)
        fr=sum(r['reference_result']=='keep' for r in rejects)
        times=[float(r['minutes']) for r in observed if r.get('minutes','')]
        return dict(reference_labels=len(observed),unresolved=sum(r['reference_result']=='hold' for r in observed),
            no_recommendation=sum(not r.get('recommendation') for r in observed),
            false_accept_count=fa if accepts else None,false_accept_denominator=len(accepts) or None,
            false_accept_rate=fa/len(accepts) if accepts else None,
            false_reject_count=fr if rejects else None,false_reject_denominator=len(rejects) or None,
            false_reject_rate=fr/len(rejects) if rejects else None,
            minutes_total=sum(times) if times else None,minutes_observed=len(times),
            minutes_per_observed=sum(times)/len(times) if times else None)
    reports=[]
    groups={(r['batch'],r['method'],'all_strata') for r in selected}|{(r['batch'],r['method'],r['stratum']) for r in selected}
    for batch,method,stratum in sorted(groups):
        scope=[r for r in selected if (r['batch'],r['method'])==(batch,method) and (stratum=='all_strata' or r['stratum']==stratum)]
        observed=[indexed[label_key(r)] for r in scope if label_key(r) in indexed]
        reports.append(dict(batch=batch,method=method,stratum=stratum,selected=len(scope),reference_labels=len(observed),
            missing_labels=len(scope)-len(observed),
            references={kind:statistics([r for r in observed if r['reference_kind']==kind]) for kind in ('human','independent_reference')},
            population_error_estimate=None,
            interpretation='Observed reviewed subset only; directed groups do not estimate population error. Missing/hold labels are not negatives.'))
    return reports


def csv_bytes(values):
    if not values:
        return b''
    stream=io.StringIO(newline='')
    writer=csv.DictWriter(stream,fieldnames=list(values[0]));writer.writeheader();writer.writerows(values)
    return stream.getvalue().encode('utf-8')


def run(retention, panel, supply, output, labels=(), seed=SEED, postgres_count=15, diverted_count=60):
    selected,strata=plan(retention,panel,supply,seed,postgres_count,diverted_count)
    summary=dict(scope='offline_review_plan_not_quality_opinions_or_admission',seed=seed,
        selected=len(selected),by_batch=dict(Counter(r['batch'] for r in selected)),strata=strata,
        input_counts=dict(retention=dict(Counter(r['retention'] for r in retention)),supply=dict(Counter(r['stage'] for r in supply))),
        metrics=evaluate(selected,labels),allocation='One per stage/source/language stratum, proportional residual capacity with largest remainder; case-sensitive business key sorting before seeded sampling.',
        limitations=['No label is generated. AI or rule suggestions never constitute human review.',
                     'Random and directed metrics are separate; sampled-subset error rates are not an unweighted population estimate.',
                     'No confidence interval or population error estimate without an agreed estimator and completed independent labels.'])
    template=[dict(batch=r['batch'],source=r['source'],project=r['project'],path=r['path'],clean_path=r['clean_path'],
                   recommendation='',reference_result='',reference_kind='',reviewer='',minutes='',basis='') for r in selected]
    files={'plan.csv':csv_bytes(selected),'strata.csv':csv_bytes(strata),'labels-template.csv':csv_bytes(template),
           'summary.json':(json.dumps(summary,ensure_ascii=False,indent=2)+'\n').encode()}
    out=Path(output)
    # Check the entire output first, preserving earlier plans and results.
    for name,data in files.items():
        if (out/name).exists() and (out/name).read_bytes()!=data:
            raise ValueError('Existing review plan differs; preserve it and use a separate output directory')
    for name,data in files.items():
        write_once(out/name,data)
    return summary


def triage(candidates, counter):
    """Replay source-to-body evidence without generating review labels."""
    items = []
    for row in sorted(candidates, key=business_key):
        source, project, path = business_key(row)
        result = dict(source=source, project=project, path=path,
                      priority='routine_review', reasons=[], events=[], actual_tokens=None)
        reasons = result['reasons']
        try:
            raw = Path(row['raw_path']).read_bytes()
            retained = Path(row['clean_path']).read_bytes().decode('utf-8')
            text, note = clean(raw, row.get('primary_language'))
            result['events'] = note['anonymization_events']
            count = result['actual_tokens'] = counter.count(retained)
            result['length_status'] = length_status(count)
            if text != retained:
                reasons.append('retained_body_differs_from_recleaned_original')
            if count != int(row['tokens']):
                reasons.append('retained_token_count_differs')
            if find_pii_candidates(retained):
                reasons.append('recognized_contact_remains')
        except (OSError, UnicodeError, KeyError, ValueError) as exc:
            reasons.append('evidence_unavailable_or_invalid')
            result['error_category'] = type(exc).__name__
        if reasons:
            result['priority'] = 'evidence_conflict'
        elif note.get('semantic_change_review_required'):
            result['priority'] = 'semantic_review'
            reasons.append('redaction_requires_semantic_review')
        elif result['length_status'] != 'pending_review':
            result['priority'] = 'length_review'
            reasons.append(result['length_status'])
        items.append(result)
    order = {'evidence_conflict': 0, 'semantic_review': 1, 'length_review': 2, 'routine_review': 3}
    items.sort(key=lambda r: (order[r['priority']], business_key(r)))
    return dict(scope='evidence_only_no_human_labels_or_admission',
                total=len(items), priorities=dict(Counter(r['priority'] for r in items)), items=items)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--retention',default='work/field/validation/retention/retention.csv')
    parser.add_argument('--panel',default='work/field/audit/panel.csv')
    parser.add_argument('--supply',default='work/field/supply/screen/items.csv')
    parser.add_argument('--output',required=True)
    parser.add_argument('--labels')
    parser.add_argument('--triage', action='store_true', help='Replay only the supplied candidate CSV')
    parser.add_argument('--tokenizer', default='work/models/qwen2.5.json')
    parser.add_argument('--seed',type=int,default=SEED)
    args=parser.parse_args()
    if args.triage:
        report = triage(rows(args.supply), CounterTokens(args.tokenizer))
        write_once(Path(args.output) / 'triage.json',
                   (json.dumps(report, ensure_ascii=False, indent=2) + chr(10)).encode())
        print(json.dumps({k:v for k,v in report.items() if k != 'items'}, ensure_ascii=False))
        return
    summary=run(rows(args.retention),rows(args.panel),rows(args.supply),args.output,
                rows(args.labels) if args.labels else (),args.seed)
    print(json.dumps(dict(selected=summary['selected'],by_batch=summary['by_batch']),ensure_ascii=False))


if __name__=='__main__':
    main()
