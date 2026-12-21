"""Import explicit human decisions against the exact reviewed source or pair.

Quality and licence opinions are separate source events. Only an explicit select
list invokes the existing qualified representative selection implementation.
"""
import csv
import json
import math
from contextlib import nullcontext
from hashlib import sha256
from pymysql import MySQLError

from . import selection
from .pair_review import check_hashes, check_rejection_scope, evidence, transaction
from .text_review import resolve_text


SOURCE_FIELDS = ('item_id', 'text_id', 'source_id', 'raw_location', 'text_location',
                 'text_sha256', 'rights_location', 'rights_url', 'rights_sha256')
PAIR_FIELDS = ('task_id', 'text_id', 'related_text_id', 'text_sha256',
               'related_text_sha256', 'evidence_key')
DECISIONS = dict(pair=('independent', 'reject', 'deferred'),
                 quality=('passed', 'rejected', 'deferred'),
                 license=('passed', 'rejected', 'deferred'), select=('selected',))


def read_decisions(path):
    with open(path, encoding='utf-8-sig', newline='') as stream:
        reader = csv.DictReader(stream)
        if not reader.fieldnames or len(set(reader.fieldnames)) != len(reader.fieldnames):
            raise ValueError('Missing or duplicate CSV columns')
        return list(reader)


def required(row, field):
    value = row.get(field)
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f'Missing {field}')
    return value.strip()


def number(row, field):
    value = required(row, field)
    if not value.isascii() or not value.isdigit() or int(value) < 1:
        raise ValueError(f'Expected positive {field}')
    return int(value)


def normalize(row):
    stage = required(row, 'stage')
    if stage not in DECISIONS or required(row, 'decision') not in DECISIONS[stage]:
        raise ValueError('Unknown stage or decision')
    fields = PAIR_FIELDS if stage == 'pair' else SOURCE_FIELDS
    result = {key: required(row, key) for key in fields}
    for field in fields:
        if field.endswith('_id'):
            result[field] = number(row, field)
    result.update(stage=stage, decision=required(row, 'decision'))
    if stage != 'select':
        result.update(reviewer=required(row, 'reviewer'), basis=required(row, 'basis'))
    if stage == 'pair' and result['decision'] == 'reject':
        result['rejected_text_id'] = number(row, 'rejected_text_id')
        if result['rejected_text_id'] not in (result['text_id'], result['related_text_id']):
            raise ValueError('Rejected text must be a member of the reviewed pair')
    elapsed = row.get('elapsed_seconds', '')
    if elapsed is not None and str(elapsed).strip():
        value = float(elapsed)
        if not math.isfinite(value) or value < 0:
            raise ValueError('Expected nonnegative elapsed_seconds')
        result['elapsed_seconds'] = value
    return result


def source_binding(store, decision):
    rows = store.items([decision['item_id']])
    if len(rows) != 1:
        raise ValueError('Unknown source object')
    row = rows[0]
    for field in SOURCE_FIELDS:
        if field == 'rights_sha256':
            current = selection.checked_rights(store, row)
        elif field == 'text_sha256':
            current = row[field].hex() if row.get(field) else None
        else:
            current = row.get(field)
        if current != decision[field]:
            raise ValueError(f'Current source binding differs: {field}')
    if sha256(store.objects.read(row['text_location'])).hexdigest() != decision['text_sha256']:
        raise ValueError('Current text object differs from reviewed body')
    return row


def source_reviews(store, row, stage):
    return store.query('SELECT * FROM data_review WHERE item_id=%s AND text_id=%s '
                       'AND check_name=%s ORDER BY review_id DESC',
                       (row['item_id'], row['text_id'], 'human_' + stage))


def same_binding(proof, decision):
    return all(proof.get(key) == decision[key] for key in SOURCE_FIELDS)


def previous_source(store, row, decision):
    for event in source_reviews(store, row, decision['stage']):
        proof = json.loads(event['reason'])
        if same_binding(proof, decision):
            cutoff = max(selection.review_state(store, row['item_id'])[2],
                         selection.text_issues(store, row['text_id'])[1])
            if decision['stage'] == 'quality' and event['review_id'] <= cutoff:
                continue
            if proof == decision:
                return event
            # A rejected/deferred opinion can only be replaced after the
            # existing explicit per-finding resolution has been recorded.
            unresolved = selection.review_state(store, row['item_id'])[1]
            if event['result'] in ('hold', 'deferred') and event['review_id'] not in {r['review_id'] for r in unresolved}:
                continue
            raise ValueError('Existing decision for this source binding differs; resolve it explicitly')
    return None


def require_approvals(store, row, decision):
    approvals = {}
    for stage in ('quality', 'license'):
        reviews = source_reviews(store, row, stage)
        if not reviews:
            raise ValueError(f'Missing explicit human {stage} pass')
        event = reviews[0]
        proof = json.loads(event['reason'])
        if (event['result'] != 'passed' or not same_binding(proof, decision)
                or not proof.get('reviewer', '').strip() or not proof.get('basis', '').strip()):
            raise ValueError(f'Missing current human {stage} pass')
        approvals[stage] = event
    cutoff = max(selection.review_state(store, row['item_id'])[2],
                 selection.text_issues(store, row['text_id'])[1])
    if approvals['quality']['review_id'] <= cutoff:
        raise ValueError('Human quality pass predates a finding resolution; review this source again')
    return approvals


def source_decision(store, decision, apply, counter):
    row = source_binding(store, decision)
    stage = decision['stage']
    if stage != 'select':
        prior = previous_source(store, row, decision)
        if prior:
            return dict(status='unchanged', review_id=prior['review_id'])
        if stage == 'quality' and decision['decision'] == 'passed':
            replay = selection.check_eligibility(store, row, require_fresh_quality=False)
            if counter is None or counter.count(replay.text) != row['token_count']:
                raise ValueError('Current body token count differs or tokenizer missing')
        if not apply:
            return dict(status='ready')
        # Hold the current source and body through the append, without changing
        # any previous finding, automatic opinion or selection record.
        with transaction(store):
            store.query('SELECT text_id FROM data_text WHERE text_id=%s FOR UPDATE', (row['text_id'],))
            store.query('SELECT item_id FROM data_candidate WHERE item_id=%s FOR UPDATE', (row['item_id'],))
            source_binding(store, decision)
            result = 'hold' if decision['decision'] == 'rejected' else decision['decision']
            review_id = store.event(row['item_id'], 'human_' + stage, result,
                                    json.dumps(decision, ensure_ascii=False))
        return dict(status='recorded', review_id=review_id)
    approvals = require_approvals(store, row, decision)
    human = json.loads(approvals['quality']['reason'])
    reviewer = human['reviewer']
    basis = (f"{human['basis']} (human_quality review {approvals['quality']['review_id']}; "
             f"human_license review {approvals['license']['review_id']})")
    selection.check_eligibility(store, row, require_fresh_quality=False)
    previous = selection.latest_quality(store, row['item_id'])
    if previous and previous['result'] == 'passed':
        proof = json.loads(previous['reason'])
        chosen = store.query('SELECT item_id,review_id FROM data_selection WHERE text_id=%s', (row['text_id'],))
        if (proof.get('reviewer') == reviewer and proof.get('basis') == basis
                and proof.get('rights_sha256') == decision['rights_sha256']
                and len(chosen) == 1):
            selection.check_eligibility(store, row)
            return dict(status='unchanged', review_id=previous['review_id'], selected_item_id=chosen[0]['item_id'])
    if not apply:
        return dict(status='ready')
    def current_approvals():
        current = source_binding(store, decision)
        if require_approvals(store, current, decision) != approvals:
            raise ValueError('Human source decisions changed during formal selection')
    result = selection.record_quality(store, row['item_id'], 'passed', reviewer, basis, counter,
                                      review_precondition=current_approvals)
    return dict(status='selected' if result['selected_item_id'] == row['item_id'] else 'qualified', **result)


def pair_decision(store, decision, apply):
    rows = store.query('SELECT * FROM data_pair_review_task WHERE task_id=%s', (decision['task_id'],))
    if not rows:
        raise ValueError('Unknown pair task')
    task = rows[0]
    current = dict(task_id=task['task_id'], text_id=task['text_id_a'], related_text_id=task['text_id_b'],
                   text_sha256=task['sha_a'].hex(), related_text_sha256=task['sha_b'].hex(),
                   evidence_key=task['evidence_key'])
    if any(current[key] != decision[key] for key in PAIR_FIELDS):
        raise ValueError('Current pair binding differs')
    check_hashes(store, task)
    evidence(store, task, require_snippets=True)
    events = store.query("SELECT * FROM data_review WHERE text_id=%s AND related_text_id=%s "
                         "AND check_name IN ('text_resolution','pair_human') ORDER BY review_id DESC",
                         (task['text_id_a'], task['text_id_b']))
    for event in events:
        proof = json.loads(event['reason'])
        if event['check_name'] == 'pair_human' and proof == decision:
            return dict(status='unchanged', review_id=event['review_id'])
        if (event['check_name'] == 'text_resolution' and proof.get('task_id') == decision['task_id']
                and proof.get('evidence_key') == decision['evidence_key']
                and event['result'] == decision['decision'] and proof.get('reviewer') == decision['reviewer']
                and proof.get('basis') == decision['basis']
                and proof.get('elapsed_seconds') == decision.get('elapsed_seconds')
                and proof.get('rejected_text_id') == decision.get('rejected_text_id')):
            return dict(status='unchanged', review_id=event['review_id'])
    if decision['decision'] == 'reject':
        check_rejection_scope(store, task)
    if task['status'] != 'queued' or task['result_review_id'] is not None:
        raise ValueError('Pair is no longer an undecided queued task')
    if not apply:
        return dict(status='ready')
    if decision['decision'] == 'deferred':
        with transaction(store):
            locked = store.query('SELECT * FROM data_pair_review_task WHERE task_id=%s FOR UPDATE', (task['task_id'],))
            if locked != [task]:
                raise ValueError('Pair changed during review')
            review_id = store.execute('INSERT INTO data_review(text_id,related_text_id,check_name,result,reason) '
                                      "VALUES(%s,%s,'pair_human','deferred',%s)",
                                      (task['text_id_a'], task['text_id_b'], json.dumps(decision, ensure_ascii=False)))
        return dict(status='deferred', review_id=review_id)
    result = resolve_text(store, decision.get('rejected_text_id', decision['text_id']),
                          decision['decision'], decision['reviewer'], decision['basis'], task_id=decision['task_id'],
                          expected_task=task, elapsed_seconds=decision.get('elapsed_seconds'))
    return dict(status='recorded', **result)


def import_decisions(store, rows, *, apply=False, select=False, counter=None):
    """Independent per-row results; blank decisions are unfinished human work."""
    results = []
    for index, raw in enumerate(rows, 2):
        result = dict(line=index, stage=raw.get('stage'), item_id=raw.get('item_id'), task_id=raw.get('task_id'))
        if not str(raw.get('decision') or '').strip():
            results.append(dict(result, status='not_decided'))
            continue
        try:
            decision = normalize(raw)
            if (decision['stage'] == 'select') != select:
                raise ValueError('Use a separate select list with --select for formal selection')
            key = ('pair:' + str(decision['task_id']) if decision['stage'] == 'pair'
                   else 'source:' + str(decision['item_id']))
            with store.group_lock('human-import:' + key) if apply else nullcontext():
                outcome = (pair_decision(store, decision, apply) if decision['stage'] == 'pair'
                           else source_decision(store, decision, apply, counter))
            result.update(outcome)
        except (ValueError, OSError, KeyError, TypeError, MySQLError) as exc:
            result.update(status='blocked', reason=f'{type(exc).__name__}: {exc}')
        results.append(result)
    counts = {}
    for result in results:
        counts[result['status']] = counts.get(result['status'], 0) + 1
    return dict(mode='apply' if apply else 'dry-run', select=select, counts=counts, rows=results)
