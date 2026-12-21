"""Read-only task ordering from MySQL relationships; no body or evidence object reads."""
from collections import Counter, defaultdict
import json


# Wait for every nomination in a merge to be dispatched before resolving its
# connected edges. A partially published index can then be replayed safely.
CPU_READY = (" AND (JSON_EXTRACT(hit_summary,'$.history') IS NULL OR "
             "NOT EXISTS (SELECT 1 FROM data_text t WHERE t.text_id IN (text_id_a,text_id_b) "
             "AND t.dedup_state='pending'))")


def _json(value):
    try:
        result = json.loads(value or '{}') if isinstance(value, (str, bytes)) else value
        return result if isinstance(result, dict) else {}
    except (ValueError, TypeError):
        return {}


class _Reviews:
    """Serve the existing issue/resolution parsers from one batched ledger read."""
    def __init__(self, rows):
        self.items, self.texts = defaultdict(list), defaultdict(list)
        for row in rows:
            if row['item_id'] is not None:
                self.items[row['item_id']].append(row)
            else:
                for number in {row['text_id'], row['related_text_id']} - {None}:
                    self.texts[number].append(row)


def rank_tasks(tasks, texts, candidates, reviews, open_pairs):
    """Estimate new quality-review bodies *if this pair alone is independent*.

    Source holds use the same human-resolution and semantic evidence rules as
    selection. This is a scheduling estimate, never a quality/rights approval.
    """
    from .selection import blocking_review, parse_review_state, semantic_evidence
    from .text_review import parse_text_issues
    ledger = _Reviews(reviews)
    degrees = Counter(n for pair in open_pairs for n in (pair['text_id_a'], pair['text_id_b']))
    by_source, by_text = defaultdict(list), {t['text_id']: t for t in texts}
    for row in candidates:
        by_source[row['text_id']].append(row)
    triage = {}
    for row in reviews:  # review_id order: only latest observation for the same evidence
        if row['check_name'] == 'pair_triage':
            proof = _json(row['reason'])
            if type(proof.get('task_id')) is int:
                triage[proof['task_id']] = (row['result'], proof)
    bodies = {}
    for number, text in by_text.items():
        reasons, sources = [], []
        if text['token_count'] < 32000:
            reasons.append('below_length')
        if text['dedup_state'] != 'checked':
            reasons.append('pending_merge')
        if text['content_status'] not in ('pending_model', 'pending_review', 'eligible', 'selected'):
            reasons.append('text_status:' + text['content_status'])
        issues, text_cutoff = parse_text_issues(ledger.texts[number])
        if issues:
            reasons.append('text_holds:' + ','.join(str(r['review_id']) for r in issues))
        for source in by_source[number]:
            rows, holds, source_cutoff = parse_review_state(ledger.items[source['item_id']], source['item_id'])
            blocked = ['source_holds:' + ','.join(str(r['review_id']) for r in holds)] if holds else []
            note = _json(source['processing_note'])
            if note.get('semantic_change_review_required'):
                matching = [r for r in rows if r['check_name'] == 'semantic_change' and blocking_review(r)
                            and semantic_evidence(_json(r['reason']).get('processing_note') or {})
                            == semantic_evidence(note)]
                if not matching:
                    blocked.append('semantic_review_missing')
            if source['status'] not in ('pending_review', 'duplicate', 'selected'):
                blocked.append('source_status:' + source['status'])
            if not source['raw_location'] or not source['rights_location']:
                blocked.append('incomplete_source')
            # Match the report's current-body quality and resolution cutoff rules.
            # A current rejection is never a pending-quality yield; a fresh pass
            # is already reviewed. Historical-body and stale passes need recheck.
            quality = next((r for r in reversed(rows) if r['check_name'] in ('independent_quality','machine_quality')
                            and r['text_id'] == number), None)
            quality_state = None
            if quality and (quality['result'] == 'rejected' or (not holds and
                            quality['review_id'] > max(text_cutoff, source_cutoff))):
                quality_state = quality['result']
            if quality_state in ('passed', 'rejected'):
                blocked.append('quality_' + quality_state)
            sources.append(dict(item_id=source['item_id'], blockers=blocked, quality=quality_state))
        if not any(not s['blockers'] for s in sources):
            reasons.append('no_unblocked_source')
        bodies[number] = dict(text_id=number, open_pairs=degrees[number], blockers=reasons, sources=sources)
    result = []
    for task in tasks:
        sides = [bodies[n] for n in (task['text_id_a'], task['text_id_b']) if n in bodies]
        release = [s['text_id'] for s in sides if s['open_pairs'] == 1 and not s['blockers']]
        label, proof = triage.get(task['task_id'], ('ordinary', {}))
        if proof.get('evidence_key') != task.get('evidence_key'):
            label, proof = 'ordinary', {}
        strong = proof.get('strong_risk') is True or label == 'risk'
        low = label == 'low_overlap' or proof.get('eligible') is True
        audit = proof.get('audit_selected') is True or label == 'audit'
        tokens = sum(by_text[n]['token_count'] for n in release)
        tier = 0 if low and release else 1 if strong else 2 if release else 3
        result.append(dict(task_id=task['task_id'], text_id_a=task['text_id_a'], text_id_b=task['text_id_b'],
                           status=task['status'], evidence_key=task.get('evidence_key'), due_at=task.get('due_at'), release_count=len(release),
                           release_text_ids=release, release_tokens=tokens, strong_risk=strong,
                           low_overlap=low, audit_selected=audit, review_route=proof.get('review_route'), sides=sides,
                           reason=('strong_risk' if strong else 'single_pair_release' if release else 'remaining_blockers'),
                           _order=(task['status'] not in ('running', 'running_cpu'), tier, -len(release), not audit, -tokens,
                                   min((s['open_pairs'] for s in sides), default=0),
                                   str(task.get('due_at') or ''), task['task_id'])))
    result.sort(key=lambda r: r['_order'])
    for row in result:
        del row['_order']
    return result


def priority_tasks(store, *, cpu=False, text_id=None, limit=None, candidate_limit=None):
    """Eligible rows only; count all open CPU/model/leased/delayed relations as blockers.

    The metadata scan is an optional dev scheduler. candidate_limit bounds the
    claim window; human inspection can leave it unset. Expired attempts come first. It never expands signature
    buckets, reads task objects, changes records, or locks the queue for sorting.
    """
    if limit is not None and limit < 1:
        raise ValueError('Expected positive limit')
    queued, running = ('queued_cpu', 'running_cpu') if cpu else ('queued', 'running')
    extra, args = ('', ()) if text_id is None else (' AND (text_id_a=%s OR text_id_b=%s)', (text_id, text_id))
    if candidate_limit is not None and candidate_limit < 1:
        raise ValueError('Expected positive candidate limit')
    tasks = []
    fields = 'task_id,text_id_a,text_id_b,status,evidence_key'
    # Expired attempts are never hidden behind a continuously growing queued set.
    for status, due in ((running, 'lease_until'), (queued, 'next_run_at')):
        remaining = None if candidate_limit is None else candidate_limit - len(tasks)
        if remaining == 0:
            break
        tasks.extend(store.query(f'SELECT {fields},{due} AS due_at FROM data_pair_review_task '
                                 f'WHERE status=%s AND {due}<=NOW(6)' +
                                 (CPU_READY if cpu else ' AND evidence_key IS NOT NULL') + extra +
                                 f' ORDER BY {due},task_id' + ('' if remaining is None else ' LIMIT %s'),
                                 (status, *args) if remaining is None else (status, *args, remaining)))
    if not tasks:
        return []
    numbers = sorted({n for t in tasks for n in (t['text_id_a'], t['text_id_b'])})
    texts = store.query('SELECT text_id,token_count,dedup_state,content_status FROM data_text WHERE text_id IN %s', (numbers,))
    candidates = store.query('SELECT item_id,text_id,status,processing_note,raw_location,rights_location FROM data_candidate WHERE text_id IN %s', (numbers,))
    items = [c['item_id'] for c in candidates] or [0]
    reviews = store.query('SELECT review_id,item_id,text_id,related_text_id,check_name,result,reason '
                          'FROM data_review WHERE text_id IN %s OR related_text_id IN %s '
                          'OR item_id IN %s ORDER BY review_id', (numbers, numbers, items))
    pairs = store.query("SELECT text_id_a,text_id_b FROM data_pair_review_task WHERE status<>'done' "
                        'AND (text_id_a IN %s OR text_id_b IN %s)', (numbers, numbers))
    rows = rank_tasks(tasks, texts, candidates, reviews, pairs)
    return rows if limit is None else rows[:limit]
