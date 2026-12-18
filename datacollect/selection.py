"""Independent quality decisions and qualified full-text representative selection."""
import json
from dataclasses import dataclass
from pathlib import Path

from .pipeline import exact_matches
from .text import clean


class QualityHoldError(ValueError):
    """This object needs a documented resolution and a fresh independent review."""


def blocking_review(row):
    result = row['result']
    return (result in {'hold', 'deferred', 'rights_hold', 'technical_hold',
                       'technical_exclusion_suggested', 'privacy_conflict', 'near_dup_hold', 'conflict'}
            or result.endswith('_conflict'))


def semantic_evidence(note):
    return {key: note.get(key) for key in ('semantic_change_review_required', 'anonymization_events')}


def review_state(store, item_id):
    rows = store.query('SELECT * FROM data_review WHERE item_id=%s ORDER BY review_id', (item_id,))
    blockers = {r['review_id']: r for r in rows if blocking_review(r)}
    resolved, cutoff = set(), 0
    for row in rows:
        if row['check_name'] != 'hold_resolution' or row['result'] != 'resolved':
            continue
        try:
            proof = json.loads(row['reason'])
            target = proof['blocking_review_id']
            if (type(target) is int and target in blockers and proof['item_id'] == item_id
                    and row['review_id'] > target and proof['reviewer'].strip() and proof['basis'].strip()):
                resolved.add(target)
                cutoff = max(cutoff, row['review_id'])
        except (ValueError, KeyError, TypeError, AttributeError):
            continue
    return rows, [r for key, r in blockers.items() if key not in resolved], cutoff


def require_resolved(store, row, semantic_note, require_fresh_quality):
    reviews, unresolved, cutoff = review_state(store, row['item_id'])
    if unresolved:
        ids = ', '.join(str(r['review_id']) for r in unresolved)
        raise QualityHoldError(f'Object {row["item_id"]} has unresolved review(s) {ids}; resolve each review before new quality review')
    if semantic_note.get('semantic_change_review_required'):
        matching = []
        for review in reviews:
            if review['check_name'] == 'semantic_change' and blocking_review(review):
                try:
                    if semantic_evidence(json.loads(review['reason']).get('processing_note') or {}) == semantic_evidence(semantic_note):
                        matching.append(review)
                except (ValueError, TypeError, AttributeError):
                    pass
        if not matching:
            raise QualityHoldError(f'Object {row["item_id"]} has a cleaning semantic risk without matching review evidence; run semantic-review, resolve-hold, then quality')
    if require_fresh_quality and cutoff:
        quality = latest_quality(store, row['item_id'])
        if not quality or quality['result'] != 'passed' or quality['review_id'] <= cutoff:
            raise QualityHoldError(f'Object {row["item_id"]} needs a new independent quality review after hold resolution')


def resolve_hold(store, item_id, review_id, reviewer, basis):
    if type(review_id) is not int or review_id < 1 or not reviewer.strip() or not basis.strip():
        raise ValueError('Resolution requires a blocking review ID, reviewer and basis')
    if not store.items([item_id]):
        raise ValueError('Unknown object')
    _, unresolved, _ = review_state(store, item_id)
    if review_id not in {r['review_id'] for r in unresolved}:
        raise ValueError('Review is not an unresolved blocker of this object')
    proof = dict(blocking_review_id=review_id, item_id=item_id, reviewer=reviewer, basis=basis)
    new_id = store.execute("INSERT INTO data_review(item_id,check_name,result,reason) VALUES(%s,'hold_resolution','resolved',%s)",
                           (item_id, json.dumps(proof, ensure_ascii=False)))
    return dict(item_id=item_id, review_id=new_id, resolved_review_id=review_id,
                requires_new_independent_quality=True)


def record_semantic_review(store, item_id, reviewer, basis):
    if not reviewer.strip() or not basis.strip():
        raise ValueError('Semantic review requires reviewer and basis')
    rows = store.items([item_id])
    if not rows:
        raise ValueError('Unknown object')
    row = rows[0]
    _, note = clean(Path(row['raw_location']).read_bytes(), language=row.get('primary_language'))
    if not note.get('semantic_change_review_required'):
        raise ValueError('Current original has no cleaning semantic risk')
    # Reuse an existing observation of the same current risk; retain every old record.
    reviews, _, _ = review_state(store, item_id)
    for review in reversed(reviews):
        if review['check_name'] == 'semantic_change' and blocking_review(review):
            try:
                if semantic_evidence(json.loads(review['reason']).get('processing_note') or {}) == semantic_evidence(note):
                    return dict(item_id=item_id, review_id=review['review_id'])
            except (ValueError, TypeError, AttributeError):
                pass
    proof = dict(reviewer=reviewer, basis=basis, processing_note=note)
    review_id = store.execute("INSERT INTO data_review(item_id,check_name,result,reason) VALUES(%s,'semantic_change','hold',%s)",
                              (item_id, json.dumps(proof, ensure_ascii=False)))
    return dict(item_id=item_id, review_id=review_id)


def latest_quality(store, item_id):
    rows = store.query("SELECT * FROM data_review WHERE item_id=%s AND check_name='independent_quality' "
                       'ORDER BY review_id DESC LIMIT 1', (item_id,))
    return rows[0] if rows else None


@dataclass(frozen=True)
class EligibilityReplay:
    raw: bytes
    language: str | None
    text: str
    note: dict


def check_eligibility(store, row, require_fresh_quality=True, *, replay=None):
    """Reuse only the cleanup computation for the same bytes and language."""
    if row['sample_group'] == 'test' and not store.simulation:
        raise ValueError('Synthetic tests cannot enter real selection')
    if row['status'] not in ('pending_review', 'duplicate', 'selected', 'quality_rejected'):
        raise ValueError('Only processed length-qualified objects can pass quality review')
    if (not row['raw_location'] or not row['text_location'] or row['token_count'] is None
            or row['token_count'] < 32768):
        raise ValueError('Missing complete original, final body or conservative token threshold')
    raw = Path(row['raw_location'])
    if not raw.is_file() or raw.stat().st_size != row['expected_bytes']:
        raise ValueError('Original not saved completely')
    # Even a one-character substitution can leave the byte, LF and token counts unchanged.
    body = raw.read_bytes()
    language = row.get('primary_language')
    if len(body) != row['expected_bytes']:
        raise ValueError('Original not saved completely')
    if replay is None:
        text, note = clean(body, language=language)
        replay = EligibilityReplay(body, language, text, note)
    elif body != replay.raw or language != replay.language:
        raise ValueError('Original or cleaning language changed during reservation; recheck this object')
    data = Path(row['text_location']).read_bytes()
    if (data != replay.text.encode('utf-8') or len(data) != row['text_bytes']
            or replay.text.count('\n') != row['line_breaks']):
        raise ValueError('Final body differs from the cleaned original; reprocess before selection or delivery')
    require_resolved(store, row, replay.note, require_fresh_quality)
    return replay


def eligible(store, row, require_fresh_quality=True):
    return check_eligibility(store, row, require_fresh_quality).text


def record_quality(store, item_id, decision, reviewer, basis, counter):
    if decision not in ('passed', 'rejected') or not reviewer.strip() or not basis.strip():
        raise ValueError('Quality decision requires passed/rejected, independent reviewer and basis')
    row = store.items([item_id])[0]
    if row['sample_group'] == 'test' and not store.simulation:
        raise ValueError('Synthetic tests cannot enter real quality selection')
    text, replay = None, None
    if decision == 'passed':
        replay = check_eligibility(store, row, require_fresh_quality=False)
        text = replay.text
        if counter.count(text) != row['token_count']:
            raise ValueError('Final body count changed; reprocess original object before review')
    elif row['text_location']:
        text = Path(row['text_location']).read_bytes().decode('utf-8')
    reason = json.dumps({'reviewer': reviewer, 'basis': basis,
                         'scope': 'simulation' if store.simulation else 'real',
                         'covers': 'rights, privacy, prohibited content, completeness, depth, near duplicates'},
                        ensure_ascii=False)

    def apply():
        store.conn.begin()
        try:
            if decision == 'passed':
                # Recheck within the transaction before recording a new pass.
                fresh = store.items([item_id])[0]
                if fresh['token_count'] != row['token_count'] or fresh['sample_group'] != row['sample_group']:
                    raise ValueError('Object count or review group changed; recheck this object')
                check_eligibility(store, fresh, require_fresh_quality=False, replay=replay)
            review_id = store.execute("INSERT INTO data_review(item_id,check_name,result,reason) "
                                      "VALUES(%s,'independent_quality',%s,%s)", (item_id, decision, reason))
            if text is None:
                store.conn.commit()
                return {'review_id': review_id, 'selected_item_id': None}
            same = exact_matches(store, text, item_id, row['sample_group'])
            group = store.items([item_id] + [r['item_id'] for r in same])
            decisions = {r['item_id']: latest_quality(store, r['item_id']) for r in group}
            passed = []
            for candidate in group:
                q = decisions[candidate['item_id']]
                if q and q['result'] == 'passed':
                    try:
                        if candidate['item_id'] == item_id:
                            check_eligibility(store, candidate, replay=replay)
                        else:
                            eligible(store, candidate)
                    except (ValueError, OSError, UnicodeError):
                        if candidate['item_id'] == item_id and decision == 'passed':
                            raise
                        # A stale or unresolved peer cannot become a representative.
                        # Its independent source must not stop other qualified objects.
                        continue
                    passed.append(candidate)
            assignments = store.query('SELECT item_id FROM output_delivery_sample WHERE item_id IN (' +
                                      ','.join(['%s'] * len(group)) + ')', [r['item_id'] for r in group])
            assigned = {r['item_id'] for r in assignments}
            if item_id in assigned and decision == 'rejected':
                store.execute("UPDATE output_delivery_batch b JOIN output_delivery_sample d USING(batch_id) "
                              "SET b.status='correction_required', b.reason=%s WHERE d.item_id=%s",
                              (f'Quality rejected assigned object {item_id}, review {review_id}', item_id))
            # Once assigned, preserve the original location. A rejection requires explicit correction.
            chosen = next((r['item_id'] for r in passed if r['item_id'] in assigned), None)
            if not assigned and passed:
                chosen = min(r['item_id'] for r in passed)
            for candidate in group:
                q = decisions[candidate['item_id']]
                if not q:
                    continue
                status = 'selected' if candidate['item_id'] == chosen else 'redundant'
                if q['result'] != 'passed':
                    status = 'rejected'
                elif candidate['item_id'] not in {r['item_id'] for r in passed}:
                    status = 'pending_review'
                store.execute('INSERT INTO data_selection(item_id,review_id,status) VALUES(%s,%s,%s) '
                              'ON DUPLICATE KEY UPDATE review_id=VALUES(review_id),status=VALUES(status)',
                              (candidate['item_id'], q['review_id'], status))
                item_status = {'selected': 'selected', 'redundant': 'duplicate', 'rejected': 'quality_rejected',
                               'pending_review': 'pending_review'}[status]
                store.execute('UPDATE data_candidate SET status=%s,duplicate_of=%s,reason=%s WHERE item_id=%s',
                              (item_status, chosen if status == 'redundant' else None,
                               'Independent quality decision; qualified full-body selection: ' + status,
                               candidate['item_id']))
                store.event(candidate['item_id'], 'selection', status,
                            'Qualified full text compared directly; prior decisions retained', chosen)
            store.conn.commit()
            return {'review_id': review_id, 'selected_item_id': chosen,
                    'requires_delivery_correction': bool(assigned and chosen is None)}
        except BaseException:
            store.conn.rollback()
            raise

    if text is None:
        return apply()
    with store.group_lock(len(text.encode('utf-8')), text.count('\n'), row['sample_group']):
        return apply()
