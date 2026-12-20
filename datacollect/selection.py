"""Independent quality decisions and qualified full-text representative selection."""
import json
from dataclasses import dataclass
from hashlib import sha256

from .pair_review import open_pair
from .text import clean
from .text_review import text_issues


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
    return parse_review_state(rows, item_id)


def parse_review_state(rows, item_id):
    """Parse an ordered source-level ledger without additional queries."""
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
    issues, text_cutoff = text_issues(store, row['text_id'])
    cutoff = max(cutoff, text_cutoff)
    unresolved.extend(issues)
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
    if require_fresh_quality:
        quality = latest_quality(store, row['item_id'])
        if not quality or quality['result'] != 'passed' or quality['review_id'] <= cutoff:
            raise QualityHoldError(f'Object {row["item_id"]} needs a current independent quality pass')
        return quality


def resolve_hold(store, item_id, review_id, reviewer, basis):
    if type(review_id) is not int or review_id < 1 or not reviewer.strip() or not basis.strip():
        raise ValueError('Resolution requires a blocking review ID, reviewer and basis')
    if not store.items([item_id]):
        raise ValueError('Unknown object')
    _, unresolved, _ = review_state(store, item_id)
    if review_id not in {r['review_id'] for r in unresolved}:
        raise ValueError('Review is not an unresolved blocker of this object')
    proof = dict(blocking_review_id=review_id, item_id=item_id, reviewer=reviewer, basis=basis)
    new_id = store.event(item_id, 'hold_resolution', 'resolved', json.dumps(proof, ensure_ascii=False))
    return dict(item_id=item_id, review_id=new_id, resolved_review_id=review_id,
                requires_new_independent_quality=True)


def record_semantic_review(store, item_id, reviewer, basis):
    if not reviewer.strip() or not basis.strip():
        raise ValueError('Semantic review requires reviewer and basis')
    rows = store.items([item_id])
    if not rows:
        raise ValueError('Unknown object')
    row = rows[0]
    _, note = clean(store.objects.read(row['raw_location']), language=row.get('primary_language'))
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
    review_id = store.event(item_id, 'semantic_change', 'hold', json.dumps(proof, ensure_ascii=False))
    return dict(item_id=item_id, review_id=review_id)


def latest_quality(store, item_id):
    rows = store.query("SELECT r.* FROM data_review r JOIN data_candidate c USING(item_id) "
                       "WHERE r.item_id=%s AND r.text_id=c.text_id AND check_name IN ('independent_quality','machine_quality') "
                       'ORDER BY review_id DESC LIMIT 1', (item_id,))
    return rows[0] if rows else None


@dataclass(frozen=True)
class EligibilityReplay:
    raw: bytes
    language: str | None
    text: str
    note: dict
    rights_sha256: str


def checked_rights(store, row, decision=None):
    """Verify retained source evidence and, for a prior pass, its exact reviewed licence."""
    if not row['rights_location']:
        raise FileNotFoundError('Missing source rights')
    rights = store.objects.read(row['rights_location'])
    boundary = json.loads(row['boundary_note'] or '{}')
    if (not isinstance(boundary, dict) or not rights.strip() or len(rights) != boundary.get('rights_bytes')
            or boundary.get('rights_location') != row['rights_location']
            or boundary.get('rights_url', row['rights_url']) != row['rights_url']):
        raise QualityHoldError('Missing or changed source rights')
    digest = sha256(rights).hexdigest()
    if decision:
        proof = json.loads(decision['reason'])
        if not isinstance(proof, dict) or not proof.get('rights_sha256') or not proof.get('rights_url'):
            raise QualityHoldError('Independent review lacks licence evidence')
        if proof['rights_sha256'] != digest or proof['rights_url'] != row['rights_url']:
            raise QualityHoldError('Source rights changed after independent quality review')
    return digest


def check_eligibility(store, row, require_fresh_quality=True, *, replay=None):
    """Reuse only the cleanup computation for the same bytes and language."""
    if row['channel'] == 'Test' and not store.simulation:
        raise ValueError('Synthetic tests cannot enter real selection')
    if row['status'] not in ('pending_review', 'duplicate', 'selected', 'quality_rejected'):
        raise ValueError('Only processed length-qualified objects can pass quality review')
    if (not row['raw_location'] or not row['text_location'] or row['token_count'] is None
            or row['token_count'] < 32768):
        raise ValueError('Missing complete original, final body or conservative token threshold')
    if row['dedup_state'] != 'checked' or row['content_status'] not in ('pending_review','eligible','selected'):
        raise QualityHoldError('Pending deduplication or unresolved text status')
    if open_pair(store, row['text_id']):
        raise QualityHoldError('Unresolved direct pair')
    body = store.objects.read(row['raw_location'])
    language = row.get('primary_language')
    if len(body) != row['expected_bytes']:
        raise ValueError('Original not saved completely')
    text, note = clean(body, language=language) if replay is None else (replay.text, replay.note)
    decision = require_resolved(store, row, note, require_fresh_quality)
    rights_sha256 = checked_rights(store, row, decision)
    if replay is None:
        replay = EligibilityReplay(body, language, text, note, rights_sha256)
    elif body != replay.raw or language != replay.language or replay.rights_sha256 != rights_sha256:
        raise ValueError('Original or cleaning language changed during reservation; recheck this object')
    data = store.objects.read(row['text_location'])
    if (sha256(data).digest() != row['text_sha256'] or data != replay.text.encode('utf-8') or len(data) != row['text_bytes']
            or replay.text.count('\n') != row['line_breaks']):
        raise ValueError('Final body differs from the cleaned original; reprocess before selection or delivery')
    return replay


def eligible(store, row, require_fresh_quality=True):
    return check_eligibility(store, row, require_fresh_quality).text


def record_quality(store, item_id, decision, reviewer, basis, counter, *, review_precondition=None, machine_evidence=None):
    if decision not in ('passed', 'rejected') or not reviewer.strip() or not basis.strip():
        raise ValueError('Quality decision requires passed/rejected, independent reviewer and basis')
    rows = store.items([item_id])
    if not rows:
        raise ValueError('Unknown object')
    row = rows[0]
    if row['channel'] == 'Test' and not store.simulation:
        raise ValueError('Synthetic tests cannot enter real quality selection')
    text_id = row['text_id']
    if not text_id:
        raise ValueError('No qualified body for quality selection')
    replay = None
    if decision == 'passed':
        text_cutoff = text_issues(store, text_id)[1]
        replay = check_eligibility(store, row, require_fresh_quality=False)
        if counter.count(replay.text) != row['token_count']:
            raise ValueError('Final body count changed; reprocess original object before review')
    check = 'independent_quality'
    if machine_evidence is not None:
        if (decision != 'passed' or machine_evidence.get('passed') is not True
                or machine_evidence.get('reasons') != [] or review_precondition is None
                or machine_evidence.get('rights_sha256') != replay.rights_sha256
                or machine_evidence.get('text_id') != text_id
                or machine_evidence.get('item_id') != item_id):
            raise QualityHoldError('Machine evidence no longer matches this source')
        check = 'machine_quality'
    reason = json.dumps(dict(reviewer=reviewer, basis=basis, scope=store.mode,
                             **({'machine_checks': machine_evidence} if machine_evidence is not None else {}),
                             rights_sha256=replay.rights_sha256 if replay else None, rights_url=row['rights_url'],
                             covers='rights, privacy, prohibited content, completeness, depth, near duplicates'),
                        ensure_ascii=False)
    with store.group_lock(text_id):
        ids = [r['item_id'] for r in store.query(
            'SELECT item_id FROM data_candidate WHERE text_id=%s ORDER BY item_id', (text_id,))]
        group = store.items(ids)
        if item_id not in ids:
            raise ValueError('Source changed body during review')
        # Read the actual objects before opening the write transaction.
        valid, sources = {}, {}
        for member in group:
            key = member['item_id']
            sources[key] = member
            q = latest_quality(store, key)
            if key == item_id and decision == 'passed':
                valid[key] = check_eligibility(store, member, False, replay=replay)
            elif key != item_id and q and q['result'] == 'passed':
                try:
                    valid[key] = check_eligibility(store, member)
                except (ValueError, OSError):
                    continue
        store.conn.begin()
        try:
            store.query('SELECT text_id FROM data_text WHERE text_id=%s FOR UPDATE', (text_id,))
            locked = store.query('SELECT item_id FROM data_candidate WHERE text_id=%s ORDER BY item_id FOR UPDATE',
                                 (text_id,))
            locked_ids = [r['item_id'] for r in locked]
            if item_id not in set(locked_ids):
                raise ValueError('Source changed body during review')
            if decision == 'passed' and text_issues(store, text_id)[1] != text_cutoff:
                raise QualityHoldError('Text decision changed during quality review')
            if review_precondition is not None:
                # Each path rechecks its own evidence and decisions
                # after locking the current body and source group.
                review_precondition()
            review_id = store.execute("INSERT INTO data_review(item_id,text_id,check_name,result,reason) "
                                      "VALUES(%s,%s,%s,%s,%s)", (item_id,text_id,check,decision,reason))
            passed, decisions = [], {}
            for current in store.items(locked_ids):
                key = current['item_id']
                if current['text_id'] != text_id:
                    continue
                q = latest_quality(store, key)
                if not q:
                    continue
                decisions[key] = q
                if key in valid and q['result'] == 'passed':
                    try:
                        previous = row if key == item_id else sources[key]
                        if any(previous[k] != current[k] for k in
                               ('raw_location', 'rights_location', 'rights_url', 'primary_language', 'text_sha256')):
                            raise QualityHoldError('Source changed during quality review')
                        require_resolved(store, current, valid[key].note, True)
                        if (current['dedup_state'] != 'checked' or open_pair(store, text_id)
                                or current['content_status'] not in ('pending_review','eligible','selected')):
                            raise QualityHoldError('Text eligibility changed during review')
                    except QualityHoldError:
                        if key == item_id:
                            raise
                        continue
                    passed.append(key)
            assigned = store.query('SELECT item_id,batch_id FROM output_delivery_sample WHERE text_id=%s', (text_id,))
            chosen = min(passed, default=None)
            if assigned:
                old = assigned[0]['item_id']
                chosen = old if old in passed else None
                if chosen is None:
                    store.execute("UPDATE output_delivery_batch SET status='correction_required',reason=%s WHERE batch_id=%s",
                                  (f'Assigned source {old} no longer qualified, review {review_id}', assigned[0]['batch_id']))
            store.execute('DELETE FROM data_selection WHERE text_id=%s', (text_id,))
            if chosen:
                store.execute('INSERT INTO data_selection(text_id,item_id,review_id) VALUES(%s,%s,%s)',
                              (text_id, chosen, decisions[chosen]['review_id']))
                store.execute("UPDATE data_text SET content_status='selected' WHERE text_id=%s "
                              "AND content_status IN ('pending_review','eligible','selected')", (text_id,))
            else:
                store.execute("UPDATE data_text SET content_status='pending_review' WHERE text_id=%s "
                              "AND content_status='selected'", (text_id,))
            for key, q in decisions.items():
                status = ('quality_rejected' if q['result'] != 'passed' else 'selected' if key == chosen
                          else 'duplicate' if chosen and key in passed else 'pending_review')
                store.execute('UPDATE data_candidate SET status=%s,reason=%s WHERE item_id=%s',
                              (status, q['check_name'] + ': ' + status, key))
                store.event(key, 'selection', status, 'Qualified representative for this text', chosen)
            store.conn.commit()
            return dict(review_id=review_id, selected_item_id=chosen,
                        requires_delivery_correction=bool(assigned and not chosen))
        except BaseException:
            store.conn.rollback()
            raise
