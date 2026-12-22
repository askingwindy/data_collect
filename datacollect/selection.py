"""Independent quality decisions and qualified full-text representative selection."""
import json
import math
from dataclasses import dataclass
from datetime import date
from hashlib import sha256

from .assembly import _day, build
from .github_native import license_url
from .pair_review import open_pair, transaction
from .objects import text_key
from .sample import decode, file_counts, sample, validate_sample
from .text_review import text_issues


class QualityHoldError(ValueError):
    """This object needs a documented resolution and a fresh independent review."""


def blocking_review(row, text_id):
    """Only a machine cleaning observation belongs exclusively to its own body."""
    result = row['result']
    # Explicit machine exclusions apply to this source until an evidenced
    # resolution is recorded, including historical events kept in the ledger.
    if row['check_name'] == 'machine_screen' and result == 'rejected':
        return True
    observed = row.get('text_id')
    if (result == 'hold' and row['check_name'] == 'semantic_change'
            and text_id and observed and observed != text_id):
        try:
            evidence = decode(row['reason'])
            note = evidence['processing_note']
            events = note.get('anonymization_events')
            if (set(evidence) == {'processing_note'} and note.get('semantic_change_review_required') is True
                    and isinstance(events, list) and events
                    and all(isinstance(e, dict) and e.get('context') for e in events)):
                return False
        except (KeyError, TypeError, ValueError, AttributeError):
            pass  # Unclear evidence remains a source-level hold.
    return (result in {'hold', 'deferred', 'rights_hold', 'technical_hold',
                       'technical_exclusion_suggested', 'privacy_conflict', 'near_dup_hold', 'conflict'}
            or result.endswith('_conflict'))


def review_state(store, item_id):
    rows = store.query('SELECT r.*,c.text_id AS current_text_id FROM data_review r '
                       'LEFT JOIN data_candidate c USING(item_id) WHERE r.item_id=%s ORDER BY r.review_id',
                       (item_id,))
    text_id = rows[0]['current_text_id'] if rows else None
    for row in rows:
        del row['current_text_id']
    return parse_review_state(rows, item_id, text_id)


def parse_review_state(rows, item_id, text_id):
    """Retain every ledger row and calculate unresolved findings for the current source."""
    blockers = {r['review_id']: r for r in rows if blocking_review(r, text_id)}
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


def require_resolved(store, row, require_fresh_quality):
    _, unresolved, cutoff = review_state(store, row['item_id'])
    issues, text_cutoff = text_issues(store, row['text_id'])
    quality = latest_quality(store, row['item_id']) if require_fresh_quality else None
    cutoff = max(cutoff, text_cutoff)
    check_reviews(row, unresolved + issues, cutoff, quality, require_fresh_quality)
    return quality if require_fresh_quality else cutoff


def check_reviews(row, unresolved, cutoff, quality, require_fresh_quality=True):
    if unresolved:
        ids = ', '.join(str(r['review_id']) for r in unresolved)
        raise QualityHoldError(f'Object {row["item_id"]} has unresolved review(s) {ids}; resolve each review before new quality review')
    if require_fresh_quality:
        if not quality or quality['result'] != 'passed' or quality['review_id'] <= cutoff:
            raise QualityHoldError(f'Object {row["item_id"]} needs a current independent quality pass')
        return quality


def resolve_hold(store, item_id, review_id, reviewer, basis):
    if type(review_id) is not int or review_id < 1 or not reviewer.strip() or not basis.strip():
        raise ValueError('Resolution requires a blocking review ID, reviewer and basis')
    with transaction(store):
        if not store.query('SELECT item_id FROM data_candidate WHERE item_id=%s FOR UPDATE', (item_id,)):
            raise ValueError('Unknown object')
        _, unresolved, _ = review_state(store, item_id)
        if review_id not in {r['review_id'] for r in unresolved}:
            raise ValueError('Review is not an unresolved blocker of this object')
        proof = dict(blocking_review_id=review_id, item_id=item_id, reviewer=reviewer, basis=basis)
        new_id = store.event(item_id, 'hold_resolution', 'resolved', json.dumps(proof, ensure_ascii=False))
    return dict(item_id=item_id, review_id=new_id, resolved_review_id=review_id,
                requires_new_independent_quality=True)


def suspend_selection(store, selected):
    """Caller has locked the text, source and selection in that order."""
    tid = selected['text_id']
    store.execute('DELETE FROM data_selection WHERE text_id=%s', (tid,))
    store.execute("UPDATE data_candidate SET status='pending_review',reason='New review required' "
                  "WHERE item_id=%s AND status='selected'", (selected['item_id'],))
    store.execute("UPDATE data_text SET content_status='pending_review' "
                  "WHERE text_id=%s AND content_status='selected'", (tid,))
    store.execute("UPDATE output_delivery_batch b JOIN output_delivery_sample s USING(batch_id) "
                  "SET b.status='correction_required',b.reason='New evidence after selection' "
                  "WHERE s.text_id=%s", (tid,))
    store.event(selected['item_id'], 'selection', 'pending_review',
                json.dumps(dict(previous_review_id=selected['review_id'], reason='new_blocker')))


def record_semantic_review(store, item_id, reviewer, basis):
    if not reviewer.strip() or not basis.strip():
        raise ValueError('Semantic review requires reviewer and basis')
    rows = store.items([item_id])
    if not rows:
        raise ValueError('Unknown object')
    tid = rows[0]['text_id']
    with transaction(store):
        store.query('SELECT text_id FROM data_text WHERE text_id=%s FOR UPDATE', (tid,))
        row, = store.query('SELECT text_id,processing_note FROM data_candidate WHERE item_id=%s FOR UPDATE', (item_id,))
        note = decode(row['processing_note'] or '{}')
        if not tid or tid != row['text_id'] or not note.get('semantic_change_review_required'):
            raise ValueError('Current original has no cleaning semantic risk')
        _, unresolved, _ = review_state(store, item_id)
        for review in reversed(unresolved):
            if (review['check_name'] == 'semantic_change' and review['result'] == 'hold'
                    and review['text_id'] == tid):
                try:
                    if decode(review['reason']).get('reviewer') == reviewer:
                        return dict(item_id=item_id, review_id=review['review_id'])
                except (ValueError, TypeError, AttributeError):
                    continue
        proof = dict(reviewer=reviewer, basis=basis, processing_note=note)
        review_id = store.event(item_id, 'semantic_change', 'hold', json.dumps(proof, ensure_ascii=False))
        selected = store.query('SELECT * FROM data_selection WHERE text_id=%s AND item_id=%s FOR UPDATE',
                               (tid, item_id))
        if selected:
            suspend_selection(store, selected[0])
    return dict(item_id=item_id, review_id=review_id)


def latest_quality(store, item_id):
    rows = store.query("SELECT r.* FROM data_review r JOIN data_candidate c USING(item_id) "
                       "WHERE r.item_id=%s AND r.text_id=c.text_id AND check_name IN ('independent_quality','machine_quality') "
                       'ORDER BY review_id DESC LIMIT 1', (item_id,))
    return rows[0] if rows else None


@dataclass(frozen=True)
class CheckedSource:
    rights: bytes
    binding: tuple
    text: str
    note: dict
    boundary: dict
    review_cutoff: int


def binding(row):
    return tuple(row.get(k) for k in (
        'channel', 'project', 'kind', 'native_key', 'url', 'raw_location', 'expected_bytes',
        'rights_location', 'rights_url', 'boundary_note', 'processing_note', 'primary_language',
        'domain', 'type', 'public_date', 'author', 'vuln_related', 'metadata_note',
        'text_id', 'text_sha256', 'text_bytes', 'line_breaks', 'text_location', 'token_count'))


def checked_boundary(row, rights):
    boundary = decode(row['boundary_note'] or '{}')
    digest = sha256(rights).hexdigest()
    if (not isinstance(boundary, dict) or not rights.strip() or len(rights) != boundary.get('rights_bytes')
            or boundary.get('rights_location') != row['rights_location']
            or boundary.get('rights_sha256') != digest or boundary.get('rights_url') != row['rights_url']
            or row['channel'] != 'GitHub' or row['kind'] not in ('repo', 'pr')
            or boundary.get('kind') != row['kind'] or boundary.get('project') != row['project']
            or not isinstance(boundary.get('license_path'), str) or not boundary['license_path']
            or not isinstance(boundary.get('sha'), str)
            or row['rights_url'] != license_url(row['project'], boundary['sha'], boundary['license_path'])):
        raise QualityHoldError('Missing or changed source rights')
    return boundary


def checked_rights(store, row, decision=None):
    """Verify retained source evidence and, for a prior pass, its exact reviewed licence."""
    if not row['rights_location']:
        raise FileNotFoundError('Missing source rights')
    rights = store.objects.read(row['rights_location'])
    return check_evidence(row, rights, decision)['rights_sha256']


def check_evidence(row, rights, decision):
    boundary = checked_boundary(row, rights)
    if (any(boundary.get(k) != row[k] for k in ('native_key', 'url', 'expected_bytes'))
            or boundary.get('received_bytes') != row['expected_bytes']
            or not boundary.get('raw_sha256')):
        raise ValueError('Source identity differs from the retained boundary')
    digest = boundary['rights_sha256']
    if decision:
        proof = json.loads(decision['reason'])
        if not isinstance(proof, dict) or not proof.get('rights_sha256') or not proof.get('rights_url'):
            raise QualityHoldError('Independent review lacks licence evidence')
        if (proof['rights_sha256'] != digest or proof['rights_url'] != row['rights_url']
                or proof.get('raw_sha256') != boundary.get('raw_sha256')):
            raise QualityHoldError('Source rights changed after independent quality review')
        if (proof.get('token_count', row['token_count']) != row['token_count']
                or proof.get('text_sha256', row['text_sha256'].hex()) != row['text_sha256'].hex()):
            raise QualityHoldError('Reviewed text or token count changed')
    return boundary


def _same_assembly(saved, rebuilt):
    # MySQL JSON can return an adjacent double after a round trip. Only
    # repository coverage ratios are floating point. Keep every count exact.
    if not isinstance(saved, dict):
        return False
    expected = dict(rebuilt)
    if expected.get('method') == 'repo-level':
        for key in ('coverage', 'coverage_text'):
            value = saved.get(key)
            if (type(value) is float and 0 <= value <= 1
                    and math.nextafter(expected[key], value) == value):
                expected[key] = value
    return json.dumps(saved, sort_keys=True) == json.dumps(expected, sort_keys=True)


def rebuild(store, row, *, body=None, text=None):
    """Recreate the text and all emitted facts using only retained inputs."""
    if row['channel'] != 'GitHub' or row['kind'] not in ('repo', 'pr'):
        raise ValueError('Only GitHub repository and merged PR records can be released')
    if body is None:
        body = store.objects.read(row['raw_location'])
    if text is None:
        text = store.objects.read(row['text_location']).decode('utf-8')
    boundary = decode(row['boundary_note'] or '{}')
    saved = decode(row['processing_note'] or '{}')
    if (not isinstance(boundary, dict) or not isinstance(saved, dict)
            or len(body) != row['expected_bytes'] or boundary.get('received_bytes') != len(body)
            or sha256(body).hexdigest() != boundary.get('raw_sha256')):
        raise ValueError('Retained material differs from the recorded original')
    try:
        raw = decode(body.decode('utf-8'))
        if not isinstance(raw, dict) or raw.get('sha') != boundary.get('sha'):
            raise ValueError('Source commit disagrees with retained material')
        for field in ('native_key', 'url', 'expected_bytes'):
            if boundary.get(field) != row[field]:
                raise ValueError('Source identity differs from the retained boundary')
        for field in ('merged_at', 'created_at', 'merge_sha', 'closed_at'):
            if field in boundary and boundary[field] != raw.get(field):
                raise ValueError('Pull request facts differ from the retained boundary')
        if 'licenses' in raw or 'license_paths' in boundary:
            witnesses = raw['licenses']
            if (not witnesses or [w['path'] for w in witnesses] != boundary.get('license_paths')
                    or witnesses[0]['path'] != boundary['license_path']
                    or sha256(witnesses[0]['text'].encode()).hexdigest() != boundary['rights_sha256']):
                raise QualityHoldError('Retained license inventory disagrees with root license')
        manifests = {m['path']: m['blob'] for m in raw.get('license_manifests', [])}
        if manifests != boundary.get('license_manifest_blobs', {}):
            raise QualityHoldError('Retained package license declarations changed')
        del raw
        rebuilt, note = build(row, body)
    except (KeyError, TypeError, AttributeError, IndexError) as exc:
        raise ValueError('Invalid retained material') from exc
    if rebuilt != text:
        raise ValueError('Final body differs from the cleaned original')
    check_metadata(row, note)
    # MySQL may reorder JSON objects. Arrays and JSON scalar types still matter.
    if (not _same_assembly(saved.get('assembly'), note['assembly'])
            or any(k not in saved or json.dumps(v, sort_keys=True) != json.dumps(saved[k], sort_keys=True)
                   for k, v in note.items() if k != 'assembly')):
        raise ValueError('Processing evidence differs from reconstructed material')
    return rebuilt, note


def check_metadata(row, note):
    for name in ('domain', 'primary_language', 'type', 'url', 'author', 'public_date'):
        value = row[name]
        if isinstance(value, date):
            value = value.isoformat()
        if name not in note or value != note[name]:
            raise ValueError('Source metadata differs from assembled material: ' + name)


def checked_source(store, row, decision, *, review_cutoff=0, verify_original=False):
    """Check stored source facts against the committed body or its exported row."""
    if row['channel'] == 'Test' and not store.simulation:
        raise ValueError('Synthetic tests cannot enter real selection')
    if row['status'] not in ('pending_review', 'duplicate', 'selected', 'quality_rejected'):
        raise ValueError('Only processed length-qualified objects can pass quality review')
    if (not row['raw_location'] or not row['text_location'] or row['token_count'] is None
            or row['token_count'] < 32000):
        raise ValueError('Missing complete original, final body or required token threshold')
    if row['dedup_state'] != 'checked' or row['content_status'] not in ('pending_review','eligible','selected'):
        raise QualityHoldError('Pending deduplication or unresolved text status')
    if not row.get('rights_location') or not store.objects.exists(row['raw_location']):
        raise FileNotFoundError('Missing source original')
    rights = store.objects.read(row['rights_location'])
    boundary = check_evidence(row, rights, decision)
    if verify_original:
        # Existence and size alone cannot detect an in-place change to a retained object.
        original = store.objects.read(row['raw_location'])
        if len(original) != row['expected_bytes'] or sha256(original).hexdigest() != boundary['raw_sha256']:
            raise ValueError('Retained original differs from reviewed material')
        del original
    note = decode(row['processing_note'] or '{}')
    if not isinstance(note, dict) or not isinstance(note.get('assembly'), dict):
        raise ValueError('Missing processing evidence')
    check_metadata(row, note)
    file_counts(note)
    method = 'repo-level' if row['kind'] == 'repo' else 'pull-request'
    if (note['assembly'].get('method') != method or note.get('over_limit')
            or note.get('platform_truncated') or note.get('screened_out')):
        raise ValueError('Inconsistent processing evidence')
    if row['kind'] == 'repo':
        expected = f"https://github.com/{row['project']}/tree/{boundary['sha']}"
        if row['native_key'] != 'repo' or note['url'].lower() != expected.lower():
            raise ValueError('Repository commit changed')
    elif note['url'].lower() != f"https://github.com/{row['project']}/{row['native_key']}".lower():
        raise ValueError('PR identity changed')
    elif (('merged_at' in boundary and _day(boundary['merged_at']) != note['assembly'].get('merged_date'))
          or ('created_at' in boundary and note['public_date'] is not None
              and _day(boundary['created_at']) != note['public_date'])):
        raise ValueError('PR dates differ from retained source evidence')
    data = store.objects.read(row['text_location'])
    if (row['text_location'] != text_key(row['text_sha256']) or len(data) != row['text_bytes']
            or data.count(b'\n') != row['line_breaks'] or sha256(data).digest() != row['text_sha256']):
        raise ValueError('Stored body differs from the recorded final text')
    text = data.decode('utf-8')
    return CheckedSource(rights, binding(row), text, note, boundary, review_cutoff)


def check_eligibility(store, row, require_fresh_quality=True):
    if open_pair(store, row['text_id']):
        raise QualityHoldError('Unresolved direct pair')
    if require_fresh_quality:
        checked = checked_source(store, row, require_resolved(store, row, True))
    else:
        cutoff = require_resolved(store, row, False)
        checked = checked_source(store, row, None, review_cutoff=cutoff)
    validate_sample(sample(row, checked.text))
    return checked


def eligible(store, row, require_fresh_quality=True):
    return check_eligibility(store, row, require_fresh_quality).text


def record_quality(store, item_id, decision, reviewer, basis, counter, *, review_precondition=None, machine_evidence=None, checked=None):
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
        replay = checked or check_eligibility(store, row, require_fresh_quality=False)
        if replay.binding != binding(row):
            raise QualityHoldError('Source changed during machine review')
    check = 'independent_quality'
    if machine_evidence is not None:
        if (decision != 'passed' or machine_evidence.get('passed') is not True
                or machine_evidence.get('reasons') != [] or review_precondition is None
                or machine_evidence.get('rights_sha256') != replay.boundary['rights_sha256']
                or machine_evidence.get('text_id') != text_id
                or machine_evidence.get('item_id') != item_id):
            raise QualityHoldError('Machine evidence no longer matches this source')
        check = 'machine_quality'
    reason = json.dumps(dict(reviewer=reviewer, basis=basis, scope=store.mode,
                             **({'machine_checks': machine_evidence} if machine_evidence is not None else {}),
                             raw_sha256=replay.boundary['raw_sha256'] if replay else None,
                             text_sha256=row['text_sha256'].hex(), token_count=row['token_count'],
                             rights_sha256=replay.boundary['rights_sha256'] if replay else None, rights_url=row['rights_url'],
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
                if binding(member) != replay.binding:
                    raise QualityHoldError('Source changed during quality review')
                valid[key] = replay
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
            if decision == 'passed' and require_resolved(store, row, False) != replay.review_cutoff:
                raise QualityHoldError('Review resolution changed during quality review')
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
                        if binding(previous) != binding(current):
                            raise QualityHoldError('Source changed during quality review')
                        require_resolved(store, current, True)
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
