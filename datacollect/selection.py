"""Independent quality decisions and qualified full-text representative selection."""
import json
import math
from dataclasses import dataclass
from datetime import date
from hashlib import sha256

from .assembly import _day, build
from .github_native import license_url
from .pair_review import _with_deadlock_retry, open_pair, transaction
from .objects import text_key
from .sample import decode, file_counts, sample, validate_sample
from .text_review import text_issues
from .repo_policy import explicitly_excluded, grouped


class QualityHoldError(ValueError):
    """This object needs a documented resolution and a fresh independent review."""

    def __init__(self, message, *, reason_code='quality_hold'):
        super().__init__(message)
        self.reason_code = reason_code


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


def verify_proof(store, row):
    """Verify a pre-screen proof object when one was retained for this text."""
    location = row.get('proof_location')
    if not location:
        note = decode(row.get('processing_note') or '{}')
        metrics = (note.get('stage_metrics') or {}) if isinstance(note, dict) else {}
        if (row.get('proof_sha256') is not None or row.get('status') == 'passed'
                or row.get('reason_code') == 'machine_screen_passed' or 'pre_screen_s' in metrics
                or row.get('reason') == 'Selected after dedup and machine screen'):
            raise QualityHoldError('Missing required machine screen proof', reason_code='machine_proof_missing')
        return None
    data = store.objects.read(location)
    if sha256(data).digest() != row['proof_sha256']:
        raise ValueError('Stored proof differs from the recorded digest')
    try:
        proof = json.loads(data)
    except (ValueError, TypeError) as exc:
        raise ValueError('Stored proof is not valid JSON') from exc
    if not isinstance(proof, dict) or proof.get('passed') is not True:
        raise QualityHoldError('Stored machine screen did not pass', reason_code='machine_proof_not_passed')
    boundary = decode(row.get('boundary_note') or '{}')
    expected = dict(item_id=row['item_id'], text_sha256=row['text_sha256'].hex(),
                    token_count=row['token_count'], rights_url=row['rights_url'],
                    rights_sha256=boundary.get('rights_sha256'), raw_sha256=boundary.get('raw_sha256'))
    if (type(proof.get('item_id')) is not int
            or any(proof.get(key) != value or value is None for key, value in expected.items())):
        raise QualityHoldError('Stored machine screen belongs to different source, body or licence',
                               reason_code='machine_proof_binding_mismatch')
    return proof


def checked_source(store, row, decision=None, *, review_cutoff=0, verify_original=False):
    """Check stored source facts against the committed body or its exported row."""
    if row['channel'] == 'Test' and not store.simulation:
        raise ValueError('Synthetic tests cannot enter real selection')
    if row['status'] not in ('pending_review', 'duplicate', 'selected', 'quality_rejected', 'passed',
                             'rejected', 'needs_review'):
        raise ValueError('Only processed length-qualified objects can pass quality review')
    if (not row.get('raw_location') or not row.get('text_location') or row['token_count'] is None
            or row['token_count'] < 32000):
        raise ValueError('Missing complete original, final body or required token threshold')
    if row['dedup_state'] != 'checked' or row['content_status'] not in (
            'pending_dedup', 'pending_review', 'eligible', 'selected'):
        raise QualityHoldError('Pending deduplication or unresolved text status')
    if not row.get('rights_location') or not store.objects.exists(row['raw_location']):
        raise FileNotFoundError('Missing source original')
    rights = store.objects.read(row['rights_location'])
    boundary = check_evidence(row, rights, decision)
    if verify_original:
        original = store.objects.read(row['raw_location'])
        if len(original) != row['expected_bytes'] or sha256(original).hexdigest() != boundary['raw_sha256']:
            raise ValueError('Retained original differs from reviewed material')
        del original
    note = decode(row.get('processing_note') or '{}')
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
    verify_proof(store, row)
    text = data.decode('utf-8')
    return CheckedSource(rights, binding(row), text, note, boundary, review_cutoff)


def check_eligibility(store, row, require_fresh_quality=True):
    if open_pair(store, row['text_id']):
        raise QualityHoldError('Unresolved direct pair')
    checked = checked_source(store, row, None)
    validate_sample(sample(row, checked.text))
    return checked


def eligible(store, row, require_fresh_quality=True):
    return check_eligibility(store, row, require_fresh_quality).text


def _lock_source_sealed_batch(store, source_id, *, allow_excluded=False):
    """Serialize admissions with whole-group reservation, without closing CPU work early."""
    rows = store.query('SELECT source_id,repo_meta FROM data_source_registry WHERE source_id=%s FOR UPDATE',
                       (source_id,))
    if not rows:
        return None
    raw = rows[0].get('repo_meta')
    meta = raw if isinstance(raw, dict) else json.loads(raw or '{}')
    if not allow_excluded and explicitly_excluded(meta):
        raise QualityHoldError('Repository is explicitly excluded', reason_code='source_excluded')
    return (meta.get('pr_inventory') or {}).get('sealed')


def _lock_selection_source(store, row, *, allow_excluded=False):
    # Election can touch several sources. Take their locks in the same order
    # before locking this text, rather than upgrading an individual source lock.
    if grouped() and row['kind'] == 'repo':
        store.lock_source_origin(row['source_id'])
    return _lock_source_sealed_batch(store, row['source_id'], allow_excluded=allow_excluded)


def _refresh_selection_source(store, row):
    if row['kind'] == 'pr':
        store.refresh_repo_priority([row['source_id']])
    else:
        store._refresh_source(row['source_id'], refresh_priority=False)
        if grouped():
            store.elect_source_origin(row['source_id'])


def finalize_text(store, text_id):
    """Select one fully deduplicated pending text. Never reads raw/ or runs ScanCode."""
    rows = store.query('SELECT * FROM data_text WHERE text_id=%s', (text_id,))
    if not rows:
        return dict(text_id=text_id, status='not_found')
    number = rows[0]
    if number['content_status'] != 'pending_dedup' or number['dedup_state'] != 'checked':
        return dict(text_id=text_id, status='ineligible')
    if open_pair(store, text_id):
        return dict(text_id=text_id, status='blocked')
    winner = number['winner_item_id']
    row = store.items([winner])
    if not row:
        return dict(text_id=text_id, status='blocked')
    row = row[0]
    if row.get('text_id') != text_id or row.get('status') != 'passed':
        return dict(text_id=text_id, status='ineligible')
    if not row.get('proof_location'):
        return dict(text_id=text_id, status='blocked', reasons=['machine_proof_missing'])
    try:
        checked = checked_source(store, row, None)
        validate_sample(sample(row, checked.text))
    except (ValueError, OSError) as exc:
        return dict(text_id=text_id, status='blocked', error=type(exc).__name__,
                    reasons=[getattr(exc, 'reason_code', 'source_validation_failed')])
    def select():
        with transaction(store):
            try:
                sealed_batch = _lock_selection_source(store, row)
            except QualityHoldError as exc:
                return dict(text_id=text_id, status='blocked', reasons=[exc.reason_code])
            if sealed_batch:
                return dict(text_id=text_id, status='blocked', reasons=['repository_group_sealed'])
            current = store.query('SELECT * FROM data_text WHERE text_id=%s FOR UPDATE', (text_id,))[0]
            if (current['content_status'] != 'pending_dedup' or current['dedup_state'] != 'checked'
                    or current['winner_item_id'] != winner or open_pair(store, text_id)):
                return dict(text_id=text_id, status='ineligible')
            store.execute("UPDATE data_text SET content_status='selected' WHERE text_id=%s "
                          "AND content_status='pending_dedup'", (text_id,))
            store.execute("UPDATE data_candidate SET status='selected', reason='Selected after dedup and machine screen' WHERE item_id=%s", (winner,))
            # PR availability must never commit before same-origin election.
            _refresh_selection_source(store, row)
        return dict(text_id=text_id, item_id=winner, status='selected')
    return _with_deadlock_retry(select)


def record_quality(store, item_id, decision, reviewer, basis, counter=None, *, review_precondition=None,
                   machine_evidence=None, checked=None):
    """Explicit point decision retained for the manual path; normal collection uses finalize_text."""
    if decision not in ('passed', 'rejected') or not reviewer.strip() or not basis.strip():
        raise ValueError('Quality decision requires passed/rejected, independent reviewer and basis')
    rows = store.items([item_id])
    if not rows:
        raise ValueError('Unknown object')
    row = rows[0]
    text_id = row.get('text_id')
    if not text_id:
        raise ValueError('No qualified body for quality selection')
    if row['channel'] == 'Test' and not store.simulation:
        raise ValueError('Synthetic tests cannot enter real quality selection')
    if decision == 'passed':
        try:
            checked_source(store, row, None)
        except (ValueError, OSError) as exc:
            raise QualityHoldError(str(exc)) from exc
        with transaction(store):
            sealed_batch = _lock_selection_source(store, row)
            text = store.query('SELECT * FROM data_text WHERE text_id=%s FOR UPDATE', (text_id,))[0]
            if sealed_batch and (text.get('batch_id') != sealed_batch or text['winner_item_id'] != item_id):
                raise QualityHoldError('Repository group is sealed; new members cannot be selected',
                                       reason_code='repository_group_sealed')
            if text['content_status'] not in ('pending_review', 'pending_dedup', 'eligible', 'selected',
                                               'held', 'rejected', 'dup_rejected'):
                raise QualityHoldError('Text is not awaiting review')
            if text['dedup_state'] != 'checked' or open_pair(store, text_id):
                raise QualityHoldError('Text is not ready for selection')
            if text['winner_item_id'] not in (item_id, 0):
                raise QualityHoldError('A different source is the winner for this text')
            store.execute("UPDATE data_text SET content_status='selected',winner_item_id=%s "
                          "WHERE text_id=%s", (item_id, text_id))
            store.execute("UPDATE data_candidate SET status='selected' WHERE item_id=%s", (item_id,))
            _refresh_selection_source(store, row)
            event = store.event(item_id, 'selection', 'selected', 'Explicit quality pass')
        return dict(review_id=event, selected_item_id=item_id, requires_delivery_correction=False)
    with transaction(store):
        _lock_selection_source(store, row, allow_excluded=True)
        text = store.query('SELECT * FROM data_text WHERE text_id=%s FOR UPDATE', (text_id,))[0]
        store.execute("UPDATE data_candidate SET status='quality_rejected' WHERE item_id=%s", (item_id,))
        correction = False
        if text.get('batch_id') is not None:
            store.execute("UPDATE output_delivery_batch SET status='correction_required',reason=%s "
                          "WHERE batch_id=%s", ('Explicit source quality rejection', text['batch_id']))
            store.execute("UPDATE data_text SET content_status='rejected' WHERE text_id=%s", (text_id,))
            correction = True
        else:
            store.execute("UPDATE data_text SET content_status='rejected' WHERE text_id=%s", (text_id,))
        _refresh_selection_source(store, row)
        event = store.event(item_id, 'selection', 'quality_rejected', 'Explicit quality rejection')
    return dict(review_id=event, selected_item_id=None, requires_delivery_correction=correction)


def review_state(store, item_id):
    """Compatibility read for callers of the retired review ledger."""
    return [], [], 0


def parse_review_state(rows, item_id, text_id):
    return list(rows), [], 0


def latest_quality(store, item_id):
    return None


def resolve_hold(store, item_id, review_id, reviewer, basis):
    raise ValueError('The review ledger was retired; use an explicit data_text state command')


def record_semantic_review(store, item_id, reviewer, basis):
    raise ValueError('The review ledger was retired; semantic findings live in OSS proof')


def suspend_selection(store, selected):
    raise ValueError('The review ledger was retired; use an explicit correction command')
