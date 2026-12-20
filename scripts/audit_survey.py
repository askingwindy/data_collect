"""Read-only internal survey accounting; stdout is JSON, never an acceptance report."""
import argparse
import json
import sys
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path

if __package__ in (None, ''):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datacollect.discovery import transport_change
from datacollect.origins import archive_source
from datacollect.pipeline import ARCHIVE_FETCH, ARCHIVE_REUSE, FIELDS, manifest, validate_origin
from datacollect.preview import sample, verify
from datacollect.store import Store
from datacollect.text import CounterTokens, clean


KEYS = ('channel', 'project', 'kind', 'native_key')
BANDS = ('>=128000', '64000-127999', '32000-63999', '<32000')
TOKEN_BANDS = ('<32000', '32000-32767', '>=32768')


def key(row):
    return tuple(row[k] for k in KEYS)


def byte_band(size):
    return BANDS[0] if size >= 128000 else BANDS[1] if size >= 64000 else BANDS[2] if size >= 32000 else BANDS[3]


def token_band(count):
    return TOKEN_BANDS[0] if count < 32000 else TOKEN_BANDS[1] if count < 32768 else TOKEN_BANDS[2]


def prior_clean_failures(boundary, received, completed):
    # The explicit cleanup error is tracked separately from other failed attempts.
    if boundary.get('retrieval') != 'reuse saved full original; no network request':
        return []
    return [a['attempt_id'] for a in received
            if a['outcome'] == 'failed' and a.get('clean_failed_after_fetch')
            and any(b['attempt_id'] > a['attempt_id'] and b['requests'] == 0 and b['bytes_in'] == 0
                    for b in completed)]


def archive_evidence(row, boundary, raw_bytes, history, completed, transfers):
    # The registered source determines the transport, never the untrusted note.
    url, member, witness = archive_source(row)
    root = row['project'].split('/')[1] + '-' + url.rsplit('/', 1)[1]
    if (boundary.get('origin') != 'archive' or boundary.get('final_url') != url
            or boundary.get('archive_root') != root or boundary.get('native_key') != member):
        raise ValueError('Archive member or pinned repository differs from registration')
    if boundary.get('received_bytes') != raw_bytes or raw_bytes != row['expected_bytes']:
        raise ValueError('Retained archive member length differs from recorded or declared size')

    compressed = boundary.get('compressed_bytes')
    length = boundary.get('content_length')
    if type(compressed) is not int or compressed <= 0:
        raise ValueError('Missing or invalid compressed archive size')
    # HTTP can omit Content-Length. In that case the checked gzip/tar EOF and
    # the counted request are the transfer evidence.
    if length is not None and (not str(length).isdecimal() or int(length) != compressed):
        raise ValueError('Archive Content-Length differs from compressed bytes')

    if boundary.get('rights_url') != row['rights_url'] or boundary.get('rights_member') != witness:
        raise ValueError('Inconsistent archive rights witness')

    # Each member retains its own boundary plus the shared transfer ID.
    # A retry keeps the transfer fields, but replaces the retrieval marker.
    if not history or history[-1] not in completed:
        raise ValueError('No completed archive attempt')
    last = history[-1]
    transfer = transfers.get(boundary.get('archive_attempt_id'))
    if (not transfer or transfer['requests'] != 1 or transfer['bytes_in'] != compressed
            or transfer['archive_url'] != url):
        raise ValueError('Archive request bytes or pinned URL differ')
    reuse = boundary.get('retrieval') == ARCHIVE_REUSE
    clean_failure = transfer['outcome'] == 'failed' and transfer.get('clean_failed_after_fetch')
    shared = transfer['item_id'] != row['item_id']
    if reuse or shared:
        if last['requests'] or last['bytes_in'] or transfer['attempt_id'] >= last['attempt_id']:
            raise ValueError('Archive reuse lacks a verified prior transfer and zero-byte completion')
        if not shared and not (transfer in completed or transfer['outcome'] == 'interrupted' or clean_failure
                               or transfer.get('raw_key')):
            raise ValueError('Missing published source evidence before reuse')
    if not reuse and (boundary.get('retrieval') != ARCHIVE_FETCH or (not shared and transfer != last)):
        raise ValueError('Archive completion lacks a verified gzip/tar transfer')
    original_id = transfer['attempt_id']
    return dict(compressed_bytes=compressed, content_length=length, member_bytes=raw_bytes,
                rights_bytes=boundary['rights_bytes'], full_received_attempt_ids=[] if shared else [original_id],
                archive_attempt_id=original_id, shared_archive=shared,
                completed_attempt_ids=[a['attempt_id'] for a in completed],
                direct_completed_download_attempt_ids=[original_id] if transfer in completed else [],
                archive_reuse_attempt_ids=[last['attempt_id']] if reuse else [],
                prior_clean_failure_attempt_ids=[original_id] if clean_failure else [],
                corrected_prior_partial_equal_raw_attempt_ids=[])


def original_evidence(store, row, boundary, raw, history, completed, corrections):
    work = store.work
    received = [a for a in history if a['requests'] > 0 and a['bytes_in'] == len(raw)]
    direct = [a['attempt_id'] for a in received if a in completed]
    clean_reuses = prior_clean_failures(boundary, received, completed)
    retained = []
    if (boundary.get('retrieval') == 'reuse saved full original; no network request'
            and history and history[-1] in completed and not history[-1]['requests'] and not history[-1]['bytes_in']):
        for attempt in received:
            number = attempt['attempt_id']
            if (number < history[-1]['attempt_id'] and attempt.get('raw_key') == f"raw/{row['item_id']}/{number}.bin"
                    and attempt.get('rights_key') == f"rights/{row['item_id']}/{number}.txt"
                    and store.objects.read(attempt['raw_key']) == raw
                    and store.objects.read(attempt['rights_key']) == store.objects.read(row['rights_location'])):
                retained.append(number)
    reused = []
    for note in corrections:
        evidence = json.loads(note)
        attempt_id = evidence.get('attempt_id')
        partial = work / 'raw' / f'{row["item_id"]}.{attempt_id}.partial'
        if (evidence.get('project') == row['project'] and evidence.get('native_key') == row['native_key']
                and evidence.get('after_bytes') == len(raw) and any(a['attempt_id'] == attempt_id for a in received)
                and evidence.get('retained_partial') == str(partial.resolve()) and partial.read_bytes() == raw):
            reused.append(attempt_id)
    return dict(full_received_attempt_ids=[a['attempt_id'] for a in received],
                completed_attempt_ids=[a['attempt_id'] for a in completed],
                direct_completed_download_attempt_ids=direct,
                prior_clean_failure_attempt_ids=clean_reuses, retained_download_attempt_ids=retained,
                corrected_prior_partial_equal_raw_attempt_ids=reused)


def summary(objects):
    counted = [r for r in objects if r.get('recomputed_tokens') is not None]
    tokens = [r['recomputed_tokens'] for r in counted]
    result = dict(objects=len(objects), statuses=dict(Counter(r['status'] for r in objects)),
                  raw_verified=sum(r.get('raw_verified', False) for r in objects),
                  fully_recomputed_and_matching=sum(r.get('checks_passed', False) for r in objects),
                  token_distribution={band: sum(token_band(t) == band for t in tokens) for band in TOKEN_BANDS},
                  not_counted=len(objects) - len(counted), total_tokens=sum(tokens),
                  minimum_tokens=min(tokens, default=None), maximum_tokens=max(tokens, default=None),
                  historical_attempts=sum(len(r['attempts']) for r in objects),
                  historical_rights_requests=sum(a.get('rights_requests', 0) for r in objects for a in r['attempts']),
                  historical_rights_bytes=sum(a.get('rights_bytes_in', 0) for r in objects for a in r['attempts']),
                  historical_download_requests=sum(r['requests'] for r in objects),
                  historical_received_bytes=sum(r['received_bytes'] for r in objects),
                  completed_attempts_without_new_request=sum(a['requests'] == 0 and a['outcome'] in ('pending_review', 'rejected', 'boundary', 'duplicate') for r in objects for a in r['attempts']),
                  corrected_originals_reused_without_redownload=sum(bool(r.get('retrieval_evidence', {}).get('corrected_prior_partial_equal_raw_attempt_ids')) for r in objects),
                  originals_reused_after_clean_failure=sum(bool(r.get('retrieval_evidence', {}).get('prior_clean_failure_attempt_ids')) for r in objects),
                  complete_original_bytes=sum(r.get('raw_bytes', 0) for r in objects),
                  item_ids=[r['item_id'] for r in objects])
    return result


def strategies(objects, preview_ids):
    """Counterfactual savings are recorded historical traffic, not fresh downloads."""
    result = {}
    for threshold in (128000, 64000, 32000):
        selected = [r for r in objects if r['expected_bytes'] >= threshold]
        skipped = [r for r in objects if r['expected_bytes'] < threshold]
        missed = [r for r in skipped if r.get('recomputed_tokens', -1) >= 32768]
        result[str(threshold)] = dict(
            policy=f'Only select registered originals >= {threshold} bytes',
            selected=summary(selected), skipped=summary(skipped),
            historical_requests_avoidable=sum(r['requests'] for r in skipped),
            historical_received_bytes_avoidable=sum(r['received_bytes'] for r in skipped),
            missed_length_candidates=[r['item_id'] for r in missed],
            missed_preview_ids=[r['item_id'] for r in skipped if r['item_id'] in preview_ids],
            note='Retrospective accounting on these exact collected originals; retry traffic is included. No prospective yield or quality claim.')
    backprobe = [r for r in objects if 64000 <= r['expected_bytes'] < 128000]
    result['backprobe_64000_127999'] = dict(
        examined=summary(backprobe), recovered_length_candidates=[r['item_id'] for r in backprobe if r.get('recomputed_tokens', -1) >= 32768],
        recovered_preview_ids=[r['item_id'] for r in backprobe if r['item_id'] in preview_ids],
        remaining_length_candidates_below_64000=[r['item_id'] for r in objects if r['expected_bytes'] < 64000 and r.get('recomputed_tokens', -1) >= 32768])
    return result


def audit(store, paths, model_path, preview_path=None):
    # Use a database-enforced read-only consistent snapshot for the ledger reads.
    store.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ')
    store.query('START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY')
    try:
        all_items = store.items()
        attempts = store.query('SELECT attempt_id,item_id,outcome,requests,bytes_in,raw_key,rights_key,rights_requests,rights_bytes_in,'
                               "JSON_UNQUOTE(JSON_EXTRACT(boundary_note,'$.final_url')) AS archive_url,"
                               'reason=%s AS clean_failed_after_fetch FROM data_collection_attempt ORDER BY attempt_id',
                               ('ValueError: Empty, binary or replacement-character text',))
        corrections = store.query("SELECT item_id,check_name,reason FROM data_review WHERE "
                                  "(check_name='origin_size_reconcile' AND result='corrected') OR "
                                  "(check_name='origin_transport' AND result='queued') ORDER BY review_id")
    finally:
        store.conn.rollback()
    counter = CounterTokens(model_path)
    ledger = {key(r): r for r in all_items}
    attempts_by_id = defaultdict(list)
    corrections_by_id = defaultdict(list)
    transfers = {a['attempt_id']: a for a in attempts}
    for attempt in attempts:
        attempts_by_id[attempt['item_id']].append(attempt)
    transports = {}
    for correction in corrections:
        if correction['check_name'] == 'origin_transport':
            transports[correction['item_id']] = json.loads(correction['reason'])
        else:
            corrections_by_id[correction['item_id']].append(correction['reason'])
    manifests, selected, registration_errors = {}, {}, []
    for path in paths:
        rows = manifest(path)
        ids, seen = [], set()
        for row_number, row in enumerate(rows, 2):
            native = key(row)
            if native in seen:
                registration_errors.append(dict(manifest=str(path), csv_line=row_number, error='Repeated business key'))
            seen.add(native)
            item = ledger.get(native)
            if item is None:
                registration_errors.append(dict(manifest=str(path), csv_line=row_number, error='Original business key not registered', native_key=row['native_key']))
                continue
            differences = [f for f in FIELDS if (int(row[f]) if f == 'expected_bytes' else row[f]) != item[f]]
            if differences and not transport_change(row, item, transports.get(item['item_id'], {})):
                registration_errors.append(dict(manifest=str(path), csv_line=row_number, item_id=item['item_id'], fields=differences))
            ids.append(item['item_id'])
            selected[item['item_id']] = item
        manifests[str(path)] = dict(csv_rows=len(rows), unique_registered_objects=len(set(ids)), item_ids=sorted(set(ids)))

    objects, recomputed = {}, {}
    for item_id, row in sorted(selected.items()):
        history = attempts_by_id[item_id]
        result = dict(item_id=item_id, channel=row['channel'], project=row['project'], native_key=row['native_key'],
                      status=row['status'], expected_bytes=row['expected_bytes'], byte_band=byte_band(row['expected_bytes']),
                      attempts=history, requests=sum(a['requests'] for a in history),
                      received_bytes=sum(a['bytes_in'] for a in history), errors=[])
        if len(history) != row['attempts']:
            result['errors'].append('Attempt count differs from retained attempt history')
        try:
            if not row['raw_location']:
                raise ValueError('No completed original recorded')
            if not history or row['raw_location'] != f'raw/{item_id}/{history[-1]["attempt_id"]}.bin':
                result['errors'].append('Original location does not belong to this object ID')
            boundary = json.loads(row['boundary_note'] or '{}')
            if not isinstance(boundary, dict):
                raise ValueError('Invalid original retrieval boundary evidence')
            if any(boundary.get(field) != row[field] for field in ('url', 'native_key', 'expected_bytes')):
                result['errors'].append('Original retrieval boundary evidence differs from registration')
            raw = store.objects.read(row['raw_location'])
            if (not history or row.get('rights_location') != f'rights/{item_id}/{history[-1]["attempt_id"]}.txt'
                    or boundary.get('rights_location') != row['rights_location']
                    or boundary.get('rights_url') != row['rights_url']
                    or not boundary.get('rights_bytes')
                    or len(store.objects.read(row['rights_location'])) != boundary['rights_bytes']):
                result['errors'].append('Missing or inconsistent rights witness')
            result['raw_bytes'] = len(raw)
            result['raw_verified'] = len(raw) == row['expected_bytes']
            if not result['raw_verified']:
                result['errors'].append('Complete original bytes differ from registered size')
            completed = [a for a in history if a['outcome'] in ('pending_review', 'rejected', 'boundary', 'duplicate')]
            try:
                if validate_origin(row) == 'archive':
                    evidence = archive_evidence(row, boundary, len(raw), history, completed, transfers)
                else:
                    evidence = original_evidence(store, row, boundary, raw, history, completed,
                                                 corrections_by_id[item_id])
                    if not completed or not (evidence['direct_completed_download_attempt_ids']
                                             or evidence['retained_download_attempt_ids']
                                             or evidence['prior_clean_failure_attempt_ids']
                                             or evidence['corrected_prior_partial_equal_raw_attempt_ids']):
                        result['errors'].append('No completed download or supported reuse of a retained original')
                result['retrieval_evidence'] = evidence
            except (ValueError, OSError, TypeError) as exc:
                result['errors'].append(str(exc))
            text, _ = clean(raw, row['primary_language'])
            count = counter.count(text)
            recomputed[item_id] = text
            result.update(recomputed_tokens=count, token_band=token_band(count),
                          token_count_matches=count == row['token_count'],
                          cleaned_bytes=len(text.encode('utf-8')), cleaned_line_breaks=text.count('\n'))
            if not result['token_count_matches']:
                result['errors'].append('Raw-recomputed Token count differs from ledger')
            if ((not row['text_location'] and row['status'] not in ('boundary','rejected'))
                    or (row['text_location'] and store.objects.read(row['text_location']) != text.encode('utf-8'))):
                result['errors'].append('Raw-recomputed clean body differs from stored final body')
            if result['cleaned_bytes'] != row['text_bytes'] or result['cleaned_line_breaks'] != row['line_breaks']:
                result['errors'].append('Recomputed final-body bytes or line breaks differ from ledger')
        except (OSError, ValueError, TypeError) as exc:
            result['errors'].append(str(exc))
        result['checks_passed'] = not result['errors']
        objects[item_id] = result

    # Lengths only locate candidates. Group membership requires entire final bytes equal.
    buckets, equal_groups, global_errors = defaultdict(list), [], []
    for row in sorted(all_items, key=lambda r: r['item_id']):
        if not row['text_location'] and row['status'] not in ('boundary', 'rejected'):
            continue
        try:
            body = (store.objects.read(row['text_location']) if row['text_location'] else
                    clean(store.objects.read(row['raw_location']), row['primary_language'])[0].encode())
        except (ValueError, OSError, TypeError) as exc:
            global_errors.append(dict(item_id=row['item_id'], error=str(exc)))
            continue
        candidates = buckets[len(body)]
        found = next((g for g in candidates if g['body'] == body), None)
        if found is None:
            found = dict(body=body, item_ids=[], pending_ids=[])
            candidates.append(found)
            equal_groups.append(found)
        found['item_ids'].append(row['item_id'])
        if row['status'] == 'pending_review':
            found['pending_ids'].append(row['item_id'])
    pending_keep = {g['pending_ids'][0] for g in equal_groups if g['pending_ids']}
    duplicate_groups = [g['item_ids'] for g in equal_groups if len(g['item_ids']) > 1]
    preview_ids, preview = set(), None
    if preview_path:
        preview = dict(directory=str(preview_path), errors=[], lines=[])
        try:
            preview['readback'] = verify(preview_path, counter)
        except (ValueError, OSError, KeyError, TypeError) as exc:
            preview['errors'].append(str(exc))
        for part in sorted((Path(preview_path) / 'data').glob('*.jsonl')):
            with part.open(encoding='utf-8') as stream:
                for line_number, line in enumerate(stream, 1):
                    try:
                        obj = json.loads(line)
                        item_id = int(obj['id'].removeprefix('dc-'))
                        matches = item_id in selected and item_id in recomputed and obj == sample(selected[item_id], recomputed[item_id])
                        preview['lines'].append(dict(part=part.name, line=line_number, item_id=item_id, matches_raw_recomputed_sample=matches))
                        if item_id in preview_ids or not matches:
                            preview['errors'].append(f'Preview row {part.name}:{line_number} repeats or differs from recomputed source')
                        preview_ids.add(item_id)
                    except (ValueError, KeyError, TypeError) as exc:
                        preview['errors'].append(f'{part.name}:{line_number}: {exc}')
        expected = pending_keep.intersection(selected)
        preview.update(expected_pending_ids=sorted(expected), actual_ids=sorted(preview_ids),
                       missing_ids=sorted(expected - preview_ids), unexpected_ids=sorted(preview_ids - expected))
        if preview['missing_ids'] or preview['unexpected_ids']:
            preview['errors'].append('Preview set differs from current globally unique pending candidates in input manifests')
        preview['checks_passed'] = not preview['errors']

    for group in manifests.values():
        members = [objects[i] for i in group['item_ids']]
        group.update(summary=summary(members), strategies=strategies(members, preview_ids))
    members = list(objects.values())
    projects = sorted({r['project'] for r in members})
    return dict(
        generated_at=datetime.now(timezone.utc).isoformat(),
        scope='Internal retrospective engineering accounting only. Human review and customer acceptance are not assessed. No quality approval, accepted supply or prospective yield is established.',
        model=str(Path(model_path).resolve()),
        accounting='Business-key registration; whole raw bytes -> clean -> Qwen2.5 full tokenization; exact final bytes only. Size bands use current registered original bytes; historical traffic includes all retained attempts, failed retries included. Overlapping manifests are deduplicated in overall totals.',
        registration_errors=registration_errors, summary=summary(members), manifests=manifests,
        by_project={project: summary([r for r in members if r['project'] == project]) for project in projects},
        by_size={band: summary([r for r in members if r['byte_band'] == band]) for band in BANDS},
        by_project_and_size={project: {band: summary([r for r in members if r['project'] == project and r['byte_band'] == band]) for band in BANDS} for project in projects},
        strategies=strategies(members, preview_ids),
        global_exact_text=dict(scope='All processed final bodies in this environment, including rejected objects; no near-duplicate claim',
                               objects=sum(len(g['item_ids']) for g in equal_groups), unique_bodies=len(equal_groups),
                               equal_groups=duplicate_groups, duplicate_excess=sum(len(g) - 1 for g in duplicate_groups),
                               duplicate_excess_rate=sum(len(g) - 1 for g in duplicate_groups) / sum(len(g['item_ids']) for g in equal_groups) if equal_groups else None,
                               errors=global_errors),
        preview=preview, objects=members,
        checks_passed=not registration_errors and not global_errors and all(r['checks_passed'] for r in members) and (preview is None or preview['checks_passed']))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--manifest', nargs='+', required=True)
    parser.add_argument('--preview', type=Path)
    parser.add_argument('--model', type=Path)
    args = parser.parse_args(argv)
    store = Store()
    try:
        result = audit(store, args.manifest, args.model or store.work / 'models/qwen2.5.json', args.preview)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0 if result['checks_passed'] else 1
    finally:
        store.close()


if __name__ == '__main__':
    sys.exit(main())
