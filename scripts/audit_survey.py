"""Read-only internal survey accounting; stdout is JSON, never an acceptance report."""
import argparse
import json
import sys
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path

if __package__ in (None, ''):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datacollect.pipeline import FIELDS, manifest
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
    # fetch() publishes the complete original *before* clean(). Only the explicit
    # post-download failure is evidence here. A full-length HTTP failure isn't.
    if boundary.get('retrieval') != 'reuse saved full original; no network request':
        return []
    return [a['attempt_id'] for a in received
            if a['outcome'] == 'failed' and a.get('clean_failed_after_fetch')
            and any(b['attempt_id'] > a['attempt_id'] and b['requests'] == 0 and b['bytes_in'] == 0
                    for b in completed)]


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
        attempts = store.query('SELECT attempt_id,item_id,outcome,requests,bytes_in,'
                               'reason=%s AS clean_failed_after_fetch FROM data_collection_attempt ORDER BY attempt_id',
                               ('ValueError: Empty, binary or replacement-character text',))
        corrections = store.query("SELECT item_id,reason FROM data_review WHERE check_name='origin_size_reconcile' AND result='corrected' ORDER BY review_id")
    finally:
        store.conn.rollback()
    counter = CounterTokens(model_path)
    ledger = {key(r): r for r in all_items}
    attempts_by_id = defaultdict(list)
    corrections_by_id = defaultdict(list)
    for attempt in attempts:
        attempts_by_id[attempt['item_id']].append(attempt)
    for correction in corrections:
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
            if differences:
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
            if Path(row['raw_location']).resolve() != (store.work / 'raw' / f'{item_id}.txt').resolve():
                result['errors'].append('Original location does not belong to this object ID')
            boundary = json.loads(row['boundary_note'] or '{}')
            if any(boundary.get(field) != row[field] for field in ('url', 'native_key', 'expected_bytes')):
                result['errors'].append('Original retrieval boundary evidence differs from registration')
            raw = Path(row['raw_location']).read_bytes()
            result['raw_bytes'] = len(raw)
            result['raw_verified'] = len(raw) == row['expected_bytes']
            if not result['raw_verified']:
                result['errors'].append('Complete original bytes differ from registered size')
            completed = [a for a in history if a['outcome'] in ('pending_review', 'rejected', 'boundary', 'duplicate')]
            received = [a for a in history if a['requests'] > 0 and a['bytes_in'] == len(raw)]
            direct = [a['attempt_id'] for a in received if a in completed]
            clean_reuses = prior_clean_failures(boundary, received, completed)
            reused = []
            for note in corrections_by_id[item_id]:
                evidence = json.loads(note)
                attempt_id = evidence.get('attempt_id')
                partial = store.work / 'raw' / f'{item_id}.{attempt_id}.partial'
                if (evidence.get('project') == row['project'] and evidence.get('native_key') == row['native_key']
                        and evidence.get('after_bytes') == len(raw) and any(a['attempt_id'] == attempt_id for a in received)
                        and evidence.get('retained_partial') == str(partial.resolve()) and partial.read_bytes() == raw):
                    reused.append(attempt_id)
            result['retrieval_evidence'] = dict(full_received_attempt_ids=[a['attempt_id'] for a in received],
                                                completed_attempt_ids=[a['attempt_id'] for a in completed],
                                                direct_completed_download_attempt_ids=direct,
                                                prior_clean_failure_attempt_ids=clean_reuses,
                                                corrected_prior_partial_equal_raw_attempt_ids=reused)
            if not completed or not (direct or reused or clean_reuses):
                result['errors'].append('No completed download or supported reuse of a retained original')
            text, _ = clean(raw)
            count = counter.count(text)
            recomputed[item_id] = text
            result.update(recomputed_tokens=count, token_band=token_band(count),
                          token_count_matches=count == row['token_count'],
                          cleaned_bytes=len(text.encode('utf-8')), cleaned_line_breaks=text.count('\n'))
            if not result['token_count_matches']:
                result['errors'].append('Raw-recomputed Token count differs from ledger')
            if not row['text_location'] or Path(row['text_location']).read_bytes() != text.encode('utf-8'):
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
        if row['sample_group'] == 'test' or not row['text_location']:
            continue
        try:
            body = Path(row['text_location']).read_bytes()
        except OSError as exc:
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
        global_exact_text=dict(scope='All stored non-test final bodies, including rejected objects; no near-duplicate claim',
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
