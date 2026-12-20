"""Reclean explicit, unreviewed counted candidates from retained local originals.

Default mode is database-enforced read only and never publishes body files.
Apply creates a separate body and records an item-level correction transaction;
raw files, old bodies, IDs, attempts and prior reviews are retained.
"""
import argparse
from contextlib import nullcontext
import json
from pathlib import Path
import sys

if __package__ in (None, ''):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datacollect.pipeline import FIELDS, manifest, prepare
from datacollect.store import ROOT, Store
from datacollect.text import CounterTokens, clean, find_pii_candidates, length_status

CHECK = 'retained_original_reclean'
ALLOWED = {'pending_review', 'rejected', 'boundary'}
KEYS = ('channel', 'project', 'kind', 'native_key')


class Conflict(ValueError):
    """A fixed diagnostic without source text or privacy values."""


def key(row):
    return tuple(row[k] for k in KEYS)


def protected(store, row):
    item_id = row['item_id']
    checks = [
        ("SELECT review_id FROM data_review WHERE item_id=%s AND check_name IN ('independent_quality','machine_quality') LIMIT 1", 'Object has an independent quality decision'),
        ('SELECT item_id FROM data_selection WHERE item_id=%s LIMIT 1', 'Object has a selection record'),
        ('SELECT item_id FROM output_delivery_sample WHERE item_id=%s LIMIT 1', 'Object has an assigned delivery position'),
        ("SELECT attempt_id FROM data_collection_attempt WHERE item_id=%s AND outcome='working' LIMIT 1", 'Object has an active processing attempt'),
    ]
    for sql, reason in checks:
        if store.query(sql, (item_id,)):
            raise Conflict(reason)


def inspect(store, row, registered, counter, directory):
    if any((int(registered[f]) if f == 'expected_bytes' else registered[f]) != row[f] for f in FIELDS):
        raise Conflict('Manifest differs from current original registration')
    if row['status'] not in ALLOWED or row['token_count'] is None:
        raise Conflict('Only completed pending_review/rejected/boundary objects are supported')
    if not row.get('raw_location') or not row.get('rights_location'):
        raise Conflict('Missing retained original or rights')
    raw = store.objects.read(row['raw_location'])
    rights = store.objects.read(row['rights_location'])
    if len(raw) != row['expected_bytes']:
        raise Conflict('Retained original length differs from registration')
    old_key = row['text_location']
    old = store.objects.read(old_key) if old_key else None
    if old is not None and (len(old), old.count(b'\n'), counter.count(old.decode())) != (
            row['text_bytes'], row['line_breaks'], row['token_count']):
        raise Conflict('Old final-body metrics differ from ledger')
    text, note = clean(raw, row.get('primary_language'))
    new = text.encode()
    status, reason, plan, processing = prepare(store, row, text, rights, counter)
    note.update(processing)
    metrics = plan or note['screened_out']
    stats = dict(item_id=row['item_id'], before_tokens=row['token_count'], after_tokens=metrics['token_count'],
                 before_bytes=row['text_bytes'], after_bytes=len(new), before_status=row['status'], after_status=status,
                 before_anonymized_unique_values=json.loads(row.get('processing_note') or '{}').get('anonymized_unique_values', {}),
                 after_anonymized_unique_values=note.get('anonymized_unique_values', {}))
    if old == new or (old is None and not plan and row['status']==status and row['token_count']==metrics['token_count']
                      and row['text_bytes']==len(new) and row['line_breaks']==text.count('\n')):
        previous = store.query("SELECT reason FROM data_review WHERE item_id=%s AND check_name=%s AND result='corrected' ORDER BY review_id DESC LIMIT 1",
                               (row['item_id'], CHECK))
        already = bool(previous and json.loads(previous[0]['reason']).get('new_text_location') == old_key)
        return dict(result='already_corrected' if already else 'unchanged', **stats), None
    protected(store, row)
    if find_pii_candidates(text):
        raise Conflict('Recognized contact information remains after cleaning')
    return dict(result='eligible', **stats), dict(raw=raw, old=old, new=new, note=note,
                                                plan=plan, reason=reason)


def correct_one(store, row, registered, counter, directory, reason):
    result, change = inspect(store, row, registered, counter, directory)
    if change is None:
        return result
    plan = change['plan']
    target = plan['text_location'] if plan else None
    if target:
        store.objects.put(target, change['new'])
    if (store.objects.read(row['raw_location']) != change['raw'] or
            (row['text_location'] and store.objects.read(row['text_location']) != change['old'])):
        raise Conflict('Retained object changed during publication')
    with store.group_lock(row['text_id']) if row['text_id'] else nullcontext():
        store.conn.begin()
        try:
            store.query('SELECT item_id FROM data_candidate WHERE item_id=%s FOR UPDATE', (row['item_id'],))
            current = store.items([row['item_id']])[0]
            if any(current[k] != row[k] for k in ('text_id','status','attempts','processing_note','raw_location','rights_location')):
                raise Conflict('Source changed during reclean')
            protected(store, current)
            text_id = store.bind_text(plan)
            evidence = dict(original_location=row['raw_location'], old_text_location=row['text_location'],
                            old_text_id=row['text_id'], new_text_id=text_id, new_text_location=target, reason=reason,
                            old_reason=row['reason'], old_processing_note=row['processing_note'],
                            **{k: v for k, v in result.items() if k != 'result'})
            store.execute('UPDATE data_candidate SET text_id=%s,status=%s,processing_note=%s,reason=%s WHERE item_id=%s',
                          (text_id, result['after_status'], json.dumps(change['note']), change['reason'], row['item_id']))
            store.event(row['item_id'], CHECK, 'corrected', json.dumps(evidence, ensure_ascii=False))
            if change['note'].get('semantic_change_review_required'):
                store.event(row['item_id'], 'semantic_change', 'hold',
                            json.dumps({'processing_note': change['note']}, ensure_ascii=False))
            store.conn.commit()
            return dict(result, result='corrected')
        except BaseException:
            store.conn.rollback()
            raise


def reclean(store, input_path, counter, directory=None, apply=False, reason=None):
    rows = manifest(input_path)
    if len({key(r) for r in rows}) != len(rows):
        raise Conflict('Manifest repeats a business object')
    if apply and (directory is None or not reason or not reason.strip()):
        raise Conflict('--apply requires --directory and a nonempty --reason')
    directory = Path(directory).resolve() if directory else None
    if directory and not directory.is_relative_to((ROOT / 'work' / 'validation').resolve()):
        raise Conflict('Correction directory must be below project work/validation')
    if not apply:
        store.query('START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY')
    try:
        ledger = {key(r): r for r in store.items()}
        output = []
        for registered in rows:
            row = ledger.get(key(registered))
            if row is None:
                output.append(dict(result='not_registered'))
                continue
            try:
                result = (correct_one(store, row, registered, counter, directory, reason) if apply else
                          inspect(store, row, registered, counter, directory)[0])
            except Conflict as exc:
                result = dict(item_id=row['item_id'], result='conflict', reason=str(exc))
            except Exception as exc:
                # Exception messages from decoders/files can contain original private text.
                result = dict(item_id=row['item_id'], result='error', reason=type(exc).__name__)
            output.append(result)
        return dict(mode='apply' if apply else 'dry-run', objects=output,
                    changed_ids=[r['item_id'] for r in output if r['result'] in ('eligible', 'corrected')],
                    corrected=sum(r['result'] == 'corrected' for r in output),
                    conflicts=sum(r['result'] in ('conflict', 'error', 'not_registered') for r in output),
                    downloaded_requests=0)
    finally:
        if not apply:
            store.conn.rollback()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--manifest', required=True, type=Path)
    parser.add_argument('--tokenizer', type=Path, default=ROOT / 'work/models/qwen2.5.json')
    parser.add_argument('--directory', type=Path)
    parser.add_argument('--apply', action='store_true')
    parser.add_argument('--reason')
    args = parser.parse_args(argv)
    store = Store()
    try:
        report = reclean(store, args.manifest, CounterTokens(args.tokenizer), args.directory, args.apply, args.reason)
        print(json.dumps(report, ensure_ascii=False, indent=2))
        return int(bool(report['conflicts']))
    finally:
        store.close()


if __name__ == '__main__':
    sys.exit(main())
