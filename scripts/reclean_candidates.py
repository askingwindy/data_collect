"""Reclean explicit, unreviewed counted candidates from retained local originals.

Default mode is database-enforced read only and never publishes body files.
Apply creates a separate body and records an item-level correction transaction;
raw files, old bodies, IDs, attempts and prior reviews are retained.
"""
import argparse
from contextlib import ExitStack
import json
from pathlib import Path
import sys

if __package__ in (None, ''):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datacollect.pipeline import FIELDS, manifest, write_once
from datacollect.store import ROOT, Store
from datacollect.text import CounterTokens, clean, find_pii_candidates, length_status

CHECK = 'retained_original_reclean'
ALLOWED = {'pending_review', 'rejected', 'boundary'}
KEYS = ('channel', 'project', 'kind', 'native_key')


class Conflict(ValueError):
    """A fixed diagnostic without source text or privacy values."""


def key(row):
    return tuple(row[k] for k in KEYS)


def safe_path(path, label):
    path = Path(path)
    if path.is_symlink() or not path.is_file():
        raise Conflict(f'{label} must be a retained regular file')
    return path


def matches(store, row, body):
    scope = " AND sample_group='test'" if row['sample_group'] == 'test' else " AND sample_group<>'test'"
    candidates = store.query('SELECT item_id,text_location FROM data_candidate WHERE text_bytes=%s AND line_breaks=%s '
                             'AND text_location IS NOT NULL AND item_id<>%s' + scope,
                             (len(body), body.count(b'\n'), row['item_id']))
    return [other['item_id'] for other in candidates
            if safe_path(other['text_location'], 'Other final body').read_bytes() == body]


def protected(store, row):
    item_id = row['item_id']
    if row.get('duplicate_of') is not None:
        raise Conflict('Object already depends on a same-body representative')
    checks = [
        ("SELECT review_id FROM data_review WHERE item_id=%s AND check_name='independent_quality' LIMIT 1", 'Object has an independent quality decision'),
        ('SELECT item_id FROM data_selection WHERE item_id=%s LIMIT 1', 'Object has a selection record'),
        ('SELECT item_id FROM output_delivery_sample WHERE item_id=%s LIMIT 1', 'Object has an assigned delivery position'),
        ('SELECT item_id FROM data_candidate WHERE duplicate_of=%s LIMIT 1', 'Another object depends on this representative'),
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
    if not row.get('raw_location') or not row.get('text_location'):
        raise Conflict('Missing retained original or final body')
    raw_path = safe_path(row['raw_location'], 'Original')
    old_path = safe_path(row['text_location'], 'Old final body')
    raw, old = raw_path.read_bytes(), old_path.read_bytes()
    if len(raw) != row['expected_bytes']:
        raise Conflict('Retained original length differs from registration')
    try:
        old_text = old.decode('utf-8')
    except UnicodeError:
        raise Conflict('Old final body is not UTF-8') from None
    before_count = counter.count(old_text)
    if (len(old), old_text.count('\n'), before_count) != (row['text_bytes'], row['line_breaks'], row['token_count']):
        raise Conflict('Old final-body metrics differ from ledger')
    text, note = clean(raw, row.get('primary_language'))
    new = text.encode('utf-8')
    after_count = counter.count(text)
    old_note = json.loads(row.get('processing_note') or '{}')
    stats = dict(item_id=row['item_id'], before_tokens=before_count, after_tokens=after_count,
                 before_bytes=len(old), after_bytes=len(new), before_status=row['status'],
                 after_status=length_status(after_count),
                 before_anonymized_unique_values=old_note.get('anonymized_unique_values', {}),
                 after_anonymized_unique_values=note.get('anonymized_unique_values', {}))
    if old == new:
        previous = store.query("SELECT reason FROM data_review WHERE item_id=%s AND check_name=%s AND result='corrected' ORDER BY review_id DESC LIMIT 1",
                               (row['item_id'], CHECK))
        already = bool(previous and json.loads(previous[0]['reason']).get('new_text_location') == str(old_path.resolve()))
        return dict(result='already_corrected' if already else 'unchanged', **stats), None
    protected(store, row)
    if find_pii_candidates(text):
        raise Conflict('Recognized contact information remains after cleaning')
    if matches(store, row, old):
        raise Conflict('Old body has another same-body object; representative correction needs explicit handling')
    if matches(store, row, new):
        raise Conflict('New body conflicts with another object; representative correction needs explicit handling')
    target = directory / 'text' / f'{row["item_id"]}.txt' if directory else None
    if target:
        if target.resolve() in (raw_path.resolve(), old_path.resolve()):
            raise Conflict('Correction must retain both the original and the old final body')
        if target.exists() and (target.is_symlink() or not target.is_file() or target.read_bytes() != new):
            raise Conflict('Correction destination already contains different data')
    return dict(result='eligible', **stats), dict(raw=raw, old=old, new=new, note=note,
                                                raw_path=raw_path, old_path=old_path, target=target)


def correct_one(store, row, registered, counter, directory, reason):
    # Existing body-group locks also serialize against processing and selection.
    preview, plan = inspect(store, row, registered, counter, directory)
    if plan is None:
        return preview
    groups = sorted({(len(plan['old']), plan['old'].count(b'\n')),
                     (len(plan['new']), plan['new'].count(b'\n'))})
    with ExitStack() as stack:
        for size, lines in groups:
            stack.enter_context(store.group_lock(size, lines, row['sample_group']))
        store.conn.begin()
        try:
            store.query('SELECT item_id FROM data_candidate WHERE item_id=%s FOR UPDATE', (row['item_id'],))
            current = store.items([row['item_id']])[0]
            result, plan = inspect(store, current, registered, counter, directory)
            if plan is None:
                store.conn.rollback()
                return result
            if (len(plan['old']), plan['old'].count(b'\n')) not in groups or (len(plan['new']), plan['new'].count(b'\n')) not in groups:
                raise Conflict('Body changed while acquiring correction locks')
            write_once(plan['target'], plan['new'])
            if (plan['target'].read_bytes() != plan['new']
                    or plan['raw_path'].read_bytes() != plan['raw']
                    or plan['old_path'].read_bytes() != plan['old']):
                raise Conflict('Retained or new body changed during publication')
            # Re-read and recount the published bytes before the DB can reference them.
            if counter.count(plan['target'].read_bytes().decode('utf-8')) != result['after_tokens']:
                raise Conflict('Published final-body count differs')
            evidence = dict(scope='Retained-original correction; no download or independent quality approval',
                            original_location=str(plan['raw_path'].resolve()),
                            old_text_location=str(plan['old_path'].resolve()),
                            new_text_location=str(plan['target'].resolve()), reason=reason,
                            old_reason=current['reason'], old_processing_note=current['processing_note'],
                            **{k: v for k, v in result.items() if k != 'result'})
            store.execute('UPDATE data_candidate SET text_location=%s,text_bytes=%s,line_breaks=%s,token_count=%s,'
                          'status=%s,processing_note=%s,reason=%s WHERE item_id=%s',
                          (str(plan['target'].resolve()), len(plan['new']), plan['new'].count(b'\n'),
                           result['after_tokens'], result['after_status'], json.dumps(plan['note'], ensure_ascii=False),
                           'Recleaned retained original; independent review remains pending', current['item_id']))
            store.event(current['item_id'], CHECK, 'corrected', json.dumps(evidence, ensure_ascii=False))
            if plan['note'].get('semantic_change_review_required'):
                store.event(current['item_id'], 'semantic_change', 'hold',
                            json.dumps({'processing_note': plan['note']}, ensure_ascii=False))
            store.conn.commit()
            return dict(result, result='corrected')
        except BaseException:
            store.conn.rollback()
            # A published but unreferenced complete body is retained for an exact-byte retry.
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
