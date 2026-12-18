"""Reconcile an observed GitHub size change against retained bytes, never retry it.

Default mode only reads files and the database. --apply publishes a new manifest
and records the correction; interrupted publication can be retried with the same
original manifest, selection, archive and output path.
"""
import argparse
import csv
import io
import json
import os
import re
import sys
import tarfile
import tempfile
from pathlib import Path, PurePosixPath

if __package__ in (None, ''):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datacollect.pipeline import FIELDS, manifest
from datacollect.store import Store

CHECK = 'origin_size_reconcile'
SIZE_FAILURE = re.compile(r'ValueError: Incomplete/changed original: received (\d+), expected (\d+)')


def archive_members(archive, project):
    """Index one GitHub project archive without extracting or executing anything."""
    result = {}
    roots = set()
    for member in archive.getmembers():
        path = PurePosixPath(member.name)
        if path.is_absolute() or '..' in path.parts or not path.parts:
            raise ValueError('Archive contains an invalid original path')
        roots.add(path.parts[0])
        if len(path.parts) > 1:
            native = '/'.join(path.parts[1:])
            result.setdefault(native, []).append(member)
    if len(roots) != 1 or not next(iter(roots)).startswith(project.split('/')[1] + '-'):
        raise ValueError('Archive must contain one root for the explicit GitHub project')
    return result


def compare_original(archive, member, partial):
    if not member.isfile() or partial.is_symlink() or not partial.is_file():
        raise ValueError('Original and retained partial must be regular files')
    before = partial.stat()
    size = 0
    with archive.extractfile(member) as original, partial.open('rb') as received:
        while True:
            left, right = original.read(65536), received.read(65536)
            if left != right:
                raise ValueError('Retained partial differs from complete archive original')
            if not left:
                break
            size += len(left)
    after = partial.stat()
    if (before.st_size, before.st_mtime_ns, before.st_ino) != (after.st_size, after.st_mtime_ns, after.st_ino):
        raise ValueError('Retained partial changed during comparison')
    if size != member.size or size != after.st_size or size <= 0:
        raise ValueError('Archive or retained original size is inconsistent')
    return size


def inspect_item(store, item_id, rows, project, archive, members, archive_path, lock=False):
    if lock:
        store.query('SELECT item_id FROM data_candidate WHERE item_id=%s FOR UPDATE', (item_id,))
    found = store.items([item_id])
    if not found:
        raise ValueError('Unknown object')
    item = found[0]
    if item['channel'] != 'GitHub' or item['project'] != project or item['kind'] != 'code':
        raise ValueError('Object does not belong to the explicit GitHub project')
    matching = [r for r in rows if all(r[k] == item[k] for k in ('channel', 'project', 'kind', 'native_key'))]
    if len(matching) != 1:
        raise ValueError('Object must occur exactly once in input manifest')
    registered = matching[0]
    for field in FIELDS:
        if field != 'expected_bytes' and registered[field] != item[field]:
            raise ValueError(f'Manifest disagrees with registered {field}')
    if item['status'] != 'failed':
        raise ValueError('Only failed objects can be reconciled')
    if any(item.get(k) is not None for k in ('raw_location', 'text_location', 'text_bytes', 'token_count', 'duplicate_of')):
        raise ValueError('Object already has completed processing evidence')
    if (store.work / 'raw' / f'{item_id}.txt').exists() or (store.work / 'text' / f'{item_id}.txt').exists():
        raise ValueError('Object already has a completed original or body file')
    attempts = store.query('SELECT * FROM data_collection_attempt WHERE item_id=%s ORDER BY attempt_id', (item_id,))
    if not attempts or len(attempts) != item['attempts']:
        raise ValueError('Attempt history is incomplete')
    if any(a['outcome'] not in ('failed', 'interrupted') for a in attempts):
        raise ValueError('Object has completed or active attempts')
    latest = attempts[-1]
    failure = SIZE_FAILURE.fullmatch(latest['reason'] or '')
    if latest['outcome'] != 'failed' or latest['ended_at'] is None or not failure or latest['reason'] != item['reason']:
        raise ValueError('Latest failure is not the expected original size change')
    received, old = map(int, failure.groups())
    if int(registered['expected_bytes']) != old or received == old:
        raise ValueError('Input size does not match the original failed registration')
    candidates = members.get(item['native_key'], [])
    if len(candidates) != 1:
        raise ValueError('Archive path is missing or ambiguous')
    partial = store.work / 'raw' / f'{item_id}.{latest["attempt_id"]}.partial'
    size = compare_original(archive, candidates[0], partial)
    if received != size or latest['bytes_in'] != size:
        raise ValueError('Received size and attempt evidence do not match the full original')
    evidence = dict(project=project, native_key=item['native_key'], attempt_id=latest['attempt_id'],
                    before_bytes=old, after_bytes=size, archive=str(archive_path.resolve()),
                    archive_member=candidates[0].name, retained_partial=str(partial.resolve()),
                    basis='Complete archive original directly equals retained partial byte for byte; no extraction or execution')
    previous = store.query('SELECT reason FROM data_review WHERE item_id=%s AND check_name=%s ORDER BY review_id DESC',
                           (item_id, CHECK))
    already = bool(previous and json.loads(previous[0]['reason']) == evidence)
    if item['expected_bytes'] != old and not (item['expected_bytes'] == size and already):
        raise ValueError('Current size differs from initial registration without matching correction evidence')
    if item['expected_bytes'] == old and already:
        raise ValueError('Correction review disagrees with current registered size')
    return registered, evidence, already


def encode_manifest(rows, changes):
    stream = io.StringIO(newline='')
    writer = csv.DictWriter(stream, fieldnames=FIELDS, lineterminator='\n')
    writer.writeheader()
    for row in rows:
        updated = dict(row)
        key = tuple(row[k] for k in ('channel', 'project', 'kind', 'native_key'))
        if key in changes:
            updated['expected_bytes'] = str(changes[key])
        writer.writerow(updated)
    return stream.getvalue().encode('utf-8')


def reconcile(store, input_path, project, archive_path, ids, output_path=None, apply=False):
    input_path, archive_path = Path(input_path), Path(archive_path)
    if not re.fullmatch(r'[^/]+/[^/]+', project):
        raise ValueError('Use an explicit GitHub owner/project')
    ids = sorted(set(ids))
    if not ids or any(i <= 0 for i in ids):
        raise ValueError('Select positive original object IDs explicitly')
    if apply and output_path is None:
        raise ValueError('--apply requires a new --output manifest path')
    output_path = Path(output_path) if output_path else None
    if output_path and output_path.resolve() == input_path.resolve():
        raise ValueError('Output must not overwrite the original manifest')
    rows = manifest(input_path)
    report, changes, approved = [], {}, []
    temporary = None
    with tarfile.open(archive_path, 'r:gz') as archive:
        members = archive_members(archive, project)
        if apply:
            store.conn.begin()
        try:
            for item_id in ids:
                try:
                    row, evidence, already = inspect_item(store, item_id, rows, project, archive,
                                                         members, archive_path, lock=apply)
                except (ValueError, OSError) as exc:
                    report.append(dict(item_id=item_id, result='ineligible', reason=str(exc)))
                    continue
                key = tuple(row[k] for k in ('channel', 'project', 'kind', 'native_key'))
                changes[key] = evidence['after_bytes']
                approved.append((item_id, evidence, already))
                report.append(dict(item_id=item_id, result='already_reconciled' if already else 'eligible', **evidence))
            if not apply:
                return dict(mode='dry-run', objects=report, eligible=len(approved), output=str(output_path) if output_path else None)
            if not approved:
                store.conn.rollback()
                return dict(mode='apply', objects=report, applied=0, output=None)
            data = encode_manifest(rows, changes)
            # Prepare and flush before committing. Never replace a different existing CSV.
            if output_path.exists() and output_path.read_bytes() != data:
                raise ValueError('Output manifest already exists with different contents')
            output_path.parent.mkdir(parents=True, exist_ok=True)
            with tempfile.NamedTemporaryFile(dir=output_path.parent, prefix='.reconcile-', delete=False) as stream:
                temporary = Path(stream.name)
                stream.write(data)
                stream.flush()
                os.fsync(stream.fileno())
            for item_id, evidence, already in approved:
                if not already:
                    store.execute('UPDATE data_candidate SET expected_bytes=%s WHERE item_id=%s', (evidence['after_bytes'], item_id))
                    store.event(item_id, CHECK, 'corrected', json.dumps(evidence, ensure_ascii=False, sort_keys=True))
            store.conn.commit()
        except BaseException:
            if apply:
                store.conn.rollback()
            if temporary:
                temporary.unlink(missing_ok=True)
            raise
    try:
        try:
            os.link(temporary, output_path)
        except FileExistsError:
            if output_path.read_bytes() != data:
                raise ValueError('Output publication conflict; database committed, rerun with a fresh output path')
    except OSError as exc:
        raise OSError('Database correction committed but CSV publication failed; rerun the same command to publish from retained review') from exc
    finally:
        temporary.unlink(missing_ok=True)
    return dict(mode='apply', objects=report, applied=sum(not a for _, _, a in approved), output=str(output_path))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--manifest', required=True)
    parser.add_argument('--project', required=True)
    parser.add_argument('--archive', required=True)
    parser.add_argument('--ids', type=int, nargs='+', required=True)
    parser.add_argument('--output')
    parser.add_argument('--apply', action='store_true')
    args = parser.parse_args(argv)
    store = Store()
    try:
        result = reconcile(store, args.manifest, args.project, args.archive, args.ids, args.output, args.apply)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 1 if any(r['result'] == 'ineligible' for r in result['objects']) else 0
    finally:
        store.close()


if __name__ == '__main__':
    sys.exit(main())
