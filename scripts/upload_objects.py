"""Preview local production objects; after stopping collection, --apply uploads to OSS.

Keep DATACOLLECT_OBJECT_STORAGE=local until this command finishes without errors.
No local objects are removed and no database rows are changed.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
from collections import deque
from hashlib import file_digest
import json
import os
from pathlib import Path
import re
import stat
import sys

from datacollect.objects import Objects, _same_files


NUMBER = r'[1-9][0-9]*'
DIGEST = r'[0-9a-f]{64}'
KEY = re.compile(
    rf'(?:raw/{NUMBER}/{NUMBER}\.bin|rights/{NUMBER}/{NUMBER}\.txt|'
    rf'(?:text|proof)/[0-9a-f]{{2}}/{DIGEST}\.(?:txt|json)|'
    rf'pairs/{NUMBER}-{NUMBER}/{DIGEST}\.json)')
PREFIXES = ('raw', 'rights', 'text', 'proof', 'pairs')
REFERENCES = (
    ('data_candidate', 'item_id', ('raw_location', 'rights_location')),
    ('data_text', 'text_id', ('raw_location', 'rights_location', 'text_location', 'proof_location')),
    ('data_pair_review_task', 'task_id', ('evidence_key',)),
)
PAGE_SIZE = 1000


def valid_key(key):
    if not isinstance(key, str) or not KEY.fullmatch(key):
        return False
    prefix, directory, name = key.split('/')
    if prefix in ('text', 'proof'):
        return (name.startswith(directory) and
                name.endswith('.txt' if prefix == 'text' else '.json'))
    if prefix == 'pairs':
        left, right = map(int, directory.split('-'))
        return left < right
    return True


def local_file(root, key):
    """Only regular files with no symbolic link in their object path."""
    if not valid_key(key):
        raise ValueError('invalid_object_key')
    path = root
    for part in key.split('/'):
        path /= part
        mode = path.lstat().st_mode
        if stat.S_ISLNK(mode):
            raise ValueError('symbolic_link')
    if not stat.S_ISREG(mode):
        raise ValueError('not_regular_file')
    return path


def work_root():
    if os.getenv('DATACOLLECT_MODE') != 'prod':
        raise ValueError('DATACOLLECT_MODE must be prod')
    if os.getenv('DATACOLLECT_OBJECT_STORAGE') != 'local':
        raise ValueError('DATACOLLECT_OBJECT_STORAGE must be local')
    configured = os.getenv('DATACOLLECT_WORK_ROOT', '')
    if not configured or not Path(configured).is_absolute():
        raise ValueError('Set an absolute DATACOLLECT_WORK_ROOT')
    work = Path(configured)
    if work.is_symlink() or not work.is_dir():
        raise ValueError('DATACOLLECT_WORK_ROOT must be a regular directory')
    root = work / 'objects'
    if root.is_symlink() or not root.is_dir():
        raise ValueError('objects must be a regular directory under DATACOLLECT_WORK_ROOT')
    return work


def open_store():
    # Deliberately never call Store.init(): the command reads the existing ledger.
    from datacollect.store import Store
    return Store()


def decoded_digest(local, key):
    with local.materialize_file(key) as path, path.open('rb') as stream:
        return file_digest(stream, 'sha256').hexdigest()


def check_references(store, root, report_error, invalid_keys, expected_digests=None, local=None):
    """Check existing MySQL object references in bounded primary-key pages."""
    count = 0
    complete = True
    local = local if local is not None else Objects(root)
    for table, primary, columns in REFERENCES:
        after = 0
        while True:
            try:
                extra = ',boundary_note' if table == 'data_candidate' else ''
                rows = store.query(
                    f'SELECT {primary},{",".join(columns)}{extra} FROM {table} '
                    f'WHERE {primary}>%s ORDER BY {primary} LIMIT %s', (after, PAGE_SIZE))
            except Exception as exc:
                report_error('database_read', table=table, error=type(exc).__name__)
                complete = False
                break
            if not rows:
                break
            for row in rows:
                boundary = row.get('boundary_note') or {}
                if isinstance(boundary, (str, bytes)):
                    try:
                        boundary = json.loads(boundary)
                    except (ValueError, TypeError):
                        boundary = {}
                if not isinstance(boundary, dict):
                    boundary = {}
                for column in columns:
                    key = row[column]
                    if key is None:
                        continue
                    count += 1
                    try:
                        if isinstance(key, bytes):
                            key = key.decode('utf-8')
                        local_file(root, key)
                        expected = boundary.get(column.replace('_location', '_sha256'))
                        if expected:
                            if expected_digests is None:
                                if decoded_digest(local, key) != expected:
                                    raise ValueError('object_digest_conflict')
                            else:
                                expected_digests.setdefault(key, set()).add(expected)
                    except Exception as exc:
                        if valid_key(key):
                            invalid_keys.add(key)
                        report_error('missing_or_invalid_reference', table=table,
                                     id=row[primary], column=column, error=type(exc).__name__)
            after = rows[-1][primary]
    return count, complete


def upload_one(local, remote, key, path, expected_digests=()):
    """Publish stored bytes once; conflicts compare decoded content without overwrite."""
    with local.materialize_file(key) as source:
        expected = set(expected_digests)
        if key.split('/')[0] in ('text', 'proof', 'pairs'):
            expected.add(path.stem)
        if expected:
            with source.open('rb') as stream:
                if expected != {file_digest(stream, 'sha256').hexdigest()}:
                    raise ValueError('object_digest_conflict')
        if not remote.exists(key):
            try:
                remote.publish_file(key, path)
                return 'uploaded'
            except Exception as exc:
                if getattr(exc, 'status', None) != 409:
                    raise
        with remote.materialize_file(key) as existing:
            if not _same_files(source, existing):
                raise ValueError('object_content_conflict')
    return 'existing'


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument('--apply', action='store_true', help='Read MySQL references and upload to OSS')
    parser.add_argument('--workers', type=int, default=1, help='Concurrent object uploads (1..32; default 1)')
    args = parser.parse_args(argv)
    if not 1 <= args.workers <= 32:
        parser.error('--workers must be from 1 to 32')
    summary = dict(files=0, bytes=0, uploaded=0, existing=0, skipped=0, references=0, errors=0)

    def emit(event, **fields):
        print(json.dumps(dict(event=event, **fields), ensure_ascii=False))

    def report_error(reason, **fields):
        summary['errors'] += 1
        emit('error', reason=reason, **fields)

    try:
        work = work_root()
    except ValueError as exc:
        parser.error(str(exc))
    root = work / 'objects'
    local = Objects(root)
    remote = None
    invalid_keys = set()
    expected_digests = {}
    if args.apply:
        store = None
        ledger_read = False
        try:
            store = open_store()
            summary['references'], ledger_read = check_references(
                store, root, report_error, invalid_keys, expected_digests, local)
        except Exception as exc:
            # Exception text can contain connection details or credential values.
            report_error('database_connect', error=type(exc).__name__)
        finally:
            if store is not None:
                try:
                    store.close()
                except Exception as exc:
                    report_error('database_close', error=type(exc).__name__)
        if not ledger_read:
            emit('summary', apply=True, **summary)
            return 1
        try:
            remote = Objects.configured_oss(work)
        except Exception as exc:
            report_error('oss_configuration', error=type(exc).__name__)

    interrupted = False
    pending = deque()
    executor = ThreadPoolExecutor(max_workers=args.workers) if args.apply and remote is not None else None

    def complete(future, key, size):
        try:
            result = future.result()
            summary[result] += 1
            emit(result, key=key, bytes=size)
        except Exception as exc:
            reason = (str(exc) if isinstance(exc, ValueError) and str(exc) in (
                'object_content_conflict', 'object_digest_conflict', 'symbolic_link',
                'invalid_object_key', 'not_regular_file') else 'object_failed')
            report_error(reason, key=key, error=type(exc).__name__)

    for prefix in PREFIXES:
        if interrupted:
            break
        directory = root / prefix
        if directory.is_symlink():
            summary['skipped'] += 1
            continue
        if not directory.exists():
            continue
        for folder, directories, files in os.walk(
                directory, followlinks=False,
                onerror=lambda exc: report_error('local_scan', error=type(exc).__name__)):
            if interrupted:
                break
            for name in list(directories):
                if (Path(folder) / name).is_symlink() or name.startswith('.'):
                    directories.remove(name)
                    summary['skipped'] += 1
            for name in sorted(files):
                key = (Path(folder) / name).relative_to(root).as_posix()
                if not valid_key(key):
                    summary['skipped'] += 1
                    continue
                try:
                    path = local_file(root, key)
                    size = path.stat().st_size
                    summary['files'] += 1
                    summary['bytes'] += size
                    if not args.apply:
                        emit('preview', key=key, bytes=size)
                    elif remote is not None and key not in invalid_keys:
                        pending.append((executor.submit(upload_one, local, remote, key, path,
                                                        expected_digests.get(key, ())), key, size))
                        # Backpressure bounds decompressed files and queued work
                        # to the requested number, rather than object count.
                        if len(pending) >= args.workers:
                            complete(*pending.popleft())
                except Exception as exc:
                    reason = (str(exc) if isinstance(exc, ValueError) and str(exc) in (
                        'object_content_conflict', 'object_digest_conflict', 'symbolic_link',
                        'invalid_object_key', 'not_regular_file') else 'object_failed')
                    report_error(reason, key=key, error=type(exc).__name__)
                except KeyboardInterrupt:
                    report_error('interrupted', key=key)
                    interrupted = True
                    break
    if executor is not None:
        try:
            while pending:
                complete(*pending.popleft())
        except KeyboardInterrupt:
            report_error('interrupted')
            interrupted = True
        finally:
            executor.shutdown(wait=True, cancel_futures=True)
    emit('summary', apply=args.apply, **summary)
    return 130 if interrupted else int(summary['errors'] > 0)


if __name__ == '__main__':
    sys.exit(main())
