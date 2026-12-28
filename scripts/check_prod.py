"""Check prod settings offline. With --read-only, compare a merged sample across production nodes."""
import argparse
from contextlib import closing
from hashlib import file_digest, sha256
import json
import os
from pathlib import Path
import re
import sys
from tempfile import TemporaryDirectory

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datacollect.objects import production_storage, text_key
from datacollect.selection import checked_rights, rebuild
from datacollect.store import Store, TABLES
from datacollect.text import CounterTokens
from datacollect.repository_licenses import scan_license


def check_tokenizer(path):
    try:
        counter = CounterTokens(path)
        count = counter.count('DataCollect tokenizer deployment check')
        with Path(path).open('rb') as stream:
            digest = file_digest(stream, 'sha256').hexdigest()
        return dict(status='loaded', sha256=digest, probe_tokens=count, ready=count > 0)
    except Exception as exc:
        return dict(status='load_failed', error_type=type(exc).__name__, ready=False)


def check_scancode():
    try:
        fixture = Path(__file__).resolve().parents[1] / 'tests/fixtures/licenses/ISC.txt'
        # An empty private cache forces this deployment's scanner to execute.
        with TemporaryDirectory(prefix='datacollect-scancode-check-') as tmp:
            result = scan_license(fixture.read_bytes(), cache_dir=Path(tmp))
        evaluation = result.get('evaluation') or {}
        ready = (result['status'] == 'allow' and evaluation.get('status') == 'allow'
                 and evaluation.get('selected') == ['ISC'])
        return dict(status=result['status'], expression=result.get('expression'),
                    evaluation={k: evaluation.get(k) for k in ('status', 'normalized', 'selected')},
                    expected_license='ISC', ready=ready)
    except Exception as exc:
        return dict(status='check_failed', error_type=type(exc).__name__, ready=False)


def configuration_issues():
    required = ('DATACOLLECT_DB_HOST', 'DATACOLLECT_DB_NAME', 'DATACOLLECT_DB_USER',
                'DATACOLLECT_WORK_ROOT')
    issues = [name for name in required if not os.getenv(name)]
    try:
        storage = production_storage()
    except ValueError:
        issues.append('DATACOLLECT_OBJECT_STORAGE')
    else:
        if storage == 'oss':
            issues.extend(name for name in (
                'DATACOLLECT_OSS_ENDPOINT', 'DATACOLLECT_OSS_BUCKET', 'DATACOLLECT_OSS_PREFIX',
                'OSS_ACCESS_KEY_ID', 'OSS_ACCESS_KEY_SECRET') if not os.getenv(name))
    if os.getenv('DATACOLLECT_MODE') != 'prod':
        issues.append('DATACOLLECT_MODE')
    if os.getenv('DATACOLLECT_DB_SOCKET'):
        issues.append('DATACOLLECT_DB_SOCKET')
    if os.getenv('DATACOLLECT_DB_HOST', '').lower() in ('localhost', '127.0.0.1', '::1'):
        issues.append('DATACOLLECT_DB_HOST')
    port = os.getenv('DATACOLLECT_DB_PORT', '3306')
    if not port.isdecimal() or not 1 <= int(port) <= 65535:
        issues.append('DATACOLLECT_DB_PORT')
    return issues


def read_sample(store, item=None):
    """Read the same immutable object keys even when a source has open review tasks."""
    if store.mode != 'prod':
        return dict(status='prod_required')
    if store.objects.bucket is None:
        return local_storage_report('local_storage_only')
    store.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ')
    store.query('START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY')
    try:
        tables = store.named_tables()
        if tables != TABLES:
            return dict(status='incomplete_schema' if tables else 'no_visible_tables',
                        table_count=len(tables), oss_sample_read=False)
        if item is None:
            ids = store.query("SELECT c.item_id FROM data_candidate c JOIN data_text t USING(text_id) "
                              "WHERE t.dedup_state='checked' ORDER BY c.item_id LIMIT 1")
            if not ids:
                return dict(status='no_merged_sample', table_count=len(tables), oss_sample_read=False)
            item = ids[0]['item_id']
        rows = store.items([item])
        if not rows or rows[0]['dedup_state'] != 'checked':
            return dict(status='item_missing_or_pending', item_id=item, oss_sample_read=False)
        row = rows[0]
    finally:
        store.conn.rollback()

    raw = store.objects.read(row['raw_location'])
    if len(raw) != row['expected_bytes']:
        return dict(status='raw_length_mismatch', item_id=item)
    rights = checked_rights(store, row)
    body = store.objects.read(row['text_location'])
    digest = sha256(body).digest()
    if (digest != row['text_sha256'] or row['text_location'] != text_key(digest)
            or len(body) != row['text_bytes'] or body.count(b'\n') != row['line_breaks']):
        return dict(status='body_mismatch', item_id=item)
    rebuild(store, row, body=raw, text=body.decode('utf-8'))
    report = dict(item_id=item, text_id=row['text_id'], token_count=row['token_count'],
                  raw_sha256=sha256(raw).hexdigest(), rights_sha256=rights, text_sha256=digest.hex())
    # Bind the comparison to the same database and object namespace without exposing settings.
    scope = [os.environ['DATACOLLECT_DB_HOST'], int(os.getenv('DATACOLLECT_DB_PORT', '3306')),
             store.database, os.environ['DATACOLLECT_OSS_BUCKET'], store.objects.prefix,
             row['url'], row['rights_url'], row['raw_location'], row['rights_location'], report]
    comparison = sha256(json.dumps(scope, sort_keys=True).encode()).hexdigest()
    return dict(report, status='sample_read', table_count=len(tables), comparison_sha256=comparison)


def local_storage_report(status):
    return dict(status=status, connected=False, object_storage='local',
                oss_sample_read=False, cross_node_oss_verified=False,
                note='Local object retention only; this does not verify cross-node OSS access')


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument('--read-only', action='store_true', help='Connect to shared MySQL and read existing OSS objects')
    parser.add_argument('--item', type=int, help='Merged item ID from the first node')
    parser.add_argument('--expect', help='First node comparison_sha256, for the same --item')
    parser.add_argument('--tokenizer', type=Path, help='Load a local tokenizer and report its SHA-256')
    parser.add_argument('--check-scancode', action='store_true',
                        help='Run local ScanCode on a complete ISC fixture (required on collector nodes 2-6; node 1 runs zero-ScanCode)')
    args = parser.parse_args(argv)
    if args.item is not None and (not args.read_only or args.item < 1):
        parser.error('--item requires --read-only and a positive ID')
    if args.expect is not None and (not args.item or not re.fullmatch('[a-f0-9]{64}', args.expect)):
        parser.error('--expect requires --item and the first node comparison_sha256')
    issues = configuration_issues()
    if issues:
        report = dict(status='configuration_required', missing_or_invalid=issues)
    elif production_storage() == 'local':
        report = local_storage_report('local_storage_only' if args.read_only else 'configuration_present')
    elif not args.read_only:
        report = dict(status='configuration_present', connected=False)
    else:
        try:
            with closing(Store()) as store:
                report = read_sample(store, args.item)
        except Exception as exc:
            # SDK and database messages can contain connection details or request URLs.
            report = dict(status='read_failed', error_type=type(exc).__name__)
        if args.expect and report['status'] == 'sample_read':
            report['status'] = 'matched' if report['comparison_sha256'] == args.expect else 'mismatch'
    checks = {}
    if args.tokenizer is not None:
        checks['tokenizer'] = check_tokenizer(args.tokenizer)
    if args.check_scancode:
        checks['scancode'] = check_scancode()
    if checks:
        report.update(runtime_checks=checks, runtime_ready=all(c['ready'] for c in checks.values()))
    print(json.dumps(report, sort_keys=True))
    return int(report['status'] not in ('configuration_present', 'sample_read', 'matched')
               or report.get('runtime_ready') is False)


if __name__ == '__main__':
    raise SystemExit(main())
