"""Check prod settings offline. With --read-only, compare a merged sample across ECS nodes."""
import argparse
from contextlib import closing
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import sys

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datacollect.objects import text_key
from datacollect.selection import checked_rights
from datacollect.store import Store, TABLES
from datacollect.text import clean


def configuration_issues():
    required = ('DATACOLLECT_DB_HOST', 'DATACOLLECT_DB_NAME', 'DATACOLLECT_DB_USER',
                'DATACOLLECT_WORK_ROOT', 'DATACOLLECT_OSS_ENDPOINT', 'DATACOLLECT_OSS_BUCKET',
                'DATACOLLECT_OSS_PREFIX', 'OSS_ACCESS_KEY_ID', 'OSS_ACCESS_KEY_SECRET')
    issues = [name for name in required if not os.getenv(name)]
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
    if store.mode != 'prod' or store.objects.bucket is None:
        return dict(status='prod_required')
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
            or len(body) != row['text_bytes'] or body.count(b'\n') != row['line_breaks']
            or clean(raw, row['primary_language'])[0].encode() != body):
        return dict(status='body_mismatch', item_id=item)
    report = dict(item_id=item, text_id=row['text_id'], token_count=row['token_count'],
                  raw_sha256=sha256(raw).hexdigest(), rights_sha256=rights, text_sha256=digest.hex())
    # Bind the comparison to the same database and object namespace without exposing settings.
    scope = [os.environ['DATACOLLECT_DB_HOST'], int(os.getenv('DATACOLLECT_DB_PORT', '3306')),
             store.database, os.environ['DATACOLLECT_OSS_BUCKET'], store.objects.prefix,
             row['url'], row['rights_url'], row['raw_location'], row['rights_location'], report]
    comparison = sha256(json.dumps(scope, sort_keys=True).encode()).hexdigest()
    return dict(report, status='sample_read', table_count=len(tables), comparison_sha256=comparison)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument('--read-only', action='store_true', help='Connect to existing RDS and read existing OSS objects')
    parser.add_argument('--item', type=int, help='Merged item ID from the first node')
    parser.add_argument('--expect', help='First node comparison_sha256, for the same --item')
    args = parser.parse_args(argv)
    if args.item is not None and (not args.read_only or args.item < 1):
        parser.error('--item requires --read-only and a positive ID')
    if args.expect is not None and (not args.item or not re.fullmatch('[a-f0-9]{64}', args.expect)):
        parser.error('--expect requires --item and the first node comparison_sha256')
    issues = configuration_issues()
    if issues:
        report = dict(status='configuration_required', missing_or_invalid=issues)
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
    print(json.dumps(report, sort_keys=True))
    return int(report['status'] not in ('configuration_present', 'sample_read', 'matched'))


if __name__ == '__main__':
    raise SystemExit(main())
