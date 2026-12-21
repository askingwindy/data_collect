"""No database or OSS connection. Only test the prod probe with in-memory fixtures."""
from contextlib import redirect_stdout
from hashlib import sha256
import io
import json
import os
import unittest
from unittest.mock import patch

from datacollect.objects import text_key
from datacollect.store import TABLES
from scripts import check_prod
from tests.assembly_fixtures import material, row_for
from datacollect.assembly import build


class ProdProbeTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.dict(os.environ, dict(
            DATACOLLECT_MODE='prod', DATACOLLECT_DB_HOST='rds.example.invalid',
            DATACOLLECT_DB_USER='private-user', DATACOLLECT_DB_NAME='private-db',
            DATACOLLECT_DB_PASSWORD='private-password', DATACOLLECT_WORK_ROOT='/unused',
            DATACOLLECT_OSS_ENDPOINT='https://oss.example.invalid', DATACOLLECT_OSS_BUCKET='private-bucket',
            DATACOLLECT_OSS_PREFIX='corpus', OSS_ACCESS_KEY_ID='private-id', OSS_ACCESS_KEY_SECRET='private-secret',
        ), clear=True))
        self.connect = self.enterContext(patch.object(check_prod, 'Store'))
        self.store = self.connect.return_value
        self.store.mode = 'prod'
        self.store.database = 'private-db'
        self.store.objects.prefix = 'corpus/'
        self.store.named_tables.return_value = TABLES
        self.store.query.side_effect = self.query
        data = material()
        source = row_for(data)
        raw, rights = json.dumps(data).encode(), b'ABCD'
        clean_text, note = build(source, raw)
        clean = clean_text.encode()
        url = f"https://github.com/{data['project']}/blob/{data['sha']}/LICENSE"
        proof = dict(rights_location='rights/17/9.txt', rights_bytes=len(rights), rights_url=url,
                     rights_sha256=sha256(rights).hexdigest(), raw_sha256=sha256(raw).hexdigest(),
                     received_bytes=len(raw), sha=data['sha'], license_path='LICENSE',
                     kind='repo', project=data['project'], native_key=source['native_key'],
                     url=source['url'], expected_bytes=len(raw))
        digest = sha256(clean).digest()
        self.files = {'raw/17/9.bin': raw, 'rights/17/9.txt': rights, text_key(digest): clean}
        self.store.objects.read.side_effect = self.files.__getitem__
        self.row = dict(item_id=17, text_id=11, **source, rights_url=url,
                        raw_location='raw/17/9.bin', rights_location='rights/17/9.txt',
                        boundary_note=json.dumps(proof), processing_note=json.dumps(note),
                        dedup_state='checked', text_location=text_key(digest), text_sha256=digest,
                        text_bytes=len(clean), expected_bytes=len(raw), line_breaks=clean.count(b'\n'), token_count=33000,
                        **{k: note[k] for k in ('primary_language', 'domain', 'type', 'author', 'public_date')})
        self.store.items.return_value = [self.row]

    def query(self, sql):
        if sql.startswith('SELECT'):
            return [{'item_id': 17}]
        self.assertIn(sql, ['SET TRANSACTION ISOLATION LEVEL REPEATABLE READ',
                            'START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY'])

    def run_cli(self, *args, result=0):
        with redirect_stdout(io.StringIO()) as stream:
            code = check_prod.main(args)
        self.assertEqual(code, result, stream.getvalue())
        self.assertNotIn('private-', stream.getvalue())
        self.store.execute.assert_not_called()
        self.store.init.assert_not_called()
        self.store.objects.put.assert_not_called()
        return json.loads(stream.getvalue())

    def test_default_offline_and_missing_configuration(self):
        self.assertEqual(self.run_cli()['status'], 'configuration_present')
        with patch.dict(os.environ, {}, clear=True):
            report = self.run_cli('--read-only', result=1)
            self.assertIn('DATACOLLECT_DB_HOST', report['missing_or_invalid'])
            self.assertIn('OSS_ACCESS_KEY_SECRET', report['missing_or_invalid'])
        with patch.dict(os.environ, DATACOLLECT_MODE='dev', DATACOLLECT_DB_SOCKET='/unused'):
            self.assertEqual(self.run_cli('--read-only', result=1)['status'], 'configuration_required')
        self.connect.assert_not_called()

    def test_empty_and_partial_schemas_never_initialize_or_report_sample_success(self):
        for tables, expected in ((set(), 'no_visible_tables'), ({'data_text'}, 'incomplete_schema'),
                                 (TABLES, 'no_merged_sample')):
            self.store.named_tables.return_value = tables
            self.store.query.side_effect = lambda sql: []
            self.assertEqual(self.run_cli('--read-only', result=1)['status'], expected)
        self.store.objects.read.assert_not_called()
        self.assertEqual(self.store.conn.rollback.call_count, 3)

    def test_same_item_and_same_length_rights_change(self):
        first = self.run_cli('--read-only')
        self.assertEqual(first['item_id'], 17)
        self.assertEqual(first['raw_sha256'], sha256(self.files['raw/17/9.bin']).hexdigest())
        args = ('--read-only', '--item', '17', '--expect', first['comparison_sha256'])
        self.assertEqual(self.run_cli(*args)['status'], 'matched')
        self.store.items.assert_called_with([17])
        self.files['rights/17/9.txt'] = b'WXYZ'
        self.assertEqual(self.run_cli(*args, result=1)['status'], 'read_failed')

    def test_pending_and_changed_text(self):
        self.row['dedup_state'] = 'pending'
        self.assertEqual(self.run_cli('--read-only', '--item', '17', result=1)['status'], 'item_missing_or_pending')
        self.store.objects.read.assert_not_called()
        self.row['dedup_state'] = 'checked'
        self.files[self.row['text_location']] = b'x = 2\n'
        self.assertEqual(self.run_cli('--read-only', result=1)['status'], 'body_mismatch')

    def test_connection_error_is_redacted(self):
        self.connect.side_effect = OSError('private-password in error')
        self.assertEqual(self.run_cli('--read-only', result=1), dict(status='read_failed', error_type='OSError'))
