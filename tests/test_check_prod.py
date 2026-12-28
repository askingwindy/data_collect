"""No database or OSS connection. Only test the prod probe with in-memory fixtures."""
from contextlib import redirect_stdout
from hashlib import sha256
import io
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from datacollect.objects import text_key
from datacollect.store import TABLES
from scripts import check_prod
from tests.assembly_fixtures import material, row_for
from datacollect.assembly import build


class ProdProbeTests(unittest.TestCase):
    def setUp(self):
        work = self.enterContext(TemporaryDirectory())
        self.enterContext(patch.dict(os.environ, dict(
            DATACOLLECT_MODE='prod', DATACOLLECT_DB_HOST='rds.example.invalid',
            DATACOLLECT_DB_USER='private-user', DATACOLLECT_DB_NAME='private-db',
            DATACOLLECT_DB_PASSWORD='private-password', DATACOLLECT_WORK_ROOT=work,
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

    def test_optional_tokenizer_loads_real_file_and_reports_same_digest(self):
        from tokenizers import Tokenizer, models
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / 'tokenizer.json'
            Tokenizer(models.WordLevel({'[UNK]': 0}, unk_token='[UNK]')).save(str(path))
            report = self.run_cli('--tokenizer', str(path))
            probe = report['runtime_checks']['tokenizer']
            self.assertEqual(probe['status'], 'loaded')
            self.assertEqual(probe['sha256'], sha256(path.read_bytes()).hexdigest())
            self.assertTrue(probe['probe_tokens'] > 0 and probe['ready'] and report['runtime_ready'])
            self.connect.assert_not_called()
            report = self.run_cli('--read-only', '--tokenizer', str(path))
            self.assertEqual(report['status'], 'sample_read')
            self.assertTrue(report['runtime_ready'])
            path.write_text('invalid tokenizer')
            report = self.run_cli('--tokenizer', str(path), result=1)
            self.assertFalse(report['runtime_ready'])
            self.assertEqual(report['runtime_checks']['tokenizer']['status'], 'load_failed')
            report = self.run_cli('--tokenizer', str(path.parent / 'missing.json'), result=1)
            self.assertFalse(report['runtime_ready'])

    def test_optional_scanner_runs_known_grant_with_fresh_cache_and_never_hides_failure(self):
        expected = (Path(__file__).parent / 'fixtures/licenses/ISC.txt').read_bytes()
        def scanner(body, *, cache_dir):
            self.assertEqual(body, expected)
            self.assertTrue(cache_dir.is_dir())
            self.assertEqual(list(cache_dir.iterdir()), [])
            return dict(status='allow', expression='ISC',
                        evaluation=dict(status='allow', normalized='ISC', selected=['ISC']))
        with patch.object(check_prod, 'scan_license', side_effect=scanner) as scan:
            report = self.run_cli('--check-scancode')
            self.assertTrue(report['runtime_ready'])
            self.assertEqual(report['runtime_checks']['scancode']['expression'], 'ISC')
            self.assertEqual(scan.call_count, 1)
        self.connect.assert_not_called()
        for status in ('unavailable', 'error', 'defer', 'block'):
            with patch.object(check_prod, 'scan_license', return_value=dict(status=status, expression=None)):
                report = self.run_cli('--check-scancode', result=1)
                self.assertFalse(report['runtime_ready'])
                self.assertEqual(report['runtime_checks']['scancode']['status'], status)
        with patch.object(check_prod, 'scan_license', return_value=dict(
                status='allow', expression='MIT', evaluation=dict(status='allow', selected=['MIT']))):
            self.assertFalse(self.run_cli('--check-scancode', result=1)['runtime_ready'])
        with patch.object(check_prod, 'scan_license', side_effect=OSError('private-secret in error')):
            self.assertEqual(self.run_cli('--check-scancode', result=1)['runtime_checks']['scancode'],
                             dict(status='check_failed', error_type='OSError', ready=False))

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
