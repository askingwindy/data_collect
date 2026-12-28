"""Offline upload rehearsal: bounded reads, immutable keys, resume and ledger gaps."""
from contextlib import contextmanager, redirect_stdout
import gzip
from hashlib import sha256
import io
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from datacollect.objects import Objects, STREAM_BYTES, content_md5
from scripts import upload_objects as upload


class FakeBucket:
    def __init__(self):
        self.data = {}
        self.uploads = []
        self.failures = {}
        self.race = {}

    def object_exists(self, key):
        return key in self.data

    def put_object(self, key, stream, headers):
        self.uploads.append(key)
        if key in self.failures:
            raise self.failures.pop(key)
        if key in self.race:
            self.data[key] = self.race.pop(key)
        if key in self.data:
            error = RuntimeError('already exists')
            error.status = 409
            raise error
        data = b''.join(iter(lambda: stream.read(STREAM_BYTES), b''))
        assert headers['x-oss-forbid-overwrite'] == 'true'
        assert headers['Content-MD5'] == content_md5(data)
        self.data[key] = data

    def get_object_to_file(self, key, target):
        Path(target).write_bytes(self.data[key])


class FakeStore:
    def __init__(self, rows=None):
        self.rows = rows or {}
        self.queries = []
        self.closed = False

    def query(self, sql, args):
        self.queries.append((sql, args))
        assert sql.startswith('SELECT ')
        assert ' ORDER BY ' in sql and ' LIMIT %s' in sql
        table = next(table for table, _, _ in upload.REFERENCES if f'FROM {table} ' in sql)
        primary = next(primary for name, primary, _ in upload.REFERENCES if name == table)
        return [row for row in self.rows.get(table, []) if row[primary] > args[0]][:args[1]]

    def close(self):
        self.closed = True


class UploadObjectTests(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.work = Path(self.tmp.name)
        self.local = Objects(self.work / 'objects')
        self.local.root.mkdir()
        self.bucket = FakeBucket()
        self.remote = Objects(self.work / 'scratch', self.bucket, 'collection')
        self.store = FakeStore()
        self.addCleanup(patch.stopall)
        patch.dict(os.environ, {
            'DATACOLLECT_MODE': 'prod', 'DATACOLLECT_OBJECT_STORAGE': 'local',
            'DATACOLLECT_WORK_ROOT': str(self.work),
        }).start()
        self.make_remote = patch.object(Objects, 'configured_oss', return_value=self.remote,
                                        create=True).start()
        self.make_store = patch.object(upload, 'open_store', side_effect=lambda: self.store).start()

    def write(self, key, data=b'source\n' * 100):
        path = self.local.root / key
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        return path

    def run_command(self, apply=False, workers=None):
        output = io.StringIO()
        with redirect_stdout(output):
            argv = ['--apply'] if apply else []
            if workers is not None:
                argv += ['--workers', str(workers)]
            code = upload.main(argv)
        events = [json.loads(line) for line in output.getvalue().splitlines()]
        return code, events[-1], events

    def test_registered_and_content_key_digests_share_one_decompression(self):
        data = b'complete original\n' * 100
        digest = sha256(data).hexdigest()
        raw = 'raw/1/1.bin'
        text = f'text/{digest[:2]}/{digest}.txt'
        self.write(raw, gzip.compress(data))
        self.write(text, gzip.compress(data))
        self.store.rows = {'data_candidate': [dict(
            item_id=1, raw_location=raw, rights_location=None,
            boundary_note=dict(raw_sha256=digest))]}
        materialize = Objects.materialize_file
        calls = []

        @contextmanager
        def counted(objects, key):
            if objects.bucket is None:
                calls.append(key)
            with materialize(objects, key) as path:
                yield path

        with patch.object(Objects, 'materialize_file', counted):
            code, summary, _ = self.run_command(True, workers=2)
        self.assertEqual((code, summary['uploaded'], summary['errors']), (0, 2, 0))
        self.assertEqual(sorted(calls), sorted([raw, text]))

    def test_conflicting_reference_digests_block_only_that_key(self):
        data = b'original'
        key = 'raw/1/1.bin'
        self.write(key, data)
        self.write('raw/2/1.bin', b'independent')
        self.store.rows = {'data_candidate': [dict(
            item_id=1, raw_location=key, rights_location=None,
            boundary_note=dict(raw_sha256=sha256(data).hexdigest())), dict(
            item_id=2, raw_location=key, rights_location=None,
            boundary_note=dict(raw_sha256=sha256(b'other').hexdigest()))]}
        code, summary, events = self.run_command(True, workers=2)
        self.assertEqual((code, summary['uploaded'], summary['errors']), (1, 1, 1))
        self.assertNotIn('collection/' + key, self.bucket.data)
        self.assertEqual([e['reason'] for e in events if e['event'] == 'error'], ['object_digest_conflict'])

    def test_invalid_worker_count_never_connects(self):
        for workers in (0, 33):
            with self.subTest(workers=workers), patch('sys.stderr', new_callable=io.StringIO), \
                    self.assertRaises(SystemExit):
                self.run_command(True, workers=workers)
        self.make_store.assert_not_called()
        self.make_remote.assert_not_called()

    def test_preview_never_connects_and_only_lists_canonical_products(self):
        digest = 'ab' * 32
        allowed = ['raw/12/1.bin', 'rights/12/1.txt', f'text/ab/{digest}.txt',
                   f'proof/ab/{digest}.json', f'pairs/1-2/{digest}.json']
        for key in allowed:
            self.write(key, b'payload')
        for key in ['token.yaml', 'raw/token.yaml', 'raw/12/2.bin.tmp', 'raw/.writing-x/1.bin',
                    'raw/12/01.bin', f'text/aa/{digest}.txt', f'proof/ab/{digest}.txt',
                    f'pairs/2-1/{digest}.json', 'logs/1.json']:
            self.write(key, b'credential should stay local')
        (self.local.root / 'raw/13').symlink_to(self.local.root / 'raw/12', target_is_directory=True)
        code, summary, events = self.run_command()
        self.assertEqual(code, 0)
        self.assertEqual(summary['files'], len(allowed))
        self.assertEqual(summary['bytes'], 7 * len(allowed))
        self.assertEqual({event['key'] for event in events[:-1]}, set(allowed))
        self.make_remote.assert_not_called()
        self.make_store.assert_not_called()

    def test_requires_explicit_production_local_root_even_for_preview(self):
        for changes in ({'DATACOLLECT_MODE': 'dev'}, {'DATACOLLECT_OBJECT_STORAGE': 'oss'},
                        {'DATACOLLECT_WORK_ROOT': ''}, {'DATACOLLECT_WORK_ROOT': 'relative'}):
            with self.subTest(changes=changes), patch.dict(os.environ, changes), \
                    redirect_stdout(io.StringIO()), patch('sys.stderr', new_callable=io.StringIO):
                with self.assertRaises(SystemExit) as error:
                    upload.main([])
                self.assertEqual(error.exception.code, 2)
        self.make_store.assert_not_called()
        self.make_remote.assert_not_called()

    def test_empty_objects_preview_is_success_and_apply_flag_must_be_exact(self):
        code, summary, _ = self.run_command()
        self.assertEqual((code, summary['files'], summary['errors']), (0, 0, 0))
        with patch('sys.stderr', new_callable=io.StringIO), self.assertRaises(SystemExit) as error:
            upload.main(['--app'])
        self.assertEqual(error.exception.code, 2)
        self.make_store.assert_not_called()
        self.make_remote.assert_not_called()

    def test_upload_keeps_stored_compression_and_repeat_compares_decoded_content(self):
        data = b'large source line\n' * 10000
        packed = gzip.compress(data)
        path = self.write('raw/1/1.bin', packed)
        with patch.object(Path, 'read_bytes', side_effect=AssertionError('whole file read')):
            code, summary, _ = self.run_command(True)
        self.assertEqual((code, summary['uploaded']), (0, 1))
        self.assertEqual(self.bucket.data['collection/raw/1/1.bin'], packed)
        # Existing legacy plaintext must also compare equal to local gzip.
        self.bucket.data['collection/raw/1/1.bin'] = data
        code, summary, _ = self.run_command(True)
        self.assertEqual((code, summary['existing']), (0, 1))
        self.assertEqual(len(self.bucket.uploads), 1)
        self.assertEqual(path.read_bytes(), packed)
        self.assertTrue(self.store.closed)
        self.assertEqual(list(self.local.root.glob('.reading-*')), [])

    def test_409_race_checks_bytes_and_conflict_keeps_both_objects(self):
        self.write('raw/1/1.bin', b'local')
        self.write('raw/2/1.bin', b'same')
        self.write('raw/3/1.bin', b'new')
        self.bucket.race['collection/raw/1/1.bin'] = b'remote original'
        self.bucket.race['collection/raw/2/1.bin'] = gzip.compress(b'same')
        code, summary, events = self.run_command(True)
        self.assertEqual((code, summary['errors'], summary['existing'], summary['uploaded']), (1, 1, 1, 1))
        self.assertEqual(self.bucket.data['collection/raw/1/1.bin'], b'remote original')
        self.assertEqual((self.local.root / 'raw/1/1.bin').read_bytes(), b'local')
        self.assertEqual([e['key'] for e in events if e['event'] == 'error'], ['raw/1/1.bin'])

    def test_failure_continues_independent_objects_and_retry_uses_same_keys(self):
        self.write('raw/1/1.bin')
        self.write('raw/2/1.bin')
        self.bucket.failures['collection/raw/1/1.bin'] = OSError('secret credential value')
        code, summary, events = self.run_command(True)
        self.assertEqual((code, summary['errors'], summary['uploaded']), (1, 1, 1))
        self.assertNotIn('secret credential', json.dumps(events))
        self.assertEqual(len(list(self.local.root.glob('raw/*/*.bin'))), 2)
        code, summary, _ = self.run_command(True)
        self.assertEqual((code, summary['uploaded'], summary['existing']), (0, 1, 1))

    def test_interrupt_is_nonzero_and_resume_does_not_resend_committed_object(self):
        for number in range(1, 4):
            self.write(f'raw/1/{number}.bin')
        self.bucket.failures['collection/raw/1/2.bin'] = KeyboardInterrupt()
        code, summary, _ = self.run_command(True)
        self.assertEqual((code, summary['uploaded'], summary['errors']), (130, 1, 1))
        code, summary, _ = self.run_command(True)
        self.assertEqual((code, summary['uploaded'], summary['existing']), (0, 2, 1))
        self.assertEqual(self.bucket.uploads.count('collection/raw/1/1.bin'), 1)

    def test_mysql_reference_gaps_and_symlinks_fail_but_other_objects_upload(self):
        digest = sha256(b'source\n' * 100).hexdigest()
        self.write('raw/1/1.bin')
        self.write(f'text/{digest[:2]}/{digest}.txt')
        (self.local.root / 'rights/1').mkdir(parents=True)
        (self.local.root / 'rights/1/1.txt').symlink_to(self.local.root / 'raw/1/1.bin')
        self.store.rows = {
            'data_candidate': [dict(item_id=1, raw_location='raw/1/1.bin', rights_location='rights/1/1.txt'),
                               dict(item_id=2, raw_location='raw/2/1.bin', rights_location=None)],
            'data_text': [dict(text_id=5, raw_location='raw/1/1.bin', rights_location=None,
                               text_location=f'text/{digest[:2]}/{digest}.txt',
                               proof_location=f'proof/{digest[:2]}/{digest}.json')],
            'data_pair_review_task': [dict(task_id=7, evidence_key=f'pairs/1-2/{digest}.json')],
        }
        with patch.object(upload, 'PAGE_SIZE', 1):
            code, summary, events = self.run_command(True)
        self.assertEqual(code, 1)
        self.assertEqual(summary['references'], 7)
        self.assertEqual(summary['uploaded'], 2)
        missing = [event for event in events if event.get('reason') == 'missing_or_invalid_reference']
        self.assertEqual(len(missing), 4)
        self.assertEqual([args[0] for sql, args in self.store.queries if 'FROM data_candidate ' in sql], [0, 1, 2])
        self.assertNotIn('collection/rights/1/1.txt', self.bucket.data)

    def test_broken_archives_and_digest_mismatches_never_publish(self):
        self.write('raw/1/1.bin', b'\x1f\x8bbroken gzip')
        self.write('raw/2/1.bin', b'changed source')
        self.write('rights/2/1.txt', b'correct license')
        digest = sha256(b'original proof').hexdigest()
        bad_proof = f'proof/{digest[:2]}/{digest}.json'
        self.write(bad_proof, gzip.compress(b'changed proof'))
        self.store.rows = {'data_candidate': [dict(
            item_id=2, raw_location='raw/2/1.bin', rights_location='rights/2/1.txt',
            boundary_note=json.dumps(dict(raw_sha256=sha256(b'original source').hexdigest(),
                                          rights_sha256=sha256(b'correct license').hexdigest())))]}
        code, summary, _ = self.run_command(True)
        self.assertEqual((code, summary['errors'], summary['uploaded']), (1, 3, 1))
        self.assertEqual(set(self.bucket.data), {'collection/rights/2/1.txt'})
        self.assertTrue((self.local.root / bad_proof).exists())

    def test_database_connection_failure_is_reported_without_credentials(self):
        path = self.write('raw/1/1.bin')
        self.make_store.side_effect = RuntimeError('password=super secret')
        code, summary, events = self.run_command(True)
        self.assertEqual((code, summary['errors']), (1, 1))
        self.assertNotIn('super secret', json.dumps(events))
        self.make_remote.assert_not_called()
        self.assertEqual(self.bucket.uploads, [])
        self.assertTrue(path.exists())

    def test_any_table_query_failure_reports_summary_before_oss_and_upload(self):
        path = self.write('raw/1/1.bin')
        for table, _, _ in upload.REFERENCES:
            with self.subTest(table=table):
                self.store = FakeStore()
                original_query = self.store.query

                def query(sql, args):
                    if f'FROM {table} ' in sql:
                        raise OSError('connection interrupted; password=super secret')
                    return original_query(sql, args)

                with patch.object(self.store, 'query', side_effect=query):
                    code, summary, events = self.run_command(True)
                self.assertEqual((code, summary['errors'], summary['uploaded']), (1, 1, 0))
                self.assertEqual(summary['event'], 'summary')
                self.assertEqual(events[0]['reason'], 'database_read')
                self.assertTrue(self.store.closed)
                self.assertNotIn('super secret', json.dumps(events))
                self.make_remote.assert_not_called()
                self.assertEqual(self.bucket.uploads, [])
                self.assertTrue(path.exists())

    def test_matching_damaged_digest_objects_are_never_counted_existing(self):
        digest = sha256(b'original object content').hexdigest()
        keys = [f'text/{digest[:2]}/{digest}.txt', f'proof/{digest[:2]}/{digest}.json',
                f'pairs/1-2/{digest}.json']
        damaged = b'changed content in both copies'
        for key in keys:
            self.write(key, gzip.compress(damaged))
            self.bucket.data['collection/' + key] = damaged
        self.write('raw/1/1.bin', b'independent source')
        code, summary, events = self.run_command(True)
        self.assertEqual((code, summary['errors'], summary['existing'], summary['uploaded']), (1, 3, 0, 1))
        self.assertEqual([event['reason'] for event in events if event['event'] == 'error'],
                         ['object_digest_conflict'] * 3)
        self.assertEqual(self.bucket.uploads, ['collection/raw/1/1.bin'])
        for key in keys:
            self.assertEqual(self.bucket.data['collection/' + key], damaged)
            self.assertTrue((self.local.root / key).exists())


if __name__ == '__main__':
    unittest.main()
