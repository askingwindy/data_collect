"""Source and text transaction invariants in an isolated InnoDB database."""
import csv
import gzip
from hashlib import sha256
import io
import json
import os
from pathlib import Path
import tarfile
import tempfile
import time
from threading import Barrier
import unittest
from concurrent.futures import ThreadPoolExecutor
from email.message import Message
from unittest.mock import Mock, patch

import pymysql

from datacollect.objects import Objects, pair_key, text_key
from datacollect.discovery import discover
from datacollect.pipeline import FIELDS, Progress, process, register_manifest, run, validate_origin
from datacollect.supply_report import _load_rows
from datacollect.store import Store, TaskOwnershipError
from datacollect.selection import record_quality, QualityHoldError
from scripts.audit_survey import audit
from scripts.reclean_candidates import reclean
from scripts.repair_transport import repair


class ObjectTests(unittest.TestCase):
    def test_oss_sdk_roundtrip_and_no_fallback(self):
        with tempfile.TemporaryDirectory() as tmp:
            local = Objects(tmp)
            client = Mock()
            remote = Objects(tmp, client, 'corpus')
            key = pair_key(1, 3, sha256(b'{}').digest())
            local.put(key, b'{}')
            client.get_object.return_value.read.return_value = b'{}'
            self.assertEqual(remote.put(key, b'{}'), key)
            client.put_object.assert_called_once_with('corpus/'+key, b'{}', headers={'x-oss-forbid-overwrite':'true'})
            client.get_object.return_value.read.return_value = b'wrong'
            with self.assertRaises(ValueError):
                remote.put(key, b'{}')
            client.get_object.side_effect = IOError('unavailable')
            with self.assertRaises(OSError):
                remote.read(key)
            for invalid in ('../file', '/tmp/file', 'raw//file'):
                with self.assertRaises(ValueError):
                    local.read(invalid)

    def test_tcp_and_prod_configuration(self):
        with patch.dict(os.environ, dict(DATACOLLECT_DB_HOST='localhost', DATACOLLECT_DB_PORT='3307',
                                         DATACOLLECT_DB_USER='tester', DATACOLLECT_DB_NAME='dev'), clear=True), \
                patch('datacollect.store.pymysql.connect') as connect:
            Store().close()
            self.assertEqual(connect.call_args.kwargs['port'], 3307)
            self.assertEqual(connect.call_args.kwargs['host'], 'localhost')
            os.environ['DATACOLLECT_MODE'] = 'prod'
            with self.assertRaises(ValueError):
                Store()

    def test_throttled_progress_flushes_last_bytes(self):
        store = Mock()
        with patch('datacollect.pipeline.time.monotonic', return_value=0) as timer:
            progress = Progress(store, [dict(attempt_id=42)])
            for i in range(1, 17):
                progress(i*65536)
            timer.return_value = 1
            progress(1048577)
            progress(1048578)
            progress.flush()
            progress.flush()
        self.assertEqual([c.args[1] for c in store.execute.call_args_list],
                         [(1048576,42),(1048577,42),(1048578,42)])


@unittest.skipUnless(os.getenv('DATACOLLECT_MYSQL_TESTS')=='1' and
                     os.getenv('DATACOLLECT_DB_NAME')=='datacollect_engine_test', 'Isolated MySQL only')
class AtomicTests(unittest.TestCase):
    def setUp(self):
        self.db = Store()
        self.addCleanup(self.db.close)
        self.db.init()
        self.prefix = f'atomic-{time.time_ns()}'
        self.project = 'fixture/' + self.prefix
        self.url = 'https://codeload.github.com/' + self.project + '/tar.gz/' + 'e'*40
        self.body = f'# {self.prefix}\nx = 12\n'.encode()
        self.counter = Mock()
        self.counter.count.return_value = 32768

    def source(self, key, body=None):
        return dict(channel='GitHub', project=self.project, kind='code', native_key=key,
                    url=self.url+'#'+key, rights_url=self.url+'#LICENSE', domain='Fixture',
                    primary_language='Python', type='fixture', expected_bytes=len(body or self.body))

    def take(self, key, body=None):
        item = self.db.register(self.source(key, body))
        return self.db.claim([item], 'worker')

    def collect(self, row, body=None, rights=b'Fixture permission'):
        process(self.db, row, self.counter, lambda db, r:(body or self.body, rights, {}))
        return self.db.items([row['item_id']])[0]

    def test_binary_hit_skips_count_signature_and_rechecks_rights(self):
        one = self.collect(self.take('first.py'))
        with patch('datacollect.pipeline.signature', side_effect=AssertionError('Must reuse signature')):
            two = self.collect(self.take('second.py'))
            denied = self.collect(self.take('denied.py'), rights=b'No redistribution permitted.')
        self.counter.count.assert_called_once()
        self.assertEqual(one['text_id'], two['text_id'])
        self.assertEqual(one['text_sha256'], sha256(self.body).digest())
        self.assertEqual(one['text_location'], text_key(one['text_sha256']))
        self.assertEqual(denied['status'], 'rejected')
        self.assertIsNone(denied['text_id'])
        self.assertEqual(one['dedup_state'], 'pending')
        with self.assertRaises(QualityHoldError):
            record_quality(self.db, one['item_id'], 'passed', 'fixture', 'no merge yet', self.counter)
        self.assertNotEqual(one['rights_location'], two['rights_location'])
        sig = self.db.query('SELECT sig_blob FROM data_text_signature WHERE text_id=%s',(one['text_id'],))[0]
        self.assertIsInstance(sig['sig_blob'], bytes)
        self.assertGreaterEqual(len(sig['sig_blob']), 240)

    def test_both_miss_before_concurrent_insert(self):
        rows = [self.take(name) for name in ('left.py', 'right.py')]
        barrier = Barrier(2)

        def worker(row):
            db = Store()
            try:
                counter = Mock()
                def count(text):
                    barrier.wait(timeout=10)
                    return 32768
                counter.count.side_effect = count
                process(db, row, counter, lambda *_: (self.body, b'Fixture permission', {}))
            finally:
                db.close()

        with ThreadPoolExecutor(2) as pool:
            list(pool.map(worker, rows))
        a, b = self.db.items([row['item_id'] for row in rows])
        self.assertEqual(a['text_id'], b['text_id'])
        self.assertIsNotNone(a['text_id'])
        self.assertEqual(len(self.db.query('SELECT text_id FROM data_text_signature WHERE text_id=%s',
                                           (a['text_id'],))), 1)

    def test_interrupted_archive_releases_all_claimed_members(self):
        ids = [self.db.register(self.source(key)) for key in ('x.py', 'y.py')]
        with patch('datacollect.pipeline.open_native', side_effect=KeyboardInterrupt), self.assertRaises(KeyboardInterrupt):
            run(self.db, ids, 'continuous', self.counter, once=True)
        for row in self.db.items(ids):
            self.assertEqual(row['status'], 'interrupted')
            self.assertIsNone(row['lease_until'])
            self.assertIsNone(row['raw_location'])

    def test_rollback_between_text_and_signature(self):
        row = self.take('rollback.py')
        execute = self.db.execute
        def fail(sql, args=()):
            if sql.startswith('INSERT INTO data_text_signature'):
                raise RuntimeError('signature unavailable')
            return execute(sql,args)
        with patch.object(self.db,'execute',side_effect=fail), self.assertRaises(RuntimeError):
            self.collect(row)
        self.assertIsNone(self.db.find_text(sha256(self.body).digest()))
        current = self.db.items([row['item_id']])[0]
        self.assertEqual((current['status'],current['text_id'],current['raw_location']), ('working',None,None))
        self.assertEqual(self.db.query('SELECT outcome FROM data_collection_attempt WHERE attempt_id=%s',
                                       (row['attempt_id'],))[0]['outcome'],'working')
        self.assertIsNotNone(self.collect(row)['text_id'])

    def test_unreadable_upload_leaves_no_body(self):
        row = self.take('failed.py')
        with patch.object(self.db.objects,'read',return_value=b'unreadable'), self.assertRaises(ValueError):
            self.collect(row)
        self.assertIsNone(self.db.find_text(sha256(self.body).digest()))
        self.assertIsNone(self.db.items([row['item_id']])[0]['raw_location'])
        self.db.finish(row,'failed','Synthetic unreadable object')

    def test_expired_lease_rejects_late_owner(self):
        row = self.take('lease.py')
        self.db.execute("UPDATE data_candidate SET lease_until=NOW(6)-INTERVAL 1 SECOND WHERE item_id=%s",(row['item_id'],))
        current = self.db.claim([row['item_id']], 'worker')
        self.assertEqual(current['attempts'], 2)
        with self.assertRaises(TaskOwnershipError):
            self.collect(row)
        self.assertIsNone(self.db.find_text(sha256(self.body).digest()))
        self.collect(current)

    def test_reclean_rebinds_one_of_two_sources(self):
        a = self.collect(self.take('a.py'))
        b = self.collect(self.take('b.py'))
        with tempfile.TemporaryDirectory(dir=self.db.work) as tmp:
            path = Path(tmp)/'objects.csv'
            with path.open('w') as stream:
                writer = csv.DictWriter(stream, fieldnames=FIELDS)
                writer.writeheader()
                writer.writerow(self.source('a.py'))
            with patch('scripts.reclean_candidates.clean', return_value=(self.body.decode().replace('12','13'),{})):
                result = reclean(self.db, path, self.counter, Path('work/validation'), True, 'synthetic cleaning')
        self.assertEqual(result['corrected'],1,result)
        updated, other = self.db.items([a['item_id'],b['item_id']])
        self.assertNotEqual(updated['text_id'], a['text_id'])
        self.assertEqual(other,b)
        self.assertEqual(self.db.objects.read(b['text_location']), self.body)
        self.assertEqual(len(self.db.query('SELECT text_id FROM data_text_signature WHERE text_id IN (%s,%s)',
                                          (updated['text_id'],b['text_id']))),2)

    def test_short_boundary_generated_and_padding_never_enter_index(self):
        for key,count,body,status in [('short.py',31999,self.body,'rejected'),('edge.py',32767,self.body,'boundary'),
            ('client_pb2.py',32768,b'# Generated by fixture. DO NOT EDIT\n'+self.body,'rejected'),
            ('numbers.py',32768,b'12,34,'*6000,'rejected')]:
            self.counter.count.return_value = count
            current = self.collect(self.take(key,body),body)
            self.assertEqual((current['status'],current['token_count'],current['text_id']),(status,count,None))
            self.assertIsNone(self.db.find_text(sha256(body).digest()))

    def test_export_marker_retains_source_licence_and_count_without_entering_index(self):
        body = b'// export by github.com/goplus/ixgo/cmd/qexp\npackage syscall\n// ' + self.prefix.encode()
        item = self.db.register(dict(self.source('src/other.go', body), primary_language='Go'))
        with patch('datacollect.pipeline.signature', side_effect=AssertionError('unexpected signature')):
            saved = self.collect(self.db.claim([item], 'worker'), body)
        self.assertEqual((saved['status'], saved['token_count'], saved['text_id']), ('rejected', 32768, None))
        self.assertIn('qexp', saved['reason'])
        self.assertEqual(self.db.objects.read(saved['raw_location']), body)
        self.assertEqual(self.db.objects.read(saved['rights_location']), b'Fixture permission')

    def test_pair_order_and_opaque_digests(self):
        a,b = [self.collect(self.take(f'{i}.py',self.body+str(i).encode()),self.body+str(i).encode())
               for i in (1,2)]
        insert = ('INSERT INTO data_pair_review_task(text_id_a,text_id_b,sha_a,sha_b,evidence_key,evidence_sha256) '
                  'VALUES(%s,%s,%s,%s,%s,%s)')
        args = (a['text_id'], b['text_id'], a['text_sha256'],b['text_sha256'],'pairs/fixture',b'\xff'*32)
        with self.assertRaises(pymysql.MySQLError):
            self.db.execute(insert,(args[1],args[0],*args[2:]))
        task = self.db.execute(insert,args)
        self.assertEqual(self.db.query('SELECT evidence_sha256 FROM data_pair_review_task WHERE task_id=%s',
                                       (task,))[0]['evidence_sha256'],args[-1])
        with self.assertRaises(pymysql.IntegrityError):
            self.db.execute(insert,args)

    def test_publish_archive_members_together_and_isolate_invalid_peer(self):
        path = Path(self.enterContext(tempfile.TemporaryDirectory())) / 'manifest.csv'
        other = Store()
        self.addCleanup(other.close)
        def register(row):
            number = original(row)
            self.assertEqual(other.items([number]), [], 'Member visible before the group was committed')
            return number
        def publish(entries):
            with path.open('w', newline='') as stream:
                writer = csv.DictWriter(stream, fieldnames=FIELDS)
                writer.writeheader()
                writer.writerows(entries)
            return register_manifest(self.db, path)
        original = self.db._register
        entries = [self.source('first.py'), self.source('second.py')]
        with patch.object(self.db, '_register', side_effect=register):
            ids, errors = publish(entries)
        self.assertFalse(errors)
        self.assertEqual([r['item_id'] for r in other.items(ids)], ids)
        conflict = dict(entries[0], expected_bytes=4)
        more, errors = publish([self.source('third.py'), conflict, self.source('fourth.py')])
        self.assertEqual([r['native_key'] for r in other.items(more)], ['third.py', 'fourth.py'])
        self.assertEqual([e['line'] for e in errors], [3])

    def exercise_transport_repair(self, tree_source):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        projects = root / 'projects.csv'
        projects.write_text(f'project,domain,commit\n{self.project},Fixture,{"e"*40}\n')
        raw = b'x = 11\n' * 20000
        exported = raw.replace(b'\n', b'\r\n')
        size = len(exported if tree_source == 'archive' else raw)
        tree = dict(truncated=False, tree=[dict(type='blob', path=key, size=n, mode='100644')
                                            for key, n in [('a.py', size), ('LICENSE', 6)]])
        with (patch('datacollect.discovery.http_client.get_bytes', return_value=json.dumps(tree).encode()),
              patch('datacollect.discovery.http_client.get_stream', return_value=tree)):
            report = discover(projects, root, tree_source=tree_source,
                              transport='raw' if tree_source == 'archive' else 'archive', register=True)
        number, = report['ids']
        before, = self.db.items([number])
        data = io.BytesIO()
        with tarfile.open(fileobj=data, mode='w:gz') as tar:
            for key, body in [('a.py', exported), ('LICENSE', b'rights')]:
                entry = tarfile.TarInfo(self.prefix + '-' + 'e'*40 + '/' + key)
                entry.size = len(body)
                tar.addfile(entry, io.BytesIO(body))
        def response(url, redirect):
            body = data.getvalue() if url == self.url else b'rights' if url.endswith('/LICENSE') else raw
            stream = io.BytesIO(body)
            stream.status, stream.url, stream.headers = 200, url, Message()
            stream.headers['Content-Type'] = 'application/gzip' if url == self.url else 'text/plain'
            stream.headers['Content-Length'] = str(len(body))
            return stream
        with patch('datacollect.pipeline.open_native', side_effect=response):
            run(self.db, [number], 'first', self.counter)
            failed, = self.db.items([number])
            self.assertEqual(failed['status'], 'failed')
            history = 'SELECT * FROM data_collection_attempt WHERE item_id=%s ORDER BY attempt_id'
            previous, = self.db.query(history, (number,))
            self.assertEqual(repair(self.db, root, [number])[0]['result'], 'eligible')
            self.assertEqual(self.db.items([number]), [failed])
            pin = root/'trees'/self.project/'commit.txt'
            pin.write_text('b'*40)
            with self.assertRaisesRegex(ValueError, 'inventory'):
                repair(self.db, root, [number], apply=True)
            pin.write_text('e'*40)
            results = repair(self.db, root, [number, number, 999999999], apply=True)
            self.assertEqual([r['result'] for r in results], ['queued','ineligible'])
            self.assertEqual(repair(self.db, root, [number], apply=True)[0]['result'], 'ineligible')
            run(self.db, [number], 'second', self.counter)
        row, = self.db.items([number])
        self.assertEqual(row['expected_bytes'], before['expected_bytes'])
        self.assertEqual(validate_origin(row), 'archive' if tree_source == 'archive' else 'github_raw')
        self.assertEqual(self.db.objects.read(row['raw_location']), exported if tree_source == 'archive' else raw)
        self.assertEqual(self.db.objects.read(row['rights_location']), b'rights')
        first, second = self.db.query(history, (number,))
        self.assertEqual(first, previous)
        self.assertEqual(second['outcome'], 'pending_review')
        _, scoped, failed = _load_rows(self.db, root, report)
        self.assertFalse(failed)
        self.assertEqual(scoped[self.project, 'a.py']['item_id'], number)

    def test_archive_tree_failed_raw_retry_uses_original_id_and_keeps_crlf(self):
        self.exercise_transport_repair('archive')

    def test_api_tree_failed_archive_retry_uses_original_id_and_keeps_lf(self):
        self.exercise_transport_repair('api')

    def bundle(self, cut=False):
        raw = io.BytesIO()
        with tarfile.open(mode='w',fileobj=raw) as tar:
            for key,data in [('one.py',self.body),('two.py',self.body),('LICENSE',b'Fixture terms')]:
                entry = tarfile.TarInfo(self.prefix+'-'+'e'*40+'/'+key)
                entry.size = len(data)
                tar.addfile(entry,io.BytesIO(data))
        archive = gzip.compress(raw.getvalue())
        if cut:
            archive = archive[:-8]
        response = io.BytesIO(archive)
        response.status, response.url, response.headers = 200,self.url,Message()
        response.headers['Content-Type']='application/gzip'
        response.headers['Content-Length']=str(len(archive))
        ids = [self.db.register(self.source(k)) for k in ('missing.py','one.py','two.py')]
        def worker(i):
            db=Store()
            try:
                return run(db,ids,str(i),self.counter)
            finally:
                db.close()
        with patch('datacollect.pipeline.open_native',return_value=response) as request, ThreadPoolExecutor(2) as pool:
            results = list(pool.map(worker,(1,2)))
        self.assertEqual(sum(map(len,results)),3)
        request.assert_called_once()
        rows = self.db.items(ids)
        attempts = self.db.query('SELECT * FROM data_collection_attempt WHERE item_id IN (%s,%s,%s) ORDER BY item_id',ids)
        self.assertEqual([r['bytes_in'] for r in attempts],[len(archive),0,0])
        return rows, attempts

    def test_one_download_late_licence_bad_first_member_and_shared_audit(self):
        rows, attempts = self.bundle()
        self.assertEqual([r['status'] for r in rows],['failed','pending_review','pending_review'])
        for row in rows[1:]:
            self.assertEqual(self.db.objects.read(row['rights_location']),b'Fixture terms')
            self.assertEqual(json.loads(row['boundary_note'])['archive_attempt_id'],attempts[0]['attempt_id'])
        # Scope the global body read to this fixture, keep the actual attempt history including the bad owner.
        with tempfile.TemporaryDirectory(dir=self.db.work) as tmp:
            path = Path(tmp)/'manifest.csv'
            with path.open('w') as stream:
                writer = csv.DictWriter(stream,fieldnames=FIELDS)
                writer.writeheader()
                writer.writerows(self.source(r['native_key']) for r in rows[1:])
            with patch.object(self.db,'items',return_value=rows[1:]), patch('scripts.audit_survey.CounterTokens',return_value=self.counter):
                report=audit(self.db,[path],tmp)
            self.assertTrue(report['checks_passed'],report['objects'])

    def test_separate_claims_verify_cached_archive_and_redownload_corrupt_copy(self):
        from datacollect.archive import ArchiveCopy
        raw = io.BytesIO()
        with tarfile.open(mode='w', fileobj=raw) as tar:
            for i in range(67):
                name = f'{i}.py' if i < 66 else 'LICENSE'
                payload = self.body if i < 66 else b'fixture terms'
                entry = tarfile.TarInfo(self.prefix + '-' + 'e'*40 + '/' + name)
                entry.size = len(payload)
                tar.addfile(entry, io.BytesIO(payload))
        archive = gzip.compress(raw.getvalue())
        def open_bundle(*args):
            response = io.BytesIO(archive)
            response.status, response.url, response.headers = 200, self.url, Message()
            response.headers['Content-Type'] = 'application/gzip'
            response.headers['Content-Length'] = str(len(archive))
            return response
        ids = self.db.register_group([self.source(f'{i}.py') for i in range(66)])
        with patch('datacollect.pipeline.open_native', side_effect=open_bundle) as fetch:
            run(self.db, ids[:64], 'first', self.counter)
            run(self.db, ids[64:65], 'next', self.counter)
            fetch.assert_called_once()
            cached, = self.db.items(ids[64:65])
            self.assertTrue(json.loads(cached['boundary_note'])['archive_cache_hit'])
            self.assertEqual(self.db.objects.read(cached['raw_location']), self.body)
            with tempfile.TemporaryDirectory(dir=self.db.work) as tmp:
                path = Path(tmp)/'manifest.csv'
                with path.open('w') as stream:
                    writer = csv.DictWriter(stream, fieldnames=FIELDS)
                    writer.writeheader()
                    writer.writerow(self.source('64.py'))
                with patch.object(self.db,'items',return_value=[cached]), patch('scripts.audit_survey.CounterTokens',return_value=self.counter):
                    report = audit(self.db, [path], tmp)
                self.assertTrue(report['checks_passed'], report['objects'])
            path, _ = ArchiveCopy.slot(self.db.work, self.url)
            data = bytearray(path.read_bytes())
            data[-1] ^= 1
            path.write_bytes(data)
            run(self.db, ids[65:], 'after-corruption', self.counter)
            self.assertEqual(fetch.call_count, 2)
            self.assertEqual(self.db.items(ids[65:])[0]['status'], 'pending_review')

    def test_truncated_pack_publishes_nothing(self):
        rows,_ = self.bundle(True)
        for row in rows:
            self.assertEqual(row['status'],'failed')
            self.assertIsNone(row['text_id'])
            self.assertIsNone(row['raw_location'])
            self.assertFalse((self.db.work/'raw'/str(row['item_id'])).exists())

    def test_claim_batch_continues_after_archive_race(self):
        a = self.db.register(self.source('race_a.py'))
        other_url = 'https://codeload.github.com/' + self.project + '/tar.gz/' + 'f' * 40
        b = self.db.register(dict(self.source('race_b.py'), url=other_url + '#race_b.py',
                                  rights_url=other_url + '#LICENSE'))
        orig_rollback = self.db.conn.rollback
        stolen = []

        def steal_on_rollback():
            orig_rollback()
            if not stolen:
                stolen.append(True)
                other = Store()
                try:
                    other.claim_batch([a], 'racer')
                finally:
                    other.close()

        with patch.object(self.db.conn, 'rollback', side_effect=steal_on_rollback):
            claimed = self.db.claim_batch([a, b], 'worker')
        self.assertEqual([r['item_id'] for r in claimed], [b])

    def test_record_quality_syncs_text_content_status_and_checks_unknown_item(self):
        with self.assertRaisesRegex(ValueError, 'Unknown object'):
            record_quality(self.db, 999999999, 'passed', 'fixture', 'missing', self.counter)
        one = self.collect(self.take('sync_status.py'))
        self.db.execute("UPDATE data_text SET dedup_state='checked' WHERE text_id=%s", (one['text_id'],))
        record_quality(self.db, one['item_id'], 'passed', 'fixture', 'approved', self.counter)
        self.assertEqual(self.db.query('SELECT content_status FROM data_text WHERE text_id=%s',
                                       (one['text_id'],))[0]['content_status'], 'selected')
        record_quality(self.db, one['item_id'], 'rejected', 'fixture', 'reverted', self.counter)
        self.assertEqual(self.db.query('SELECT content_status FROM data_text WHERE text_id=%s',
                                       (one['text_id'],))[0]['content_status'], 'pending_review')
