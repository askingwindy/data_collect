"""Source and text transaction invariants in an isolated InnoDB database."""
from hashlib import sha256
import json
import os
import tempfile
import time
from threading import Barrier
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import Mock, patch

import pymysql

from datacollect.objects import Objects, pair_key, text_key, content_md5
from datacollect.pipeline import process, run
from datacollect.github_native import candidate
from datacollect.store import Store, TaskOwnershipError
from tests.assembly_fixtures import material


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
            client.put_object.assert_called_once_with('corpus/'+key, b'{}', headers={
                'x-oss-forbid-overwrite':'true', 'Content-MD5': content_md5(b'{}')})
            client.get_object.assert_not_called()
            conflict = Exception('exists')
            conflict.status = 409
            client.put_object.side_effect = conflict
            self.assertEqual(remote.put(key, b'{}'), key)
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

@unittest.skipUnless(os.getenv('DATACOLLECT_MYSQL_TESTS')=='1' and
                     os.getenv('DATACOLLECT_DB_NAME')=='datacollect_engine_test', 'Isolated MySQL only')
class AtomicTests(unittest.TestCase):
    def setUp(self):
        self.db = Store()
        self.addCleanup(self.db.close)
        self.db.init()
        self.prefix = f'atomic-{time.time_ns()}'
        self.project = 'fixture/' + self.prefix
        self.body = f'# {self.prefix}\nx = 12\n'.encode()
        self.counter = Mock()
        self.counter.count.return_value = 32000

    def take(self, key, body=None):
        item = self.db.register(candidate(self.project + key, 'a' * 40))
        return self.db.claim([item], 'worker')

    def collect(self, row, body=None, rights=b'Fixture permission'):
        source = material(project=row['project'], text=(body or self.body).decode())
        process(self.db, row, self.counter, lambda *_: (json.dumps(source).encode(), rights,
                                                      dict(sha=source['sha'], license_path='LICENSE')))
        return self.db.items([row['item_id']])[0]

    def test_both_miss_before_concurrent_insert(self):
        rows = [self.take(name) for name in ('left', 'right')]
        barrier = Barrier(2)
        digest = sha256(self.body).digest()

        def worker(row):
            db = Store()
            try:
                plan = dict(text_sha256=digest, text_location=text_key(digest), token_count=32000,
                            text_bytes=len(self.body), line_breaks=2, sig_blob=b'fixture')
                self.assertIsNone(db.find_text(digest))
                barrier.wait(timeout=10)
                db.finish(row, 'pending_review', 'concurrency fixture', plan=plan)
            finally:
                db.close()

        with ThreadPoolExecutor(2) as pool:
            list(pool.map(worker, rows))
        a, b = self.db.items([row['item_id'] for row in rows])
        self.assertEqual(a['text_id'], b['text_id'])
        self.assertIsNotNone(a['text_id'])
        self.assertEqual(len(self.db.query('SELECT text_id FROM data_text_signature WHERE text_id=%s',
                                           (a['text_id'],))), 1)

    def test_interrupted_claim_releases_lease(self):
        item = self.db.register(candidate(self.project, 'a' * 40))
        with patch('datacollect.pipeline.collect', side_effect=KeyboardInterrupt), self.assertRaises(KeyboardInterrupt):
            run(self.db, [item], 'continuous', self.counter, once=True)
        row, = self.db.items([item])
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
