"""Late attempts cannot claim shared files; synthetic isolated DB and HTTP fixtures only."""
import csv
import io
import json
import os
import tempfile
import unittest
from contextlib import redirect_stdout
from email.message import Message
from pathlib import Path
from unittest.mock import patch

from datacollect.__main__ import main
from datacollect.pipeline import FIELDS, fetch, process, run, write_once
from datacollect.store import Store, TaskOwnershipError, WORK


class Counter:
    def count(self, text): return 32768


@unittest.skipUnless(os.environ.get('DATACOLLECT_MYSQL_TESTS')=='1'
                     and os.environ.get('DATACOLLECT_DB_NAME')=='datacollect_engine_test',
                     'Requires explicit synthetic MySQL database')
class AttemptPublicationTests(unittest.TestCase):
    def setUp(self):
        self.root=Path(tempfile.mkdtemp(prefix='attempt-publication-',dir=WORK/'engine-test'))
        env=patch.dict(os.environ,{'DATACOLLECT_WORK_ROOT':str(self.root)})
        env.start();self.addCleanup(env.stop)
        self.db=Store();self.db.init();self.addCleanup(self.db.close)
        self.project=f'fixture/{self.root.name}'
        self.raw=f'# Synthetic {self.root.name}\nx = 1\n'.encode()

    def manifest_row(self, key):
        return dict(channel='GitHub',project=self.project,kind='code',native_key=key,
            url=f'https://raw.githubusercontent.com/{self.project}/main/{key}',
            rights_url=f'https://github.com/{self.project}/blob/main/LICENSE',domain='Test',
            primary_language='Python',type='fixture',expected_bytes=len(self.raw))

    def register(self,key='body.py'):
        return self.db.register(self.manifest_row(key), sample_group='test')

    def test_run_preserves_conflict_and_continues_other_rows_across_restart(self):
        class FixtureStore(Store):
            def register(self, row):
                return super().register(row, sample_group='test')

        item = self.register('owner.py')
        worker = Store()
        try:
            stale = worker.claim([item], 'stopped')
        finally:
            worker.close()
        # A committed claim survives disconnect. The same key with conflicting
        # metadata must not mutate it or stop the other rows from being collected.
        path = self.root / 'manifest.csv'
        entries = [self.manifest_row(k) for k in ('first.py', 'owner.py', 'last.py')]
        entries[1]['expected_bytes'] += 1

        def open_fixture(url, redirect):
            return self.response({'url': url}, self.raw)

        def invoke():
            with path.open('w', encoding='utf-8', newline='') as stream:
                writer = csv.DictWriter(stream, FIELDS)
                writer.writeheader()
                writer.writerows(entries)
            out = io.StringIO()
            with (patch('sys.argv', ['datacollect', 'run', '--manifest', str(path)]),
                  patch('datacollect.__main__.Store', FixtureStore),
                  patch('datacollect.__main__.CounterTokens', return_value=Counter()),
                  patch('datacollect.pipeline.open_native', side_effect=open_fixture), redirect_stdout(out)):
                main()
            return json.loads(out.getvalue().splitlines()[-1])

        first = invoke()
        self.assertEqual(first['processed_this_run'], 2)
        self.assertEqual(first['registered_unique'], 2)
        error, = first['manifest_errors']
        self.assertEqual((error['line'], error['native_key'], error['stage']), (3, 'owner.py', 'register'))
        good = self.db.items([self.db.lookup(entries[i]) for i in (0, 2)])
        self.assertEqual([r['status'] for r in good], ['pending_review', 'duplicate'])
        self.assertEqual(good[1]['duplicate_of'], good[0]['item_id'])
        row = self.db.items([item])[0]
        self.assertEqual((row['status'], row['worker'], row['attempts'], row['expected_bytes']),
                         ('working', 'stopped', 1, len(self.raw)))
        entries[1] = self.manifest_row('owner.py')
        self.assertEqual(invoke()['processed_this_run'], 0)
        self.db.retry(item, 'Fixture connection closed', 'stopped')
        self.assertEqual(invoke()['processed_this_run'], 1)
        with self.assertRaises(TaskOwnershipError):
            self.db.finish(stale, 'failed', 'Old attempt')
        attempts = self.db.query('SELECT outcome FROM data_collection_attempt WHERE item_id=%s ORDER BY attempt_id', (item,))
        self.assertEqual([r['outcome'] for r in attempts], ['interrupted', 'duplicate'])

    def response(self,row,body,callback=None):
        class Response:
            status=200
            url=row['url']
            headers=Message()
            headers['Content-Type']='text/plain'
            headers['Content-Length']=str(len(body))
            def __enter__(self):return self
            def __exit__(self,*args):pass
            def read(self,size):
                if callback and not getattr(self,'called',False):
                    self.called=True;callback()
                if getattr(self,'done',False):return b''
                self.done=True;return body
        return Response()

    def test_late_download_same_worker_keeps_partial_and_new_attempt_can_publish(self):
        item=self.register();old=self.db.claim([item],'same-worker');current=[]
        def recover():
            self.db.retry(item,'Confirmed synthetic recovery','same-worker')
            current.append(self.db.claim([item],'same-worker'))
        response=self.response(old,self.raw,callback=recover)
        with patch('datacollect.pipeline.build_opener') as opener:
            opener.return_value.open.return_value=response
            with self.assertRaises(TaskOwnershipError):fetch(self.db,old)
        target=self.root/'raw'/f'{item}.txt'
        self.assertFalse(target.exists())
        partial=target.with_suffix(f'.{old["attempt_id"]}.partial')
        self.assertEqual(partial.read_bytes(),self.raw)
        newbody=self.raw.replace(b'x = 1',b'x = 2')
        with patch('datacollect.pipeline.build_opener') as opener:
            opener.return_value.open.return_value=self.response(current[0],newbody)
            process(self.db,current[0],Counter())
        self.assertEqual(target.read_bytes(),newbody)
        final=self.root/'text'/f'{item}.txt'
        self.assertEqual(final.read_bytes(),newbody)
        with self.assertRaises(TaskOwnershipError):
            process(self.db,old,Counter(),fetcher=lambda db,row:(self.raw,target,{}))
        self.assertEqual(final.read_bytes(),newbody)
        self.assertEqual(partial.read_bytes(),self.raw)

    def test_registered_original_location_reused_and_stale_text_cannot_preempt(self):
        item=self.register();old=self.db.claim([item],'worker')
        legacy=self.root/'retained-original.txt';write_once(legacy,self.raw)
        self.db.execute('UPDATE data_candidate SET raw_location=%s WHERE item_id=%s',(str(legacy),item))
        self.db.retry(item,'Recovery retains full original','worker')
        new=self.db.claim([item],'worker')
        target=self.root/'text'/f'{item}.txt'
        with self.assertRaises(TaskOwnershipError):self.db.publish(old,target,b'bad')
        self.assertFalse(target.exists())
        with patch('datacollect.pipeline.build_opener',side_effect=AssertionError('Must reuse saved original')):
            process(self.db,new,Counter())
        self.assertEqual(self.db.items([item])[0]['raw_location'],str(legacy))
        self.assertEqual(target.read_bytes(),self.raw)

    def test_finish_losing_ownership_after_error_does_not_stop_independent_objects(self):
        one,two=self.register(),self.register('other.py')
        saved=self.root/'saved.txt';write_once(saved,self.raw)
        def fetching(db,row):
            if row['item_id']==one:
                db.retry(one,'Synthetic recovery while old fetch fails',row['worker'])
                db.claim([one],row['worker'])
                raise ValueError('Synthetic transport failure after recovery')
            return self.raw,saved,{}
        with patch('builtins.print'):
            results=run(self.db,[one,two],'same-worker',Counter(),fetcher=fetching)
        self.assertEqual([r['status'] for r in results],['superseded','pending_review'])
        attempts=self.db.query('SELECT outcome FROM data_collection_attempt WHERE item_id=%s ORDER BY attempt_id',(one,))
        self.assertEqual([r['outcome'] for r in attempts],['interrupted','working'])


if __name__=='__main__':unittest.main()
