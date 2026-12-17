"""Late attempts cannot claim shared files; synthetic isolated DB and HTTP fixtures only."""
import io
import os
import tempfile
import unittest
from email.message import Message
from pathlib import Path
from unittest.mock import patch

from datacollect.pipeline import fetch, process, run, write_once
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

    def register(self,key='body.py'):
        return self.db.register(dict(channel='GitHub',project=self.project,kind='code',native_key=key,
            url=f'https://raw.githubusercontent.com/{self.project}/main/{key}',
            rights_url=f'https://github.com/{self.project}/blob/main/LICENSE',domain='Test',
            primary_language='Python',type='fixture',expected_bytes=len(self.raw)),sample_group='test')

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
        self.db.execute('UPDATE item SET raw_location=%s WHERE item_id=%s',(str(legacy),item))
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
        attempts=self.db.query('SELECT outcome FROM attempt WHERE item_id=%s ORDER BY attempt_id',(one,))
        self.assertEqual([r['outcome'] for r in attempts],['interrupted','working'])


if __name__=='__main__':unittest.main()
