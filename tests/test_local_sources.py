"""Mixed cached sources use the real engine only in its isolated test database."""
import io
import json
import os
from pathlib import Path
import tarfile
import tempfile
import unittest
from unittest.mock import patch

from datacollect.local_sources import register_cached, fetch_cached
from datacollect.pipeline import run
from datacollect.store import Store, WORK


@unittest.skipUnless(os.environ.get('DATACOLLECT_DB_NAME')=='datacollect_engine_test'
                     and os.environ.get('DATACOLLECT_ENGINE_TESTS')=='1','Isolated engine trial only')
class LocalSourceTests(unittest.TestCase):
    def setUp(self):
        base=WORK/'engine-test';base.mkdir(parents=True,exist_ok=True)
        self.folder=Path(tempfile.mkdtemp(prefix='mixed-cached-',dir=base))
        environment=patch.dict(os.environ,{'DATACOLLECT_WORK_ROOT':str(self.folder)})
        environment.start();self.addCleanup(environment.stop)
        self.store=Store();self.store.init();self.addCleanup(self.store.close)
        self.counter=type('Counter',(),{'count':staticmethod(lambda text:32768)})()
        self.body=f'# {self.folder.name}\nvalue = 42\n'.encode()
        self.raw=self.folder/'source.rs';self.raw.write_bytes(self.body)
        archive=self.folder/'source.crate';self.member='fixture-1.0/src/lib.rs'
        with tarfile.open(archive,'w:gz') as stream:
            entry=tarfile.TarInfo(self.member);entry.size=len(self.body);stream.addfile(entry,io.BytesIO(self.body))
            notice=b'Synthetic test fixture, not a licence approval'
            entry=tarfile.TarInfo('fixture-1.0/LICENSE');entry.size=len(notice);stream.addfile(entry,io.BytesIO(notice))
        self.url='https://static.crates.io/crates/fixture/fixture-1.0.crate'
        self.receipt=self.folder/'source.json';self.receipt.write_text(json.dumps(dict(url=self.url,bytes=archive.stat().st_size)))
        self.rights=self.folder/'LICENSE';self.rights.write_text('Synthetic test fixture, not a licence approval')
        common=dict(kind='code',domain='Simulation',primary_language='Rust',type='synthetic',expected_bytes=len(self.body),raw_path=str(self.raw))
        self.crate=dict(common,channel='crates.io',project='fixture-'+self.folder.name,native_key='src/lib.rs',
                        rights_url='https://crates.io/crates/fixture',archive_path=str(archive),archive_member=self.member,
                        evidence_path=str(self.receipt),rights_path=str(self.rights),rights_member='fixture-1.0/LICENSE')
        # Stable unique crate namespace also appears in its original URL.
        self.url=self.url.replace('/fixture/','/'+self.crate['project']+'/')
        self.receipt.write_text(json.dumps(dict(url=self.url,bytes=archive.stat().st_size)))
        self.crate['url']=self.url+'#'+self.member
        project='fixtures/'+self.folder.name
        self.github=dict(common,channel='GitHub',project=project,native_key='lib.rs',
                         url=f'https://raw.githubusercontent.com/{project}/main/lib.rs',
                         rights_url=f'https://github.com/{project}/blob/main/LICENSE')

    def test_repeat_import_cross_source_equality_and_zero_network(self):
        records=[self.github,self.crate]
        first=register_cached(self.store,records);second=register_cached(self.store,records)
        self.assertEqual(first,second)
        ids=[r['item_id'] for r in first]
        with patch('urllib.request.urlopen',side_effect=AssertionError('No network')):
            results=run(self.store,ids,'offline-mixed',self.counter,fetcher=fetch_cached)
            self.assertEqual(run(self.store,ids,'offline-repeat',self.counter,fetcher=fetch_cached),[])
        self.assertEqual(len(results),2)
        self.assertEqual([r['status'] for r in self.store.items(ids)],['pending_review','pending_review'])
        self.assertEqual([r['attempts'] for r in self.store.items(ids)],[1,1])
        self.assertEqual([r['requests'] for r in self.store.query('SELECT requests FROM data_collection_attempt WHERE item_id IN (%s,%s)',ids)],[0,0])

    def test_bad_member_fails_without_blocking_other_original(self):
        bad=dict(self.crate,archive_member='fixture-1.0/src/missing.rs',native_key='src/missing.rs',
                 url=self.url+'#fixture-1.0/src/missing.rs')
        self.assertEqual(register_cached(self.store,[{}])[0]['status'],'failed')
        registered=register_cached(self.store,[bad,self.github]);ids=[r['item_id'] for r in registered]
        run(self.store,ids,'offline-failure',self.counter,fetcher=fetch_cached)
        self.assertEqual([r['status'] for r in self.store.items(ids)],['failed','pending_review'])
        conflict=dict(self.github,raw_path=str(self.folder/'different.rs'))
        self.assertEqual(register_cached(self.store,[conflict])[0]['status'],'failed')
        self.assertEqual(self.store.items([ids[1]])[0]['attempts'],1)

    def test_licence_member_must_match_bytes_and_ancestor_scope(self):
        sibling=dict(self.crate,rights_member='fixture-1.0/other/LICENSE')
        self.assertEqual(register_cached(self.store,[sibling])[0]['status'],'failed')
        registered=register_cached(self.store,[self.crate])[0]
        self.rights.write_text('Different licence evidence')
        run(self.store,[registered['item_id']],'wrong-license',self.counter,fetcher=fetch_cached)
        self.assertEqual(self.store.items([registered['item_id']])[0]['status'],'failed')
