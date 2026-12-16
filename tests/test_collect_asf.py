import csv
import io
import json
from pathlib import Path
import tarfile
import tempfile
import unittest

from scripts.collect_asf import (ROOT, OUT, Budget, LimitedReader, balanced,
                                candidates, native_path, preserved_write,
                                stream_tree, table, verify, FIELDS, read_table, save, StrictGzipReader)


class AsfCollectionTests(unittest.TestCase):
    def setUp(self):
        OUT.mkdir(parents=True, exist_ok=True)
        self.temp = tempfile.TemporaryDirectory(dir=OUT)
        self.work = Path(self.temp.name)
        self.counter = type('Counter', (), {'count': staticmethod(len)})()
        self.row = dict(repository_name='fixture', pmc='commons', stratum='commons',
                        source_ref='main', ref_type='default_branch')

    def tearDown(self):
        self.temp.cleanup()

    def archive(self, entries, link=False):
        output = io.BytesIO()
        with tarfile.open(fileobj=output, mode='w:gz') as archive:
            for path, body in entries:
                member = tarfile.TarInfo('fixture-main/'+path)
                member.size = len(body)
                archive.addfile(member, io.BytesIO(body))
            if link:
                member = tarfile.TarInfo('fixture-main/link.java')
                member.type = tarfile.SYMTYPE
                member.linkname = '/outside'
                archive.addfile(member)
        record = {'body_bytes': 0}
        return LimitedReader(io.BytesIO(output.getvalue()), Budget(1_000_000), record, 1_000_000)

    def ledger(self, summary):
        fixed=candidates(ROOT/'examples/asf_candidates.csv')
        fixed[0]=dict(fixed[0],repository_name='fixture',pmc='commons',stratum='commons')
        table(self.work/'candidates.csv',fixed)
        projects=[]
        for row in fixed:
            name=row['repository_name']; folder=self.work/name
            report=dict(row, source_ref='main',archive_status='failed',long_files=0,request_bytes=1)
            if name=='fixture':
                report.update(summary)
                folder.mkdir(parents=True,exist_ok=True)
                for path in list(self.work.iterdir()):
                    if path.name not in {'candidates.csv','fixture'}:
                        path.rename(folder/path.name)
            save(folder/'probe.json',dict(source_ref='main'))
            save(folder/'summary.json',report)
            (folder/'requests.jsonl').write_text(json.dumps(dict(url=f'https://github.com/apache/{name}',body_bytes=1))+'\n')
            projects.append(report)
        table(self.work/'projects.csv',projects)
        # Raw and clean paths remain the recorded originals: move them back.
        for name in ['raw','clean']:
            (self.work/'fixture'/name).rename(self.work/name)
        (self.work/'items.csv').write_bytes((self.work/'fixture/items.csv').read_bytes())
        save(self.work/'summary.json',dict(projects=206,measured=summary['measured'],long_files=summary['long_files'],request_bytes=206))
        return fixed

    def test_complete_native_files_small_control_and_module_owner(self):
        entries = [('pom.xml', b'<project><modules><module>child</module></modules></project>'),
                   ('child/pom.xml', b'<project><artifactId>child</artifactId></project>'),
                   ('LICENSE', b'Apache License'),
                   ('child/src/main/java/A.java', b'// complete\n'+b'int x;\n'*10000),
                   ('child/src/main/java/B.java', b'class B {}')]
        summary = stream_tree(self.archive(entries, link=True), self.row, self.work,
                              self.counter, Budget(1_000_000), 1_000_000)
        self.assertTrue(summary['inventory_complete'])
        self.assertEqual(summary['long_files'], 1)
        self.assertEqual(summary['source_files'], 2)
        self.assertFalse(summary['small_census_complete'])
        rows = read_table(self.work/'items.csv')
        self.assertEqual({r['module'] for r in rows}, {'child'})
        fixed=self.ledger(summary)
        self.assertEqual(verify(self.work,self.counter,fixed)['errors'], [])
        final = ROOT/rows[0]['clean_path']
        final.write_text('tampered')
        self.assertEqual(len(verify(self.work,self.counter,fixed)['errors']), 1)
        table(self.work/'items.csv',rows[1:],FIELDS)
        self.assertFalse(verify(self.work,self.counter,fixed)['ok'])
        projects=read_table(self.work/'projects.csv')
        table(self.work/'projects.csv',projects[1:])
        self.assertFalse(verify(self.work,self.counter,fixed)['ok'])

    def test_archive_failure_keeps_complete_earlier_original(self):
        entries = [('Good.java', b'public class Good {}'),
                   ('../outside.java', b'bad path')]
        summary = stream_tree(self.archive(entries), self.row, self.work,
                              self.counter, Budget(1_000_000), 1_000_000)
        self.assertEqual(summary['archive_status'], 'partial_inventory')
        self.assertEqual(summary['measured'], 1)
        self.assertTrue((self.work/'raw/Good.java').exists())
        self.assertFalse((self.work/'outside.java').exists())

    def test_whole_large_file_not_truncated_to_meet_disk_budget(self):
        summary = stream_tree(self.archive([('Large.java',b'x'*65000)]), self.row,
                              self.work, self.counter, Budget(1_000_000), 1000)
        self.assertEqual(summary['archive_status'], 'full_inventory')
        self.assertEqual(summary['not_measured_budget'], 1)
        self.assertEqual(summary['measured'], 0)
        self.assertFalse((self.work/'raw/Large.java').exists())

    def test_preserve_cache_and_account_actual_network_bytes(self):
        path = self.work/'raw.txt'
        disk = Budget(100)
        preserved_write(path,b'original',disk)
        preserved_write(path,b'original',disk)
        self.assertEqual(disk.used,8)
        with self.assertRaisesRegex(ValueError,'differs'):
            preserved_write(path,b'changed',disk)
        self.assertEqual(path.read_bytes(),b'original')
        record = {'body_bytes':0}
        budget = Budget(4)
        reader = LimitedReader(io.BytesIO(b'abcdef'),budget,record,100)
        self.assertEqual(reader.read(100),b'abcd')
        with self.assertRaisesRegex(ValueError,'Global'):
            reader.read(100)
        self.assertEqual(record['body_bytes'],4)
        self.assertEqual(budget.used,4)

    def test_empty_evidence_cannot_verify(self):
        self.assertFalse(verify(self.work,self.counter)['ok'])
        self.assertFalse(verify(self.work/'absent',self.counter)['ok'])

    def test_truncated_gzip_does_not_claim_complete_tree(self):
        reader=self.archive([('A.java',b'class A {}')])
        truncated=reader.stream.getvalue()[:-8]
        summary=stream_tree(LimitedReader(io.BytesIO(truncated),Budget(1_000_000),{'body_bytes':0},1_000_000),self.row,self.work,self.counter,Budget(1_000_000),1_000_000)
        self.assertFalse(summary['inventory_complete'])
        self.assertEqual(summary['archive_status'],'partial_inventory')

    def test_fixed_candidate_population_and_balanced_opening(self):
        rows = candidates(ROOT/'examples/asf_candidates.csv')
        self.assertEqual(len(rows),206)
        self.assertEqual([r['stratum'] for r in balanced(rows)[:6]],
                         ['maven','commons','other']*2)
        for path in ['/root/evil','root/../../evil','root']:
            with self.assertRaises(ValueError):
                native_path(path)


if __name__ == '__main__':
    unittest.main()
