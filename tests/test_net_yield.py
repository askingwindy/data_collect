import csv
import tempfile
import unittest
from pathlib import Path

from scripts.net_yield import canonical_upstream, collect, emit
from datacollect.store import ROOT,WORK


class NetYieldTests(unittest.TestCase):
    def setUp(self):
        (WORK/'net/rollup/tests').mkdir(parents=True,exist_ok=True)
        self.temp=tempfile.TemporaryDirectory(dir=WORK/'net/rollup/tests')
        self.base=Path(self.temp.name)
        self.addCleanup(self.temp.cleanup)

    def write(self,channel,projects,items):
        directory=self.base/channel
        directory.mkdir(parents=True,exist_ok=True)
        for name,rows,minimum in [('projects',projects,['project','upstream','status','large_count','sampled_count','long_count']),
                                   ('items',items,['project','upstream','path','raw_path','clean_path','raw_bytes','tokens'])]:
            fields=sorted(set(minimum)|{k for r in rows for k in r})
            with (directory/(name+'.csv')).open('w',newline='') as stream:
                writer=csv.DictWriter(stream,fieldnames=fields)
                writer.writeheader();writer.writerows(rows)

    def item(self,channel='pypi',name='project',tokens=40000):
        folder=self.base/'evidence'/channel/name
        folder.mkdir(parents=True,exist_ok=True)
        raw=folder/'raw.txt';raw.write_bytes(b'native complete body\n')
        body=folder/'body.clean.txt';body.write_bytes(raw.read_bytes())
        return dict(project=name,upstream='https://www.GitHub.com/Owner/Repo.GIT/',path='source/native.py',
                    raw_path=raw.relative_to(ROOT).as_posix(),clean_path=body.relative_to(ROOT).as_posix(),raw_bytes=raw.stat().st_size,tokens=tokens,license='MIT')

    def project(self,**overrides):
        row=dict(project='project',upstream='github.com/owner/repo',status='archive_scanned',large_count=1,sampled_count=1,long_count=1)
        row.update(overrides)
        return row

    def test_canonical_uses_protocol_case_www_and_git_suffix(self):
        self.assertEqual(canonical_upstream('https://www.GitHub.com/Owner/Repo.GIT/'),'github.com/owner/repo')
        self.assertEqual(canonical_upstream('git@github.com:Owner/Repo.git'),'github.com/owner/repo')
        self.assertEqual(canonical_upstream('https://cran.r-project.org/?package=X'),'cran.r-project.org?package=x')

    def test_complete_count_and_byte_band_preserve_paths(self):
        item=self.item()
        self.write('pypi',[self.project()],[item])
        summary,projects,items=collect(self.base,channels=('pypi',),expected_projects=1)
        self.assertTrue(summary['ledger_consistent'])
        self.assertTrue(summary['measurement_complete'])
        self.assertEqual(summary['raw_byte_bands']['<128000']['long_count'],1)
        self.assertEqual(items[0]['clean_path'],item['clean_path'])
        self.assertEqual(summary['concentration']['top1']['share'],1)
        emit(self.base/'output',summary,projects,items)
        self.assertTrue((self.base/'output/summary.json').is_file())

    def test_missing_rows_and_raw_size_mismatch_never_report_complete(self):
        item=self.item();item['raw_bytes']=999
        self.write('pypi',[self.project(sampled_count=2,large_count=2)],[item])
        summary,_,_=collect(self.base,channels=('pypi',),expected_projects=1)
        self.assertFalse(summary['measurement_complete'])
        self.assertIn('raw_size_mismatch',{e['kind'] for e in summary['errors']})
        self.assertIn('project_item_count_mismatch',{e['kind'] for e in summary['errors']})

    def test_unknown_failed_count_is_not_genuine_zero(self):
        item=self.item();item['tokens']='';item['clean_path']=''
        self.write('pypi',[self.project(long_count=0)],[item])
        summary,projects,_=collect(self.base,channels=('pypi',),expected_projects=1)
        self.assertEqual(summary['zero_long_projects_in_fully_measured_frame'],0)
        self.assertEqual(summary['unknown_or_incomplete_projects'],1)
        self.assertFalse(summary['measurement_complete'])
        self.assertFalse(projects[0]['fully_measured_in_declared_frame'])

    def test_maven_sampled_column_counts_successes_while_failed_rows_remain(self):
        item=self.item(channel='maven')
        item['tokens']='';item['clean_path']='';item['status']='failed'
        self.write('maven',[self.project(status='partial',sampled_count=0,long_count=0,failed_count=1)],[item])
        summary,_,_=collect(self.base,channels=('maven',),expected_projects=1)
        self.assertNotIn('project_item_count_mismatch',{e['kind'] for e in summary['errors']})
        self.assertFalse(summary['measurement_complete'])
        self.assertEqual(summary['zero_long_projects_in_fully_measured_frame'],0)

    def test_duplicate_upstream_and_manual_family_override(self):
        self.write('pypi',[self.project(large_count=0,sampled_count=0,long_count=0)],[])
        self.write('maven',[self.project(large_count=0,sampled_count=0,long_count=0,status='complete')],[])
        summary,_,_=collect(self.base,channels=('pypi','maven'),expected_projects=1)
        self.assertEqual(summary['unique_upstreams'],1)
        self.assertFalse(summary['ledger_consistent'])
        summary,projects,_=collect(self.base,channels=('pypi','maven'),expected_projects=1,
                                   identities={('maven','project'):'https://github.com/another/actual-project.git'})
        self.assertEqual(summary['unique_upstreams'],2)
        self.assertTrue(summary['measurement_complete'])
        self.assertEqual(projects[1]['identity_basis'],'manual_override')
        self.assertEqual(summary['zero_long_projects_in_fully_measured_frame'],2)


if __name__=='__main__':
    unittest.main()
