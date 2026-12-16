import io
import tarfile
import tempfile
import unittest
from pathlib import Path

from scripts.measure_design import BASE, eligible, measure_project, summarize, recount_document_examples
from datacollect.store import ROOT


class DesignMeasurementTests(unittest.TestCase):
    def test_natural_boundaries_reject_nested_and_different_extension(self):
        self.assertTrue(eligible('python','peps-main/peps/pep-0008.rst'))
        self.assertFalse(eligible('python','peps-main/peps/pep-0008/appendix.rst'))
        self.assertFalse(eligible('python','peps-main/peps/pep-summary.rst'))
        self.assertTrue(eligible('rust','rfcs-main/text/0001-native.md'))
        self.assertFalse(eligible('rust','rfcs-main/text/nested/0001-native.md'))
        self.assertTrue(eligible('golang','proposal-master/design/native.markdown'))
        self.assertFalse(eligible('golang','proposal-master/design/native/example.md'))

    def test_local_replacement_example_count_keeps_global_cleaning_failure(self):
        (BASE/'tests').mkdir(parents=True,exist_ok=True)
        with tempfile.TemporaryDirectory(dir=BASE/'tests') as folder:
            base=Path(folder)
            raw=('\n'*76 + '\ufffd (REPLACEMENT CHARACTER)' + '\n'*58 + 'test \ufffd\n').encode()
            with tarfile.open(base/'python.tar.gz','w:gz') as archive:
                member=tarfile.TarInfo('peps-main/peps/pep-3117.rst')
                member.size=len(raw)
                archive.addfile(member,io.BytesIO(raw))
            class Tokens:
                def count(self,text):
                    self.asserted_text=text
                    return 19
            counter=Tokens()
            rows,_=measure_project('python',base,counter)
            self.assertEqual(rows[0]['status'],'measurement_failed')
            reviews=recount_document_examples(base,rows,counter)
            self.assertEqual(rows[0]['status'],'counted_only_cleaning_rejected')
            self.assertFalse(rows[0]['cleaning_passed'])
            self.assertEqual(rows[0]['cleaning_failure']['status'],'measurement_failed')
            self.assertEqual(rows[0]['tokens'],19)
            self.assertIn('\ufffd',counter.asserted_text)
            self.assertFalse(list(base.rglob('*.clean.txt')))
            # A file with a known path must not force a failed result on a valid source.
            self.assertEqual(recount_document_examples(base,[dict(rows[0],status='length_measured_pending_review')],None),[])
            with tarfile.open(base/'python.tar.gz','w:gz') as archive:
                member.size=len(raw)+1
                archive.addfile(member,io.BytesIO(b'\n'+raw))
            failed=dict(project='python',path=member.name,**rows[0]['cleaning_failure'])
            self.assertEqual(recount_document_examples(base,[failed],None),[])
            with self.assertRaisesRegex(ValueError, 'differs from stored evidence'):
                recount_document_examples(base,rows,None)

    def test_small_document_can_reach_length_failure_continues_and_retry_is_offline(self):
        (BASE/'tests').mkdir(parents=True,exist_ok=True)
        with tempfile.TemporaryDirectory(dir=BASE/'tests') as folder:
            base=Path(folder)
            bodies={'peps-main/peps/pep-0001.rst':b'long content\n',
                    'peps-main/peps/pep-0002.rst':b'short content\n',
                    'peps-main/peps/pep-0003.rst':b'bad\x00content\n',
                    'peps-main/LICENSE':b'License evidence\n',
                    'peps-main/peps/nested/pep-0004.rst':b'not eligible\n'}
            with tarfile.open(base/'python.tar.gz','w:gz') as archive:
                for name,data in bodies.items():
                    m=tarfile.TarInfo(name)
                    m.size=len(data)
                    archive.addfile(m,io.BytesIO(data))
            class Tokens:
                def count(self,text):
                    return 40000 if text.startswith('long') else 4
            rows,licenses=measure_project('python',base,Tokens())
            self.assertEqual(len(rows),3)
            self.assertEqual([r['status'] for r in rows],['length_measured_pending_review','length_measured_pending_review','measurement_failed'])
            self.assertEqual(len(list((base/'samples').rglob('*.clean.txt'))),1)
            self.assertTrue((ROOT/rows[0]['raw_path']).is_file())
            self.assertEqual(len(licenses),1)
            repeated,_=measure_project('python',base,None)
            self.assertEqual(rows,repeated)
            summary=summarize(base,rows,{'python':licenses})
            self.assertEqual(summary['long_below_64000_bytes'],1)
            self.assertEqual(summary['documents'],3)
            self.assertEqual(summary['network_requests_by_this_script'],0)


if __name__=='__main__':
    unittest.main()
