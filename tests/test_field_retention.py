import json
import tempfile
import unittest
from pathlib import Path

from scripts.field_retention import align, compile_results, run
from scripts.field_quality import observe


class ConstantCounter:
    def count(self, text):
        return 33000


class FieldRetentionTests(unittest.TestCase):
    def fixture(self, folder, number=1):
        root = Path(folder)
        raw, final = root/f'{number}.raw', root/f'{number}.clean'
        body = f'original native object {number}\n'
        raw.write_text(body)
        final.write_text(body)
        panel = dict(cohort='trial', item_id=str(number), channel='test', project='project', path=f'f{number}.txt',
                     raw_path=str(raw), clean_path=str(final), raw_bytes=str(len(body.encode())), tokens='33000',
                     url='https://example.org/source', domain='Software Engineering', primary_language='text', type='source')
        proof = root/f'{number}.quality.json'
        proof.write_text(json.dumps(observe(panel, ConstantCounter())))
        quality = dict(clean_path=str(final), quality='keep', reason='independent technical review', tokens='33000',
                       project=panel['project'], path=panel['path'], raw_path=str(raw), evidence=str(proof)+'；L1')
        rights = dict(clean_path=str(final), rights='ready', reason='reviewed conditions')
        overlap = dict(clean_path=str(final), overlap='keep', reason='selected representative')
        return panel, quality, rights, overlap

    def test_resolved_path_alignment_and_duplicate_or_missing_rejected(self):
        with tempfile.TemporaryDirectory() as folder:
            p,q,r,o = self.fixture(folder)
            alias = str(Path(folder)/'..'/Path(folder).name/'1.clean')
            self.assertEqual(len(align([p],[dict(q,clean_path=alias)],[r],[o])),3)
            with self.assertRaisesRegex(ValueError,'duplicate'):
                align([p],[q,dict(q,clean_path=alias)],[r],[o])
            with self.assertRaisesRegex(ValueError,'coverage'):
                align([p],[],[r],[o])

    def test_same_path_replaced_body_or_missing_material_is_held(self):
        with tempfile.TemporaryDirectory() as folder:
            p,q,r,o = self.fixture(folder)
            proof = Path(folder) / 'evidence.json'
            r['evidence'] = str(proof)
            proof.write_text(json.dumps(dict(clean_path=p['clean_path'], source_url=p['url'],
                                             material_members=['LICENSE'])))
            original = Path(folder) / 'original.txt'
            original.write_bytes(Path(p['raw_path']).read_bytes())
            def decision():
                return compile_results([p],[q],[r],[o],ConstantCounter())[0][0]['retention']
            self.assertEqual(decision(), 'hold')
            (Path(folder)/'materials').mkdir()
            (Path(folder)/'materials'/'LICENSE').write_text('evidence')
            self.assertEqual(decision(), 'keep')
            for key in ('raw_path', 'clean_path'):
                Path(p[key]).write_bytes(original.read_bytes().replace(b'1', b'2'))
            self.assertEqual(decision(), 'hold')

    def test_review_for_another_native_path_cannot_be_reused(self):
        with tempfile.TemporaryDirectory() as folder:
            p,q,r,o = self.fixture(folder)
            r['path'] = 'other.c'
            result, kept = compile_results([p],[q],[r],[o],ConstantCounter())
            self.assertEqual(kept, [])
            self.assertIn('path differs from rights review', result[0]['anomalies'])

    def test_one_changed_body_does_not_stop_independent_object(self):
        with tempfile.TemporaryDirectory() as folder:
            one, two = self.fixture(folder), self.fixture(folder,2)
            Path(one[0]['clean_path']).write_text('changed final body\n')
            rows, objs = compile_results(*[[a[i] for a in (one,two)]for i in range(4)], ConstantCounter())
            self.assertEqual([r['retention']for r in rows],['hold','keep'])
            self.assertEqual([o['id']for o in objs],['field-2'])
            self.assertIn('clean(raw)', rows[0]['anomalies'])

    def test_intersection_and_exclusive_losses(self):
        with tempfile.TemporaryDirectory() as folder:
            one, two = self.fixture(folder), self.fixture(folder,2)
            one[1]['quality']='hold';one[2]['rights']='hold'
            two[1]['quality']='hold';two[2]['rights']='exclude'
            rows,objs = compile_results(*[[a[i]for a in (one,two)]for i in range(4)],ConstantCounter())
            self.assertEqual([r['exclusive_loss']for r in rows],['quality_hold','rights_exclude'])
            self.assertEqual(objs,[])

    def test_actual_jsonl_readback_and_preserve_different_output(self):
        with tempfile.TemporaryDirectory() as folder:
            fixture = self.fixture(folder)
            output = Path(folder)/'preview'
            summary = run(*[[r]for r in fixture],ConstantCounter(),output)
            self.assertEqual(summary['readback'],'passed')
            obj=json.loads((output/'data/part-000001.jsonl').read_text())
            self.assertEqual(obj['id'],'field-1')
            self.assertFalse(obj['meta']['cleaning_status']['deduplicated'])
            self.assertEqual(run(*[[r]for r in fixture],ConstantCounter(),output),summary)
            sentinel=output/'metadata.csv';sentinel.write_text('existing different material\n')
            with self.assertRaisesRegex(ValueError,'preserved'):
                run(*[[r]for r in fixture],ConstantCounter(),output)
            self.assertEqual(sentinel.read_text(),'existing different material\n')

    def test_exact_same_final_body_cannot_contribute_twice(self):
        with tempfile.TemporaryDirectory() as folder:
            one,two=self.fixture(folder),self.fixture(folder,2)
            body=Path(one[0]['raw_path']).read_text()
            Path(two[0]['raw_path']).write_text(body);Path(two[0]['clean_path']).write_text(body)
            Path(two[1]['evidence'].split('；')[0]).write_text(json.dumps(observe(two[0], ConstantCounter())))
            rows,objs=compile_results(*[[a[i]for a in (one,two)]for i in range(4)],ConstantCounter())
            self.assertEqual(len(objs),1)
            self.assertIn('exactly equals',rows[1]['anomalies'])

    def test_missing_malformed_or_wrong_quality_evidence_isolates_one_object(self):
        with tempfile.TemporaryDirectory() as folder:
            one,two=self.fixture(folder),self.fixture(folder,2)
            for bad in ('', 'missing.json；L1', two[1]['evidence']):
                one[1]['evidence']=bad
                rows,objs=compile_results(*[[a[i]for a in (one,two)]for i in range(4)],ConstantCounter())
                self.assertEqual([r['retention']for r in rows],['hold','keep'])
                self.assertEqual(len(objs),1)

    def test_decoded_metadata_privacy_isolated_before_readback(self):
        with tempfile.TemporaryDirectory() as folder:
            one,two=self.fixture(folder),self.fixture(folder,2)
            one[0]['url']='https://example.org/?phone: 13800138000'
            rows,objs=compile_results(*[[a[i]for a in (one,two)]for i in range(4)],ConstantCounter())
            self.assertEqual([r['retention']for r in rows],['hold','keep'])
            self.assertIn('labelled_identifier',rows[0]['anomalies'])


if __name__ == '__main__':
    unittest.main()
