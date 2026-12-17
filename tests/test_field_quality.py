import tempfile
import json
import unittest
from pathlib import Path

from scripts.field_quality import literal_overlaps, observe, validate_reviews


class FieldQualityTests(unittest.TestCase):
    def test_reports_change_and_counts_final_without_deciding_quality(self):
        class Counter:
            def count(self, text):
                return len(text)
        with tempfile.TemporaryDirectory() as folder:
            raw, final = Path(folder)/'raw', Path(folder)/'clean'
            raw.write_bytes(b'def f(x):\r\n    return x\r\n')
            final.write_text('def f(x):\n    return x + 1\n')
            row = dict(raw_path=str(raw), clean_path=str(final), project='p', path='f.py')
            result = observe(row, Counter())
            self.assertEqual(result['tokens'], len(final.read_text()))
            self.assertEqual(result['changes'][0]['final'], [2, 2])
            self.assertNotIn('quality', result)

    def test_literal_equality_and_readable_common_block(self):
        with tempfile.TemporaryDirectory() as folder:
            a, b, c = [Path(folder)/name for name in ('a','b','c')]
            common = '\n'.join('specific_line_%d();' % n for n in range(40))
            a.write_text('a\n'+common+'\na end\n')
            b.write_text('b\n'+common+'\nb end\n')
            c.write_text(a.read_text())
            rows = [dict(clean_path=str(p), project='p') for p in (a,b,c)]
            result = literal_overlaps(rows)
            self.assertTrue(any(r['kind']=='exact' for r in result))
            block = next(r for r in result if r['kind']=='shared_literal_blocks')['blocks'][0]
            self.assertEqual(block['text'], common)
            self.assertEqual(block['left'], [2,41])

    def fixture(self, folder):
        raw, final, proof = [Path(folder)/name for name in ('raw','final','evidence.json')]
        raw.write_text('def f(x):\n    return x + 1\n'); final.write_text(raw.read_text())
        manifest = dict(clean_path=str(final), raw_path=str(raw), project='p', path='f.py')
        class Counter:
            def count(self, text): return len(text)
        proof.write_text(json.dumps(observe(manifest, Counter())))
        return manifest, dict(manifest, tokens=str(len(final.read_text())), quality='keep', reason='because', evidence=str(proof)+'；L1–2')

    def test_review_coverage_duplicate_and_missing_evidence(self):
        with tempfile.TemporaryDirectory() as folder:
            manifest,row = self.fixture(folder)
            self.assertEqual(validate_reviews([manifest],[row]), [])
            self.assertTrue(validate_reviews([manifest],[row,row]))
            self.assertTrue(validate_reviews([manifest,manifest],[row]))
            self.assertTrue(validate_reviews([manifest],[dict(row, evidence='')]))

    def test_wrong_object_tokens_source_and_invalid_json_evidence_rejected(self):
        with tempfile.TemporaryDirectory() as folder:
            manifest,row = self.fixture(folder)
            for field,value in [('project','other'),('path','other.py'),('tokens','99999'),
                                ('evidence','missing.json；L1'),('evidence',row['evidence'].replace('L1–2','L99999'))]:
                self.assertTrue(validate_reviews([manifest],[dict(row, **{field:value})]), field)
            proof = Path(row['evidence'].split('；')[0])
            for payload in ('[]','null'):
                proof.write_text(payload)
                self.assertTrue(validate_reviews([manifest],[row]))

    def test_replaced_body_invalidates_reading_evidence(self):
        with tempfile.TemporaryDirectory() as folder:
            manifest,row = self.fixture(folder)
            for field in ('raw_path','clean_path'):
                p=Path(manifest[field]);p.write_text(p.read_text().replace('+ 1','+ 2'))
            self.assertTrue(validate_reviews([manifest],[row]))


if __name__ == '__main__':
    unittest.main()
