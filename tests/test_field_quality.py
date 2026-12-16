import tempfile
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

    def test_review_coverage_duplicate_and_missing_evidence(self):
        row = dict(clean_path='a', project='p', path='f', tokens='32000', quality='keep', reason='because', evidence='L1')
        self.assertEqual(validate_reviews([row],[row]), [])
        self.assertTrue(validate_reviews([row],[row,row]))
        self.assertTrue(validate_reviews([row,row],[row]))
        self.assertTrue(validate_reviews([row],[dict(row, evidence='')]))


if __name__ == '__main__':
    unittest.main()
