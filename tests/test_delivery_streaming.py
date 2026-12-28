"""Large Repo JSON output preserves ordinary JSON bytes, order, and checks."""
import io
import json
import unittest
from unittest.mock import Mock, patch

from datacollect import delivery


class StreamingDeliveryTests(unittest.TestCase):
    def record(self, text):
        return dict(id='fixed-id', text=text, meta=dict(source='来源🙂', nested=[{'a': 'quote"\\\n\t'}]))

    def test_large_repo_line_matches_json_dumps_byte_for_byte_at_escape_boundaries(self):
        # Place quotes, slashes, control characters and Unicode on both sides
        # of the encoder's character boundaries, including multi-byte UTF-8.
        boundary = 256 * 1024
        text = ('x' * (boundary - 3) + '"\\\n中文🙂\t\r\0\b\f\u2028\u2029') * 5
        obj = self.record(text)
        writes = []
        stream = Mock()
        stream.write.side_effect = writes.append
        with patch.object(delivery, 'validate_sample', side_effect=lambda obj, **kwargs: obj) as validate:
            delivery._write_sample_line(stream, dict(kind='repo'), obj)
        actual = ''.join(writes)
        self.assertEqual(actual, json.dumps(obj, ensure_ascii=False, separators=(',', ':')) + '\n')
        self.assertEqual(json.loads(actual), obj)
        self.assertEqual(tuple(json.loads(actual)), tuple(obj))
        self.assertLess(max(map(len, writes)), len(text))
        validate.assert_called_once_with(obj, formal=True, check_privacy=False)

    def test_small_repo_and_large_pr_keep_original_single_write(self):
        for kind, text in (('repo', 'small "中文"\n'), ('pr', 'x\n' * (1024 * 1024))):
            obj = self.record(text)
            stream = Mock()
            with self.subTest(kind=kind), \
                    patch.object(delivery, 'validate_sample', side_effect=lambda obj, **kwargs: obj):
                delivery._write_sample_line(stream, dict(kind=kind), obj)
            stream.write.assert_called_once_with(
                json.dumps(obj, ensure_ascii=False, separators=(',', ':')) + '\n')

    def test_validation_failure_precedes_any_output(self):
        stream = io.StringIO()
        with patch.object(delivery, 'validate_sample', side_effect=ValueError('invalid source')):
            with self.assertRaisesRegex(ValueError, 'invalid source'):
                delivery._write_sample_line(stream, dict(kind='repo'), self.record('x' * (2 * 1024 * 1024)))
        self.assertEqual(stream.getvalue(), '')

    def test_qualified_rows_reuses_original_verifier_before_constructing_delivery_record(self):
        row = dict(item_id=1, kind='repo')
        source = Mock(boundary={'raw_sha256': 'fixed'}, note={}, text='source text')
        store = Mock()
        with patch.object(delivery, 'qualified_sources', return_value=iter([(row, source)])), \
                patch.object(delivery, 'verify_original_input') as verify, \
                patch.object(delivery, 'file_counts', return_value={'other': 1}), \
                patch.object(delivery, 'formal_sample', return_value={'output': True}):
            self.assertEqual(list(delivery.qualified_rows(store, [], verify_original=True)),
                             [(row, {'output': True})])
        verify.assert_called_once_with(store, row, source.boundary)
