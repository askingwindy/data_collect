import json
import tempfile
import unittest
from pathlib import Path

from datacollect.pipeline import validate_origin, write_once
from datacollect.preview import readback, sample
from datacollect.store import WORK, runtime_work
from datacollect.text import CounterTokens, clean, length_status, same_text


class TextTests(unittest.TestCase):
    def test_length_boundaries(self):
        self.assertEqual([length_status(n) for n in (31999, 32000, 32767, 32768)],
                         ['rejected', 'boundary', 'boundary', 'pending_review'])

    def test_post_anonymization_body_is_counted(self):
        text, note = clean(b'# alice@example.org\r\n# alice@example.org\r\nvalue = 12345678901\r\n')
        self.assertNotIn('alice@', text)
        self.assertEqual(text.count('ANON_EMAIL_1'), 2)
        self.assertIn('12345678901', text)
        self.assertNotIn('\r', text)
        self.assertEqual(note['anonymized_unique_values'], {'email': 1})

    def test_code_indentation_and_native_boundary(self):
        raw = b'def f():\n    return "\\n"\n\n'
        self.assertEqual(clean(raw)[0].encode(), raw)
        for bad in (b'\xff', b'\x00abc', b'   ', b'<html>error</html>',
                    b'version https://git-lfs.github.com/spec/v1\n'):
            with self.subTest(raw=bad), self.assertRaises((ValueError, UnicodeDecodeError)):
                clean(bad)

    def test_full_body_equality_not_length(self):
        self.assertTrue(same_text('abc\n', 'abc\n'))
        self.assertFalse(same_text('abc\n', 'abd\n'))
        self.assertEqual(len('abc\n'), len('abd\n'))
        self.assertEqual(json.loads('"a\\u0062c"'), json.loads('"abc"'))

    def test_rust_invalid_utf8_assertion_requires_matching_byte_input(self):
        sample = r'''#[tokio::test]
async fn decode_non_utf8() {
    let payload = b"{\"field\": \"bad byte \xE4\"}";
    assert_eq!(record.as_log()["field"], "bad byte �".into());
}'''
        self.assertEqual(clean(sample.encode(), 'Rust')[0], sample)
        for bad in (sample.replace('test]', 'main]'), sample.replace('non_utf8', 'ascii'),
                    sample.replace('field', 'other', 1), sample.replace('bad byte', 'other', 1),
                    sample.replace(r'\xE4', r'\x41'), sample.replace(r'\xE4', r'\xC3\xA9'),
                    sample.replace('�', '��'), sample.replace('assert_eq!', 'print!'),
                    sample.replace('assert_eq!', '}\nassert_eq!'), sample + '\n// damaged �'):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                clean(bad.encode(), 'Rust')
        with self.assertRaises(ValueError):
            clean(sample.encode(), 'C')
        with self.assertRaises(UnicodeDecodeError):
            clean(sample.encode().replace('�'.encode(), b'\xe4'), 'Rust')

    def test_c_scrub_documentation_requires_exact_example(self):
        sample = r'''/*
 *  call-seq:
 *    scrub(replacement) -> result
 *  Replaces each invalid byte sequence
 *  (by default, <tt>"�"</tt> for a Unicode encoding, <tt>'?'</tt> otherwise):
 *
 *    "abc\x81\x81xyz".scrub  # => "abc��xyz"
 */'''
        self.assertEqual(clean(sample.encode(), 'C')[0], sample)
        for bad in (sample.replace('scrub(', 'escape('), sample.replace('invalid byte sequence', 'text'),
                    sample.replace('�"</tt>', '?"</tt>'), sample.replace(r'\x81', r'\x41', 1),
                    sample.replace(r'\x81\x81', r'\xC3\xA9'), sample.replace('abc��', 'def��'),
                    sample.replace('��', '�'), sample.replace('��', '���'),
                    sample.replace('.scrub', '.inspect'), sample.replace('*/', ''), sample + '\n// damaged �'):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                clean(bad.encode(), 'C')
        with self.assertRaises(ValueError):
            clean(sample.encode(), 'Rust')

    def test_origin_is_original_path(self):
        row = {'channel': 'GitHub', 'kind': 'code', 'project': 'numpy/numpy', 'native_key': 'a.py',
               'url': 'https://raw.githubusercontent.com/numpy/numpy/main/a.py',
               'rights_url': 'https://github.com/numpy/numpy/blob/main/LICENSE.txt'}
        validate_origin(row)
        for url in ('https://example.com/a.py',
                    'https://raw.githubusercontent.com/other/project/main/a.py',
                    'https://raw.githubusercontent.com/numpy/numpy/main/A.py'):
            with self.subTest(url=url), self.assertRaises(ValueError):
                validate_origin(dict(row, url=url))

    def test_files_are_not_overwritten(self):
        WORK.mkdir(exist_ok=True)
        with tempfile.TemporaryDirectory(dir=runtime_work()) as directory:
            path = Path(directory) / 'body.txt'
            write_once(path, b'abc')
            write_once(path, b'abc')
            with self.assertRaises(ValueError):
                write_once(path, b'abd')
            self.assertEqual(path.read_bytes(), b'abc')

    def test_real_tokenizer_has_no_truncation_or_padding(self):
        counter = CounterTokens(WORK / 'models/qwen2.5.json')
        text = 'word ' * 33000
        expected = len(counter.tokenizer.encode(text, add_special_tokens=False).ids)
        self.assertEqual(counter.count(text), expected)
        self.assertGreaterEqual(expected, 32768)
        self.assertIsNone(counter.tokenizer.truncation)
        self.assertIsNone(counter.tokenizer.padding)

    def test_readback_detects_missing_duplicate_and_changed_count(self):
        class FixedCounter:
            def count(self, text):
                return 32768
        row = dict(item_id=1, channel='GitHub', project='example/project', domain='Testing',
                   primary_language='Python', token_count=32768, type='code', url='https://github.com/example/project')
        obj = sample(row, 'a\n"b"\\')
        with tempfile.TemporaryDirectory(dir=runtime_work()) as directory:
            path = Path(directory) / 'data.jsonl'
            path.write_text(json.dumps(obj) + '\n', encoding='utf-8')
            _, stats = readback(path, FixedCounter(), [obj])
            self.assertEqual(stats['rows'], 1)
            with self.assertRaises(ValueError):
                readback(path, FixedCounter(), [obj, obj])
            path.write_text((json.dumps(obj) + '\n') * 2, encoding='utf-8')
            with self.assertRaises(ValueError):
                readback(path, FixedCounter())
            obj['meta']['token_count'] = 32769
            path.write_text(json.dumps(obj) + '\n', encoding='utf-8')
            with self.assertRaises(ValueError):
                readback(path, FixedCounter())


if __name__ == '__main__':
    unittest.main()
