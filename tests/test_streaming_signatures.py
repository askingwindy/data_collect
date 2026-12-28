"""Bit-exact signature comparison across token, window, and sorted-run boundaries."""
from hashlib import blake2b
import random
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import numpy as np

from datacollect import signatures


class StreamingSignaturesTests(unittest.TestCase):
    def test_signature_bytes_match_existing_path_across_comments_imports_and_multiline_strings(self):
        examples = [
            ('', 'Python'), (' \n\t', 'Text'), ('one two three four', 'Text'),
            ('import only_import\n# only a comment\n', 'Python'),
            ('# one\nimport abc\nvalue = "SELECT * FROM customers"\n', 'Python'),
            ('from mod import func\ndef function():\n    """multiline\ntext quoted string"""\n    return 0x42\n', 'Python'),
            ('// note\n#include <x.h>\nconst char *s = "/*inside string*/";\n/* multiple\nlines */\n', 'C++'),
            ('let café = "中文🙂\\\" and \\\\ bytes";\nlet other = café + 1.5e-10;\n', 'Rust'),
            ('/* comment */\nimport module;\nSELECT a::type FROM table_name WHERE a >= 10;\n', 'SQL'),
            ('quoted = "' + '中文🙂abc\n' * 600 + '"\n', 'Text'),
        ]
        for text, language in examples:
            with self.subTest(language=language, text=text[:60]):
                with patch.object(signatures, 'STREAM_SIGNATURE_CHARS', len(text) + 1):
                    expected = signatures.signature(text, language)
                for block_size in (1, 4, 19, 20, 31, 97):
                    with patch.object(signatures, 'STREAM_SIGNATURE_CHARS', 0), \
                            patch.object(signatures, 'GRAM_BLOCK_VALUES', block_size):
                        actual = signatures.signature(text, language)
                    self.assertEqual(actual, expected, f'block_size={block_size}')

    def test_all_rolling_windows_match_short_and_block_boundary_cases(self):
        rng = random.Random(123)
        for width in (1, 5, 20):
            for count in (0, 1, width - 1, width, width + 1, 73):
                tokens = [f'token-{rng.randrange(17)}' for _ in range(count)]
                hashed = [int.from_bytes(blake2b(token.encode(), digest_size=8).digest(), 'big') for token in tokens]
                expected = signatures._grams(tokens, width)
                for block_size in (1, 3, 17, 64):
                    with patch.object(signatures, 'GRAM_BLOCK_VALUES', block_size):
                        actual = np.concatenate(list(signatures._gram_blocks(hashed, width)))
                    np.testing.assert_array_equal(actual, expected)

    def test_rare_fragments_exclude_duplicates_across_sorted_blocks_and_keep_unsigned_order(self):
        values = np.asarray([0, 0, 1, 2, 3, 3, 4, 2 ** 63 + 5, 2 ** 64 - 1] + list(range(10, 90)), dtype=np.uint64)
        fragments, counts = np.unique(values, return_counts=True)
        expected = fragments[counts == 1][:32].astype('>u8').tobytes()
        rng = np.random.default_rng(7)
        rng.shuffle(values)
        for block_size in (1, 2, 7, 19, 64):
            with patch.object(signatures, 'GRAM_BLOCK_VALUES', block_size):
                actual = signatures._stream_fragments(
                    values[offset:offset + block_size] for offset in range(0, len(values), block_size))
            self.assertEqual(actual, expected)

    def test_modular_band_minima_match_existing_unique_gram_path(self):
        values = np.asarray([0, 0, 1, 2 ** 63, 2 ** 64 - 1, 7, 7, 19], dtype=np.uint64)
        expected = signatures._bands(np.unique(values), 14)
        for block_size in (1, 3, 20):
            actual = signatures._stream_bands(
                (values[offset:offset + block_size] for offset in range(0, len(values), block_size)), 14)
            self.assertEqual(actual, expected)

    def test_large_path_does_not_materialize_findall_and_removes_fragment_files_on_failure(self):
        text = 'value = 123\n' * 500
        with patch.object(signatures, 'STREAM_SIGNATURE_CHARS', 0), \
                patch.object(signatures, 'words', side_effect=AssertionError('global word list')):
            actual = signatures.signature(text, 'Python')
        self.assertTrue(actual.startswith(signatures.SIGNATURE_TAG))
        with TemporaryDirectory() as root:
            def failed_blocks():
                yield np.asarray([1, 2, 3], dtype=np.uint64)
                raise OSError('failed stream')

            temporary_directory = signatures.tempfile.TemporaryDirectory
            with patch.object(signatures.tempfile, 'TemporaryDirectory',
                              side_effect=lambda **kwargs: temporary_directory(**kwargs)), \
                    patch('datacollect.store.runtime_work', return_value=Path(root)):
                with self.assertRaisesRegex(OSError, 'failed stream'):
                    signatures._stream_fragments(failed_blocks())
            self.assertEqual(list((Path(root) / 'signature-staging').iterdir()), [])

    def test_fragment_scratch_uses_configured_work_root(self):
        with TemporaryDirectory() as root, patch.dict('os.environ', DATACOLLECT_WORK_ROOT=root):
            original = signatures.tempfile.TemporaryDirectory
            parents = []

            def temporary(**kwargs):
                parents.append(Path(kwargs['dir']))
                return original(**kwargs)

            with patch.object(signatures.tempfile, 'TemporaryDirectory', side_effect=temporary):
                signatures._stream_fragments([np.asarray([1, 2], dtype=np.uint64)])
            self.assertEqual(parents, [Path(root).resolve() / 'signature-staging'])
            self.assertEqual(list(parents[0].iterdir()), [])

    def test_small_path_creates_no_temporary_fragment_files(self):
        with patch.object(signatures.tempfile, 'TemporaryDirectory', side_effect=AssertionError('small object IO')):
            signatures.signature('value = other + 1\n', 'Python')
