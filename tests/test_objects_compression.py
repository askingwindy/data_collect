"""Transparent zstd/gzip object compression and verify_pairs --interval tests."""
import gzip
import io
import os
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

from datacollect.objects import GZIP_MAGIC, ZSTD_MAGIC, Objects, content_md5


class ObjectsCompressionTests(unittest.TestCase):
    def test_compresses_text_prefixes_and_round_trips_byte_exact(self):
        sample = ('def compute(value, factor):\n    return value * factor + 42\n' * 120).encode('utf-8')
        with TemporaryDirectory() as tmp:
            objs = Objects(tmp)
            for key in ('raw/1/1.bin', 'rights/1/1.txt', 'text/ab/abcd.txt', 'pairs/1-2/deadbeef.json'):
                objs.put(key, sample)
                on_disk = (objs.root / key).read_bytes()
                self.assertTrue(on_disk.startswith(ZSTD_MAGIC), f'{key} was not zstd-compressed')
                self.assertLess(len(on_disk) * 3, len(sample), f'{key} ratio < 3x')
                self.assertEqual(objs.read(key), sample)

    def test_mixed_legacy_plaintext_gzip_and_zstd_read_compatibly(self):
        sample = (b'legacy code line;\n' * 50)
        with TemporaryDirectory() as tmp:
            objs = Objects(tmp)
            plain_path = objs.root / 'raw/1/plain.bin'
            plain_path.parent.mkdir(parents=True, exist_ok=True)
            plain_path.write_bytes(sample)

            gz_path = objs.root / 'raw/1/gz.bin'
            gz_path.write_bytes(gzip.compress(sample))
            self.assertTrue(gz_path.read_bytes().startswith(GZIP_MAGIC))

            objs.put('raw/1/zst.bin', sample)
            self.assertEqual(objs.read('raw/1/plain.bin'), sample)
            self.assertEqual(objs.read('raw/1/gz.bin'), sample)
            self.assertEqual(objs.read('raw/1/zst.bin'), sample)

    def test_opt_out_small_payload_and_non_text_prefixes_stay_plaintext(self):
        sample = (b'x = 1234567890\n' * 40)
        with TemporaryDirectory() as tmp:
            objs = Objects(tmp)
            with patch.dict(os.environ, DATACOLLECT_COMPRESS_OBJECTS='0'):
                objs.put('raw/1/plain.bin', sample)
            self.assertEqual((objs.root / 'raw/1/plain.bin').read_bytes(), sample)

            objs.put('raw/1/tiny.bin', b'tiny payload')
            self.assertEqual((objs.root / 'raw/1/tiny.bin').read_bytes(), b'tiny payload')

            objs.put('delivery/b1/part-000.jsonl', sample)
            self.assertEqual((objs.root / 'delivery/b1/part-000.jsonl').read_bytes(), sample)

    def test_oss_content_md5_matches_stored_bytes_and_409_checks_plaintext(self):
        sample = (b'alpha = beta + gamma\n' * 80)
        stored_blobs = {}
        bucket = Mock()

        def put_object(full_key, data, headers):
            assert headers['Content-MD5'] == content_md5(data)
            if full_key in stored_blobs:
                err = RuntimeError('already exists')
                err.status = 409
                raise err
            stored_blobs[full_key] = data

        bucket.put_object.side_effect = put_object
        bucket.get_object.side_effect = lambda full_key: io.BytesIO(stored_blobs[full_key])

        objs = Objects('/unused', bucket=bucket, prefix='corp')
        objs.put('text/aa/sample.txt', sample)
        self.assertTrue(stored_blobs['corp/text/aa/sample.txt'].startswith(ZSTD_MAGIC))
        # Repeat same key -> 409 conflict succeeds because decompressed plaintext matches.
        objs.put('text/aa/sample.txt', sample)
        # Same key with different plaintext -> raises ValueError.
        with self.assertRaisesRegex(ValueError, 'Object readback differs'):
            objs.put('text/aa/sample.txt', sample + b'modified')

    def test_dev_mixed_encoding_idempotent_put_and_conflict(self):
        sample = (b'def mixed_mode(x):\n    return x + 1\n' * 40)
        with TemporaryDirectory() as tmp:
            objs = Objects(tmp)
            target = objs.root / 'raw/7/1.bin'
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(sample)
            # Legacy plaintext on disk, compressed write enabled: same plaintext succeeds idempotently.
            self.assertEqual(objs.put('raw/7/1.bin', sample), 'raw/7/1.bin')
            # Different plaintext raises Object readback differs.
            with self.assertRaisesRegex(ValueError, 'Object readback differs'):
                objs.put('raw/7/1.bin', sample + b'# changed\n')

    def test_non_text_prefixes_do_not_decompress_magic_bytes(self):
        with TemporaryDirectory() as tmp:
            objs = Objects(tmp)
            for name, payload in (('b00.bin', GZIP_MAGIC + b'\x00\x01\x02not-gzip' * 50),
                                  ('b01.bin', ZSTD_MAGIC + b'\x00\x01\x02not-zstd' * 50)):
                key = f'signatures/base/{name}'
                objs.put(key, payload)
                self.assertEqual((objs.root / key).read_bytes(), payload)
                self.assertEqual(objs.read(key), payload)


class VerifyPairsIntervalTests(unittest.TestCase):
    def test_verify_pairs_rejects_non_positive_interval(self):
        for bad in ('0', '-1', 'nan', 'inf', '-inf'):
            proc = subprocess.run(
                [sys.executable, 'scripts/verify_pairs.py', f'--interval={bad}'],
                capture_output=True, text=True,
            )
            self.assertNotEqual(proc.returncode, 0)
            self.assertIn('positive interval', proc.stderr)


if __name__ == '__main__':
    unittest.main()
