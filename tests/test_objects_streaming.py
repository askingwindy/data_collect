"""Large object APIs retain immutable-key and decoded-byte semantics."""
import gzip
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

from datacollect.objects import GZIP_MAGIC, STREAM_BYTES, Objects, content_md5


class StreamingObjectTests(unittest.TestCase):
    def test_file_and_unicode_text_roundtrip_without_whole_file_helpers(self):
        text = ('中文🙂e\u0301\n' * (STREAM_BYTES // 12 + 7))
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = root / 'source'
            source.write_text(text, encoding='utf-8')
            objects = Objects(root / 'objects')
            with patch.object(Path, 'read_bytes', side_effect=AssertionError('whole-file read')), \
                    patch.object(Path, 'write_bytes', side_effect=AssertionError('whole-file write')):
                self.assertEqual(objects.put_file('raw/1/1.bin', source), 'raw/1/1.bin')
                self.assertEqual(objects.put_text('text/aa/text.txt', text), 'text/aa/text.txt')
                for key in ('raw/1/1.bin', 'text/aa/text.txt'):
                    with objects.materialize_file(key) as decoded:
                        self.assertEqual(decoded.read_text(encoding='utf-8'), text)
                    self.assertFalse(decoded.exists())
            self.assertEqual(objects.read('raw/1/1.bin'), text.encode('utf-8'))
            self.assertEqual(list(objects.root.glob('.reading-*')), [])
            self.assertEqual(list(objects.root.glob('.encoding-*')), [])
            self.assertEqual(list((objects.root / 'raw/1').glob('.writing-*')), [])

    def test_plain_and_legacy_gzip_conflicts_compare_decoded_bytes_without_overwrite(self):
        data = b'legacy source line\n' * 100
        with TemporaryDirectory() as tmp:
            objects = Objects(tmp)
            source = Path(tmp) / 'source'
            source.write_bytes(data)
            for name, stored in (('plain', data), ('gzip', gzip.compress(data))):
                key = f'raw/1/{name}.bin'
                target = objects.root / key
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(stored)
                objects.put_file(key, source)
                self.assertEqual(target.read_bytes(), stored)
                source.write_bytes(data + b'changed')
                with self.assertRaisesRegex(ValueError, 'Object readback differs'):
                    objects.put_file(key, source)
                self.assertEqual(target.read_bytes(), stored)
                source.write_bytes(data)
            self.assertEqual(list((objects.root / 'raw/1').glob('.writing-*')), [])
            self.assertEqual(list(objects.root.glob('.reading-*')), [])

    def test_streaming_gzip_fallback_and_non_text_magic_bytes(self):
        data = b'raw source line\n' * 200
        with TemporaryDirectory() as tmp:
            objects = Objects(tmp)
            source = Path(tmp) / 'source'
            source.write_bytes(data)
            with patch('datacollect.objects._zstd', None):
                objects.put_file('raw/1/gzip.bin', source)
                self.assertTrue((objects.root / 'raw/1/gzip.bin').read_bytes().startswith(GZIP_MAGIC))
                with objects.materialize_file('raw/1/gzip.bin') as decoded:
                    self.assertEqual(decoded.read_bytes(), data)
            source.write_bytes(GZIP_MAGIC + b'not a gzip stream')
            objects.put_file('signatures/base/data.bin', source)
            with objects.materialize_file('signatures/base/data.bin') as decoded:
                self.assertEqual(decoded.read_bytes(), source.read_bytes())

    def test_oss_stream_upload_and_conflict_readback_preserve_original_and_cleanup(self):
        stored = {}
        bucket = Mock()

        def upload(key, stream, headers):
            self.assertEqual(headers['x-oss-forbid-overwrite'], 'true')
            data = b''.join(iter(lambda: stream.read(64 * 1024), b''))
            self.assertEqual(headers['Content-MD5'], content_md5(data))
            if key in stored:
                error = RuntimeError('existing')
                error.status = 409
                raise error
            stored[key] = data

        def download(key, target):
            Path(target).write_bytes(stored[key])

        bucket.put_object.side_effect = upload
        bucket.get_object_to_file.side_effect = download
        with TemporaryDirectory() as tmp:
            objects = Objects(tmp, bucket=bucket, prefix='evidence')
            source = Path(tmp) / 'source'
            source.write_bytes(b'original source\n' * 200)
            objects.put_file('raw/1/source.bin', source)
            original = stored['evidence/raw/1/source.bin']
            objects.put_file('raw/1/source.bin', source)
            source.write_bytes(b'other material\n' * 200)
            with self.assertRaisesRegex(ValueError, 'Object readback differs'):
                objects.put_file('raw/1/source.bin', source)
            self.assertEqual(stored['evidence/raw/1/source.bin'], original)
            self.assertEqual(list(objects.root.glob('.writing-*')), [])
            self.assertEqual(list(objects.root.glob('.reading-*')), [])

    def test_corrupt_compressed_read_and_failed_upload_remove_only_temporary_files(self):
        with TemporaryDirectory() as tmp:
            objects = Objects(tmp)
            target = objects.root / 'raw/1/broken.bin'
            target.parent.mkdir(parents=True)
            original = GZIP_MAGIC + b'broken stream'
            target.write_bytes(original)
            with self.assertRaises((OSError, EOFError)):
                with objects.materialize_file('raw/1/broken.bin'):
                    self.fail('corrupt gzip must not yield a file')
            self.assertEqual(target.read_bytes(), original)
            self.assertEqual(list(objects.root.glob('.reading-*')), [])
            objects.bucket = Mock()
            objects.bucket.put_object.side_effect = RuntimeError('offline')
            source = Path(tmp) / 'source'
            source.write_text('source')
            with self.assertRaisesRegex(OSError, 'OSS write failed'):
                objects.put_file('raw/1/new.bin', source)
            self.assertEqual(list(objects.root.glob('.writing-*')), [])
