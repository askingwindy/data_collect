"""Concurrent index backup must still publish state.json last."""
import io
from hashlib import sha256
from pathlib import Path
import tempfile
import threading
import time
import unittest

from datacollect.objects import Objects
from datacollect.signature_index import BASE, BUCKETS


class Bucket:
    def __init__(self, delay=0.02, fail=None):
        self.objects = {}
        self.delay = delay
        self.fail = fail
        self.lock = threading.Lock()
        self.current = 0
        self.peak = 0
        self.order = []

    def object_exists(self, key):
        return key in self.objects

    def get_object(self, key):
        return io.BytesIO(self.objects[key])

    def put_object(self, key, stream, headers=None):
        with self.lock:
            self.current += 1
            self.peak = max(self.peak, self.current)
            self.order.append(key)
        try:
            time.sleep(self.delay)
            data = stream.read()
            if self.fail == key:
                raise OSError('synthetic upload interruption')
            with self.lock:
                self.objects[key] = data
        finally:
            with self.lock:
                self.current -= 1


class BackupConcurrencyTests(unittest.TestCase):
    def test_checksum_uploads_run_concurrently_and_state_is_last(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            checksums = {}
            for i, name in enumerate(BUCKETS):
                data = (f'bucket-{i}'.encode() * (i + 1))
                (root / name).write_bytes(data)
                checksums[name] = sha256(data).hexdigest()
            (root / 'state.json').write_text('{"checksums":{}}')
            bucket = Bucket()
            objects = Objects(root, bucket, 'corpus')
            objects.backup_index(root, checksums)
            self.assertGreater(bucket.peak, 1)
            self.assertEqual(bucket.order[-1], f'corpus/{BASE}/state.json')
            self.assertEqual(len(bucket.objects), len(BUCKETS) + 1)

    def test_interrupted_upload_does_not_publish_state(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            checksums = {}
            for i, name in enumerate(BUCKETS):
                data = (f'bucket-{i}'.encode() * (i + 1))
                (root / name).write_bytes(data)
                checksums[name] = sha256(data).hexdigest()
            state = '{"checksums":{}}'
            (root / 'state.json').write_text(state)
            bucket = Bucket(delay=0.001, fail=f'corpus/{BASE}/{BUCKETS[3]}')
            objects = Objects(root, bucket, 'corpus')
            with self.assertRaises(OSError):
                objects.backup_index(root, checksums)
            self.assertNotIn(f'corpus/{BASE}/state.json', bucket.objects)
            bucket.fail = None
            objects.backup_index(root, checksums)
            self.assertIn(f'corpus/{BASE}/state.json', bucket.objects)
            self.assertEqual(bucket.order[-1], f'corpus/{BASE}/state.json')


if __name__ == '__main__':
    unittest.main()
