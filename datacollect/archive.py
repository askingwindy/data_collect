"""Stream validation for gzip-compressed tar archives."""
import gzip
from hashlib import sha256
import json
import os
from pathlib import Path
import tempfile


class StrictGzipReader:
    """Validate compressed EOF/CRC and conventional two-block tar terminator."""
    def __init__(self, raw):
        self.stream=gzip.GzipFile(fileobj=raw, mode='rb')
        self.tail=b''
        self.bytes=0

    def read(self,n=-1):
        body=self.stream.read(n)
        self.bytes+=len(body)
        self.tail=(self.tail+body)[-1024:]
        return body

    def finish(self):
        while self.read(65536):
            pass
        if self.bytes<1024 or self.tail!=b'\0'*1024:
            raise ValueError('Missing conventional complete tar end blocks')


class ArchiveCopy:
    """Keep a bounded copy while the normal gzip/tar reader validates a large batch."""

    def __init__(self, response):
        self.response = response
        self.data = bytearray()

    def read(self, size):
        block = self.response.read(size)
        self.data.extend(block)
        return block

    @staticmethod
    def slot(work, url):
        # Fixed space for eight recent pinned exports. A collision is a cache miss.
        key = sha256(url.encode()).digest()
        return Path(work) / 'archive-cache' / f'{key[0] % 8}.bin', key

    def publish(self, work, url, attempt):
        path, key = self.slot(work, url)
        temporary = None
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as output:
                temporary = Path(output.name)
                output.write(key + attempt.to_bytes(8, 'big'))
                output.write(self.data)
            os.replace(temporary, path)
        except OSError:
            if temporary is not None:
                temporary.unlink(missing_ok=True)

    @classmethod
    def load(cls, store, url, first, max_size):
        path, key = cls.slot(store.work, url)
        try:
            with path.open('rb') as stream:
                if stream.read(32) != key:
                    return
                attempt = int.from_bytes(stream.read(8), 'big')
                if not 0 < attempt < first['attempt_id']:
                    return
                rows = store.query("SELECT item_id,bytes_in,boundary_note FROM data_collection_attempt "
                                   "WHERE attempt_id=%s AND requests=1", (attempt,))
                if not rows or rows[0]['item_id'] == first['item_id']:
                    return
                size = rows[0]['bytes_in']
                if not 0 < size <= max_size:
                    return
                proof = json.loads(rows[0]['boundary_note'] or '{}')
                if (not isinstance(proof, dict) or proof.get('final_url') != url or proof.get('archive_attempt_id') != attempt
                        or proof.get('compressed_bytes') != size):
                    return
                payload = stream.read(size + 1)
                if len(payload) != size or sha256(payload).hexdigest() != proof.get('archive_sha256'):
                    return
        except (OSError, ValueError):
            return
        fields = ('origin', 'final_url', 'archive_root', 'compressed_bytes', 'content_length',
                  'archive_attempt_id', 'archive_sha256', 'retrieval')
        if all(name in proof for name in fields):
            return payload, {name: proof[name] for name in fields}
