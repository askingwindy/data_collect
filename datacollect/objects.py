"""Relative object keys shared by local files and the configured OSS prefix."""
from contextlib import contextmanager
from base64 import b64encode
import gzip
from hashlib import md5, file_digest
import json
from pathlib import Path
import os
import shutil
import tempfile

try:
    from compression import zstd as _zstd
except ImportError:
    _zstd = None

MULTIPART_BYTES = 64 * 1024 * 1024
COMPRESS_PREFIXES = ('raw/', 'rights/', 'text/', 'pairs/', 'proof/')
COMPRESS_MIN_BYTES = 256
ZSTD_MAGIC = b'\x28\xb5\x2f\xfd'
GZIP_MAGIC = b'\x1f\x8b'
STREAM_BYTES = 1024 * 1024


def production_storage():
    """Choose prod storage explicitly; an OSS error must never select local files."""
    value = os.getenv('DATACOLLECT_OBJECT_STORAGE', 'oss')
    if value not in ('local', 'oss'):
        raise ValueError('DATACOLLECT_OBJECT_STORAGE must be local or oss')
    return value


def _maybe_compress(key, data):
    if (os.getenv('DATACOLLECT_COMPRESS_OBJECTS', '1') == '0'
            or not key.startswith(COMPRESS_PREFIXES)
            or len(data) < COMPRESS_MIN_BYTES):
        return data
    if _zstd is not None:
        packed = _zstd.compress(data)
    else:
        packed = gzip.compress(data, compresslevel=6)
    return packed if len(packed) < len(data) else data


def _maybe_decompress(data):
    if data.startswith(ZSTD_MAGIC):
        if _zstd is None:
            raise RuntimeError('zstd-compressed object requires Python compression.zstd')
        return _zstd.decompress(data)
    if data.startswith(GZIP_MAGIC):
        return gzip.decompress(data)
    return data


def content_md5(data):
    return b64encode(md5(data, usedforsecurity=False).digest()).decode('ascii')


def _same_files(left, right):
    """Compare decoded object bytes without keeping a complete object in RAM."""
    with Path(left).open('rb') as a, Path(right).open('rb') as b:
        while True:
            first, second = a.read(STREAM_BYTES), b.read(STREAM_BYTES)
            if first != second:
                return False
            if not first:
                return True


def _copy_file(source, target):
    with Path(source).open('rb') as incoming, Path(target).open('wb') as outgoing:
        shutil.copyfileobj(incoming, outgoing, STREAM_BYTES)
        outgoing.flush()
        os.fsync(outgoing.fileno())


def _compressed_file(key, source, target):
    """Apply the existing prefix/size/benefit policy with streaming codecs."""
    if (os.getenv('DATACOLLECT_COMPRESS_OBJECTS', '1') == '0'
            or not key.startswith(COMPRESS_PREFIXES)
            or source.stat().st_size < COMPRESS_MIN_BYTES):
        return source
    packed = _zstd.open(target, 'wb') if _zstd is not None else gzip.open(target, 'wb', compresslevel=6)
    with source.open('rb') as incoming, packed as outgoing:
        shutil.copyfileobj(incoming, outgoing, STREAM_BYTES)
    # The compressor's footer is complete before publication/readback.
    with target.open('rb') as stream:
        os.fsync(stream.fileno())
    return target if target.stat().st_size < source.stat().st_size else source


def text_key(digest):
    name = digest.hex()
    return f'text/{name[:2]}/{name}.txt'


def proof_key(digest):
    name = digest.hex() if isinstance(digest, (bytes, bytearray)) else str(digest)
    return f'proof/{name[:2]}/{name}.json'


def pair_key(a, b, digest):
    if a >= b:
        raise ValueError('Pair IDs must be in ascending order')
    return f'pairs/{a}-{b}/{digest.hex()}.json'


def checked(key):
    if not key or '\\' in key or any(part in ('', '.', '..') for part in key.split('/')):
        raise ValueError('Expected a relative object key')
    return key


def supports_file_io(objects, method):
    """Detect streaming methods without tripping over dynamic unittest.mock attributes."""
    if isinstance(objects, Objects):
        return True
    if type(objects).__module__ == 'unittest.mock':
        return method in getattr(objects, '__dict__', ())
    return callable(getattr(objects, method, None))


class Objects:
    def __init__(self, root, bucket=None, prefix=''):
        self.root, self.bucket = Path(root), bucket
        self.prefix = checked(prefix.strip('/')) + '/' if prefix else ''

    @classmethod
    def configured(cls, mode, work):
        if mode == 'dev':
            return cls(work)
        if mode != 'prod':
            raise ValueError('DATACOLLECT_MODE must be dev or prod')
        if production_storage() == 'local':
            return cls(Path(work) / 'objects')
        return cls.configured_oss(work)

    @classmethod
    def configured_oss(cls, work):
        """Open OSS independently of prod's current local-retention setting."""
        endpoint, bucket, prefix = (os.getenv('DATACOLLECT_OSS_' + k) for k in ('ENDPOINT', 'BUCKET', 'PREFIX'))
        if not all((endpoint, bucket, prefix)):
            raise ValueError('prod requires OSS endpoint, bucket and prefix')
        import oss2
        from oss2.credentials import EnvironmentVariableCredentialsProvider
        credentials = EnvironmentVariableCredentialsProvider()
        credentials.get_credentials()
        return cls(work, oss2.Bucket(oss2.ProviderAuth(credentials), endpoint, bucket), prefix)

    def exists(self, key):
        checked(key)
        if self.bucket is None:
            return (self.root / key).is_file()
        return self.bucket.object_exists(self.prefix + key)

    def names(self, directory):
        checked(directory)
        if self.bucket is None:
            path = self.root / directory
            return {p.name for p in path.iterdir()} if path.exists() else set()
        import oss2
        prefix = self.prefix + directory + '/'
        return {entry.key[len(prefix):] for entry in oss2.ObjectIterator(self.bucket, prefix=prefix)}

    def read(self, key):
        checked(key)
        if self.bucket is None:
            raw = (self.root / key).read_bytes()
        else:
            try:
                raw = self.bucket.get_object(self.prefix + key).read()
            except Exception as exc:
                raise OSError(f'OSS read failed for {key}') from exc
        return _maybe_decompress(raw) if key.startswith(COMPRESS_PREFIXES) else raw

    def put(self, key, data):
        """Check transport on upload; compare existing bytes only after a name conflict."""
        checked(key)
        stored = _maybe_compress(key, data)
        if self.bucket is None:
            target = self.root / key
            target.parent.mkdir(parents=True, exist_ok=True)
            temporary = None
            try:
                with tempfile.NamedTemporaryFile(dir=target.parent, prefix='.writing-', delete=False) as stream:
                    temporary = Path(stream.name)
                    stream.write(stored)
                    stream.flush()
                    os.fsync(stream.fileno())
                try:
                    os.link(temporary, target)
                except FileExistsError:
                    pass
            finally:
                if temporary is not None:
                    temporary.unlink(missing_ok=True)
        else:
            try:
                self.bucket.put_object(self.prefix + key, stored,
                                       headers={'x-oss-forbid-overwrite': 'true', 'Content-MD5': content_md5(stored)})
                return key
            except Exception as exc:
                if getattr(exc, 'status', None) != 409:
                    raise OSError(f'OSS write failed for {key}') from exc
        if self.read(key) != data:
            raise ValueError(f'Object readback differs: {key}')
        return key

    def put_file(self, key, source):
        """Store complete file content with bounded memory and immutable keys."""
        checked(key)
        source = Path(source)
        target = self.root / key
        # Local staging shares the destination filesystem for atomic no-replace
        # hard links. The stable plain copy is also the readback authority.
        staging_root = target.parent if self.bucket is None else self.root
        staging_root.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=staging_root, prefix='.writing-') as tmp:
            plain, compressed = Path(tmp) / 'plain', Path(tmp) / 'compressed'
            _copy_file(source, plain)
            stored = _compressed_file(key, plain, compressed)
            if self.bucket is None:
                try:
                    os.link(stored, target)
                except FileExistsError:
                    pass
            else:
                try:
                    self._upload_file(key, stored, {'x-oss-forbid-overwrite': 'true'})
                    return key
                except Exception as exc:
                    if getattr(exc, 'status', None) != 409:
                        raise OSError(f'OSS write failed for {key}') from exc
            with self.materialize_file(key) as existing:
                if not _same_files(existing, plain):
                    raise ValueError(f'Object readback differs: {key}')
        return key

    def put_text(self, key, text):
        """Encode a whole logical text object in bounded UTF-8 chunks."""
        checked(key)
        if not isinstance(text, str):
            raise TypeError('Expected text as str')
        self.root.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=self.root, prefix='.encoding-') as tmp:
            source = Path(tmp) / 'text'
            with source.open('wb') as stream:
                # Slicing by Unicode code points preserves all UTF-8 sequences.
                for start in range(0, len(text), STREAM_BYTES // 4):
                    stream.write(text[start:start + STREAM_BYTES // 4].encode('utf-8'))
            return self.put_file(key, source)

    @contextmanager
    def materialize_file(self, key):
        """Yield a temporary decoded file for plain, gzip, and zstd objects."""
        checked(key)
        self.root.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=self.root, prefix='.reading-') as tmp:
            packed, decoded = Path(tmp) / 'stored', Path(tmp) / 'decoded'
            if self.bucket is None:
                packed = self.root / key
            else:
                try:
                    self.bucket.get_object_to_file(self.prefix + key, str(packed))
                except Exception as exc:
                    raise OSError(f'OSS read failed for {key}') from exc
            with packed.open('rb') as stream:
                magic = stream.read(len(ZSTD_MAGIC))
            if key.startswith(COMPRESS_PREFIXES) and magic.startswith(ZSTD_MAGIC):
                if _zstd is None:
                    raise RuntimeError('zstd-compressed object requires Python compression.zstd')
                with _zstd.open(packed, 'rb') as incoming, decoded.open('wb') as outgoing:
                    shutil.copyfileobj(incoming, outgoing, STREAM_BYTES)
            elif key.startswith(COMPRESS_PREFIXES) and magic.startswith(GZIP_MAGIC):
                with gzip.open(packed, 'rb') as incoming, decoded.open('wb') as outgoing:
                    shutil.copyfileobj(incoming, outgoing, STREAM_BYTES)
            else:
                _copy_file(packed, decoded)
            yield decoded

    @contextmanager
    def local(self, key):
        """Stream large parts to disposable local storage for independent reading."""
        checked(key)
        if self.bucket is None:
            yield self.root / key
            return
        self.root.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=self.root) as tmp:
            target = Path(tmp) / Path(key).name
            self.bucket.get_object_to_file(self.prefix + key, str(target))
            yield target

    def publish_file(self, key, source):
        checked(key)
        if self.bucket is None:
            target = self.root / key
            target.parent.mkdir(parents=True, exist_ok=True)
            os.link(source, target)
        else:
            self._upload_file(key, Path(source), {'x-oss-forbid-overwrite': 'true'})

    def _upload_file(self, key, path, headers):
        """Use bounded parts, each checked by OSS; keep the SDK's CRC checks enabled."""
        size = path.stat().st_size
        full_key = self.prefix + checked(key)
        with path.open('rb') as stream:
            if size <= MULTIPART_BYTES:
                digest = b64encode(file_digest(stream, lambda: md5(usedforsecurity=False)).digest()).decode('ascii')
                stream.seek(0)
                return self.bucket.put_object(full_key, stream, headers=dict(headers, **{'Content-MD5': digest}))
            import oss2
            upload_id = self.bucket.init_multipart_upload(full_key, headers=headers).upload_id
            try:
                parts = []
                # Stay under OSS's 10,000-part limit for very large indexes.
                part_size = max(MULTIPART_BYTES, (size + 9999) // 10000)
                while data := stream.read(part_size):
                    number = len(parts) + 1
                    result = self.bucket.upload_part(full_key, upload_id, number, data,
                                                     headers={'Content-MD5': content_md5(data)})
                    parts.append(oss2.models.PartInfo(number, result.etag))
                return self.bucket.complete_multipart_upload(full_key, upload_id, parts, headers=headers)
            except BaseException:
                try:
                    self.bucket.abort_multipart_upload(full_key, upload_id)
                except Exception:
                    pass
                raise

    def backup_index(self, folder, checksums):
        """Only the replaceable signature index may overwrite OSS keys. Publish the manifest last."""
        if self.bucket is None:
            return
        from .signature_index import BASE
        from concurrent.futures import ThreadPoolExecutor
        prior = {}
        if self.exists(BASE + '/state.json'):
            prior = json.loads(self.read(BASE + '/state.json'))['checksums']
        todo = []
        for name in checksums:
            path = folder / name
            key = BASE + '/' + checked(name)
            with path.open('rb') as stream:
                digest = file_digest(stream, 'sha256').hexdigest()
            if name in checksums and digest != checksums[name]:
                raise ValueError(f'Local index differs: {name}')
            if name in checksums and prior.get(name) == digest and self.exists(key):
                head = self.bucket.head_object(self.prefix + key)
                if (head.headers.get('x-oss-meta-sha256') == digest
                        and int(head.headers.get('Content-Length', '-1')) == path.stat().st_size):
                    continue
            todo.append((key, path, digest))
        with ThreadPoolExecutor(max_workers=min(8, max(1, len(todo)))) as pool:
            list(pool.map(lambda item: self._upload_file(item[0], item[1],
                                                         {'x-oss-meta-sha256': item[2]}), todo))
        path = folder / 'state.json'
        key = BASE + '/state.json'
        with path.open('rb') as stream:
            digest = file_digest(stream, 'sha256').hexdigest()
        self._upload_file(key, path, {'x-oss-meta-sha256': digest})
