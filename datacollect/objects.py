"""Relative object keys shared by dev files and the configured OSS prefix."""
from contextlib import contextmanager
from pathlib import Path
import os
import tempfile


def text_key(digest):
    name = digest.hex()
    return f'text/{name[:2]}/{name}.txt'


def pair_key(a, b, digest):
    if a >= b:
        raise ValueError('Pair IDs must be in ascending order')
    return f'pairs/{a}-{b}/{digest.hex()}.json'


def checked(key):
    if not key or '\\' in key or any(part in ('', '.', '..') for part in key.split('/')):
        raise ValueError('Expected a relative object key')
    return key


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
        import oss2
        from oss2.credentials import EnvironmentVariableCredentialsProvider
        endpoint, bucket, prefix = (os.getenv('DATACOLLECT_OSS_' + k) for k in ('ENDPOINT', 'BUCKET', 'PREFIX'))
        if not all((endpoint, bucket, prefix)):
            raise ValueError('prod requires OSS endpoint, bucket and prefix')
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
            return (self.root / key).read_bytes()
        try:
            return self.bucket.get_object(self.prefix + key).read()
        except Exception as exc:
            raise OSError(f'OSS read failed for {key}') from exc

    def put(self, key, data):
        """Publish once, including the concurrent equal-content case. Check actual bytes."""
        checked(key)
        if self.bucket is None:
            from .pipeline import write_once
            write_once(self.root / key, data)
        else:
            try:
                self.bucket.put_object(self.prefix + key, data, headers={'x-oss-forbid-overwrite': 'true'})
            except Exception as exc:
                if getattr(exc, 'status', None) != 409:
                    raise OSError(f'OSS write failed for {key}') from exc
        if self.read(key) != data:
            raise ValueError(f'Object readback differs: {key}')
        return key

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
            self.bucket.put_object_from_file(self.prefix + key, str(source),
                                             headers={'x-oss-forbid-overwrite': 'true'})

    def backup_index(self, folder, checksums):
        """Only the replaceable signature index may overwrite OSS keys. Publish the manifest last."""
        if self.bucket is None:
            return
        from hashlib import file_digest
        from .signature_index import BASE
        for name in [*checksums, 'state.json']:
            path = folder / name
            key = BASE + '/' + checked(name)
            self.bucket.put_object_from_file(self.prefix + key, str(path))
            with self.local(key) as copy, copy.open('rb') as stream:
                expected = checksums.get(name)
                if expected is None:
                    if stream.read() != path.read_bytes():
                        raise ValueError('Index backup manifest differs')
                elif file_digest(stream, 'sha256').hexdigest() != expected:
                    raise ValueError(f'Index backup differs: {name}')
