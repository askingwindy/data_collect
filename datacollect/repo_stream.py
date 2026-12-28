"""Fixed-tree Repo transfer with disk-backed, ordinary JSON file records.

Only file inventories live in memory. Body reads, archive decompression and Git
fallback are sequential; a staged original keeps the existing JSON wire format.
"""
import codecs
import errno
import gzip
import json
import os
import posixpath
import shutil
import subprocess
import tarfile
import tempfile
import zlib
from hashlib import sha1, sha256
from pathlib import Path
from urllib.request import Request

from . import reference
from .resources import ResourceLimitError, check_bytes
from .source_filter import path_reason


class ArchiveTreeMismatch(ValueError):
    """The archive cannot supply the pinned Git tree without transformations."""


class DiskTextRecord(dict):
    """A normal file mapping whose text is loaded only when requested.

    Iterating/sorting/copying the file inventory does not read any body. Callers
    serializing these records must use JSONEncoder.iterencode (not its C fast
    path), which uses items() and preserves the ordinary JSON contract.
    """
    def __init__(self, metadata, body, owner):
        super().__init__(metadata)
        self.body = Path(body)
        self.owner = owner

    def __contains__(self, key):
        return key == 'text' or super().__contains__(key)

    def __getitem__(self, key):
        if key == 'text':
            with self.body.open('r', encoding='utf-8', newline='') as stream:
                return stream.read()
        return super().__getitem__(key)

    def get(self, key, default=None):
        return self[key] if key in self else default

    def keys(self):
        return (*super().keys(), 'text')

    def __iter__(self):
        return iter(self.keys())

    def items(self):
        yield from super().items()
        yield 'text', self['text']

    def __len__(self):
        return super().__len__() + 1

    def copy(self):
        return dict(self.items())


class StagedRepoRaw:
    """Complete original on SSD, with its one-file-at-a-time source view."""
    def __init__(self, path, source, owners=()):
        self.path = Path(path)
        self.source = source
        self.owners = list(owners)
        self.sha256 = _file_digest(self.path)
        self._size = self.path.stat().st_size

    def __len__(self):
        return self._size

    def close(self):
        for owner in self.owners:
            owner.cleanup()
        self.owners.clear()


def _file_digest(path):
    digest = sha256()
    with Path(path).open('rb') as stream:
        while chunk := stream.read(65536):
            digest.update(chunk)
    return digest.hexdigest()


def _stage(work):
    root = Path(work) / 'repo-staging'
    try:
        root.mkdir(parents=True, exist_ok=True)
        return tempfile.TemporaryDirectory(prefix='repo-', dir=root)
    except OSError as exc:
        _resource_error(exc)


def _resource_error(exc):
    if isinstance(exc, OSError) and exc.errno in (errno.ENOSPC, errno.EDQUOT):
        raise ResourceLimitError('Repo SSD staging has insufficient space; preserve and retry the same ID') from exc
    raise exc


def stage_source(source, work, *, owners=()):
    """Write standard source JSON without joining the complete original in RAM."""
    owner = _stage(work)
    all_owners = list(owners)
    for record in source.get('files', ()):
        if isinstance(record, DiskTextRecord) and record.owner not in all_owners:
            all_owners.append(record.owner)
    all_owners.append(owner)
    try:
        path = Path(owner.name) / 'raw.json'
        with path.open('w', encoding='utf-8', newline='') as output:
            for chunk in json.JSONEncoder(ensure_ascii=False, separators=(',', ':')).iterencode(source):
                output.write(chunk)
        return StagedRepoRaw(path, source, all_owners)
    except BaseException as exc:
        for item in all_owners:
            item.cleanup()
        _resource_error(exc)


class _JSONReader:
    def __init__(self, stream):
        self.stream, self.buffer, self.eof = stream, '', False
        from .sample import _pairs
        self.decoder = json.JSONDecoder(object_pairs_hook=_pairs)

    def whitespace(self):
        while True:
            self.buffer = self.buffer.lstrip(' \t\r\n')
            if self.buffer or self.eof:
                return
            self.more()

    def more(self, size=65536):
        chunk = self.stream.read(size)
        self.buffer += chunk
        self.eof = not chunk

    def take(self, token):
        self.whitespace()
        if not self.buffer.startswith(token):
            raise ValueError('Invalid retained Repo source JSON')
        self.buffer = self.buffer[len(token):]

    def value(self):
        self.whitespace()
        size = 65536
        while True:
            try:
                value, end = self.decoder.raw_decode(self.buffer)
                # A numeric token at the chunk boundary may not be complete.
                if end == len(self.buffer) and not self.eof:
                    self.more(size)
                    size *= 2
                    continue
                self.buffer = self.buffer[end:]
                return value
            except json.JSONDecodeError:
                if self.eof:
                    raise ValueError('Incomplete retained Repo source JSON') from None
                self.more(size)
                size *= 2


def stage_source_json(path, work):
    """Stage a retained normal JSON original, decoding one file record at a time."""
    owner = _stage(work)
    source = {}
    try:
        owned_path = Path(owner.name) / 'raw.json'
        shutil.copyfile(path, owned_path)
        with owned_path.open('r', encoding='utf-8', newline='') as stream:
            reader = _JSONReader(stream)
            reader.take('{')
            reader.whitespace()
            while not reader.buffer.startswith('}'):
                key = reader.value()
                if not isinstance(key, str) or key in source:
                    raise ValueError('Invalid or duplicate Repo source key')
                reader.take(':')
                if key == 'files':
                    files = []
                    reader.take('[')
                    reader.whitespace()
                    while not reader.buffer.startswith(']'):
                        record = reader.value()
                        if not isinstance(record, dict):
                            raise ValueError('Invalid retained Repo file record')
                        if 'text' in record:
                            body = Path(owner.name) / f'body-{len(files)}'
                            with body.open('w', encoding='utf-8', newline='') as output:
                                output.write(record.pop('text'))
                            record = DiskTextRecord(record, body, owner)
                        files.append(record)
                        reader.whitespace()
                        if reader.buffer.startswith(']'):
                            break
                        reader.take(',')
                        reader.whitespace()
                        if reader.buffer.startswith(']'):
                            raise ValueError('Trailing comma in Repo files')
                    reader.take(']')
                    source[key] = files
                else:
                    source[key] = reader.value()
                reader.whitespace()
                if reader.buffer.startswith('}'):
                    break
                reader.take(',')
                reader.whitespace()
                if reader.buffer.startswith('}'):
                    raise ValueError('Trailing comma in Repo source')
            reader.take('}')
            reader.whitespace()
            if reader.buffer or not reader.eof:
                raise ValueError('Trailing data in retained Repo source JSON')
        return StagedRepoRaw(owned_path, source, (owner,))
    except BaseException as exc:
        owner.cleanup()
        _resource_error(exc)


def _inventory(git, sha):
    from .git_material import LICENSE, ConfirmedMissingRootLicense
    gate = reference.checks()
    files = []
    for entry in git.tree_entries(sha, None):
        if not entry:
            continue
        meta, name = entry.split(b'\t', 1)
        mode, kind, oid = meta.decode().split()
        path = name.decode('utf-8')
        record = dict(path=path, blob=oid, mode=mode)
        license = kind == 'blob' and bool(LICENSE.fullmatch(path.rsplit('/', 1)[-1]))
        if kind != 'blob':
            record.update(why='submodule', size=0)
        elif mode == '120000':
            record['why'] = 'symlink'
        elif not license and (why := path_reason(path, pr=False) or (gate and reference.file_issue(gate, path))):
            record['why'] = why
        files.append(record)
    files.sort(key=lambda record: record['path'].encode('utf-8'))
    if not any('/' not in item['path'] and item['path'].lower().startswith(('license', 'licence', 'copying'))
               and LICENSE.fullmatch(item['path']) and item['mode'] != '160000' for item in files):
        raise ConfirmedMissingRootLicense(sha=sha)
    return files


def _selected(record):
    from .git_material import LICENSE
    return record['mode'] not in ('120000', '160000') and ('why' not in record or
           bool(LICENSE.fullmatch(record['path'].rsplit('/', 1)[-1])))


def _body(stream, record, owner, index):
    """Copy and verify one raw Git blob while checking encoding incrementally."""
    size = record['size']
    digest = sha1(f'blob {size}\0'.encode())
    decoder, binary, valid = codecs.getincrementaldecoder('utf-8')(), False, True
    path = Path(owner.name) / f'body-{index}'
    remaining = size
    retain = True
    with path.open('wb') as output:
        while remaining:
            chunk = stream.read(min(65536, remaining))
            if not chunk:
                raise ValueError('Truncated fixed-tree Repo file')
            remaining -= len(chunk)
            digest.update(chunk)
            binary |= b'\0' in chunk
            if valid:
                try:
                    decoder.decode(chunk, final=False)
                except UnicodeDecodeError:
                    valid = False
            if retain and (binary or not valid):
                output.close()
                path.unlink()
                retain = False
            if retain:
                output.write(chunk)
        if valid:
            try:
                decoder.decode(b'', final=True)
            except UnicodeDecodeError:
                valid = False
    if digest.hexdigest() != record['blob']:
        raise ArchiveTreeMismatch('Repo body differs from pinned Git blob')
    if binary or not valid:
        path.unlink(missing_ok=True)
        record['why'] = 'binary' if binary else 'encoding'
        return record
    # Invalid/binary blobs are still fully hashed, but never require a worker
    # large enough to materialize them. Only actual readable text uses this cap.
    check_bytes(size)
    return DiskTextRecord(record, path, owner)


def _licenses(git, source):
    from .git_material import LICENSE, MissingRootLicense
    licenses = [dict(record.items()) for record in source['files']
                if record['mode'] != '160000' and LICENSE.fullmatch(record['path'].rsplit('/', 1)[-1])]
    licenses.sort(key=lambda record: ('/' in record['path'],
                  not record['path'].lower().startswith(('license', 'licence', 'copying')),
                  record['path'].lower() != 'license', record['path']))
    if not licenses or not licenses[0].get('text', '').strip():
        raise MissingRootLicense('Root license exists but its readable grant is unconfirmed')
    source['licenses'] = licenses
    destinations = set()
    for record in licenses:
        if record.get('mode') != '120000':
            continue
        raw_link, = git._contents([record['blob']], 'blob')
        try:
            target = raw_link.decode('utf-8')
        except UnicodeDecodeError:
            continue
        resolved = posixpath.normpath(posixpath.join(posixpath.dirname(record['path']), target))
        if not target or target.startswith('/') or resolved == '..' or resolved.startswith('../'):
            continue
        raw = git.git('ls-tree', '-z', source['sha'], '--', resolved)
        if not raw:
            continue
        meta, separator, name = raw.partition(b'\t')
        if not separator or name != resolved.encode() + b'\0':
            raise ValueError('Ambiguous license evidence path')
        mode, kind, oid = meta.decode().split()
        if kind == 'blob':
            destinations.add(oid)
    git.fetch_blobs(destinations)
    git.license_evidence(source, manifest_entries=[])


def _prepare(git, sha, *, archive=False):
    git.select_repo_cache(transport='selective' if archive else None)
    git._repo_fetch_baseline = git._object_bytes()
    from .git_material import repo_fetch_byte_limit
    git._repo_fetch_limit = repo_fetch_byte_limit()
    git._repo_head = sha
    git.ensure([sha])
    files = _inventory(git, sha)
    from .repo_policy import grouped
    if grouped():
        from .engineering import repository_evidence, SourceRejected
        evidence = repository_evidence(files)
        if not evidence['passed']:
            raise SourceRejected(evidence['reason'], 'Repository engineering boundary: ' + evidence['reason'])
    from .git_material import LICENSE
    roots = [record for record in files if '/' not in record['path'] and
             record['path'].lower().startswith(('license', 'licence', 'copying')) and
             LICENSE.fullmatch(record['path']) and record['mode'] != '160000']
    git.fetch_blobs([record['blob'] for record in roots])
    git._prescreen_root_training(roots)
    return files


class _CountedReader:
    def __init__(self, response, limit):
        self.response, self.limit, self.count = response, limit, 0

    def read(self, size=-1):
        from .git_material import RepoCostDeferred
        data = self.response.read(size)
        self.count += len(data)
        if self.limit and self.count > self.limit:
            raise RepoCostDeferred(f'Repo compressed transfer exceeds {self.limit} bytes; retry same ID',
                                   budget_kind='codeload_bytes', budget_limit=self.limit)
        return data


def read_codeload(git, sha, *, opener=None, max_compressed_bytes=None, max_extracted_bytes=None):
    """Network -> gzip -> tar -> per-file SSD, checked against the fixed Git tree."""
    from .git_material import LICENSE, repo_fetch_byte_limit
    from .http_client import Opener
    files = _prepare(git, sha, archive=True)
    # Git archives may transform export-subst contents and omit export-ignore
    # files. Blob hashes and full selected-path coverage detect either case.
    if any(record['mode'] == '120000' and LICENSE.fullmatch(record['path'].rsplit('/', 1)[-1])
           for record in files):
        raise ArchiveTreeMismatch('Tree-local license symlink requires fixed Git evidence')
    by_path = {record['path']: record for record in files}
    owner = _stage(git.work)
    compressed_limit = repo_fetch_byte_limit() if max_compressed_bytes is None else max_compressed_bytes
    configured = repo_fetch_byte_limit()
    if configured:
        compressed_limit = min(compressed_limit, configured) if compressed_limit else configured
    seen, roots, loaded = set(), set(), {}
    extracted = 0
    try:
        with (opener or Opener(None)).open(Request(f'https://codeload.github.com/{git.project}/tar.gz/{sha}'), timeout=120) as response:
            reader = _CountedReader(response, compressed_limit)
            with gzip.GzipFile(fileobj=reader, mode='rb') as gz, tarfile.open(fileobj=gz, mode='r|') as archive:
                for member in archive:
                    archive.members.clear()
                    parts = member.name.rstrip('/').split('/')
                    if not parts[0] or any(part in ('', '.', '..') for part in parts):
                        raise ArchiveTreeMismatch('Invalid archive path')
                    roots.add(parts[0])
                    if len(roots) != 1:
                        raise ArchiveTreeMismatch('Multiple archive roots')
                    if len(parts) == 1 or member.isdir():
                        continue
                    path = '/'.join(parts[1:])
                    record = by_path.get(path)
                    if record is None or path in seen:
                        raise ArchiveTreeMismatch('Unexpected or duplicate archive path')
                    seen.add(path)
                    if record['mode'] == '160000':
                        raise ArchiveTreeMismatch('Archive expanded a Git submodule')
                    if record['mode'] == '120000':
                        raw_link = member.linkname.encode('utf-8', 'surrogateescape')
                        if not member.issym() or sha1(f'blob {len(raw_link)}\0'.encode() + raw_link).hexdigest() != record['blob']:
                            raise ArchiveTreeMismatch('Archive symlink differs from fixed Git tree')
                        record['size'] = len(raw_link)
                        continue
                    mode = '100755' if member.mode & 0o111 else '100644'
                    if not member.isreg() or mode != record['mode'] or member.size < 0:
                        raise ArchiveTreeMismatch('Archive file type differs from fixed Git tree')
                    record['size'] = member.size
                    if not _selected(record):
                        continue
                    extracted += member.size
                    if max_extracted_bytes and extracted > max_extracted_bytes:
                        from .git_material import RepoCostDeferred
                        raise RepoCostDeferred('Repo explicit extracted-byte budget exceeded; retry same ID',
                                               budget_kind='extracted_bytes', budget_limit=max_extracted_bytes)
                    stream = archive.extractfile(member)
                    if stream is None:
                        raise ArchiveTreeMismatch('Missing archive body')
                    with stream:
                        loaded[path] = _body(stream, record, owner, len(loaded))
                    # Older Python tarfile versions retain every TarInfo even
                    # in stream mode. No previous member is needed here.
                # Tar EOF precedes the gzip CRC/trailer. Always finish gzip and
                # then the HTTP reader before accepting a complete original.
                while gz.read(65536):
                    pass
            while reader.read(65536):
                pass
        if not roots or any(_selected(record) and record['path'] not in loaded for record in files):
            raise ArchiveTreeMismatch('Archive omits files from pinned Git tree')
        for record in files:
            if 'size' not in record:
                record.update(size=0, size_known=False)
        result = dict(kind='repo', sha=sha, files=[loaded.get(record['path'], record) for record in files],
                      first_date_basis='unverified: codeload archive')
        _licenses(git, result)
        return dict(files=result['files'], licenses=result['licenses'], first_date_basis=result['first_date_basis'],
                    compressed_bytes=reader.count, extracted_bytes=extracted, _staging=owner)
    except BaseException as exc:
        owner.cleanup()
        if isinstance(exc, (gzip.BadGzipFile, EOFError, tarfile.TarError, zlib.error)):
            raise ArchiveTreeMismatch(f'Incomplete codeload archive: {type(exc).__name__}') from exc
        _resource_error(exc)


def read_git_repo(git, source):
    """Fixed Git fallback, fetching the selected blobs once and staging sequentially."""
    from .git_material import LICENSE
    files = _prepare(git, source['sha'])
    selected = [record for record in files if _selected(record)]
    license_links = [record for record in files if record['mode'] == '120000'
                     and LICENSE.fullmatch(record['path'].rsplit('/', 1)[-1])]
    fetch_ids = sorted({record['blob'] for record in (*selected, *license_links)})
    git.fetch_blobs(fetch_ids)
    sizes = git.sizes(fetch_ids)
    for record in files:
        if record['blob'] in sizes:
            record['size'] = sizes[record['blob']]
        elif 'size' not in record:
            record.update(size=0, size_known=False)
    owner = _stage(git.work)
    try:
        # Use files for stdin/stderr and a pipe for stdout: no all-blob capture,
        # no request pipe deadlock, and no fixed 32-file network batches.
        with tempfile.TemporaryFile() as requests, tempfile.TemporaryFile() as errors:
            for record in selected:
                requests.write((record['blob'] + '\n').encode())
            requests.seek(0)
            with subprocess.Popen(['git', 'cat-file', '--batch'], cwd=git.root, stdin=requests,
                                  stdout=subprocess.PIPE, stderr=errors,
                                  env=dict(os.environ, GIT_TERMINAL_PROMPT='0', GIT_NO_LAZY_FETCH='1', LC_ALL='C')) as child:
                try:
                    for index, record in enumerate(selected):
                        header = child.stdout.readline(256).decode().split()
                        if header != [record['blob'], 'blob', str(record['size'])]:
                            raise ValueError('Incomplete fixed Git Repo blob stream')
                        staged = _body(child.stdout, record, owner, index)
                        if child.stdout.read(1) != b'\n':
                            raise ValueError('Invalid Git Repo blob boundary')
                        selected[index] = staged
                    if child.stdout.read(1):
                        raise ValueError('Unexpected Git Repo blob stream tail')
                    if child.wait(timeout=60):
                        raise ValueError('Fixed Git Repo blob reader failed')
                except BaseException:
                    child.kill()
                    child.wait()
                    raise
        loaded = {record['path']: record for record in selected}
        source['files'] = [loaded.get(record['path'], record) for record in files]
        git.first_dates(source, {record['path']: record for record in source['files']})
        _licenses(git, source)
        # One-hop license targets can have normally filtered filenames. Resolve
        # them using the existing fixed-tree implementation, after explicit fetch.
        return owner
    except BaseException as exc:
        owner.cleanup()
        _resource_error(exc)
