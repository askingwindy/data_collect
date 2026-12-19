"""Native RFC and multi-member GitHub source archives for the main queue.

Archives are transport only. The original object is still one native file;
archive and raw transports share the GitHub repository/path business key.
"""
import json
import re
import tarfile
from urllib.parse import unquote, urlsplit

from .archive import StrictGzipReader
from .license_evidence import member_scope, RIGHTS_NAME

# Per-fetch resource bounds, not acceptance criteria. Larger archives need a
# different transport rather than keeping unbounded I/O in a queue attempt.
MAX_ARCHIVE_BYTES = 64 * 1024 * 1024
MAX_TAR_BYTES = 512 * 1024 * 1024
MAX_MEMBER_BYTES = 8 * 1024 * 1024
MAX_RIGHTS_BYTES = 1 * 1024 * 1024
RFC_RIGHTS = 'https://trustee.ietf.org/license-info'
RFC_RIGHTS_FETCH = 'https://trustee.ietf.org/documents/trust-legal-provisions/'


def path_parts(name):
    parts = name.split('/')
    if any(p in ('', '.', '..') for p in parts) or '\\' in name or any(ord(c) < 32 for c in name):
        raise ValueError('Invalid original member path')
    return tuple(parts)


def archive_source(row):
    """The origin and rights URL share one pinned archive, with native path fragments."""
    url, rights = urlsplit(row['url']), urlsplit(row['rights_url'])
    project = row['project']
    match = re.fullmatch(r'/([A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+)/tar.gz/([a-f0-9]{40})', url.path)
    if (row['channel'] != 'GitHub' or row['kind'] != 'code' or url.scheme != 'https'
            or url.netloc != 'codeload.github.com' or url.query or not match
            or match[1] != project or rights._replace(fragment='') != url._replace(fragment='')):
        raise ValueError('Archive must identify the same pinned original GitHub repository')
    key, witness = unquote(url.fragment), unquote(rights.fragment)
    parts, rights_parts = path_parts(key), path_parts(witness)
    if key != row['native_key'] or parts == rights_parts:
        raise ValueError('Archive fragment must identify the registered native object')
    if not member_scope(key, witness) or not RIGHTS_NAME.fullmatch(rights_parts[-1]):
        raise ValueError('Rights reference must be an ancestor licence member of the original archive')
    if int(row['expected_bytes']) > MAX_MEMBER_BYTES:
        raise ValueError('Registered archive member exceeds the transport bound')
    return url._replace(fragment='').geturl(), key, witness


def rfc_source(row):
    match = re.fullmatch(r'rfc([1-9][0-9]*)', row['native_key'])
    if (row['channel'] != 'RFC Editor' or row['project'] != 'IETF RFC' or row['kind'] != 'standard'
            or not match or row['url'] != f'https://www.rfc-editor.org/rfc/{match[0]}.txt'
            or row['rights_url'] != RFC_RIGHTS):
        raise ValueError('RFC must use the official numbered native text and IETF rights reference')
    return match[1]


def check_rfc(raw, number):
    original = raw.decode('utf-8-sig').replace('\r\n', '\n').replace('\r', '\n')
    if not re.search(rf'Request for Comments:\s*{number}\b', original[:1500]):
        raise ValueError('RFC header does not identify the requested document')
    if not original.endswith('\n'):
        raise ValueError('RFC native text has no terminal newline')
    # Older RFCs need not have the modern IETF notice or section names.
    return {'rfc': number, 'ietf_rights_link_in_body': RFC_RIGHTS in original}


class CountedArchiveStream:
    def __init__(self, source, on_read=None):
        self.on_read = on_read
        self.source, self.bytes = source, 0

    def read(self, size):
        remaining = MAX_ARCHIVE_BYTES - self.bytes + 1
        body = self.source.read(remaining if size < 0 else min(size, remaining))
        self.bytes += len(body)
        if self.on_read:
            self.on_read(self.bytes)
        if self.bytes > MAX_ARCHIVE_BYTES:
            raise ValueError('Compressed archive exceeds the transport bound')
        return body


class BoundedTarStream(StrictGzipReader):
    def read(self, size=-1):
        remaining = MAX_TAR_BYTES - self.bytes + 1
        body = super().read(remaining if size < 0 else min(size, remaining))
        if self.bytes > MAX_TAR_BYTES:
            raise ValueError('Expanded tar exceeds the transport bound')
        return body

    def finish_tar(self):
        # r| with 512-byte buffers consumes the first zero header without
        # reading past it. Verify a second zero block and zero-only padding
        # through gzip EOF/CRC; do not hide later members behind a terminator.
        if self.bytes < 512 or self.tail[-512:] != b'\x00' * 512:
            raise ValueError('Missing first tar end block')
        if self.read(512) != b'\x00' * 512:
            raise ValueError('Missing second tar end block')
        while block := self.read(65536):
            if block.strip(b'\x00'):
                raise ValueError('Unexpected bytes after the tar end blocks')


def read_archive_targets(response, targets, archive_root, on_read=None):
    """Buffer only requested regular files. No member escapes until both tails pass."""
    compressed = CountedArchiveStream(response, on_read)
    decoded = BoundedTarStream(compressed)
    captured, bad = {}, set()
    try:
        with tarfile.open(fileobj=decoded, mode='r|', bufsize=512) as archive:
            for member in archive:
                parts = path_parts(member.name)
                if parts[0] != archive_root:
                    raise ValueError('Archive root does not match the pinned repository')
                path = '/'.join(parts[1:])
                if path in targets:
                    if path in captured or not member.isfile() or not 0 < member.size <= targets[path]:
                        bad.add(path)
                    elif path not in bad:
                        with archive.extractfile(member) as content:
                            body = content.read()
                        if len(body) != member.size:
                            raise ValueError('Incomplete archive member')
                        captured[path] = body
                archive.members.clear()
            decoded.finish_tar()
    finally:
        decoded.stream.close()
    for path in bad:
        captured.pop(path, None)
    return captured, compressed.bytes


def read_archive_members(response, key, witness, expected_bytes, archive_root, on_read=None):
    files, size = read_archive_targets(response, {key: expected_bytes, witness: MAX_RIGHTS_BYTES},
                                       archive_root, on_read)
    if key not in files or witness not in files or len(files[key]) != expected_bytes:
        raise ValueError('Missing or invalid registered source or rights witness')
    return files[key], files[witness], size


def reused_boundary(row, origin):
    note = json.loads(row.get('boundary_note') or '{}')
    if (not isinstance(note, dict) or note.get('origin') != origin
            or note.get('url') != row['url'] or note.get('native_key') != row['native_key']
            or note.get('expected_bytes') != row['expected_bytes']):
        raise ValueError('Retained original lacks matching source-boundary evidence')
    return note
