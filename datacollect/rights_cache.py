"""Disposable, host-local copies of pinned GitHub rights responses."""
from contextlib import ExitStack
import fcntl
from hashlib import sha256
import re

from .origins import MAX_RIGHTS_BYTES


def pinned_rights(row, url, proof):
    """Only share material fetched from the same immutable repository and commit."""
    if row['channel'] != 'GitHub':
        return False
    match = re.fullmatch(r'https://github\.com/([\w.-]+/[\w.-]+)/blob/([a-f0-9]{40})/([^?#]+)',
                         row['rights_url'])
    if not match or match[1] != row['project']:
        return False
    prefix = f'https://raw.githubusercontent.com/{match[1]}/{match[2]}/'
    return (url == prefix + match[3] and row['url'].startswith(prefix)
            and (proof or {}).get('final_url', row['url']) == row['url'])


def cached_rights(work, url, download):
    """Only one worker populates a URL. A cache I/O failure never retries a GET."""
    key = sha256(url.encode()).digest()
    path = work / 'rights-cache' / key.hex()[:2] / (key.hex() + '.bin')
    with ExitStack() as stack:
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            lock = stack.enter_context(path.with_suffix('.lock').open('ab'))
            fcntl.flock(lock, fcntl.LOCK_EX)
        except OSError:
            return download(), False
        try:
            with path.open('rb') as stream:
                checksum = stream.read(32)
                data = stream.read(MAX_RIGHTS_BYTES + 1)
            if 0 < len(data) <= MAX_RIGHTS_BYTES and sha256(key + data).digest() == checksum:
                return data, True
        except OSError:
            pass
        data = download()
        try:
            temporary = path.with_suffix('.writing')
            temporary.write_bytes(sha256(key + data).digest() + data)
            temporary.replace(path)
        except OSError:
            pass  # The original response still goes to the attempt's own rights object.
        return data, False
