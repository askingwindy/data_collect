"""Bounded batches, sorted 16-byte postings and an immutable input during each merge."""
from collections import Counter
from concurrent.futures import ProcessPoolExecutor
from hashlib import sha256
from heapq import merge
from itertools import combinations
import json
import os
from pathlib import Path
import signal
from struct import Struct

import numpy as np
from .signatures import SIGNATURE_TAG

BUCKETS = tuple(f'{kind}_{i:02}.bin' for kind, n in
                [('logic_band', 14), ('frag_shard', 16)] for i in range(n))
POSTING = Struct('>QQ')
HOT_LIMIT = 200
SMALL_BATCH_ROWS = 500
SMALL_INDEX_BYTES = 16 * 1024 * 1024
BASE = 'signatures/base'


def active(bitmap, number):
    return number >> 3 < len(bitmap) and bitmap[number >> 3] & (1 << (number & 7))


def split(rows):
    """Expand only the current batch. Zero is a valid hash, never a padding sentinel."""
    ids = np.fromiter((r[0] for r in rows), dtype='>u8', count=len(rows))
    hashes = np.empty((len(rows), 46), dtype='>u8')
    lengths = np.empty(len(rows), dtype=np.uint8)
    for i, (_, blob) in enumerate(rows):
        if not valid_blob(blob):
            raise ValueError('Invalid compact signature length')
        n = (len(blob) - len(SIGNATURE_TAG)) // 8
        hashes[i, :n] = np.frombuffer(blob[len(SIGNATURE_TAG):], dtype='>u8')
        lengths[i] = n - 14
    for i in range(14):
        yield np.column_stack((hashes[:, i], ids)).astype('>u8').tobytes()
    r, c = np.nonzero(np.arange(32) < lengths[:, None])
    values = hashes[r, c + 14]
    del hashes, c
    for i in range(16):
        mask = (values & 15) == i
        yield np.column_stack((values[mask], ids[r[mask]])).astype('>u8').tobytes()


def valid_blob(blob):
    return (blob.startswith(SIGNATURE_TAG) and len(SIGNATURE_TAG) + 112 <= len(blob) <= len(SIGNATURE_TAG) + 368
            and not (len(blob) - len(SIGNATURE_TAG)) % 8)


def old_postings(path, expected):
    if expected is None:
        if path.exists():
            raise ValueError(f'Untracked signature bucket {path.name}')
        return
    check = sha256()
    previous = None
    with path.open('rb') as stream:
        while chunk := stream.read(1024 * 1024):
            check.update(chunk)
            if len(chunk) % POSTING.size:
                raise ValueError(f'Truncated signature bucket {path.name}')
            for entry in POSTING.iter_unpack(chunk):
                if previous is not None and entry <= previous:
                    raise ValueError(f'Unsorted signature bucket {path.name}')
                previous = entry
                yield entry
    if check.hexdigest() != expected:
        raise ValueError(f'Corrupted signature bucket {path.name}')


def stage_bucket(path, expected, packed, bitmap, grouped=False):
    """A worker writes only a disposable sibling. The parent alone publishes files."""
    values = np.frombuffer(packed, dtype='>u8').reshape(-1, 2)
    order = np.lexsort((values[:, 1], values[:, 0]))
    incoming = POSTING.iter_unpack(values[order].tobytes())
    fresh = set(map(int, values[:, 1]))
    pairs, hot = Counter(), []
    group, previous, count = [], None, 0
    digest = sha256()

    def emit(key):
        if fresh.isdisjoint(group):
            return
        if grouped or len(group) > HOT_LIMIT:
            hot.append((path.name, key, group.copy()))
        elif len(group) > 1:
            pairs.update((a, b) for a, b in combinations(group, 2) if a in fresh or b in fresh)

    # Process even an already merged incoming posting as new for pair discovery on retry.
    with path.with_suffix('.tmp').open('wb') as out:
        buffer = bytearray()
        for entry in merge(old_postings(path, expected), incoming):
            if entry == previous:
                continue
            key, number = entry
            if previous is not None and previous[0] != key:
                if len(group) > 1:
                    emit(previous[0])
                group.clear()
            if active(bitmap, number):
                group.append(number)
            previous = entry
            buffer.extend(POSTING.pack(key, number))
            count += 1
            if len(buffer) >= 1024 * 1024:
                out.write(buffer)
                digest.update(buffer)
                buffer.clear()
        if len(group) > 1:
            emit(previous[0])
        out.write(buffer)
        digest.update(buffer)
        out.flush()
        os.fsync(out.fileno())
    return path.name, digest.hexdigest(), count, pairs, hot


def sync_dir(folder):
    fd = os.open(folder, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def finish_renames(folder, after_rename=None):
    """Complete interrupted renames. The SQL buffer still owns all unfinished work."""
    pending = folder / 'state.tmp'
    if not pending.exists():
        return
    if set(json.loads(pending.read_bytes())['checksums']) != set(BUCKETS):
        raise ValueError('Incomplete staged manifest')
    for name in BUCKETS:
        path = folder / name
        tmp = path.with_suffix('.tmp')
        if tmp.exists():
            os.replace(tmp, path)
            if after_rename:
                after_rename(name)
        elif not path.exists():
            raise ValueError(f'Missing staged bucket {name}')
    sync_dir(folder)
    os.replace(pending, folder / 'state.json')
    sync_dir(folder)


def _finish_bucket():
    # Ctrl-C reaches the whole terminal group. The parent owns the merge and
    # handles shutdown after publishing; child processes must finish their jobs.
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    signal.signal(signal.SIGTERM, signal.SIG_IGN)


def stage(folder, rows, bitmap, workers, resolve_groups=None):
    """Merge one bounded batch with the entire historical index, retaining all historical IDs."""
    folder = Path(folder)
    folder.mkdir(parents=True, exist_ok=True)
    finish_renames(folder)
    current = folder / 'state.json'
    prior = json.loads(current.read_bytes())['checksums'] if current.exists() else {}
    if current.exists() and set(prior) != set(BUCKETS):
        raise ValueError('Incomplete signature index manifest')
    pairs, hot, sums, total = {}, [], {}, 0

    def collect(result):
        nonlocal total
        name, checksum, count, found, unresolved = result
        if resolve_groups is not None:
            found, unresolved = resolve_groups(unresolved, {n for n, _ in rows})
        sums[name] = checksum
        total += count
        stream = name.split('_')[0]
        for pair, hits in found.items():
            if pair not in pairs:
                pairs[pair] = dict(logic=0, skel=0, frag=0)
            pairs[pair][stream] += hits
        hot.extend(unresolved)

    jobs = ((folder / name, prior.get(name), data, bitmap, resolve_groups is not None)
            for name, data in zip(BUCKETS, split(rows)))
    existing_bytes = 0
    if workers > 1 and len(rows) < SMALL_BATCH_ROWS:
        existing_bytes = sum((folder / name).stat().st_size for name in BUCKETS if (folder / name).exists())
        if existing_bytes < SMALL_INDEX_BYTES:
            workers = 1
    if workers == 1:
        for job in jobs:
            collect(stage_bucket(*job))
    else:
        with ProcessPoolExecutor(max_workers=workers, initializer=_finish_bucket) as pool:
            pending = []
            for job in jobs:
                pending.append(pool.submit(stage_bucket, *job))
                if len(pending) >= workers * 2:
                    collect(pending.pop(0).result())
            for future in pending:
                collect(future.result())
    state = dict(checksums=sums, postings=total, batch=len(rows), pairs=len(pairs),
                 bitmap_bytes=len(bitmap), hot_buckets=len(hot), disk_bytes=total * POSTING.size)
    return state, pairs, hot


def publish(folder, state, after_rename=None):
    with (folder / 'state.writing').open('w') as stream:
        json.dump(state, stream, sort_keys=True)
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(folder / 'state.writing', folder / 'state.tmp')
    sync_dir(folder)
    finish_renames(folder, after_rename)
