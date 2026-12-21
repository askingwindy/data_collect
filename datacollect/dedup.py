"""Single index writer, independent of the collection queue and whole-text comparisons."""
from collections import Counter, defaultdict
from contextlib import contextmanager
from hashlib import file_digest, sha256
from itertools import islice
from itertools import combinations, product
import json
import os
import shutil
from pathlib import Path
from tempfile import TemporaryDirectory

from .objects import text_key
from .pair_review import transaction
from .signature_index import BASE, BUCKETS, active, finish_renames, stage, publish, sync_dir, valid_blob
from .text_review import parse_text_issues
from .signatures import exempt_group, signature

ACTIVE = ('pending_review', 'pending_dedup', 'pending_human', 'eligible', 'selected')


@contextmanager
def writer(store):
    name = 'dc:merge:' + store.database
    if store.query('SELECT GET_LOCK(%s,0) AS acquired', (name,))[0]['acquired'] != 1:
        raise ValueError('Signature merge already running')
    try:
        yield
    finally:
        store.query('SELECT RELEASE_LOCK(%s)', (name,))


def bitmap(store, page=10000):
    """Keyset pagination under one read-only snapshot, one bit per ID including holes."""
    bits = bytearray()
    last = 0
    store.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ')
    store.query('START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY')
    try:
        while True:
            rows = store.query('SELECT text_id,content_status FROM data_text WHERE text_id>%s '
                               'ORDER BY text_id LIMIT %s', (last, page))
            if not rows:
                return bytes(bits)
            last = rows[-1]['text_id']
            bits.extend(bytes(1 + (last >> 3) - len(bits)))
            for row in rows:
                if row['content_status'] in ACTIVE:
                    number = row['text_id']
                    bits[number >> 3] |= 1 << (number & 7)
    finally:
        store.conn.rollback()


def pending(store, limit, page=1000):
    rows, malformed, last, oldest = [], [], 0, 0
    while len(rows) < limit:
        batch = store.query("SELECT s.text_id,s.sig_blob,TIMESTAMPDIFF(SECOND,s.created_at,NOW(6)) AS age "
                            "FROM data_text_signature s JOIN data_text t USING(text_id) "
                            "WHERE s.text_id>%s AND t.dedup_state='pending' ORDER BY s.text_id LIMIT %s",
                            (last, min(limit-len(rows), page)))
        if not batch:
            break
        for item in batch:
            last = item['text_id']
            if valid_blob(item['sig_blob']):
                rows.append((last, item['sig_blob']))
                oldest = max(oldest, item['age'])
            else:
                malformed.append(last)
                hold(store, last, None, 'invalid_signature', 'Invalid compact signature length')
    return rows, malformed, oldest


def _hot_key(reason):
    try:
        proof = json.loads(reason)
        if isinstance(proof['bucket'], str) and type(proof['hash_u64']) is int:
            return proof['bucket'], proof['hash_u64']
    except (ValueError, TypeError, KeyError):
        pass
    return None


def hold(store, a, b, check, reason):
    """Keep an unresolved issue visible without blocking unrelated texts."""
    if check == 'hot_bucket' and b is None and (key := _hot_key(reason)) is not None:
        _record_hot(store, {a: {key: reason}})
        return
    with transaction(store):
        store.execute("UPDATE data_text SET content_status='pending_human' WHERE text_id IN (%s,%s) "
                      "AND content_status IN ('pending_dedup','pending_review','eligible','selected')",
                      (a, b))
        if not store.query('SELECT review_id FROM data_review WHERE text_id=%s AND related_text_id <=> %s '
                           'AND check_name=%s AND reason=%s LIMIT 1', (a, b, check, reason)):
            store.execute("INSERT INTO data_review(text_id,related_text_id,check_name,result,reason) "
                          "VALUES(%s,%s,%s,'hold',%s)", (a, b, check, reason))


def _sources(store, numbers):
    by_text = defaultdict(list)
    numbers = sorted(numbers)
    for i in range(0, len(numbers), 1000):
        for row in store.query("SELECT c.text_id,c.kind,c.native_key,s.project FROM data_candidate c "
                               "JOIN data_source_registry s USING(source_id) WHERE c.text_id IN %s",
                               (numbers[i:i+1000],)):
            by_text[row['text_id']].append(row)
    return by_text


def hold_hot_buckets(store, hot):
    """Keep one finding per text and bucket key. The first active count is evidence only."""
    by_text = defaultdict(dict)
    sources = _sources(store, {n for _, _, members in hot for n in members})
    for name, key, members in hot:
        if exempt_group(sources[n] for n in members):
            continue
        reason = json.dumps(dict(bucket=name, hash_u64=key, active=len(members)))
        for number in members:
            by_text[number][name, key] = reason
    return _record_hot(store, by_text)


def source_groups(store, groups, fresh):
    """Partition PR siblings before pair expansion or the hot-bucket decision."""
    from .signature_index import HOT_LIMIT
    sources = _sources(store, {n for _, _, members in groups for n in members})
    found, hot = Counter(), []
    for name, key, members in groups:
        partitions = defaultdict(list)
        for n in members:
            aliases = sources[n]
            # Only unambiguous PR bodies can share an exempt partition.
            if len(aliases) == 1 and aliases[0]['kind'] == 'pr':
                group_key = aliases[0]['project'].lower()
            else:
                group_key = n
            partitions[group_key].append(n)
        blocks = []
        for block in partitions.values():
            if len(block) > 1 and not exempt_group(sources[n] for n in block):
                blocks.extend([[n] for n in block])
            else:
                blocks.append(block)
        old_counts = [sum(n not in fresh for n in block) for block in blocks]
        work = 0
        for (a, old_a), (b, old_b) in combinations(zip(blocks, old_counts), 2):
            work += len(a) * len(b) - old_a * old_b
            if work > HOT_LIMIT * (HOT_LIMIT - 1) // 2:
                break
        if work > HOT_LIMIT * (HOT_LIMIT - 1) // 2:
            hot.append((name, key, members))
            continue
        for a, b in combinations(blocks, 2):
            found.update(tuple(sorted((x, y))) for x, y in product(a, b) if x in fresh or y in fresh)
    return found, hot


def _record_hot(store, by_text):
    numbers = sorted(by_text)
    added = 0
    for start in range(0, len(numbers), 128):
        batch = numbers[start:start + 128]
        with transaction(store):
            # Serialize with text resolutions, using the same row order as pair dispatch.
            texts = store.query("SELECT text_id,content_status FROM data_text WHERE text_id IN %s "
                                "ORDER BY text_id FOR UPDATE", (batch,))
            ledger = store.query(
                "SELECT review_id,text_id,related_text_id,check_name,result,reason "
                "FROM data_review FORCE INDEX (by_text) WHERE text_id IN %s "
                "AND item_id IS NULL AND related_text_id IS NULL "
                "AND ((check_name='hot_bucket' AND result='hold') OR check_name='text_resolution') "
                "ORDER BY review_id", (batch,))
            # Previously resolved keys also count as seen. Keep every earlier receipt,
            # including multiple still-open findings for the same key.
            for row in ledger:
                if row['check_name'] == 'hot_bucket':
                    by_text[row['text_id']].pop(_hot_key(row['reason']), None)
            pending = {r['text_id'] for r in parse_text_issues(ledger)[0]}
            changed, values = [], []
            for text in texts:
                number, status = text['text_id'], text['content_status']
                if status not in ACTIVE:
                    continue
                if status != 'pending_human' and (by_text[number] or number in pending):
                    changed.append(number)
                values.extend((number, 'hot_bucket', 'hold', reason) for reason in by_text[number].values())
            if changed:
                store.execute("UPDATE data_text SET content_status='pending_human' WHERE text_id IN %s",
                              (changed,))
            if values:
                store.executemany("INSERT INTO data_review(text_id,check_name,result,reason) "
                                  "VALUES(%s,%s,%s,%s)", values)
                added += len(values)
    return added


def cross_line_pairs(store, rows, bits, pairs):
    """A small PR can be contained in a much larger repo with no shared bands."""
    fresh = {n for n, _ in rows}
    incoming = {'repo': defaultdict(set), 'pr': defaultdict(set)}
    numbers = sorted(n for n in fresh if active(bits, n))
    for i in range(0, len(numbers), 1000):
        for row in store.query("SELECT source_id,kind,text_id FROM data_candidate "
                               "WHERE text_id IN %s AND kind IN ('repo','pr')", (numbers[i:i+1000],)):
            incoming[row['kind']][row['source_id']].add(row['text_id'])
    for kind, other in (('repo', 'pr'), ('pr', 'repo')):
        groups = incoming[kind]
        sources = sorted(groups)
        for i in range(0, len(sources), 500):
            peers = store.query("SELECT c.source_id,c.text_id,t.dedup_state FROM data_candidate c "
                                "JOIN data_text t USING(text_id) WHERE c.source_id IN %s AND c.kind=%s "
                                "AND t.content_status IN %s", (sources[i:i+500], other, ACTIVE))
            for peer in peers:
                b = peer['text_id']
                if not active(bits, b) or (b not in fresh and peer['dedup_state'] != 'checked'):
                    continue
                for a in groups[peer['source_id']]:
                    if a != b:
                        pair = min(a, b), max(a, b)
                        pairs.setdefault(pair, dict(logic=0, skel=0, frag=0))['cross_line'] = True


def dispatch(store, pairs):
    """The merge lock serializes producers. Lock texts in the same order as reviewers."""
    ordered = sorted(pairs)
    queued = 0
    for i in range(0, len(ordered), 500):
        batch = ordered[i:i+500]
        ids = sorted({n for pair in batch for n in pair})
        with transaction(store):
            rows = store.query("SELECT text_id,text_sha256,dedup_state FROM data_text WHERE text_id IN %s "
                               "ORDER BY text_id FOR UPDATE", (ids,))
            hashes = {r['text_id']: r['text_sha256'] for r in rows}
            history = {r['text_id'] for r in rows if r['dedup_state'] == 'checked'}
            sources = _sources(store, ids)
            batch = [(a, b) for a, b in batch if not exempt_group((sources[a], sources[b]))]
            if not batch:
                continue
            existing = store.query(
                "SELECT text_id_a,text_id_b FROM data_pair_review_task WHERE (text_id_a,text_id_b) IN %s "
                "UNION ALL SELECT text_id,related_text_id FROM data_review WHERE (text_id,related_text_id) IN %s "
                "AND check_name='pair_cpu' AND result='shared_context'", (batch, batch))
            seen = {(r['text_id_a'], r['text_id_b']) for r in existing}
            fresh = [pair for pair in batch if pair not in seen]
            if not fresh:
                continue
            values = []
            for a, b in fresh:
                hits = dict(pairs[a, b])
                hits['history'] = sorted(history.intersection((a, b)))
                values.append((a, b, hashes[a], hashes[b], json.dumps(hits), 'queued_cpu'))
            store.execute("INSERT INTO data_pair_review_task(text_id_a,text_id_b,sha_a,sha_b,hit_summary,status) "
                          "VALUES " + ','.join(['(%s,%s,%s,%s,%s,%s)'] * len(values)),
                          [v for row in values for v in row])
            store.execute("UPDATE data_text SET content_status='pending_dedup' WHERE text_id IN %s "
                          "AND content_status IN ('pending_review','pending_dedup','eligible')",
                          (sorted({n for pair in fresh for n in pair}),))
            queued += len(fresh)
    return queued


def acknowledge(store, rows):
    for i in range(0, len(rows), 500):
        ids = [number for number, blob in rows[i:i+500]]
        placeholders = ','.join(['%s'] * len(ids))
        with transaction(store):
            store.execute("UPDATE data_text SET dedup_state='checked' WHERE text_id IN (" + placeholders + ')', ids)
            store.execute('DELETE FROM data_text_signature WHERE text_id IN (' + placeholders + ')', ids)


def restore(store, folder):
    """Restore the fixed OSS copy to an empty replacement machine."""
    state = store.objects.read(BASE + '/state.json')
    sums = json.loads(state)['checksums']
    if set(sums) != set(BUCKETS):
        raise ValueError('Incomplete backup manifest')
    folder.mkdir(parents=True, exist_ok=True)
    for name in BUCKETS:
        target = folder / (name + '.restore')
        with store.objects.local(BASE + '/' + name) as copy, copy.open('rb') as stream:
            if file_digest(stream, 'sha256').hexdigest() != sums[name]:
                raise ValueError(f'Incomplete backup for {name}')
            shutil.copyfile(copy, target)
        with target.open('rb') as synced:
            os.fsync(synced.fileno())
    for name in BUCKETS:
        os.replace(folder / (name + '.restore'), folder / name)
    sync_dir(folder)
    manifest = folder / 'state.restore'
    with manifest.open('wb') as stream:
        stream.write(state)
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(manifest, folder / 'state.json')
    sync_dir(folder)


def _checked_signatures(store, state='checked'):
    last = 0
    while True:
        texts = store.query("SELECT text_id,text_sha256,text_location,text_bytes,line_breaks FROM data_text "
                            "WHERE text_id>%s AND dedup_state=%s ORDER BY text_id LIMIT 1000", (last, state))
        if not texts:
            return
        ids = [text['text_id'] for text in texts]
        languages = defaultdict(set)
        for row in store.query('SELECT text_id,primary_language FROM data_candidate WHERE text_id IN %s', (ids,)):
            if row['primary_language']:
                languages[row['text_id']].add(row['primary_language'])
        # A reprocessed item keeps its language and original processing receipt.
        # Inactive IDs remain in the postings. The regular bitmap controls eligibility.
        detached = sorted(set(ids) - languages.keys())
        if detached:
            for row in store.query("SELECT r.text_id,c.primary_language FROM data_review r "
                                   "JOIN data_candidate c USING(item_id) WHERE r.text_id IN %s "
                                   "AND r.check_name IN ('processing','reprocess')", (detached,)):
                if row['primary_language']:
                    languages[row['text_id']].add(row['primary_language'])
        for text in texts:
            last, digest = text['text_id'], text['text_sha256']
            if len(languages[last]) != 1:
                raise ValueError(f'Missing or ambiguous signature language for text {last}')
            if text['text_location'] != text_key(digest):
                raise ValueError(f'Incorrect location for text {last}')
            raw = store.objects.read(text['text_location'])
            if (len(raw) != text['text_bytes'] or raw.count(b'\n') != text['line_breaks']
                    or sha256(raw).digest() != digest):
                raise ValueError(f'Invalid body for text {last}')
            yield last, signature(raw.decode('utf-8'), languages[last].pop())


def rebuild_index(store, *, limit=100000, workers=2):
    """Reconstruct acknowledged postings and refresh derived pending signatures, preserving age and state."""
    if min(limit, workers) < 1:
        raise ValueError('Invalid rebuild limits')
    folder = store.work / BASE
    with writer(store):
        folder.mkdir(parents=True, exist_ok=True)
        finish_renames(folder)
        with TemporaryDirectory(dir=folder.parent) as tmp:
            scratch = Path(tmp)
            total = 0
            rows = _checked_signatures(store)
            while batch := list(islice(rows, limit)):
                # An empty bitmap suppresses new review work while preserving every posting.
                state, _, _ = stage(scratch, batch, b'', workers)
                total += len(batch)
                state['rebuilt'] = total
                publish(scratch, state)
            refreshed = 0
            for number, blob in _checked_signatures(store, 'pending'):
                with transaction(store):
                    store.execute('UPDATE data_text_signature SET sig_blob=%s WHERE text_id=%s', (blob, number))
                refreshed += 1
            if not total:
                if not refreshed:
                    raise ValueError('No checked or pending texts to rebuild')
                state, _, _ = stage(scratch, [], b'', workers)
                publish(scratch, state)
            store.objects.backup_index(scratch, state['checksums'])
            for name in BUCKETS:
                os.replace(scratch / name, (folder / name).with_suffix('.tmp'))
            publish(folder, state)
            return dict(rebuilt=total, postings=state['postings'], disk_bytes=state['disk_bytes'],
                        refreshed_pending=refreshed, oss_backup=store.objects.bucket is not None)


def merge_pending(store, *, limit=100000, workers=2, after_rename=None, min_pending=1, max_wait=0):
    if not 1 <= min_pending <= limit or workers < 1 or max_wait < 0 or (min_pending > 1 and not max_wait):
        raise ValueError('Invalid merge limits')
    with writer(store):
        folder = store.work / BASE
        if (folder / 'state.tmp').exists():
            finish_renames(folder)
        manifest = folder / 'state.json'
        if manifest.exists() and set(json.loads(manifest.read_bytes())['checksums']) != set(BUCKETS):
            raise ValueError('Signature index layout differs; rebuild from final bodies before merging')
        if not (folder / 'state.json').exists() and not (folder / 'state.tmp').exists():
            if store.query("SELECT text_id FROM data_text WHERE dedup_state='checked' LIMIT 1"):
                if store.mode != 'prod':
                    raise ValueError('Local index missing for already checked texts')
                restore(store, folder)
        rows, malformed, oldest = pending(store, limit)
        if not rows:
            return dict(batch=0, malformed=malformed)
        if len(rows) < min_pending and oldest < max_wait:
            return dict(batch=0, waiting=len(rows), oldest_seconds=oldest, malformed=malformed)
        bits = bitmap(store)
        state, pairs, hot = stage(folder, rows, bits, workers,
                                 resolve_groups=lambda groups, fresh: source_groups(store, groups, fresh))
        cross_line_pairs(store, rows, bits, pairs)
        state['pairs'] = len(pairs)
        state['malformed'] = malformed
        state['new_hot_holds'] = hold_hot_buckets(store, hot)
        state['queued_cpu'] = dispatch(store, pairs)
        state['existing'] = len(pairs) - state['queued_cpu']
        publish(folder, state, after_rename)
        store.objects.backup_index(folder, state['checksums'])
        acknowledge(store, rows)
        return {k: v for k, v in state.items() if k != 'checksums'}
