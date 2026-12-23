"""Compare complete rendered texts, retaining pair evidence and CPU leases."""
from contextlib import contextmanager
from hashlib import sha256
import json
import random
import time

import pymysql

from .objects import pair_key, text_key
from .store import TaskOwnershipError
from .signatures import direct_decisions, exempt_group, overlap


def _is_lock_retryable(exc):
    return (isinstance(exc, pymysql.err.OperationalError)
            and bool(exc.args) and exc.args[0] in (1213, 1205))


def _with_deadlock_retry(fn, max_attempts=5, base_delay=0.02):
    for attempt in range(max_attempts):
        try:
            return fn()
        except Exception as exc:
            if not _is_lock_retryable(exc) or attempt + 1 >= max_attempts:
                raise
            time.sleep(base_delay * (2 ** attempt) * (0.5 + random.random() * 0.5))


class InvalidBody(ValueError):
    """Missing or inconsistent original, requiring a human decision."""


@contextmanager
def transaction(store):
    store.conn.begin()
    try:
        yield
        store.conn.commit()
    except BaseException:
        store.conn.rollback()
        raise


def claim(store, worker, lease_seconds=600):
    if not worker.strip() or lease_seconds < 1:
        raise ValueError('Expected worker and positive lease')
    # Wait for the index writer to publish both texts and their complete neighbourhood.
    def _claim():
        with transaction(store):
            for status, due in (('running_cpu', 'lease_until'), ('queued_cpu', 'next_run_at')):
                rows = store.query(
                    f"SELECT * FROM data_pair_review_task WHERE status=%s AND {due}<=NOW(6) "
                    "AND NOT EXISTS (SELECT 1 FROM data_text t WHERE t.text_id IN (text_id_a,text_id_b) "
                    "AND t.dedup_state='pending') "
                    f"ORDER BY {due},task_id LIMIT 1 FOR UPDATE SKIP LOCKED", (status,))
                if rows:
                    break
            if not rows:
                return None
            task = rows[0]
            store.execute("UPDATE data_pair_review_task SET status=%s,worker=%s,attempt_no=attempt_no+1,"
                          "lease_until=TIMESTAMPADD(SECOND,%s,NOW(6)) WHERE task_id=%s",
                          ('running_cpu', worker, lease_seconds, task['task_id']))
            return store.query('SELECT * FROM data_pair_review_task WHERE task_id=%s', (task['task_id'],))[0]
    return _with_deadlock_retry(_claim)


def evidence(store, task):
    a, b = task['text_id_a'], task['text_id_b']
    if task['evidence_key'] != pair_key(a, b, task['evidence_sha256']):
        raise ValueError('Pair evidence key mismatch')
    raw = store.objects.read(task['evidence_key'])
    if sha256(raw).digest() != task['evidence_sha256']:
        raise ValueError('Pair evidence checksum mismatch')
    record = json.loads(raw)
    if (record['ids'] != [a, b] or record['sha256'] != [task['sha_a'].hex(), task['sha_b'].hex()]):
        raise ValueError('Pair evidence identity mismatch')
    return record


def require_current(store, task, *, lock=True):
    rows = store.query("SELECT * FROM data_pair_review_task WHERE task_id=%s AND status=%s "
                       "AND worker=%s AND attempt_no=%s AND lease_until>NOW(6)" + (" FOR UPDATE" if lock else ""),
                       (task['task_id'], task['status'], task['worker'], task['attempt_no']))
    if not rows or any(rows[0][k] != task[k] for k in
                       ('text_id_a', 'text_id_b', 'sha_a', 'sha_b', 'evidence_key', 'evidence_sha256', 'hit_summary')):
        raise TaskOwnershipError('Expired or superseded pair attempt')


def check_hashes(store, task, *, lock=False):
    ids = (task['text_id_a'], task['text_id_b'])
    rows = store.query('SELECT text_id,text_sha256 FROM data_text WHERE text_id IN (%s,%s) '
                       'ORDER BY text_id' + (' FOR UPDATE' if lock else ''), ids)
    if [(r['text_id'], r['text_sha256']) for r in rows] != [(ids[0], task['sha_a']), (ids[1], task['sha_b'])]:
        raise InvalidBody('Current text differs from pair task')


def check_rejection_scope(store, task):
    from .dedup import _sources
    ids = (task['text_id_a'], task['text_id_b'])
    sources = _sources(store, ids)
    if exempt_group(sources[n] for n in ids):
        raise ValueError('Different numbered PRs in one repository are not duplicates')


def finish(store, task, review, *, hold):
    a, b = task['text_id_a'], task['text_id_b']
    store.execute("UPDATE data_pair_review_task SET status='done',result_review_id=%s,lease_until=NULL "
                  "WHERE task_id=%s", (review, task['task_id']))
    if hold:
        store.execute("UPDATE data_text SET content_status='pending_human' WHERE text_id IN (%s,%s) "
                      "AND content_status IN ('pending_review','pending_dedup','eligible','selected')", (a, b))
    else:
        for number in (a, b):
            if not open_pair(store, number):
                store.execute("UPDATE data_text SET content_status='pending_review' "
                              "WHERE text_id=%s AND content_status='pending_dedup'", (number,))


def open_pair(store, number):
    return bool(store.query("SELECT task_id FROM data_pair_review_task WHERE (text_id_a=%s OR text_id_b=%s) "
                            "AND status<>'done' LIMIT 1", (number, number)))


def retry(store, task, error):
    delay = min(3600, 30 * 2 ** min(task['attempt_no'] - 1, 7))
    message = f'{type(error).__name__}: {str(error)[:500]}'
    def _retry():
        with transaction(store):
            require_current(store, task)
            store.execute("UPDATE data_pair_review_task SET status=%s,lease_until=NULL,last_error=%s,"
                          "next_run_at=TIMESTAMPADD(SECOND,%s,NOW(6)) WHERE task_id=%s",
                          ('queued_cpu', message, delay, task['task_id']))
    _with_deadlock_retry(_retry)


def original(store, task, side):
    number, digest = task['text_id_' + side], task['sha_' + side]
    location = text_key(digest)
    rows = store.query('SELECT text_location,text_sha256 FROM data_text WHERE text_id=%s', (number,))
    if not rows or rows[0]['text_sha256'] != digest or rows[0]['text_location'] != location:
        raise InvalidBody(f'Missing or inconsistent original {number}')
    try:
        raw = store.objects.read(location)
    except OSError as exc:
        if isinstance(exc, FileNotFoundError) or getattr(exc.__cause__, 'status', None) == 404:
            raise InvalidBody(f'Missing original {location}') from exc
        raise
    if sha256(raw).digest() != digest:
        raise InvalidBody(f'Original checksum mismatch {location}')
    try:
        return raw.decode('utf-8')
    except UnicodeDecodeError as exc:
        raise InvalidBody(f'Invalid UTF-8 {location}') from exc


def context_snippets(left, right):
    """Readable bounded context is still useful when no matching interval exists."""
    result = []
    lines = [c.removesuffix('\n').split('\n') for c in (left, right)]
    if any(not any(line.strip() for line in side) for side in lines):
        return result
    for fraction in (0, .5, 1):
        snippet = dict(kind='context', limitation='Context only; not an aligned or matching interval')
        for side, values in zip(('left', 'right'), lines):
            start = min(int((len(values) - 1) * fraction), max(0, len(values) - 3))
            # Find nearby readable context, including for originals with long blank tails.
            if not any(v.strip() for v in values[start:start+3]):
                start = next(i for i, v in enumerate(values) if v.strip())
            text = '\n'.join(values[start:start+3])[:1200]
            if not text.strip():
                start = next(i for i in range(start, len(values)) if values[i].strip())
                text = values[start].lstrip()[:1200]
            snippet[side] = dict(start=start+1, end=start+1+text.count('\n'), text=text)
        if snippet not in result:
            result.append(snippet)
    return result


def _settle(store, seeds):
    """Resolve direct verified edges only when all neighbouring CPU work is known.

    A path through another repository never constitutes a rejection. New neighbours
    added after the locks are released compare against the already checked history.
    """
    if store.query("SELECT task_id FROM data_pair_review_task WHERE (text_id_a IN %s OR text_id_b IN %s) "
                   "AND status IN ('queued_cpu','running_cpu') LIMIT 1 FOR UPDATE", (seeds, seeds)):
        return {}
    frontier = set(seeds)
    visited, edges, history = set(), {}, set()
    while frontier:
        batch = sorted(frontier)
        visited.update(batch)
        frontier.clear()
        tasks = store.query(
            "SELECT * FROM data_pair_review_task WHERE (text_id_a IN %s OR text_id_b IN %s) "
            "AND status IN ('verified','queued_cpu','running_cpu') ORDER BY task_id FOR UPDATE", (batch, batch))
        for task in tasks:
            if task['status'] != 'verified':
                return {}
            pair = task['text_id_a'], task['text_id_b']
            edges[pair] = task
            frontier.update(set(pair) - visited)
            history.update(json.loads(task['hit_summary']).get('history', []))
    if not edges:
        return {}
    numbers = sorted({n for pair in edges for n in pair})
    rows = store.query('SELECT text_id,text_sha256,content_status FROM data_text WHERE text_id IN %s '
                       'ORDER BY text_id FOR UPDATE', (numbers,))
    digests = {r['text_id']: r['text_sha256'] for r in rows}
    protected = {r['text_id'] for r in rows if r['content_status'] == 'selected'}
    protected.update(r['text_id'] for r in store.query(
        'SELECT text_id FROM data_selection WHERE text_id IN %s UNION SELECT text_id FROM output_delivery_sample '
        'WHERE text_id IN %s', (numbers, numbers)))
    excluded = {r['text_id'] for r in rows if r['content_status'] == 'rejected'}
    for (a, b), task in list(edges.items()):
        digest = task.get('evidence_sha256')
        if (digests[a] != task['sha_a'] or digests[b] != task['sha_b'] or not digest
                or task.get('evidence_key') != pair_key(a, b, digest)):
            review = store.execute("INSERT INTO data_review(text_id,related_text_id,check_name,result,reason) "
                                   "VALUES(%s,%s,'pair_alignment','hold',%s)",
                                   (a, b, 'Whole text evidence or body binding changed'))
            finish(store, task, review, hold=True)
            edges.pop((a, b))
    usable = {p for p in edges if excluded.isdisjoint(p)}
    from .dedup import _sources
    sources = _sources(store, numbers)
    rejected = direct_decisions(usable, digests, history, protected, sources)
    for (a, b), task in edges.items():
        if a in protected and b in protected:
            # Neither an earlier selection nor an assigned delivery may be overwritten.
            store.execute("UPDATE data_pair_review_task SET status='queued',attempt_no=0,worker=NULL "
                          "WHERE task_id=%s", (task['task_id'],))
            continue
        loser = a if rejected.get(a) == b else b if rejected.get(b) == a else None
        proof = dict(task_id=task['task_id'], evidence_key=task['evidence_key'],
                     rejected_text_id=loser, kept_text_id=rejected.get(loser),
                     priority='selected, history, distinct same-repo PRs with a common neighbour, first 16 hexadecimal SHA-256 digits',
                     history=sorted(history.intersection((a,b))))
        result = 'duplicate' if loser else 'superseded'
        review = store.execute("INSERT INTO data_review(text_id,related_text_id,check_name,result,reason) "
                               "VALUES(%s,%s,'pair_cpu',%s,%s)", (a, b, result, json.dumps(proof)))
        finish(store, task, review, hold=False)
    if rejected:
        store.execute("UPDATE data_text SET content_status='rejected' WHERE text_id IN %s", (sorted(rejected),))
    return rejected


def _whole_pair(store, task, left, right):
    """Apply the two-line rule to material-bound pairs and retain replayable evidence."""
    a, b = task['text_id_a'], task['text_id_b']
    metrics = overlap(left, right)
    proof = dict(mode='whole_text', full_metrics=metrics, snippets=context_snippets(left, right))
    record = dict(ids=[a, b], sha256=[task['sha_a'].hex(), task['sha_b'].hex()], differences=proof)
    raw = json.dumps(record, ensure_ascii=False, sort_keys=True, separators=(',', ':')).encode()
    digest = sha256(raw).digest()
    require_current(store, task, lock=False)
    key = store.objects.put(pair_key(a, b, digest), raw)
    def _commit():
        with transaction(store):
            check_hashes(store, task, lock=True)
            require_current(store, task)
            from .dedup import _sources
            aliases = _sources(store, (a, b))
            exempt = exempt_group((aliases[a], aliases[b]))
            status = 'verified' if metrics['duplicate'] and not exempt else 'done'
            store.execute('UPDATE data_pair_review_task SET evidence_key=%s,evidence_sha256=%s,status=%s,'
                          'lease_until=NULL WHERE task_id=%s', (key, digest, status, task['task_id']))
            decision = 'same_project_pr' if exempt else 'duplicate' if metrics['duplicate'] else 'independent'
            reason = dict(task_id=task['task_id'], evidence_key=key, whole_text=metrics)
            review = store.execute("INSERT INTO data_review(text_id,related_text_id,check_name,result,reason) "
                                   "VALUES(%s,%s,'pair_overlap',%s,%s)", (a, b, decision, json.dumps(reason)))
            if status == 'done':
                finish(store, task, review, hold=False)
                # Independent edges do not connect two sets of duplicate decisions.
                rejected = _settle(store, [a]) | _settle(store, [b])
            else:
                rejected = _settle(store, [a, b])
                status = store.query('SELECT status FROM data_pair_review_task WHERE task_id=%s',
                                     (task['task_id'],))[0]['status']
            return status, decision, rejected
    status, decision, rejected = _with_deadlock_retry(_commit)
    return dict(status=status, decision=decision, whole_text=metrics, rejected=rejected)


def verify_one(store, worker, lease_seconds=600):
    task = claim(store, worker, lease_seconds)
    if not task:
        return None
    result = dict(task_id=task['task_id'], attempt_no=task['attempt_no'])
    try:
        try:
            left, right = (original(store, task, side) for side in 'ab')
            return dict(result, **_whole_pair(store, task, left, right))
        except TaskOwnershipError:
            raise
        except InvalidBody as exc:
            ids = (task['text_id_a'], task['text_id_b'])
            def _hold():
                with transaction(store):
                    store.query("SELECT text_id FROM data_text WHERE text_id IN (%s,%s) ORDER BY text_id FOR UPDATE", ids)
                    require_current(store, task)
                    review = store.execute("INSERT INTO data_review(text_id,related_text_id,check_name,result,reason) "
                                           "VALUES(%s,%s,'pair_alignment','hold',%s)", (*ids, str(exc)))
                    finish(store, task, review, hold=True)
                    # This can be the last outstanding comparison on either side.
                    for number in ids:
                        _settle(store, [number])
                    return review
            review = _with_deadlock_retry(_hold)
            return dict(result, status='done', decision='hold', review_id=review)
        except Exception as exc:
            retry(store, task, exc)
            return dict(result, status='queued_cpu', error=type(exc).__name__)
    except TaskOwnershipError:
        return dict(result, status='superseded')
