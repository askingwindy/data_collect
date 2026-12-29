"""Compare complete rendered texts with strict exclusive CPU claims and explicit recovery."""
from contextlib import contextmanager
from hashlib import sha256
import json
import random
import time

import pymysql

from .objects import pair_key, text_key
from .store import TaskOwnershipError
from .signatures import direct_decisions, exempt_group, overlap, pair_disposition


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
    if not worker.strip() or (lease_seconds is not None and lease_seconds < 1):
        raise ValueError('Expected worker and positive lease')
    # Wait for the index writer to publish both texts and their complete neighbourhood.
    # Strict exclusivity: only claim queued_cpu rows; never auto-reclaim running_cpu rows.
    def _claim():
        with transaction(store):
            rows = store.query(
                "SELECT task_id FROM data_pair_review_task WHERE status='queued_cpu' AND next_run_at<=NOW(6) "
                "AND NOT EXISTS (SELECT 1 FROM data_text t WHERE t.text_id IN (text_id_a,text_id_b) "
                "AND t.dedup_state='pending') "
                "ORDER BY next_run_at,task_id LIMIT 1 FOR UPDATE SKIP LOCKED")
            if not rows:
                return None
            task = rows[0]
            store.execute("UPDATE data_pair_review_task SET status=%s,worker=%s,attempt_no=attempt_no+1,"
                          "lease_until=NULL WHERE task_id=%s",
                          ('running_cpu', worker, task['task_id']))
            return store.query('SELECT * FROM data_pair_review_task WHERE task_id=%s', (task['task_id'],))[0]
    return _with_deadlock_retry(_claim)


def recover(store, task_id, reason, worker, attempt_no):
    """Explicit operator recovery for a stuck running_cpu pair task after verifying the worker stopped."""
    if not (worker or '').strip() or type(attempt_no) is not int or attempt_no < 1 or not (reason or '').strip():
        raise ValueError('Recovery requires a nonempty reason, stopped worker and exact attempt_no')
    def _recover():
        with transaction(store):
            rows = store.query('SELECT * FROM data_pair_review_task WHERE task_id=%s FOR UPDATE', (task_id,))
            if not rows:
                raise ValueError(f'Unknown pair task {task_id}')
            current = rows[0]
            if not (current['status'] == 'running_cpu' and current['worker'] == worker
                    and current['attempt_no'] == attempt_no):
                raise TaskOwnershipError('Pair task no longer owned by this attempt')
            store.execute("UPDATE data_pair_review_task SET status='queued_cpu',worker=NULL,lease_until=NULL,"
                          "next_run_at=NOW(6),last_error=%s WHERE task_id=%s",
                          (f'operator_recover: {reason.strip()}'[:512], task_id))
            return store.query('SELECT * FROM data_pair_review_task WHERE task_id=%s', (task_id,))[0]
    return _with_deadlock_retry(_recover)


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
                       "AND worker=%s AND attempt_no=%s" + (" FOR UPDATE" if lock else ""),
                       (task['task_id'], task['status'], task['worker'], task['attempt_no']))
    if not rows or any(rows[0][k] != task[k] for k in
                       ('text_id_a', 'text_id_b', 'sha_a', 'sha_b', 'evidence_key', 'evidence_sha256', 'hit_summary')):
        raise TaskOwnershipError('Superseded pair attempt')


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


def open_pair(store, number):
    from .repo_policy import grouped
    if grouped():
        return bool(store.query("SELECT p.task_id FROM data_pair_review_task p "
            "JOIN data_text a ON a.text_id=p.text_id_a JOIN data_text b ON b.text_id=p.text_id_b "
            "WHERE (p.text_id_a=%s OR p.text_id_b=%s) AND p.status<>'done' "
            "AND a.kind<>'pr' AND b.kind<>'pr' LIMIT 1", (number, number)))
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


def _mark_held(store, numbers, reason):
    store.execute("UPDATE data_text SET content_status='held' WHERE text_id IN %s "
                  "AND content_status<>'selected'", (numbers,))
    for number in numbers:
        store.event(number, 'pair_alignment', 'hold', reason)


def _settle(store, seeds):
    """Resolve verified direct edges only when all neighbouring CPU work is known."""
    if store.query("SELECT task_id FROM data_pair_review_task WHERE (text_id_a IN %s OR text_id_b IN %s) "
                   "AND status IN ('queued_cpu','running_cpu') LIMIT 1 FOR UPDATE", (seeds, seeds)):
        return {}
    frontier, visited, edges, history = set(seeds), set(), {}, set()
    while frontier:
        batch = sorted(frontier)
        visited.update(batch)
        frontier.clear()
        # Sort only IDs. The row locks keep the evidence stable for the primary-key read.
        locked = store.query(
            "SELECT task_id FROM data_pair_review_task WHERE (text_id_a IN %s OR text_id_b IN %s) "
            "AND status IN ('verified','queued_cpu','running_cpu') ORDER BY task_id FOR UPDATE",
            (batch, batch))
        if not locked:
            continue
        tasks = store.query(
            'SELECT task_id,text_id_a,text_id_b,status,decision,sha_a,sha_b,hit_summary,evidence_key,evidence_sha256 '
            'FROM data_pair_review_task FORCE INDEX (PRIMARY) WHERE task_id IN %s',
            ([row['task_id'] for row in locked],))
        for task in sorted(tasks, key=lambda row: row['task_id']):
            if task['status'] != 'verified':
                return {}
            pair = task['text_id_a'], task['text_id_b']
            edges[pair] = task
            frontier.update(set(pair) - visited)
            history.update(json.loads(task['hit_summary']).get('history', []))
    if not edges:
        return {}
    numbers = sorted({n for pair in edges for n in pair})
    rows = store.query('SELECT text_id,text_sha256,content_status,batch_id FROM data_text WHERE text_id IN %s '
                       'ORDER BY text_id FOR UPDATE', (numbers,))
    digests = {r['text_id']: r['text_sha256'] for r in rows}
    protected = {r['text_id'] for r in rows if r['content_status'] == 'selected' or r['batch_id'] is not None}
    excluded = {r['text_id'] for r in rows if r['content_status'] in ('rejected', 'dup_rejected')}
    for (a, b), task in list(edges.items()):
        digest = task.get('evidence_sha256')
        if (digests.get(a) != task['sha_a'] or digests.get(b) != task['sha_b'] or not digest
                or task.get('evidence_key') != pair_key(a, b, digest)):
            store.execute("UPDATE data_pair_review_task SET status='done',decision='hold',"
                          "last_error=%s,lease_until=NULL WHERE task_id=%s",
                          ('Whole text evidence or body binding changed', task['task_id']))
            _mark_held(store, (a, b), 'Whole text evidence or body binding changed')
            edges.pop((a, b))
    usable = {p for p in edges if excluded.isdisjoint(p)}
    from .dedup import _sources
    sources = _sources(store, numbers)
    from .signatures import pr_comparison_exempt
    for pair, task in edges.items():
        if pr_comparison_exempt((sources.get(pair[0], ()), sources.get(pair[1], ()))):
            usable.discard(pair)
            task['decision'] = 'independent'
    rejected = direct_decisions(usable, digests, history, protected, sources)
    for (a, b), task in edges.items():
        loser = a if rejected.get(a) == b else b if rejected.get(b) == a else None
        if loser is not None:
            store.execute("UPDATE data_pair_review_task SET status='done',decision='duplicate',"
                          "loser_text_id=%s,lease_until=NULL WHERE task_id=%s",
                          (loser, task['task_id']))
            store.execute("UPDATE data_text SET content_status='dup_rejected' WHERE text_id=%s "
                          "AND content_status<>'selected' AND batch_id IS NULL", (loser,))
        elif a in protected and b in protected:
            store.execute("UPDATE data_pair_review_task SET status='done',decision='independent',"
                          "lease_until=NULL WHERE task_id=%s", (task['task_id'],))
        else:
            decision = task.get('decision') or 'independent'
            store.execute("UPDATE data_pair_review_task SET status='done',decision=%s,"
                          "lease_until=NULL WHERE task_id=%s", (decision, task['task_id']))
    if rejected:
        # A near-duplicate denial lives on data_text, not data_candidate.
        # Commit the fallback in this retryable settlement, even after a delayed comparison.
        for loser in store.query("SELECT DISTINCT t.source_id FROM data_text t "
                "JOIN data_source_registry s ON s.source_id=t.source_id WHERE t.text_id IN %s "
                "AND t.kind='repo' AND t.content_status='dup_rejected' "
                "AND JSON_EXTRACT(s.repo_meta,'$.source_identity.pinned_commit_sha') IS NOT NULL "
                "ORDER BY t.source_id", (tuple(rejected),)):
            store.fallback_origin(loser['source_id'], repo=True)
    return rejected


def _whole_pair(store, task, left, right):
    """Apply the two-line rule to material-bound pairs and retain replayable evidence."""
    a, b = task['text_id_a'], task['text_id_b']
    metrics = overlap(left, right)
    from .dedup import _sources
    aliases = _sources(store, (a, b))
    relation = pair_disposition(metrics, (aliases[a], aliases[b]), exact=left == right)
    proof = dict(mode='whole_text', full_metrics=metrics, snippets=context_snippets(left, right),
                 relation=relation, automatic_duplicate=relation == 'duplicate',
                 source_aliases=[aliases[a], aliases[b]])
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
            current_relation = pair_disposition(metrics, (aliases[a], aliases[b]), exact=left == right)
            if current_relation != relation:
                raise InvalidBody('Pair identity scope changed while comparing')
            duplicate = relation == 'duplicate'
            status = 'verified' if duplicate else 'done'
            decision = ('same_project_pr' if relation == 'same_project_pr' else 'independent') if not duplicate else None
            store.execute(
                'UPDATE data_pair_review_task SET evidence_key=%s,evidence_sha256=%s,status=%s,'
                'decision=%s,jaccard=%s,containment=%s,lease_until=NULL WHERE task_id=%s',
                (key, digest, status, decision, metrics['jaccard'], metrics['containment'], task['task_id']))
            if status == 'done':
                rejected = _settle(store, [a]) | _settle(store, [b])
            else:
                rejected = _settle(store, [a, b])
                status = store.query('SELECT status FROM data_pair_review_task WHERE task_id=%s',
                                     (task['task_id'],))[0]['status']
            return status, decision or 'duplicate', rejected
    status, decision, rejected = _with_deadlock_retry(_commit)
    return dict(status=status, decision=decision, whole_text=metrics, rejected=rejected,
                relation=relation, automatic_duplicate=relation == 'duplicate')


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
                    store.execute("UPDATE data_pair_review_task SET status='done',decision='hold',"
                                  "last_error=%s,lease_until=NULL WHERE task_id=%s",
                                  (str(exc)[:512], task['task_id']))
                    _mark_held(store, ids, str(exc))
                    for number in ids:
                        _settle(store, [number])
                    return task['task_id']
            review = _with_deadlock_retry(_hold)
            return dict(result, status='done', decision='hold', task=review)
        except Exception as exc:
            from .worker import raise_schema_error
            try:
                # Keep the original same-task release/error record whenever
                # the affected schema still permits that short transaction.
                retry(store, task, exc)
            finally:
                raise_schema_error(exc)
            return dict(result, status='queued_cpu', error=type(exc).__name__)
    except TaskOwnershipError:
        return dict(result, status='superseded')
