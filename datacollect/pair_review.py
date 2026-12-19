"""Leased CPU verification and model review. A model opinion is never a selection decision."""
from contextlib import contextmanager
from functools import lru_cache
from hashlib import sha256
import json

from .objects import pair_key, text_key
from .screening import Candidate, compare_candidate_pair
from .store import TaskOwnershipError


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


def claim(store, worker, lease_seconds=600, *, cpu=False):
    if not worker.strip() or lease_seconds < 1:
        raise ValueError('Expected worker and positive lease')
    queued, running = ('queued_cpu', 'running_cpu') if cpu else ('queued', 'running')
    evidence_filter = '' if cpu else ' AND evidence_key IS NOT NULL'
    with transaction(store):
        # Separate indexed reads avoid a filesort locking the entire ready queue.
        for status, due in ((running, 'lease_until'), (queued, 'next_run_at')):
            rows = store.query(f"SELECT * FROM data_pair_review_task WHERE status=%s AND {due}<=NOW(6)"
                               f"{evidence_filter} ORDER BY {due},task_id LIMIT 1 FOR UPDATE SKIP LOCKED", (status,))
            if rows:
                break
        if not rows:
            return None
        task = rows[0]
        store.execute("UPDATE data_pair_review_task SET status=%s,worker=%s,attempt_no=attempt_no+1,"
                      "lease_until=TIMESTAMPADD(SECOND,%s,NOW(6)) WHERE task_id=%s",
                      (running, worker, lease_seconds, task['task_id']))
        return store.query('SELECT * FROM data_pair_review_task WHERE task_id=%s', (task['task_id'],))[0]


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
                       ('text_id_a', 'text_id_b', 'sha_a', 'sha_b', 'evidence_key', 'evidence_sha256')):
        raise TaskOwnershipError('Expired or superseded pair attempt')


def check_hashes(store, task, *, lock=False):
    ids = (task['text_id_a'], task['text_id_b'])
    rows = store.query('SELECT text_id,text_sha256 FROM data_text WHERE text_id IN (%s,%s) '
                       'ORDER BY text_id' + (' FOR UPDATE' if lock else ''), ids)
    if [(r['text_id'], r['text_sha256']) for r in rows] != [(ids[0], task['sha_a']), (ids[1], task['sha_b'])]:
        raise InvalidBody('Current text differs from pair task')


def complete(store, task, answer):
    decision = answer['decision']
    reason = answer['reason']
    if decision not in ('duplicate', 'independent', 'insufficient') or not isinstance(reason, str) or not reason.strip():
        raise ValueError('Missing decision or review basis')
    a, b = task['text_id_a'], task['text_id_b']
    with transaction(store):
        check_hashes(store, task, lock=True)
        require_current(store, task)
        proof = dict(task_id=task['task_id'], attempt_no=task['attempt_no'], worker=task['worker'],
                     evidence_key=task['evidence_key'], basis=reason)
        review = store.execute("INSERT INTO data_review(text_id,related_text_id,check_name,result,reason) "
                               "VALUES(%s,%s,'pair_model',%s,%s)", (a, b, decision, json.dumps(proof, ensure_ascii=False)))
        finish(store, task, review, hold=decision != 'independent')
    return review


def finish(store, task, review, *, hold):
    a, b = task['text_id_a'], task['text_id_b']
    store.execute("UPDATE data_pair_review_task SET status='done',result_review_id=%s,lease_until=NULL "
                  "WHERE task_id=%s", (review, task['task_id']))
    # Only a human/selection step can choose the surviving representative.
    if hold:
        store.execute("UPDATE data_text SET content_status='pending_human' WHERE text_id IN (%s,%s) "
                      "AND content_status IN ('pending_model','pending_review','pending_dedup','eligible','selected')", (a, b))
    else:
        for number in (a, b):
            if not open_pair(store, number):
                store.execute("UPDATE data_text SET content_status='pending_review' "
                              "WHERE text_id=%s AND content_status='pending_model'", (number,))


def open_pair(store, number):
    return bool(store.query("SELECT task_id FROM data_pair_review_task WHERE (text_id_a=%s OR text_id_b=%s) "
                            "AND status<>'done' LIMIT 1", (number, number)))


def retry(store, task, error):
    delay = min(3600, 30 * 2 ** min(task['attempt_no'] - 1, 7))
    with transaction(store):
        require_current(store, task)
        store.execute("UPDATE data_pair_review_task SET status=%s,lease_until=NULL,last_error=%s,"
                      "next_run_at=TIMESTAMPADD(SECOND,%s,NOW(6)) WHERE task_id=%s",
                      ('queued_cpu' if task['status'] == 'running_cpu' else 'queued',
                       f'{type(error).__name__}: {str(error)[:500]}', delay, task['task_id']))


def consume(store, worker, model, lease_seconds=600):
    """Adapter receives a stable task ID for receipt lookup and a changing attempt number."""
    task = claim(store, worker, lease_seconds)
    if not task:
        return None
    result = dict(task_id=task['task_id'], attempt_no=task['attempt_no'])
    try:
        try:
            record = evidence(store, task)
            check_hashes(store, task)
            answer = model(record, task_id=task['task_id'], attempt_no=task['attempt_no'])
            review = complete(store, task, answer)
            return dict(result, status='done', review_id=review, decision=answer['decision'])
        except TaskOwnershipError:
            raise
        except Exception as exc:
            retry(store, task, exc)
            return dict(result, status='queued', error=type(exc).__name__)
    except TaskOwnershipError:
        return dict(result, status='superseded')


def difference(report):
    """Only retain bounded differences and ranges, never serialize the complete alignment."""
    def clip(record):
        return {k: v[:160] if isinstance(v, str) else v for k, v in record.items()}
    fields = ('identifier_correspondences', 'mapping_conflicts', 'key_differences', 'identifier_occurrences')
    proof = dict(mode=report['lexical_mode'], rename=report['consistent_rename_evidence'],
                strong=report['body_relationship_evidence'], counts={k: len(report[k]) for k in fields},
                shared=[dict(left=p['left_same_ranges'][:20], right=p['right_same_ranges'][:20],
                             relation=p['context_evidence']['relation']) for p in report['literal_evidence']['pairs']],
                **{k: [clip(r) for r in report[k][:20]] for k in fields})
    if 'containment' in report:
        proof['containment'] = report['containment']
    return proof


def reader(objects, cache_size):
    # Keep each worker's LRU local to its object store and physical environment.
    cached = vars(objects).get('_pair_reader')
    if cached is not None and cached.cache_info().maxsize == cache_size:
        return cached

    @lru_cache(maxsize=cache_size)
    def read(location, digest):
        try:
            raw = objects.read(location)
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

    objects._pair_reader = read
    return read


def original(store, task, side, read):
    number = task['text_id_' + side]
    digest = task['sha_' + side]
    rows = store.query("SELECT t.text_sha256,t.text_location,c.primary_language,c.kind "
                       "FROM data_text t LEFT JOIN data_candidate c USING(text_id) WHERE t.text_id=%s "
                       "ORDER BY c.item_id LIMIT 1", (number,))
    if not rows or rows[0]['text_sha256'] != digest or rows[0]['text_location'] != text_key(digest):
        raise InvalidBody(f'Missing or inconsistent original {number}')
    row = rows[0]
    source = dict(primary_language=row['primary_language'],
                  kind='mysql_rfc' if row['kind'] == 'standard' else 'mysql_code')
    return Candidate(str(number), read(row['text_location'], digest), source)


def verify_cpu(store, task, cache_size):
    a, b = task['text_id_a'], task['text_id_b']
    read = reader(store.objects, cache_size)
    left, right = (original(store, task, side, read) for side in 'ab')
    report = compare_candidate_pair(left, right, candidate_basis='compact_signature')
    proof = difference(report)
    shared = (proof['shared'] and all(p['relation'] == 'shared_context_only' for p in proof['shared'])
              and not proof['strong'] and not report['identifier_correspondences']
              and not report['mapping_conflicts'] and proof['mode'] not in ('python_unresolved', 'bounded_anchor_fallback'))
    if not shared:
        record = dict(ids=[a, b], sha256=[task['sha_a'].hex(), task['sha_b'].hex()], differences=proof)
        raw = json.dumps(record, ensure_ascii=False, sort_keys=True, separators=(',', ':')).encode()
        digest = sha256(raw).digest()
        # put verifies the readback before we make this key visible to model workers.
        require_current(store, task, lock=False)
        key = store.objects.put(pair_key(a, b, digest), raw)
    with transaction(store):
        check_hashes(store, task, lock=True)
        require_current(store, task)
        if shared:
            review = store.execute("INSERT INTO data_review(text_id,related_text_id,check_name,result,reason) "
                                   "VALUES(%s,%s,'pair_cpu','shared_context',%s)", (a, b, json.dumps(proof['shared'])))
            finish(store, task, review, hold=False)
            return dict(status='done', decision='shared_context', review_id=review)
        # Attempts are per phase. The status fence separates CPU and model identities.
        store.execute("UPDATE data_pair_review_task SET evidence_key=%s,evidence_sha256=%s,status='queued',"
                      "lease_until=NULL,next_run_at=NOW(6),worker=NULL,attempt_no=0 WHERE task_id=%s",
                      (key, digest, task['task_id']))
        return dict(status='queued', mode=proof['mode'])


def verify_one(store, worker, lease_seconds=600, cache_size=32):
    if cache_size < 0:
        raise ValueError('Negative cache size')
    task = claim(store, worker, lease_seconds, cpu=True)
    if not task:
        return None
    result = dict(task_id=task['task_id'], attempt_no=task['attempt_no'])
    try:
        try:
            return dict(result, **verify_cpu(store, task, cache_size))
        except TaskOwnershipError:
            raise
        except InvalidBody as exc:
            ids = (task['text_id_a'], task['text_id_b'])
            with transaction(store):
                store.query("SELECT text_id FROM data_text WHERE text_id IN (%s,%s) ORDER BY text_id FOR UPDATE", ids)
                require_current(store, task)
                review = store.execute("INSERT INTO data_review(text_id,related_text_id,check_name,result,reason) "
                                       "VALUES(%s,%s,'pair_alignment','hold',%s)", (*ids, str(exc)))
                finish(store, task, review, hold=True)
            return dict(result, status='done', decision='hold', review_id=review)
        except Exception as exc:
            retry(store, task, exc)
            return dict(result, status='queued_cpu', error=type(exc).__name__)
    except TaskOwnershipError:
        return dict(result, status='superseded')
