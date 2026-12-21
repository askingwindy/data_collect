"""Leased CPU verification and model review. A model opinion is never a selection decision."""
from contextlib import contextmanager
from functools import lru_cache
from hashlib import sha256
import json

from .objects import pair_key, text_key
from .screening import Candidate, compare_candidate_pair, compare_candidates, physical_lines
from .pair_metrics import measure_pair
from .pair_triage import source_context, context_snippets, valid_snippets, observe, review_route
from .store import TaskOwnershipError
from .signatures import direct_decisions, exempt_group, overlap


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


def claim(store, worker, lease_seconds=600, *, cpu=False, priority='fifo', priority_window=1024):
    if not worker.strip() or lease_seconds < 1:
        raise ValueError('Expected worker and positive lease')
    if priority not in ('fifo', 'release'):
        raise ValueError('Expected fifo or release priority')
    # Sort without locks; recheck eligibility under a single primary-key row lock.
    ranked = None
    if priority == 'release':
        from .pair_priority import priority_tasks
        ranked = priority_tasks(store, cpu=cpu, candidate_limit=priority_window)
    queued, running = ('queued_cpu', 'running_cpu') if cpu else ('queued', 'running')
    from .pair_priority import CPU_READY
    evidence_filter = CPU_READY if cpu else ' AND evidence_key IS NOT NULL'
    with transaction(store):
        # Separate indexed reads avoid a filesort locking the entire ready queue.
        rows = []
        if ranked is not None:
            for candidate in ranked:
                rows = store.query("SELECT * FROM data_pair_review_task WHERE task_id=%s AND "
                                   "((status=%s AND lease_until<=NOW(6)) OR "
                                   "(status=%s AND next_run_at<=NOW(6)))" + evidence_filter +
                                   " FOR UPDATE SKIP LOCKED", (candidate['task_id'], running, queued))
                if rows:
                    break
        for status, due in (() if ranked is not None else ((running, 'lease_until'), (queued, 'next_run_at'))):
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


def evidence(store, task, *, require_snippets=False):
    a, b = task['text_id_a'], task['text_id_b']
    if task['evidence_key'] != pair_key(a, b, task['evidence_sha256']):
        raise ValueError('Pair evidence key mismatch')
    raw = store.objects.read(task['evidence_key'])
    if sha256(raw).digest() != task['evidence_sha256']:
        raise ValueError('Pair evidence checksum mismatch')
    record = json.loads(raw)
    if (record['ids'] != [a, b] or record['sha256'] != [task['sha_a'].hex(), task['sha_b'].hex()]):
        raise ValueError('Pair evidence identity mismatch')
    if require_snippets and not valid_snippets(record.get('differences', {}).get('snippets')):
        raise ValueError('Pair evidence lacks readable line-numbered snippets; explicitly refresh this queued task')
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


def complete(store, task, answer, *, human_only=False):
    decision = answer['decision']
    reason = answer['reason']
    if decision not in ('duplicate', 'independent', 'insufficient') or not isinstance(reason, str) or not reason.strip():
        raise ValueError('Missing decision or review basis')
    a, b = task['text_id_a'], task['text_id_b']
    hits = task.get('hit_summary') or {}
    if isinstance(hits, str):
        hits = json.loads(hits)
    if 'history' in hits:
        human_only = True
    with transaction(store):
        check_hashes(store, task, lock=True)
        require_current(store, task)
        proof = dict(task_id=task['task_id'], attempt_no=task['attempt_no'], worker=task['worker'],
                     evidence_key=task['evidence_key'], basis=reason)
        if human_only:
            proof.update(advice=decision, human_required=True)
        review = store.execute("INSERT INTO data_review(text_id,related_text_id,check_name,result,reason) "
                               "VALUES(%s,%s,'pair_model',%s,%s)", (a, b, 'hold' if human_only else decision, json.dumps(proof, ensure_ascii=False)))
        finish(store, task, review, hold=human_only or decision != 'independent')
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
    message = f'{type(error).__name__}: {str(error)[:500]}'
    with transaction(store):
        require_current(store, task)
        store.execute("UPDATE data_pair_review_task SET status=%s,lease_until=NULL,last_error=%s,"
                      "next_run_at=TIMESTAMPADD(SECOND,%s,NOW(6)) WHERE task_id=%s",
                      ('queued_cpu' if task['status'] == 'running_cpu' else 'queued',
                       message, delay, task['task_id']))


def consume(store, worker, model, lease_seconds=600, *, priority='fifo'):
    """Adapter receives a stable task ID for receipt lookup and a changing attempt number."""
    if callable(getattr(type(model), 'consume', None)):
        return model.consume(store, worker, lease_seconds, priority=priority)
    task = claim(store, worker, lease_seconds, priority=priority)
    if not task:
        return None
    result = dict(task_id=task['task_id'], attempt_no=task['attempt_no'])
    try:
        try:
            record = evidence(store, task, require_snippets=True)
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
    rows = store.query("SELECT t.text_sha256,t.text_location,c.primary_language,c.kind,c.native_key,c.url,c.rights_url,c.expected_bytes,s.channel,s.project "
                       "FROM data_text t LEFT JOIN data_candidate c USING(text_id) "
                       "LEFT JOIN data_source_registry s USING(source_id) WHERE t.text_id=%s ORDER BY c.item_id", (number,))
    if not rows or rows[0]['text_sha256'] != digest or rows[0]['text_location'] != text_key(digest):
        raise InvalidBody(f'Missing or inconsistent original {number}')
    row = rows[0]
    source = dict(primary_language=row['primary_language'],
                  kind=row['kind'], pair_source=source_context(rows))
    return Candidate(str(number), read(row['text_location'], digest), source)


def anchor_difference(left, right):
    """Same bounded block checks as screening; skip sampled grams before triage."""
    report = compare_candidates([left, right], separate_context=True, min_anchor_chars=8,
                                max_anchor_occurrences=2, bounded_roles=True)
    shared = []
    for pair in report['pairs']:
        relation = pair['context_evidence']['relation']
        shared.append(dict(left=pair['left_same_ranges'][:20], right=pair['right_same_ranges'][:20],
                           relation='unresolved_context' if relation == 'shared_context_only' else relation))
    strong = bool(report['exact_groups'] or any(p['context_evidence']['large_logic_overlap'] for p in report['pairs'])
                  or any(g['large_logic_content_evidence'] for g in report['common_context_groups']))
    return dict(mode='bounded_anchor_fallback', rename=False, strong=strong, shared=shared,
                counts={}, identifier_correspondences=[], mapping_conflicts=[], key_differences=[],
                identifier_occurrences=[], limitations=['No full line alignment; full lexical metrics recorded separately'])


def _aliases(store, task, *, lock=False):
    return store.query(
        "SELECT c.item_id,c.text_id,c.primary_language,c.kind,c.native_key,c.url,c.rights_url,c.expected_bytes,"
        "c.raw_location,c.rights_location,c.boundary_note,c.processing_note,c.domain,c.type,c.author,c.public_date,"
        "s.channel,s.project,t.text_location "
        "FROM data_candidate c JOIN data_text t USING(text_id) LEFT JOIN data_source_registry s USING(source_id) "
        "WHERE c.text_id IN (%s,%s) ORDER BY c.text_id,c.item_id" + (" FOR SHARE" if lock else ""),
        (task['text_id_a'],task['text_id_b']))


def _verified_aliases(store, task, left, right):
    """Check all source bindings outside the write transaction, without re-fetching."""
    from .selection import rebuild, checked_rights
    rows = _aliases(store, task)
    for side, body in zip('ab', (left, right)):
        aliases = [r for r in rows if r['text_id'] == task['text_id_' + side]]
        context = source_context(aliases)
        if (not context['trusted'] or context != body.source['pair_source']
                or aliases[0]['text_location'] != text_key(task['sha_' + side])):
            raise ValueError('Missing, changed or untrusted aliases')
        for row in aliases:
            rebuild(store, row, text=body.text)
            checked_rights(store, row)
    return rows


def _finish_low_overlap(store, task, aliases, triage, key, triage_id, worker):
    """Write a CPU decision only. Other open pairs and holds remain in force."""
    if _aliases(store, task, lock=True) != aliases:
        raise ValueError('Source aliases changed while checking this pair')
    reason = dict(triage, evidence_key=key, triage_review_id=triage_id, worker=worker,
                  source_item_ids=[r['item_id'] for r in aliases],
                  auto_closed=True, allow_low_overlap=True, review_route='cpu_closed')
    review = store.execute("INSERT INTO data_review(text_id,related_text_id,check_name,result,reason) "
                           "VALUES(%s,%s,'pair_cpu','low_overlap',%s)",
                           (task['text_id_a'], task['text_id_b'], json.dumps(reason, ensure_ascii=False)))
    finish(store, task, review, hold=False)
    return dict(status='done', decision='low_overlap', review_id=review, triage=reason)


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
            history.update(json.loads(task['hit_summary'])['history'])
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
    inactive = {r['text_id'] for r in rows if r['content_status'] == 'rejected'}
    for (a, b), task in list(edges.items()):
        digest = task.get('evidence_sha256')
        if (digests[a] != task['sha_a'] or digests[b] != task['sha_b'] or not digest
                or task.get('evidence_key') != pair_key(a, b, digest)):
            review = store.execute("INSERT INTO data_review(text_id,related_text_id,check_name,result,reason) "
                                   "VALUES(%s,%s,'pair_alignment','hold',%s)",
                                   (a, b, 'Whole text evidence or body binding changed'))
            finish(store, task, review, hold=True)
            edges.pop((a, b))
    usable = {p for p in edges if inactive.isdisjoint(p)}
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
    metrics = overlap(left.text, right.text)
    proof = dict(mode='whole_text', full_metrics=metrics, snippets=context_snippets(left, right))
    record = dict(ids=[a, b], sha256=[task['sha_a'].hex(), task['sha_b'].hex()], differences=proof)
    raw = json.dumps(record, ensure_ascii=False, sort_keys=True, separators=(',', ':')).encode()
    digest = sha256(raw).digest()
    require_current(store, task, lock=False)
    key = store.objects.put(pair_key(a, b, digest), raw)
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
    return dict(status=status, decision=decision, whole_text=metrics, rejected=rejected)


def verify_cpu(store, task, cache_size, *, metric_cache_bytes=134217728, audit_rate=.1,
               audit_seed='pair-audit', allow_low_overlap=False, refresh=False):
    a, b = task['text_id_a'], task['text_id_b']
    def current(*, lock=True):
        if not refresh:
            return require_current(store, task, lock=lock)
        rows = store.query('SELECT * FROM data_pair_review_task WHERE task_id=%s' + (' FOR UPDATE' if lock else ''),
                           (task['task_id'],))
        if not rows or rows[0] != task:
            raise TaskOwnershipError('Queued pair changed during evidence refresh')
    # An automatic decision needs the current files, even if an earlier pair
    # using one of these bodies is still resident in this worker's LRU.
    hits = task.get('hit_summary') or {}
    if isinstance(hits, str):
        hits = json.loads(hits)
    read = reader(store.objects, 0 if ('history' in hits or allow_low_overlap) and not refresh else cache_size)
    left, right = (original(store, task, side, read) for side in 'ab')
    if 'history' in hits and not refresh:
        return _whole_pair(store, task, left, right)
    metrics = dict(measure_pair(left, right, cache_bytes=metric_cache_bytes))
    snippets = metrics.pop('snippets', [])
    if (not valid_snippets(snippets, left, right)
            or not any(p['kind'] in ('difference', 'literal_match', 'rename_match') for p in snippets)):
        metrics['complete'] = False
        metrics['snippet_error'] = 'Missing or invalid metric intervals; retained context only'
        snippets = []
    snippets = snippets + context_snippets(left, right)
    large = len(physical_lines(left.text)) * len(physical_lines(right.text)) > 16_000_000
    proof = anchor_difference(left, right) if large else difference(
        compare_candidate_pair(left, right, candidate_basis='compact_signature'))
    proof.update(full_metrics=metrics, snippets=snippets)
    triage = observe(task, left, right, proof, metrics, large=large, audit_rate=audit_rate, audit_seed=audit_seed)
    shared = bool(proof['shared'] and all(p['relation'] == 'shared_context_only' for p in proof['shared'])
                  and not proof['strong'] and not proof['identifier_correspondences']
                  and not proof['mapping_conflicts'] and proof['mode'] not in ('python_unresolved', 'bounded_anchor_fallback'))
    low_overlap = bool(allow_low_overlap and not refresh and review_route(triage) == 'low_overlap')
    if low_overlap:
        try:
            aliases = _verified_aliases(store, task, left, right)
        except (OSError, ValueError, TypeError, KeyError) as exc:
            low_overlap = False
            triage.update(auto_source_eligible=False, source_issue=type(exc).__name__)
    triage.update(allow_low_overlap=allow_low_overlap, auto_closed=low_overlap,
                  review_route='cpu_closed' if low_overlap or (shared and not refresh) else review_route(triage))
    proof['triage'] = triage
    # Refresh retains a decision-free evidence trail even for shared-context pairs.
    persist = not shared or refresh
    if persist:
        if not valid_snippets(snippets, left, right):
            raise InvalidBody('Originals have no readable line-numbered context')
        record = dict(ids=[a, b], sha256=[task['sha_a'].hex(), task['sha_b'].hex()], differences=proof)
        raw = json.dumps(record, ensure_ascii=False, sort_keys=True, separators=(',', ':')).encode()
        digest = sha256(raw).digest()
        current(lock=False)
        key = pair_key(a, b, digest)
        reuse = refresh and key == task.get('evidence_key') and digest == task.get('evidence_sha256')
        if not reuse:
            key = store.objects.put(key, raw)
    with transaction(store):
        check_hashes(store, task, lock=True)
        current()
        if persist and refresh and reuse:
            return dict(status='queued', mode=proof['mode'], triage=triage, evidence_reused=True)
        triage_record = dict(triage, evidence_key=key if persist else None,
                             previous_evidence_key=task.get('evidence_key'))
        triage_id = store.execute("INSERT INTO data_review(text_id,related_text_id,check_name,result,reason) "
                                  "VALUES(%s,%s,'pair_triage',%s,%s)",
                                  (a, b, triage['result'], json.dumps(triage_record, ensure_ascii=False)))
        if shared and not refresh:
            review = store.execute("INSERT INTO data_review(text_id,related_text_id,check_name,result,reason) "
                                   "VALUES(%s,%s,'pair_cpu','shared_context',%s)", (a, b, json.dumps(proof['shared'])))
            finish(store, task, review, hold=False)
            return dict(status='done', decision='shared_context', review_id=review)
        if low_overlap:
            store.execute("UPDATE data_pair_review_task SET evidence_key=%s,evidence_sha256=%s WHERE task_id=%s",
                          (key, digest, task['task_id']))
            return _finish_low_overlap(store, task, aliases, triage, key, triage_id, task['worker'])
        if refresh:
            store.execute('UPDATE data_pair_review_task SET evidence_key=%s,evidence_sha256=%s WHERE task_id=%s',
                          (key, digest, task['task_id']))
        else:
            store.execute("UPDATE data_pair_review_task SET evidence_key=%s,evidence_sha256=%s,status='queued',"
                          "lease_until=NULL,next_run_at=NOW(6),worker=NULL,attempt_no=0 WHERE task_id=%s",
                          (key, digest, task['task_id']))
        return dict(status='queued', mode=proof['mode'], triage=triage)


def queued_low_overlap_ids(store, after=0, limit=256):
    """Only queued decisions, never a CPU claim or a model retry."""
    rows = store.query(
        "SELECT p.task_id FROM data_pair_review_task p JOIN data_review r ON r.review_id=("
        "SELECT MAX(o.review_id) FROM data_review o WHERE o.text_id=p.text_id_a "
        "AND o.related_text_id=p.text_id_b AND o.check_name='pair_triage') "
        "WHERE p.task_id>%s AND p.status='queued' AND p.result_review_id IS NULL "
        "AND p.attempt_no=0 AND p.worker IS NULL AND p.lease_until IS NULL AND p.next_run_at<=NOW(6) "
        "AND r.result='low_overlap' AND JSON_UNQUOTE(JSON_EXTRACT(IF(JSON_VALID(r.reason),r.reason,'{}'),"
        "'$.review_route'))='low_overlap' ORDER BY p.task_id LIMIT %s", (after, limit))
    return [row['task_id'] for row in rows]


def _prior_triage(store, task):
    rows = store.query("SELECT review_id,check_name,result,reason FROM data_review WHERE text_id=%s "
                       "AND related_text_id=%s ORDER BY review_id DESC", (task['text_id_a'],task['text_id_b']))
    if not rows or any(row['check_name'] != 'pair_triage' or row['result'] != 'low_overlap' for row in rows):
        raise ValueError('Missing observation or previous review, audit or risk on this pair')
    return rows[0]


def queued_low_overlap(store, task_id, worker, *, apply=False):
    """Re-evaluate the original audit draw and current evidence. Preserve the original observation."""
    result = dict(task_id=task_id)
    try:
        rows = store.query("SELECT * FROM data_pair_review_task WHERE task_id=%s AND status='queued' "
                           "AND result_review_id IS NULL AND worker IS NULL AND attempt_no=0 "
                           "AND lease_until IS NULL AND next_run_at<=NOW(6)", (task_id,))
        if not rows:
            return dict(result, status='superseded')
        task = rows[0]
        prior = _prior_triage(store, task)
        bound = json.loads(prior['reason'])
        proof = evidence(store, task, require_snippets=True)['differences']
        saved = proof['triage']
        if (saved['review_route'] != 'low_overlap' or saved['auto_closed'] is not False
                or bound.get('evidence_key') != task['evidence_key']
                or any(bound.get(k) != v for k, v in saved.items())):
            raise ValueError('Observation does not match the current low-overlap evidence')
        read = reader(store.objects, 0)
        left, right = (original(store, task, side, read) for side in 'ab')
        large = len(physical_lines(left.text)) * len(physical_lines(right.text)) > 16_000_000
        observed = observe(task, left, right, proof, proof['full_metrics'], large=large,
                           audit_rate=saved['audit_rate'], audit_seed=saved['audit_seed'])
        if (review_route(observed) != 'low_overlap' or any(saved.get(k) != v for k, v in observed.items())
                or not any(s['kind'] in ('difference','literal_match','rename_match') for s in proof['snippets'])):
            raise ValueError('Current sources, evidence or audit conditions do not qualify')
        aliases = _verified_aliases(store, task, left, right)
        if not apply:
            return dict(result, status='eligible', triage_review_id=prior['review_id'])
        with transaction(store):
            check_hashes(store, task, lock=True)
            if (store.query("SELECT * FROM data_pair_review_task WHERE task_id=%s FOR UPDATE", (task_id,)) != rows
                    or _prior_triage(store, task) != prior):
                return dict(result, status='superseded')
            outcome = _finish_low_overlap(store, task, aliases, observed, task['evidence_key'],
                                          prior['review_id'], worker)
            return dict(result, **outcome)
    except Exception as exc:
        return dict(result, status='skipped', error=type(exc).__name__, reason=str(exc)[:240])


def refresh_one(store, task_id, worker, lease_seconds=600, cache_size=32, **options):
    """Refresh a queued snapshot; computation never claims or changes its scheduling."""
    if not worker.strip() or lease_seconds < 1 or cache_size < 0:
        raise ValueError('Expected worker, positive lease and nonnegative cache')
    rows = store.query('SELECT * FROM data_pair_review_task WHERE task_id=%s', (task_id,))
    if not rows or rows[0]['status'] != 'queued' or rows[0]['result_review_id'] is not None:
        raise ValueError('Refresh requires an undecided queued task')
    task = rows[0]
    try:
        check_hashes(store, task)
        if task.get('evidence_key'):
            evidence(store, task, require_snippets=False)
        return dict(task_id=task_id, **verify_cpu(store, task, cache_size, **dict(options, refresh=True)))
    except TaskOwnershipError:
        return dict(task_id=task_id, status='superseded')
    except Exception as exc:
        return dict(task_id=task_id, status='queued', error=type(exc).__name__, reason=str(exc)[:500])


def verify_one(store, worker, lease_seconds=600, cache_size=32, **options):
    if cache_size < 0:
        raise ValueError('Negative cache size')
    task = claim(store, worker, lease_seconds, cpu=True)
    if not task:
        return None
    result = dict(task_id=task['task_id'], attempt_no=task['attempt_no'])
    try:
        try:
            return dict(result, **verify_cpu(store, task, cache_size, **options))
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
                # This can be the last outstanding comparison on either side.
                for number in ids:
                    _settle(store, [number])
            return dict(result, status='done', decision='hold', review_id=review)
        except Exception as exc:
            retry(store, task, exc)
            return dict(result, status='queued_cpu', error=type(exc).__name__)
    except TaskOwnershipError:
        return dict(result, status='superseded')
