"""One human disposition for one text issue, preserving task and model evidence."""
from hashlib import sha256
import json

from .objects import text_key
from .pair_review import check_rejection_scope, evidence, open_pair, transaction


def text_issues(store, number):
    """Outstanding findings on either side and the last human quality reset."""
    rows = store.query('SELECT * FROM data_review WHERE item_id IS NULL AND '
                       '(text_id=%s OR related_text_id=%s) ORDER BY review_id', (number, number))
    return parse_text_issues(rows)


def parse_text_issues(rows):
    """Parse an ordered body-level ledger shared by reports and scheduling."""
    pending, cutoff = {}, 0
    for row in rows:
        if row['result'] == 'hold' or (row['check_name'] == 'pair_model'
                                       and row['result'] in ('insufficient', 'duplicate')):
            pending[row['review_id']] = row
        elif row['check_name'] == 'text_resolution' and row['result'] in ('independent', 'reject'):
            cutoff = row['review_id']
            try:
                proof = json.loads(row['reason'])
                key = proof['blocking_review_id']
                if type(key) is not int:
                    continue
                target = pending[key]
                if (target['text_id'] == row['text_id'] and target['related_text_id'] == row['related_text_id']
                        and proof['reviewer'].strip() and proof['basis'].strip()
                        and proof['check_name'] == target['check_name']):
                    del pending[target['review_id']]
            except (ValueError, KeyError, TypeError, AttributeError):
                continue
    return list(pending.values()), cutoff


def _refresh(store, row, review, rejected):
    number = row['text_id']
    pending, _ = text_issues(store, number)
    active_pair = open_pair(store, number)
    status = row['content_status']
    if status in ('pending_review', 'pending_model', 'pending_human', 'selected', 'eligible', 'pending_dedup'):
        status = ('rejected' if rejected else 'pending_human' if pending else
                  'pending_model' if active_pair else 'pending_review')
        store.execute('UPDATE data_text SET content_status=%s WHERE text_id=%s', (status, number))
    # A previous pass predates this decision, even on the surviving side.
    store.execute("UPDATE data_candidate SET status='pending_review',reason=%s "
                  "WHERE text_id=%s AND status IN ('selected','duplicate')",
                  (f'Text disposition {review}: {status}', number))
    store.execute('DELETE FROM data_selection WHERE text_id=%s', (number,))
    store.execute("UPDATE output_delivery_batch b JOIN output_delivery_sample d USING(batch_id) "
                  "SET b.status='correction_required',b.reason=%s WHERE d.text_id=%s",
                  (f'Text disposition {review}: recheck assigned text {number}', number))
    return dict(text_id=number, content_status=status, open_pair=active_pair,
                unresolved=[r['review_id'] for r in pending])


def resolve_text(store, text_id, decision, reviewer, basis, *, review_id=None, task_id=None,
                 expected_task=None, elapsed_seconds=None):
    if (not reviewer.strip() or not basis.strip() or decision not in ('independent', 'reject')
            or (review_id is None) == (task_id is None)):
        raise ValueError('Specify one review or queued model task, decision, reviewer and basis')
    finding = task = None
    if review_id is not None:
        pending, _ = text_issues(store, text_id)
        finding = next((r for r in pending if r['review_id'] == review_id), None)
        if not finding or finding['check_name'] not in ('hot_bucket', 'pair_model', 'pair_alignment'):
            raise ValueError('No matching unresolved manual review')
        a, b = finding['text_id'], finding['related_text_id']
        if finding['check_name'] != 'hot_bucket':
            tasks = store.query("SELECT * FROM data_pair_review_task WHERE text_id_a=%s AND text_id_b=%s "
                                "AND status='done' AND result_review_id=%s", (a, b, review_id))
            if not tasks:
                raise ValueError('Review not bound to the original completed pair')
            task = tasks[0]
        elif b is not None:
            raise ValueError('Invalid hot bucket review')
    else:
        tasks = store.query("SELECT * FROM data_pair_review_task WHERE task_id=%s AND status='queued' "
                            "AND evidence_key IS NOT NULL", (task_id,))
        if not tasks or text_id not in (tasks[0]['text_id_a'], tasks[0]['text_id_b']):
            raise ValueError('No matching queued model task with CPU evidence')
        task = tasks[0]
        a, b = task['text_id_a'], task['text_id_b']
    if expected_task is not None and task != expected_task:
        raise ValueError('Task changed from the explicitly reviewed evidence')
    numbers = [a, b] if b else [a]
    # Read immutable objects outside the transaction, then recheck their bindings under row locks.
    sql = ('SELECT text_id,text_sha256,text_location,content_status FROM data_text '
           'WHERE text_id IN %s ORDER BY text_id')
    texts = store.query(sql, (numbers,))
    if [r['text_id'] for r in texts] != numbers:
        raise ValueError('Missing text')
    digests = [r['text_sha256'] for r in texts]
    for row in texts:
        digest = row['text_sha256']
        if row['text_location'] != text_key(digest) or sha256(store.objects.read(row['text_location'])).digest() != digest:
            raise ValueError('Original text differs from review')
    if task:
        if digests != [task['sha_a'], task['sha_b']]:
            raise ValueError('Changed pair bodies')
        if finding and finding['check_name'] == 'pair_model':
            model = json.loads(finding['reason'])
            if (model.get('task_id') != task['task_id'] or model.get('evidence_key') != task['evidence_key']
                    or model.get('attempt_no') != task['attempt_no']):
                raise ValueError('Pair finding refers to different evidence')
        if not finding or finding['check_name'] == 'pair_model':
            evidence(store, task)
    proof = dict(reviewer=reviewer, basis=basis, blocking_review_id=review_id,
                 check_name=finding['check_name'] if finding else 'queued_pair',
                 task_id=task['task_id'] if task else None, evidence_key=task['evidence_key'] if task else None,
                 sha256=[d.hex() for d in digests], rejected_text_id=text_id if decision == 'reject' else None)
    if elapsed_seconds is not None:
        if not isinstance(elapsed_seconds, (int, float)) or not 0 <= elapsed_seconds < float('inf'):
            raise ValueError('Expected nonnegative finite review duration')
        proof['elapsed_seconds'] = elapsed_seconds
    with transaction(store):
        if store.query(sql + ' FOR UPDATE', (numbers,)) != texts:
            raise ValueError('Text changed during review')
        if task and store.query('SELECT * FROM data_pair_review_task WHERE task_id=%s FOR UPDATE',
                                (task['task_id'],)) != [task]:
            raise ValueError('Task changed during review')
        if task and decision == 'reject':
            check_rejection_scope(store, task)
        if finding and finding not in text_issues(store, text_id)[0]:
            raise ValueError('Review changed or already resolved')
        review = store.execute("INSERT INTO data_review(text_id,related_text_id,check_name,result,reason) "
                               "VALUES(%s,%s,'text_resolution',%s,%s)",
                               (a, b, decision, json.dumps(proof, ensure_ascii=False)))
        if not finding:
            store.execute("UPDATE data_pair_review_task SET status='done',result_review_id=%s,lease_until=NULL "
                          "WHERE task_id=%s", (review, task_id))
        states = [_refresh(store, row, review, row['text_id'] == proof['rejected_text_id']) for row in texts]
    return dict(review_id=review, decision=decision, texts=states, requires_new_independent_quality=True)


def list_text_reviews(store, text_id=None):
    scope = '' if text_id is None else ' AND (text_id=%s OR related_text_id=%s)'
    args = () if text_id is None else (text_id, text_id)
    numbers = store.query("SELECT DISTINCT text_id FROM data_review WHERE item_id IS NULL "
                          "AND result IN ('hold','insufficient','duplicate')" + scope, args)
    pending = [row for item in numbers for row in text_issues(store, item['text_id'])[0]
               if row['text_id'] == item['text_id']
               and (text_id is None or text_id in (row['text_id'], row['related_text_id']))]
    scope = '' if text_id is None else ' AND (text_id_a=%s OR text_id_b=%s)'
    tasks = store.query("SELECT task_id,text_id_a,text_id_b,status,hit_summary,evidence_key,result_review_id "
                        "FROM data_pair_review_task WHERE (status<>'done' OR result_review_id IN %s)" + scope,
                        ([r['review_id'] for r in pending] or [0], *args))
    return dict(reviews=pending, pairs=tasks)
