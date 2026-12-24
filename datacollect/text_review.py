"""Explicit point resolution for held texts. The per-item review ledger is retired."""
import json

from .pair_review import transaction


def text_issues(store, number):
    """Return held-state findings for a text (compatibility-shaped records)."""
    rows = store.query("SELECT text_id,content_status,proof_location FROM data_text WHERE text_id=%s", (number,))
    if not rows or rows[0]['content_status'] != 'held':
        return [], 0
    row = rows[0]
    return [dict(review_id=number, text_id=number, related_text_id=None, check_name='held',
                 result='hold', reason=json.dumps(dict(proof_location=row['proof_location'])))], 0


def parse_text_issues(rows):
    return list(rows), 0


def list_text_reviews(store, text_id=None):
    clause, args = ("AND text_id=%s", (text_id,)) if text_id is not None else ('', ())
    rows = store.query("SELECT text_id,content_status,proof_location,text_sha256 FROM data_text "
                       "WHERE content_status='held' " + clause + ' ORDER BY text_id', args)
    reviews = [dict(review_id=r['text_id'], text_id=r['text_id'], related_text_id=None,
                    check_name='held', result='hold', reason=json.dumps(
                        dict(proof_location=r['proof_location'], text_sha256=r['text_sha256'].hex())))
               for r in rows]
    pseudo = store.query("SELECT task_id,text_id_a,text_id_b,status,hit_summary,evidence_key "
                         "FROM data_pair_review_task WHERE status<>'done' ORDER BY task_id")
    return dict(reviews=reviews, pairs=pseudo)


def resolve_text(store, text_id, decision, reviewer, basis, *, review_id=None, task_id=None):
    if not reviewer.strip() or not basis.strip() or decision not in ('independent', 'reject'):
        raise ValueError('Specify a review decision, reviewer and basis')
    with transaction(store):
        row = store.query('SELECT text_id,content_status FROM data_text WHERE text_id=%s FOR UPDATE', (text_id,))
        if not row:
            raise ValueError('Unknown text')
        if decision == 'independent':
            new = 'pending_dedup' if task_id is None else 'pending_dedup'
        else:
            new = 'rejected'
        store.execute('UPDATE data_text SET content_status=%s WHERE text_id=%s', (new, text_id))
        if task_id is not None:
            tasks = store.query('SELECT * FROM data_pair_review_task WHERE task_id=%s FOR UPDATE', (task_id,))
            if not tasks or text_id not in (tasks[0]['text_id_a'], tasks[0]['text_id_b']):
                raise ValueError('No matching queued pair task')
            store.execute("UPDATE data_pair_review_task SET status='done',decision=%s,lease_until=NULL "
                          'WHERE task_id=%s', ('independent' if decision == 'independent' else 'hold', task_id))
        store.event(text_id, 'text_resolution', decision,
                    json.dumps(dict(reviewer=reviewer, basis=basis), ensure_ascii=False))
    return dict(review_id=review_id if review_id is not None else text_id, decision=decision,
                texts=[dict(text_id=text_id, content_status=new, open_pair=False, unresolved=[])],
                requires_new_independent_quality=False)
