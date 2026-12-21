"""Reapply PR cleaning to retained, unselected originals. Never approve a sample."""
import argparse
from collections import Counter
from contextlib import closing, nullcontext
from hashlib import sha256
import json
from pathlib import Path
import sys
import time

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datacollect.assembly import build
from datacollect.dedup import writer
from datacollect.pair_review import open_pair, transaction
from datacollect.pipeline import fetch, prepare
from datacollect.selection import (automatic_semantic_note, binding, checked_boundary, review_state,
                                   semantic_evidence)
from datacollect.store import Store, WORK
from datacollect.text import CounterTokens
from datacollect.text_review import text_issues


def _reclean_scope(store, row, saved):
    """Return the one replaceable automatic finding, zero when clear, or None to skip."""
    item, number = row['item_id'], row['text_id']
    reviews, unresolved, _ = review_state(store, item)
    if len(unresolved) > 1 or any(r['check_name'] in (
            'independent_quality', 'machine_quality', 'human_quality', 'human_license',
            'selection', 'delivery', 'hold_resolution') for r in reviews):
        return None
    if store.query('SELECT item_id FROM output_delivery_sample WHERE item_id=%s', (item,)):
        return None
    if number and (row['dedup_state'] != 'checked' or row['content_status'] != 'pending_review'
                   or open_pair(store, number) or text_issues(store, number)[0]
                   # A different text may have been rejected in favour of this representative.
                   or store.query("SELECT review_id FROM data_review WHERE (text_id=%s OR related_text_id=%s) "
                                  "AND (result IN ('duplicate','reject') OR check_name='text_resolution') LIMIT 1",
                                  (number, number))
                   or store.query('SELECT item_id FROM data_selection WHERE text_id=%s', (number,))
                   or store.query('SELECT item_id FROM data_candidate WHERE text_id=%s AND item_id<>%s LIMIT 1',
                                  (number, item))):
        return None
    if not unresolved:
        return None if saved.get('semantic_change_review_required') else 0
    hold = unresolved[0]
    note = automatic_semantic_note(hold)
    if note and hold['text_id'] == number and semantic_evidence(note) == semantic_evidence(saved):
        return hold['review_id']
    return None


def _lock_unchanged(store, row, saved, hold):
    item, old = row['item_id'], row['text_id']
    if old:
        store.query('SELECT text_id FROM data_text WHERE text_id=%s FOR UPDATE', (old,))
    store.query('SELECT item_id FROM data_candidate WHERE item_id=%s FOR UPDATE', (item,))
    current = store.items([item])[0]
    return (current['status'] == row['status'] and binding(current) == binding(row)
            and _reclean_scope(store, current, saved) == hold)


def reclean(store, item, counter, *, apply=False):
    rows = store.items([item])
    if not rows:
        return 'missing'
    row = rows[0]
    old = row['text_id']
    if (row['kind'] != 'pr' or not row['raw_location'] or not row['rights_location']
            or not ((old and row['status'] == 'pending_review') or
                    (not old and row['status'] == 'rejected' and row['reason'] == 'Final body below 32000 tokens'))):
        return 'ineligible'
    saved = json.loads(row['processing_note'])
    hold = _reclean_scope(store, row, saved)
    if hold is None:
        return 'out_of_scope'
    raw, rights, _ = fetch(store, row)
    proof = checked_boundary(row, rights)
    start = time.monotonic()
    text, note = build(row, raw)
    cleaned = time.monotonic()
    if any(str(row[k]) != str(note[k]) for k in ('domain', 'type', 'primary_language', 'author', 'public_date')):
        return 'metadata_changed'
    if old:
        previous = store.objects.read(row['text_location'])
        if sha256(previous).digest() != row['text_sha256']:
            raise ValueError('Prior text differs from stored digest')
        if text.encode() == previous:
            differences = {k for k, v in note.items() if k not in saved or saved[k] != v}
            if not differences:
                return 'unchanged'
            # An ambiguous account may require review even when no text was masked.
            # Only allow adding this flag. Never relax a decision on an unchanged body.
            if differences != {'mention_review_required'} or note['mention_review_required'] is not True:
                return 'metadata_changed'
            if not apply:
                return 'would_flag_mentions'
            with transaction(store):
                if not _lock_unchanged(store, row, saved, hold):
                    return 'changed'
                store.execute('UPDATE data_candidate SET processing_note=%s WHERE item_id=%s',
                              (json.dumps(dict(saved, mention_review_required=True), ensure_ascii=False), item))
                store.event(item, 'reprocess', 'flagged', 'Account reference requires review')
            return 'flagged_mentions'
    status, reason, plan, stats = prepare(store, row, text, rights, counter)
    if plan and plan.get('text_id'):
        return 'shared_body'
    if (not old and not plan and saved.get('screened_out') == stats.get('screened_out')
            and all(saved.get(k) == v for k, v in note.items())):
        return 'unchanged'
    stats['stage_metrics'].update(clean_s=cleaned-start, fetch_s=saved.get('stage_metrics', {}).get('fetch_s', 0))
    note.update(stats)
    if not apply:
        return 'would_' + status
    if plan:
        store.objects.put(plan['text_location'], text.encode())
    with transaction(store):
        if not _lock_unchanged(store, row, saved, hold):
            return 'changed'
        number = store.bind_text(plan)
        if number and store.query('SELECT item_id FROM data_candidate WHERE text_id=%s LIMIT 1', (number,)):
            raise ValueError('Concurrent duplicate requires separate review')
        if old:
            # The on-disk index is append-only. Its active bitmap excludes this
            # old body, while earlier observations and completed pairs remain intact.
            store.execute("UPDATE data_text SET content_status='inactive' WHERE text_id=%s", (old,))
        store.execute('UPDATE data_candidate SET text_id=%s,status=%s,reason=%s,processing_note=%s WHERE item_id=%s',
                      (number, status, reason, json.dumps(note, ensure_ascii=False), item))
        store.event(item, 'reprocess', 'recomputed', json.dumps(dict(
            blocking_review_id=hold or None, raw_sha256=proof['raw_sha256'],
            previous_text_id=old, previous_token_count=row['token_count'], status=status,
            token_count=(plan or stats['screened_out'])['token_count'])))
        if note['semantic_change_review_required']:
            store.event(item, 'semantic_change', 'hold', json.dumps(dict(processing_note=note), ensure_ascii=False))
    return status


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument('--items', required=True, type=Path, help='JSON array of registered PR item IDs')
    parser.add_argument('--apply', action='store_true')
    parser.add_argument('--tokenizer', default=str(WORK / 'models/qwen2.5.json'))
    args = parser.parse_args()
    ids = json.loads(args.items.read_bytes())
    if not isinstance(ids, list) or not ids or any(type(i) is not int or i <= 0 for i in ids):
        parser.error('Expected positive item IDs')
    counter, counts = CounterTokens(args.tokenizer), Counter()
    with closing(Store()) as store, (writer(store) if args.apply else nullcontext()):
        for item in dict.fromkeys(ids):
            try:
                status = reclean(store, item, counter, apply=args.apply)
                details = {}
            except Exception as exc:
                status, details = 'error', dict(error=type(exc).__name__)
            counts[status] += 1
            print(json.dumps(dict(item_id=item, status=status, **details)), flush=True)
    print(json.dumps(dict(counts=counts, applied=args.apply)))
    return int(bool(counts['error']))


if __name__ == '__main__':
    raise SystemExit(main())
