"""Independent quality decisions and qualified full-text representative selection."""
import json
from pathlib import Path

from .pipeline import exact_matches
from .text import clean


def latest_quality(store, item_id):
    rows = store.query("SELECT * FROM review WHERE item_id=%s AND check_name='independent_quality' "
                       'ORDER BY review_id DESC LIMIT 1', (item_id,))
    return rows[0] if rows else None


def eligible(store, row):
    if row['sample_group'] == 'test' and not store.simulation:
        raise ValueError('Synthetic tests cannot enter real selection')
    if row['status'] not in ('pending_review', 'duplicate', 'selected', 'quality_rejected'):
        raise ValueError('Only processed length-qualified objects can pass quality review')
    if (not row['raw_location'] or not row['text_location'] or row['token_count'] is None
            or row['token_count'] < 32768):
        raise ValueError('Missing complete original, final body or conservative token threshold')
    raw = Path(row['raw_location'])
    if not raw.is_file() or raw.stat().st_size != row['expected_bytes']:
        raise ValueError('Original not saved completely')
    # Even a one-character substitution can leave the byte, LF and token counts unchanged.
    original_text, _ = clean(raw.read_bytes())
    data = Path(row['text_location']).read_bytes()
    if (data != original_text.encode('utf-8') or len(data) != row['text_bytes']
            or original_text.count('\n') != row['line_breaks']):
        raise ValueError('Final body differs from the cleaned original; reprocess before selection or delivery')
    return original_text


def record_quality(store, item_id, decision, reviewer, basis, counter):
    if decision not in ('passed', 'rejected') or not reviewer.strip() or not basis.strip():
        raise ValueError('Quality decision requires passed/rejected, independent reviewer and basis')
    row = store.items([item_id])[0]
    if row['sample_group'] == 'test' and not store.simulation:
        raise ValueError('Synthetic tests cannot enter real quality selection')
    text = None
    if decision == 'passed':
        text = eligible(store, row)
        if counter.count(text) != row['token_count']:
            raise ValueError('Final body count changed; reprocess original object before review')
    elif row['text_location']:
        text = Path(row['text_location']).read_bytes().decode('utf-8')
    reason = json.dumps({'reviewer': reviewer, 'basis': basis,
                         'scope': 'simulation' if store.simulation else 'real',
                         'covers': 'rights, privacy, prohibited content, completeness, depth, near duplicates'},
                        ensure_ascii=False)

    def apply():
        store.conn.begin()
        try:
            review_id = store.execute("INSERT INTO review(item_id,check_name,result,reason) "
                                      "VALUES(%s,'independent_quality',%s,%s)", (item_id, decision, reason))
            if text is None:
                store.conn.commit()
                return {'review_id': review_id, 'selected_item_id': None}
            same = exact_matches(store, text, item_id, row['sample_group'])
            group = store.items([item_id] + [r['item_id'] for r in same])
            decisions = {r['item_id']: latest_quality(store, r['item_id']) for r in group}
            passed = [r for r in group if decisions[r['item_id']] and decisions[r['item_id']]['result'] == 'passed']
            assignments = store.query('SELECT item_id FROM delivery_item WHERE item_id IN (' +
                                      ','.join(['%s'] * len(group)) + ')', [r['item_id'] for r in group])
            assigned = {r['item_id'] for r in assignments}
            if item_id in assigned and decision == 'rejected':
                store.execute("UPDATE delivery_batch b JOIN delivery_item d USING(batch_id) "
                              "SET b.status='correction_required', b.reason=%s WHERE d.item_id=%s",
                              (f'Quality rejected assigned object {item_id}, review {review_id}', item_id))
            # Once assigned, preserve the original location. A rejection requires explicit correction.
            chosen = next((r['item_id'] for r in passed if r['item_id'] in assigned), None)
            if not assigned and passed:
                chosen = min(r['item_id'] for r in passed)
            for candidate in group:
                q = decisions[candidate['item_id']]
                if not q:
                    continue
                status = 'selected' if candidate['item_id'] == chosen else 'redundant'
                if q['result'] != 'passed':
                    status = 'rejected'
                store.execute('INSERT INTO selection(item_id,review_id,status) VALUES(%s,%s,%s) '
                              'ON DUPLICATE KEY UPDATE review_id=VALUES(review_id),status=VALUES(status)',
                              (candidate['item_id'], q['review_id'], status))
                item_status = {'selected': 'selected', 'redundant': 'duplicate', 'rejected': 'quality_rejected'}[status]
                store.execute('UPDATE item SET status=%s,duplicate_of=%s,reason=%s WHERE item_id=%s',
                              (item_status, chosen if status == 'redundant' else None,
                               'Independent quality decision; qualified full-body selection: ' + status,
                               candidate['item_id']))
                store.event(candidate['item_id'], 'selection', status,
                            'Qualified full text compared directly; prior decisions retained', chosen)
            store.conn.commit()
            return {'review_id': review_id, 'selected_item_id': chosen,
                    'requires_delivery_correction': bool(assigned and chosen is None)}
        except BaseException:
            store.conn.rollback()
            raise

    if text is None:
        return apply()
    with store.group_lock(len(text.encode('utf-8')), text.count('\n'), row['sample_group']):
        return apply()
