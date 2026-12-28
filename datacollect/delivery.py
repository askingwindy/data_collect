"""Streaming, registered internal delivery batches. No external submission command."""
import csv
import io
import json
import math
import os
import re
import tempfile
from collections import Counter, defaultdict
from contextlib import nullcontext
from hashlib import sha256
from pathlib import Path

from .objects import checked
from . import sampling, reference, repo_policy, repo_groups
from .sample import FILE_CATEGORIES, decode, file_counts, sample, validate_sample
from .source_filter import language_category
from .pair_review import open_pair
from .selection import binding, checked_source, rebuild, verify_original_input, verify_proof
from .cleaning import measure_cleaning_status
from .text import utf8_digest


def language_share_report(counts):
    """Exact integer dual-denominator 80% check for programming languages only (5 * n <= 4 * denom)."""
    total = sum(counts.values())
    programming, documents, configs = {}, {}, {}
    for lang, count in sorted(counts.items()):
        if not count:
            continue
        cat = language_category(lang)
        (documents if cat == 'document' else configs if cat == 'config' else programming)[lang] = count
    prog_total = sum(programming.values())
    all_violations = {
        lang: dict(count=count, denom=total, share=count / total)
        for lang, count in programming.items() if total and 5 * count > 4 * total
    }
    prog_violations = {
        lang: dict(count=count, denom=prog_total, share=count / prog_total)
        for lang, count in programming.items() if prog_total and 5 * count > 4 * prog_total
    }
    return dict(
        total_rows=total,
        programming_rows=prog_total,
        document_rows=sum(documents.values()),
        config_rows=sum(configs.values()),
        programming=programming,
        documents=documents,
        configs=configs,
        all_denom_violations=all_violations,
        programming_denom_violations=prog_violations,
        all_denom_passed=not all_violations,
        programming_denom_passed=not prog_violations,
        passed=not all_violations and not prog_violations,
    )


def require_language_share(report):
    if report['passed']:
        return
    parts = []
    for label, key in (('all_rows', 'all_denom_violations'), ('programming_only', 'programming_denom_violations')):
        for lang, detail in sorted(report[key].items()):
            parts.append(f"{label}:{lang}={detail['count']}/{detail['denom']} ({detail['share']:.2%})")
    raise ValueError('Delivery batch exceeds single programming language 80% limit: ' + ', '.join(parts))


def select_balanced_ids(store, limit, *, batch_name=None, exclude_ids=()):
    """Select up to `limit` unassigned, dedup-checked selected item_ids satisfying the 80% cap."""
    if type(limit) is not int or limit < 1:
        raise ValueError('Auto-mix limit must be a positive integer')
    if batch_name is not None:
        existing = store.query('SELECT requested_ids FROM output_delivery_batch WHERE name=%s',
                               (batch_name.encode(),))
        if existing:
            ids = json.loads(existing[0]['requested_ids'] or 'null')
            if not isinstance(ids, list) or not ids or any(type(i) is not int or i < 1 for i in ids):
                raise ValueError('Cannot resume without the original delivery list')
            return ids
    excluded = set(exclude_ids)
    for batch in store.query("SELECT requested_ids FROM output_delivery_batch WHERE status='planning'"):
        planned = json.loads(batch['requested_ids'] or 'null')
        if isinstance(planned, list):
            excluded.update(item for item in planned if type(item) is int)
    if repo_policy.grouped():
        return repo_groups.select_ids(store, None, limit, excluded)
    rows = store.query(
        'SELECT c.item_id, c.source_id, t.text_id, t.primary_language '
        'FROM data_text t '
        'JOIN data_candidate c ON c.item_id = t.winner_item_id '
        "WHERE t.content_status='selected' AND t.batch_id IS NULL "
        "AND t.dedup_state='checked' AND c.status='selected' "
        'ORDER BY c.item_id'
    )
    blocked = _open_pair_ids(store, [r['text_id'] for r in rows])
    prog_buckets = defaultdict(list)
    non_programming = []
    item_lang = {}
    for row in rows:
        if row['text_id'] in blocked or row['item_id'] in excluded:
            continue
        item_id = row['item_id']
        lang = row['primary_language']
        item_lang[item_id] = lang
        if language_category(lang) in ('document', 'config'):
            non_programming.append(item_id)
        else:
            prog_buckets[lang].append(item_id)

    selected = []
    if prog_buckets:
        if len(prog_buckets) < 2:
            raise ValueError('Auto-mix delivery requires at least 2 programming languages to satisfy the 80% cap')
        # Iteratively trim the largest programming language so 5 * max_c <= 4 * total_prog.
        caps = {lang: len(ids) for lang, ids in prog_buckets.items()}
        while caps:
            total_prog = sum(caps.values())
            max_lang = max(sorted(caps), key=lambda l: caps[l])
            other_prog = total_prog - caps[max_lang]
            if 5 * caps[max_lang] <= 4 * total_prog:
                break
            caps[max_lang] = 4 * other_prog
        total_feasible_prog = sum(caps.values())
        if total_feasible_prog <= limit:
            for lang in sorted(caps):
                selected.extend(prog_buckets[lang][:caps[lang]])
            remaining = limit - len(selected)
            if remaining > 0:
                selected.extend(non_programming[:remaining])
        else:
            per_lang_cap = (4 * limit) // 5
            ordered_langs = sorted(prog_buckets)
            taken = {lang: 0 for lang in ordered_langs}
            picked = 0
            while picked < limit:
                progressed = False
                for lang in ordered_langs:
                    if picked >= limit:
                        break
                    if taken[lang] < min(caps[lang], per_lang_cap):
                        taken[lang] += 1
                        picked += 1
                        progressed = True
                if not progressed:
                    break
            for lang in ordered_langs:
                selected.extend(prog_buckets[lang][:taken[lang]])
            remaining = limit - len(selected)
            if remaining > 0:
                selected.extend(non_programming[:remaining])
    else:
        selected.extend(non_programming[:limit])

    if not selected:
        raise ValueError('No qualified unassigned objects available for auto-mix delivery')
    counts = Counter(item_lang[item_id] for item_id in selected)
    require_language_share(language_share_report(counts))
    return sorted(selected)


def batch_row(store, name):
    rows = store.query('SELECT * FROM output_delivery_batch WHERE name=%s', (name.encode(),))
    if not rows:
        raise ValueError('Unknown delivery batch')
    return rows[0]


def part_name(number):
    return f'part-{number:06d}.jsonl'


def mappings(store, batch_id, part_no=None):
    clause, args = '', [batch_id]
    if part_no is not None:
        clause, args = ' AND t.part_no=%s', [batch_id, part_no]
    return store.query(
        'SELECT t.winner_item_id AS item_id,t.text_id,t.batch_id,t.part_no,t.line_no '
        'FROM data_text t WHERE t.batch_id=%s' + clause + ' ORDER BY t.part_no,t.line_no', args)


def formal_sample(row, text):
    obj = sample(row, text)
    if reference.checks():
        obj['meta']['cleaning_status'] = reference.measured(obj['meta'], text, deduplicated=True)
    else:
        obj['meta']['cleaning_status'] = measure_cleaning_status(obj['meta'], text, deduplicated=True)
    return obj


def _open_pair_ids(store, text_ids):
    if not text_ids:
        return set()
    blocked = set()
    ordered = sorted(set(text_ids))
    for offset in range(0, len(ordered), 500):
        chunk = ordered[offset:offset + 500]
        policy = (" AND text_id_a IN (SELECT text_id FROM data_text WHERE kind<>'pr') "
                  "AND text_id_b IN (SELECT text_id FROM data_text WHERE kind<>'pr')") if repo_policy.grouped() else ''
        for row in store.query(
                "SELECT text_id_a,text_id_b FROM data_pair_review_task "
                "WHERE status<>'done' AND (text_id_a IN %s OR text_id_b IN %s)" + policy,
                (chunk, chunk)):
            blocked.add(row['text_id_a'])
            blocked.add(row['text_id_b'])
    return blocked


def qualified_sources(store, planned):
    """Yield (row, checked source) after re-reading the current selection state in batches."""
    for offset in range(0, len(planned), 500):
        chunk = planned[offset:offset + 500]
        by_item = {r['item_id']: r for r in store.items([m['item_id'] for m in chunk])}
        blocked = _open_pair_ids(store, [m['text_id'] for m in chunk])
        for mapping in chunk:
            row = by_item.get(mapping['item_id'])
            if not row:
                raise ValueError('Assigned object disappeared')
            if (row.get('text_id') != mapping['text_id'] or row.get('status') != 'selected'
                    or row.get('content_status') != 'selected'):
                raise ValueError(f'Selection changed for assigned object {mapping["item_id"]}')
            if row.get('batch_id') != mapping.get('batch_id') or row.get('part_no') != mapping.get('part_no'):
                raise ValueError('Delivery assignment changed')
            if row['text_id'] in blocked:
                raise ValueError('Open pair affects an assigned object')
            yield row, checked_source(store, row, None)


def _verify_assigned_state(store, planned):
    """Fast batched DB-only check that selection, assignment and open pairs held during scan."""
    for offset in range(0, len(planned), 500):
        chunk = planned[offset:offset + 500]
        by_item = {r['item_id']: r for r in store.items([m['item_id'] for m in chunk])}
        blocked = _open_pair_ids(store, [m['text_id'] for m in chunk])
        for mapping in chunk:
            row = by_item.get(mapping['item_id'])
            if not row:
                raise ValueError('Assigned object disappeared')
            if (row.get('text_id') != mapping['text_id'] or row.get('status') != 'selected'
                    or row.get('content_status') != 'selected'):
                raise ValueError(f'Selection changed for assigned object {mapping["item_id"]}')
            if (row.get('batch_id') != mapping.get('batch_id')
                    or row.get('part_no') != mapping.get('part_no')
                    or row.get('line_no') != mapping.get('line_no')):
                raise ValueError('Delivery assignment changed')
            if row['text_id'] in blocked:
                raise ValueError('Open pair affects an assigned object')


def qualified_rows(store, planned, *, verify_original=False):
    for row, source in qualified_sources(store, planned):
        if verify_original:
            # Existence and digest of retained original are checked for supplied rows.
            verify_original_input(store, row, source.boundary)
        row['_file_counts'] = file_counts(source.note)
        yield row, formal_sample(row, source.text)


def _write_sample_line(stream, row, obj):
    """Keep normal validation and JSON order while bounding large Repo escapes."""
    obj = validate_sample(obj, formal=True, check_privacy=False)
    if row.get('kind') != 'repo' or len(obj['text']) <= 1024 * 1024:
        stream.write(json.dumps(obj, ensure_ascii=False, separators=(',', ':')) + '\n')
        return
    stream.write('{')
    for index, (field, value) in enumerate(obj.items()):
        if index:
            stream.write(',')
        stream.write(json.dumps(field, ensure_ascii=False) + ':')
        if field == 'text':
            stream.write('"')
            for start in range(0, len(value), 256 * 1024):
                # JSON escaping is local to each Unicode code point; stripping
                # only the slice's quotes preserves the exact original string.
                stream.write(json.dumps(value[start:start + 256 * 1024], ensure_ascii=False)[1:-1])
            stream.write('"')
        else:
            stream.write(json.dumps(value, ensure_ascii=False, separators=(',', ':')))
    stream.write('}\n')


def unassigned_failure(store, item_id, stage, error):
    store.event(item_id, 'delivery_validation', 'failed',
                json.dumps({'stage': stage, 'error': type(error).__name__,
                            'reason': 'Unassigned object failed current delivery validation'}, ensure_ascii=False))


class ReservationConflict(ValueError):
    """An optimistic auto-mix list changed before its atomic reservation."""


def _reservation_binding(row):
    return binding(row), tuple(row.get(key) for key in (
        'winner_item_id', 'proof_location', 'proof_sha256', 'dedup_state'))


def _auto_mix_batch(store, name, limit, directory_key, rows_per_part, *, enforce_language_share):
    """Do body I/O before the global lock; atomically freeze and assign the complete list."""
    scope = 'simulation' if store.simulation else 'real'
    lock = f'dc:automix:{store.database}'
    excluded = set()
    while True:
        ids = sorted(set(select_balanced_ids(store, limit, batch_name=name, exclude_ids=excluded)))
        existing = store.query('SELECT * FROM output_delivery_batch WHERE name=%s', (name.encode(),))
        if existing:
            batch = existing[0]
            if (batch['directory'] != directory_key or batch['scope'] != scope
                    or batch['rows_per_part'] != rows_per_part):
                raise ValueError('Resume requires the same limited list, directory and part size')
            if batch['status'] != 'planning':
                return ids
        elif store.objects.names(directory_key):
            raise ValueError('New delivery requires an empty directory separate from earlier previews')
        rows = store.items(ids)
        if len(rows) != len(ids):
            raise ValueError('Unknown object in delivery list')
        snapshot = {}
        invalid = set()
        for row in rows:
            try:
                if (row.get('status') != 'selected' or row.get('content_status') != 'selected'
                        or row.get('winner_item_id') != row['item_id'] or row.get('dedup_state') != 'checked'):
                    raise ValueError('Auto-mix selection changed before body validation')
                source = checked_source(store, row, None)
                obj = formal_sample(row, source.text)
                validate_sample(obj, formal=True)
                if not existing and (gate := reference.checks()) is not None:
                    issues = reference.reservation_issues(gate, obj)
                    if issues:
                        blocked = any(issue.get('blocking', True) for issue in issues)
                        store.event(row['item_id'], 'reference_reservation',
                                    'skipped' if blocked else 'observed', json.dumps(
                            dict(batch=name, target='reference', text_sha256=obj['id'], issues=issues),
                            ensure_ascii=False, sort_keys=True))
                        if blocked:
                            invalid.add(row['item_id'])
                            continue
            except (ValueError, OSError) as exc:
                if existing:
                    raise
                unassigned_failure(store, row['item_id'], 'auto_mix', exc)
                invalid.add(row['item_id'])
                continue
            snapshot[row['item_id']] = _reservation_binding(row)
        if invalid:
            if repo_policy.grouped():
                bad_sources = {row['source_id'] for row in rows if row['item_id'] in invalid}
                for source_id in sorted(bad_sources):
                    members = [row['item_id'] for row in rows if row['source_id'] == source_id]
                    store.event(min(members), 'delivery_group', 'skipped', json.dumps(dict(
                        source_id=source_id, item_ids=members, failed_item_ids=sorted(invalid.intersection(members)),
                        reason='reference_or_body_validation'), sort_keys=True))
                    excluded.update(members)
            excluded.update(invalid)
            continue
        acquired = store.query('SELECT GET_LOCK(%s,60) AS acquired', (lock,))[0]['acquired']
        if acquired != 1:
            raise ValueError('Timed out waiting for auto-mix reservation lock')
        retry = False
        try:
            store.conn.begin()
            current_batch = store.query('SELECT * FROM output_delivery_batch WHERE name=%s FOR UPDATE',
                                        (name.encode(),))
            batch = current_batch[0] if current_batch else None
            if batch and (json.loads(batch['requested_ids'] or 'null') != ids
                          or batch['directory'] != directory_key or batch['scope'] != scope
                          or batch['rows_per_part'] != rows_per_part):
                # Another caller froze this same name while we validated bodies.
                raise ReservationConflict('Batch list was frozen by another exporter')
            if batch and batch['status'] != 'planning':
                store.conn.commit()
                return ids
            for planned_batch in store.query("SELECT requested_ids FROM output_delivery_batch "
                                              "WHERE status='planning' AND name<>%s", (name.encode(),)):
                planned = json.loads(planned_batch['requested_ids'] or 'null')
                if isinstance(planned, list) and set(ids).intersection(planned):
                    raise ReservationConflict('Objects belong to another frozen planning batch')
            if repo_policy.grouped():
                repo_groups.require_complete(store, ids, batch_id=batch['batch_id'] if batch else None, lock=True)
            text_ids = [row['text_id'] for row in rows]
            locked = store.query('SELECT t.text_id,t.primary_language,t.domain FROM data_text t JOIN data_candidate c '
                                 'ON c.item_id=t.winner_item_id WHERE t.text_id IN %s '
                                 'ORDER BY t.text_id FOR UPDATE', (text_ids,))
            text_meta = {row['text_id']: (row['primary_language'], row['domain']) for row in locked}
            current = store.items(ids)
            if repo_policy.grouped() and len({r['text_id'] for r in current}) != len(current):
                raise ValueError('Repository group has a conflicting customer text identity')
            batch_id = batch['batch_id'] if batch else None
            blocked = _open_pair_ids(store, text_ids)
            counts = Counter()
            for row in current:
                if text_meta.get(row['text_id']) != (row['primary_language'], row['domain']):
                    raise ValueError('Text metadata differs from selected source')
                if (row['item_id'] not in snapshot or _reservation_binding(row) != snapshot[row['item_id']]
                        or row.get('status') != 'selected' or row.get('content_status') != 'selected'
                        or row.get('batch_id') not in (None, batch_id) or row['text_id'] in blocked):
                    raise ReservationConflict('Auto-mix objects changed or were assigned concurrently')
                counts[row['primary_language']] += 1
            if len(current) != len(ids):
                raise ReservationConflict('Auto-mix object disappeared')
            if enforce_language_share:
                require_language_share(language_share_report(counts))
            if not batch:
                batch_id = store.execute(
                    'INSERT INTO output_delivery_batch(name,directory,scope,rows_per_part,requested_ids,status) '
                    "VALUES(%s,%s,%s,%s,%s,'planning')",
                    (name.encode(), directory_key.encode(), scope, rows_per_part, json.dumps(ids)))
            existing_assignments = store.query('SELECT winner_item_id,text_id,part_no,line_no FROM data_text '
                                               'WHERE batch_id=%s ORDER BY part_no,line_no', (batch_id,))
            expected_ids = {row['item_id'] for row in current}
            if any(row['winner_item_id'] not in expected_ids for row in existing_assignments):
                raise ValueError('Frozen delivery list differs from prior assignments')
            # Existing planning batches resume their original contiguous prefix.
            for number, row in enumerate(existing_assignments):
                if (row['part_no'], row['line_no']) != (number // rows_per_part + 1, number % rows_per_part + 1):
                    raise ValueError('Existing delivery assignments are not contiguous')
            assigned = {row['text_id'] for row in existing_assignments}
            number = len(assigned)
            updates = []
            for row in current:
                if row['text_id'] in assigned:
                    continue
                updates.append((batch_id, number // rows_per_part + 1, number % rows_per_part + 1, row['text_id']))
                number += 1
            store.executemany('UPDATE data_text SET batch_id=%s,part_no=%s,line_no=%s WHERE text_id=%s', updates)
            if repo_policy.grouped():
                repo_groups.seal(store, current, batch_id)
            store.execute("UPDATE output_delivery_batch SET status='writing' WHERE batch_id=%s AND status='planning'",
                          (batch_id,))
            store.conn.commit()
            return ids
        except ReservationConflict:
            store.conn.rollback()
            if existing:
                # A frozen list may never silently shrink or pick replacement IDs.
                raise ValueError('Frozen auto-mix delivery list changed; resume the original objects')
            retry = True
        except BaseException:
            store.conn.rollback()
            raise
        finally:
            store.query('SELECT RELEASE_LOCK(%s)', (lock,))
        if not retry:
            raise ValueError('Auto-mix reservation did not complete')


def reserve(store, batch, ids, counter, *, enforce_language_share=True):
    """Reserve one batch of selected texts in batched short transactions using SKIP LOCKED."""
    if repo_policy.grouped():
        return _reserve_groups(store, batch, ids, counter, enforce_language_share=enforce_language_share)
    batch_id = batch['batch_id']
    existing_rows = store.query('SELECT text_id,primary_language FROM data_text WHERE batch_id=%s', (batch_id,))
    existing = len(existing_rows)
    seen = {r['text_id'] for r in existing_rows}
    base_lang_counts = Counter(r['primary_language'] for r in existing_rows)
    eligible = []
    ordered_ids = sorted(set(ids))
    for offset in range(0, len(ordered_ids), 500):
        chunk_ids = ordered_ids[offset:offset + 500]
        rows = store.items(chunk_ids)
        if len(rows) != len(chunk_ids):
            missing = set(chunk_ids) - {r['item_id'] for r in rows}
            raise ValueError(f'Unknown object {min(missing)}')
        candidate_texts = [
            r['text_id'] for r in rows
            if r.get('text_id') and r['text_id'] not in seen
            and r.get('status') == 'selected' and r.get('content_status') == 'selected'
            and r.get('batch_id') is None and r.get('dedup_state') == 'checked'
        ]
        blocked = _open_pair_ids(store, candidate_texts)
        for row in rows:
            text_id = row.get('text_id')
            if not text_id or text_id in seen or text_id in blocked:
                continue
            if row.get('status') != 'selected' or row.get('content_status') != 'selected':
                continue
            if row.get('batch_id') is not None or row.get('dedup_state') != 'checked':
                continue
            try:
                source = checked_source(store, row, None)
                validate_sample(formal_sample(row, source.text), formal=True)
            except (ValueError, OSError):
                continue
            seen.add(text_id)
            eligible.append(row)
    if not eligible and not existing:
        raise ValueError('No qualified unassigned objects in the limited list')
    if enforce_language_share:
        preview = Counter(base_lang_counts)
        for row in eligible:
            preview[row['primary_language']] += 1
        require_language_share(language_share_report(preview))
    number = int(existing)
    assigned_lang = Counter(base_lang_counts)
    by_text = {row['text_id']: row for row in eligible}
    # Assign in bounded 1,000-row short transactions using FOR UPDATE SKIP LOCKED so
    # concurrent delivery workers never collide or create gaps in (part_no, line_no).
    for offset in range(0, len(eligible), 1000):
        chunk = eligible[offset:offset + 1000]
        chunk_tids = [row['text_id'] for row in chunk]
        store.conn.begin()
        try:
            locked = store.query(
                "SELECT text_id FROM data_text WHERE text_id IN %s AND batch_id IS NULL "
                "AND content_status='selected' ORDER BY text_id FOR UPDATE SKIP LOCKED",
                (chunk_tids,))
            locked_set = {r['text_id'] for r in locked}
            to_assign = [row for row in chunk if row['text_id'] in locked_set]
            if to_assign:
                updates = []
                for row in to_assign:
                    part_no, line_no = number // batch['rows_per_part'] + 1, number % batch['rows_per_part'] + 1
                    updates.append((batch_id, part_no, line_no, row['text_id']))
                    assigned_lang[row['primary_language']] += 1
                    number += 1
                store.executemany(
                    "UPDATE data_text SET batch_id=%s,part_no=%s,line_no=%s "
                    "WHERE text_id=%s AND batch_id IS NULL AND content_status='selected'",
                    updates)
            store.conn.commit()
        except BaseException:
            store.conn.rollback()
            raise
    if not number:
        raise ValueError('No qualified unassigned objects in the limited list')
    if enforce_language_share:
        require_language_share(language_share_report(assigned_lang))
    store.execute("UPDATE output_delivery_batch SET status='writing' "
                  "WHERE batch_id=%s AND status='planning'", (batch_id,))


def _reserve_groups(store, batch, ids, counter, *, enforce_language_share=True):
    """Validate all bodies before atomically reserving all members of all groups."""
    rows = repo_groups.require_complete(store, ids, batch_id=batch['batch_id'])
    snapshot = {}
    for row in rows:
        source = checked_source(store, row, None)
        validate_sample(formal_sample(row, source.text), formal=True)
        snapshot[row['item_id']] = _reservation_binding(row)
    store.conn.begin()
    try:
        # Match auto-mix lock order: batch, all sources, then candidate/text rows.
        store.query('SELECT batch_id FROM output_delivery_batch WHERE batch_id=%s FOR UPDATE',
                    (batch['batch_id'],))
        current = repo_groups.require_complete(store, ids, batch_id=batch['batch_id'], lock=True)
        counts = Counter()
        text_ids = set()
        for row in current:
            if (_reservation_binding(row) != snapshot[row['item_id']]
                    or row.get('winner_item_id') != row['item_id']
                    or row.get('status') != 'selected' or row.get('content_status') != 'selected'
                    or row.get('dedup_state') != 'checked'
                    or row.get('batch_id') not in (None, batch['batch_id'])
                    or row['text_id'] in text_ids):
                raise ValueError('Repository group changed or has a conflicting text identity')
            text_ids.add(row['text_id'])
            counts[row['primary_language']] += 1
        if _open_pair_ids(store, list(text_ids)):
            raise ValueError('Open pair affects a repository group')
        if enforce_language_share:
            require_language_share(language_share_report(counts))
        assigned = mappings(store, batch['batch_id'])
        if assigned and {m['item_id'] for m in assigned} != set(ids):
            raise ValueError('Partial repository group assignment cannot be resumed')
        if not assigned:
            store.executemany('UPDATE data_text SET batch_id=%s,part_no=%s,line_no=%s WHERE text_id=%s',
                [(batch['batch_id'], n // batch['rows_per_part'] + 1, n % batch['rows_per_part'] + 1,
                  row['text_id']) for n, row in enumerate(sorted(current, key=lambda r: r['item_id']))])
        repo_groups.seal(store, current, batch['batch_id'])
        store.execute("UPDATE output_delivery_batch SET status='writing' WHERE batch_id=%s AND status='planning'",
                      (batch['batch_id'],))
        store.conn.commit()
    except BaseException:
        store.conn.rollback()
        raise


def _part_inventory(store, batch_id):
    return store.query(
        'SELECT part_no,COUNT(*) AS row_count,MIN(line_no) AS first_line,MAX(line_no) AS last_line '
        'FROM data_text WHERE batch_id=%s GROUP BY part_no ORDER BY part_no', (batch_id,))




_GEN_SUSPECT = re.compile(r'(?i)(?:generated\s+by|code\s+generated|do\s+not\s+edit|auto[- ]?generated|@generated)')
_LOG_SUSPECT = re.compile(r'(?im)^\s*(?:\[?\d{4}[-/]\d{1,2}[-/]\d{1,2}[ T]\d{1,2}:\d{2}'
                          r'|(?:DEBUG|INFO|WARN|WARNING|ERROR|FATAL|TRACE)\b)')
_NEWS_SUSPECT = re.compile(r'(?i)\b(?:breaking\s+news|press\s+release|reuters|associated\s+press|news\s+wire)\b')


class SameRepoPRMonitor:
    """Exact final-body disclosure. Temporary workspace only; no business state."""
    def __init__(self):
        from .store import runtime_work
        staging = runtime_work() / 'delivery-staging'
        staging.mkdir(parents=True, exist_ok=True)
        self.workspace = tempfile.TemporaryDirectory(prefix='datacollect-pr-overlap-', dir=staging)
        self.directory = Path(self.workspace.name)
        self.groups = {}
        self.counts = Counter()
        self.part_ranges = {}

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.workspace.cleanup()

    def add(self, obj, part_no, line_no):
        source = obj['meta']['source']
        identity = re.fullmatch(r'GitHub PR: ([\w.-]+/[\w.-]+)#([1-9]\d*)', source)
        if not identity:
            return
        project, number = identity[1].lower(), identity[2]
        group = self.groups.setdefault(project, len(self.groups))
        self.counts[project] += 1
        first, last = self.part_ranges.get(project, (part_no, part_no))
        self.part_ranges[project] = min(first, part_no), max(last, part_no)
        # Only one current article is resident; final text is read once from
        # the actual shard and later tokenized once, irrespective of pair count.
        with (self.directory / f'{group}.jsonl').open('a', encoding='utf-8') as stream:
            stream.write(json.dumps(dict(id=obj['id'], number=number, part_no=part_no,
                                         line_no=line_no, text=obj['text']), ensure_ascii=False) + '\n')

    def summary(self):
        import numpy as np

        result = dict(scope='current batch, all final shards; distinct PR numbers in the same repository',
                      metric='case-sensitive Unicode word contiguous 5-gram sets; exact shared word IDs',
                      jaccard_threshold=0.88, containment_threshold=0.70,
                      expected_pairs=0, compared_pairs=0, high_overlap_pairs=0, involved_records=0,
                      pr_records=0, repositories=0, repositories_with_pairs=0,
                      cross_batch='not measured here; use the independent cross-batch final-file audit',
                      repositories_detail=[], pair_examples=[], pair_example_limit=20)
        for project, group in sorted(self.groups.items()):
            if self.counts[project] == 1:
                first, last = self.part_ranges[project]
                result['repositories_detail'].append(dict(project=project, records=1, expected_pairs=0,
                    compared_pairs=0, high_overlap_pairs=0, involved_records=0,
                    first_part=first, last_part=last))
                result['pr_records'] += 1
                result['repositories'] += 1
                continue
            vocabulary, articles = {}, []

            def token_ids(text):
                for match in re.finditer(r'\w+', text):
                    word = match[0]
                    number = vocabulary.get(word)
                    if number is None:
                        number = len(vocabulary) + 1
                        if number > np.iinfo(np.uint32).max:
                            raise ValueError('Too many distinct words in repository overlap disclosure')
                        vocabulary[word] = number
                    yield number

            with (self.directory / f'{group}.jsonl').open(encoding='utf-8') as stream:
                for line in stream:
                    article = json.loads(line)
                    tokens = np.fromiter(token_ids(article.pop('text')), dtype=np.uint32)
                    grams = (np.unique(np.ascontiguousarray(
                        np.lib.stride_tricks.sliding_window_view(tokens, 5)).view('V20').ravel())
                        if len(tokens) >= 5 else np.empty(0, dtype='V20'))
                    name = self.directory / f'{group}-{len(articles)}.npy'
                    np.save(name, grams, allow_pickle=False)
                    articles.append((article, name, len(grams)))
                    del tokens, grams
            vocabulary.clear()
            numbers = Counter(article['number'] for article, _, _ in articles)
            expected = len(articles) * (len(articles) - 1) // 2 - sum(
                n * (n - 1) // 2 for n in numbers.values())
            compared = high = 0
            involved = set()
            for i, (left, left_path, left_size) in enumerate(articles):
                a = np.load(left_path, mmap_mode='r', allow_pickle=False)
                for j in range(i + 1, len(articles)):
                    right, right_path, right_size = articles[j]
                    if left['number'] == right['number']:
                        continue
                    b = np.load(right_path, mmap_mode='r', allow_pickle=False)
                    shared = len(np.intersect1d(a, b, assume_unique=True))
                    compared += 1
                    shorter = min(left_size, right_size)
                    union = left_size + right_size - shared
                    if shorter and (100 * shared >= 88 * union or 10 * shared >= 7 * shorter):
                        high += 1
                        involved.update((i, j))
                        if len(result['pair_examples']) < result['pair_example_limit']:
                            result['pair_examples'].append(dict(project=project, left=left, right=right,
                                jaccard=shared / union if union else 0,
                                containment=shared / shorter))
                    del b
                del a
            if compared != expected:
                raise ValueError('Incomplete same-repository PR final-body comparisons')
            detail = dict(project=project, records=len(articles), expected_pairs=expected,
                          compared_pairs=compared, high_overlap_pairs=high, involved_records=len(involved),
                          first_part=min(a['part_no'] for a, _, _ in articles),
                          last_part=max(a['part_no'] for a, _, _ in articles))
            result['repositories_detail'].append(detail)
            for key in ('expected_pairs', 'compared_pairs', 'high_overlap_pairs', 'involved_records'):
                result[key] += detail[key]
            result['pr_records'] += len(articles)
            result['repositories'] += 1
            result['repositories_with_pairs'] += bool(expected)
            for _, path, _ in articles:
                path.unlink()
        result['undisplayed_high_overlap_pairs'] = result['high_overlap_pairs'] - len(result['pair_examples'])
        return result


def monitor_text(text):
    """Lightweight, explicitly heuristic §8 observations over delivered final text.

    These are disclosure statistics, not acceptance gates; question 7 remains pending.
    """
    generated = news_log = lines = 0
    for line in text.split('\n'):
        lines += 1
        if _GEN_SUSPECT.search(line) or (len(line) > 1000 and
                (line.count(';') + line.count('{') + line.count('=>')) > 15):
            generated += len(line)
        if _LOG_SUSPECT.match(line) or _NEWS_SUSPECT.search(line):
            news_log += len(line)
    return dict(chars=len(text), lines=lines, generated_chars=generated, news_log_chars=news_log,
                news_log_lines=int(bool(news_log)))


def monitor_summary(monitor, rows, store=None, batch_id=None, *, decisions=None, cutoff=None,
                    same_repo_pr_overlap=None):
    chars = monitor.get('chars', 0) or 0
    gen = monitor.get('generated_chars', 0)
    news = monitor.get('news_log_chars', 0)
    summary = dict(
        basis='batch machine observation over delivered final text; not human sampling, not a hard gate',
        threshold_question='question_7_pending_observation_only',
        total_text_chars=chars, generated_suspect_chars=gen,
        generated_suspect_ratio=(gen / chars if chars else 0.0),
        generated_suspect_ratio_exceeds_2pct=bool(chars and gen * 100 > chars * 2),
        news_log_suspect_chars=news,
        news_log_suspect_ratio_chars=(news / chars if chars else 0.0),
        news_log_suspect_records=monitor.get('news_log_lines', 0),
        news_log_suspect_ratio_records=(monitor.get('news_log_lines', 0) / rows if rows else 0.0),
        news_log_suspect_ratio_exceeds_1pct=bool(rows and monitor.get('news_log_lines', 0) * 100 > rows),
        external_public_corpus_overlap='not_measured: no approved external corpus provided',
        finished_prompt_dataset_ingest='none: this batch does not collect published prompt datasets',
    )
    if same_repo_pr_overlap is not None:
        summary['same_repo_pr_overlap'] = same_repo_pr_overlap
    if decisions is not None:
        summary['pair_decisions'] = decisions
    elif store is not None and batch_id is not None:
        # Batches published before the report totals were recorded have only the
        # batch timestamp as a cutoff. Never derive expected totals from the file.
        window = " AND p.updated_at<=%s" if cutoff is not None else ""
        rows_p = store.query(
            "SELECT p.decision,COUNT(DISTINCT p.task_id) AS n FROM data_pair_review_task p "
            "JOIN data_text t ON (t.text_id=p.text_id_a OR t.text_id=p.text_id_b) "
            f"WHERE t.batch_id=%s{window} GROUP BY p.decision",
            (batch_id, cutoff) if cutoff is not None else (batch_id,))
        summary['pair_decisions'] = {r['decision'] or 'pending': int(r['n']) for r in rows_p}
    return summary


def monitoring_markdown(stats, *, include_same_repo=True, customer=False):
    m = stats.get('monitoring') or {}
    if not m:
        return ('## 批次质量监测（观察项）\n\n未生成监测数据。\n'
                if customer else '## 批次监测（文档二 §8，观察项）\n\n未生成监测数据。\n')
    overlap = m.get('same_repo_pr_overlap') if include_same_repo else None
    disclosure = ''
    if overlap is not None:
        if customer:
            disclosure = (
                f'- 同仓异号 PR 正文重合：本批共 {overlap["pr_records"]} 条 PR、'
                f'{overlap["repositories"]} 个仓库；应比较 {overlap["expected_pairs"]} 对，'
                f'已比较 {overlap["compared_pairs"]} 对；高重合 {overlap["high_overlap_pairs"]} 对，'
                f'涉及 {overlap["involved_records"]} 条。采用区分大小写 Unicode 连续五词集合，'
                '精确 Jaccard ≥88% 或短侧包含率 ≥70%；同仓异号 PR 独立保留并另列统计，'
                '与全局精确重复率分列。\n')
        else:
            disclosure = (
                f'- 同仓异号 PR 正文重合：本批所有分片的 {overlap["pr_records"]} 条 PR、'
                f'{overlap["repositories"]} 个仓；应比较 {overlap["expected_pairs"]} 对，'
                f'已比较 {overlap["compared_pairs"]} 对；高重合 {overlap["high_overlap_pairs"]} 对，'
                f'涉及 {overlap["involved_records"]} 条。采用区分大小写 Unicode 连续五词集合，'
                '精确 Jaccard ≥88% 或短侧包含率 ≥70%；同仓异号豁免自动去重，不因本观察项判退。'
                '本项与全等重复率及其 2% 上限分列。跨批范围本节未测，须用独立成品工具复核。\n')
        for group in overlap['repositories_detail']:
            if group['expected_pairs']:
                disclosure += (f'  - `{group["project"]}`：{group["records"]} 条，'
                    f'本批分片顺序 {group["first_part"]}–{group["last_part"]}；'
                    f'应比/已比 {group["expected_pairs"]}/{group["compared_pairs"]}，'
                    f'高重合 {group["high_overlap_pairs"]} 对、涉及 {group["involved_records"]} 条。\n')
        for pair in overlap['pair_examples']:
            left, right = pair['left'], pair['right']
            disclosure += (f'  - 定位 `{pair["project"]}#{left["number"]}` '
                f'（{left["id"]}，分片顺序 {left["part_no"]}:{left["line_no"]}）与 '
                f'`#{right["number"]}`（{right["id"]}，分片顺序 {right["part_no"]}:{right["line_no"]}）：'
                f'Jaccard {pair["jaccard"]:.4%}，包含率 {pair["containment"]:.4%}。\n')
        if overlap['undisplayed_high_overlap_pairs']:
            disclosure += (f'  - 定位明细最多展示 {overlap["pair_example_limit"]} 对；'
                           f'另 {overlap["undisplayed_high_overlap_pairs"]} 对已计入以上全量统计。\n')
    if customer:
        decisions = m.get('pair_decisions') or {}
        decision_text = ('，'.join(f'{k} {v} 对' for k, v in sorted(decisions.items()))
                         if decisions else '无近重淘汰')
        ext_raw = str(m.get('external_public_corpus_overlap') or '')
        ext_text = ('未提供外部对照语料库，本批在自有语料集内完成全量核查'
                    if (not ext_raw or ext_raw.startswith('not_measured')) else ext_raw)
        prompt_raw = str(m.get('finished_prompt_dataset_ingest') or '')
        prompt_text = ('0（本批不含已发布的成品提示词数据集）'
                       if (not prompt_raw or prompt_raw.startswith('none')) else prompt_raw)
        return (
            '## 批次质量监测（观察项）\n\n'
            f'- 统计范围：本批全量最终正文自动核查；总字符 {m.get("total_text_chars", 0)}。\n'
            f'- 疑似生成物/压缩库/发行包残留字符：{m.get("generated_suspect_chars", 0)} / '
            f'{m.get("total_text_chars", 0)} = {m.get("generated_suspect_ratio", 0):.4%}'
            f'（参考观察线 2%：{"超过" if m.get("generated_suspect_ratio_exceeds_2pct") else "未超过"}）。\n'
            f'- 疑似无关新闻/流水日志：按条数 {m.get("news_log_suspect_records", 0)} / {stats.get("rows", 0)} = '
            f'{m.get("news_log_suspect_ratio_records", 0):.4%}；'
            f'按字符 {m.get("news_log_suspect_chars", 0)} / {m.get("total_text_chars", 0)} = '
            f'{m.get("news_log_suspect_ratio_chars", 0):.4%}。\n'
            f'- 外部公共语料重合：{ext_text}。\n'
            f'- 成品提示词集：{prompt_text}。\n'
            f'- 重复与近重摘要：全文精确重复率 {stats.get("exact_duplicate_rate", 0):.4%}；'
            f'跨仓近重核查：{decision_text}。\n'
            + disclosure)
    return (
        '## 批次监测（文档二 §8，观察项，不作硬判退）\n\n'
        f'- 范围：全批回读的最终正文机器观察，非人工抽检；总字符 {m.get("total_text_chars", 0)}。\n'
        f'- 疑似生成物/压缩库/发行包残留字符：{m.get("generated_suspect_chars", 0)} / '
        f'{m.get("total_text_chars", 0)} = {m.get("generated_suspect_ratio", 0):.4%}'
        f'（观察阈 2%：{"超过" if m.get("generated_suspect_ratio_exceeds_2pct") else "未超过"}）。\n'
        f'- 疑似无关新闻/流水日志：条 {m.get("news_log_suspect_records", 0)} / {stats.get("rows", 0)} = '
        f'{m.get("news_log_suspect_ratio_records", 0):.4%}；'
        f'字符 {m.get("news_log_suspect_chars", 0)} / {m.get("total_text_chars", 0)} = '
        f'{m.get("news_log_suspect_ratio_chars", 0):.4%}（两种分母分列，未定硬门槛）。\n'
        f'- 外部公共语料重合：{m.get("external_public_corpus_overlap", "未测量")}。\n'
        f'- 成品提示词集：{m.get("finished_prompt_dataset_ingest", "未采入")}。\n'
        f'- 重复/近重摘要：精确重复率 {stats.get("exact_duplicate_rate", 0):.4%}；'
        f'配对决定 {m.get("pair_decisions", {})}。\n'
        + disclosure +
        '- 题 7 口径未确认：本节仅作观察披露，不以阈值自动拒收或判退。\n')


def _fast_delivery(fast=None):
    if fast is not None:
        return bool(fast)
    return os.getenv('DATACOLLECT_FAST_DELIVERY', '0') == '1'


def _same_report_summary(recorded, measured, path=()):
    """Keep the full receipt exact except one-ULP JSON round trips of pair scores."""
    if type(recorded) is not type(measured):
        return False
    if isinstance(measured, dict):
        return recorded.keys() == measured.keys() and all(
            _same_report_summary(recorded[key], measured[key], (*path, key)) for key in measured)
    if isinstance(measured, list):
        return len(recorded) == len(measured) and all(
            _same_report_summary(left, right, (*path, index))
            for index, (left, right) in enumerate(zip(recorded, measured)))
    if isinstance(measured, float):
        if not math.isfinite(recorded) or not math.isfinite(measured):
            return False
        if recorded == measured:
            return True
        # MySQL's binary JSON can round a long decimal score to the adjacent
        # double. Counts, identities, positions, thresholds and all other
        # receipt inputs remain exact; this is not a general numeric tolerance.
        return (len(path) == 4 and path[:2] == ('same_repo_pr_overlap', 'pair_examples')
                and type(path[2]) is int and path[3] in ('jaccard', 'containment')
                and 0 <= recorded <= 1 and 0 <= measured <= 1
                and math.nextafter(recorded, measured) == measured)
    return recorded == measured


def scan(store, batch, counter, part_totals=None, *, extra=None, output_part=None, fast=None,
         supplemental=True):
    """Validate every physical JSONL row and verify token count (recount or SHA-256 bound fast mode)."""
    is_fast = _fast_delivery(fast)
    inventory = _part_inventory(store, batch['batch_id'])
    if not inventory:
        raise ValueError('Delivery batch has no reserved rows')
    if [int(p['part_no']) for p in inventory] != list(range(1, len(inventory) + 1)):
        raise ValueError('Noncontiguous registered parts')
    for i, part in enumerate(inventory):
        expected = batch['rows_per_part'] if i < len(inventory) - 1 else part['row_count']
        if int(part['row_count']) != expected or int(part['first_line']) != 1                 or int(part['last_line']) != int(part['row_count']):
            raise ValueError('Noncontiguous registered line numbers')
    parts = [dict(part_no=int(p['part_no']), row_count=int(p['row_count'])) for p in inventory]
    audit = sampling.Sampling.from_ledger(store, batch)
    directory = batch['directory']
    expected_names = {part_name(p['part_no']) for p in parts}
    names = store.objects.names(directory)
    if {n for n in names if n.endswith('.jsonl')} != expected_names:
        raise ValueError('Missing or extra delivery part')
    partials = {n.removesuffix('.jsonl') + '.partial' for n in expected_names}
    if names - expected_names - partials - {'metadata.csv', 'README.md', '质检抽检报告.md'}:
        raise ValueError('Unexpected file in the delivery directory')
    stats = {'rows': 0, 'file_bytes': 0, 'total_tokens': 0, 'min_tokens': None,
             'exact_duplicate_excess': 0, 'scope': batch['scope']}
    monitor = Counter()
    monitor_lines = 0
    if names & partials:
        stats['excluded_temporary_files'] = sorted(names & partials)
    stats['file_counts'] = {kind: Counter(dict.fromkeys(FILE_CATEGORIES, 0)) for kind in ('repo', 'pr')}
    dimensions = {k: Counter() for k in ('language', 'domain', 'source', 'project', 'line', 'type', 'is_truncated')}
    scanned = []
    with SameRepoPRMonitor() as overlap:
        for index, part in enumerate(parts, 1):
            key = directory + '/' + part_name(part['part_no'])
            planned = mappings(store, batch['batch_id'], part['part_no'])
            scanned.extend(planned)
            qualified = qualified_rows(store, planned, verify_original=output_part is None)
            count, tokens = 0, 0
            target = output_part(index) if output_part else nullcontext()
            with store.objects.local(key) as path, path.open(encoding='utf-8', newline='') as stream, target as copy:
                file_bytes = path.stat().st_size
                for line_no, line in enumerate(stream, 1):
                    if line_no > len(planned):
                        raise ValueError(f'Extra row in {path.name}:{line_no}')
                    mapping = planned[line_no - 1]
                    if mapping['line_no'] != line_no:
                        raise ValueError('Noncontiguous registered line numbers')
                    row, expected = next(qualified)
                    obj = validate_sample(decode(line), formal=True)
                    if (obj['id'] != expected['id'] or obj['text'] != expected['text']
                            or json.dumps(obj['meta'], sort_keys=True) != json.dumps(expected['meta'], sort_keys=True)):
                        raise ValueError(f'Wrong ID/body/meta at {path.name}:{line_no}')
                    text = obj['text']
                    if is_fast:
                        actual = int(row['token_count'])
                        if (utf8_digest(text)[0].hex() != obj['id']
                                or obj['meta']['token_count'] != actual or actual < 32000):
                            raise ValueError('Final exported digest or token count differs or is short')
                    else:
                        actual = counter.count(text)
                        if actual < 32000 or actual != row['token_count']:
                            raise ValueError('Final exported token count differs or is short')
                    if copy is not None:
                        if not is_fast:
                            rebuild(store, row, text=text)
                        gate = reference.checks()
                        if gate and (issue := reference.post_issue(gate, obj, min_tok=32000)):
                            raise ValueError('Reference quality: ' + issue)
                        if gate:
                            blocking = [f for f in reference.reservation_issues(gate, obj)
                                        if f.get('blocking', True)]
                            if blocking:
                                raise ValueError('Reference content: ' + json.dumps(blocking, ensure_ascii=False))
                    stats['file_counts'][row['kind']].update(row['_file_counts'])
                    audit.bind(obj, row['item_id'])
                    if extra is not None:
                        extra.bind(obj, row['item_id'])
                    if copy is not None:
                        copy.write(line)
                    overlap.add(obj, part['part_no'], line_no)
                    observed = monitor_text(text)
                    for field in ('chars', 'generated_chars', 'news_log_chars'):
                        monitor[field] += observed[field]
                    if observed['news_log_lines']:
                        monitor_lines += 1
                    count += 1
                    tokens += actual
                    stats['min_tokens'] = actual if stats['min_tokens'] is None else min(stats['min_tokens'], actual)
                    for dimension, value in [('language', row['primary_language']), ('domain', row['domain']),
                                             ('source', row['channel']), ('project', row['project']),
                                             ('line', obj['meta']['assembly']['method']), ('type', obj['meta']['type']),
                                             ('is_truncated', obj['meta']['is_truncated'])]:
                        dimensions[dimension][value] += 1
            if count != len(planned) or not count:
                raise ValueError(f'Missing/empty registered rows in {path.name}')
            if part_totals is not None:
                part_totals.append((part['part_no'], count, file_bytes, tokens))
            stats['rows'] += count
            stats['file_bytes'] += file_bytes
            stats['total_tokens'] += tokens
        same_repo_overlap = overlap.summary()
    current = mappings(store, batch['batch_id'])
    if current != scanned:
        raise ValueError('Delivery positions changed during scan')
    _verify_assigned_state(store, current)
    if repo_policy.grouped():
        repo_groups.require_complete(store, [m['item_id'] for m in current], batch_id=batch['batch_id'])
    stats['mean_tokens'] = stats['total_tokens'] / stats['rows']
    stats['parts'] = len(parts)
    stats['exact_duplicate_rate'] = 0
    stats['language_share'] = language_share_report(dimensions['language'])
    stats['sampling'] = audit.summary()
    if audit.errors:
        raise ValueError('Recorded sampling evidence could not be verified')
    recorded = json.loads(batch['sampling_summary']) if batch.get('sampling_summary') else None
    if recorded is not None and recorded['sampling'] != stats['sampling']:
        raise ValueError('Recorded sampling totals differ from verified evidence')
    if extra is not None:
        result = extra.summary()
        if supplemental:
            stats['supplemental_sampling'] = result
        elif recorded is not None or batch.get('sampling_records') or batch.get('status') == 'internal_verified':
            if extra.accepted != audit.accepted:
                raise ValueError('Resuming a batch requires the original sampling records')
        else:
            stats['sampling'] = result
        if extra.errors or supplemental:
            stats['sampling_errors'] = extra.errors
    stats['quality'] = dict(machine_quality=stats['rows'], independent_quality=0)
    monitor['news_log_lines'] = monitor_lines
    legacy = recorded is None and batch.get('status') == 'internal_verified'
    stats['monitoring'] = monitor_summary(
        monitor, stats['rows'], store, batch['batch_id'],
        decisions=recorded['pair_decisions'] if recorded is not None else None,
        cutoff=batch['updated_at'] if legacy else None, same_repo_pr_overlap=same_repo_overlap)
    stats['_historical_monitoring'] = bool(batch.get('status') == 'internal_verified' and
                                           (recorded or {}).get('same_repo_pr_overlap') is None)
    if stats['_historical_monitoring']:
        # Older receipts have no frozen overlap input. Select only their
        # presentation template from the stored report; all values above are
        # still recomputed from final shards. A missing freeze on a new-format
        # receipt must not make its newly disclosed section disappear.
        report_key = directory + '/质检抽检报告.md'
        if store.objects.exists(report_key) and '同仓异号 PR 正文重合：' in store.objects.read(report_key).decode('utf-8'):
            stats['_historical_monitoring'] = False
    if recorded is not None and recorded.get('same_repo_pr_overlap') is not None:
        if not _same_report_summary({'same_repo_pr_overlap': recorded['same_repo_pr_overlap']},
                                    {'same_repo_pr_overlap': same_repo_overlap}):
            raise ValueError('Recorded same-repository PR overlap differs from final shards')
    if not legacy:
        # MySQL JSON does not preserve object key order across reads.
        pairs = stats['monitoring']['pair_decisions']
        stats['monitoring']['pair_decisions'] = dict(sorted(pairs.items()))
    return stats, dimensions


# A published report describes the checks performed at publication. Match all
# three statements together, without rewriting a historical receipt on readback.
DIGEST_CHECK = (
    'decoded final SHA-256 compared with the globally unique registered text digest',
    '全检含原件字节数及 SHA-256、许可摘要、元数据及顺序、隐私信号、Token、正文 SHA-256 和跨批唯一性。原件重建另行抽审。',
    '跨批全等按最终正文 SHA-256 和唯一入包记录核对，历史分片由独立复验检查。')
DIRECT_CHECK = (
    'whole final body directly compared across assigned batches',
    '全检含原件和许可摘要、整条重建、元数据及顺序、隐私信号、Token、正文 SHA-256 和精确重复。',
    '全文直接比较去重，字节数与换行数仅找候选。')


def metadata(stats, dimensions, method=DIGEST_CHECK):
    stream = io.StringIO(newline='')
    writer = csv.writer(stream)
    writer.writerow(['dimension', 'category', 'metric', 'value', 'unit', 'note'])
    for key in ('rows', 'parts', 'file_bytes', 'total_tokens', 'mean_tokens', 'min_tokens', 'exact_duplicate_excess', 'exact_duplicate_rate'):
        unit = 'tokens' if key.endswith('tokens') else 'items'
        unit = {'file_bytes': 'bytes', 'exact_duplicate_rate': 'ratio'}.get(key, unit)
        writer.writerow(['overall' if not key.startswith('exact_duplicate') else 'duplicate', stats['scope'], key,
                         stats[key], unit, 'Internal verification only; external customer delivery not submitted'])
    for dimension, counts in dimensions.items():
        for category, count in sorted(counts.items()):
            writer.writerow([dimension, category, 'count', count, 'items', 'Decoded final JSONL'])
            writer.writerow([dimension, category, 'share', count / stats['rows'], 'ratio', 'Decoded final JSONL'])
    share = stats.get('language_share') or language_share_report(dimensions.get('language', {}))
    for bucket_key in ('programming', 'documents', 'configs'):
        bucket = share[bucket_key]
        for category, count in sorted(bucket.items()):
            writer.writerow(['language_group', bucket_key, category, count, 'items', 'Separated programming vs document/config formats'])
    writer.writerow(['language_share_check', 'all_rows', 'passed', str(share['all_denom_passed']).lower(), 'bool',
                     '5 * lang_count <= 4 * total_rows for programming languages'])
    writer.writerow(['language_share_check', 'programming_only', 'passed', str(share['programming_denom_passed']).lower(), 'bool',
                     '5 * lang_count <= 4 * programming_rows for programming languages'])
    for kind, counts in stats['file_counts'].items():
        for category, count in counts.items():
            writer.writerow(['file_category', category, kind, count, 'file_occurrences',
                             'Verified JSONL only. Repo files and PR post-files. Excludes diffs and omitted files.'])
    writer.writerow(['privacy', stats['scope'], 'strategy', 'per-sample aliases and decoded text and nested metadata privacy checks', '',
                     'Machine proof retained in OSS objects; simulation is not real acceptance'])
    writer.writerow(['duplicate', stats['scope'], 'method', method[0], '',
                     'Exact excess / decoded rows. Near-duplicate findings are reviewed separately'])
    return stream.getvalue()


def readme_text(batch, stats, method=DIGEST_CHECK):
    return f'''# 已登记分片的内部核验包

批次 {batch['batch_id']}，范围 {batch['scope']}。仅内部核验，不表示已提交客户或采购验收。
{QUALITY_BASIS}
本数据用于长上下文代码理解。每条对应一个固定提交的 GitHub 仓库或一个已合并 PR。文件不单独计件。
仓库列目录及逐文件全文，PR 按变更过程列讨论、逐提交补丁与评审和变更后文件。保留路径、围栏与导航标题。
清洗包含噪声和生成物过滤、条内一致代称匿名化及换行规范化，不补写原文。
字段为 id/text/meta。id 是解码后完整 text 的 UTF-8 字节 SHA-256 小写十六进制。
meta 按顺序记录 source 来源、domain 领域、primary_language 主语言、token_count 最终 Token、type 类型、
public_date 最早可核文件首次提交日或 PR 创建日、url 原页、author 署名、vuln_related 漏洞标记（未知为 null）、
is_truncated 有无省略项、cleaning_status 清洗状态和 assembly 组装方法、来源顺序及省略情况。PR 合并日单列。
Token 对完整最终正文以 Qwen2.5 tokenizer 编码，不加特殊符号、不截断、不填充，至少 32,000。
{method[2]}{QUALITY_SCOPE}
分片按对象编号排列，每个物理行 json.loads(line) 得到一个完整对象。
共 {stats["parts"]} 片，自 part-000001.jsonl 至 {part_name(stats["parts"])}。metadata.csv、质检抽检报告.md 均依据实际分片回读。file_bytes 只统计JSONL，配套件磁盘字节未计入。
metadata.csv 中 file_category 按本批逐行复验的整仓文件和 PR 变更后文件分别计次。同一文件出现在多条中按出现次数计。
documents 为文档格式文件，tests 为测试源码，ddl 为识别到的 SQL 定义，other 为其余文件。分类用于盘点，技术文档内容与官方身份仍需复核。
原件与许可位置留在内部数据库，不把原件和排错日志放进本包。多样性与总规模仍需另行验收。
同批恢复重写未完成临时片，已完成文件不可覆盖。每个对象只可分配一个批次、分片与行号。
复验命令为 `.venv/bin/python -m datacollect delivery-verify --batch {batch['name']}`。
'''


def quality_report(store, batch, stats, method=DIGEST_CHECK):
    lines = ['# 分片内部质检记录\n', f'批次 {batch["batch_id"]}，范围 {batch["scope"]}。\n',
             f'逐行实读 {stats["rows"]} 条，{stats["parts"]} 片，{stats["total_tokens"]} Token。\n',
             '内部文件核验与独立质审记录分开。尚未提交客户或开展验收。\n',
             '合成模拟不能计入真实入选、交付或人工抽检量。逐条列出机器证据标识。\n',
             method[1] + '\n',
             f'抽样总体 {stats["rows"]} 条。第三方 SDK 许可及跨线局部重合需另行专项核实。\n',
             sampling.report(stats['sampling']), '\n', monitoring_markdown(
                 stats, include_same_repo=not stats.get('_historical_monitoring', False)), '\n## 逐件记录\n',
             '| 编号 | 分片 | 行号 | 入选依据 |\n| --- | --- | --- | --- |\n']
    rows = store.query(
        'SELECT t.winner_item_id AS item_id,t.text_id,t.part_no,t.line_no,LOWER(HEX(t.text_sha256)) AS sample_id,'
        't.proof_sha256 AS proof FROM data_text t WHERE t.batch_id=%s ORDER BY t.part_no,t.line_no',
        (batch['batch_id'],))
    if len(rows) != stats['rows']:
        raise ValueError('Quality records do not cover all verified rows')
    for index, row in enumerate(rows):
        part, line = divmod(index, batch['rows_per_part'])
        if (row['part_no'], row['line_no']) != (part + 1, line + 1):
            raise ValueError('Invalid quality record or position')
        proof = row['proof'].hex() if row.get('proof') else ''
        lines.append(f'| {row["sample_id"]} | {part_name(row["part_no"])} | {row["line_no"]} | machine_screen proof {proof} |\n')
    return ''.join(lines)


QUALITY_BASIS = '对象来自限定清单，逐件对应有效入选明细。最终入选依据为前置机审 proof 与去重结果。'
QUALITY_SCOPE = '机器质审不计入独立质审或人工抽检。'


def documents(store, batch, stats, dimensions):
    directory = batch['directory']
    store.objects.put(directory + '/metadata.csv', metadata(stats, dimensions).encode('utf-8'))
    store.objects.put(directory + '/质检抽检报告.md', quality_report(store, batch, stats).encode('utf-8'))
    store.objects.put(directory + '/README.md', readme_text(batch, stats).encode('utf-8'))


def verify_documents(store, batch, stats, dimensions):
    """Validate companion files against the completed on-disk data scan."""
    directory = batch['directory']

    def read(name):
        key = directory + '/' + name
        if not store.objects.exists(key):
            raise ValueError('Missing registered companion file: ' + name)
        return store.objects.read(key).decode('utf-8')

    try:
        rows = list(csv.reader(io.StringIO(read('metadata.csv'), newline=''), strict=True))
    except csv.Error as exc:
        raise ValueError('Malformed metadata CSV') from exc
    statement = rows[-1][3] if rows and len(rows[-1]) >= 4 else None
    method = next((m for m in (DIGEST_CHECK, DIRECT_CHECK) if m[0] == statement), None)
    if not method or rows != list(csv.reader(io.StringIO(metadata(stats, dimensions, method)))):
        raise ValueError('Metadata differs from actual registered parts')
    report = quality_report(store, batch, stats, method)
    if read('质检抽检报告.md') != report:
        raise ValueError('Report differs from assigned objects, positions or reviews')
    if read('README.md') != readme_text(batch, stats, method):
        raise ValueError('README differs from the verified batch')


def verify_delivery(store, name, counter, check_documents=True, *, sampling_records=None, output_part=None,
                    fast=None, supplemental=True):
    batch = batch_row(store, name)
    if batch['status'] == 'correction_required':
        raise ValueError('Batch has an outstanding quality correction')
    if batch['status'] != 'internal_verified':
        raise ValueError('Batch has not completed export')
    if (batch['directory'] != 'delivery/' + checked(name)
            or batch['scope'] != ('simulation' if store.simulation else 'real')):
        raise ValueError('Batch directory or scope differs from the requested environment')
    extra = sampling.Sampling.read(batch, sampling_records) if sampling_records else None
    stats, dimensions = scan(store, batch, counter, extra=extra, output_part=output_part, fast=fast,
                             supplemental=supplemental)
    if check_documents:
        verify_documents(store, batch, stats, dimensions)
    if batch_row(store, name)['status'] != 'internal_verified':
        raise ValueError('Quality decision changed during verification')
    return stats


def export_delivery(store, name, ids, directory, rows_per_part, counter, after_part=None, *,
                    sampling_records=None, enforce_language_share=True, fast=None, auto_mix=None):
    if repo_policy.grouped() and not enforce_language_share:
        raise ValueError('Formal repository groups require the batch language limit')
    if auto_mix is not None:
        if ids is not None:
            raise ValueError('Cannot specify both ids and auto_mix')
        if type(auto_mix) is not int or auto_mix < 1:
            raise ValueError('Auto-mix limit must be a positive integer')
    else:
        ids = sorted(set(ids))
    if '/' in name:
        raise ValueError('Batch name cannot contain a path')
    directory_key = 'delivery/' + checked(name)
    directory = Path(directory).resolve() if directory else store.work / directory_key
    if directory != store.work / directory_key:
        raise ValueError('Use the fixed batch directory below delivery/')
    if not name or len(name.encode()) > 128 or (auto_mix is None and not ids) or rows_per_part < 1:
        raise ValueError('Batch requires stable name, nonempty limited IDs and positive rows per part')
    if not directory.is_relative_to(store.work) or directory == store.work:
        raise ValueError('Batch directory must be below the configured work root')
    batch = None
    batch_lock = None
    try:
        if auto_mix is not None:
            ids = _auto_mix_batch(store, name, auto_mix, directory_key, rows_per_part,
                                  enforce_language_share=enforce_language_share)
        existing = store.query('SELECT name FROM output_delivery_batch WHERE name=%s', (name.encode(),))
        if not existing:
            if store.objects.names(directory_key):
                raise ValueError('New delivery requires an empty directory separate from earlier previews')
            for offset in range(0, len(ids), 1000):
                page = ids[offset:offset + 1000]
                found = store.query('SELECT item_id FROM data_candidate WHERE item_id IN (' +
                                    ','.join(['%s'] * len(page)) + ')', page)
                if len(found) != len(page):
                    raise ValueError('Unknown object in delivery list')
        scope = 'simulation' if store.simulation else 'real'
        store.execute('INSERT INTO output_delivery_batch(name,directory,scope,rows_per_part,requested_ids,status) '
                      "VALUES(%s,%s,%s,%s,%s,'planning') ON DUPLICATE KEY UPDATE batch_id=LAST_INSERT_ID(batch_id)",
                      (name.encode(), directory_key.encode(), scope, rows_per_part, json.dumps(ids)))
        batch = batch_row(store, name)
        if (batch['directory'] != directory_key or batch['scope'] != scope or batch['rows_per_part'] != rows_per_part
                or (batch.get('requested_ids') and json.loads(batch['requested_ids']) != ids)):
            raise ValueError('Resume requires the same limited list, directory and part size')
        lock = f'dc:batch:{store.database}:{batch["batch_id"]}'
        if store.query('SELECT GET_LOCK(%s,30) AS acquired', (lock,))[0]['acquired'] != 1:
            raise ValueError('Same batch is already being exported')
        batch_lock = lock
        batch = batch_row(store, name)
        if batch['status'] == 'correction_required':
            raise ValueError('Assigned quality decision changed; correction required')
        if batch['status'] == 'internal_verified':
            stats = verify_delivery(store, name, counter, sampling_records=sampling_records, fast=fast,
                                    supplemental=False)
            store.promote_batch_sources(batch['batch_id'])
            return stats
        extra = sampling.Sampling.read(batch, sampling_records) if sampling_records else None
        if batch['status'] == 'planning':
            reserve(store, batch, ids, counter, enforce_language_share=enforce_language_share)
            batch = batch_row(store, name)
        if batch['status'] != 'writing':
            raise ValueError('Batch is not writable')
        inventory = _part_inventory(store, batch['batch_id'])
        for part in inventory:
            part_no = int(part['part_no'])
            key = directory_key + '/' + part_name(part_no)
            if not store.objects.exists(key):
                store.work.mkdir(parents=True, exist_ok=True)
                with tempfile.NamedTemporaryFile(dir=store.work, mode='w', encoding='utf-8', newline='\n') as stream:
                    planned = mappings(store, batch['batch_id'], part_no)
                    for row, obj in qualified_rows(store, planned):
                        _write_sample_line(stream, row, obj)
                    stream.flush()
                    os.fsync(stream.fileno())
                    store.objects.publish_file(key, Path(stream.name))
            if after_part:
                after_part(part_no)
        stats, dimensions = scan(store, batch, counter, extra=extra, fast=fast, supplemental=False)
        if enforce_language_share:
            require_language_share(stats['language_share'])
        if not batch.get('sampling_summary'):
            # Record both report inputs before publishing immutable companion files.
            summary = dict(sampling=stats['sampling'], pair_decisions=stats['monitoring']['pair_decisions'],
                           same_repo_pr_overlap=stats['monitoring']['same_repo_pr_overlap'])
            if extra is not None and not batch.get('sampling_records'):
                extra.save(store, summary=summary)
            else:
                store.execute("UPDATE output_delivery_batch SET sampling_summary=%s "
                              "WHERE batch_id=%s AND status='writing'",
                              (json.dumps(summary), batch['batch_id']))
            batch = batch_row(store, name)
            if batch['status'] != 'writing' or not _same_report_summary(
                    json.loads(batch['sampling_summary']), summary):
                raise ValueError('Batch changed during export')
        documents(store, batch, stats, dimensions)
        verify_documents(store, batch, stats, dimensions)
        store.execute(
            "UPDATE output_delivery_batch SET status='internal_verified',reason=NULL,row_count=%s,part_count=%s,"
            "file_bytes=%s,total_tokens=%s,lang_distribution=%s WHERE batch_id=%s AND status='writing'",
            (stats['rows'], stats['parts'], stats['file_bytes'], stats['total_tokens'],
             json.dumps(stats['language_share'], ensure_ascii=False), batch['batch_id']))
        if batch_row(store, name)['status'] != 'internal_verified':
            raise ValueError('Quality decision changed during export; correction required')
        store.promote_batch_sources(batch['batch_id'])
        return stats
    except BaseException as exc:
        if batch is not None and batch_lock is not None:
            store.execute("UPDATE output_delivery_batch SET reason=%s WHERE batch_id=%s "
                          "AND status IN ('planning','writing')",
                          (type(exc).__name__ + ': ' + str(exc)[:500], batch['batch_id']))
            assigned = mappings(store, batch['batch_id'])
            if assigned:
                store.event(assigned[0]['item_id'], 'delivery_batch', 'interrupted_or_failed',
                            f'Batch {batch["batch_id"]}: {type(exc).__name__}: {str(exc)[:500]}')
        raise
    finally:
        if batch_lock is not None:
            store.query('SELECT RELEASE_LOCK(%s)', (batch_lock,))
