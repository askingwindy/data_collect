"""Streaming, registered internal delivery batches. No external submission command."""
import csv
import io
import json
import os
import re
import tempfile
from collections import Counter, defaultdict
from contextlib import nullcontext
from hashlib import sha256
from pathlib import Path

from .objects import checked
from . import sampling, reference
from .sample import FILE_CATEGORIES, decode, file_counts, sample, validate_sample
from .source_filter import language_category
from .pair_review import open_pair
from .selection import checked_source, rebuild, verify_proof
from .cleaning import measure_cleaning_status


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


def select_balanced_ids(store, limit, *, batch_name=None):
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
    rows = store.query(
        'SELECT c.item_id, t.text_id, t.primary_language '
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
        if row['text_id'] in blocked:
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
        for row in store.query(
                "SELECT text_id_a,text_id_b FROM data_pair_review_task "
                "WHERE status<>'done' AND (text_id_a IN %s OR text_id_b IN %s)",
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
            from hashlib import sha256
            original = store.objects.read(row['raw_location'])
            if len(original) != row['expected_bytes'] or sha256(original).hexdigest() != source.boundary['raw_sha256']:
                raise ValueError('Retained original differs from reviewed material')
        row['_file_counts'] = file_counts(source.note)
        yield row, formal_sample(row, source.text)


def unassigned_failure(store, item_id, stage, error):
    store.event(item_id, 'delivery_validation', 'failed',
                json.dumps({'stage': stage, 'error': type(error).__name__,
                            'reason': 'Unassigned object failed current delivery validation'}, ensure_ascii=False))


def reserve(store, batch, ids, counter, *, enforce_language_share=True):
    """Reserve one batch of selected texts in batched short transactions using SKIP LOCKED."""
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


def _part_inventory(store, batch_id):
    return store.query(
        'SELECT part_no,COUNT(*) AS row_count,MIN(line_no) AS first_line,MAX(line_no) AS last_line '
        'FROM data_text WHERE batch_id=%s GROUP BY part_no ORDER BY part_no', (batch_id,))




_GEN_SUSPECT = re.compile(r'(?i)(?:generated\s+by|code\s+generated|do\s+not\s+edit|auto[- ]?generated|@generated)')
_LOG_SUSPECT = re.compile(r'(?im)^\s*(?:\[?\d{4}[-/]\d{1,2}[-/]\d{1,2}[ T]\d{1,2}:\d{2}'
                          r'|(?:DEBUG|INFO|WARN|WARNING|ERROR|FATAL|TRACE)\b)')
_NEWS_SUSPECT = re.compile(r'(?i)\b(?:breaking\s+news|press\s+release|reuters|associated\s+press|news\s+wire)\b')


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


def monitor_summary(monitor, rows, store=None, batch_id=None, *, decisions=None, cutoff=None):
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


def monitoring_markdown(stats):
    m = stats.get('monitoring') or {}
    if not m:
        return '## 批次监测（文档二 §8，观察项）\n\n未生成监测数据。\n'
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
        '- 题 7 口径未确认：本节仅作观察披露，不以阈值自动拒收或判退。\n')


def _fast_delivery(fast=None):
    if fast is not None:
        return bool(fast)
    return os.getenv('DATACOLLECT_FAST_DELIVERY', '0') == '1'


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
                    if (sha256(text.encode('utf-8')).hexdigest() != obj['id']
                            or obj['meta']['token_count'] != actual or actual < 32000):
                        raise ValueError('Final exported digest or token count differs or is short')
                else:
                    actual = counter.count(text)
                    if actual < 32000 or actual != row['token_count']:
                        raise ValueError('Final exported token count differs or is short')
                if copy is not None and not is_fast:
                    rebuild(store, row, text=text)
                    gate = reference.checks()
                    if gate and (issue := gate.post_reject(obj, min_tok=32000, min_bpt_density=gate.MIN_BPT_DENSITY)):
                        raise ValueError('Reference quality: ' + issue)
                stats['file_counts'][row['kind']].update(row['_file_counts'])
                audit.bind(obj, row['item_id'])
                if extra is not None:
                    extra.bind(obj, row['item_id'])
                if copy is not None:
                    copy.write(line)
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
    current = mappings(store, batch['batch_id'])
    if current != scanned:
        raise ValueError('Delivery positions changed during scan')
    _verify_assigned_state(store, current)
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
        cutoff=batch['updated_at'] if legacy else None)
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
             sampling.report(stats['sampling']), '\n', monitoring_markdown(stats), '\n## 逐件记录\n',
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
    automix_lock = None
    batch = None
    batch_lock = None
    try:
        if auto_mix is not None:
            automix_lock = f'dc:automix:{store.database}'
            if store.query('SELECT GET_LOCK(%s, 60) AS acquired', (automix_lock,))[0]['acquired'] != 1:
                automix_lock = None
                raise ValueError('Timed out waiting for auto-mix reservation lock')
            ids = sorted(set(select_balanced_ids(store, auto_mix, batch_name=name)))
            if not ids:
                raise ValueError('Batch requires stable name, nonempty limited IDs and positive rows per part')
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
            if automix_lock is not None:
                store.query('SELECT RELEASE_LOCK(%s)', (automix_lock,))
                automix_lock = None
            return verify_delivery(store, name, counter, sampling_records=sampling_records, fast=fast,
                                   supplemental=False)
        extra = sampling.Sampling.read(batch, sampling_records) if sampling_records else None
        if batch['status'] == 'planning':
            reserve(store, batch, ids, counter, enforce_language_share=enforce_language_share)
            batch = batch_row(store, name)
        if automix_lock is not None:
            store.query('SELECT RELEASE_LOCK(%s)', (automix_lock,))
            automix_lock = None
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
                    for _, obj in qualified_rows(store, planned):
                        stream.write(json.dumps(validate_sample(obj, formal=True, check_privacy=False),
                                                ensure_ascii=False, separators=(',', ':')) + '\n')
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
            summary = dict(sampling=stats['sampling'], pair_decisions=stats['monitoring']['pair_decisions'])
            if extra is not None and not batch.get('sampling_records'):
                extra.save(store, summary=summary)
            else:
                store.execute("UPDATE output_delivery_batch SET sampling_summary=%s "
                              "WHERE batch_id=%s AND status='writing'",
                              (json.dumps(summary), batch['batch_id']))
            batch = batch_row(store, name)
            if batch['status'] != 'writing' or json.loads(batch['sampling_summary']) != summary:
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
        try:
            if automix_lock is not None:
                store.query('SELECT RELEASE_LOCK(%s)', (automix_lock,))
        finally:
            if batch_lock is not None:
                store.query('SELECT RELEASE_LOCK(%s)', (batch_lock,))
