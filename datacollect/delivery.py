"""Streaming, registered internal delivery batches. No external submission command."""
import csv
import io
import json
import os
import tempfile
from collections import Counter, defaultdict
from contextlib import nullcontext
from pathlib import Path

from .objects import checked
from . import sampling, reference
from .sample import FILE_CATEGORIES, decode, file_counts, sample, validate_sample
from .source_filter import language_category
from .pair_review import open_pair
from .selection import binding, checked_source, check_reviews, parse_review_state, rebuild, require_resolved
from .text_review import parse_text_issues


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


def _format_share_violations(report):
    parts = []
    for label, key in (('all_rows', 'all_denom_violations'), ('programming_only', 'programming_denom_violations')):
        for lang, detail in sorted(report[key].items()):
            parts.append(f"{label}:{lang}={detail['count']}/{detail['denom']} ({detail['share']:.2%})")
    return ', '.join(parts)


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
        clause, args = ' AND part_no=%s', [batch_id, part_no]
    return store.query('SELECT * FROM output_delivery_sample WHERE batch_id=%s' + clause + ' ORDER BY part_no,line_no', args)


def formal_sample(row, text):
    obj = sample(row, text)
    if reference.checks():
        obj['meta']['cleaning_status'] = reference.measured(obj['meta'], text, deduplicated=True)
    else:
        obj['meta']['cleaning_status'] = dict(deduplicated=True, denoised=True, format_normalized=True)
    return obj


def qualified_sources(store, planned):
    """Fetch current source decisions and either side of open pairs in bounded windows."""
    for start in range(0, len(planned), 64):
        window = planned[start:start + 64]
        ids = [m['item_id'] for m in window]
        texts = [m['text_id'] for m in window]
        rows = {r['item_id']: r for r in store.items(ids)}
        selected = {r['item_id']: r for r in store.query(
            'SELECT * FROM data_selection WHERE item_id IN %s', (ids,))}
        pairs = store.query("SELECT text_id_a,text_id_b FROM data_pair_review_task WHERE status<>'done' "
                            "AND (text_id_a IN %s OR text_id_b IN %s)", (texts, texts))
        if pairs:
            raise ValueError('Open pair affects an assigned object')
        sources, issues = defaultdict(list), defaultdict(list)
        for review in store.query('SELECT * FROM data_review WHERE item_id IN %s ORDER BY review_id', (ids,)):
            sources[review['item_id']].append(review)
        for review in store.query('SELECT * FROM data_review WHERE item_id IS NULL '
                                  'AND (text_id IN %s OR related_text_id IN %s) ORDER BY review_id', (texts, texts)):
            for number in {review['text_id'], review['related_text_id']}:
                issues[number].append(review)
        for mapping in window:
            item, number = mapping['item_id'], mapping['text_id']
            row, chosen = rows.get(item), selected.get(item)
            reviews, blockers, cutoff = parse_review_state(sources[item], item, number)
            pending, reset = parse_text_issues(issues[number])
            decisions = [r for r in reviews if r['text_id'] == number
                         and r['check_name'] in ('independent_quality', 'machine_quality')]
            current = check_reviews(row or mapping, blockers + pending, max(cutoff, reset),
                                    decisions[-1] if decisions else None)
            if (not row or row['text_id'] != number or row['status'] != 'selected'
                    or row['content_status'] != 'selected' or not chosen or chosen['text_id'] != number
                    or chosen['review_id'] != current['review_id']
                    or not any(r['review_id'] == mapping['review_id'] and r['result'] == 'passed' for r in decisions)):
                raise ValueError(f'Quality or selection changed for assigned object {item}')
            yield row, current


def qualified_rows(store, planned, *, verify_original=False):
    for row, decision in qualified_sources(store, planned):
        source = checked_source(store, row, decision, verify_original=verify_original)
        row['_file_counts'] = file_counts(source.note)
        yield row, formal_sample(row, source.text)


def unassigned_failure(store, item_id, stage, error):
    # Exception messages can contain source text or private paths. Keep only the
    # observed validation stage and exception class, while retaining old reviews.
    store.event(item_id, 'delivery_validation', 'failed',
                json.dumps({'stage': stage, 'error': type(error).__name__,
                            'reason': 'Unassigned object failed current delivery validation'}, ensure_ascii=False))


def reserve(store, batch, ids, counter, *, enforce_language_share=True):
    """Resume planning in item order. Pre-check language balance before locking any new sample."""
    batch_id = batch['batch_id']
    # Calls for this batch are serialized. Count once on resume, not for every assignment.
    number = store.query('SELECT COUNT(*) AS n FROM output_delivery_sample WHERE batch_id=%s', (batch_id,))[0]['n']
    # Fast read-only pre-check of language balance across currently eligible candidates
    # before locking or inserting any new rows into output_delivery_sample.
    if enforce_language_share:
        lang_counts = Counter()
        if number:
            for existing_row in store.query(
                    'SELECT c.primary_language FROM output_delivery_sample s '
                    'JOIN data_candidate c USING(item_id) WHERE s.batch_id=%s', (batch_id,)):
                lang_counts[existing_row['primary_language']] += 1
        seen_texts = {r['text_id'] for r in store.query(
            'SELECT text_id FROM output_delivery_sample WHERE batch_id=%s', (batch_id,))}
        for row in store.iter_items(ids):
            if store.query('SELECT item_id FROM output_delivery_sample WHERE item_id=%s', (row['item_id'],)):
                continue
            if not store.query('SELECT * FROM data_selection WHERE item_id=%s', (row['item_id'],)):
                continue
            if row['text_id'] in seen_texts or store.query(
                    'SELECT item_id FROM output_delivery_sample WHERE text_id=%s', (row['text_id'],)):
                continue
            try:
                decision = require_resolved(store, row, True)
                if row['status'] != 'selected' or row['content_status'] != 'selected':
                    continue
                source = checked_source(store, row, decision, verify_original=True)
                validate_sample(formal_sample(row, source.text), formal=True)
            except (ValueError, OSError):
                continue
            seen_texts.add(row['text_id'])
            lang_counts[row['primary_language']] += 1
        if lang_counts:
            share = language_share_report(lang_counts)
            if not share['passed']:
                raise ValueError('Delivery batch exceeds single programming language 80% limit: '
                                 + _format_share_violations(share))
    for row in store.iter_items(ids):
        if store.query('SELECT item_id FROM output_delivery_sample WHERE item_id=%s', (row['item_id'],)):
            continue
        selection = store.query("SELECT * FROM data_selection WHERE item_id=%s", (row['item_id'],))
        if not selection:
            continue
        with store.group_lock(row['text_id']):
            # Verify immutable objects before taking SQL row locks.
            try:
                decision = require_resolved(store, row, True)
                if row['status'] != 'selected' or row['content_status'] != 'selected':
                    raise ValueError('Selection is no longer active')
                source = checked_source(store, row, decision, verify_original=True)
                validate_sample(formal_sample(row, source.text), formal=True)
            except (ValueError, OSError) as error:
                unassigned_failure(store, row['item_id'], 'eligibility', error)
                continue
            store.conn.begin()
            try:
                store.query('SELECT text_id FROM data_text WHERE text_id=%s FOR UPDATE', (row['text_id'],))
                store.query('SELECT item_id FROM data_candidate WHERE item_id=%s FOR UPDATE', (row['item_id'],))
                selected = store.query("SELECT * FROM data_selection WHERE item_id=%s FOR UPDATE", (row['item_id'],))
                if not selected or store.query('SELECT item_id FROM output_delivery_sample WHERE item_id=%s', (row['item_id'],)):
                    store.conn.commit()
                    continue
                fresh = store.items([row['item_id']])[0]
                try:
                    if fresh['text_id'] != row['text_id'] or selected[0]['text_id'] != row['text_id']:
                        raise ValueError('Object changed comparison bucket during reservation')
                    if binding(fresh) != source.binding or any(fresh[k] != row[k] for k in
                                                              ('dedup_state','content_status','status')):
                        raise ValueError('Source eligibility changed during reservation')
                    if open_pair(store, fresh['text_id']):
                        raise ValueError('New pair during reservation')
                    current = require_resolved(store, fresh, True)
                    if decision['review_id'] != current['review_id'] or selected[0]['review_id'] != current['review_id']:
                        raise ValueError('Selection no longer matches quality decision')
                except (ValueError, OSError) as error:
                    unassigned_failure(store, row['item_id'], 'locked_eligibility_or_metadata', error)
                    store.conn.commit()
                    continue
                if store.query('SELECT item_id FROM output_delivery_sample WHERE text_id=%s', (row['text_id'],)):
                    store.event(row['item_id'], 'delivery', 'already_represented', 'Same final full body already assigned')
                    store.conn.commit()
                    continue
                part_no, line_no = number // batch['rows_per_part'] + 1, number % batch['rows_per_part'] + 1
                store.execute('INSERT INTO output_delivery_part(batch_id,part_no) VALUES(%s,%s) '
                              'ON DUPLICATE KEY UPDATE part_no=VALUES(part_no)', (batch_id, part_no))
                store.execute('INSERT INTO output_delivery_sample(item_id,text_id,batch_id,review_id,part_no,line_no) VALUES(%s,%s,%s,%s,%s,%s)',
                              (row['item_id'], row['text_id'], batch_id, decision['review_id'], part_no, line_no))
                store.event(row['item_id'], 'delivery', 'assigned', f'Batch {batch_id}, part {part_no}, line {line_no}')
                store.conn.commit()
                number += 1
            except BaseException:
                store.conn.rollback()
                raise
    if not number:
        raise ValueError('No qualified unassigned objects in the limited list')
    store.execute("UPDATE output_delivery_batch SET status='writing' WHERE batch_id=%s AND status='planning'", (batch_id,))
    if batch_row(store, batch['name'])['status'] != 'writing':
        raise ValueError('Quality decision changed during assignment; correction required')


def scan(store, batch, counter, part_totals=None, *, extra=None, output_part=None):
    """Validate each physical JSONL row and count its tokens exactly once."""
    parts = store.query('SELECT * FROM output_delivery_part WHERE batch_id=%s ORDER BY part_no', (batch['batch_id'],))
    audit = sampling.Sampling.from_ledger(store, batch)
    directory = batch['directory']
    expected_names = {part_name(p['part_no']) for p in parts}
    names = store.objects.names(directory)
    if not parts or {n for n in names if n.endswith('.jsonl')} != expected_names:
        raise ValueError('Missing or extra delivery part')
    # An interrupted write may leave a temporary sibling of a registered part.
    partials = {n.removesuffix('.jsonl') + '.partial' for n in expected_names}
    if names - expected_names - partials - {'metadata.csv', 'README.md', '质检抽检报告.md'}:
        raise ValueError('Unexpected file in the delivery directory')
    stats = {'rows': 0, 'file_bytes': 0, 'total_tokens': 0, 'min_tokens': None,
             'exact_duplicate_excess': 0, 'scope': batch['scope']}
    if names & partials:
        stats['excluded_temporary_files'] = sorted(names & partials)
    stats['file_counts'] = {kind: Counter(dict.fromkeys(FILE_CATEGORIES, 0)) for kind in ('repo', 'pr')}
    dimensions = {k: Counter() for k in ('language', 'domain', 'source', 'project', 'line', 'type', 'is_truncated')}
    scanned = []
    for index, part in enumerate(parts, 1):
        if part['part_no'] != index:
            raise ValueError('Noncontiguous registered parts')
        if part_totals is None and part['status'] != 'complete':
            raise ValueError('Delivery part has not completed verification')
        key = directory + '/' + part_name(part['part_no'])
        planned = mappings(store, batch['batch_id'], part['part_no'])
        scanned.extend(planned)
        # A customer-format copy must pass current assembly rules. rebuild() also
        # verifies original length and digest, so read each original only once.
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
                # Python considers 1.0 == 1 == True. Preserve the registered JSON
                # scalar types without re-encoding the potentially large text.
                if (obj['id'] != expected['id'] or obj['text'] != expected['text']
                        or json.dumps(obj['meta'], sort_keys=True) != json.dumps(expected['meta'], sort_keys=True)):
                    raise ValueError(f'Wrong ID/body/meta at {path.name}:{line_no}')
                text = obj['text']
                actual = counter.count(text)
                if actual < 32000 or actual != row['token_count']:
                    raise ValueError('Final exported token count differs or is short')
                if copy is not None:
                    rebuild(store, row, text=text)
                    gate = reference.checks()
                    if gate and (issue := gate.post_reject(obj, min_tok=32000, min_bpt_density=gate.MIN_BPT_DENSITY)):
                        raise ValueError('Reference quality: ' + issue)
                # Each registered text_id and data_text.text_sha256 is unique across all batches.
                stats['file_counts'][row['kind']].update(row['_file_counts'])
                audit.bind(obj, row['item_id'])
                if extra is not None:
                    extra.bind(obj, row['item_id'])
                if copy is not None:
                    copy.write(line)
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
        if part['status'] == 'complete' and (part['row_count'], part['file_bytes'], part['total_tokens']) != (count, file_bytes, tokens):
            raise ValueError('Completed part totals changed')
        if part_totals is not None:
            part_totals.append((part['part_no'], count, file_bytes, tokens))
        stats['rows'] += count
        stats['file_bytes'] += file_bytes
        stats['total_tokens'] += tokens
    # Tokenization may run for minutes. Recheck assignments, holds and open pairs
    # in bulk before accepting a scan, without reading any body a second time.
    current = mappings(store, batch['batch_id'])
    if current != scanned or any((m['part_no'], m['line_no']) != (
            n // batch['rows_per_part'] + 1, n % batch['rows_per_part'] + 1)
            for n, m in enumerate(current)):
        raise ValueError('Delivery positions changed during scan')
    for _ in qualified_sources(store, current):
        pass
    stats['mean_tokens'] = stats['total_tokens'] / stats['rows']
    stats['parts'] = len(parts)
    stats['exact_duplicate_rate'] = 0
    stats['language_share'] = language_share_report(dimensions['language'])
    stats['sampling'] = audit.summary()
    if audit.errors:
        raise ValueError('Recorded sampling evidence could not be verified')
    if extra is not None:
        result = extra.summary()
        if part_totals is not None:
            if audit.accepted and extra.accepted != audit.accepted:
                raise ValueError('Resuming a batch requires the original sampling records')
            if not audit.accepted:
                extra.save(store)
                stats['sampling'] = result
        else:
            stats['supplemental_sampling'] = result
        stats['sampling_errors'] = extra.errors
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
                     'Review evidence retained in MySQL; simulation is not real acceptance'])
    writer.writerow(['duplicate', stats['scope'], 'method', method[0], '',
                     'Exact excess / decoded rows. Near-duplicate findings are reviewed separately'])
    return stream.getvalue()


def quality_report(store, batch, stats, method=DIGEST_CHECK):
    lines = ['# 分片内部质检记录\n', f'批次 {batch["batch_id"]}，范围 {batch["scope"]}。\n',
             f'逐行实读 {stats["rows"]} 条，{stats["parts"]} 片，{stats["total_tokens"]} Token。\n',
             '内部文件核验与独立质审记录分开。尚未提交客户或开展验收。\n',
             '合成模拟不能计入真实入选、交付或人工抽检量。逐条列出审核方式和记录号。\n',
             method[1] + '\n',
             f'抽样总体 {stats["rows"]} 条。第三方 SDK 许可及跨线局部重合需另行专项核实。\n',
             sampling.report(stats['sampling']), '\n## 逐件记录\n',
             '| 编号 | 分片 | 行号 | 质审记录 |\n| --- | --- | --- | --- |\n']
    # Only compact metadata is accumulated; exported bodies are never retained in the report.
    quality = Counter()
    rows = store.query(
            'SELECT d.part_no,d.line_no,d.review_id,LOWER(HEX(t.text_sha256)) AS sample_id,r.check_name '
            'FROM output_delivery_sample d JOIN data_text t USING(text_id) '
            'JOIN data_review r ON r.review_id=d.review_id AND r.item_id=d.item_id AND r.text_id=d.text_id '
            "AND r.result='passed' "
            'WHERE d.batch_id=%s ORDER BY d.part_no,d.line_no', (batch['batch_id'],))
    if len(rows) != stats['rows']:
        raise ValueError('Quality records do not cover all verified rows')
    for index, row in enumerate(rows):
        part, line = divmod(index, batch['rows_per_part'])
        if (row['check_name'] not in ('machine_quality', 'independent_quality')
                or (row['part_no'], row['line_no']) != (part + 1, line + 1)):
            raise ValueError('Invalid quality record or position')
        quality[row['check_name']] += 1
        lines.append(f'| {row["sample_id"]} | {part_name(row["part_no"])} | {row["line_no"]} | {row["review_id"]} ({row["check_name"]}) |\n')
    stats['quality'] = {k: quality[k] for k in ('machine_quality', 'independent_quality')}
    lines.insert(3, f'入选依据分为机器质审 {quality["machine_quality"]} 条和独立质审 {quality["independent_quality"]} 条。\n')
    return ''.join(lines)


QUALITY_BASIS = '对象来自限定清单，逐件对应有效入选明细。机器质审与独立质审分列，详见质检抽检报告。'
QUALITY_SCOPE = '机器质审不计入独立质审或人工抽检。'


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
    readme = read('README.md')
    expected = readme_text(batch, stats, method)
    # Existing published packages are immutable. Recognize only the complete
    # published statements and surface the discrepancy in the readback result.
    if batch['status'] == 'internal_verified' and readme == expected.replace(
            QUALITY_BASIS, '对象来自限定清单，必须有独立质审通过依据与有效入选明细。合成测试只在独立测试库模拟。').replace(
            QUALITY_SCOPE, '独立质审承担来源、隐私、禁收、深度及近重复判断并留据。'):
        stats['readme_notice'] = '历史 README 中的独立质审要求不能作为人审凭据，实际入选依据见 quality 分类统计。'
        report = report.replace('原件字节数及 SHA-256、许可摘要', '原件登记、许可摘要')
    elif readme != expected:
        raise ValueError('README differs from the verified batch')
    if read('质检抽检报告.md') != report:
        raise ValueError('Report differs from assigned objects, positions or reviews')


def verify_delivery(store, name, counter, check_documents=True, *, sampling_records=None, output_part=None):
    batch = batch_row(store, name)
    if batch['status'] == 'correction_required':
        raise ValueError('Batch has an outstanding quality correction')
    if batch['status'] != 'internal_verified':
        raise ValueError('Batch has not completed export')
    if (batch['directory'] != 'delivery/' + checked(name)
            or batch['scope'] != ('simulation' if store.simulation else 'real')):
        raise ValueError('Batch directory or scope differs from the requested environment')
    extra = sampling.Sampling.read(batch, sampling_records) if sampling_records else None
    stats, dimensions = scan(store, batch, counter, extra=extra, output_part=output_part)
    if check_documents:
        verify_documents(store, batch, stats, dimensions)
    if batch_row(store, name)['status'] != 'internal_verified':
        raise ValueError('Quality decision changed during verification')
    return stats


def export_delivery(store, name, ids, directory, rows_per_part, counter, after_part=None, *,
                    sampling_records=None, enforce_language_share=True):
    ids = sorted(set(ids))
    if '/' in name:
        raise ValueError('Batch name cannot contain a path')
    directory_key = 'delivery/' + checked(name)
    directory = Path(directory).resolve() if directory else store.work / directory_key
    if directory != store.work / directory_key:
        raise ValueError('Use the fixed batch directory below delivery/')
    if not name or len(name.encode()) > 128 or not ids or rows_per_part < 1:
        raise ValueError('Batch requires stable name, nonempty limited IDs and positive rows per part')
    if not directory.is_relative_to(store.work) or directory == store.work:
        raise ValueError('Batch directory must be below the configured work root')
    existing = store.query('SELECT name FROM output_delivery_batch WHERE name=%s', (name.encode(),))
    if not existing:
        if store.objects.names(directory_key):
            raise ValueError('New delivery requires an empty directory separate from earlier previews')
        # Validate the full request before reserving even the first item.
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
            or json.loads(batch['requested_ids']) != ids):
        raise ValueError('Resume requires the same limited list, directory and part size')
    lock = f'dc:batch:{store.database}:{batch["batch_id"]}'
    if store.query('SELECT GET_LOCK(%s,30) AS acquired', (lock,))[0]['acquired'] != 1:
        raise ValueError('Same batch is already being exported')
    try:
        batch = batch_row(store, name)
        if batch['status'] == 'correction_required':
            raise ValueError('Assigned quality decision changed; correction required')
        if batch['status'] == 'internal_verified':
            return verify_delivery(store, name, counter, sampling_records=sampling_records)
        extra = sampling.Sampling.read(batch, sampling_records) if sampling_records else None
        if batch['status'] == 'planning':
            reserve(store, batch, ids, counter, enforce_language_share=enforce_language_share)
        parts = store.query('SELECT * FROM output_delivery_part WHERE batch_id=%s ORDER BY part_no', (batch['batch_id'],))
        for part in parts:
            key = directory_key + '/' + part_name(part['part_no'])
            if not store.objects.exists(key):
                if part['status'] == 'complete':
                    raise ValueError('Published delivery part missing')
                store.work.mkdir(parents=True, exist_ok=True)
                with tempfile.NamedTemporaryFile(dir=store.work, mode='w', encoding='utf-8', newline='\n') as stream:
                    planned = mappings(store, batch['batch_id'], part['part_no'])
                    for _, obj in qualified_rows(store, planned):
                        stream.write(json.dumps(validate_sample(obj, formal=True, check_privacy=False), ensure_ascii=False, separators=(',', ':')) + '\n')
                    stream.flush()
                    os.fsync(stream.fileno())
                    store.objects.publish_file(key, Path(stream.name))
            # Mark complete only after all actual rows and identity/counts are checked below.
            if after_part:
                after_part(part['part_no'])
        part_totals = []
        stats, dimensions = scan(store, batch, counter, part_totals, extra=extra)
        if enforce_language_share and not stats['language_share']['passed']:
            raise ValueError('Delivery batch exceeds single programming language 80% limit after scan: '
                             + _format_share_violations(stats['language_share']))
        documents(store, batch, stats, dimensions)
        # scan() has already re-read the actual JSONL and committed bodies.
        # Recheck generated companion files without cleaning the whole batch again.
        # Independent delivery-verify still performs a fresh complete scan.
        verify_documents(store, batch, stats, dimensions)
        for part_no, count, file_bytes, total in part_totals:
            store.execute("UPDATE output_delivery_part SET status='complete',row_count=%s,file_bytes=%s,total_tokens=%s "
                          'WHERE batch_id=%s AND part_no=%s',
                          (count, file_bytes, total, batch['batch_id'], part_no))
        store.execute("UPDATE output_delivery_batch SET status='internal_verified',reason=NULL "
                      "WHERE batch_id=%s AND status='writing'", (batch['batch_id'],))
        if batch_row(store, name)['status'] != 'internal_verified':
            raise ValueError('Quality decision changed during export; correction required')
        return stats
    except BaseException as exc:
        store.execute("UPDATE output_delivery_batch SET reason=%s WHERE batch_id=%s AND status<>'correction_required'", (type(exc).__name__ + ': ' + str(exc)[:500], batch['batch_id']))
        assigned = mappings(store, batch['batch_id'])
        if assigned:
            store.event(assigned[0]['item_id'], 'delivery_batch', 'interrupted_or_failed',
                        f'Batch {batch["batch_id"]}: {type(exc).__name__}: {str(exc)[:500]}')
        raise
    finally:
        store.query('SELECT RELEASE_LOCK(%s)', (lock,))
