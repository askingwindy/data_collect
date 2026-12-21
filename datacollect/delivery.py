"""Streaming, registered internal delivery batches. No external submission command."""
import csv
import io
import json
import os
import tempfile
from collections import Counter
from pathlib import Path

from .objects import checked
from . import sampling
from .sample import FILE_CATEGORIES, decode, file_counts, sample, validate_sample
from .pair_review import open_pair
from .selection import binding, check_eligibility, latest_quality, require_resolved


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


def formal_sample(row, *, previous=None):
    # Eligibility has already compared the actual saved body with its original.
    obj = sample(row, row['_verified_text'])
    obj['meta']['cleaning_status'] = dict(
        deduplicated=row['_quality_verified'] and row['status'] == 'selected',
        denoised=row['_quality_verified'],
        format_normalized=True)
    return validate_sample(obj, formal=True, check_privacy=previous != obj)


def current_qualified(store, mapping):
    row = store.items([mapping['item_id']])[0]
    replay = check_eligibility(store, row)
    row['_verified_text'] = replay.text
    row['_file_counts'] = file_counts(replay.note)
    decision = latest_quality(store, row['item_id'])
    original_review = store.query("SELECT result FROM data_review WHERE review_id=%s AND item_id=%s "
                                  "AND check_name IN ('independent_quality','machine_quality')", (mapping['review_id'], row['item_id']))
    selected = store.query('SELECT * FROM data_selection WHERE item_id=%s', (row['item_id'],))
    if (not decision or decision['result'] != 'passed' or not original_review
            or original_review[0]['result'] != 'passed' or not selected or selected[0]['text_id'] != mapping['text_id']
            or mapping['text_id'] != row['text_id'] or selected[0]['review_id'] != decision['review_id']):
        raise ValueError(f'Quality/selection changed for assigned object {row["item_id"]}; correction required')
    row['_quality_verified'] = True
    return row


def unassigned_failure(store, item_id, stage, error):
    # Exception messages can contain source text or private paths. Keep only the
    # observed validation stage and exception class, while retaining old reviews.
    store.event(item_id, 'delivery_validation', 'failed',
                json.dumps({'stage': stage, 'error': type(error).__name__,
                            'reason': 'Unassigned object failed current delivery validation'}, ensure_ascii=False))


def reserve(store, batch, ids, counter):
    """Resume planning in item order. Each assignment commits with a unique item and position."""
    batch_id = batch['batch_id']
    # Calls for this batch are serialized. Count once on resume, not for every assignment.
    number = store.query('SELECT COUNT(*) AS n FROM output_delivery_sample WHERE batch_id=%s', (batch_id,))[0]['n']
    for row in store.iter_items(ids):
        if store.query('SELECT item_id FROM output_delivery_sample WHERE item_id=%s', (row['item_id'],)):
            continue
        selection = store.query("SELECT * FROM data_selection WHERE item_id=%s", (row['item_id'],))
        if not selection:
            continue
        try:
            replay = check_eligibility(store, row)
            if counter.count(replay.text) != row['token_count']:
                raise ValueError('Stored token count changed before reservation')
            row['_verified_text'] = replay.text
        except (ValueError, OSError) as error:
            unassigned_failure(store, row['item_id'], 'eligibility', error)
            continue
        row['_quality_verified'] = True
        try:
            validated = formal_sample(row)
        except (ValueError, OSError) as error:
            store.event(row['item_id'], 'metadata', 'hold',
                        'Delivery metadata/privacy validation failed; explicit review required')
            unassigned_failure(store, row['item_id'], 'metadata_or_final_body', error)
            continue
        with store.group_lock(row['text_id']):
            # Re-read immutable objects before taking any row lock, including on OSS.
            try:
                check_eligibility(store, row, replay=replay)
            except (ValueError, OSError) as error:
                unassigned_failure(store, row['item_id'], 'locked_eligibility_or_metadata', error)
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
                    if binding(fresh) != replay.binding or any(fresh[k] != row[k] for k in
                                                              ('dedup_state','content_status','status')):
                        raise ValueError('Source eligibility changed during reservation')
                    if open_pair(store, fresh['text_id']):
                        raise ValueError('New pair during reservation')
                    require_resolved(store, fresh, replay.note, True)
                    fresh['_verified_text'] = replay.text
                    fresh['_quality_verified'] = True
                    formal_sample(fresh, previous=validated)
                except (ValueError, OSError) as error:
                    unassigned_failure(store, row['item_id'], 'locked_eligibility_or_metadata', error)
                    store.conn.commit()
                    continue
                decision = latest_quality(store, row['item_id'])
                if not decision or decision['result'] != 'passed' or decision['review_id'] != selected[0]['review_id']:
                    raise ValueError('Selection no longer matches independent quality decision')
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


def assigned_body(store, record):
    batch = store.query('SELECT directory,status FROM output_delivery_batch WHERE batch_id=%s', (record['batch_id'],))[0]
    key = batch['directory'] + '/' + part_name(record['part_no'])
    if not store.objects.exists(key):
        raise ValueError('Historical delivery part is missing')
    with store.objects.local(key) as path, path.open(encoding='utf-8') as stream:
        for n, line in enumerate(stream, 1):
            if n == record['line_no']:
                return decode(line)['text']
    raise ValueError('Historical assigned row is missing')


def scan(store, batch, counter, part_totals=None, *, extra=None):
    """Read one object at a time; candidate groups use DB indexes, not a body cache."""
    parts = store.query('SELECT * FROM output_delivery_part WHERE batch_id=%s ORDER BY part_no', (batch['batch_id'],))
    audit = sampling.Sampling.from_ledger(store, batch)
    directory = batch['directory']
    expected_names = {part_name(p['part_no']) for p in parts}
    if not parts or {n for n in store.objects.names(directory) if n.endswith('.jsonl')} != expected_names:
        raise ValueError('Missing or extra delivery part')
    stats = {'rows': 0, 'file_bytes': 0, 'total_tokens': 0, 'min_tokens': None,
             'exact_duplicate_excess': 0, 'scope': batch['scope']}
    stats['file_counts'] = {kind: Counter(dict.fromkeys(FILE_CATEGORIES, 0)) for kind in ('repo', 'pr')}
    dimensions = {k: Counter() for k in ('language', 'domain', 'source', 'project', 'line', 'type', 'is_truncated')}
    for part in parts:
        key = directory + '/' + part_name(part['part_no'])
        planned = mappings(store, batch['batch_id'], part['part_no'])
        count, tokens = 0, 0
        with store.objects.local(key) as path, path.open(encoding='utf-8', newline='') as stream:
            file_bytes = path.stat().st_size
            for line_no, line in enumerate(stream, 1):
                if line_no > len(planned):
                    raise ValueError(f'Extra row in {path.name}:{line_no}')
                mapping = planned[line_no - 1]
                if mapping['line_no'] != line_no:
                    raise ValueError('Noncontiguous registered line numbers')
                row = current_qualified(store, mapping)
                obj = decode(line)
                expected = formal_sample(row)
                # Equality alone equates bool/int and int/float. Keep field
                # type checks on the actual JSON without scanning its text twice.
                validate_sample(obj, formal=True, check_privacy=False)
                if obj != expected:
                    raise ValueError(f'Wrong ID/body/meta at {path.name}:{line_no}')
                text = obj['text']
                actual = counter.count(text)
                if actual < 32000 or actual != row['token_count']:
                    raise ValueError('Final exported token count differs or is short')
                candidates = store.query('SELECT d.* FROM output_delivery_sample d JOIN data_text t USING(text_id) '
                                         'WHERE t.text_bytes=%s AND t.line_breaks=%s AND d.item_id<>%s',
                                         (len(text.encode()), text.count('\n'), row['item_id']))
                if any(assigned_body(store, other) == text for other in candidates):
                    raise ValueError('Same full body repeated across parts or batches')
                stats['file_counts'][row['kind']].update(row['_file_counts'])
                audit.bind(obj, row['item_id'])
                if extra is not None:
                    extra.bind(obj, row['item_id'])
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
    stats['mean_tokens'] = stats['total_tokens'] / stats['rows']
    stats['parts'] = len(parts)
    stats['exact_duplicate_rate'] = 0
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


def metadata(stats, dimensions):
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
    for kind, counts in stats['file_counts'].items():
        for category, count in counts.items():
            writer.writerow(['file_category', category, kind, count, 'file_occurrences',
                             'Verified JSONL only. Repo files and PR post-files. Excludes diffs and omitted files.'])
    writer.writerow(['privacy', stats['scope'], 'strategy', 'per-sample aliases and decoded text and nested metadata privacy checks', '',
                     'Review evidence retained in MySQL; simulation is not real acceptance'])
    writer.writerow(['duplicate', stats['scope'], 'method', 'whole final body directly compared across assigned batches', '',
                     'Exact excess / decoded rows. Near-duplicate findings are reviewed separately'])
    return stream.getvalue()


def quality_report(store, batch, stats):
    lines = ['# 分片内部质检记录\n', f'批次 {batch["batch_id"]}，范围 {batch["scope"]}。\n',
             f'逐行实读 {stats["rows"]} 条，{stats["parts"]} 片，{stats["total_tokens"]} Token。\n',
             '内部文件核验与独立质审记录分开。尚未提交客户或开展验收。\n',
             '合成模拟不能计入真实入选、交付或人工抽检量。逐条列出审核方式和记录号。\n',
             '全检含原件和许可摘要、整条重建、元数据及顺序、隐私信号、Token、正文 SHA-256 和精确重复。\n',
             f'抽样总体 {stats["rows"]} 条。第三方 SDK 许可及跨线局部重合需另行专项核实。\n',
             sampling.report(stats['sampling']), '\n## 逐件记录\n',
             '| 编号 | 分片 | 行号 | 质审记录 |\n| --- | --- | --- | --- |\n']
    # Only compact metadata is accumulated; exported bodies are never retained in the report.
    quality = Counter()
    for row in store.query(
            'SELECT d.part_no,d.line_no,d.review_id,LOWER(HEX(t.text_sha256)) AS sample_id,r.check_name '
            'FROM output_delivery_sample d JOIN data_text t USING(text_id) JOIN data_review r USING(review_id) '
            'WHERE d.batch_id=%s ORDER BY d.part_no,d.line_no', (batch['batch_id'],)):
        quality[row['check_name']] += 1
        lines.append(f'| {row["sample_id"]} | {part_name(row["part_no"])} | {row["line_no"]} | {row["review_id"]} ({row["check_name"]}) |\n')
    lines.insert(3, f'入选依据分为机器质审 {quality["machine_quality"]} 条和独立质审 {quality["independent_quality"]} 条。\n')
    return ''.join(lines)


def readme_text(batch, stats):
    return f'''# 已登记分片的内部核验包

批次 {batch['batch_id']}，范围 {batch['scope']}。仅内部核验，不表示已提交客户或采购验收。
对象来自限定清单，必须有独立质审通过依据与有效入选明细。合成测试只在独立测试库模拟。
本数据用于长上下文代码理解。每条对应一个固定提交的 GitHub 仓库或一个已合并 PR。文件不单独计件。
仓库列目录及逐文件全文，PR 按变更过程列讨论、逐提交补丁与评审和变更后文件。保留路径、围栏与导航标题。
清洗包含噪声和生成物过滤、条内一致代称匿名化及换行规范化，不补写原文。
字段为 id/text/meta。id 是解码后完整 text 的 UTF-8 字节 SHA-256 小写十六进制。
meta 按顺序记录 source 来源、domain 领域、primary_language 主语言、token_count 最终 Token、type 类型、
public_date 最早可核文件首次提交日或 PR 创建日、url 原页、author 署名、vuln_related 漏洞标记（未知为 null）、
is_truncated 有无省略项、cleaning_status 清洗状态和 assembly 组装方法、来源顺序及省略情况。PR 合并日单列。
Token 对完整最终正文以 Qwen2.5 tokenizer 编码，不加特殊符号、不截断、不填充，至少 32,000。
全文直接比较去重，字节数与换行数仅找候选。独立质审承担来源、隐私、禁收、深度及近重复判断并留据。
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

    if list(csv.reader(io.StringIO(read('metadata.csv')))) != list(csv.reader(io.StringIO(metadata(stats, dimensions)))):
        raise ValueError('Metadata differs from actual registered parts')
    if read('质检抽检报告.md') != quality_report(store, batch, stats):
        raise ValueError('Report differs from assigned objects, positions or reviews')
    if read('README.md') != readme_text(batch, stats):
        raise ValueError('README differs from the verified batch')


def verify_delivery(store, name, counter, check_documents=True, *, sampling_records=None):
    batch = batch_row(store, name)
    if batch['status'] == 'correction_required':
        raise ValueError('Batch has an outstanding quality correction')
    extra = sampling.Sampling.read(batch, sampling_records) if sampling_records else None
    stats, dimensions = scan(store, batch, counter, extra=extra)
    if check_documents:
        verify_documents(store, batch, stats, dimensions)
    return stats


def export_delivery(store, name, ids, directory, rows_per_part, counter, after_part=None, *, sampling_records=None):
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
            reserve(store, batch, ids, counter)
        parts = store.query('SELECT * FROM output_delivery_part WHERE batch_id=%s ORDER BY part_no', (batch['batch_id'],))
        for part in parts:
            key = directory_key + '/' + part_name(part['part_no'])
            if not store.objects.exists(key):
                if part['status'] == 'complete':
                    raise ValueError('Published delivery part missing')
                store.work.mkdir(parents=True, exist_ok=True)
                with tempfile.NamedTemporaryFile(dir=store.work, mode='w', encoding='utf-8', newline='\n') as stream:
                    for mapping in mappings(store, batch['batch_id'], part['part_no']):
                        row = current_qualified(store, mapping)
                        stream.write(json.dumps(formal_sample(row), ensure_ascii=False, separators=(',', ':')) + '\n')
                    stream.flush()
                    os.fsync(stream.fileno())
                    store.objects.publish_file(key, Path(stream.name))
            # Mark complete only after all actual rows and identity/counts are checked below.
            if after_part:
                after_part(part['part_no'])
        part_totals = []
        stats, dimensions = scan(store, batch, counter, part_totals, extra=extra)
        documents(store, batch, stats, dimensions)
        # scan() has already re-read the actual JSONL and original bodies.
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
