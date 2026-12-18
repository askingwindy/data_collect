"""Streaming, registered internal delivery batches. No external submission command."""
import csv
import io
import json
import os
from collections import Counter
from pathlib import Path

from .pipeline import write_once
from .preview import sample, validate_sample
from .selection import check_eligibility, eligible, latest_quality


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
    row['_verified_text'] = eligible(store, row)
    decision = latest_quality(store, row['item_id'])
    original_review = store.query("SELECT result FROM data_review WHERE review_id=%s AND item_id=%s "
                                  "AND check_name='independent_quality'", (mapping['review_id'], row['item_id']))
    selected = store.query('SELECT * FROM data_selection WHERE item_id=%s', (row['item_id'],))
    if (not decision or decision['result'] != 'passed' or not original_review
            or original_review[0]['result'] != 'passed' or not selected or selected[0]['status'] != 'selected'):
        raise ValueError(f'Quality/selection changed for assigned object {row["item_id"]}; correction required')
    row['_quality_verified'] = True
    return row


def unassigned_failure(store, item_id, stage, error):
    # Exception messages can contain source text or private paths. Keep only the
    # observed validation stage and exception class, while retaining old reviews.
    store.event(item_id, 'delivery_validation', 'failed',
                json.dumps({'stage': stage, 'error': type(error).__name__,
                            'reason': 'Unassigned object failed current delivery validation'}, ensure_ascii=False))


def reserve(store, batch, ids):
    """Resume planning in item order. Each assignment commits with a unique item and position."""
    batch_id = batch['batch_id']
    # Calls for this batch are serialized. Count once on resume, not for every assignment.
    number = store.query('SELECT COUNT(*) AS n FROM output_delivery_sample WHERE batch_id=%s', (batch_id,))[0]['n']
    for row in store.iter_items(ids):
        if store.query('SELECT item_id FROM output_delivery_sample WHERE item_id=%s', (row['item_id'],)):
            continue
        if (row['sample_group'] == 'test') != (batch['scope'] == 'simulation'):
            continue
        selection = store.query("SELECT * FROM data_selection WHERE item_id=%s AND status='selected'", (row['item_id'],))
        if not selection:
            continue
        try:
            replay = check_eligibility(store, row)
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
        group = (row['text_bytes'], row['line_breaks'], row['sample_group'])
        with store.group_lock(*group):
            store.conn.begin()
            try:
                store.query('SELECT item_id FROM data_candidate WHERE item_id=%s FOR UPDATE', (row['item_id'],))
                selected = store.query("SELECT * FROM data_selection WHERE item_id=%s AND status='selected' FOR UPDATE", (row['item_id'],))
                if not selected or store.query('SELECT item_id FROM output_delivery_sample WHERE item_id=%s', (row['item_id'],)):
                    store.conn.commit()
                    continue
                fresh = store.items([row['item_id']])[0]
                try:
                    if (fresh['text_bytes'], fresh['line_breaks'], fresh['sample_group']) != group:
                        raise ValueError('Object changed comparison bucket during reservation')
                    fresh['_verified_text'] = check_eligibility(store, fresh, replay=replay).text
                    fresh['_quality_verified'] = True
                    formal_sample(fresh, previous=validated)
                except (ValueError, OSError) as error:
                    unassigned_failure(store, row['item_id'], 'locked_eligibility_or_metadata', error)
                    store.conn.commit()
                    continue
                decision = latest_quality(store, row['item_id'])
                if not decision or decision['result'] != 'passed' or decision['review_id'] != selected[0]['review_id']:
                    raise ValueError('Selection no longer matches independent quality decision')
                text = fresh['_verified_text'].encode('utf-8')
                others = store.query('SELECT d.*,i.text_location FROM output_delivery_sample d JOIN data_candidate i USING(item_id) '
                                     'JOIN output_delivery_batch b USING(batch_id) '
                                     "WHERE i.text_bytes=%s AND i.line_breaks=%s AND b.scope=%s AND "
                                     "(i.sample_group='test')=%s",
                                     (row['text_bytes'], row['line_breaks'], batch['scope'], row['sample_group']=='test'))
                if any(assigned_body(store, r) == text.decode('utf-8') for r in others):
                    store.event(row['item_id'], 'delivery', 'already_represented', 'Same final full body already assigned')
                    store.conn.commit()
                    continue
                part_no, line_no = number // batch['rows_per_part'] + 1, number % batch['rows_per_part'] + 1
                store.execute('INSERT INTO output_delivery_part(batch_id,part_no) VALUES(%s,%s) '
                              'ON DUPLICATE KEY UPDATE part_no=VALUES(part_no)', (batch_id, part_no))
                store.execute('INSERT INTO output_delivery_sample(item_id,batch_id,review_id,part_no,line_no) VALUES(%s,%s,%s,%s,%s)',
                              (row['item_id'], batch_id, decision['review_id'], part_no, line_no))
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
    path = Path(batch['directory']) / 'data' / part_name(record['part_no'])
    if path.exists():
        with path.open(encoding='utf-8') as stream:
            for n, line in enumerate(stream, 1):
                if n == record['line_no']:
                    return json.loads(line)['text']
        raise ValueError('Historical assigned row is missing')
    if batch['status'] not in ('planning', 'writing'):
        raise ValueError('Historical delivery part is missing')
    return Path(record['text_location']).read_bytes().decode('utf-8')


def scan(store, batch, counter, part_totals=None):
    """Read one object at a time; candidate groups use DB indexes, not a body cache."""
    parts = store.query('SELECT * FROM output_delivery_part WHERE batch_id=%s ORDER BY part_no', (batch['batch_id'],))
    directory = Path(batch['directory'])
    expected_names = {part_name(p['part_no']) for p in parts}
    if not parts or {p.name for p in (directory / 'data').glob('*.jsonl')} != expected_names:
        raise ValueError('Missing or extra delivery part')
    stats = {'rows': 0, 'file_bytes': 0, 'total_tokens': 0, 'min_tokens': None,
             'exact_duplicate_excess': 0, 'scope': batch['scope']}
    dimensions = {k: Counter() for k in ('language', 'domain', 'source', 'project')}
    for part in parts:
        path = directory / 'data' / part_name(part['part_no'])
        planned = mappings(store, batch['batch_id'], part['part_no'])
        count, tokens = 0, 0
        with path.open(encoding='utf-8', newline='') as stream:
            for line_no, line in enumerate(stream, 1):
                if line_no > len(planned):
                    raise ValueError(f'Extra row in {path.name}:{line_no}')
                mapping = planned[line_no - 1]
                if mapping['line_no'] != line_no:
                    raise ValueError('Noncontiguous registered line numbers')
                row = current_qualified(store, mapping)
                if (row['sample_group'] == 'test') != (batch['scope'] == 'simulation'):
                    raise ValueError('Assigned object differs from batch scope')
                obj = json.loads(line)
                expected = formal_sample(row)
                # Equality alone equates bool/int and int/float. Keep field
                # type checks on the actual JSON without scanning its text twice.
                validate_sample(obj, formal=True, check_privacy=False)
                if obj != expected:
                    raise ValueError(f'Wrong ID/body/meta at {path.name}:{line_no}')
                text = obj['text']
                actual = counter.count(text)
                if actual < 32768 or actual != row['token_count']:
                    raise ValueError('Final exported token count differs or is short')
                candidates = store.query('SELECT d.*,i.text_location FROM output_delivery_sample d JOIN data_candidate i USING(item_id) '
                                         'JOIN output_delivery_batch b USING(batch_id) '
                                         "WHERE i.text_bytes=%s AND i.line_breaks=%s AND d.item_id<>%s "
                                         "AND b.scope=%s AND (i.sample_group='test')=%s",
                                         (len(text.encode('utf-8')), text.count('\n'), row['item_id'],
                                          batch['scope'], row['sample_group']=='test'))
                if any(assigned_body(store, other) == text for other in candidates):
                    raise ValueError('Same full body repeated across parts or batches')
                count += 1
                tokens += actual
                stats['min_tokens'] = actual if stats['min_tokens'] is None else min(stats['min_tokens'], actual)
                for dimension, value in [('language', row['primary_language']), ('domain', row['domain']),
                                         ('source', row['channel']), ('project', row['project'])]:
                    dimensions[dimension][value] += 1
        if count != len(planned) or not count:
            raise ValueError(f'Missing/empty registered rows in {path.name}')
        if part['status'] == 'complete' and (part['row_count'], part['file_bytes'], part['total_tokens']) != (count, path.stat().st_size, tokens):
            raise ValueError('Completed part totals changed')
        if part_totals is not None:
            part_totals.append((part['part_no'], count, path.stat().st_size, tokens))
        stats['rows'] += count
        stats['file_bytes'] += path.stat().st_size
        stats['total_tokens'] += tokens
    stats['mean_tokens'] = stats['total_tokens'] / stats['rows']
    stats['parts'] = len(parts)
    stats['exact_duplicate_rate'] = 0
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
    writer.writerow(['privacy', stats['scope'], 'strategy', 'independent quality review and decoded-value email check', '',
                     'Review evidence retained in MySQL; simulation is not real acceptance'])
    writer.writerow(['duplicate', stats['scope'], 'method', 'whole final body directly compared across assigned batches', '',
                     'Near duplicate determination belongs to the independent quality decision'])
    return stream.getvalue()


def quality_report(store, batch, stats):
    lines = ['# 分片内部质检记录\n', f'批次 {batch["batch_id"]}，范围 {batch["scope"]}。\n',
             f'逐行实读 {stats["rows"]} 条，{stats["parts"]} 片，{stats["total_tokens"]} Token。\n',
             '内部文件核验与独立质审记录分开。尚未提交客户或开展验收。\n',
             '合成模拟不能计入真实入选、交付或人工抽检量。独立质审依据见每条 review_id。\n',
             '| 编号 | 分片 | 行号 | 质审记录 |\n| --- | --- | --- | --- |\n']
    # Only compact metadata is accumulated; exported bodies are never retained in the report.
    for row in mappings(store, batch['batch_id']):
        lines.append(f'| dc-{row["item_id"]:012d} | data/{part_name(row["part_no"])} | {row["line_no"]} | {row["review_id"]} |\n')
    return ''.join(lines)


def documents(store, batch, stats, dimensions):
    directory = Path(batch['directory'])
    write_once(directory / 'metadata.csv', metadata(stats, dimensions).encode('utf-8'))
    write_once(directory / 'readback.json', (json.dumps(stats, ensure_ascii=False, indent=2) + '\n').encode('utf-8'))
    write_once(directory / '质检抽检报告.md', quality_report(store, batch, stats).encode('utf-8'))
    readme = f'''# 已登记分片的内部核验包

批次 {batch['batch_id']}，范围 {batch['scope']}。仅内部核验，不表示已提交客户或采购验收。
对象来自限定清单，必须有独立质审通过依据与有效入选明细。合成测试只在独立测试库模拟。
每条保持原生单文件边界，不拼接、不截取、不执行原件。加工为清洗、匿名化、换行规范化和标注，没有生成补写。
字段为 id/text/meta，顺序号沿用原件。meta 记录来源、领域、语言、最终 Token、类型与清洗状态，未知可选项为 null。
Token 对完整最终正文以 Qwen2.5 tokenizer 编码，不加特殊符号、不截断、不填充，至少32768。
全文直接比较去重，字节数与换行数仅找候选。独立质审承担来源、隐私、禁收、深度及近重复判断并留据。
data/ 下分片按对象编号排列，每个物理行 json.loads(line) 得到一个完整对象。
metadata.csv、质检抽检报告.md、readback.json 均依据实际分片回读。file_bytes 只统计JSONL，配套件磁盘字节未计入。
原件与许可位置留在内部数据库，不把原件和排错日志放进本包。多样性与总规模仍需另行验收。
同批恢复重写未完成临时片，已完成文件不可覆盖。每个对象只可分配一个批次、分片与行号。
复验命令为 `.venv/bin/python -m datacollect delivery-verify --batch {batch['name']}`。
'''
    write_once(directory / 'README.md', readme.encode('utf-8'))


def verify_documents(store, batch, stats, dimensions):
    """Validate companion files against the completed on-disk data scan."""
    directory = Path(batch['directory'])
    if stats != json.loads((directory / 'readback.json').read_text(encoding='utf-8')):
        raise ValueError('Readback totals changed')
    with (directory / 'metadata.csv').open(encoding='utf-8', newline='') as stream:
        if list(csv.reader(stream)) != list(csv.reader(io.StringIO(metadata(stats, dimensions)))):
            raise ValueError('Metadata differs from actual registered parts')
    report_path = directory / '质检抽检报告.md'
    if not report_path.exists():
        readme = (directory / 'README.md').read_text(encoding='utf-8')
        if 'metadata.csv、质检报告.md、readback.json' not in readme:
            raise ValueError('Missing registered quality report')
        report_path = directory / '质检报告.md'
    report = report_path.read_text(encoding='utf-8')
    if report != quality_report(store, batch, stats):
        raise ValueError('Report differs from assigned objects, positions or reviews')
    if not (directory / 'README.md').read_text(encoding='utf-8').strip():
        raise ValueError('Missing dataset README')


def verify_delivery(store, name, counter, check_documents=True):
    batch = batch_row(store, name)
    if batch['status'] == 'correction_required':
        raise ValueError('Batch has an outstanding quality correction')
    stats, dimensions = scan(store, batch, counter)
    if check_documents:
        verify_documents(store, batch, stats, dimensions)
    return stats


def export_delivery(store, name, ids, directory, rows_per_part, counter, after_part=None):
    ids = sorted(set(ids))
    directory = Path(directory).resolve()
    if not name or len(name.encode()) > 128 or not ids or rows_per_part < 1:
        raise ValueError('Batch requires stable name, nonempty limited IDs and positive rows per part')
    if not directory.is_relative_to(store.work) or directory == store.work:
        raise ValueError('Batch directory must be below the configured work root')
    existing = store.query('SELECT name FROM output_delivery_batch WHERE name=%s', (name.encode(),))
    if not existing:
        if directory.exists() and (not directory.is_dir() or any(directory.iterdir())):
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
                  (name.encode(), str(directory).encode(), scope, rows_per_part, json.dumps(ids)))
    batch = batch_row(store, name)
    if (batch['directory'] != str(directory) or batch['scope'] != scope or batch['rows_per_part'] != rows_per_part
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
            return verify_delivery(store, name, counter)
        if batch['status'] == 'planning':
            reserve(store, batch, ids)
        parts = store.query('SELECT * FROM output_delivery_part WHERE batch_id=%s ORDER BY part_no', (batch['batch_id'],))
        for part in parts:
            target = directory / 'data' / part_name(part['part_no'])
            target.parent.mkdir(parents=True, exist_ok=True)
            if not target.exists():
                partial = target.with_suffix('.partial')
                with partial.open('w', encoding='utf-8', newline='\n') as stream:
                    for mapping in mappings(store, batch['batch_id'], part['part_no']):
                        row = current_qualified(store, mapping)
                        stream.write(json.dumps(formal_sample(row), ensure_ascii=False, separators=(',', ':')) + '\n')
                    stream.flush()
                    os.fsync(stream.fileno())
                os.link(partial, target)
                partial.unlink()
            # Mark complete only after all actual rows and identity/counts are checked below.
            if after_part:
                after_part(part['part_no'])
        part_totals = []
        stats, dimensions = scan(store, batch, counter, part_totals)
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
        store.execute('UPDATE output_delivery_batch SET reason=%s WHERE batch_id=%s', (type(exc).__name__ + ': ' + str(exc)[:500], batch['batch_id']))
        assigned = mappings(store, batch['batch_id'])
        if assigned:
            store.event(assigned[0]['item_id'], 'delivery_batch', 'interrupted_or_failed',
                        f'Batch {batch["batch_id"]}: {type(exc).__name__}: {str(exc)[:500]}')
        raise
    finally:
        store.query('SELECT RELEASE_LOCK(%s)', (lock,))
