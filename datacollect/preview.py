"""Internal preview only: no production delivery or acceptance state changes."""
import csv
import io
import json
from collections import Counter, defaultdict
from datetime import date
from pathlib import Path

from .pipeline import write_once
from .store import WORK
from . import text as text_rules
from .text import same_text

META_FIELDS = {'source', 'domain', 'primary_language', 'token_count', 'type', 'public_date',
               'url', 'author', 'vuln_related', 'is_truncated', 'cleaning_status'}


def optional_metadata(row):
    note = row.get('metadata_note')
    if isinstance(note, str):
        note = json.loads(note)
    if not isinstance(note, dict) or not note.get('reviewer') or not note.get('basis'):
        return dict(public_date=None, author=None, vuln_related=None)
    published = row.get('public_date')
    if isinstance(published, date):
        published = published.isoformat()
    vulnerability = row.get('vuln_related')
    if vulnerability in (0, 1) and type(vulnerability) is int:
        vulnerability = bool(vulnerability)
    return dict(public_date=published, author=row.get('author'), vuln_related=vulnerability)


def validate_sample(obj, formal=False, *, check_privacy=True):
    if (not isinstance(obj, dict) or set(obj) != {'id', 'text', 'meta'}
            or not isinstance(obj['id'], str) or not obj['id'].strip()
            or not isinstance(obj['text'], str) or not obj['text'].strip()):
        raise ValueError('Bad top-level fields or text')
    meta = obj['meta']
    if not isinstance(meta, dict) or set(meta) != META_FIELDS:
        raise ValueError('Bad metadata fields')
    for field in ('source', 'domain', 'primary_language', 'type', 'url'):
        if not isinstance(meta[field], str) or not meta[field].strip():
            raise ValueError('Missing or invalid metadata string: ' + field)
    if type(meta['token_count']) is not int or meta['token_count'] < 32768:
        raise ValueError('Below conservative length or invalid token count')
    status = meta['cleaning_status']
    expected = dict(deduplicated=formal, denoised=formal, format_normalized=True)
    if (meta['is_truncated'] is not False or not isinstance(status, dict)
            or set(status) != set(expected) or any(type(v) is not bool for v in status.values())
            or status != expected):
        raise ValueError('Incorrect processing check claims')
    if meta['public_date'] is not None:
        value = meta['public_date']
        if not isinstance(value, str) or date.fromisoformat(value).isoformat() != value:
            raise ValueError('Invalid public date')
    if meta['author'] is not None and (not isinstance(meta['author'], str) or not meta['author'].strip()):
        raise ValueError('Invalid author')
    if meta['vuln_related'] is not None and type(meta['vuln_related']) is not bool:
        raise ValueError('Invalid vulnerability boolean')
    def check(value):
        if isinstance(value, str):
            categories = text_rules.find_pii_candidates(value)
            if categories:
                raise ValueError('Residual email/personal information categories: ' + ','.join(sorted(categories)))
        elif isinstance(value, dict):
            for child in value.values():
                check(child)
    if check_privacy:
        check(obj)
    return obj


def sample(row, text):
    optional = optional_metadata(row)
    return {'id': f'dc-{row["item_id"]:012d}', 'text': text, 'meta': {
        'source': f'{row["channel"]} / {row["project"]}', 'domain': row['domain'],
        'primary_language': row['primary_language'], 'token_count': row['token_count'],
        'type': row['type'], 'public_date': optional['public_date'], 'url': row['url'],
        'author': optional['author'], 'vuln_related': optional['vuln_related'],
        'is_truncated': False,
        'cleaning_status': {'deduplicated': False, 'denoised': False, 'format_normalized': True}}}


def readback(path, counter, expected=None):
    bodies, ids, rows = defaultdict(list), set(), []
    with Path(path).open(encoding='utf-8', newline='') as stream:
        for line_no, line in enumerate(stream, 1):
            obj = json.loads(line)
            try:
                validate_sample(obj)
            except (ValueError, TypeError) as exc:
                raise ValueError(f'{exc} at line {line_no}') from exc
            text, meta = obj['text'], obj['meta']
            group = bodies[len(text.encode('utf-8')), text.count('\n')]
            if obj['id'] in ids or any(same_text(text, body) for body in group):
                raise ValueError(f'Duplicate ID/body at line {line_no}')
            if counter.count(text) != meta['token_count']:
                raise ValueError(f'Token count differs at line {line_no}')
            # Compare actual decoded final text and metadata against selection, never JSON spellings.
            if expected is not None and (line_no > len(expected) or obj != expected[line_no - 1]):
                raise ValueError(f'Export/source mismatch at line {line_no}')
            ids.add(obj['id'])
            group.append(text)
            rows.append(obj)
    if not rows:
        raise ValueError('Empty preview cannot be verified')
    if expected is not None and len(rows) != len(expected):
        raise ValueError('Missing rows in preview')
    counts = [r['meta']['token_count'] for r in rows]
    return rows, {'rows': len(rows), 'file_bytes': Path(path).stat().st_size,
                  'total_tokens': sum(counts), 'min_tokens': min(counts, default=None),
                  'mean_tokens': sum(counts) / len(counts) if counts else None,
                  'exact_duplicate_excess': 0, 'exact_duplicate_rate': 0 if rows else None}


def metadata(rows, stats):
    output = io.StringIO(newline='')
    writer = csv.writer(output)
    writer.writerow(['dimension', 'category', 'metric', 'value', 'unit', 'note'])
    for key, value in stats.items():
        unit = 'tokens' if key.endswith('tokens') else 'items'
        unit = {'file_bytes': 'bytes', 'exact_duplicate_rate': 'ratio'}.get(key, unit)
        writer.writerow(['duplicate' if key.startswith('exact_duplicate') else 'overall',
                         'preview', key, value, unit, 'Internal preview only'])
    dimensions = {
        'language': [r['meta']['primary_language'] for r in rows],
        'domain': [r['meta']['domain'] for r in rows],
        'source': [r['meta']['source'].partition(' / ')[0] for r in rows],
        'project': [r['meta']['source'] for r in rows],
    }
    for dimension, values in dimensions.items():
        for category, count in sorted(Counter(values).items()):
            writer.writerow([dimension, category, 'count', count, 'items', 'From decoded JSONL'])
            writer.writerow([dimension, category, 'share', count / len(rows), 'ratio', 'From decoded JSONL'])
    writer.writerow(['privacy', 'email_and_labelled_identifiers', 'strategy', 'consistent in-item aliases', '',
                     'Unlabelled identifiers, source-account privacy and attribution require manual review'])
    writer.writerow(['duplicate', 'near_duplicate', 'result', 'not_checked', '', 'Exact equality alone is insufficient'])
    return output.getvalue()


def verify(directory, counter):
    """Check the complete single-part preview, even without a running database."""
    directory = Path(directory)
    data = directory / 'data'
    if list(data.glob('*.jsonl')) != [data / 'part-000001.jsonl']:
        raise ValueError('Missing or unexpected JSONL part in single-part preview')
    rows, stats = readback(data / 'part-000001.jsonl', counter)
    if stats != json.loads((directory / 'readback.json').read_text(encoding='utf-8')):
        raise ValueError('Actual JSONL totals differ from the original readback')
    with (directory / 'metadata.csv').open(encoding='utf-8', newline='') as stream:
        if list(csv.reader(stream)) != list(csv.reader(io.StringIO(metadata(rows, stats)))):
            raise ValueError('metadata.csv differs from the decoded preview')
    report = (directory / '质检抽检报告.md').read_text(encoding='utf-8')
    if not (directory / 'README.md').read_text(encoding='utf-8').strip():
        raise ValueError('Empty preview README')
    for n, row in enumerate(rows, 1):
        if f'| {row["id"]} | data/part-000001.jsonl | {n} |' not in report:
            raise ValueError(f'Preview report missing ID or line number at row {n}')
    return stats


def export(store, ids, counter, directory):
    directory = Path(directory).resolve()
    if not directory.is_relative_to(WORK.resolve()) or directory == WORK.resolve():
        raise ValueError('Internal previews must be in a subdirectory of project work/')
    requested = store.items(ids)
    selected = [r for r in requested if r['status'] == 'pending_review' and r['sample_group'] != 'test']
    selected_ids = {r['item_id'] for r in selected}
    # Recheck all current pending candidates across batches, including simultaneous workers.
    all_candidates = [r for r in store.items() if r['status'] == 'pending_review' and r['sample_group'] != 'test']
    groups = defaultdict(list)
    objects_by_id, exclusions = {}, []

    def exclude(row, reason, representative=None):
        entry = dict(item_id=row['item_id'], scope='requested' if row['item_id'] in selected_ids else 'historical', reason=reason)
        if representative is not None:
            entry['same_body_as_item_id'] = representative
        exclusions.append(entry)

    for row in all_candidates:
        try:
            text = Path(row['text_location']).read_bytes().decode('utf-8')
        except (OSError, TypeError, KeyError):
            exclude(row, 'final_body_missing_or_unreadable')
            continue
        except UnicodeError:
            exclude(row, 'final_body_invalid_utf8')
            continue
        group = groups[len(text.encode('utf-8')), text.count('\n')]
        if row['item_id'] not in selected_ids:
            # Historical comparison reads whole bodies only, without retokenizing old inventory.
            group.append((row['item_id'], text, True))
            continue
        try:
            obj = sample(row, text)
            validate_sample(obj)
        except (ValueError, TypeError, KeyError, OverflowError):
            exclude(row, 'decoded_sample_invalid_or_residual_privacy')
            group.append((row['item_id'], text, False))
            continue
        try:
            count = counter.count(text)
        except Exception:
            exclude(row, 'final_body_count_failed')
            group.append((row['item_id'], text, False))
            continue
        if count != row['token_count']:
            exclude(row, 'final_body_token_count_mismatch')
            group.append((row['item_id'], text, False))
            continue
        representative = next((item_id for item_id, old_text, usable in group if usable and same_text(text, old_text)), None)
        if representative is not None:
            exclude(row, 'known_same_final_body_not_added', representative)
            continue
        invalid_peers = {item_id for item_id, old_text, usable in group if not usable and same_text(text, old_text)}
        for entry in exclusions:
            if entry['item_id'] in invalid_peers:
                entry['same_body_as_item_id'] = row['item_id']
        group.append((row['item_id'], text, True))
        objects_by_id[row['item_id']] = obj
    objects = [objects_by_id[r['item_id']] for r in selected if r['item_id'] in objects_by_id]
    if not objects:
        if exclusions:
            write_once(directory / 'exclusions.json', (json.dumps(exclusions, ensure_ascii=False, indent=2)+'\n').encode('utf-8'))
        raise ValueError('No pending samples to preview')
    data_path = directory / 'data' / 'part-000001.jsonl'
    data = ''.join(json.dumps(obj, ensure_ascii=False, separators=(',', ':')) + '\n' for obj in objects)
    write_once(data_path, data.encode('utf-8'))
    rows, stats = readback(data_path, counter, objects)
    write_once(directory / 'readback.json', (json.dumps(stats, ensure_ascii=False, indent=2) + '\n').encode())
    write_once(directory / 'metadata.csv', metadata(rows, stats).encode('utf-8'))
    stage_counts = dict(Counter(r['status'] for r in requested))
    report = f'''# 内部预览质检记录

本包未经人工审核，不得对外发布，不计有效交付量。采购方验收：未开展。

登记及各环节状态：{json.dumps(stage_counts, ensure_ascii=False, sort_keys=True)}。
JSONL 实读：{stats['rows']} 条，{stats['total_tokens']} Token，最小 {stats['min_tokens']} Token。
分片字节：{stats['file_bytes']}；完全相同的多余正文：0（只覆盖本预览实读正文）。
已做：原件 HTTP/来源字节数核对、UTF-8/换行规范化、初步邮箱及带标签标识脱敏、全文相等核对、最终文本精确计数、JSONL 解码与选定对象对账。
未完成：许可条款与署名义务判断、个人账号/未标注数字隐私复核、脱敏语义、禁收内容审核、调用链与关键上下文、近重复、随机人工抽检、采购验收。
cleaning_status.deduplicated 和 denoised 保持 false；不是全局去重或质量验收通过。
人工抽检总体为本预览 {stats['rows']} 条，实际抽检 0 条；无缺陷率估计。
成本未知；发现量、下载量、待复核和回读量不等于验收量。

| 样本编号 | 分片 | 行号 | 内部状态 |
| --- | --- | --- | --- |
'''
    for number, obj in enumerate(rows, 1):
        report += f'| {obj["id"]} | data/part-000001.jsonl | {number} | 待人工复核 |\n'
    if exclusions:
        report += ('\n## 本次未写入的候选与历史核查异常\n\n'
                   '逐件隔离，不改变原状态；下表不含正文、链接或个人信息。历史缺文或异常未获消除，不能据此宣布全局判重或质量通过。\n\n'
                   '| item_id | 范围 | 原因 | 已知同文对象 |\n| --- | --- | --- | --- |\n')
        for entry in exclusions:
            report += f'| {entry["item_id"]} | {entry["scope"]} | {entry["reason"]} | {entry.get("same_body_as_item_id", "")} |\n'
        write_once(directory / 'exclusions.json', (json.dumps(exclusions, ensure_ascii=False, indent=2)+'\n').encode('utf-8'))
    write_once(directory / '质检抽检报告.md', report.encode('utf-8'))
    languages = '、'.join(sorted({r['meta']['primary_language'] for r in rows}))
    projects = len({r['meta']['source'] for r in rows})
    readme = f'''# 未审核内部预览

仅用于验证本地小样流程，禁止对外发布，所有记录均待复核，已验收量为 0。
每条对应 GitHub 原站一个原生单文件，不拼接、不拆分、不生成补写。
只做抽取、换行规范化、初步匿名化和标注，没有生成新增正文。
来源在 meta.source / meta.url，许可依据保留于内部 MySQL item.rights_url，尚未人工确认。
计数用本地 Qwen2.5 tokenizer.json，全文编码，不加特殊符号、不截断、不填充。
长度 <32000 剔除，32000–32767 单列，>=32768 仅通过长度检查。
正文去重直接比较最终 UTF-8 全文，字节数及 LF 数只找候选。近重复尚未核准。
邮箱及有明确标签的标识按同条一致代称处理。隐私、署名与代码语义未全部复核。
顶层 id 为数据库顺序号 dc- 加十二位十进制，text 为完整最终正文，meta 为来源、领域、语言、计数、类型与状态。未知可选项为 null。
清洗状态 deduplicated/denoised 为 false，format_normalized 为 true。is_truncated=false 只表示已完整取回原生文件，不证明语义上下文充分。
本包包含 data/part-000001.jsonl、metadata.csv、质检抽检报告.md、readback.json。
metadata.csv 的 file_bytes 是 JSONL 数据字节，不含配套文件。其余数字从回读正文重算。
使用 Python 逐行 json.loads(line) 读取，每行一个对象。
从项目根目录复验时使用 `.venv/bin/python -m datacollect verify --directory "{directory.relative_to(WORK.resolve().parent)}"`。
实读 {projects} 个项目，涉及 {languages}。不能据此推断生产分布或持续合格供给。
'''
    write_once(directory / 'README.md', readme.encode('utf-8'))
    return stats
