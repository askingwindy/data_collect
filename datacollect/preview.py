"""Internal preview only: no production delivery or acceptance state changes."""
import csv
import io
import json
from collections import Counter, defaultdict
from pathlib import Path

from .pipeline import write_once
from .store import WORK
from .text import has_email, same_text

META_FIELDS = {'source', 'domain', 'primary_language', 'token_count', 'type', 'public_date',
               'url', 'author', 'vuln_related', 'is_truncated', 'cleaning_status'}


def sample(row, text):
    return {'id': f'dc-{row["item_id"]:012d}', 'text': text, 'meta': {
        'source': f'{row["channel"]} / {row["project"]}', 'domain': row['domain'],
        'primary_language': row['primary_language'], 'token_count': row['token_count'],
        'type': row['type'], 'public_date': None, 'url': row['url'], 'author': None,
        'vuln_related': None, 'is_truncated': False,
        # Global near-duplicate checking and full denoising review remain incomplete.
        'cleaning_status': {'deduplicated': False, 'denoised': False, 'format_normalized': True}}}


def readback(path, counter, expected=None):
    bodies, ids, rows = defaultdict(list), set(), []
    with Path(path).open(encoding='utf-8', newline='') as stream:
        for line_no, line in enumerate(stream, 1):
            obj = json.loads(line)
            if (not isinstance(obj, dict) or set(obj) != {'id', 'text', 'meta'}
                    or not isinstance(obj['id'], str) or not obj['id'].strip()):
                raise ValueError(f'Bad top-level fields at line {line_no}')
            text, meta = obj['text'], obj['meta']
            if not isinstance(text, str) or not text.strip() or not isinstance(meta, dict) or set(meta) != META_FIELDS:
                raise ValueError(f'Bad text/meta at line {line_no}')
            for field in ('source', 'domain', 'primary_language', 'type'):
                if not isinstance(meta[field], str) or not meta[field]:
                    raise ValueError(f'Bad {field} at line {line_no}')
            if type(meta['token_count']) is not int or meta['token_count'] < 32768:
                raise ValueError(f'Below conservative length at line {line_no}')
            if meta['is_truncated'] is not False or meta['cleaning_status'] != {
                    'deduplicated': False, 'denoised': False, 'format_normalized': True}:
                raise ValueError(f'Incorrect preview check claims at line {line_no}')
            if meta['public_date'] is not None or meta['author'] is not None or meta['vuln_related'] is not None:
                raise ValueError(f'Unverified optional metadata at line {line_no}')
            if not isinstance(meta['url'], str) or not meta['url'].strip():
                raise ValueError('Missing source URL')
            group = bodies[len(text.encode('utf-8')), text.count('\n')]
            if obj['id'] in ids or any(same_text(text, body) for body in group):
                raise ValueError(f'Duplicate ID/body at line {line_no}')
            if counter.count(text) != meta['token_count']:
                raise ValueError(f'Token count differs at line {line_no}')
            # In encoded JSON a newline before @dataclasses.dataclass becomes a
            # literal n followed by @. Check the decoded field boundaries instead.
            if any(has_email(v) for v in (obj['id'], text, *meta.values()) if isinstance(v, str)):
                raise ValueError(f'Residual email at line {line_no}')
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
    selected = [r for r in store.items(ids) if r['status'] == 'pending_review' and r['sample_group'] != 'test']
    # Recheck all current pending candidates across batches, including simultaneous workers.
    all_candidates = [r for r in store.items() if r['status'] == 'pending_review' and r['sample_group'] != 'test']
    groups = defaultdict(list)
    keep = set()
    for row in all_candidates:
        text = Path(row['text_location']).read_bytes().decode('utf-8')
        group = groups[len(text.encode('utf-8')), text.count('\n')]
        if not any(same_text(text, old_text) for old_text in group):
            group.append(text)
            keep.add(row['item_id'])
    selected = [r for r in selected if r['item_id'] in keep]
    if not selected:
        raise ValueError('No pending samples to preview')
    objects = [sample(r, Path(r['text_location']).read_bytes().decode('utf-8')) for r in selected]
    data_path = directory / 'data' / 'part-000001.jsonl'
    data = ''.join(json.dumps(obj, ensure_ascii=False, separators=(',', ':')) + '\n' for obj in objects)
    write_once(data_path, data.encode('utf-8'))
    rows, stats = readback(data_path, counter, objects)
    write_once(directory / 'readback.json', (json.dumps(stats, ensure_ascii=False, indent=2) + '\n').encode())
    write_once(directory / 'metadata.csv', metadata(rows, stats).encode('utf-8'))
    stage_counts = dict(Counter(r['status'] for r in store.items(ids)))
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
