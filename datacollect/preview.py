"""Internal preview only: no production delivery or acceptance state changes."""
import csv
import io
import json
from collections import Counter
from pathlib import Path

from .pipeline import write_once
from .store import WORK
from .text import EMAIL, LABELLED, same_text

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
    bodies, ids, rows = [], set(), []
    with Path(path).open(encoding='utf-8', newline='') as stream:
        for line_no, line in enumerate(stream, 1):
            obj = json.loads(line)
            if set(obj) != {'id', 'text', 'meta'} or not isinstance(obj['id'], str):
                raise ValueError(f'Bad top-level fields at line {line_no}')
            text, meta = obj['text'], obj['meta']
            if not isinstance(text, str) or not text.strip() or set(meta) != META_FIELDS:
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
            if not isinstance(meta['url'], str):
                raise ValueError('Missing source URL')
            if obj['id'] in ids or any(same_text(text, body) for body in bodies):
                raise ValueError(f'Duplicate ID/body at line {line_no}')
            if counter.count(text) != meta['token_count']:
                raise ValueError(f'Token count differs at line {line_no}')
            if EMAIL.search(json.dumps(obj, ensure_ascii=False)):
                raise ValueError(f'Residual email at line {line_no}')
            # Compare actual decoded final text and metadata against selection, never JSON spellings.
            if expected is not None and (line_no > len(expected) or obj != expected[line_no - 1]):
                raise ValueError(f'Export/source mismatch at line {line_no}')
            ids.add(obj['id'])
            bodies.append(text)
            rows.append(obj)
    if expected is not None and len(rows) != len(expected):
        raise ValueError('Missing rows in preview')
    counts = [r['meta']['token_count'] for r in rows]
    return rows, {'rows': len(rows), 'file_bytes': Path(path).stat().st_size,
                  'total_tokens': sum(counts), 'min_tokens': min(counts, default=None),
                  'mean_tokens': sum(counts) / len(counts) if counts else None,
                  'exact_duplicate_excess': 0, 'exact_duplicate_rate': 0 if rows else None}


def export(store, ids, counter, directory):
    directory = Path(directory).resolve()
    if not directory.is_relative_to(WORK.resolve()) or directory == WORK.resolve():
        raise ValueError('Internal previews must be in a subdirectory of project work/')
    if store.query("SELECT GET_LOCK('datacollect-final-text',30) AS acquired")[0]['acquired'] != 1:
        raise ValueError('Final text comparison lock busy')
    try:
        selected = [r for r in store.items(ids) if r['status'] == 'pending_review']
        # Recheck all current pending candidates across batches, including simultaneous workers.
        all_candidates = [r for r in store.items() if r['status'] == 'pending_review']
        unique = []
        for row in all_candidates:
            text = Path(row['text_location']).read_bytes().decode('utf-8')
            if not any(same_text(text, old_text) for _, old_text in unique):
                unique.append((row['item_id'], text))
        keep = {item_id for item_id, _ in unique}
        selected = [r for r in selected if r['item_id'] in keep]
        objects = [sample(r, Path(r['text_location']).read_bytes().decode('utf-8')) for r in selected]
        data_path = directory / 'data' / 'part-000001.jsonl'
        data = ''.join(json.dumps(obj, ensure_ascii=False, separators=(',', ':')) + '\n' for obj in objects)
        write_once(data_path, data.encode('utf-8'))
        rows, stats = readback(data_path, counter, objects)
        write_once(directory / 'readback.json', (json.dumps(stats, ensure_ascii=False, indent=2) + '\n').encode())
        output = io.StringIO(newline='')
        writer = csv.writer(output)
        writer.writerow(['dimension', 'category', 'metric', 'value', 'unit', 'note'])
        for key, value in stats.items():
            writer.writerow(['overall' if not key.startswith('exact_duplicate') else 'duplicate', 'preview',
                             key, value, 'bytes' if key == 'file_bytes' else 'count_or_ratio',
                             'Internal preview, not accepted delivery; null means undefined'])
        for dimension, key in [('language', 'primary_language'), ('domain', 'domain'), ('source', 'source')]:
            for category, count in sorted(Counter(r['meta'][key] for r in rows).items()):
                writer.writerow([dimension, category, 'count', count, 'items', 'From decoded JSONL'])
                writer.writerow([dimension, category, 'share', count / len(rows), 'ratio', 'From decoded JSONL'])
        writer.writerow(['privacy', 'email_and_labelled_identifiers', 'strategy', 'consistent in-item aliases', '',
                         'Unlabelled identifiers, source-account privacy and attribution require manual review'])
        writer.writerow(['duplicate', 'near_duplicate', 'result', 'not_checked', '', 'Exact equality alone is insufficient'])
        write_once(directory / 'metadata.csv', output.getvalue().encode('utf-8'))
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
        readme = '''# 未审核内部预览

仅用于验证本地小样流程，禁止对外发布，所有记录均待复核，已验收量为 0。
每条对应 GitHub 原站一个原生单文件；不拼接、不拆分、不生成补写。
只做抽取、换行规范化、初步匿名化和标注，没有生成新增正文。
来源在 meta.source / meta.url，许可依据保留于内部 MySQL item.rights_url，尚未人工确认。
计数用本地 Qwen2.5 tokenizer.json，全文编码，不加特殊符号、不截断、不填充。
长度 <32000 剔除，32000–32767 单列，>=32768 仅通过长度检查。
正文去重直接比较最终 UTF-8 全文；字节数及 LF 数只找候选；近重复未检查。
邮箱及有明确标签的标识按同条一致代称处理；隐私、署名与代码语义未全部复核。
顶层 id 为数据库顺序号 dc- 加十二位十进制，text 为完整最终正文，meta 为来源、领域、语言、计数、类型与状态；未知可选项为 null。
清洗状态 deduplicated/denoised 为 false，format_normalized 为 true；is_truncated=false 只表示已完整取回原生文件，不证明语义上下文充分。
文件：data/part-000001.jsonl、metadata.csv、质检抽检报告.md、readback.json。
metadata.csv 的 file_bytes 是 JSONL 数据字节，不含配套文件；其余数字从回读正文重算。
读取：Python 逐物理行 json.loads(line)，每行一个对象。
重新验证：.venv/bin/python -m datacollect verify --directory work/preview
来源仅两个项目且均为 Python，不能据此推断生产分布或持续合格供给。
'''
        write_once(directory / 'README.md', readme.encode('utf-8'))
        return stats
    finally:
        store.query("SELECT RELEASE_LOCK('datacollect-final-text')")
