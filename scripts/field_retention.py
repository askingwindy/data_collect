#!/usr/bin/env python3
"""Join independent research reviews and read back an internal local preview.

No database reads/writes, source mutations, production IDs or acceptance claims.
Table structure/coverage is checked before processing; failures of individual
source objects are recorded and do not stop other independent objects.
"""
import argparse
import csv
import io
import json
import sys
from collections import Counter, defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from datacollect.preview import metadata, readback, sample, validate_sample
from datacollect.pipeline import write_once
from datacollect.text import CounterTokens, clean
from scripts.field_quality import validate_review


def read_csv(path):
    with Path(path).open(encoding='utf-8', newline='') as handle:
        return list(csv.DictReader(handle))


def path_key(value):
    if not value or not value.strip():
        raise ValueError('Empty clean_path')
    return str(Path(value).resolve())


def index_rows(rows, label, status=None, choices=None):
    result = {}
    for n, row in enumerate(rows, 2):
        key = path_key(row.get('clean_path'))
        if key in result:
            raise ValueError(f'{label}: duplicate resolved clean_path at CSV line {n}')
        if status and row.get(status) not in choices:
            raise ValueError(f'{label}: invalid {status} at CSV line {n}')
        if status and not row.get('reason', '').strip():
            raise ValueError(f'{label}: missing reason at CSV line {n}')
        result[key] = row
    return result


def align(panel, quality, rights, overlap):
    expected = index_rows(panel, 'panel')
    tables = []
    for label, rows, status, choices in (
        ('quality', quality, 'quality', {'keep', 'hold', 'exclude'}),
        ('rights', rights, 'rights', {'ready', 'hold', 'exclude'}),
        ('overlap', overlap, 'overlap', {'keep', 'hold', 'exclude'}),
    ):
        indexed = index_rows(rows, label, status, choices)
        if set(indexed) != set(expected):
            raise ValueError(f'{label}: coverage mismatch, missing {len(set(expected)-set(indexed))}, extra {len(set(indexed)-set(expected))}')
        tables.append(indexed)
    return tables


def exclusive_loss(quality, rights, overlap, anomalies):
    if anomalies:
        return 'hold', 'object_anomaly'
    # Every object has exactly one loss, while all three review reasons remain.
    for category, decision in [('quality', quality), ('rights', rights), ('overlap', overlap)]:
        if decision == 'exclude':
            return 'exclude', category + '_exclude'
    for category, decision in [('quality', quality), ('rights', rights), ('overlap', overlap)]:
        if decision == 'hold':
            return 'hold', category + '_hold'
    return 'keep', 'retained'


def csv_text(rows, fields):
    output = io.StringIO(newline='')
    writer = csv.DictWriter(output, fieldnames=fields)
    writer.writeheader()
    writer.writerows(rows)
    return output.getvalue()


def compile_results(panel, quality, rights, overlap, counter):
    qmap, rmap, omap = align(panel, quality, rights, overlap)
    results, objects, kept_texts = [], [], []
    native_counts = Counter((r.get('channel'), r.get('project'), r.get('path')) for r in panel)
    for number, row in enumerate(panel, 1):
        key = path_key(row['clean_path'])
        q, r, o = qmap[key], rmap[key], omap[key]
        problems, text, measured, cleaned_equal = [], None, None, False
        try:
            raw_path = Path(row['raw_path']).resolve()
            final_path = Path(key)
            if raw_path == final_path:
                raise ValueError('raw_path and clean_path refer to the same file')
            raw = raw_path.read_bytes()
            if len(raw) != int(row['raw_bytes']):
                problems.append('raw_bytes differs from panel')
            text = final_path.read_bytes().decode('utf-8')
            measured = counter.count(text)
            replayed, _ = clean(raw, language=row.get('primary_language'))
            cleaned_equal = replayed == text
            if not cleaned_equal:
                problems.append('clean(raw) differs from current final body')
            if measured != int(row['tokens']):
                problems.append('measured final tokens differ from panel')
            problems.extend('quality review: ' + error for error in validate_review(q, row, measured_tokens=measured))
            for label, review in (('quality', q), ('rights', r), ('overlap', o)):
                if review.get('tokens') and measured != int(review['tokens']):
                    problems.append(f'measured final tokens differ from {label} review')
                for field in ('project', 'path'):
                    if field in review and review[field] != row[field]:
                        problems.append(f'{field} differs from {label} review')
            if 'source_url' in r and r['source_url'] != row['url']:
                problems.append('source URL differs from rights review')
            # Replaying clean(raw) cannot detect both files being replaced
            # together. Re-read the independently collected rights original.
            if r['rights'] == 'ready' and 'evidence' in r:
                record = Path(r['evidence'])
                proof = json.loads(record.read_text(encoding='utf-8'))
                if (path_key(proof['clean_path']) != key or proof['source_url'] != row['url']
                        or (record.parent/'original.txt').read_bytes() != raw):
                    problems.append('rights evidence is for a different original')
                members = proof['material_members']
                if not members or any(not (record.parent/'materials'/member).stat().st_size
                                      for member in members):
                    problems.append('missing or empty rights material')
            if measured < 32768:
                problems.append('below internal preview conservative threshold 32768')
            if native_counts[row.get('channel'), row.get('project'), row.get('path')] > 1:
                problems.append('same channel/project/native path appears more than once in panel')
            for field in ('channel', 'project', 'path', 'domain', 'primary_language', 'type', 'url', 'cohort'):
                if not row.get(field, '').strip():
                    problems.append(f'missing panel {field}')
        except (OSError, UnicodeError, ValueError, KeyError, TypeError) as exc:
            problems.append(f'{type(exc).__name__}: {exc}')
        status, loss = exclusive_loss(q['quality'], r['rights'], o['overlap'], problems)
        obj = None
        if status == 'keep':
            for old_number, old in kept_texts:
                if old == text:
                    problems.append(f'final body exactly equals selected panel row {old_number}')
                    break
            status, loss = exclusive_loss(q['quality'], r['rights'], o['overlap'], problems)
            if status == 'keep':
                prepared = dict(row, item_id=number, token_count=measured)
                obj = sample(prepared, text)
                obj['id'] = f'field-{number}'
                # Apply the existing preview's field/PII validation to this item
                # before selecting it, so one invalid object cannot stop others.
                try:
                    validate_sample(obj)
                except ValueError as exc:
                    problems.append(f'invalid decoded preview fields: {exc}')
                    status, loss = exclusive_loss(q['quality'], r['rights'], o['overlap'], problems)
                else:
                    kept_texts.append((number, text))
                    objects.append(obj)
        results.append(dict(panel_row=number, cohort=row.get('cohort', ''), item_id=row.get('item_id', ''),
                            project=row.get('project', ''), path=row.get('path', ''), raw_path=row.get('raw_path', ''),
                            clean_path=key, panel_tokens=row.get('tokens', ''), tokens=measured,
                            quality=q['quality'], rights=r['rights'], overlap=o['overlap'],
                            retention=status, exclusive_loss=loss,
                            quality_reason=q['reason'], rights_reason=r['reason'], overlap_reason=o['reason'],
                            anomalies='; '.join(problems), clean_replay_equal=cleaned_equal,
                            preview_id=obj['id'] if status == 'keep' else ''))
    return results, objects


def grouped_stats(results, dimensions):
    groups = defaultdict(lambda: dict(items=0, panel_tokens=0, measured_tokens=0, measured_items=0))
    for row in results:
        key = tuple(row[field] for field in dimensions)
        group = groups[key]
        group['items'] += 1
        try:
            group['panel_tokens'] += int(row['panel_tokens'])
        except (TypeError, ValueError):
            pass
        if row['tokens'] is not None:
            group['measured_tokens'] += row['tokens']
            group['measured_items'] += 1
    return [dict(zip(dimensions, key), **value) for key, value in sorted(groups.items())]


def run(panel, quality, rights, overlap, counter, output):
    results, objects = compile_results(panel, quality, rights, overlap, counter)
    out = Path(output).resolve()
    payload = ''.join(json.dumps(obj, ensure_ascii=False, separators=(',', ':')) + '\n' for obj in objects)
    stats = dict(rows=0, file_bytes=0, total_tokens=0, min_tokens=None, mean_tokens=None,
                 exact_duplicate_excess=0, exact_duplicate_rate=None)
    files = {'data/part-000001.jsonl': payload.encode('utf-8')}
    if objects:
        # Actual file readback is below, after conflict preflight/write_once.
        counts = [obj['meta']['token_count'] for obj in objects]
        stats = dict(rows=len(objects), file_bytes=len(payload.encode('utf-8')), total_tokens=sum(counts),
                     min_tokens=min(counts), mean_tokens=sum(counts)/len(counts),
                     exact_duplicate_excess=0, exact_duplicate_rate=0)
    summary = dict(scope='internal_research_preview_not_delivery', panel_rows=len(panel),
                   decisions=dict(Counter(r['retention'] for r in results)),
                   all_review_ready=sum(r['quality']=='keep' and r['rights']=='ready' and r['overlap']=='keep' for r in results),
                   retained=stats, by_cohort=grouped_stats(results, ['cohort', 'retention']),
                   exclusive_losses=grouped_stats(results, ['cohort', 'exclusive_loss']),
                   loss_priority='object_anomaly, any exclude (quality/rights/overlap), then hold (quality/rights/overlap), retained',
                   readback='pending' if objects else 'empty_preview_no_samples')
    files['retention.csv'] = csv_text(results, list(results[0]) if results else [
        'panel_row', 'cohort', 'item_id', 'project', 'path', 'clean_path', 'tokens', 'retention', 'exclusive_loss']).encode()
    files['metadata.csv'] = metadata(objects, stats).encode('utf-8')
    files['readback.json'] = (json.dumps(stats, ensure_ascii=False, indent=2)+'\n').encode()
    summary['readback'] = 'passed' if objects else 'empty_preview_no_samples'
    files['summary.json'] = (json.dumps(summary, ensure_ascii=False, indent=2)+'\n').encode()
    report = '# 内部研究净留存与回读\n\n未经人工抽检或采购验收，不计正式交付量；不写正式库。\n\n'
    report += f'研究清单 {len(panel)} 件，合并后预览 {len(objects)} 件，{stats["total_tokens"]} Token。\n'
    report += '逐件原件重清洗、最终全文相等、Token重计和三线意见相交后入预览。单件异常记录于 retention.csv，其他独立对象继续处理。\n'
    report += 'exclusive_loss 按 object_anomaly、任一 exclude、quality_hold、rights_hold、overlap_hold 的顺序互斥分配，不能重复相加。panel_tokens 是输入账面数，tokens 是当前正文实测数，两者分列。\n'
    report += 'field-编号仅为本清单行序号，不是业务库ID。复用内部preview保留 deduplicated=false、denoised=false。三线意见及义务不能替代正式声明、全局漏检抽查或人工验收。\n\n'
    report += '| 样本编号 | 分片 | 行号 | 清单行号 |\n| --- | --- | --- | --- |\n'
    for n, obj in enumerate(objects, 1):
        report += f'| {obj["id"]} | data/part-000001.jsonl | {n} | {obj["id"].split("-")[-1]} |\n'
    files['质检抽检报告.md'] = report.encode()
    files['README.md'] = ('# 内部研究预览\n\n仅用于核实本次研究清单的实际净留存，不是正式交付。原文保持独立文件边界，不拼接、不生成补写。\n'
        '来源与元数据逐件写入JSONL；作者、公开日和漏洞属性未知写null。field-编号是清单行序号。\n'
        '采用本地Qwen2.5逐条计数，不含JSON外壳和特殊符号。JSONL按UTF-8每行json.loads读取。\n'
        'metadata.csv来自实际解码预览；只复用内部preview既有声明，不能据此认定全局近重通过或采购验收。\n'
        'summary.json区分账面与实测、互斥损失和分组净留存；retention.csv保留全部输入对象及三线原因。\n').encode()
    input_paths = {Path(r[field]).resolve() for r in panel for field in ('raw_path', 'clean_path')}
    # No differing pre-existing object may be overwritten, including originals.
    for name, data in files.items():
        path = out/name
        if path.resolve() in input_paths:
            raise ValueError('Output collides with a source object')
        if path.exists() and (not path.is_file() or path.read_bytes() != data):
            raise ValueError(f'Existing different output preserved: {path}')
    write_once(out/'data/part-000001.jsonl', files['data/part-000001.jsonl'])
    if objects:
        decoded, actual = readback(out/'data/part-000001.jsonl', counter, objects)
        if actual != stats:
            raise ValueError('Actual readback statistics differ')
    elif (out/'data/part-000001.jsonl').read_bytes():
        raise ValueError('Expected empty internal preview')
    for name, data in files.items():
        if name != 'data/part-000001.jsonl':
            write_once(out/name, data)
    with (out/'metadata.csv').open(encoding='utf-8', newline='') as handle:
        actual_metadata = list(csv.reader(handle))
    if actual_metadata != list(csv.reader(io.StringIO(metadata(objects, stats)))):
        raise ValueError('Metadata readback differs')
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('panel', 'quality', 'rights', 'overlap', 'tokenizer', 'output'):
        parser.add_argument('--'+name, required=True)
    args = parser.parse_args()
    summary = run(read_csv(args.panel), read_csv(args.quality), read_csv(args.rights),
                  read_csv(args.overlap), CounterTokens(args.tokenizer), args.output)
    print(json.dumps(summary, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
