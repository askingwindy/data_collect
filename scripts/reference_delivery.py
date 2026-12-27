"""Render an independently checked, local customer-format package. Never submit or edit a batch."""
import argparse
from collections import Counter, defaultdict
from contextlib import closing
import csv
import os
from pathlib import Path
import re
import subprocess
import sys
from tempfile import TemporaryDirectory

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datacollect import delivery, reference, repo_policy, repo_groups
from datacollect.sample import decode
from datacollect.store import Store
from datacollect.text import CounterTokens

DATASET = '03_native_code_longtext'


def documents(folder, parts, stats):
    """Count actual staged shards: single GitHub platform, Repo/PR split by line, dual-denom language share."""
    dimensions = defaultdict(Counter)
    n = tokens = size = high = 0
    low = None
    for path in parts:
        size += path.stat().st_size
        with path.open(encoding='utf-8') as stream:
            for line in stream:
                meta = decode(line)['meta']
                count = meta['token_count']
                n += 1
                tokens += count
                low = count if low is None else min(low, count)
                high = max(high, count)
                source = meta['source']
                line_label = 'PR' if source.startswith('GitHub PR:') else 'Repo'
                for field, value in [('语言/格式', meta['primary_language']), ('数据源渠道', 'GitHub'),
                                     ('产线', line_label),
                                     ('技术领域', meta['domain']), ('数据类型', meta['type']),
                                     ('组织方式', meta['assembly']['method'])]:
                    dimensions[field][value] += 1
    if not n or (n, size, tokens) != (stats['rows'], stats['file_bytes'], stats['total_tokens']):
        raise ValueError('Staged shards differ from verified batch')
    share_report = delivery.language_share_report(dimensions['语言/格式'])
    rows = [('指标', '值'), ('总样本条数', n), ('总磁盘存储空间(字节)', size),
            ('总磁盘存储空间', f'{size / 1024 ** 2:.3f} MiB（JSONL）'),
            ('每条数据平均Token数', f'{tokens / n:.2f}'), ('总Tokens量', tokens),
            ('单条Token区间', f'{low}–{high}'),
            ('全局文本重复率(精确层 sha256)', f"{stats['exact_duplicate_rate']:.4%}"),
            ('去重方法', '自产库最终正文精确查重，签名提名及同仓跨线补比，五词集合复核。'),
            ('近重及包含', '按候选对复核，未穷举全库，未计算采购口径重复率。'),
            ('隐私匿名化处理策略', '参与者代称、联系方式和敏感凭据遮盖，复查正文和元数据。'),
            ('禁止内容筛查', '来源、许可、正文和元数据机审，人工抽检另计。'),
            ('编程语言样本条数', share_report['programming_rows']),
            ('文档格式样本条数', share_report['document_rows']),
            ('配置格式样本条数', share_report['config_rows']),
            ('单一编程语言≤80%(全批分母)', '通过' if share_report['all_denom_passed'] else '超限'),
            ('单一编程语言≤80%(仅编程分母)', '通过' if share_report['programming_denom_passed'] else '超限')]
    for field, counts in dimensions.items():
        for name, number in sorted(counts.items()):
            share = field in ('语言/格式', '数据源渠道', '产线', '数据类型')
            rows.append((f'{field}[{name}] 条数' + ('/占比' if share else ''),
                         f'{number}/{number/n:.4%}' if share else number))
    tag = '_' + folder.parent.name if re.fullmatch(r'b[0-9]+', folder.parent.name) else ''
    names = [p.name for p in parts] + [f'metadata{tag}.csv', f'qc_report{tag}.md',
                                       f'README{tag}.md', f'manifest{tag}.csv', f'SHA256SUMS{tag}']
    with (folder / f'metadata{tag}.csv').open('x', encoding='utf-8-sig', newline='') as out:
        csv.writer(out).writerows(rows)
    with (folder / f'README{tag}.md').open('x', encoding='utf-8') as out:
        out.write(f"""# 原生代码长文

本批 {n} 条，共 {tokens} Token。仅供内部核验，未提交。机器检查不计入人工抽检。

## 来源

GitHub 单平台固定提交的仓库及已合并 PR（Repo/PR 按产线分列）。每条的来源、原文链接和纳入范围见 meta。

## 加工过程与新增内容

按原项目或变更过程筛选文件、清洗正文并匿名化，记录省略项，添加目录、标题、围栏和结构化标注。
不补写源码。以最终正文计算 Qwen2.5 Token 数和 SHA-256，按自产库核对重复关系。
本批未使用模型复核。统计范围仅含下列 JSONL 分卷。

## 文件清单

""")
        out.writelines(f'- `{name}`\n' for name in names)
    return names


def standard_materials(folder, names):
    """Keep the procurement's four material types after reference checks finish."""
    for filename in names:
        if filename.startswith(('manifest', 'SHA256SUMS')):
            (folder / filename).unlink()
    for filename in names:
        if filename.startswith('README'):
            path = folder / filename
            path.write_text(''.join(line for line in path.read_text(encoding='utf-8').splitlines(True)
                                    if not any(mark in line for mark in ('`manifest', '`SHA256SUMS'))),
                            encoding='utf-8')


def check_language_compatibility(share_report, verify_stdout):
    """Report when the external reference verifier applies 80% to non-programming formats."""
    non_prog = {**share_report['documents'], **share_report['configs']}
    top_non_prog = max(non_prog.items(), key=lambda kv: kv[1], default=None)
    flagged = bool(top_non_prog and share_report['total_rows'] and 5 * top_non_prog[1] > 4 * share_report['total_rows'])
    return dict(
        procurement_dual_denom_passed=share_report['passed'],
        non_programming_exceeds_80=flagged,
        top_non_programming=dict(label=top_non_prog[0], count=top_non_prog[1]) if top_non_prog else None,
        external_lang_gate_note=('外部 lt_verify.py 将文档/配置格式一并计入 80% 闸门；采购口径按编程语言双分母复算。'
                                 if flagged else None),
        verifier_output_tail=verify_stdout[-2000:],
    )


def export(store, batch, parent, first_part=1, *, fast=False, recount_sample=None, qc_jobs=None):
    if not reference.checks() or first_part < 1:
        raise ValueError('Configure DATACOLLECT_REFERENCE_PACK, QWEN_TOKENIZER and a positive first part')
    is_fast = bool(fast) or os.getenv('DATACOLLECT_FAST_DELIVERY', '0') == '1'
    if recount_sample is not None and not (0.0 < recount_sample <= 1.0):
        raise ValueError('--recount-sample must be in (0, 1]')
    if qc_jobs is not None and qc_jobs < 1:
        raise ValueError('--qc-jobs must be a positive integer')
    effective_sample = recount_sample if recount_sample is not None else (0.05 if is_fast else 1.0)
    effective_jobs = qc_jobs if qc_jobs is not None else (min(4, os.cpu_count() or 1) if is_fast else None)
    pack = Path(os.environ['DATACOLLECT_REFERENCE_PACK']).resolve()
    tokenizer = os.environ['QWEN_TOKENIZER']
    parent = Path(parent).resolve()
    parent.mkdir(parents=True, exist_ok=True)
    target = parent / DATASET
    if target.exists():
        raise FileExistsError(target)
    with TemporaryDirectory(dir=parent) as tmp:
        folder = Path(tmp) / parent.name / DATASET
        folder.mkdir(parents=True)
        parts = []

        def output_part(index):
            path = folder / f'原生代码长文_{first_part + index - 1:05d}.jsonl'
            parts.append(path)
            return path.open('x', encoding='utf-8', newline='')

        stats = delivery.verify_delivery(store, batch, CounterTokens(tokenizer), output_part=output_part,
                                         fast=is_fast)
        # Only an internal trial may have opted out of the batch language limit.
        delivery.require_language_share(stats['language_share'])
        names = documents(folder, parts, stats)
        verify_stdout = ''
        exact_n = (stats['rows'] if (not is_fast and recount_sample is None)
                   else min(stats['rows'], max(20, int(stats['rows'] * effective_sample))))
        qc_args = [folder, '--no-glm', '--exact-n', str(exact_n), '--qwen-tokenizer', tokenizer]
        if effective_jobs is not None:
            qc_args.extend(['--jobs', str(effective_jobs)])
        verify_args = (['--dir', folder, '--recount-sample', str(effective_sample), '--qwen-tokenizer', tokenizer]
                       if effective_sample < 1.0
                       else ['--dir', folder, '--recount-all', '--qwen-tokenizer', tokenizer])
        for script, args in [('lt_qc.py', qc_args),
                             ('finalize.py', [folder]),
                             ('lt_verify.py', verify_args)]:
            proc = subprocess.run([sys.executable, '-B', pack / script, *args],
                                  capture_output=True, text=True)
            if script == 'lt_verify.py':
                verify_stdout = (proc.stdout or '') + (proc.stderr or '')
            if proc.returncode != 0:
                compat = None
                if script == 'lt_verify.py' and stats.get('language_share'):
                    compat = check_language_compatibility(stats['language_share'], verify_stdout)
                detail = f'{script} failed (exit {proc.returncode})'
                if compat and compat['non_programming_exceeds_80'] and compat['procurement_dual_denom_passed']:
                    detail += '; ' + compat['external_lang_gate_note']
                raise RuntimeError(detail + ': ' + ((proc.stdout or '') + (proc.stderr or ''))[-1000:])
            # Append §8 monitoring section AFTER lt_qc.py generates qc_report and BEFORE
            # finalize.py computes manifest.csv and SHA256SUMS so all checksums match.
            if script == 'lt_qc.py':
                for report_name in [n for n in names if n.startswith('qc_report')]:
                    report_path = folder / report_name
                    if report_path.is_file():
                        with report_path.open('a', encoding='utf-8') as stream:
                            stream.write('\n' + delivery.monitoring_markdown(stats))
        if set(names) != {p.name for p in folder.iterdir()}:
            raise ValueError('Finalized package differs from file list')
        # The external checks can take minutes. A hold or a new comparison
        # during that interval must still prevent publication of this copy.
        current = delivery.batch_row(store, batch)
        if current['status'] != 'internal_verified':
            raise ValueError('Quality decision changed during reference checks')
        for _ in delivery.qualified_sources(store, delivery.mappings(store, current['batch_id'])):
            pass
        if repo_policy.grouped():
            repo_groups.require_complete(store,
                [m['item_id'] for m in delivery.mappings(store, current['batch_id'])], batch_id=current['batch_id'])
            standard_materials(folder, names)
        folder.rename(target)
    return target


@repo_policy.grouped_command
def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--internal', action='store_true', help='Historical internal diagnostic export')
    parser.add_argument('--batch', required=True)
    parser.add_argument('--output', required=True, type=Path, help='Parent directory of the new dataset')
    parser.add_argument('--first-part', type=int, default=1)
    parser.add_argument('--fast', action='store_true',
                        help='Skip redundant recount/rebuild and sample lt_qc/lt_verify token recounts')
    parser.add_argument('--recount-sample', type=float, default=None,
                        help='Sampling rate in (0, 1] for lt_verify.py and lt_qc.py --exact-n')
    parser.add_argument('--qc-jobs', type=int, default=None,
                        help='Parallel worker count for lt_qc.py --jobs')
    args = parser.parse_args(argv)
    if args.internal:
        os.environ['DATACOLLECT_GROUPED'] = '0'
    with closing(Store()) as db:
        print(export(db, args.batch, args.output, args.first_part,
                     fast=args.fast, recount_sample=args.recount_sample, qc_jobs=args.qc_jobs))


if __name__ == '__main__':
    main()
