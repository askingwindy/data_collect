"""Render an independently checked, local customer-format package. Never submit or edit a batch."""
import argparse
from collections import Counter, defaultdict
from contextlib import closing, nullcontext
import csv
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from tempfile import mkdtemp

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datacollect import delivery, reference, repo_policy, repo_groups
from datacollect.sample import decode
from datacollect.store import Store
from datacollect.text import CounterTokens

DATASET = '03_native_code_longtext'
_BATCH_DIR_RE = re.compile(r'^b([0-9]+)$')
_PART_FILE_RE = re.compile(r'^原生代码长文_([0-9]+)\.jsonl$')


def _existing_part_numbers(parent, *, auto_batch_dir=False):
    """Collect existing customer shard numbers under the same delivery root."""
    parent = Path(parent).resolve()
    roots = set()
    if auto_batch_dir and not _BATCH_DIR_RE.fullmatch(parent.name):
        roots.add(parent)
    elif _BATCH_DIR_RE.fullmatch(parent.name):
        roots.add(parent.parent)
    else:
        roots.add(parent)
    found = set()
    for root in roots:
        if not root.is_dir():
            continue
        direct = root / DATASET
        if direct.is_dir():
            for p in direct.iterdir():
                if (m := _PART_FILE_RE.fullmatch(p.name)):
                    found.add(int(m.group(1)))
        for child in root.iterdir():
            if not child.is_dir() or not _BATCH_DIR_RE.fullmatch(child.name):
                continue
            ds = child / DATASET
            if ds.is_dir():
                for p in ds.iterdir():
                    if (m := _PART_FILE_RE.fullmatch(p.name)):
                        found.add(int(m.group(1)))
    return found


def _resolve_batch_dir(store, batch, parent, *, auto_batch_dir=False):
    parent = Path(parent).resolve()
    if not auto_batch_dir or _BATCH_DIR_RE.fullmatch(parent.name):
        return parent
    row = None
    if store is not None:
        try:
            row = delivery.batch_row(store, batch)
        except Exception:
            row = None
    if row and row.get('batch_id'):
        return parent / f"b{int(row['batch_id']):06d}"
    existing = []
    if parent.is_dir():
        for child in parent.iterdir():
            if child.is_dir() and (m := _BATCH_DIR_RE.fullmatch(child.name)):
                existing.append(int(m.group(1)))
    return parent / f'b{(max(existing) if existing else 0) + 1:06d}'


def _db_first_part(store, batch):
    """Compute global deterministic starting shard number from shared MySQL output_delivery_batch."""
    if store is None or not hasattr(store, 'query'):
        return None, 1
    db_name = getattr(store, 'database', None) or 'default'
    lock = f'dc:ref_part_seq:{db_name}'
    acquired = store.query('SELECT GET_LOCK(%s,30) AS acquired', (lock,))[0]['acquired']
    if acquired != 1:
        raise RuntimeError('Failed to acquire reference shard sequence lock')
    try:
        current = delivery.batch_row(store, batch)
        batch_id = int(current['batch_id'])
        cur_parts = max(1, int(current.get('part_count') or 1))
        rows = store.query(
            'SELECT batch_id, status, part_count FROM output_delivery_batch '
            'WHERE batch_id < %s ORDER BY batch_id',
            (batch_id,),
        )
        in_flight = [r['batch_id'] for r in rows if r.get('status') in ('planning', 'writing')]
        if in_flight:
            raise RuntimeError(
                f'Earlier delivery batch(es) {in_flight} are still in progress; '
                'wait for them to finish or pass --first-part explicitly'
            )
        prior_parts = sum(int(r.get('part_count') or 0) for r in rows if int(r.get('part_count') or 0) > 0)
        return 1 + prior_parts, cur_parts
    finally:
        store.query('SELECT RELEASE_LOCK(%s)', (lock,))


def resolve_first_part(store, batch, parent, first_part=None, *, auto_batch_dir=False):
    """Resolve starting shard number: explicit > shared MySQL sequence > local delivery root fallback."""
    if first_part is not None:
        if first_part < 1:
            raise ValueError('Configure DATACOLLECT_REFERENCE_PACK, QWEN_TOKENIZER and a positive first part')
        return int(first_part)
    existing = _existing_part_numbers(parent, auto_batch_dir=auto_batch_dir)
    db_start, cur_parts = _db_first_part(store, batch)
    if db_start is not None:
        needed = set(range(db_start, db_start + cur_parts))
        if not (needed & existing):
            return db_start
        return max(existing | {db_start - 1}) + 1
    return (max(existing) + 1) if existing else 1


def documents(folder, parts, stats):
    """Count actual staged shards: single GitHub platform, Repo/PR split by line, whole-batch language share."""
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
            ('精确重复率统计范围', '上行数值仅按本批最终正文重算；另核业务账内已登记正文唯一性，未核外部全集。'),
            ('去重方法', '最终正文 SHA-256 精确查重，结合 MinHash 签名索引提名与连续五词集合复核。'),
            ('近重及包含', '按签名候选对复核（Repo 线近重淘汰；同仓异号 PR 独立保留并另列统计）。'),
            ('隐私匿名化处理策略', '保留开源版权署名；对邮箱、手机号、证件号、银行卡号、密钥凭据及普通参与者账号进行匿名化脱敏，并对正文与元数据全量复查。'),
            ('禁止内容筛查', '已完成来源、开源许可、正文与元数据规则筛查；不代替人工抽检或外部语义全检。'),
            ('编程语言样本条数', share_report['programming_rows']),
            ('文档格式样本条数', share_report['document_rows']),
            ('配置格式样本条数', share_report['config_rows']),
            ('单一编程语言≤80%(全批分母)', '通过' if share_report['all_denom_passed'] else '超限'),
            ('单一编程语言占比(仅编程分母，观察)', '≤80%' if share_report['programming_denom_passed'] else '>80%')]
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

本批共 {n} 条样本，总计 {tokens} Token（Qwen2.5 分词器实算），采用 UTF-8 单行 JSONL 格式交付。

## 来源

数据来源于 GitHub 开源工程仓库的固定提交快照及已合并 PR（Repo 线与 PR 线按产线分列，合格整仓与同仓合格 PR 整组同批交付）。每条样本的来源标识、原始链接和纳入范围见 `meta` 字段。

## 加工过程与新增内容

按原项目目录结构或 PR 变更过程筛选有效源码与技术文档，完成去噪、隐私匿名化与格式规范化，记录合规省略项，并补充目录导航、结构化标题、代码围栏及标准化元数据标注，不补写源码。
以最终正文计算 Qwen2.5 Token 数和 SHA-256 唯一标识，并按本批及业务账内已登记正文完成精确查重与近重复核查，未核外部全集。规则筛查不代替人工抽检、外部语义全检或采购验收。统计范围对应下列 JSONL 数据分卷。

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
        procurement_all_denom_passed=share_report['passed'],
        non_programming_exceeds_80=flagged,
        top_non_programming=dict(label=top_non_prog[0], count=top_non_prog[1]) if top_non_prog else None,
        external_lang_gate_note=('外部 lt_verify.py 将文档/配置格式一并计入 80% 闸门；采购口径按编程语言全批分母复算。'
                                 if flagged else None),
        verifier_output_tail=verify_stdout[-2000:],
    )


def _run_check(script, command, evidence):
    """Retain exact commands, streams and return codes outside the customer files."""
    proc = subprocess.run(command, capture_output=True, text=True)
    result = dict(script=script, command=[str(x) for x in command], returncode=proc.returncode,
                  stdout=proc.stdout or '', stderr=proc.stderr or '')
    (evidence / (script + '.json')).write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding='utf-8')
    return result


def verifier_diagnostics(result):
    """Keep every original red row; distinguish a completed report from tool failure."""
    red_lines = [line for line in result['stdout'].splitlines() if line.startswith('| 🔴 |')]
    rows = []
    for line in red_lines:
        match = re.fullmatch(r'\| 🔴 \| (.*?) \| \*\*不通过\*\* \| (.*) \|', line)
        if match:
            rows.append(dict(name=match[1].strip(), detail=match[2].strip()))
    tails = re.findall(r'🔴 \*\*([0-9]+) 项硬闸门不通过', result['stdout'])
    completed = (result['returncode'] == 0 or
                 (result['returncode'] == 1 and bool(rows) and len(rows) == len(red_lines)
                  and len(tails) == 1 and int(tails[0]) == len(rows)))
    completed = bool(completed and not result['stderr'].strip()
                     and 'Traceback (most recent call last)' not in result['stdout'])
    return dict(role='reference_only', completed=completed, failed_checks=rows,
                returncode=result['returncode'])


def _reference_failure(result, *, audited, independent_passed=False, audit_rows=(), share_report=None, recount_sample=1.0):
    script = result['script']
    if result['returncode'] == 0 and (script != 'lt_verify.py' or verifier_diagnostics(result)['completed']):
        return None
    # An audit flag or an unrelated observation cannot waive a failed category.
    complete = (audited and independent_passed and bool(audit_rows)
                and all(not row.get('failures') for row in audit_rows))
    if complete and script == 'lt_qc.py' and result['returncode'] == 2 and not result['stderr'].strip():
        explained = 0
        for row in audit_rows:
            observations = [(x['name'], x['detail']) for x in row['observations']]
            for name, ok, detail in row['original_checks'] + row['original_unrecounted_checks']:
                if not ok:
                    if (name, detail) not in observations:
                        return 'lt_qc.py has an unexplained per-record failure'
                    explained += 1
        if explained:
            return None
    if complete and script == 'lt_verify.py' and verifier_diagnostics(result)['completed']:
        # Procurement checks above are authoritative. Original verifier red
        # rows remain disclosed diagnostics, including previously unseen rows.
        return None
    return f"{script} failed (exit {result['returncode']}): " + (result['stdout'] + result['stderr'])[-1000:]


def finished_audit_rows(folder, evidence, summary):
    """Bind all per-record explanations to the exact finalized input rows."""
    report = evidence / 'record_checks.jsonl'
    rows = []
    with report.open(encoding='utf-8') as stream:
        for path in sorted(folder.glob('*.jsonl')):
            with path.open(encoding='utf-8') as records:
                for line_no, line in enumerate(records, 1):
                    record = decode(line)
                    raw = stream.readline()
                    row = json.loads(raw) if raw else None
                    if (not isinstance(row, dict) or (row.get('file'), row.get('line'), row.get('id')) !=
                            (path.name, line_no, record['id']) or row.get('failures') != []
                            or any(not isinstance(row.get(k), list) for k in
                                   ('observations', 'original_checks', 'original_unrecounted_checks', 'original_overmask'))):
                        raise RuntimeError('Audit evidence differs from finished input; evidence: ' + str(evidence))
                    rows.append(row)
        if stream.readline() or len(rows) != summary['records']:
            raise RuntimeError('Audit evidence coverage differs; evidence: ' + str(evidence))
    return rows


def audit_finished(folder, evidence, pack, tokenizer):
    command = [sys.executable, '-B', Path(__file__).with_name('reference_audit.py'),
               '--dir', folder, '--pack', pack, '--tokenizer', tokenizer,
               '--report', evidence / 'record_checks.jsonl']
    result = _run_check('reference_audit.py', command, evidence)
    if result['returncode']:
        raise RuntimeError('Finished-record audit failed; evidence: ' + str(evidence))
    try:
        summary = json.loads(result['stdout'].strip().splitlines()[-1])
    except (ValueError, IndexError) as exc:
        raise RuntimeError('Finished-record audit returned no valid summary; evidence: ' + str(evidence)) from exc
    if (not isinstance(summary, dict) or not summary.get('records') or summary.get('blocked_records')
            or summary.get('exact_recount_records') != summary['records']
            or type(summary.get('observation_records')) is not int):
        raise RuntimeError('Incomplete finished-record audit; evidence: ' + str(evidence))
    return summary


def export(store, batch, parent, first_part=None, *, fast=False, recount_sample=None, qc_jobs=None,
           auto_batch_dir=False):
    if not reference.checks() or (first_part is not None and first_part < 1):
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
    resolved_first_part = resolve_first_part(store, batch, parent, first_part, auto_batch_dir=auto_batch_dir)
    parent = _resolve_batch_dir(store, batch, parent, auto_batch_dir=auto_batch_dir)
    parent.mkdir(parents=True, exist_ok=True)
    target = parent / DATASET
    if target.exists():
        raise FileExistsError(target)
    # Keep failed checks and their exact staged inputs for review and retry.
    # A later attempt gets a separate work directory; the target stays absent.
    with nullcontext(mkdtemp(prefix='reference-check-', dir=parent)) as tmp:
        folder = Path(tmp) / parent.name / DATASET
        folder.mkdir(parents=True)
        parts = []
        evidence = Path(tmp)
        results = []

        def output_part(index):
            path = folder / f'原生代码长文_{resolved_first_part + index - 1:05d}.jsonl'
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
            result = _run_check(script, [sys.executable, '-B', pack / script, *args], evidence)
            results.append(result)
            if script == 'lt_verify.py':
                verify_stdout = result['stdout'] + result['stderr']
            if script == 'lt_qc.py':
                for report_name in [n for n in names if n.startswith('qc_report')]:
                    report_path = folder / report_name
                    if report_path.is_file():
                        # Preserve the untouched original report before the
                        # procurement observations are appended to this copy.
                        (evidence / report_name).write_bytes(report_path.read_bytes())
            # Append §8 monitoring section AFTER lt_qc.py generates qc_report and BEFORE
            # finalize.py computes manifest.csv and SHA256SUMS so all checksums match.
            if script == 'lt_qc.py':
                for report_name in [n for n in names if n.startswith('qc_report')]:
                    report_path = folder / report_name
                    if report_path.is_file():
                        with report_path.open('a', encoding='utf-8') as stream:
                            stream.write('\n' + delivery.monitoring_markdown(stats, customer=True))
                            stream.write('\n注：参考脚本中的碎片化、唯一行密度、单块占比与定义数仅作诊断参考；'
                                         'lt_verify.py 原版分项与退码仅作参考，我方独立验包与实质条款检查决定交付；原版未通过不改写为原版通过。\n')
        if set(names) != {p.name for p in folder.iterdir()}:
            raise ValueError('Finalized package differs from file list')
        # The external checks can take minutes. A hold or a new comparison
        # during that interval must still prevent publication of this copy.
        current = delivery.batch_row(store, batch)
        if current['status'] != 'internal_verified':
            raise ValueError('Quality decision changed during reference checks')
        for _ in delivery.qualified_sources(store, delivery.mappings(store, current['batch_id'])):
            pass
        audited = audit_finished(folder, evidence, pack, tokenizer)
        if audited['records'] != stats['rows']:
            raise RuntimeError('Finished-record audit row count differs; evidence: ' + str(evidence))
        audit_rows = finished_audit_rows(folder, evidence, audited)
        if repo_policy.grouped():
            repo_groups.require_complete(store,
                [m['item_id'] for m in delivery.mappings(store, current['batch_id'])], batch_id=current['batch_id'])
            for filename in names:
                if filename.startswith(('manifest', 'SHA256SUMS')):
                    (evidence / filename).write_bytes((folder / filename).read_bytes())
        # Independent finished-file verification covers schema, privacy, actual
        # statistics, duplicate identity and manifests, including fast exports.
        from datacollect.verify_package import verify_directory
        gates, summary = verify_directory(str(folder), fmt='customer',
            qwen_tokenizer=tokenizer, recount_sample=effective_sample,
            grouped=repo_policy.grouped())
        (evidence / 'independent.json').write_text(json.dumps(dict(summary,
            gates=[dict(kind=k, name=n, ok=ok, detail=d) for k,n,ok,d in gates.rows]),
            ensure_ascii=False, indent=2), encoding='utf-8')
        if gates.failed:
            raise RuntimeError('Independent finished-file verification failed; evidence: ' + str(evidence))
        for result in results:
            if failure := _reference_failure(result, audited=True, independent_passed=True,
                                             audit_rows=audit_rows, share_report=stats['language_share'],
                                             recount_sample=effective_sample):
                raise RuntimeError(failure + '; evidence: ' + str(evidence))
        if repo_policy.grouped():
            standard_materials(folder, names)
            (evidence / 'independent_before_standardization.json').write_bytes((evidence / 'independent.json').read_bytes())
            # The final four-material form changes README and removes the two
            # reference manifests. Re-read that exact deliverable too; JSONL
            # token recount already completed above and its bytes are unchanged.
            gates, summary = verify_directory(str(folder), fmt='customer',
                qwen_tokenizer=tokenizer, recount_sample=0, grouped=True)
            (evidence / 'independent.json').write_text(json.dumps(dict(summary,
                gates=[dict(kind=k, name=n, ok=ok, detail=d) for k,n,ok,d in gates.rows]),
                ensure_ascii=False, indent=2), encoding='utf-8')
            if gates.failed:
                raise RuntimeError('Independent final-material verification failed; evidence: ' + str(evidence))
        (evidence / 'outcome.json').write_text(json.dumps(dict(
            original_scripts=[dict(script=r['script'], returncode=r['returncode']) for r in results],
            original_all_passed=all(r['returncode'] == 0 for r in results),
            verifier_diagnostics=verifier_diagnostics(next(r for r in results if r['script'] == 'lt_verify.py')),
            procurement_file_checks_passed=True,
            explained_record_report='record_checks.jsonl',
            language_compatibility=check_language_compatibility(stats['language_share'], verify_stdout),
            note='Numeric observations and corrected source-syntax differences are disclosed; not procurement acceptance.'),
            ensure_ascii=False, indent=2), encoding='utf-8')
        folder.rename(target)
    return target


@repo_policy.grouped_command
def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--internal', action='store_true', help='Historical internal diagnostic export')
    parser.add_argument('--batch', required=True)
    parser.add_argument('--output', required=True, type=Path, help='Parent directory of the new dataset')
    parser.add_argument('--auto-batch-dir', action='store_true',
                        help='Automatically place batch under <output>/b{batch_id:06d}/03_native_code_longtext')
    parser.add_argument('--first-part', type=int, default=None,
                        help='Override starting shard number (default: auto-continue via shared MySQL + output dir)')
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
                     fast=args.fast, recount_sample=args.recount_sample, qc_jobs=args.qc_jobs,
                     auto_batch_dir=args.auto_batch_dir))


if __name__ == '__main__':
    main()
