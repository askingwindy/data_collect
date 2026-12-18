#!/usr/bin/env python3
"""Read-only final-body quality and literal-overlap evidence, never acceptance decisions."""
import argparse
import csv
import json
import sys
import time
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datacollect.screening import (SOURCE_LINK_KINDS, Candidate, compare_candidate_pair, evaluation_counts, external_comparison,
                                   inspect_quality, known_case_validation, retrieve_source_pairs)
from datacollect.store import ROOT, WORK, Store
from datacollect.text import CounterTokens


# Labels from the reviewed development set, used only AFTER content screening.
# The screening module receives no IDs or filenames as classification features.
DEVELOPMENT = {
    'numeric_tables': {'ids': [233, 260], 'expected_rule': 'numeric_table_dominance'},
    'dense_data_with_logic_or_tests': {'ids': [261, 262], 'expected_rule': 'numeric_table_dominance'},
    'documentation_registration': {'ids': [194, 196], 'expected_rule': 'documentation_registration'},
    'general_engineering_control': {'ids': [1, 2, 3, 5, 6, 7, 122, 123, 124, 125, 126, 127, 128, 129,
                                           130, 131, 132, 195, 197, 234, 284, 285, 286, 287, 288, 293, 294],
                                    'expected_rule': None},
}


def iter_mysql_candidates(errors, stats):
    # Page only metadata; the original rows remain on a single read-only snapshot.
    store = Store()
    try:
        if store.simulation:
            raise ValueError('Screening real sources cannot use the isolated engine test database')
        store.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ')
        store.query('START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY')
        last = 0
        while True:
            rows = store.query('SELECT item_id,source_id,channel,kind,native_key,primary_language,token_count,status,text_location,text_bytes,line_breaks '
                               'FROM data_candidate JOIN data_source_registry USING(source_id) WHERE sample_group<>%s AND channel<>%s '
                               'AND (kind=%s OR (kind=%s AND channel=%s AND project=%s)) AND token_count>=32768 AND item_id>%s '
                               'ORDER BY item_id LIMIT 256', ('test', b'Test', b'code', b'standard', b'RFC Editor', b'IETF RFC', last))
            stats['selected'] += len(rows)
            for row in rows:
                ref = f'item:{row["item_id"]}'
                is_rfc = row['kind'] == 'standard'
                if is_rfc:
                    stats['rfc_selected'] = stats.get('rfc_selected', 0) + 1
                if not row['text_location']:
                    errors.append(dict(ref=ref, reason='missing_final_text_location'))
                    continue
                try:
                    data = Path(row['text_location']).read_bytes()
                    text = data.decode('utf-8', errors='strict')
                    if not text.strip():
                        raise ValueError('empty')
                    path = row['native_key']
                    if isinstance(path, bytes):
                        path = path.decode('utf-8', errors='strict')
                    if len(data) != row['text_bytes'] or text.count('\n') != row['line_breaks']:
                        errors.append(dict(ref=ref, reason='stored_byte_or_LF_count_differs_from_current_final_file'))
                except (OSError, UnicodeError, ValueError) as exc:
                    errors.append(dict(ref=ref, reason='final_body_read_failed', error_type=type(exc).__name__))
                    continue
                del data
                stats['read'] += 1
                if is_rfc:
                    stats['rfc_read'] = stats.get('rfc_read', 0) + 1
                yield Candidate(ref, text, dict(kind='mysql_rfc' if is_rfc else 'mysql_code', source_id=row['source_id'],
                                                channel=row['channel'], primary_language=row['primary_language']),
                                row['token_count'], row['status'], native_path=path)
            if len(rows) < 256:
                break
            last = rows[-1]['item_id']
    finally:
        store.conn.rollback()
        store.close()


def mysql_candidates():
    errors, stats = [], Counter()
    return list(iter_mysql_candidates(errors, stats)), errors, stats['selected']


def iter_document_candidates(directories, tokenizer, errors, inputs):
    counter = None
    seen = set()
    for directory_no, directory in enumerate(directories, 1):
        directory = directory.resolve()
        files = sorted(directory.rglob('*.clean.txt')) if directory.is_dir() else []
        inputs.append(dict(directory_index=directory_no, exists=directory.is_dir(), matching_files=len(files)))
        if not directory.is_dir():
            errors.append(dict(directory_index=directory_no, reason='optional_document_directory_missing'))
        for file_no, path in enumerate(files, 1):
            ref = f'document:{directory_no}:{file_no}'
            if path.resolve() in seen:
                continue
            seen.add(path.resolve())
            try:
                text = path.read_bytes().decode('utf-8', errors='strict')
                if not text.strip():
                    raise ValueError('empty')
                if counter is None:
                    counter = CounterTokens(tokenizer)
                tokens = counter.count(text)
            except (OSError, UnicodeError, ValueError) as exc:
                errors.append(dict(ref=ref, reason='document_read_or_count_failed', error_type=type(exc).__name__))
                continue
            yield Candidate(ref, text,
                            dict(kind='local_document', directory_index=directory_no, sorted_file_index=file_no,
                                 relative_file=(path.relative_to(ROOT) if path.is_relative_to(ROOT)
                                                else path.relative_to(directory)).as_posix()),
                            tokens, 'external_document_not_registered')


def document_candidates(directories, tokenizer):
    errors, inputs = [], []
    return list(iter_document_candidates(directories, tokenizer, errors, inputs)), errors, inputs


def iter_source_links(path):
    """Read caller-provided provenance nominations; never include receipt locators in reports."""
    with path.open(encoding='utf-8-sig', newline='') as source:
        reader = csv.DictReader(source)
        columns = ('left', 'right', 'basis', 'evidence')
        if not set(columns).issubset(reader.fieldnames or ()):
            raise ValueError('Source links CSV requires left,right,basis,evidence')
        for row in reader:
            left, right, basis, evidence = (str(row[k] or '').strip() for k in columns)
            if not left or not right or left == right or basis not in SOURCE_LINK_KINDS or not evidence:
                raise ValueError(f'Invalid source relationship at CSV line {reader.line_num}')
            yield left, right, basis


def independent_pair_validation(path, overlap, mapped, load):
    """Score only supplied independent pair labels, without treating missing input as a miss."""
    exact_group = {ref: n for n, entry in enumerate(overlap['exact_groups'])
                   for ref in entry['members']}
    evidence = {tuple(sorted((p['left'], p['right']))) for p in overlap['pairs']
                if p['context_evidence']['large_logic_overlap']}
    evidence.update(tuple(sorted((p['left'], p['right']))) for p in mapped['pairs'] if p['action'] == 'review_only'
                    and any(not reason.startswith('supplied_') for reason in p['reasons']))
    seen, skipped, automatic, supplied = set(), [], [], []
    with path.open(encoding='utf-8-sig', newline='') as source:
        reader = csv.DictReader(source)
        if not {'left', 'right', 'label', 'reviewer', 'basis'}.issubset(reader.fieldnames or ()):
            raise ValueError('Pair label CSV requires left,right,label,reviewer,basis')
        for row in reader:
            left, right, label = (str(row[k] or '').strip() for k in ('left', 'right', 'label'))
            key = tuple(sorted((left, right)))
            if not left or not right or left == right or key in seen or label not in ('near', 'distinct', 'unresolved', ''):
                raise ValueError(f'Invalid or duplicate pair label at CSV line {reader.line_num}')
            seen.add(key)
            if label in ('unresolved', ''):
                skipped.append(dict(line=reader.line_num, reason='not_labelled'))
                continue
            if not all(str(row[k] or '').strip() for k in ('reviewer', 'basis')):
                raise ValueError(f'Resolved pair label requires reviewer and basis at CSV line {reader.line_num}')
            try:
                left_candidate, right_candidate = load(left), load(right)
            except KeyError:
                skipped.append(dict(line=reader.line_num, reason='body_not_available'))
                continue
            case = dict(left=key[0], right=key[1], expected=(label == 'near'))
            auto_hit = key in evidence or left in exact_group and exact_group[left] == exact_group.get(right)
            pair_hit = compare_candidate_pair(left_candidate, right_candidate)['body_relationship_evidence']
            automatic.append(dict(case, detected=auto_hit))
            supplied.append(dict(case, detected=pair_hit))
    scope = ('Caller-supplied labelled pairs with both bodies available; reviewer/basis presence recorded, '
             'label independence is not verified; not a corpus estimate or acceptance finding')
    return dict(label_rows=len(seen), assessed_pairs=len(automatic), skipped=skipped,
                label_provenance='caller_supplied_reviewer_and_basis_not_independently_verified',
                excludes_supplied_source_links_from_automatic_retrieval=True,
                automatic_retrieval=evaluation_counts(automatic, scope=scope),
                supplied_pair_recognition=evaluation_counts(supplied, scope=scope))


def development_validation(quality, overlap):
    by_ref = {r['ref']: r for r in quality if r['source']['kind'] == 'mysql_code'}
    groups = {}
    for name, definition in DEVELOPMENT.items():
        present = [i for i in definition['ids'] if f'item:{i}' in by_ref]
        hits = [i for i in present if by_ref[f'item:{i}']['findings']]
        expected = definition['expected_rule']
        expected_hits = [i for i in present if expected and any(f['rule'] == expected for f in by_ref[f'item:{i}']['findings'])]
        groups[name] = dict(expected_items=len(definition['ids']), present_ids=present,
                           missing_ids=[i for i in definition['ids'] if i not in present], any_rule_hit_ids=hits,
                           expected_rule=expected, expected_rule_hit_ids=expected_hits,
                           expected_rule_missed_ids=[i for i in present if expected and i not in expected_hits])
    known_local = []
    for a, b, left_range, right_range in [(1, 2, [15189, 15208], [5397, 5416]), (293, 294, [1, 26], [1, 26])]:
        pair = next((p for p in overlap['pairs'] if p['left'] == f'item:{a}' and p['right'] == f'item:{b}'
                     and p['left'] in by_ref and p['right'] in by_ref), None)
        matching = [] if pair is None else [block for block in pair['blocks']
                    if block['left'][0] <= left_range[0] and block['left'][1] >= left_range[1]
                    and block['right'][0] <= right_range[0] and block['right'][1] >= right_range[1]
                    and block['right'][0] - block['left'][0] == right_range[0] - left_range[0]]
        known_local.append(dict(items=[a, b], expected_known_run_lines=left_range[1] - left_range[0] + 1,
                                expected_left_range=left_range, expected_right_range=right_range,
                                found=bool(matching),
                                actual_relation=pair['relation'] if pair else None,
                                whole_text_claimed=False,
                                matching_blocks=matching))
    return dict(groups=groups, known_local_shared_cases=known_local,
                note='Development annotations are review suggestions; engineering-control hits require inspection, not automatic false-positive/rejection labels')


def cohort_statistics(quality):
    development_ids = {i for group in DEVELOPMENT.values() for i in group['ids']}
    groups = {}
    for row in quality:
        if row['ref'].startswith('document:'):
            cohort = 'external_documents'
        elif row.get('source', {}).get('kind') == 'mysql_rfc':
            cohort = 'mysql_rfc_unlabelled'
        else:
            item_id = int(row['ref'].split(':')[1])
            cohort = ('initial_33_development' if item_id in development_ids else
                      'new_code_after_301_unlabelled' if item_id > 301 else 'other_historical_code_unlabelled')
        group = groups.setdefault(cohort, dict(objects=0, objects_with_suggestions=0, rule_counts=Counter(), refs=[]))
        group['objects'] += 1
        group['objects_with_suggestions'] += bool(row['findings'])
        group['rule_counts'].update(f['rule'] for f in row['findings'])
        group['refs'].append(row['ref'])
    return groups


def write_json(path, value):
    with path.open('w', encoding='utf-8') as target:
        json.dump(value, target, ensure_ascii=False, indent=2)
        target.write('\n')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, default=WORK / 'validation/screening-dev')
    parser.add_argument('--documents', action='append', type=Path, help='Repeatable directories of *.clean.txt; default standards and validation/documents')
    parser.add_argument('--tokenizer', type=Path, default=WORK / 'models/qwen2.5.json')
    parser.add_argument('--documents-only', action='store_true', help='Do not open the MySQL ledger')
    parser.add_argument('--scratch-dir', type=Path, help='Existing local scratch directory for temporary original-line index')
    parser.add_argument('--pair-labels', type=Path, help='Label CSV with left,right,label,reviewer,basis (near, distinct, unresolved)')
    parser.add_argument('--source-links', type=Path, help='Source nominations CSV (left,right,basis,evidence)')
    args = parser.parse_args()
    started = time.perf_counter()
    errors, document_inputs, quality = [], [], []
    stats = Counter()

    def candidates():
        if not args.documents_only:
            yield from iter_mysql_candidates(errors, stats)
        yield from iter_document_candidates(
            args.documents if args.documents is not None else [WORK / 'standards', WORK / 'validation/documents'],
            args.tokenizer, errors, document_inputs)

    def inspected():
        for candidate in candidates():
            quality.append(inspect_quality(candidate))
            yield candidate

    with external_comparison(inspected(), separate_context=True, scratch_dir=args.scratch_dir) as (overlap, members, load):
        mapped = retrieve_source_pairs(members, load=load,
                                       source_links=iter_source_links(args.source_links) if args.source_links else ())
        independent = (independent_pair_validation(args.pair_labels, overlap, mapped, load)
                       if args.pair_labels else None)
    n_documents = len(members) - stats['read']
    controls = known_case_validation()
    development = development_validation(quality, overlap)
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=True)
    summary = dict(scope='read_only_internal_screening_suggestions', mysql_rows_selected=stats['selected'],
                   mysql_bodies_read=stats['read'], local_documents_read=n_documents,
                   mysql_rfc_rows_selected=stats['rfc_selected'], mysql_rfc_bodies_read=stats['rfc_read'],
                   document_inputs=document_inputs, objects_screened=len(members),
                   objects_with_quality_suggestions=sum(bool(r['findings']) for r in quality),
                   rule_counts=dict(Counter(f['rule'] for r in quality for f in r['findings'])),
                   cohorts=cohort_statistics(quality),
                   exact_groups=len(overlap['exact_groups']), reported_overlap_pairs=len(overlap['pairs']),
                   suspected_large_shared_pairs=sum(p['relation'] == 'suspected_large_shared_body' for p in overlap['pairs']),
                   frequent_large_shared_groups=sum(g['large_shared_content_evidence'] for g in overlap['common_context_groups']),
                   source_pairs_assessed=mapped['assessed_pairs'], source_pairs_mapped=mapped['mapped_review_suggestions'],
                   overlap_statistics=overlap['statistics'], known_case_hits=controls['actual_hits'],
                   known_case_true_positive_hits=controls['true_positive_hits'],
                   known_case_false_positives=controls['false_positives'], known_case_misses=controls['misses'],
                   errors=errors, elapsed_s=time.perf_counter() - started,
                   database_writes=0, network_requests=0, originals_executed=False,
                   automatically_rejected=0, quality_accepted=0,
                   privacy='No original body, snippets, URLs, project/account names, author names or absolute filesystem paths are written to reports; local documents use relative file locators',
                   token_counts='MySQL source counts inherited, document final texts freshly counted with local tokenizer; not acceptance',
                   source_locator='item:N maps to MySQL item_id/source_id; document:D:F includes its relative_file path, directory input D and sorted file position F')
    write_json(output / 'quality.json', quality)
    write_json(output / 'overlap.json', overlap)
    write_json(output / 'source-pairs.json', mapped)
    write_json(output / 'validation.json', dict(development=development, synthetic=controls, independent=independent))
    write_json(output / 'summary.json', summary)
    readme = ['# 只读质量与近重复筛查\n\n',
              '全部结果仅建议人工复核，不自动拒收、不标质检通过，不改原文或数据库。报告不附正文、账户、网址或个人信息。\n\n',
              f'实际读取源码 {stats["read"] - stats["rfc_read"]} 条、RFC {stats["rfc_read"]} 条、外部文档 {n_documents} 条。质量规则命中 {summary["objects_with_quality_suggestions"]} 条。\n',
              f'全文相同组 {summary["exact_groups"]}，连续原文重合对 {summary["reported_overlap_pairs"]}，疑似大段同文对 {summary["suspected_large_shared_pairs"]}。\n',
              'quality.json 提供规则、原始计数和行号；overlap.json 提供双方相同行段、其余差异行段、来源编号及组规模。差异区间是未被所报连续块覆盖的行段，不能推断每行均无其他重合。\n',
              '公共/多次出现的原文行单列组，不展开组内全部两两比对；连接组不代表重复等价类。无规则命中不表示质量通过。\n\n',
              f'合成对照共提示 {controls["actual_hits"]}，其中应复核关联命中 {controls["true_positive_hits"]}、误报 {controls["false_positives"]}；另漏检 {controls["misses"]}。详见 validation.json，不能估计全库误差率。\n',
              '大面积改名、改写、换行/缩进变化可能漏检；较长模板可误触发大段同文复核提示；没有任何自动整篇判重或拒收。当前行段规则不是采购方相似度算法，也未完成近重复验收。\n\n',
              '开发集分组仅供核对。MySQL 读取非测试组达 32768 Token 的源码及 RFC Editor 的 IETF RFC 标准，含历史状态。RFC 非空行按原文比较，不推断标识符改名。\n',
              'item:N 定位数据库原件；document:D:F 同时保留 relative_file 相对文件路径，以便新增文件改变排序后仍可定位原件。不输出绝对路径或含个人账户的原始出处字段。\n',
              '脚本：scripts/screen_candidates.py；指定数据库环境后可用 --documents 多次增加目录、--output 写入其他 work/ 子目录。\n',
              f'读取失败或目录缺失 {len(errors)} 项在 summary.json 保留，其他独立对象继续。耗时 {summary["elapsed_s"]:.3f} 秒。\n']
    readme.append('全批字面行与配对索引在本机临时目录，正文逐件或逐对读取；报告元数据随证据量增长。\n')
    readme.append('--pair-labels 对已标注对要求 reviewer、basis；独立性仍需人工核实。缺正文和未标注不计指标，手工来源指定配对不计自动召回。\n')
    readme.append('source-pairs.json 将原路径或 --source-links 提供的候选与原文及改名证据分开；两者都不能单独判重。\n')
    readme.append('\n## 开发对照及新对象分开统计\n\n')
    for name, group in development['groups'].items():
        readme.append(f'{name}：实际 {len(group["present_ids"])} 条，任意规则命中 {len(group["any_rule_hit_ids"])} 条；'
                      f'指定规则 {group["expected_rule"]} 命中 {len(group["expected_rule_hit_ids"])} 条，'
                      f'缺失编号 {len(group["missing_ids"])}。\n')
    for name, group in summary['cohorts'].items():
        readme.append(f'{name}：{group["objects"]} 条，建议复核 {group["objects_with_suggestions"]} 条。\n')
    for case in development['known_local_shared_cases']:
        readme.append(f'已知局部共享 {case["items"]}：指定 {case["expected_left_range"]}/{case["expected_right_range"]} '
                      f'行段命中={case["found"]}，类型={case["actual_relation"]}，不作全文相同结论。\n')
    for row in quality:
        if any(f['rule'] == 'long_hex_constant_region' for f in row['findings']):
            counts = row['counts']
            readme.append(f'长十六进制区 {row["ref"]}：匹配行段 {counts["long_hex_region_bytes"]} / '
                          f'{counts["utf8_bytes"]} UTF-8 字节，{counts["long_hex_byte_share"]:.2%}；'
                          '这是完整匹配行的占比，不表示全部附录或可删内容。\n')
    (output / 'README.md').write_text(''.join(readme), encoding='utf-8')
    print(json.dumps(summary, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
