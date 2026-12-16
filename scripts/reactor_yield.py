#!/usr/bin/env python3
"""Offline reactor incremental accounting. Full bodies decide equality; no hashes or acceptance."""
import argparse
import csv
import json
import re
import sys
import time
from collections import Counter, defaultdict
from pathlib import Path, PurePosixPath
from urllib.parse import urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from datacollect.screening import Candidate, _blocks, compare_candidates, complement, inspect_quality, physical_lines, ranges
from datacollect.store import ROOT
from datacollect.text import CounterTokens, clean

REQUIRED = {'project', 'module', 'path', 'raw_path', 'clean_path', 'tokens', 'raw_bytes', 'url'}


def resolve(base, value):
    path = Path(value)
    return path if path.is_absolute() else base / path


def csv_rows(path):
    with Path(path).open(encoding='utf-8', newline='') as stream:
        reader = csv.DictReader(stream)
        return reader.fieldnames or [], list(reader)


def project_key(value):
    value = value.strip().rstrip('/')
    if '://' in value:
        parsed = urlsplit(value)
        value = parsed.netloc.casefold() + '/' + parsed.path.strip('/')
    return value.removesuffix('.git').casefold()


def project_aliases(rows):
    aliases = defaultdict(set)
    for row in rows:
        primary = project_key(row['project'])
        aliases[primary].add(primary)
        upstream = row.get('upstream') or row.get('upstream_url')
        if upstream:
            key = project_key(upstream)
            aliases[key].add(primary)
            if key.startswith('github.com/'):
                aliases[key.removeprefix('github.com/')].add(primary)
    return aliases


def canonical_project(value, aliases):
    key = project_key(value)
    found = aliases.get(key, set())
    return next(iter(found)) if len(found) == 1 else key


def suffix_match(new_path, old_path):
    """Preserve full source path/case. A basename alone never establishes original identity."""
    def source_parts(value):
        parts = PurePosixPath(value).parts
        for marker in (('src', 'main', 'java'), ('src', 'test', 'java'), ('src', 'java')):
            for start in range(len(parts) - len(marker) + 1):
                if parts[start:start + len(marker)] == marker:
                    return parts[start + len(marker):]
        return parts
    left, right = source_parts(new_path), source_parts(old_path)
    if len(right) < 2 or len(left) < len(right):
        return False
    return left[-len(right):] == right


def history_catalog(base, maven_path, current_path, files_path):
    histories, errors, source_counts = {}, [], {}
    try:
        _, maven = csv_rows(maven_path)
        source_counts['maven_rows'] = len(maven)
    except (OSError, UnicodeError, csv.Error) as exc:
        maven = []
        errors.append(dict(scope='maven_manifest', reason=type(exc).__name__))
    aliases = project_aliases(maven)

    def add(value, source):
        if not value:
            errors.append(dict(scope='history', ref=source['ref'], reason='missing_clean_path'))
            return
        path = resolve(base, value).resolve()
        descriptor = histories.setdefault(str(path), dict(path=path, ref=f'history:{len(histories) + 1}', aliases=[]))
        descriptor['aliases'].append(source)

    for number, row in enumerate(maven, 2):
        row['_ref'] = f'maven_csv:{number}'
        row['_project'] = canonical_project(row.get('project', ''), aliases)
        add(row.get('clean_path'), dict(ref=row['_ref'], kind='maven', project=row.get('project'), native_path=row.get('path')))
    try:
        with Path(current_path).open(encoding='utf-8', newline='') as stream:
            current = list(csv.DictReader(stream, delimiter='\t'))
        source_counts['current_path_rows'] = len(current)
        for row in current:
            add(row.get('text_location'), dict(ref=f'item:{int(row["item_id"])}', kind='current_final'))
    except (OSError, ValueError, KeyError, csv.Error) as exc:
        errors.append(dict(scope='current_paths', reason=type(exc).__name__))
    try:
        entries = [line.strip() for line in Path(files_path).read_text(encoding='utf-8').splitlines() if line.strip()]
        source_counts['screen_file_rows'] = len(entries)
        for n, path in enumerate(entries, 1):
            add(path, dict(ref=f'screen_file:{n}', kind='research_final'))
    except (OSError, UnicodeError) as exc:
        errors.append(dict(scope='screen_files', reason=type(exc).__name__))
    return list(histories.values()), maven, aliases, errors, source_counts


def collect_new(base, rows, counter, aliases):
    result = []
    for number, row in enumerate(rows, 2):
        identity = canonical_project(row.get('project', ''), aliases)
        if identity == project_key(row.get('project', '')) and row.get('upstream'):
            identity = canonical_project(row['upstream'], aliases)
        item = dict(ref=f'new_csv:{number}', csv_row=number, project=row.get('project', ''),
                    module=row.get('module', ''), path=row.get('path', ''), url=row.get('url', ''),
                    canonical_project=identity,
                    raw_path=row.get('raw_path'), clean_path=row.get('clean_path'),
                    errors=[], holds=[], exact_history=[], exact_new_peers=[], path_history=[], basename_hints=[],
                    overlaps=[], common_line_groups=[], quality_findings=[], path_hints=[], tokens_recomputed=False,
                    collection_status=row.get('status'),
                    collection_hints={key: str(row.get(key, '')).strip().casefold() in ('true', '1', 'yes')
                                      for key in ('test_hint', 'generated_hint', 'third_party_hint')})
        result.append(item)
        try:
            if row.get('status') == 'failed':
                reported = re.match(r'([A-Za-z_]\w*(?:Error|Exception))\b', str(row.get('failure', '')))
                item['failure_category'] = reported[1] if reported else 'reported_failure_see_collection_csv_row'
                item['errors'].append('collection_reported_failed')
                continue
            if any(not row.get(key) for key in REQUIRED):
                raise ValueError('missing_required_value')
            item['recorded_tokens'] = int(row['tokens'])
            if item['recorded_tokens'] < 32768:
                item['length_status'] = '32000_32767' if item['recorded_tokens'] >= 32000 else 'lt32000'
                item['count_evidence'] = 'collection_record_not_recomputed_outside_length_candidate_scope'
                continue
            raw = resolve(base, row['raw_path']).read_bytes()
            data = resolve(base, row['clean_path']).read_bytes()
            text = data.decode('utf-8', errors='strict')
            if len(raw) != int(row['raw_bytes']):
                item['errors'].append('raw_byte_count_mismatch')
            expected, _ = clean(raw)
            if expected.encode('utf-8') != data:
                item['errors'].append('clean_body_differs_from_cleaned_original')
            count = counter.count(text)
            item.update(tokens=count, tokens_recomputed=True, clean_bytes=len(data), line_breaks=text.count('\n'))
            if count != int(row['tokens']):
                item['errors'].append('token_count_mismatch')
            if item['errors']:
                continue
            item['length_status'] = 'ge32768' if count >= 32768 else '32000_32767' if count >= 32000 else 'lt32000'
            if count < 32768:
                continue
            candidate = Candidate(item['ref'], text, dict(project=item['project'], module=item['module'], native_path=item['path']), count)
            item['_candidate'] = candidate
            item['_lines'] = physical_lines(text)
            item['quality_findings'] = inspect_quality(candidate)['findings']
            parts = {p.casefold() for p in PurePosixPath(item['path']).parts}
            item['path_hints'] = sorted(parts & {'test', 'tests', 'testdata', 'generated', 'vendor', 'third_party', 'src-test'})
        except (OSError, UnicodeError, ValueError, TypeError) as exc:
            item['errors'].append(type(exc).__name__)
    return result


def reconcile_paths(items, maven):
    by_project = defaultdict(list)
    for row in maven:
        by_project[row['_project']].append(row)
    for item in items:
        if '_candidate' not in item:
            continue
        for old in by_project[item['canonical_project']]:
            native = old.get('path') or ''
            evidence = dict(history_ref=old['_ref'], old_native_path=native,
                            old_clean_path=old.get('clean_path'), relation='project_and_full_path_suffix_not_body_equality')
            if suffix_match(item['path'], native):
                item['path_history'].append(evidence)
            elif PurePosixPath(item['path']).name == PurePosixPath(native).name:
                evidence['relation'] = 'basename_only_not_original_identity'
                item['basename_hints'].append(evidence)


def pair_record(left, right, left_lines, right_lines, seeds):
    blocks = _blocks(left_lines, right_lines, seeds, 4, 160)
    if not blocks:
        return None
    a_ranges = ranges(n for block in blocks for n in range(block['left'][0], block['left'][1] + 1))
    b_ranges = ranges(n for block in blocks for n in range(block['right'][0], block['right'][1] + 1))
    a_count = sum(b - a + 1 for a, b in a_ranges)
    b_count = sum(b - a + 1 for a, b in b_ranges)
    large = (a_count >= 100 and 2 * a_count >= len(left_lines)) or (b_count >= 100 and 2 * b_count >= len(right_lines))
    relation = 'suspected_large_shared_body' if large else 'local_shared_content'
    if a_ranges == b_ranges and len(a_ranges) == 1 and a_ranges[0][0] == 1 and a_ranges[0][1] <= 80:
        relation = 'shared_header_context'
    return dict(left=left, right=right, relation=relation, blocks=blocks,
                left_same_ranges=a_ranges, right_same_ranges=b_ranges,
                left_difference_ranges=complement(len(left_lines), a_ranges),
                right_difference_ranges=complement(len(right_lines), b_ranges),
                matched_left_lines=a_count, matched_right_lines=b_count,
                interpretation='Original-line equality and readable positions only; near matches are deferred, never auto-rejected')


def compare_stream(items, histories):
    active = [item for item in items if '_candidate' in item]
    by_ref = {item['ref']: item for item in active}
    new_comparison = compare_candidates([item['_candidate'] for item in active])
    for group in new_comparison['exact_groups']:
        for ref in group['members']:
            by_ref[ref]['exact_new_peers'] = [r for r in group['members'] if r != ref]
    overlaps = list(new_comparison['pairs'])
    common = [dict(scope='new_new', **group) for group in new_comparison['common_context_groups']]
    for index, group in enumerate(common):
        for ref in group['members']:
            if ref in by_ref:
                by_ref[ref]['common_line_groups'].append(index)
                if group.get('large_shared_content_evidence'):
                    by_ref[ref]['holds'].append('frequent_large_original_lines_new_scope')
    anchors = defaultdict(lambda: defaultdict(list))
    by_size = defaultdict(list)
    for item in active:
        by_size[item['clean_bytes']].append(item)
        for n, line in enumerate(item['_lines']):
            if len(line.strip()) >= 24:
                anchors[line][item['ref']].append(n)
    errors, comparisons, body_reads, peak_bytes = [], 0, 0, 0
    for descriptor in histories if active else []:
        path = descriptor['path']
        try:
            data = path.read_bytes()
            body_reads += 1
            peak_bytes = max(peak_bytes, len(data))
            text = data.decode('utf-8', errors='strict')
            exact_refs = set()
            for item in by_size[len(data)]:
                comparisons += 1
                if text == item['_candidate'].text:
                    exact_refs.add(item['ref'])
                    item['exact_history'].append(dict(history_ref=descriptor['ref'], aliases=descriptor['aliases'],
                                                       relation='full_final_text_identical'))
            lines = physical_lines(text)
            matching = defaultdict(list)
            for n, line in enumerate(lines):
                if line in anchors:
                    matching[line].append(n)
            seeds, frequent = defaultdict(set), {}
            for line, positions in matching.items():
                postings = {ref: p for ref, p in anchors[line].items() if ref not in exact_refs}
                if not postings:
                    continue
                if len(postings) > 8 or sum(map(len, postings.values())) + len(positions) > 64:
                    key = tuple(sorted(postings))
                    group = frequent.setdefault(key, dict(new_positions=defaultdict(set), history_positions=set(), raw_line_values=0))
                    group['raw_line_values'] += 1
                    group['history_positions'].update(n + 1 for n in positions)
                    for ref, values in postings.items():
                        group['new_positions'][ref].update(n + 1 for n in values)
                    continue
                for ref, values in postings.items():
                    seeds[ref].update((a, b) for a in values for b in positions)
            for ref, positions in seeds.items():
                item = by_ref[ref]
                pair = pair_record(ref, descriptor['ref'], item['_lines'], lines, positions)
                if pair:
                    overlaps.append(pair)
            for refs, group in frequent.items():
                old_covered = len(group['history_positions'])
                large = (old_covered >= 100 and 2 * old_covered >= len(lines)) or any(
                    len(pos) >= 100 and 2 * len(pos) >= len(by_ref[ref]['_lines']) for ref, pos in group['new_positions'].items())
                index = len(common)
                common.append(dict(scope='new_history', history_ref=descriptor['ref'], new_refs=list(refs),
                                   distinct_original_line_values=group['raw_line_values'],
                                   history_ranges=ranges(group['history_positions']),
                                   new_ranges={ref: ranges(pos) for ref, pos in group['new_positions'].items()},
                                   large_shared_content_evidence=large, continuous_alignment_verified=False))
                for ref in refs:
                    by_ref[ref]['common_line_groups'].append(index)
                    if large:
                        by_ref[ref]['holds'].append('frequent_large_original_lines_with_history')
            # Do not retain whole historical bodies, including through a Candidate or a global index.
            del data, text, lines, matching, seeds, frequent
            line = None
        except (OSError, UnicodeError, ValueError) as exc:
            errors.append(dict(history_ref=descriptor['ref'], aliases=descriptor['aliases'], reason=type(exc).__name__))
    for index, pair in enumerate(overlaps):
        for field in ('left', 'right'):
            if pair[field] in by_ref:
                item = by_ref[pair[field]]
                item['overlaps'].append(index)
                if pair['relation'] == 'suspected_large_shared_body':
                    item['holds'].append('suspected_large_shared_body')
    stats = dict(new_scope_objects=len(active), history_unique_files=len(histories), history_files_read=body_reads,
                 history_history_comparisons=0, history_exact_size_candidate_comparisons=comparisons,
                 new_new_comparison_runs=1, cross_overlap_pairs=len(overlaps) - len(new_comparison['pairs']),
                 new_new_overlap_pairs=len(new_comparison['pairs']), max_historical_file_bytes=peak_bytes,
                 historical_loading='one historical file at a time; all new whole texts indexed together',
                 indexed_distinct_new_original_lines=len(anchors), raw_text_excerpts_emitted=False)
    return overlaps, common, errors, stats


def assign_status(items):
    grouped, members = {}, defaultdict(list)
    native_records = defaultdict(list)
    for item in items:
        if '_candidate' in item:
            native_records[item['canonical_project'], item['module'], item['path']].append(item)
    for group in native_records.values():
        if any(row['_candidate'].text != group[0]['_candidate'].text for row in group[1:]):
            for item in group:
                item['holds'].append('conflicting_new_records_for_same_native_object')
    for item in items:
        if '_candidate' in item:
            key = item['ref']
            for other in item['exact_new_peers']:
                key = min(key, other)
            grouped[item['ref']] = key
            members[key].append(item)
        if item.get('collection_status') == 'failed':
            item['status'] = 'collection_failed'
        elif item['errors']:
            item['status'] = 'verification_failed'
        elif item.get('length_status') != 'ge32768':
            item['status'] = item.get('length_status', 'not_counted')
        else:
            if item['path_history']:
                item['holds'].append('same_project_original_path_or_revision_doubt')
            if item['quality_findings']:
                item['holds'].append('obvious_quality_hint_requires_review')
            item['holds'] = sorted(set(item['holds']))
            item['status'] = ('exact_historical_text' if item['exact_history'] else
                              'deferred_path_near_or_quality' if item['holds'] else 'pending_technical_license_review_upper_bound')
    for group in members.values():
        eligible = [r for r in group if r['status'] == 'pending_technical_license_review_upper_bound']
        representative = min(eligible or group, key=lambda r: r['csv_row'])
        for item in group:
            item['exact_new_representative'] = representative['ref']
            if item is not representative and item['status'] == 'pending_technical_license_review_upper_bound':
                item['status'] = 'exact_new_copy_not_counted'


def analyze(base, items_path, output, counter, history_maven=None, history_current=None, history_files=None):
    started = time.perf_counter()
    histories, maven, aliases, history_errors, sources = history_catalog(
        base, history_maven or base / 'work/net/maven/items.csv',
        history_current or base / 'work/net/review/current-paths.tsv', history_files or base / 'work/net/review/screen-files.txt')
    fields, rows = csv_rows(items_path)
    if not REQUIRED <= set(fields):
        raise ValueError('Collection CSV missing required columns: ' + ','.join(sorted(REQUIRED - set(fields))))
    items = collect_new(base, rows, counter, aliases)
    reconcile_paths(items, maven)
    overlaps, common, read_errors, comparison = compare_stream(items, histories)
    history_errors.extend(read_errors)
    assign_status(items)
    public = [{k: v for k, v in item.items() if not k.startswith('_')} for item in items]
    by_project = {}
    for project in sorted({r['project'] for r in public}):
        group = [r for r in public if r['project'] == project]
        by_project[project] = dict(input_original_rows=len(group), verification_failures=sum(bool(r['errors']) and r.get('collection_status') != 'failed' for r in group),
                                   collection_reported_failures=sum(r.get('collection_status') == 'failed' for r in group),
                                   length_scope_verification_failures=sum(bool(r['errors']) and r.get('recorded_tokens', 0) >= 32768 for r in group),
                                   collection_count_records=sum('recorded_tokens' in r for r in group),
                                   token_recomputed=sum(r['tokens_recomputed'] for r in group),
                                   reported_short_not_recomputed=sum(r.get('recorded_tokens', 32768) < 32768 and not r['tokens_recomputed'] for r in group),
                                   length_eligible=sum(r.get('length_status') == 'ge32768' for r in group),
                                   exact_historical=sum(bool(r['exact_history']) for r in group),
                                   project_path_variants=sum(bool(r['path_history']) for r in group),
                                   same_new_text_participants=sum(bool(r['exact_new_peers']) for r in group),
                                   exact_new_copies_not_counted=sum(r['status'] == 'exact_new_copy_not_counted' for r in group),
                                   suspected_overlap_holds=sum(any('shared' in h or 'frequent' in h for h in r['holds']) for r in group),
                                   quality_hint_holds=sum(bool(r['quality_findings']) for r in group),
                                   collection_hint_counts={key: sum(r['collection_hints'][key] for r in group)
                                                           for key in ('test_hint', 'generated_hint', 'third_party_hint')},
                                   pending_technical_license_upper_bound=sum(r['status'] == 'pending_technical_license_review_upper_bound' for r in group),
                                   pending_upper_bound_without_collection_or_path_hints=sum(
                                       r['status'] == 'pending_technical_license_review_upper_bound'
                                       and not any(r['collection_hints'].values()) and not r['path_hints'] for r in group),
                                   status_counts=dict(Counter(r['status'] for r in group)), accepted_or_delivered=0)
    summary = dict(scope='offline_incremental_candidate_upper_bound_not_formal_selection', input_rows=len(rows),
                   history_sources=sources, history_unique_files=len(histories), history_errors=history_errors,
                   historical_scope_complete=not history_errors, comparison=comparison, by_project=by_project,
                   pending_technical_license_upper_bound=sum(p['pending_technical_license_upper_bound'] for p in by_project.values()),
                   upper_bound_status='requires_technical_rights_privacy_review' if not history_errors else 'provisional_history_incomplete',
                   accepted_or_delivered=0, network_requests=0, database_connections=0, elapsed_s=time.perf_counter() - started,
                   limitations=['Same-project full path suffixes are revision/identity doubts, never content-equality decisions',
                                'Basenames and lengths locate candidates only; full final text decides equality across projects',
                                'Literal-line screening can miss extensive renaming/paraphrase and can flag shared templates',
                                'Common/high-frequency lines are reported in groups without all-pairs expansion',
                                'Quality hints and near matches are deferred, not permanently rejected; no source/quality/license acceptance performed'])
    output.mkdir(parents=True, exist_ok=True)
    candidate_details = [r for r in public if r.get('length_status') == 'ge32768' or r['errors']]
    for name, value in [('items.json', candidate_details), ('overlap.json', dict(pairs=overlaps, common_groups=common)),
                         ('history.json', [{**r, 'path': str(r['path'].relative_to(base)) if r['path'].is_relative_to(base) else str(r['path'])} for r in histories]),
                         ('summary.json', summary)]:
        (output / name).write_text(json.dumps(value, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    columns = ['ref', 'project', 'module', 'path', 'tokens', 'status', 'collection_status', 'failure_category',
               'exact_new_representative', 'clean_path', 'errors', 'holds']
    with (output / 'candidates.csv').open('w', encoding='utf-8', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=columns)
        writer.writeheader()
        for item in public:
            if item.get('length_status') == 'ge32768' or item['errors']:
                writer.writerow({k: ';'.join(item[k]) if k in ('errors', 'holds') else item.get(k) for k in columns})
    (output / 'README.md').write_text(
        '# 全模块相对历史的候选净增上限\n\n仅离线研究，不是正式入选或客户验收。summary.json按项目列漏斗；items.json和candidates.csv回查原生单件；overlap.json给原文相同行区间及其余待比行段，不附正文。history.json保留已合并物理路径的所有来源别名。\n\n'
        '项目+完整路径后缀只标原件/修订疑点；同名、同长度绝不证明重复。跨项目同文只留一个具备候选资格的代表。路径、近重或明显质量线索暂缓，单独计数，未作永久拒收。未读取的历史及失败记录明确保留；历史不完整时上限仅为未确认的临时数。\n\n'
        '采集表test/generated/third_party提示与路径提示原样另列，不仅凭这些路径线索自动拒收；同时报告无这些线索的更窄待审上限。提示列可重叠，不能相加当漏斗淘汰数；status_counts是互斥结局。\n\n'
        '复用screening的质量规则、new-new比较和连续原文块展开。完整新件一起建原文行索引，历史逐文件读；不做历史-历史比较、不把历史全文全部载入。高频共享行保留组及区间，不当作整组重复等价。\n\n'
        '计数对clean(raw)一致的完整最终文本精确编码。独立性、工程深度、许可、隐私、禁收与近重复人工复核未实施。待审上限不能计入有效交付。\n\n'
        '只重新读取和计数采集表已报>=32768的范围；采集表短件计数单列继承，不再次读取所有短文件。items.json/candidates.csv只列达长和核对失败件，项目分母仍含整张采集表，已计数短件不冒称本脚本重新核验。\n\n'
        '调用：.venv/bin/python scripts/reactor_yield.py --base . --output work/reactor/yield\n', encoding='utf-8')
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--base', type=Path, default=ROOT)
    parser.add_argument('--output', type=Path)
    parser.add_argument('--items', type=Path)
    parser.add_argument('--history-maven', type=Path)
    parser.add_argument('--history-current', type=Path)
    parser.add_argument('--history-files', type=Path)
    parser.add_argument('--tokenizer', type=Path, default=ROOT / 'work/models/qwen2.5.json')
    args = parser.parse_args()
    base = args.base.resolve()
    items = resolve(base, str(args.items)) if args.items else base / 'work/reactor/collection/items.csv'
    output = resolve(base, str(args.output)) if args.output else base / 'work/reactor/yield'
    if not items.is_file():
        output.mkdir(parents=True, exist_ok=True)
        status = dict(scope='awaiting_collection_manifest', input_exists=False, comparisons_run=False,
                      candidates_confirmed=0, message='Run after work/reactor/collection/items.csv is written; no business data changed')
        (output / 'summary.json').write_text(json.dumps(status, ensure_ascii=False, indent=2) + '\n')
        print(json.dumps(status, ensure_ascii=False))
        return
    counter = CounterTokens(args.tokenizer)
    summary = analyze(base, items, output, counter,
                      resolve(base, str(args.history_maven)) if args.history_maven else None,
                      resolve(base, str(args.history_current)) if args.history_current else None,
                      resolve(base, str(args.history_files)) if args.history_files else None)
    print(json.dumps(summary, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
