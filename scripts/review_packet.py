"""Prepare a local human review worksheet from audit_candidates output, without database access."""
import argparse
from collections import Counter, defaultdict
import csv
from difflib import SequenceMatcher
from hashlib import sha256
import json
from pathlib import Path
import sys

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datacollect.assembly import build
from datacollect.objects import text_key
from datacollect.text import CounterTokens


OUTCOMES = {
    'body_changed': '正文变化，逐段对照原件和新旧正文',
    'evidence_changed': '正文相同，处理依据变化，核原账重建记录及现行脱敏位置',
    'matched_held': '正文和依据一致，仍有未结审核',
    'matched_would_select': '正文和依据一致，机审拟通过',
}
SCANS = {'generated': '生成物', 'bundle_path': '打包文件路径', 'minified': '压缩代码',
         'participant_label': '参与者署名', 'key': '密钥样例或明文'}


def read_rows(path):
    with path.open(encoding='utf-8-sig', newline='') as stream:
        records = list(csv.DictReader(stream))
    rows = {int(row['原账编号']): row for row in records}
    if not rows or len(rows) != len(records):
        raise ValueError(f'Empty or duplicate sample IDs in {path.name}')
    return rows


def changed_lines(old, new):
    if old == new:
        return ''
    diff = SequenceMatcher(None, old.splitlines(True), new.splitlines(True))
    return '，'.join(f'旧{a+1}行起{b-a}行 → 新{c+1}行起{d-c}行'
                    for tag, a, b, c, d in diff.get_opcodes() if tag != 'equal')


def inspect(row, evidence, counter):
    """Return locations only. Do not duplicate unredacted source or code in the worksheet."""
    if (row['仓库'], row['原生键']) != (evidence['project'], evidence['native_key']):
        raise ValueError('Source identity mismatch')
    raw = Path(row['原件']).read_bytes()
    licenses = json.loads(raw)['licenses']
    if (','.join(entry['path'] for entry in licenses) != row['许可路径']
            or licenses[0]['text'].encode() != Path(row['许可原件']).read_bytes()):
        raise ValueError('License inventory or root text mismatch')
    bodies, tokens = [], {}
    for name, key, field in [('原账正文', 'ledger', '原Token'), ('待核正文', 'replay', '现Token')]:
        body = Path(row[name]).read_bytes()
        if sha256(body).hexdigest() != evidence[key + '_digest']:
            raise ValueError(f'{name}摘要不符')
        bodies.append(body.decode('utf-8'))
        if body not in tokens:
            tokens[body] = counter.count(bodies[-1])
        if not tokens[body] == evidence[key + '_tokens'] == int(row[field]):
            raise ValueError(f'{name}分词不符')
    old, new = bodies
    if (old != new) != (evidence['outcome'] == 'body_changed'):
        raise ValueError('Body comparison disagrees with reconciliation')
    source = dict(channel='GitHub', project=row['仓库'], native_key=row['原生键'],
                  kind='repo' if row['原生键'] == 'repo' else 'pr')
    rebuilt, note = build(source, raw)
    if rebuilt != new:
        raise ValueError('Current reconstruction differs from sampled body')
    events = note['anonymization_events']
    if Counter(e['context'] for e in events) != json.loads(row['脱敏事件按位置']):
        raise ValueError('Anonymization events differ from sample')
    locations = defaultdict(list)
    for e in events:
        locations[e['context']].append(str(e['line']))
    return changed_lines(old, new), '，'.join(k + ' 行 ' + '/'.join(v) for k, v in locations.items())


def prepare(audit_dir, ledger_root, counter):
    report = json.loads((audit_dir / '原账衔接核对.json').read_bytes())
    base = Path(report['manifest']).resolve().parent
    evidence = {d['item_id']: d for d in report['items']}
    focus = read_rows(audit_dir / '重点抽检.csv')
    draw = read_rows(audit_dir / '随机抽检.csv')
    overlap = sorted(focus.keys() & draw.keys())
    sample = report['summary']['sampling']
    if (len(evidence) != len(report['items']) or len(evidence) != sample['random_population']
            or len(focus) != sample['priority'] or list(draw) != sample['random_items']
            or len(overlap) != sample['random_in_priority'] or not (focus.keys() | draw.keys()) <= evidence.keys()
            or any(draw[i]['同时入选重点'] != str(int(i in focus)) for i in draw)
            or any(focus[i][k] != draw[i][k] for i in overlap for k in ('仓库', '原生键', '原件', '待核正文'))):
        raise ValueError('Sample membership differs from reconciliation')
    items, failures, counts, scans, outcomes = [], [], Counter(), Counter(), Counter()
    for item, r in (draw | focus).items():
        d = evidence[item]
        outcomes[d['outcome']] += 1
        clues = json.loads(r['独立扫描线索与行号'])
        scans.update(clues.keys())
        pending = d['unresolved_reviews']
        flags = {'未结审核': bool(pending), '同仓异号高包含': bool(r.get('同仓高包含原账编号')),
                 '旧正文初筛拟通过但正文已变': d['outcome'] == 'body_changed' and d['review'].get('screen') == 'would_select',
                 '字符串替换': r['字符串标记'] == '1', '署名清单': r['署名清单'] == '1',
                 '未匹配评审': int(r['讨论区未匹配片段']) > 0, '独立扫描': bool(clues)}
        reasons = [name for name, yes in flags.items() if yes]
        counts.update(reasons)
        row = dict(原账编号=item, 仓库=r['仓库'], 原生键=r['原生键'], 重点=int(item in focus),
                   随机抽检序号=draw.get(item, {}).get('随机抽检序号', ''), 分层=r['分层'], 定向样本=r['定向样本'],
                   机审衔接=OUTCOMES[d['outcome']], 待核信号='、'.join(reasons), 复核提示=r['待核内容'],
                   一致性核对='', 新旧差异行='', 脱敏位置='', 独立扫描位置='，'.join(
                       SCANS.get(k, k) + ' ' + '/'.join(f'行{n}' if n else '查文件路径' for n in lines)
                       for k, lines in clues.items()), 未结审核编号=','.join(map(str, pending)),
                   同仓高包含原账编号=r.get('同仓高包含原账编号', ''), 原机审信号=r['原机审信号'],
                   原Token=r['原Token'], 现Token=r['现Token'], 当前许可=r['当前许可'], 许可路径=r['许可路径'],
                   脱敏事件按位置=r['脱敏事件按位置'], 讨论区未匹配片段=r['讨论区未匹配片段'],
                   原账正文=str(ledger_root.resolve() / text_key(bytes.fromhex(d['ledger_digest']))),
                   **{key: str(base / r[key]) for key in ('待核正文', '原件', '许可原件')},
                   人工复核人='', 人工结论='', 依据='')
        try:
            row['新旧差异行'], row['脱敏位置'] = inspect(row, d, counter)
            row['一致性核对'] = '原件重建、正文摘要、分词、许可清单及根许可文本一致'
        except (OSError, ValueError, KeyError, IndexError, TypeError) as exc:
            failures.append(item)
            row['一致性核对'] = f'待查 {type(exc).__name__} {exc}'
        items.append(row)
    return items, dict(候选总数=len(evidence), 重点=len(focus), 随机=len(draw), 随机种子=sample['random_seed'],
                       重合原账编号=overlap, 不重复对象=len(items), 机审衔接=outcomes, 待核信号=counts,
                       有待核信号件数=sum(bool(i['待核信号']) for i in items),
                       独立扫描涉及件数=scans, 核对失败编号=failures,
                       口径='统计按原账编号去重。信号可重叠，均待人工确认。重点与随机分开统计，不据此推算合格率。')


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--audit-dir', type=Path, required=True, help='Directory produced by audit_candidates.py')
    parser.add_argument('--ledger-root', type=Path, required=True, help='Local original object root containing text/')
    parser.add_argument('--output-dir', type=Path, required=True)
    parser.add_argument('--tokenizer', type=Path, default=Path('work/models/qwen2.5.json'))
    args = parser.parse_args(argv)
    args.output_dir.mkdir(parents=True, exist_ok=True)
    sheet, report = (args.output_dir / name for name in ('人工复核.csv', '复核统计.json'))
    if sheet.exists() or report.exists():
        parser.error('Use a fresh output directory to preserve existing review material')
    items, summary = prepare(args.audit_dir, args.ledger_root, CounterTokens(args.tokenizer))
    with sheet.open('x', encoding='utf-8-sig', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=items[0])
        writer.writeheader()
        writer.writerows(items)
    with report.open('x', encoding='utf-8') as stream:
        print(json.dumps(summary, ensure_ascii=False, indent=2), file=stream)
    print(json.dumps(summary, ensure_ascii=False))
    return int(bool(summary['核对失败编号']))


if __name__ == '__main__':
    raise SystemExit(main())
