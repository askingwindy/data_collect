"""Reconcile a small replay manifest with the original ledger and prepare directed human checks."""
import argparse
from collections import Counter, defaultdict
from contextlib import closing
import csv
from hashlib import sha256
from itertools import combinations
import json
from pathlib import Path
import random
import sys
from threading import Event

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datacollect.machine_review import History, run_batch
from datacollect.selection import review_state
from datacollect.signatures import overlap, same_project_pr
from datacollect.store import Store, WORK
from datacollect.text import CounterTokens
from scripts.audit_rebuild import audit


def samples(rows, texts, size, seed):
    """Compare actual five-word sets within the requested cohort. No duplicate decisions."""
    directed = {i for i, row in rows.items() if row['定向样本'] == '1'}
    sources = {i: dict(kind='repo' if row['原生键'] == 'repo' else 'pr', project=row['仓库'], native_key=row['原生键'])
               for i, row in rows.items()}
    pairs, partners = [], defaultdict(list)
    for a, b in combinations(sorted(texts), 2):
        if not same_project_pr(sources[a], sources[b]):
            continue
        result = overlap(texts[a], texts[b])
        if result['containment'] >= 0.99:
            pairs.append(dict(items=[a, b], containment=result['containment'], jaccard=result['jaccard']))
            partners[a].append(b)
            partners[b].append(a)
    chosen = []
    for item in directed | partners.keys():
        row = dict(rows[item], 同仓高包含原账编号=','.join(map(str, partners.get(item, []))))
        if item in partners:
            row['待核内容'] += '；对照同仓异号 PR 的变更、评审及共用文件'
        chosen.append(row)
    chosen.sort(key=lambda row: (int(row['分层']), int(row['原账编号'])))
    picked = random.Random(seed).sample(sorted(rows), size)
    random_rows = [dict(rows[i], 随机抽检序号=n, 同时入选重点=int(i in directed or i in partners))
                   for n, i in enumerate(picked, 1)]
    counts = dict(directed=len(directed), high_overlap=len(partners), both=len(directed & partners.keys()),
                  priority=len(chosen), pairs=len(pairs), random_population=len(rows), random_seed=seed,
                  random_items=picked, random_in_priority=sum(r['同时入选重点'] for r in random_rows))
    return chosen, random_rows, pairs, counts


def reconcile(store, manifest, reference, counter, size, seed):
    with manifest.open(encoding='utf-8-sig', newline='') as stream:
        entries = list(csv.DictReader(stream))
    rows = {int(r['原账编号']): r for r in entries}
    replay = [r for r in json.loads(reference.read_bytes())['items'] if r['status'] == 'would_select']
    expected = {r['dev_id']: r for r in replay}
    if not rows or len(rows) != len(entries) or len(expected) != len(replay):
        raise ValueError('Empty manifest or duplicate item IDs')
    if not 0 < size <= len(rows):
        raise ValueError('Choose a positive random sample size within the population')
    decisions = run_batch(store, History([]), counter, Event(), items=list(rows), recheck=True)
    details, texts = [], {}
    for result in decisions['items']:
        item = result['item_id']
        entry = rows[item]
        detail = dict(item_id=item, project=entry['仓库'], native_key=entry['原生键'], review=result, outcome='unverified')
        details.append(detail)
        try:
            row, = store.items([item])
            target = expected[item]
            from datacollect.objects import _maybe_decompress
            body = _maybe_decompress((manifest.parent / entry['待核正文']).read_bytes())
            if (row['project'] != entry['仓库'] or row['native_key'] != entry['原生键']
                    or int(entry['试验编号']) != target['item_id'] or sha256(body).hexdigest() != target['digest']
                    or store.objects.read(row['raw_location']) != _maybe_decompress((manifest.parent / entry['原件']).read_bytes())
                    or store.objects.read(row['rights_location']) != _maybe_decompress((manifest.parent / entry['许可原件']).read_bytes())):
                raise ValueError('Replay evidence does not match the manifest and original')
            texts[item] = body.decode('utf-8')
            original = row['text_sha256'].hex()
            detail.update(ledger_digest=original, replay_digest=target['digest'], ledger_tokens=row['token_count'],
                          replay_tokens=int(entry['现Token']), unresolved_reviews=[
                              r['review_id'] for r in review_state(store, item)[1]])
            if result['status'] not in ('blocked', 'needs_review', 'would_select'):
                continue
            if original != target['digest']:
                detail['outcome'] = 'body_changed'
            elif result.get('reasons') == ['rebuild_required']:
                detail['outcome'] = 'evidence_changed'
            elif result['status'] == 'would_select':
                detail['outcome'] = 'matched_would_select'
            else:
                # Eligibility can stop before the explicit recheck reaches reconstruction.
                failures = audit(store, [item], counter)['failures']
                if failures:
                    detail['failure'] = failures[0]
                    if failures[0]['stage'] == 'rebuild':
                        detail['outcome'] = 'evidence_changed'
                elif result['status'] in ('blocked', 'needs_review'):
                    detail['outcome'] = 'matched_held'
        except (OSError, ValueError, KeyError, TypeError) as exc:
            detail['error'] = type(exc).__name__
    chosen, random_rows, pairs, sampling = samples(rows, texts, size, seed)
    summary = dict(population=len(details), outcomes=Counter(d['outcome'] for d in details),
                   stale_screen_passes=sum(d['outcome'] == 'body_changed' and d['review'].get('screen') == 'would_select'
                                           for d in details), sampling=sampling)
    return dict(manifest=str(manifest), reference=str(reference), summary=summary, items=details, pairs=pairs), chosen, random_rows


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument('--manifest', type=Path, required=True, help='Stratified CSV alongside the replay objects')
    parser.add_argument('--reference', type=Path, required=True, help='Review JSON with dev_id and digest')
    parser.add_argument('--output-dir', type=Path, required=True)
    parser.add_argument('--size', type=int, default=10, help='Independent random draw from the whole manifest')
    parser.add_argument('--seed', type=int, default=20261221)
    parser.add_argument('--tokenizer', default=WORK / 'models/qwen2.5.json')
    args = parser.parse_args()
    report = args.output_dir / '原账衔接核对.json'
    focus = args.output_dir / '重点抽检.csv'
    draw = args.output_dir / '随机抽检.csv'
    if report.exists() or focus.exists() or draw.exists():
        parser.error('Choose an unused output directory to preserve earlier checks.')
    with closing(Store()) as store:
        store.execute('START TRANSACTION READ ONLY')
        result, chosen, random_rows = reconcile(store, args.manifest, args.reference, CounterTokens(args.tokenizer),
                                                args.size, args.seed)
    args.output_dir.mkdir(parents=True, exist_ok=True)
    with report.open('x', encoding='utf-8') as stream:
        stream.write(json.dumps(result, ensure_ascii=False, indent=2) + '\n')
    print(json.dumps(result['summary'], ensure_ascii=False))
    if result['summary']['outcomes'].get('unverified'):
        return 1
    for path, records in ((focus, chosen), (draw, random_rows)):
        if not records:
            continue
        with path.open('x', encoding='utf-8-sig', newline='') as stream:
            writer = csv.DictWriter(stream, fieldnames=records[0])
            writer.writeheader()
            writer.writerows(records)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
