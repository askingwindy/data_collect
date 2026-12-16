#!/usr/bin/env python3
"""Offline 1/4-process replay in the isolated engine DB. Never performs a download."""
import argparse
import json
import os
import sys
import time
from collections import Counter
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datacollect.pipeline import process, write_once
from datacollect.store import Store, WORK
from datacollect.text import CounterTokens, clean


def offline_fetch(store, row):
    path = Path(row['raw_location'])
    if not path.resolve().is_relative_to(store.work):
        raise ValueError('Replay raw file is outside the isolated engine test work root')
    data = path.read_bytes()
    if len(data) != row['expected_bytes']:
        raise ValueError('Replay raw size differs')
    return data, path, {'simulation': True, 'retrieval': 'offline replay, zero requests'}


def worker(arguments):
    ids, worker_name = arguments
    db = Store()
    counter = CounterTokens(WORK / 'models/qwen2.5.json')
    claimed, failures = [], []
    wait_s, count_s = 0, 0
    try:
        with patch('datacollect.pipeline.fetch', side_effect=offline_fetch):
            while row := db.claim(ids, worker_name):
                claimed.append(row['item_id'])
                try:
                    process(db, row, counter)
                except Exception as exc:
                    db.finish(row, 'failed', 'Offline benchmark failure: ' + str(exc))
                    failures.append({'item_id': row['item_id'], 'reason': str(exc)})
                current = db.items([row['item_id']])[0]
                note = json.loads(current['processing_note'] or '{}')
                wait_s += note.get('group_wait_s', 0)
                count_s += note.get('count_s', 0)
        return {'claimed': claimed, 'failures': failures, 'group_wait_s': wait_s, 'count_s': count_s}
    finally:
        db.close()


def fixtures(db, run, lane, pairs):
    ids, counts = [], []
    counter = CounterTokens(WORK / 'models/qwen2.5.json')
    for index in range(pairs + 2):
        word = ['alpha', 'bravo', 'delta', 'gamma'][index % 4]
        text = f'# offline replay {run}, lane {lane}, object {index:03d}\n' + (word + ' ') * (33000 + index % 4 * 1000)
        raw = text.encode('utf-8')
        final, _ = clean(raw)
        assert final == text, 'Synthetic raw and final text must agree'
        count = counter.count(final)
        for copy in range(2 if index < pairs else 1):
            row = dict(channel='Test', project=f'engine-replay/{run}/lane-{lane}', kind='code',
                       native_key=f'{index:03d}-{copy}.py', url='https://example.invalid/offline-replay',
                       rights_url='https://example.invalid/simulation', domain='Simulation',
                       primary_language='Python', type='synthetic', expected_bytes=len(raw))
            item_id = db.register(row, 'test')
            path = db.work / 'benchmark' / run / f'lane-{lane}' / f'{item_id}.raw'
            write_once(path, raw)
            db.execute('UPDATE item SET raw_location=%s WHERE item_id=%s', (str(path), item_id))
            ids.append(item_id)
            counts.append(count)
    return ids, counts


def replay(db, ids, processes):
    started = time.perf_counter()
    # Both failed and interrupted attempts stay in the same objects' histories.
    failed = db.claim([ids[-2]], f'injected-failure-{processes}')
    db.finish(failed, 'failed', 'Injected offline failure, not a collection failure')
    db.retry(ids[-2], 'Offline fault resolved; preserve original object')
    stopped_name = f'injected-stopped-{processes}'
    stopped = db.claim([ids[-1]], stopped_name)
    db.retry(stopped['item_id'], 'Confirmed simulated stopped worker; resume same object', stopped_name)
    arguments = [(ids, f'engine-replay-{processes}-{n}') for n in range(processes)]
    if processes == 1:
        results = [worker(arguments[0])]
    else:
        with ProcessPoolExecutor(max_workers=processes) as pool:
            results = list(pool.map(worker, arguments))
    elapsed = time.perf_counter() - started
    rows = db.items(ids)
    claimed = [item_id for r in results for item_id in r['claimed']]
    failures = [f for r in results for f in r['failures']]
    if sorted(claimed) != sorted(ids) or len(set(claimed)) != len(ids):
        raise AssertionError('Lost or repeated task claim')
    if failures or any(r['status'] not in ('pending_review', 'duplicate') for r in rows):
        raise AssertionError(f'Unexpected processing failures: {failures}')
    if any(row['attempts'] != (2 if row['item_id'] in ids[-2:] else 1) for row in rows):
        raise AssertionError('Retry did not preserve original task attempts')
    if db.claim(ids, 'repeat-check') is not None:
        raise AssertionError('Repeated run claimed completed task')
    # Each native duplicate pair must have exactly one pending representative.
    expected_unique = (len(ids) - 2) // 2 + 2
    status = dict(Counter(r['status'] for r in rows))
    if status.get('pending_review') != expected_unique:
        raise AssertionError('Wrong direct-body duplicate representative count')
    placeholder = ','.join(['%s'] * len(ids))
    attempts = db.query('SELECT outcome,COUNT(*) AS n FROM attempt WHERE item_id IN (' + placeholder + ') GROUP BY outcome', ids)
    network = db.query('SELECT SUM(requests) AS n FROM attempt WHERE item_id IN (' + placeholder + ')', ids)[0]['n']
    if network != 0:
        raise AssertionError('Offline benchmark sent a request')
    return {'workers': processes, 'processed': len(ids), 'elapsed_s': elapsed, 'items_per_s': len(ids) / elapsed,
            'group_wait_s_sum': sum(r['group_wait_s'] for r in results),
            'count_s_sum': sum(r['count_s'] for r in results), 'failures': len(failures), 'requests': int(network),
            'repeated_claims': len(claimed) - len(set(claimed)), 'status': status, 'attempt_outcomes': attempts,
            'faults_injected': {'failed': 1, 'interrupted': 1}, 'same_ids_recovered': True,
            'item_ids': ids, 'final_token_counts': [r['token_count'] for r in rows]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--pairs', type=int, default=12)
    args = parser.parse_args()
    if args.pairs < 2 or os.environ.get('DATACOLLECT_DB_NAME') != 'datacollect_engine_test':
        parser.error('Use >=2 pairs and the explicit datacollect_engine_test database')
    db = Store()
    try:
        db.init()
        run = str(time.time_ns())
        results = []
        counts = []
        for workers in (1, 4):
            ids, tokens = fixtures(db, run, workers, args.pairs)
            counts.append(tokens)
            results.append(replay(db, ids, workers))
        if counts[0] != counts[1]:
            raise AssertionError('1/4 worker loads have different real final token counts')
        report = {'scope': 'synthetic offline replay; not real production capacity', 'run': run,
                  'raw_executed': False, 'network_requests': 0, 'results': results,
                  'load': 'Same body sizes, duplicate pairs and real token counts; lane 1/4 header separates retained trial records',
                  'speed_ratio_1_over_4': results[0]['elapsed_s'] / results[1]['elapsed_s'],
                  'includes': 'worker startup, MySQL claims, file reads, clean, tokenize, group compare, finish and injected recovery',
                  'excludes': 'fixture preparation, network and human review'}
        folder = db.work / 'benchmark' / run
        write_once(folder / 'results.json', (json.dumps(report, ensure_ascii=False, indent=2) + '\n').encode())
        print(json.dumps(report, ensure_ascii=False, indent=2))
    finally:
        db.close()


if __name__ == '__main__':
    main()
