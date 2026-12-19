#!/usr/bin/env python3
"""Offline single-machine benchmark with separate, identically seeded engine databases."""
import argparse
import json
import os
import sys
import time
from collections import Counter
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
import io
import tarfile
import resource

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datacollect.delivery import export_delivery, verify_delivery
from datacollect.selection import record_quality
from datacollect.pipeline import process, write_once
from datacollect.local_sources import register_cached, fetch_cached
from datacollect.store import Store, WORK
from datacollect.text import CounterTokens, clean


def worker(arguments):
    ids, worker_name = arguments
    db = Store()
    counter = CounterTokens(WORK / 'models/qwen2.5.json')
    claimed, failures = [], []
    wait_s, count_s, process_wall_s = 0, 0, 0
    stages = Counter()
    try:
        while row := db.claim(ids, worker_name):
            claimed.append(row['item_id'])
            started = time.perf_counter()
            try:
                process(db, row, counter, fetcher=fetch_cached)
            except Exception as exc:
                db.finish(row, 'failed', 'Offline benchmark failure: ' + type(exc).__name__)
                failures.append({'item_id': row['item_id'], 'reason': type(exc).__name__})
            process_wall_s += time.perf_counter() - started
            current = db.items([row['item_id']])[0]
            note = json.loads(current['processing_note'] or '{}')
            wait_s += note.get('group_wait_s', 0)
            count_s += note.get('count_s', 0)
            stages.update(note.get('stage_metrics', {}))
        return {'claimed': claimed, 'failures': failures, 'group_wait_s': wait_s, 'count_s': count_s,
                'stage_metrics_sum': dict(stages), 'process_wall_s': process_wall_s,
                'worker_peak_rss_bytes': resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * (1 if sys.platform == 'darwin' else 1024)}
    finally:
        db.close()


def fixtures(db, run, lane, pairs):
    counts, records = [], []
    counter = CounterTokens(WORK / 'models/qwen2.5.json')
    folder = db.work / 'benchmark' / run / f'lane-{lane}'
    folder.mkdir(parents=True, exist_ok=True)
    project = f'engine-replay-{run}-lane-{lane}'
    rights = folder / 'LICENSE'
    write_once(rights, b'Synthetic benchmark fixture; no real data or licence approval.\n')
    for index in range(pairs + 2):
        word = ['alpha', 'bravo', 'delta', 'gamma'][index % 4] if index < pairs else ('delta' if index == pairs else 'gamma')
        repetitions = 33000 + index % 4 * 1000 if index < pairs else 33000
        text = f'# offline replay {run}, lane {lane}, object {index:03d}\n' + (word + ' ') * repetitions
        raw = text.encode('utf-8')
        final, _ = clean(raw, 'Python')
        assert final == text, 'Synthetic raw and final text must agree'
        count = counter.count(final)
        raw_path = folder / f'{index:03d}.raw'
        write_once(raw_path, raw)
        for copy in range(2 if index < pairs else 1):
            native = f'src/{index:03d}.py'
            common = dict(kind='code', native_key=native, domain='Simulation', primary_language='Python',
                          type='synthetic', expected_bytes=len(raw), raw_path=str(raw_path))
            if copy == 0:
                upstream = f'engine-replay/{project}'
                record = dict(common, channel='GitHub', project=upstream,
                              url=f'https://raw.githubusercontent.com/{upstream}/main/{native}',
                              rights_url=f'https://github.com/{upstream}/blob/main/LICENSE')
            else:
                archive = folder / f'{index:03d}.crate'
                member = f'{project}-1.0/{native}'
                with tarfile.open(archive, 'w:gz') as stream:
                    entry = tarfile.TarInfo(member)
                    entry.size = len(raw)
                    stream.addfile(entry, io.BytesIO(raw))
                    licence = tarfile.TarInfo(f'{project}-1.0/LICENSE')
                    licence.size = rights.stat().st_size
                    stream.addfile(licence, io.BytesIO(rights.read_bytes()))
                url = f'https://static.crates.io/crates/{project}/{project}-1.0.crate'
                receipt = folder / f'{index:03d}.receipt.json'
                write_once(receipt, json.dumps(dict(url=url, bytes=archive.stat().st_size)).encode())
                record = dict(common, channel='crates.io', project=project, url=url + '#' + member,
                              rights_url=f'https://crates.io/crates/{project}', archive_path=str(archive),
                              archive_member=member, evidence_path=str(receipt), rights_path=str(rights),
                              rights_member=f'{project}-1.0/LICENSE')
            records.append(record)
            counts.append(count)
    registered = register_cached(db, records)
    if any(row['status'] != 'registered' for row in registered):
        raise AssertionError('Synthetic cached source registration failed')
    if register_cached(db, records) != registered:
        raise AssertionError('Repeated source import changed object identities')
    return [row['item_id'] for row in registered], counts


def replay(db, ids, processes):
    initial_buckets = []
    seen = set()
    for row in db.items(ids):
        local = json.loads(row['boundary_note'])['local_input']
        raw = Path(local['raw_path']).read_bytes()
        bucket = (len(raw), raw.count(b'\n'))
        if bucket in seen:
            continue
        seen.add(bucket)
        history = db.query("SELECT COUNT(*) AS objects,COALESCE(SUM(text_bytes),0) AS bytes FROM data_text "
                           "WHERE text_bytes=%s AND line_breaks=%s", bucket)[0]
        initial_buckets.append(dict(text_bytes=bucket[0], line_breaks=bucket[1],
                                    historical_candidates=int(history['objects']), historical_body_bytes=int(history['bytes'])))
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
    if len({r['text_id'] for r in rows}) != expected_unique:
        raise AssertionError('Wrong direct-body duplicate representative count')
    placeholder = ','.join(['%s'] * len(ids))
    attempts = db.query('SELECT outcome,COUNT(*) AS n FROM data_collection_attempt WHERE item_id IN (' + placeholder + ') GROUP BY outcome', ids)
    stages = Counter()
    for result in results:
        stages.update(result['stage_metrics_sum'])
    same_size = [db.objects.read(r['text_location']) for r in rows[-2:]]
    if len(same_size[0]) != len(same_size[1]) or same_size[0] == same_size[1]:
        raise AssertionError('Same-length different-body controls are invalid')
    network = db.query('SELECT SUM(requests) AS n FROM data_collection_attempt WHERE item_id IN (' + placeholder + ')', ids)[0]['n']
    if network != 0:
        raise AssertionError('Offline benchmark sent a request')
    return {'initial_history_buckets': initial_buckets, 'workers': processes, 'processed': len(ids), 'elapsed_s': elapsed, 'items_per_s': len(ids) / elapsed,
            'stage_metrics_sum': dict(stages), 'actual_attempts': sum(int(a['n']) for a in attempts),
            'formal_selected': 0, 'formally_delivered': 0, 'pending_review_backlog': status.get('pending_review', 0),
            'same_length_different_body_verified': True,
            'worker_peak_rss_bytes': [r['worker_peak_rss_bytes'] for r in results],
            'process_wall_s_sum': sum(r['process_wall_s'] for r in results),
            'source_channels': dict(Counter(r['channel'] for r in rows)),
            'group_wait_s_sum': sum(r['group_wait_s'] for r in results),
            'count_s_sum': sum(r['count_s'] for r in results), 'failures': len(failures), 'requests': int(network),
            'repeated_claims': len(claimed) - len(set(claimed)), 'status': status, 'attempt_outcomes': attempts,
            'faults_injected': {'failed': 1, 'interrupted': 1}, 'same_ids_recovered': True,
            'item_ids': ids, 'final_token_counts': [r['token_count'] for r in rows]}


def verify_counts(expected, actual):
    if expected != actual:
        raise AssertionError('Final per-item token counts differ from independent fixture counts')


def measure_delivery(db, ids, run, rows_per_part):
    """Only synthetic representatives enter the real export/readback code paths."""
    counter = CounterTokens(WORK / 'models/qwen2.5.json')
    if not db.simulation or db.database != 'datacollect_engine_test':
        raise ValueError('Synthetic benchmark only')
    by_text = {r['text_id']: r['item_id'] for r in db.items(ids) if r['status'] == 'pending_review'}
    selected = sorted(by_text.values())
    # Only the isolated benchmark simulates a completed dedup pass.
    db.executemany("UPDATE data_text SET dedup_state='checked' WHERE text_id=%s", [(t,) for t in by_text])
    start = time.perf_counter()
    for item_id in selected:
        decision = record_quality(db, item_id, 'passed', 'offline-fixture',
                                  'Synthetic benchmark only; not procurement acceptance', counter)
        if decision['selected_item_id'] != item_id:
            raise AssertionError('Wrong simulation delivery representative')
    review_s = time.perf_counter() - start
    name = f'offline-benchmark-{run}'
    folder = db.work / 'delivery' / name
    start = time.perf_counter()
    stats = export_delivery(db, name, selected, folder, rows_per_part, counter)
    export_s = time.perf_counter() - start
    start = time.perf_counter()
    readback = verify_delivery(db, name, counter)
    readback_s = time.perf_counter() - start
    if stats != readback or stats['rows'] != len(selected) or stats['exact_duplicate_excess'] != 0:
        raise AssertionError('Simulation export/readback disagrees with selected unique bodies')
    return dict(simulated_review_s=review_s, export_with_builtin_readback_s=export_s,
                independent_readback_s=readback_s, package=str(folder), stats=stats)


def compare_runs(first_path, second_path):
    first, second = (json.loads(Path(p).read_text()) for p in (first_path, second_path))
    if (first['result']['workers'], second['result']['workers']) != (1, 4):
        raise ValueError('Provide the one-worker report first and the four-worker report second')
    for field in ('cohort', 'seed_rows', 'pairs', 'rows_per_part', 'cache_policy'):
        if first[field] != second[field]:
            raise ValueError(f'Incompatible benchmark inputs: {field}')
    left, right = first['result'], second['result']
    for field in ('initial_history_buckets', 'final_token_counts', 'status', 'actual_attempts', 'requests'):
        if left[field] != right[field]:
            raise ValueError(f'Benchmark runs disagree: {field}')

    def delivered_bodies(report):
        folder = Path(report['delivery']['package'])
        return sorted(json.loads(line)['text'] for part in sorted(folder.glob('part-*.jsonl'))
                      for line in part.read_text().splitlines())

    bodies = delivered_bodies(first)
    if not bodies or bodies != delivered_bodies(second) or len(bodies) != first['delivery']['stats']['rows']:
        raise ValueError('Simulation packages do not contain the same final bodies')
    for field in ('rows', 'parts', 'total_tokens', 'exact_duplicate_excess'):
        if first['delivery']['stats'][field] != second['delivery']['stats'][field]:
            raise ValueError(f'Simulation package totals disagree: {field}')
    return dict(comparable=True, same_final_bodies=len(bodies), elapsed_s_1=first['end_to_end_s'],
                elapsed_s_4=second['end_to_end_s'], elapsed_ratio_1_over_4=first['end_to_end_s'] / second['end_to_end_s'],
                limitation='One warmed offline synthetic comparison; neither real throughput nor customer acceptance.')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--pairs', type=int, default=12)
    parser.add_argument('--workers', type=int, choices=(1, 4))
    parser.add_argument('--rows-per-part', type=int, default=8)
    parser.add_argument('--compare', nargs=2, metavar=('ONE_WORKER_JSON', 'FOUR_WORKER_JSON'))
    args = parser.parse_args()
    if args.compare:
        print(json.dumps(compare_runs(*args.compare), ensure_ascii=False, indent=2))
        return
    if not args.workers or args.pairs < 2 or args.rows_per_part < 1:
        parser.error('Specify --workers 1 or 4, >=2 pairs and positive rows per part')
    if os.environ.get('DATACOLLECT_DB_NAME') != 'datacollect_engine_test':
        parser.error('Use an explicit fresh datacollect_engine_test database for each run')
    db = Store()
    try:
        db.init()
        if db.query('SELECT item_id FROM data_candidate LIMIT 1'):
            parser.error('Engine database already contains objects; use a separate fresh isolated instance')
        seed_ids, seed_tokens = fixtures(db, 'h-offline', 1, args.pairs)
        seed = replay(db, seed_ids, 1)
        verify_counts(seed_tokens, seed['final_token_counts'])
        run = 'b-offline'
        ids, tokens = fixtures(db, run, 1, args.pairs)
        # Pre-read identical local material on both lanes; worker startup is measured.
        for p in (db.work / 'benchmark' / run / 'lane-1').iterdir():
            p.read_bytes()
        (WORK / 'models/qwen2.5.json').read_bytes()
        result = replay(db, ids, args.workers)
        verify_counts(tokens, result['final_token_counts'])
        if not all(b['historical_candidates'] > 0 for b in result['initial_history_buckets']):
            raise AssertionError('Missing seeded same-bucket history')
        delivery = measure_delivery(db, ids, run, args.rows_per_part)
        total = result['elapsed_s'] + sum(delivery[k] for k in (
            'simulated_review_s', 'export_with_builtin_readback_s', 'independent_readback_s'))
        report = dict(scope='synthetic offline comparison; zero formal output', cohort=run,
                      seed_rows=seed['processed'], pairs=args.pairs, rows_per_part=args.rows_per_part,
                      network_requests=0, cache_policy='pre-read trial files and tokenizer in both lanes',
                      result=result, delivery=delivery, end_to_end_s=total,
                      excludes='fixture preparation, history seeding, network and human review')
        folder = db.work / 'benchmark' / run
        write_once(folder / 'results.json', (json.dumps(report, ensure_ascii=False, indent=2) + '\n').encode())
        print(json.dumps(report, ensure_ascii=False, indent=2))
    finally:
        db.close()


if __name__ == '__main__':
    main()
