"""Verify original pairs outside the index writer and model processes."""
import argparse
from collections import Counter
from contextlib import closing
import json
from pathlib import Path
import socket
import os
import sys
import time

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datacollect.pair_review import verify_one, refresh_one, queued_low_overlap_ids, queued_low_overlap
from datacollect.store import Store
from datacollect.worker import stop_on_signal


def sweep(store, args, stop):
    cursor = 0
    while not stop.is_set():
        counts = Counter()
        while not stop.is_set():
            remaining = args.max_tasks - counts.total() if args.max_tasks else 256
            if not remaining:
                break
            tasks = queued_low_overlap_ids(store, cursor, min(remaining, 256))
            if not tasks:
                cursor = 0
                break
            for task_id in tasks:
                if stop.is_set():
                    break
                cursor = task_id
                row = queued_low_overlap(store, task_id, args.worker, apply=args.allow_low_overlap)
                counts[row['status']] += 1
                print(json.dumps(row, ensure_ascii=False), flush=True)
        print(json.dumps(dict(mode='apply' if args.allow_low_overlap else 'preview',
                              checked=counts.total(), counts=counts)), flush=True)
        if not args.interval or stop.wait(args.interval):
            return


def main():
    parser = argparse.ArgumentParser(allow_abbrev=False)
    parser.add_argument('--cache-size', type=int, default=32)
    parser.add_argument('--worker', default=f'{socket.gethostname()}:{os.getpid()}')
    parser.add_argument('--lease-seconds', type=int, default=600)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--continuous', action='store_true')
    mode.add_argument('--max-tasks', type=int, help='Process at most N claims, stopping when idle (default 1)')
    parser.add_argument('--metric-cache-bytes', type=int, default=134217728)
    parser.add_argument('--audit-rate', type=float, default=.1)
    parser.add_argument('--audit-seed', default='pair-audit')
    parser.add_argument('--allow-low-overlap', action='store_true', help='Explicitly close eligible non-audit pairs; default observes only')
    parser.add_argument('--queued-low-overlap', action='store_true', help='Check existing low-overlap observations without claiming new CPU tasks')
    parser.add_argument('--interval', type=int, default=0, help='Seconds between queued low-overlap sweeps; zero for a single pass')
    parser.add_argument('--refresh-task-id', type=int, action='append', default=[], help='Explicitly refresh one undecided queued task; repeat per task')
    args = parser.parse_args()
    if args.max_tasks is not None and args.max_tasks < 1:
        parser.error('Use a positive task limit')
    if args.interval < 0 or (args.interval and not args.queued_low_overlap):
        parser.error('Use --interval only for queued low-overlap sweeps')
    if args.queued_low_overlap and (args.refresh_task_id or args.continuous or args.audit_rate != .1
                                    or args.audit_seed != 'pair-audit' or not args.worker.strip()):
        parser.error('Queued low-overlap checks use the original audit settings and a separate worker')
    if args.refresh_task_id and (args.continuous or args.max_tasks is not None or args.allow_low_overlap):
        parser.error('Refresh uses explicit IDs, no queue options or automatic closure')
    if not 0 <= args.audit_rate <= 1 or not args.audit_seed or args.metric_cache_bytes < 0 or args.cache_size < 0:
        parser.error('Invalid audit or cache options')
    options = dict(metric_cache_bytes=args.metric_cache_bytes, audit_rate=args.audit_rate, audit_seed=args.audit_seed,
                   allow_low_overlap=args.allow_low_overlap)
    with stop_on_signal() as stop, closing(Store()) as store:
        if args.queued_low_overlap:
            return sweep(store, args, stop)
        if args.refresh_task_id:
            for task_id in dict.fromkeys(args.refresh_task_id):
                if stop.is_set():
                    break
                start = time.perf_counter()
                try:
                    result = refresh_one(store, task_id, args.worker, args.lease_seconds, args.cache_size, **options)
                except Exception as exc:
                    result = dict(task_id=task_id, error=type(exc).__name__, reason=str(exc)[:500])
                result['elapsed_ms'] = round((time.perf_counter() - start) * 1000, 3)
                print(json.dumps(result), flush=True)
            return
        processed = 0
        while not stop.is_set() and (args.continuous or processed < (args.max_tasks or 1)):
            start = time.perf_counter()
            result = verify_one(store, args.worker, args.lease_seconds, args.cache_size, **options)
            if result:
                processed += 1
                result['elapsed_ms'] = round((time.perf_counter() - start) * 1000, 3)
                print(json.dumps(result), flush=True)
            elif args.continuous:
                stop.wait(2)
            else:
                return


if __name__ == '__main__':
    main()
