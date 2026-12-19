"""Verify original pairs outside the index writer and model processes."""
import argparse
import json
from pathlib import Path
import socket
import os
import sys
import time

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datacollect.pair_review import verify_one, refresh_one
from datacollect.store import Store


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--cache-size', type=int, default=32)
    parser.add_argument('--worker', default=f'{socket.gethostname()}:{os.getpid()}')
    parser.add_argument('--lease-seconds', type=int, default=600)
    parser.add_argument('--continuous', action='store_true')
    parser.add_argument('--metric-cache-bytes', type=int, default=134217728)
    parser.add_argument('--audit-rate', type=float, default=.1)
    parser.add_argument('--audit-seed', default='pair-audit')
    parser.add_argument('--allow-low-overlap', action='store_true', help='Explicitly close eligible large non-audit pairs; default observes only')
    parser.add_argument('--refresh-task-id', type=int, action='append', default=[], help='Explicitly refresh one undecided queued task; repeat per task')
    args = parser.parse_args()
    if args.refresh_task_id and (args.continuous or args.allow_low_overlap):
        parser.error('Refresh uses explicit IDs, no continuous loop or automatic closure')
    if not 0 <= args.audit_rate <= 1 or not args.audit_seed or args.metric_cache_bytes < 0 or args.cache_size < 0:
        parser.error('Invalid audit or cache options')
    options = dict(metric_cache_bytes=args.metric_cache_bytes, audit_rate=args.audit_rate, audit_seed=args.audit_seed,
                   allow_low_overlap=args.allow_low_overlap)
    store = Store()
    try:
        if args.refresh_task_id:
            for task_id in dict.fromkeys(args.refresh_task_id):
                start = time.perf_counter()
                try:
                    result = refresh_one(store, task_id, args.worker, args.lease_seconds, args.cache_size, **options)
                except Exception as exc:
                    result = dict(task_id=task_id, error=type(exc).__name__, reason=str(exc)[:500])
                result['elapsed_ms'] = round((time.perf_counter() - start) * 1000, 3)
                print(json.dumps(result), flush=True)
            return
        while True:
            start = time.perf_counter()
            result = verify_one(store, args.worker, args.lease_seconds, args.cache_size, **options)
            if result:
                result['elapsed_ms'] = round((time.perf_counter() - start) * 1000, 3)
                print(json.dumps(result), flush=True)
            if not args.continuous:
                return
            if not result:
                time.sleep(2)
    finally:
        store.close()


if __name__ == '__main__':
    main()
