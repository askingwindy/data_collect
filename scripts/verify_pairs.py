"""Verify original pairs outside the index writer."""
import argparse
from contextlib import closing
import json
import math
from pathlib import Path
import socket
import os
import sys
import time

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datacollect.pair_review import verify_one
from datacollect.store import Store
from datacollect.worker import stop_on_signal


def main():
    parser = argparse.ArgumentParser(allow_abbrev=False)
    parser.add_argument('--worker', default=f'{socket.gethostname()}:{os.getpid()}')
    parser.add_argument('--lease-seconds', type=int, default=600)
    parser.add_argument('--interval', type=float, default=2.0, help='Idle poll wait seconds in --continuous mode')
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--continuous', action='store_true')
    mode.add_argument('--max-tasks', type=int, help='Process at most N claims, stopping when idle (default 1)')
    args = parser.parse_args()
    if args.max_tasks is not None and args.max_tasks < 1:
        parser.error('Use a positive task limit')
    if not math.isfinite(args.interval) or args.interval <= 0:
        parser.error('Use a positive interval')
    if args.lease_seconds < 1 or not args.worker.strip():
        parser.error('Use a positive lease and a nonempty worker')
    with stop_on_signal() as stop, closing(Store()) as store:
        processed = 0
        while not stop.is_set() and (args.continuous or processed < (args.max_tasks or 1)):
            start = time.perf_counter()
            try:
                result = verify_one(store, args.worker, args.lease_seconds)
            except Exception as exc:
                if not args.continuous:
                    raise
                print(json.dumps(dict(error=type(exc).__name__, message=str(exc)[:200])), flush=True)
                conn = getattr(store, 'conn', None)
                if conn is not None:
                    try:
                        conn.ping(reconnect=True)
                    except Exception:
                        pass
                stop.wait(args.interval)
                continue
            if result:
                processed += 1
                result['elapsed_ms'] = round((time.perf_counter() - start) * 1000, 3)
                print(json.dumps(result), flush=True)
            elif args.continuous:
                stop.wait(args.interval)
            else:
                return


if __name__ == '__main__':
    main()
