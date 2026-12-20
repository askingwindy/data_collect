"""Run one signature merge or poll the existing MySQL buffer."""
import argparse
from contextlib import closing
import json
from pathlib import Path
import sys

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datacollect.dedup import merge_pending
from datacollect.store import Store
from datacollect.worker import stop_on_signal


def main():
    parser = argparse.ArgumentParser(allow_abbrev=False)
    parser.add_argument('--limit', type=int, default=100000)
    parser.add_argument('--workers', type=int, default=2)
    parser.add_argument('--cache-size', type=int, default=16, help='Unused here. Configure the LRU on verify_pairs.py')
    parser.add_argument('--interval', type=int, default=0, help='Seconds between merges, zero for one pass')
    args = parser.parse_args()
    if args.interval < 0:
        parser.error('Use a nonnegative interval')
    with stop_on_signal() as stop:
        while not stop.is_set():
            with closing(Store()) as store:
                result = merge_pending(store, limit=args.limit, workers=args.workers, cache_size=args.cache_size)
                print(json.dumps(result), flush=True)
            if not args.interval or stop.wait(args.interval):
                return


if __name__ == '__main__':
    main()
