"""Run one signature merge or poll the existing MySQL buffer."""
import argparse
import json
from pathlib import Path
import sys
import time

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datacollect.dedup import merge_pending
from datacollect.store import Store


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--limit', type=int, default=100000)
    parser.add_argument('--workers', type=int, default=2)
    parser.add_argument('--cache-size', type=int, default=16, help='Unused here. Configure the LRU on verify_pairs.py')
    parser.add_argument('--interval', type=int, default=0, help='Seconds between merges, zero for one pass')
    args = parser.parse_args()
    while True:
        store = Store()
        try:
            result = merge_pending(store, limit=args.limit, workers=args.workers, cache_size=args.cache_size)
            print(json.dumps(result), flush=True)
        finally:
            store.close()
        if not args.interval:
            return
        time.sleep(args.interval)


if __name__ == '__main__':
    main()
