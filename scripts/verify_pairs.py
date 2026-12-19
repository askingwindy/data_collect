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

from datacollect.pair_review import verify_one
from datacollect.store import Store


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--cache-size', type=int, default=32)
    parser.add_argument('--worker', default=f'{socket.gethostname()}:{os.getpid()}')
    parser.add_argument('--lease-seconds', type=int, default=600)
    parser.add_argument('--continuous', action='store_true')
    args = parser.parse_args()
    store = Store()
    try:
        while True:
            start = time.perf_counter()
            result = verify_one(store, args.worker, args.lease_seconds, args.cache_size)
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
