"""Poll review tasks with an explicitly configured Python model adapter."""
import argparse
from importlib import import_module
import json
from pathlib import Path
import socket
import os
import sys
import time

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datacollect.pair_review import consume
from datacollect.store import Store


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--model', required=True, help='Configured adapter module:callable')
    parser.add_argument('--worker', default=f'{socket.gethostname()}:{os.getpid()}')
    parser.add_argument('--lease-seconds', type=int, default=600)
    parser.add_argument('--priority', choices=['fifo', 'release'], default='fifo')
    parser.add_argument('--continuous', action='store_true')
    args = parser.parse_args()
    module, function = args.model.split(':')
    model = getattr(import_module(module), function)
    if not callable(model):
        parser.error('Expected model callable')
    store = Store()
    try:
        while True:
            result = consume(store, args.worker, model, args.lease_seconds, priority=args.priority)
            if result:
                print(json.dumps(result), flush=True)
            if not args.continuous:
                return
            if not result:
                time.sleep(2)
    finally:
        store.close()


if __name__ == '__main__':
    main()
