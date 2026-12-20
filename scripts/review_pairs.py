"""Poll review tasks with an explicitly configured Python model adapter."""
import argparse
from contextlib import closing
from importlib import import_module
import json
from pathlib import Path
import socket
import os
import sys

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datacollect.pair_review import consume
from datacollect.store import Store
from datacollect.worker import stop_on_signal


def main():
    parser = argparse.ArgumentParser(allow_abbrev=False)
    adapters = parser.add_mutually_exclusive_group(required=True)
    adapters.add_argument('--model', help='Configured adapter module:callable')
    adapters.add_argument('--llm-config', type=Path, help='Explicit bounded HTTP adapter JSON configuration')
    parser.add_argument('--worker', default=f'{socket.gethostname()}:{os.getpid()}')
    parser.add_argument('--lease-seconds', type=int, default=600)
    parser.add_argument('--priority', choices=['fifo', 'release'], default='fifo')
    parser.add_argument('--continuous', action='store_true')
    args = parser.parse_args()
    if args.llm_config:
        from datacollect.llm_adapter import Adapter, Config
        model = Adapter(Config(**json.loads(args.llm_config.read_text(encoding='utf-8'))))
    else:
        module, function = args.model.split(':')
        model = getattr(import_module(module), function)
        if not callable(model):
            parser.error('Expected model callable')
    with stop_on_signal() as stop, closing(Store()) as store:
        while not stop.is_set():
            result = consume(store, args.worker, model, args.lease_seconds, priority=args.priority)
            if result:
                print(json.dumps(result), flush=True)
            if result and result.get('status') == 'budget_exhausted':
                return
            if not args.continuous:
                return
            if not result or result.get('status') == 'budget_busy':
                stop.wait(2)


if __name__ == '__main__':
    main()
