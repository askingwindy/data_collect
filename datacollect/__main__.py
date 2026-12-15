import argparse
import json
import os
import socket

from .pipeline import manifest, run
from .preview import export, readback
from .store import ROOT, WORK, Store
from .text import CounterTokens


def main():
    parser = argparse.ArgumentParser(description='DataCollect 未审核内部小样 CLI')
    parser.add_argument('command', choices=['init', 'register', 'run', 'status', 'retry', 'recover', 'export', 'verify'])
    parser.add_argument('--manifest', default=str(ROOT / 'examples/pilot.csv'))
    parser.add_argument('--tokenizer', default=str(WORK / 'models/qwen2.5.json'))
    parser.add_argument('--directory', default=str(WORK / 'preview'))
    parser.add_argument('--worker', default=f'{socket.gethostname()}:{os.getpid()}')
    parser.add_argument('--item', type=int)
    parser.add_argument('--reason')
    args = parser.parse_args()
    if args.command == 'verify':
        from pathlib import Path
        _, stats = readback(Path(args.directory) / 'data/part-000001.jsonl', CounterTokens(args.tokenizer))
        print(json.dumps(stats, ensure_ascii=False))
        return
    store = Store()
    try:
        if args.command == 'init':
            store.init()
            print('Trial InnoDB tables ready; existing records preserved')
            return
        if args.command in ('retry', 'recover'):
            if args.item is None or not args.reason:
                parser.error('retry/recover requires --item and --reason; recover also requires stopped --worker')
            store.retry(args.item, args.reason, args.worker if args.command == 'recover' else None)
            print(json.dumps({'item_id': args.item, 'status': 'queued'}))
            return
        from pathlib import Path
        if Path(args.manifest).resolve() != (ROOT / 'examples/pilot.csv').resolve():
            raise ValueError('This trial is scoped to examples/pilot.csv; expansion requires a separate decision')
        rows = manifest(args.manifest)
        ids = [store.register(row) for row in rows]
        if args.command == 'register':
            print(json.dumps({'registered_unique': len(set(ids)), 'item_ids': ids}))
        elif args.command == 'status':
            items = store.items(ids)
            print(json.dumps([{k: r[k] for k in ('item_id', 'status', 'attempts', 'token_count', 'reason', 'duplicate_of')}
                              for r in items], ensure_ascii=False, indent=2))
        elif args.command == 'run':
            results = run(store, ids, args.worker, CounterTokens(args.tokenizer))
            print(json.dumps({'processed_this_run': len(results), 'registered_unique': len(set(ids))}))
        else:
            print(json.dumps(export(store, ids, CounterTokens(args.tokenizer), args.directory), ensure_ascii=False))
    finally:
        store.close()


if __name__ == '__main__':
    main()
