"""Run deterministic quality checks. Writes are opt-in. This command never submits a delivery."""
import argparse
from contextlib import closing
import json
from pathlib import Path
import sys
import time

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from datacollect.machine_review import History, run_batch
from datacollect.store import Store, WORK
from datacollect.text import CounterTokens
from datacollect.worker import raise_schema_error, stop_on_signal


from datacollect.repo_policy import grouped_command


@grouped_command
def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument('--tokenizer', default=str(WORK / 'models/qwen2.5.json'))
    parser.add_argument('--history-root', action='append', type=Path, default=[],
                        help='Small read-only batch with part-*.jsonl or 原生代码长文_*.jsonl shards')
    parser.add_argument('--apply', action='store_true', help='Record machine-only decisions and select eligible texts')
    parser.add_argument('--limit', type=int, default=100)
    parser.add_argument('--interval', type=float, default=30)
    parser.add_argument('--shards', type=int, default=1, help='Number of workers scanning disjoint items')
    parser.add_argument('--shard', type=int, help='Unique zero-based worker index (item_id modulo --shards)')
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--items', type=Path, help='One pass over a JSON list of item IDs')
    mode.add_argument('--continuous', action='store_true')
    parser.add_argument('--recheck', action='store_true', help='Reassess previous machine deferrals in --items')
    parser.add_argument('--finalize-only', action='store_true',
                        help='Central zero-ScanCode mode: only finalize items with collector machine_screen/passed evidence')
    args = parser.parse_args()
    if args.interval <= 0 or args.limit <= 0 or (args.recheck and not args.items):
        parser.error('Positive interval and limit required. Use --recheck with --items only.')
    if args.recheck and args.finalize_only:
        parser.error('Cannot combine --recheck with --finalize-only.')
    if (args.shards != 1 or args.shard is not None) and (
            args.items or args.shard is None or not 0 <= args.shard < args.shards):
        parser.error('Use --shards N --shard I for queue scans only, with 0 <= I < N.')
    ids = None
    if args.items:
        ids = json.loads(args.items.read_bytes())
        if not isinstance(ids, list) or not ids or any(type(i) is not int or i <= 0 for i in ids):
            parser.error('Expected a nonempty JSON array of positive item IDs')
        ids = list(dict.fromkeys(ids))
    with stop_on_signal() as stop:
        history = History(args.history_root)
        counter = CounterTokens(args.tokenizer)
        after_text_id = 0
        while not stop.is_set():
            try:
                with closing(Store()) as store:
                    result = run_batch(store, history, counter, stop, apply=args.apply,
                                       items=ids, limit=args.limit, recheck=args.recheck,
                                       shards=args.shards, shard=args.shard or 0,
                                       finalize_only=args.finalize_only, after_text_id=after_text_id)
            except Exception as exc:
                raise_schema_error(exc)
                if not args.continuous:
                    raise
                result = dict(error=type(exc).__name__)
            print(json.dumps(dict(result, applied=args.apply, at=time.time()), ensure_ascii=False), flush=True)
            if not args.continuous:
                return int(bool(result['counts'].get('error')))
            # A blocked head must not starve later texts. This cursor only lives
            # in this worker; at the end of a sweep, wait then revisit old holds.
            next_text_id = result.get('next_text_id', 0)
            advanced = type(next_text_id) is int and next_text_id > after_text_id
            after_text_id = next_text_id
            if not (args.apply and advanced and len(result.get('items', ())) == args.limit):
                stop.wait(args.interval)


if __name__ == '__main__':
    raise SystemExit(main())
