import argparse
from collections import Counter
from contextlib import closing, nullcontext
import json
import os
import socket

from .pipeline import manifest, register_manifest, run
from .preview import export, verify
from .store import WORK, Store
from .text import CounterTokens
from .worker import stop_on_signal
from .repo_policy import command_environment


@command_environment
def main():
    parser = argparse.ArgumentParser(allow_abbrev=False, description='DataCollect 未审核内部小样 CLI')
    parser.add_argument('command', choices=['init', 'register', 'run', 'status', 'retry', 'recover',
                                           'export', 'verify', 'quality', 'holds', 'resolve-hold',
                                           'semantic-review', 'delivery', 'delivery-verify', 'close-repo'])
    parser.add_argument('--manifest')
    parser.add_argument('--tokenizer', default=str(WORK / 'models/qwen2.5.json'))
    parser.add_argument('--directory', help='Preview directory, or a separate directory for a delivery batch')
    parser.add_argument('--worker')
    parser.add_argument('--line', choices=['pr', 'repo', 'both'], help='run only: collection line')
    parser.add_argument('--no-pr-refill', action='store_true', help='run only: consume registered tasks without PR inventory requests')
    parser.add_argument('--shard-id', type=int, help='Collection shard owned by this worker (default from DATACOLLECT_SHARD_ID or 1)')
    parser.add_argument('--worker-index', type=int, help='Zero-based index of this process on the machine')
    parser.add_argument('--attempt', type=int, help='recover only: exact attempt number of the stopped worker on this node')
    parser.add_argument('--continuous', action='store_true', help='Poll registered tasks until stopped')
    parser.add_argument('--max-batches', type=int, help='Run up to N registered queue claims, stopping when idle')
    parser.add_argument('--item', type=int)
    parser.add_argument('--source-id', type=int, help='close-repo only: exact data_source_registry.source_id')
    parser.add_argument('--reason')
    parser.add_argument('--decision', choices=['passed', 'rejected'])
    parser.add_argument('--reviewer')
    parser.add_argument('--review-id', type=int, help='Exact blocking review ID to resolve for --item')
    parser.add_argument('--batch')
    parser.add_argument('--sampling-records', help='Human sampling CSV. delivery-verify computes a read-only supplement')
    parser.add_argument('--rows-per-part', type=int, default=1000)
    parser.add_argument('--ids-file', help='JSON array of already registered item IDs; limits delivery scope')
    parser.add_argument('--auto-mix', type=int,
                        help='delivery only: auto-select up to N balanced unassigned selected items')
    parser.add_argument('--allow-internal-imbalance', action='store_true',
                        help='delivery only: permit internal trial batches exceeding the 80%% programming language cap')
    parser.add_argument('--fast', action='store_true',
                        help='delivery/delivery-verify only: skip redundant Qwen2.5 recount and per-row raw rebuild')
    args = parser.parse_args()
    if args.command in ('init', 'register', 'run', 'delivery', 'delivery-verify', 'quality', 'retry', 'recover'):
        os.environ.setdefault('DATACOLLECT_GROUPED', '1')
    if (args.line is not None or args.no_pr_refill) and args.command != 'run':
        parser.error('--line and --no-pr-refill require run')
    if args.line is not None:
        os.environ['DATACOLLECT_COLLECT_KIND'] = args.line
    if args.shard_id is not None:
        if args.shard_id < 1 or args.shard_id > 65535:
            parser.error('--shard-id must be between 1 and 65535')
        os.environ['DATACOLLECT_SHARD_ID'] = str(args.shard_id)
    if args.worker_index is not None:
        if args.worker_index < 0:
            parser.error('--worker-index must be nonnegative')
        os.environ['DATACOLLECT_WORKER_INDEX'] = str(args.worker_index)
    if args.command == 'close-repo' and (
            args.source_id is None or args.source_id < 1 or not (args.reason or '').strip()):
        parser.error('close-repo requires a positive --source-id and a nonempty --reason')
    if args.command in ('retry', 'recover') and (
            args.item is None or args.item < 1 or not (args.reason or '').strip()):
        parser.error('retry/recover requires a positive --item and a nonempty --reason')
    if args.command == 'recover':
        if not (args.worker or '').strip() or args.attempt is None or args.attempt < 1:
            parser.error('recover requires the stopped local --worker and its exact --attempt (attempt_id)')
    elif args.attempt is not None or (args.command == 'retry' and args.worker is not None):
        parser.error('Use recover for a stopped worker. Only recover accepts --attempt. retry takes no --worker.')
    if args.sampling_records and args.command not in ('delivery', 'delivery-verify'):
        parser.error('--sampling-records requires delivery or delivery-verify')
    if args.allow_internal_imbalance and args.command != 'delivery':
        parser.error('--allow-internal-imbalance requires delivery')
    if args.fast and args.command not in ('delivery', 'delivery-verify'):
        parser.error('--fast requires delivery or delivery-verify')
    if args.auto_mix is not None:
        if args.command != 'delivery':
            parser.error('--auto-mix requires delivery')
        if args.auto_mix < 1:
            parser.error('--auto-mix must be a positive integer')
        if args.manifest or args.ids_file:
            parser.error('--auto-mix is mutually exclusive with --manifest and --ids-file')
    if args.continuous and (args.command != 'run' or args.manifest):
        parser.error('--continuous consumes the registered queue only. Register a manifest separately')
    if args.max_batches is not None and (args.command != 'run' or args.manifest or args.continuous or args.max_batches < 1):
        parser.error('run --max-batches requires a positive limit and a previously registered queue, without --manifest or --continuous')
    if not args.manifest and (args.command in ('register', 'export') or
                              (args.command == 'delivery' and not args.ids_file and args.auto_mix is None)):
        parser.error('Provide --manifest with registered GitHub repositories or pull requests')
    if args.command in ('export', 'verify') and not args.directory:
        args.directory = str(WORK / 'preview')
    if args.command == 'verify':
        stats = verify(args.directory, CounterTokens(args.tokenizer))
        print(json.dumps(stats, ensure_ascii=False))
        return
    if args.command == 'run':
        from .repo_policy import grouped, merged_before, collection_defaults
        if grouped() and os.getenv('DATACOLLECT_COLLECT_KIND', 'both') != 'repo':
            merged_before()
        collection_defaults()
    with stop_on_signal() if args.command == 'run' else nullcontext() as stop, closing(Store()) as store:
        if args.command == 'init':
            try:
                store.init()
                print('InnoDB tables ready; existing records preserved')
            except ValueError as error:
                parser.error(str(error))
            return
        if args.command == 'quality':
            from .selection import record_quality
            if args.item is None or not args.decision or not args.reviewer or not args.reason:
                parser.error('quality requires --item --decision --reviewer --reason')
            print(json.dumps(record_quality(store, args.item, args.decision, args.reviewer, args.reason,
                                             CounterTokens(args.tokenizer)), ensure_ascii=False))
            return
        if args.command in ('holds', 'resolve-hold', 'semantic-review'):
            from .selection import review_state, resolve_hold, record_semantic_review
            if args.item is None:
                parser.error('holds/resolve-hold/semantic-review requires --item')
            if args.command == 'holds':
                _, holds, _ = review_state(store, args.item)
                result = dict(item_id=args.item, unresolved=holds)
            else:
                if not args.reviewer or not args.reason:
                    parser.error('resolve-hold/semantic-review requires --reviewer --reason')
                if args.command == 'resolve-hold':
                    if args.review_id is None:
                        parser.error('resolve-hold requires --review-id')
                    result = resolve_hold(store, args.item, args.review_id, args.reviewer, args.reason)
                else:
                    result = record_semantic_review(store, args.item, args.reviewer, args.reason)
            print(json.dumps(result, ensure_ascii=False, default=str))
            return
        if args.command in ('delivery', 'delivery-verify'):
            from pathlib import Path
            from .delivery import export_delivery, verify_delivery
            if not args.batch:
                parser.error('delivery/delivery-verify requires --batch')
            counter = CounterTokens(args.tokenizer)
            if args.command == 'delivery-verify':
                result = verify_delivery(store, args.batch, counter, sampling_records=args.sampling_records,
                                         fast=True if args.fast else None)
            else:
                if args.auto_mix is not None:
                    ids = None
                elif args.ids_file:
                    ids = json.loads(Path(args.ids_file).read_text(encoding='utf-8'))
                    if not isinstance(ids, list) or any(type(i) is not int or i < 1 for i in ids):
                        parser.error('--ids-file must contain a JSON array of positive integer IDs')
                else:
                    ids = [store.lookup(row) for row in manifest(args.manifest)]
                result = export_delivery(store, args.batch, ids, args.directory, args.rows_per_part, counter,
                                         sampling_records=args.sampling_records,
                                         enforce_language_share=not args.allow_internal_imbalance,
                                         fast=True if args.fast else None,
                                         auto_mix=args.auto_mix)
            print(json.dumps(result, ensure_ascii=False))
            return
        if args.command == 'close-repo':
            try:
                result = store.close_repo_inventory(args.source_id, reason=args.reason)
            except ValueError as error:
                parser.error(str(error))
            print(json.dumps(result, ensure_ascii=False))
            return
        if args.command in ('retry', 'recover'):
            try:
                if args.command == 'recover':
                    store.retry(args.item, args.reason, args.worker, attempt=args.attempt)
                else:
                    store.retry(args.item, args.reason)
            except ValueError as error:
                parser.error(str(error))
            print(json.dumps({'item_id': args.item, 'status': 'queued'}))
            return
        if args.command == 'run' and not args.manifest:
            worker = args.worker or f'{socket.gethostname()}:{os.getpid()}'
            counter = CounterTokens(args.tokenizer)
            batches = 0
            try:
                while not stop.is_set() and (args.max_batches is None or batches < args.max_batches):
                    if (run(store, None, worker, counter, once=True, stop=stop, refill=not args.no_pr_refill)
                            or getattr(store, '_refill_progress', False) is True):
                        batches += 1
                    elif args.continuous:
                        stop.wait(2)
                    else:
                        break
                return
            except KeyboardInterrupt:
                return
        if args.command in ('register', 'run'):
            ids, errors = register_manifest(store, args.manifest)
            summary = {'registered_unique': len(set(ids))}
            if errors:
                summary['manifest_errors'] = errors
            if args.command == 'register':
                summary['item_ids'] = ids
            else:
                worker = args.worker or f'{socket.gethostname()}:{os.getpid()}'
                counter = CounterTokens(args.tokenizer)
                results = run(store, ids, worker, counter, stop=stop) if ids else []
                # A retried item may appear several times, including a failed
                # attempt shared with every other item in the same PR request.
                latest = {r['item_id']: r['status'] for r in results}
                summary['processed_this_run'] = len(latest)
                if latest:
                    summary['last_status_this_run'] = Counter(latest.values())
            print(json.dumps(summary, ensure_ascii=False))
            return
        if args.command == 'status' and not args.manifest:
            print(json.dumps(store.query("SELECT kind,status,COUNT(*) AS items FROM data_candidate "
                                         "GROUP BY kind,status ORDER BY kind,status")))
            return
        ids = [store.lookup(row) for row in manifest(args.manifest)]
        if args.command == 'status':
            items = store.items(ids)
            print(json.dumps([{k: r[k] for k in ('item_id', 'status', 'attempts', 'token_count', 'reason', 'text_id')}
                              for r in items], ensure_ascii=False, indent=2))
        else:
            print(json.dumps(export(store, ids, CounterTokens(args.tokenizer), args.directory), ensure_ascii=False))


if __name__ == '__main__':
    main()
