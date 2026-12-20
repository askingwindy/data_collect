"""Keep the existing queue supplied using pinned inventories and newly discovered public projects."""
import argparse
from contextlib import closing
import json
from pathlib import Path
import sys
import time

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from datacollect.store import Store
from datacollect.supply_feeder import RollingScans, feed
from datacollect.worker import stop_on_signal
from scripts.catalog_projects import catalog_rows


def next_wait(event, interval):
    """Wake on completed scans, or periodically recheck slots released by consumers."""
    if event.get('deferred_files') and event.get('queued_after', 0) < event.get('refill_water', 0):
        return min(interval, 5)
    if (event['status'] in ('registered', 'empty') and event.get('completed_projects')
            and event['queued_after'] < event['refill_water']):
        return min(interval, 5)
    return interval


def read_queue(store, event, history, reserve_minutes):
    """Estimate claims from actual replenishment and the change in ready work."""
    now = time.monotonic()
    queued = store.query("SELECT COUNT(*) AS n FROM data_candidate WHERE status='queued' AND next_run_at<=NOW(6)")[0]['n']
    history.append((now, queued, event['registered']))
    # Completion notifications may arrive many times a second. Keep one full minute.
    while len(history) > 1 and history[1][0] <= now - 60:
        history.pop(0)
    seconds = now - history[0][0]
    net = history[0][1] - queued + sum(row[2] for row in history[1:])
    # Start with the observed full-queue pace and adapt once we have one minute of samples.
    per_minute = max(0, net * 60 / seconds) if seconds >= 60 else 54
    event.update(queued_after=queued, estimated_claims_per_minute=round(per_minute, 1),
                 refill_water=min(event['low_water'], max(1, round(reserve_minutes * per_minute))))


def log_event(directory, start, result):
    result.update(start=start, end=time.time())
    line = json.dumps(result, ensure_ascii=False)
    with (directory / 'events.jsonl').open('a', encoding='utf-8') as stream:
        print(line, file=stream)
    print(line, flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--history', type=Path, action='append', default=[], help='Historical manifest CSV or discovery directory')
    parser.add_argument('--inventory', type=Path, action='append', default=[], help='Replay unselected GitHub entries only')
    parser.add_argument('--seeds', type=Path, default=Path(__file__).resolve().parents[1]/'examples/feeder_projects.csv')
    parser.add_argument('--no-search', action='store_true', help='Skip GitHub search; use local seed projects')
    parser.add_argument('--catalog', type=Path, help='Read additional GitHub homepages from a local Debian Sources.xz')
    parser.add_argument('--tree-source', choices=('auto','api','archive'), default='auto')
    parser.add_argument('--low-water', type=int, default=100)
    parser.add_argument('--batch-size', type=int, default=100)
    parser.add_argument('--project-limit', type=int, default=4)
    parser.add_argument('--max-per-project', type=int, default=128, help='Cap outstanding and new files per project')
    parser.add_argument('--max-raw-per-project', type=int, default=12, help='Lower cap for single-file requests')
    parser.add_argument('--scan-workers', type=int, choices=(1, 2), default=1,
                        help='Concurrent tree scans per feeder. Archive cooldown fallback runs serially.')
    parser.add_argument('--reserve-minutes', type=float, default=3,
                        help='Fast polling threshold in minutes of estimated ready work')
    parser.add_argument('--min-bytes', type=int, default=100000)
    parser.add_argument('--interval', type=float, default=60,
                        help='Maximum poll seconds. A completed scan wakes the coordinator immediately.')
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--once', action='store_true', help='Check and register at most one batch (default)')
    mode.add_argument('--continuous', action='store_true')
    args = parser.parse_args()
    if min(args.low_water, args.batch_size, args.project_limit, args.min_bytes, args.interval, args.reserve_minutes,
           args.max_per_project, args.max_raw_per_project) <= 0:
        parser.error('Limits and interval must be positive')
    args.output.mkdir(parents=True, exist_ok=True)
    history = []
    catalog = [dict(project=p, domain=d) for p,d in catalog_rows(args.catalog, set())] if args.catalog else []
    with stop_on_signal() as stop:
        scans = RollingScans(args.scan_workers, stop) if args.continuous else None
        try:
            while not stop.is_set():
                start = time.time()
                try:
                    with closing(Store()) as store:
                        result = feed(store, args.output, history=args.history, inventories=args.inventory,
                                      seeds=args.seeds, search=not args.no_search, tree_source=args.tree_source,
                                      low_water=args.low_water, batch_size=args.batch_size, project_limit=args.project_limit,
                                      min_bytes=args.min_bytes, continuous=args.continuous, stop=stop,
                                      catalog=catalog, scan_workers=args.scan_workers, max_per_project=args.max_per_project,
                                      max_raw_per_project=args.max_raw_per_project, scans=scans)
                        if args.continuous and result['status'] != 'stopped':
                            read_queue(store, result, history, args.reserve_minutes)
                except Exception as exc:
                    result = dict(status='error', error=type(exc).__name__, reason=str(exc)[:500])
                if scans:
                    scans.measure(result)
                    result['wait_seconds'] = next_wait(result, args.interval)
                log_event(args.output, start, result)
                if not scans:
                    return int(result['status'] == 'error' or bool(result.get('register_errors')))
                if result['status'] == 'error':
                    stop.wait(args.interval)
                else:
                    scans.wait(result['wait_seconds'])
        finally:
            if scans:
                stop.set()
                start = time.time()
                log_event(args.output, start, scans.close())
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
