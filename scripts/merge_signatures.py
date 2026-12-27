"""Run one signature merge or poll the existing MySQL buffer."""
import argparse
from contextlib import closing
import json
from pathlib import Path
import sys

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datacollect.dedup import merge_pending, rebuild_index
from datacollect.store import Store
from datacollect.worker import stop_on_signal


from datacollect.repo_policy import grouped_command


@grouped_command
def main():
    parser = argparse.ArgumentParser(allow_abbrev=False)
    parser.add_argument('--limit', type=int, default=100000)
    parser.add_argument('--workers', type=int, default=2)
    parser.add_argument('--interval', type=int, default=0, help='Seconds between merges, zero for one pass')
    parser.add_argument('--min-pending', type=int, default=1, help='Merge at this many valid buffered signatures')
    parser.add_argument('--max-wait', type=int, default=0, help='Flush on the first poll after this age in seconds')
    parser.add_argument('--rebuild', action='store_true', help='Replace the index and OSS backup from checked bodies')
    args = parser.parse_args()
    if min(args.interval, args.max_wait) < 0 or not 1 <= args.min_pending <= args.limit or args.workers < 1:
        parser.error('Check worker count, merge limits and wait times')
    if (args.min_pending > 1 or args.max_wait) and not (args.interval and args.min_pending > 1 and args.max_wait):
        parser.error('Batching requires --interval, --min-pending greater than 1 and --max-wait')
    if args.rebuild:
        if args.interval:
            parser.error('--rebuild is a one-time operation')
        with closing(Store()) as store:
            print(json.dumps(rebuild_index(store, limit=args.limit, workers=args.workers)), flush=True)
        return
    with stop_on_signal() as stop:
        while not stop.is_set():
            with closing(Store()) as store:
                result = merge_pending(store, limit=args.limit, workers=args.workers,
                                       min_pending=args.min_pending, max_wait=args.max_wait)
                print(json.dumps(result), flush=True)
            if not args.interval or stop.wait(args.interval):
                return


if __name__ == '__main__':
    main()
