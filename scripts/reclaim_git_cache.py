"""Preview one fully verified repository's new grouped Git cache reclamation."""
import argparse
import json
from pathlib import Path
import sys

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datacollect.git_cache import reclaim_grouped_cache
from datacollect.store import Store


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--project', required=True, help='Exact owner/repository; no glob or whole-cache deletion')
    parser.add_argument('--batch', required=True, help='Ledger batch name already internally verified')
    parser.add_argument('--apply', action='store_true', help='Remove this eligible git-grouped project cache; default previews')
    args = parser.parse_args()
    store = Store()
    try:
        report = reclaim_grouped_cache(store, args.project, args.batch, apply=args.apply)
        print(json.dumps(report, ensure_ascii=False, indent=2))
    finally:
        store.close()
    if args.apply and not report['eligible']:
        raise SystemExit(1)


if __name__ == '__main__':
    main()
