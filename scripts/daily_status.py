"""Reconcile discovery evidence with the current read-only collection ledger."""
import argparse
import json
from pathlib import Path
import sys

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datacollect.store import Store
from datacollect.supply_report import supply_report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    scope = parser.add_mutually_exclusive_group(required=True)
    scope.add_argument('--discovery', type=Path, help='Directory containing a two-line manifest.csv')
    scope.add_argument('--registered', action='store_true', help='Count the whole MySQL queue once across batches')
    parser.add_argument('--output', type=Path)
    args = parser.parse_args()
    store = Store()
    try:
        report = supply_report(store, args.discovery)
    finally:
        store.close()
    data = json.dumps(report, ensure_ascii=False, indent=2)
    if args.output:
        args.output.write_text(data + '\n', encoding='utf-8')
    else:
        print(data)


if __name__ == '__main__':
    main()
