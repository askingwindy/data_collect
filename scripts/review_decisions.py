"""Validate or import a CSV of explicit, source-bound human decisions."""
import argparse
import json
from pathlib import Path
import sys

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datacollect.review_decisions import import_decisions, read_decisions
from datacollect.store import Store, WORK
from datacollect.text import CounterTokens


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('csv', type=Path)
    parser.add_argument('--apply', action='store_true', help='Write explicit decisions; default is read-only dry-run')
    parser.add_argument('--select', action='store_true', help='Process only a separate formal-selection list')
    parser.add_argument('--tokenizer', default=str(WORK / 'models/qwen2.5.json'))
    args = parser.parse_args()
    rows = read_decisions(args.csv)
    needs_counter = any(r.get('stage') in ('quality', 'select') and r.get('decision') in ('passed', 'selected') for r in rows)
    counter = CounterTokens(args.tokenizer) if needs_counter else None
    store = Store()
    try:
        report = import_decisions(store, rows, apply=args.apply, select=args.select, counter=counter)
        print(json.dumps(report, ensure_ascii=False, indent=2))
        return 1 if report['counts'].get('blocked') else 0
    finally:
        store.close()


if __name__ == '__main__':
    raise SystemExit(main())
