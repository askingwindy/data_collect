"""Read-only reconstruction audit on a deterministic selection of retained originals."""
import argparse
from contextlib import closing
import json
from math import ceil
from pathlib import Path
import random
import sys

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datacollect.delivery import batch_row
from datacollect.sample import sample, validate_sample
from datacollect.selection import checked_rights, rebuild
from datacollect.store import Store, WORK
from datacollect.text import CounterTokens


def audit(store, ids, counter, rate=1, seed=0):
    pool = sorted(set(ids))
    if not pool or not 0 < rate <= 1 or any(type(item) is not int or item <= 0 for item in pool):
        raise ValueError('Expected positive item IDs and a sampling rate in (0, 1]')
    chosen = sorted(random.Random(seed).sample(pool, ceil(len(pool) * rate)))
    failures = []
    for item in chosen:
        stage = 'lookup'
        try:
            row, = store.items([item])
            stage = 'rights'
            checked_rights(store, row)
            stage = 'rebuild'
            text, _ = rebuild(store, row)
            stage = 'body'
            obj = validate_sample(sample(row, text))
            if (obj['id'] != row['text_sha256'].hex() or len(text.encode()) != row['text_bytes']
                    or text.count('\n') != row['line_breaks']):
                raise ValueError('Body metrics changed')
            stage = 'tokens'
            if counter.count(text) != row['token_count']:
                raise ValueError('Token count changed')
        except Exception as error:
            failures.append(dict(item_id=item, stage=stage, error=type(error).__name__))
    return dict(population=len(pool), seed=seed, rate=rate, sampled=len(chosen), items=chosen,
                passed=len(chosen) - len(failures), failures=failures)


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument('--items', type=Path, help='JSON array of item IDs')
    source.add_argument('--batch')
    parser.add_argument('--rate', type=float, default=0.01)
    parser.add_argument('--seed', type=int, default=0)
    parser.add_argument('--tokenizer', default=WORK / 'models/qwen2.5.json')
    args = parser.parse_args()
    with closing(Store()) as store:
        if args.items:
            ids = json.loads(args.items.read_bytes())
            if not isinstance(ids, list):
                parser.error('--items requires a JSON array')
        else:
            batch = batch_row(store, args.batch)
            ids = [r['item_id'] for r in store.query(
                'SELECT winner_item_id AS item_id FROM data_text WHERE batch_id=%s',
                (batch['batch_id'],))]
        result = audit(store, ids, CounterTokens(args.tokenizer), args.rate, args.seed)
    print(json.dumps(result))
    return int(bool(result['failures']))


if __name__ == '__main__':
    raise SystemExit(main())
