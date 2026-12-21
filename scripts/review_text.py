"""Inspect outstanding text issues or record a single explicit human decision."""
import argparse
import json
from pathlib import Path
import sys

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datacollect.store import Store
from datacollect.text_review import list_text_reviews, resolve_text


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--show-task', type=int, help='Read one task and its immutable CPU evidence')
    parser.add_argument('--text-id', type=int, help='For reject, the specific body being rejected')
    target = parser.add_mutually_exclusive_group()
    target.add_argument('--review-id', type=int, help='Unresolved signature, hot bucket or pair finding')
    target.add_argument('--task-id', type=int, help='Queued human review with CPU evidence')
    parser.add_argument('--decision', choices=['independent', 'reject'])
    parser.add_argument('--reviewer')
    parser.add_argument('--basis')
    args = parser.parse_args()
    write = any(x is not None for x in (args.review_id, args.task_id, args.decision, args.reviewer, args.basis))
    if write and not all((args.text_id, args.review_id or args.task_id, args.decision, args.reviewer, args.basis)):
        parser.error('Provide text ID, one finding or task, decision, reviewer and basis')
    if args.show_task is not None and write:
        parser.error('--show-task is read-only')
    store = Store()
    try:
        if args.show_task is not None:
            from datacollect.pair_review import evidence
            tasks = store.query('SELECT * FROM data_pair_review_task WHERE task_id=%s', (args.show_task,))
            if not tasks:
                parser.error('Unknown task')
            task = tasks[0]
            result = dict(task=task, evidence=evidence(store, task)
                          if task['evidence_key'] else None)
        elif write:
            result = resolve_text(store, **{k: getattr(args, k) for k in
                                  ('text_id', 'review_id', 'task_id', 'decision', 'reviewer', 'basis')})
        else:
            result = list_text_reviews(store, args.text_id)
        print(json.dumps(result, ensure_ascii=False, default=str, indent=2))
    finally:
        store.close()


if __name__ == '__main__':
    main()
