"""Generate local dev human review materials without changing any business state."""
import argparse
import json
import os
from pathlib import Path
import sys

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datacollect.review_kit import build_review_kit
from datacollect.store import Store


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--ids-file', type=Path, help='JSON array or object with item_ids and optional pair_task_ids')
    parser.add_argument('--pair-task-id', type=int, action='append', default=[], help='Explicit current pair task ID, repeat per task')
    parser.add_argument('--out', type=Path, required=True)
    parser.add_argument('--link-root', type=Path, help='Stable original object root for local links')
    parser.add_argument('--quality-evidence', type=Path, help='Historical quality JSON keyed by text_id; source binding checked')
    args = parser.parse_args()
    if os.getenv('DATACOLLECT_MODE', 'dev') != 'dev':
        parser.error('Only local dev mode is supported')
    if args.ids_file is None and not args.pair_task_id:
        parser.error('Provide --ids-file and/or explicit --pair-task-id')
    scope = json.loads(args.ids_file.read_text(encoding='utf-8')) if args.ids_file else {}
    if isinstance(scope, list):
        scope = {'item_ids': scope}
    quality = json.loads(args.quality_evidence.read_text()) if args.quality_evidence else None
    store = Store()
    try:
        result = build_review_kit(store, scope.get('item_ids', []), args.out,
            conditional_ids=scope.get('conditional_item_ids', []), blocking_tasks=scope.get('blocking_tasks'),
            license_materials=scope.get('license_materials'), link_root=args.link_root, quality_evidence=quality,
            pair_task_ids=[*scope.get('pair_task_ids', []), *args.pair_task_id])
        print(json.dumps({k: v for k, v in result.items() if k not in ('items', 'pairs')}, ensure_ascii=False, indent=2))
    finally:
        store.close()


if __name__ == '__main__':
    main()
