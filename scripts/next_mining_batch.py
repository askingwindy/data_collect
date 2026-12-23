"""Select the next project slice for a controlled candidate-mining cycle.

The ranked list is produced offline by ``prioritize_github.py``.  Registered
projects come from the configured MySQL database, so a cycle never re-selects
a project that is already in the collection queue.  This helper only writes a
project list; the caller still runs the normal GitHub inventory/registration
entry point (``discover_github.py --register``).
"""
import argparse
import csv
import json
from pathlib import Path
import sys

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))


def ranked_rows(path):
    with Path(path).open(encoding='utf-8-sig', newline='') as stream:
        reader = csv.DictReader(stream)
        if 'project' not in (reader.fieldnames or ()):
            raise ValueError('Ranked candidates need a project column')
        for row in reader:
            project = (row.get('project') or '').strip()
            if project:
                yield dict(row, project=project)


def choose(rows, known, limit, *, catalog_only=False):
    """Return at most ``limit`` unseen projects in ranked order."""
    if limit < 1:
        raise ValueError('limit must be positive')
    seen = set(known)
    picked, seen_this_run = [], set()
    for row in rows:
        project = row['project']
        if project in seen or project in seen_this_run:
            continue
        if catalog_only and str(row.get('catalog_match', '')).strip() != '1':
            continue
        picked.append(row)
        seen_this_run.add(project)
        if len(picked) == limit:
            break
    return picked


def registered_projects(store):
    return {row['project'].decode('utf-8') if isinstance(row['project'], bytes)
            else row['project'] for row in store.query('SELECT DISTINCT project FROM data_source_registry')}


def write_projects(path, rows):
    path = Path(path)
    if path.exists():
        raise ValueError(f'Choose a fresh output path: {path}')
    path.parent.mkdir(parents=True, exist_ok=True)
    fields = ['project']
    extra = [key for key in ('basis', 'catalog_match', 'catalog_license', 'archive_prs')
             if rows and key in rows[0]]
    with path.open('w', newline='', encoding='utf-8') as stream:
        writer = csv.DictWriter(stream, fields + extra)
        writer.writeheader()
        for row in rows:
            writer.writerow({key: row.get(key, '') for key in fields + extra})


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument('--ranked', type=Path, required=True, help='prioritize_github pr-projects.csv')
    parser.add_argument('--output', type=Path, required=True, help='Fresh project CSV for discover_github')
    parser.add_argument('--limit', type=int, default=5)
    parser.add_argument('--catalog-only', action='store_true',
                        help='Only choose rows with catalog_match=1')
    args = parser.parse_args(argv)
    if args.limit < 1:
        parser.error('--limit must be positive')
    from contextlib import closing
    from datacollect.store import Store

    with closing(Store()) as store:
        known = registered_projects(store)
    try:
        rows = list(ranked_rows(args.ranked))
        picked = choose(rows, known, args.limit, catalog_only=args.catalog_only)
        write_projects(args.output, picked)
    except (OSError, ValueError, csv.Error) as exc:
        parser.error(str(exc))
    print(json.dumps(dict(selected=len(picked), output=str(args.output),
                          projects=[row['project'] for row in picked]), ensure_ascii=False))
    return 0 if picked else 3


if __name__ == '__main__':
    raise SystemExit(main())
