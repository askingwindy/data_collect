"""Inventory original GitHub repos and merged PRs. A page commits before its cursor advances."""
import argparse
import csv
import json
import os
from contextlib import closing, nullcontext
from pathlib import Path
import sys

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datacollect.assembly import DOMAINS
from datacollect.github_native import FIELDS, inventory, project_name, search
from datacollect.pipeline import manifest
from datacollect.search_plan import RANGES
from datacollect.store import Store
from scripts.catalog_projects import load_catalogs


def projects(path, labels):
    with path.open(encoding='utf-8-sig', newline='') as stream:
        column = None
        for row in csv.reader(stream):
            if not row or not row[0].strip():
                continue
            if row[0].strip() == 'project':
                column = row.index('domain') if 'domain' in row else None
                continue
            project = row[0].strip()
            if column is not None and column < len(row) and row[column].strip() in DOMAINS:
                labels.setdefault(project.lower(), row[column].strip())
            yield project


def save(path, state):
    if path:
        path.parent.mkdir(parents=True, exist_ok=True)
        temp = path.with_name(f'.{path.name}.{os.getpid()}')
        temp.write_text(json.dumps(state), encoding='utf-8')
        temp.replace(path)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument('--project', action='append', default=[], help='owner/repo, repeatable')
    parser.add_argument('--projects-file', type=Path, action='append', default=[], help='One project per line or project-first CSV with optional domain')
    parser.add_argument('--catalog', type=Path, action='append', default=[], help='Local Homebrew or Debian index')
    parser.add_argument('--search', action='append', default=[], help='GitHub repository search terms')
    parser.add_argument('--search-ranges', action='store_true', help='Use built-in topic/language and size ranges')
    parser.add_argument('--search-pages', type=int, default=1, help='1 to 10 pages per query')
    parser.add_argument('--line', choices=['repo', 'pr', 'both'], default='both')
    parser.add_argument('--pages', type=int, help='Maximum PR pages per project per run')
    parser.add_argument('--manifest', type=Path, help='Append discovery rows to this CSV')
    parser.add_argument('--register', action='store_true', help='Publish pages directly to the configured MySQL queue')
    parser.add_argument('--refresh', action='store_true', help='Restart inventory for previously completed repositories')
    parser.add_argument('--state', type=Path, help='Resume unfinished PR pages using this local cursor file')
    args = parser.parse_args(argv)
    if not (args.register or args.manifest):
        parser.error('Use --register or --manifest')
    if not 1 <= args.search_pages <= 10 or (args.pages is not None and args.pages <= 0):
        parser.error('Expected a positive page limit and 1..10 search pages')
    if not (args.project or args.projects_file or args.catalog or args.search or args.search_ranges):
        parser.error('Specify a repository list, catalog or search')
    if args.state and args.state == args.manifest:
        parser.error('Use different paths for --state and --manifest')
    state = json.loads(args.state.read_text()) if args.state and args.state.exists() else {}
    scope = dict(line=args.line, manifest=str(args.manifest.resolve()) if args.manifest else None,
                 register=args.register, database=os.getenv('DATACOLLECT_DB_NAME') if args.register else None)
    if state.setdefault('scope', scope) != scope:
        parser.error('Discovery cursor belongs to another output scope')
    cursors = state.setdefault('cursors', {})
    labels = {}
    names = list(args.project)
    errors = []
    for path in args.projects_file:
        try:
            names.extend(projects(path, labels))
        except (OSError, ValueError, csv.Error) as exc:
            errors.append(dict(path=str(path), error=str(exc)))
    catalog, issues = load_catalogs(args.catalog)
    errors.extend(issues)
    names.extend(r['project'] for r in catalog)
    if args.search_ranges:
        args.search.extend(q for q, _ in RANGES)
    for q in args.search:
        cursor = None
        try:
            for _ in range(args.search_pages):
                found, cursor, count = search(q, cursor)
                names.extend(found)
                print(json.dumps(dict(query=q, repository_count=count, page_projects=len(found),
                                      search_limit=1000)), flush=True)
                if cursor is None:
                    break
        except Exception as exc:
            errors.append(dict(query=q, error=str(exc)))
    unique = {}
    for name in names:
        try:
            unique[project_name(name)] = None
        except ValueError as exc:
            errors.append(dict(project=name, error=str(exc)))
    seen = set()
    if args.manifest:
        args.manifest.parent.mkdir(parents=True, exist_ok=True)
        if args.manifest.exists() and args.manifest.stat().st_size:
            seen.update((row['project'], row['native_key']) for row in manifest(args.manifest))
    totals = dict(repo=0, pr=0, manifest_new=0, pages=0)
    with closing(Store()) if args.register else nullcontext() as store:
        for name in unique:
            if name in cursors and cursors[name] is None and not args.refresh:
                continue
            cursor = cursors.get(name)
            try:
                pages = 0
                while True:
                    rows, following = inventory(name, cursor, args.line, errors=errors)
                    if name in labels:
                        for row in rows:
                            row['domain'] = labels[name]
                    if store and rows:
                        try:
                            store.register_group(rows)
                        except ValueError:
                            for row in rows:
                                try:
                                    store.register(row)
                                except ValueError as exc:
                                    errors.append(dict(project=name, native_key=row['native_key'], error=str(exc)))
                    if args.manifest:
                        with args.manifest.open('a', newline='', encoding='utf-8') as stream:
                            writer = csv.DictWriter(stream, FIELDS)
                            if not stream.tell():
                                writer.writeheader()
                            for row in rows:
                                key = row['project'], row['native_key']
                                if key not in seen:
                                    writer.writerow(row)
                                    seen.add(key)
                                    totals['manifest_new'] += 1
                            stream.flush()
                            os.fsync(stream.fileno())
                    for row in rows:
                        totals[row['kind']] += 1
                    pages += 1
                    totals['pages'] += 1
                    cursor = following
                    cursors[name] = cursor
                    save(args.state, state)
                    print(json.dumps(dict(project=name, page_rows=len(rows), next_cursor=cursor)), flush=True)
                    if not cursor or pages == args.pages:
                        break
            except Exception as exc:
                errors.append(dict(project=name, error=str(exc)[:500], cursor=cursor))
    print(json.dumps(dict(discovered=totals, errors=errors), ensure_ascii=False))
    return int(bool(errors))


if __name__ == '__main__':
    raise SystemExit(main())
