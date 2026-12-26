"""Import historical merged-PR counts without registering or reopening candidates.

Operation is offline. Historical flagship rows without IDs may supply a soft
sorting hint for a unique, already identified registry name, unless local
evidence conflicts. Hints never replace a known count or change identity.
"""
import argparse
from collections import Counter
from contextlib import closing
import csv
import json
from pathlib import Path
import sys

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datacollect.store import Store


def merged_count(value):
    """Return a known nonnegative integer, preserving missing values as unknown."""
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value if value >= 0 else None
    if isinstance(value, str) and value.strip().isascii() and value.strip().isdecimal():
        return int(value.strip())
    return None


def record_count(record):
    value = merged_count(record.get('merged_prs'))
    # Old search pages never requested this field and wrote a placeholder zero.
    if (value == 0 and record.get('discovery_source') == 'graphql_search'
            and record.get('merged_prs_known') is not True):
        return None
    return value


def stored_count(source):
    meta = source.get('repo_meta') or {}
    if isinstance(meta, str):
        try:
            meta = json.loads(meta)
        except ValueError:
            return None
    return merged_count(meta.get('merged_prs')) if isinstance(meta, dict) else None


def save_repo_volumes(store, records, sources):
    """Persist matched immutable IDs; callers may map verified renamed aliases."""
    counts = {}
    for record in records:
        project = str(record.get('project') or '').strip().lower()
        repo_id = record.get('repo_id') or record.get('github_repo_id') or record.get('_repository_id')
        count = record_count(record)
        source = sources.get(project)
        if (count is None or not repo_id or not source
                or source.get('github_repo_id') != repo_id):
            continue
        source_id = source['source_id']
        previous = stored_count(source)
        if previous is not None:
            count = max(previous, count)
        counts[source_id] = max(counts.get(source_id, count), count)
    existing_counts = {r['source_id']: stored_count(r) for r in sources.values()}
    for source_id, count in counts.items():
        if existing_counts.get(source_id) != count:
            store.set_repo_volume(source_id, count)
    return set(counts)


def import_repo_volumes(store, *, screen_path, flagship_path=None):
    """Import local counts without network, candidates or discovery-state writes."""
    registry = store.query(
        'SELECT source_id, project, github_repo_id, repo_meta FROM data_source_registry WHERE channel=%s',
        ('GitHub',),
    )
    name_counts = Counter(r['project'].lower() for r in registry)
    sources = {r['project'].lower(): r for r in registry if name_counts[r['project'].lower()] == 1}
    records = {}
    identities = {}
    identity_conflicts = set()
    stats = Counter()
    stats['ambiguous_registry_names'] = sum(count > 1 for count in name_counts.values())
    if screen_path is not None and Path(screen_path).exists():
        with Path(screen_path).open(encoding='utf-8') as stream:
            for line in stream:
                try:
                    record = json.loads(line)
                except (ValueError, TypeError):
                    stats['invalid_lines'] += 1
                    continue
                if not isinstance(record, dict):
                    stats['invalid_lines'] += 1
                    continue
                project = str(record.get('project') or '').strip().lower()
                repo_id = record.get('repo_id') or record.get('github_repo_id')
                source = sources.get(project)
                if source and repo_id and source.get('github_repo_id') != repo_id:
                    identity_conflicts.add(project)
                if not source or not repo_id or source.get('github_repo_id') != repo_id:
                    stats['identity_unmatched'] += 1
                    continue
                identities[project] = repo_id
                value = record_count(record)
                if value is None:
                    stats['unknown_counts'] += 1
                    continue
                key = (project, repo_id)
                if key not in records or value > records[key]['merged_prs']:
                    records[key] = dict(project=project, repo_id=repo_id, merged_prs=value)
    if flagship_path is not None and Path(flagship_path).exists():
        fallback_projects = set()
        screened_keys = set(records)
        with Path(flagship_path).open(encoding='utf-8', newline='') as stream:
            for record in csv.DictReader(stream):
                project = str(record.get('project') or '').strip().lower()
                source = sources.get(project)
                explicit_id = record.get('repo_id') or record.get('github_repo_id')
                if not explicit_id and project in identity_conflicts:
                    stats['identity_unmatched'] += 1
                    continue
                repo_id = explicit_id or identities.get(project)
                fallback = False
                if not repo_id and source and source.get('github_repo_id') and project not in identity_conflicts:
                    repo_id = source['github_repo_id']
                    fallback = True
                value = record_count(record)
                if not source or not repo_id or source.get('github_repo_id') != repo_id:
                    stats['identity_unmatched'] += 1
                    continue
                if value is None:
                    stats['unknown_counts'] += 1
                    continue
                key = (project, repo_id)
                if key in screened_keys or stored_count(source) is not None:
                    stats['flagship_existing_counts'] += 1
                    continue
                if key not in records or value > records[key]['merged_prs']:
                    records[key] = dict(project=project, repo_id=repo_id, merged_prs=value)
                if fallback:
                    fallback_projects.add(project)
        stats['flagship_name_fallback'] = len(fallback_projects)
    stats['updated_sources'] = sum(
        stored_count(sources[record['project']]) is None
        or record['merged_prs'] > stored_count(sources[record['project']])
        for record in records.values()
    )
    saved = save_repo_volumes(store, records.values(), sources)
    stats['imported_sources'] = len(saved)
    stats['queried_sources'] = 0
    stats['saved_sources'] = len(saved)
    return dict(stats)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    root = Path(__file__).resolve().parents[1]
    parser.add_argument('--work-dir', type=Path, default=root / 'work' / 'mining')
    parser.add_argument('--screen-file', type=Path)
    parser.add_argument('--flagship-file', type=Path)
    args = parser.parse_args(argv)
    with closing(Store()) as store:
        stats = import_repo_volumes(
            store, screen_path=args.screen_file or args.work_dir / 'ecosystem-screen.jsonl',
            flagship_path=args.flagship_file or args.work_dir / 'flagship-both.csv',
        )
    print(json.dumps(stats, ensure_ascii=False))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
