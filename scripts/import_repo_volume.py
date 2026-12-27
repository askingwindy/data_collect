"""Import local repository facts without registering or reopening candidates.

Operation is offline. Historical flagship rows without IDs may supply a soft
sorting hint for a unique, already identified registry name, unless local
evidence conflicts. Hints never replace a known count or change identity.
"""
import argparse
from collections import Counter, defaultdict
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


def stored_facts(source):
    meta = source.get('repo_meta') or {}
    if isinstance(meta, str):
        try:
            meta = json.loads(meta)
        except ValueError:
            meta = {}
    if not isinstance(meta, dict):
        meta = {}
    return {key: merged_count(source.get(key, meta.get(key)))
            for key in ('stars', 'merged_prs', 'disk_kb')}


def stored_count(source):
    return stored_facts(source)['merged_prs']


def record_facts(record):
    return dict(stars=merged_count(record.get('stars')),
                merged_prs=record_count(record), disk_kb=merged_count(record.get('disk_kb')))


def save_repo_volumes(store, records, sources):
    """Persist facts by immutable ID in bounded batches, never changing identity."""
    facts, discovery = {}, {}
    for record in records:
        project = str(record.get('project') or '').strip().lower()
        repo_id = record.get('repo_id') or record.get('github_repo_id') or record.get('_repository_id')
        source = sources.get(project)
        if not repo_id or not source or source.get('github_repo_id') != repo_id:
            continue
        commit, tree = record.get('discovery_commit_sha'), record.get('discovery_tree_sha')
        if all(isinstance(oid, str) and len(oid) == 40
               and all(c in '0123456789abcdefABCDEF' for c in oid) for oid in (commit, tree)):
            discovery[source['source_id']] = dict(source_id=source['source_id'], github_repo_id=repo_id,
                                                 commit_sha=commit, tree_sha=tree)
        values = {k: v for k, v in record_facts(record).items() if v is not None}
        if not values:
            continue
        current = facts.setdefault(source['source_id'], dict(source_id=source['source_id']))
        for key, value in values.items():
            if key == 'merged_prs':
                value = max(value, current.get(key, value), stored_count(source) or 0)
            current[key] = value
    existing = {r['source_id']: stored_facts(r) for r in sources.values()}
    updates = [dict(source_id=sid, **{k: v for k, v in row.items()
                                   if k != 'source_id' and existing[sid].get(k) != v})
               for sid, row in facts.items()]
    updates = [row for row in updates if len(row) > 1]
    if updates:
        store.set_repo_facts_batch(updates)
    if discovery:
        store.set_repo_discovery_batch(list(discovery.values()))
    return set(facts)


def import_repo_volumes(store, *, screen_path, flagship_path=None):
    """Import local facts without network, candidates or discovery-state writes."""
    registry = store.query(
        'SELECT source_id, project, github_repo_id, repo_meta FROM data_source_registry WHERE channel=%s',
        ('GitHub',),
    )
    name_counts = Counter(r['project'].lower() for r in registry)
    sources = {r['project'].lower(): r for r in registry if name_counts[r['project'].lower()] == 1}
    by_id = defaultdict(list)
    for source in registry:
        if source.get('github_repo_id'):
            by_id[source['github_repo_id']].append(source)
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
                matches = by_id.get(repo_id, [])
                if not repo_id or len(matches) != 1:
                    stats['identity_unmatched'] += 1
                    continue
                source = matches[0]
                project = source['project'].lower()
                if project not in sources:
                    stats['identity_unmatched'] += 1
                    continue
                identities[project] = repo_id
                values = record_facts(record)
                if values['merged_prs'] is None:
                    stats['unknown_counts'] += 1
                key = (project, repo_id)
                merged = records.setdefault(key, dict(project=project, repo_id=repo_id))
                for name, value in values.items():
                    if value is not None:
                        merged[name] = max(value, merged.get(name, value)) if name == 'merged_prs' else value
    if flagship_path is not None and Path(flagship_path).exists():
        fallback_projects = set()
        screened_keys = {key for key, row in records.items() if row.get('merged_prs') is not None}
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
                if (not source or not repo_id or source.get('github_repo_id') != repo_id
                        or len(by_id.get(repo_id, [])) != 1):
                    stats['identity_unmatched'] += 1
                    continue
                if value is None:
                    stats['unknown_counts'] += 1
                    continue
                key = (project, repo_id)
                if key in screened_keys or stored_count(source) is not None:
                    stats['flagship_existing_counts'] += 1
                    continue
                target = records.setdefault(key, dict(project=project, repo_id=repo_id))
                target['merged_prs'] = max(value, target.get('merged_prs', value))
                if fallback:
                    fallback_projects.add(project)
        stats['flagship_name_fallback'] = len(fallback_projects)
    stats['updated_sources'] = sum(
        any(value is not None and (stored_facts(sources[record['project']])[key] is None
            or (value > stored_facts(sources[record['project']])[key] if key == 'merged_prs'
                else value != stored_facts(sources[record['project']])[key]))
            for key, value in record_facts(record).items())
        for record in records.values())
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
