"""Build an uncollected large-source manifest from saved directory inventories.

This command is offline: it never refreshes archives, downloads source bodies,
opens the trial database or claims accepted supply. Business keys exclude an
upstream tag so a second revision of a historical object is not a new sample.
"""
import argparse
from collections import Counter
import json
from pathlib import Path, PurePosixPath
import sys
from urllib.parse import quote

if __package__ in (None, ''):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts.sample_sources import FIELDS, PROJECTS, exclusion, manifest, write_csv

HISTORY = tuple(Path('examples') / name for name in (
    'pilot.csv', 'independent_c.csv', 'source_survey.csv', 'stratified.csv'))
KEY_FIELDS = ('channel', 'project', 'kind', 'native_key')


def business_key(row):
    return tuple(row[field] for field in KEY_FIELDS)


def source_row(spec, entry):
    path, project = entry['native_key'], spec['project']
    tag = quote(spec['tag'], safe='')
    return dict(channel='GitHub', project=project, kind='code', native_key=path,
                url=f'https://raw.githubusercontent.com/{project}/{tag}/{quote(path)}',
                rights_url=f'https://github.com/{project}/blob/{tag}/{spec["rights"]}',
                domain=spec['domain'], primary_language=spec['languages'][PurePosixPath(path).suffix],
                type='完整源码', expected_bytes=entry['bytes'])


def cached_entries(spec, inventory):
    cache = inventory / (spec['project'].replace('/', '_') + '.json')
    data = json.loads(cache.read_text(encoding='utf-8'))
    archive_url = (f'https://codeload.github.com/{spec["project"]}/tar.gz/refs/tags/'
                   + quote(spec['tag'], safe=''))
    if (data['project'], data['tag'], data['archive_url']) != (spec['project'], spec['tag'], archive_url):
        raise ValueError('Saved directory inventory belongs to a different project or upstream tag')
    entries = data['entries']
    paths = set()
    for entry in entries:
        path = entry['native_key']
        if (not path or path.startswith('/') or '..' in PurePosixPath(path).parts
                or type(entry['bytes']) is not int or entry['bytes'] < 0):
            raise ValueError('Invalid original object path or byte count in saved inventory')
        if path in paths:
            raise ValueError(f'Repeated original object path: {path}')
        paths.add(path)
    return sorted(entries, key=lambda entry: entry['native_key'])


def select_remaining(inventory, history, min_bytes=64000):
    if min_bytes <= 0:
        raise ValueError('min_bytes must be positive')
    historical, history_counts = set(), []
    for path in history:
        rows = manifest(path)
        keys = {business_key(row) for row in rows}
        if len(keys) != len(rows):
            raise ValueError(f'Repeated business key in historical manifest: {path}')
        history_counts.append(dict(path=str(path), rows=len(rows), already_seen=len(keys & historical)))
        historical.update(keys)
    selected, excluded_previous, projects, failures = [], [], [], []
    for spec in PROJECTS:
        project = spec['project']
        try:
            entries = cached_entries(spec, inventory)
        except (OSError, ValueError, KeyError, TypeError) as exc:
            failures.append(dict(project=project, reason=f'{type(exc).__name__}: {exc}'))
            continue
        exclusions = Counter()
        counts = Counter()
        for entry in entries:
            size = entry['bytes']
            counts['inventory_rows'] += 1
            counts['inventory_bytes'] += size
            reason = exclusion(spec, entry)
            if reason:
                exclusions[reason] += 1
                continue
            counts['in_scope_rows'] += 1
            counts['in_scope_bytes'] += size
            if size < min_bytes:
                counts['below_min_bytes_rows'] += 1
                counts['below_min_bytes_bytes'] += size
                continue
            counts['large_rows'] += 1
            counts['large_bytes'] += size
            row = source_row(spec, entry)
            if business_key(row) in historical:
                counts['historical_rows'] += 1
                counts['historical_bytes'] += size
                excluded_previous.append(row)
                continue
            selected.append(row)
            counts['remaining_rows'] += 1
            counts['remaining_bytes'] += size
        fields = ('inventory_rows', 'inventory_bytes', 'in_scope_rows', 'in_scope_bytes',
                  'below_min_bytes_rows', 'below_min_bytes_bytes', 'large_rows', 'large_bytes',
                  'historical_rows', 'historical_bytes', 'remaining_rows', 'remaining_bytes')
        projects.append(dict(project=project, **{key: counts[key] for key in fields}, exclusions=dict(exclusions)))
    keys = {business_key(row) for row in selected}
    if len(keys) != len(selected) or keys & historical:
        raise ValueError('Remaining manifest has repeated or historical business keys')
    totals = {field: sum(project[field] for project in projects) for field in fields} if projects else {}
    report = dict(min_bytes=min_bytes, inventory=str(inventory), history=history_counts,
                  unique_historical_objects=len(historical), by_project=projects, totals=totals,
                  failures=failures, source_requests=0, archive_requests=0,
                  limitations='Directory byte counts only; remaining candidates are not token-qualified, '
                              'content-reviewed, rights-accepted or delivered samples. No final-body deduplication performed.')
    return selected, excluded_previous, report


def run(output, inventory, evidence, history=HISTORY, min_bytes=64000):
    output, inventory, evidence = Path(output), Path(inventory), Path(evidence)
    history = [Path(path) for path in history]
    if output.resolve() in {path.resolve() for path in history}:
        raise ValueError('Output must not replace a historical source manifest')
    rows, previous, report = select_remaining(inventory, history, min_bytes)
    # An identical rerun need not rewrite a manifest already under collection.
    existing = manifest(output) if output.exists() else None
    normalized = [{key: str(row[key]) for key in FIELDS} for row in rows]
    if existing is not None and existing != normalized:
        raise ValueError('Output already contains a different manifest; preserve it and choose its intended work destination')
    if existing is None:
        write_csv(output, FIELDS, rows)
    if manifest(output) != normalized:
        raise ValueError('Manifest readback differs from selected cached objects')
    evidence.mkdir(parents=True, exist_ok=True)
    write_csv(evidence / 'excluded_previous.csv', FIELDS, previous)
    report['output'] = str(output)
    (evidence / 'summary.json').write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--inventory', type=Path, default=Path('work/validation/inventory'))
    parser.add_argument('--output', type=Path, default=Path('examples/large_remaining.csv'))
    parser.add_argument('--evidence', type=Path, default=Path('work/scale/inventory'))
    parser.add_argument('--history', type=Path, action='append', help='Historical code manifest; repeat to replace the four defaults')
    parser.add_argument('--min-bytes', type=int, default=64000)
    args = parser.parse_args(argv)
    report = run(args.output, args.inventory, args.evidence,
                 HISTORY if args.history is None else args.history, args.min_bytes)
    print(json.dumps(dict(totals=report['totals'], failures=report['failures']), ensure_ascii=False, indent=2))
    return int(bool(report['failures']))


if __name__ == '__main__':
    sys.exit(main())
