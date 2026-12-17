#!/usr/bin/env python3
"""Prepare local rights-review evidence for an existing frozen plan without approving it."""
import argparse
import csv
import json
import sys
from collections import Counter, defaultdict
from pathlib import Path
from urllib.parse import quote, unquote

if __package__ in (None, ''):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datacollect.license_evidence import (declared_materials, directory_materials, local_file,
                                          native_path, publisher_terms)
from datacollect.pipeline import write_once
from scripts.quality_sampling import csv_bytes


def records(path):
    with Path(path).open(encoding='utf-8', newline='') as stream:
        yield from csv.DictReader(stream)


def record_json(path):
    return json.loads(path.read_text(encoding='utf-8'))


def object_key(row):
    return tuple(row[k] for k in ('source', 'project', 'path', 'raw_path', 'clean_path', 'tokens'))


def prior_key(root, row):
    return row['project'], row['path'], (root / row['clean_path']).resolve(), row['tokens']


def acquisition(root, row, catalogs):
    """Check the exact object against its own acquisition folder, not the project name alone."""
    member = native_path(row['path'])
    raw = local_file(root, row['raw_path'])
    folder = raw.parent.parent
    if row['source'] == 'ASF / GitHub':
        for part in member.parts[:-1]:
            folder = folder.parent
        if raw != folder / 'raw' / member:
            raise ValueError('stored path does not match archive member')
    if folder not in catalogs:
        items = defaultdict(list)
        for obj in records(folder / 'items.csv'):
            items[obj['path']].append(obj)
        catalogs[folder] = items
    matches = [obj for obj in catalogs[folder][row['path']]
               if all(row[f] == obj[f] for f in ('project', 'url', 'raw_path', 'clean_path', 'tokens'))
               and obj['status'] == 'counted']
    if len(matches) != 1 or raw.stat().st_size != int(matches[0]['raw_bytes']):
        raise ValueError('retained object differs from acquisition record')

    if row['source'] == 'ASF / GitHub':
        report = record_json(folder / 'summary.json')
        ref = matches[0]['source_ref']
        archive = f'https://codeload.github.com/apache/{row["project"]}/tar.gz/refs/heads/{quote(ref)}'
        url = f'https://github.com/apache/{row["project"]}/blob/{quote(ref)}/{quote(member.as_posix())}'
        if (report['repository_name'], report['source_ref'], row['url']) != (row['project'], ref, url):
            raise ValueError('repository or acquisition reference mismatch')
        receipts = (json.loads(line) for line in (folder / 'requests.jsonl').read_text(encoding='utf-8').splitlines())
        if not any(r.get('url') == archive == r.get('final_url') and r.get('status') == 200 for r in receipts):
            raise ValueError('matching original archive request missing')
        return directory_materials(root, row['path'], folder / 'evidence'), bool(report['inventory_complete']), archive

    if row['source'] in ('GitHub / non-ASF', 'crates.io'):
        report = record_json(folder / 'report.json')
        url, marker, fragment = row['url'].partition('#')
        receipt = record_json(folder / 'source.json')
        archive_path = native_path(unquote(fragment))
        if (not marker or len(archive_path.parts) < 2 or archive_path.parts[1:] != member.parts
                or (report['project'], report['archive_url'], receipt['url']) != (row['project'], url, url)):
            raise ValueError('archive URL, project or member mismatch')
        return (declared_materials(root, row['path'], report['license_files'], within=folder / 'licenses'),
                bool(report['source_inventory_complete']), url)
    raise ValueError('no local archive provenance for this channel')


def prepare(plan, supply, prior, terms, root):
    by_object, previous, publishers = defaultdict(list), defaultdict(list), defaultdict(list)
    for row in supply:
        by_object[object_key(row)].append(row)
    for row in prior:
        previous[prior_key(root, row)].append(row)
    for row in terms:
        publishers[row['source_url']].append(row)
    catalogs, seen = {}, set()
    for row in plan:
        key = object_key(row)
        if key in seen:
            raise ValueError('repeated object in frozen plan')
        seen.add(key)
        observation = {k: row[k] for k in ('batch', 'source', 'project', 'path', 'clean_path', 'tokens')}
        observation.update(source_url='', materials=[], evidence='', acquisition_complete=None,
                           archive_url='', review_status='pending_no_automatic_pass', issue='')
        try:
            if row['batch'] == 'retention':
                matches = previous[prior_key(root, row)]
                if len(matches) != 1:
                    raise ValueError('prior review evidence missing or ambiguous')
                receipt = matches[0]
                evidence = local_file(root, receipt['evidence'])
                binding = record_json(evidence)
                observation['source_url'] = receipt['source_url']
                if (binding['source_url'] != receipt['source_url'] or binding['source_member'] != receipt['archive_member']
                        or (root / binding['raw_path']).resolve() != (root / row['raw_path']).resolve()
                        or (root / binding['clean_path']).resolve() != (root / row['clean_path']).resolve()):
                    raise ValueError('prior evidence disagrees with object identity')
                observation['evidence'] = evidence.relative_to(root).as_posix()
                refs = [{'path': m, 'local_path': evidence.parent / 'materials' / native_path(m)}
                        for m in binding['material_members']]
                # Include recorded supplements without treating them as current authorization.
                for ref in refs:
                    try:
                        path = local_file(root, ref['local_path'], within=evidence.parent / 'materials')
                        if not path.stat().st_size:
                            raise ValueError('empty declaration')
                        observation['materials'].append(dict(native_path=ref['path'], scope='prior_item_receipt',
                            local_path=path.relative_to(root).as_posix(), status='located_unreviewed'))
                    except (OSError, ValueError):
                        observation['materials'].append(dict(native_path=ref['path'], scope='prior_item_receipt',
                                                            status='unavailable'))
            else:
                candidates = by_object[key]
                if len(candidates) != 1:
                    raise ValueError('supply source identity missing or ambiguous')
                obj = candidates[0]
                observation['source_url'] = obj['url']
                if row['source'] in ('ASF / GitHub', 'GitHub / non-ASF', 'crates.io'):
                    mats, complete, archive = acquisition(root, obj, catalogs)
                    observation.update(materials=mats, acquisition_complete=complete, archive_url=archive)
                for ref in publishers[obj['url']]:
                    try:
                        material = publisher_terms(root, obj['url'], ref)
                    except (OSError, KeyError, ValueError) as error:
                        material = dict(native_path=ref.get('terms_url',''), scope='publisher_terms',
                                        status='unavailable', reason=type(error).__name__)
                    observation['materials'].append(material)
        except (OSError, ValueError, KeyError, TypeError) as exc:
            observation.update(materials=[], issue=(str(exc) if type(exc) is ValueError else type(exc).__name__))
        observation['material_status'] = ('located_unreviewed'
            if any(m['status'] == 'located_unreviewed' for m in observation['materials'])
            else 'missing_or_unbound')
        yield observation


def run(plan, supply, prior, terms, root, output):
    observations = list(prepare(plan, supply, prior, terms, Path(root).resolve()))
    summary = {'scope': 'local_material_candidates_not_license_or_human_approval', 'objects': len(observations),
               'by_batch': {batch: dict(Counter(row['material_status'] for row in observations if row['batch'] == batch))
                            for batch in sorted({r['batch'] for r in observations})},
               'acquisition_incomplete': sum(r['acquisition_complete'] is False for r in observations)}
    label_fields = ('batch', 'source', 'project', 'path', 'clean_path', 'tokens', 'source_url')
    blank = [{k: row[k] for k in label_fields}
             | dict(rights_decision='', reviewer='', minutes='', basis='') for row in observations]
    out = Path(output)
    files = (('material-index.json', (json.dumps(observations, ensure_ascii=False, indent=2) + '\n').encode()),
                       ('rights-labels-blank.csv', csv_bytes(blank)),
                       ('summary.json', (json.dumps(summary, ensure_ascii=False, indent=2) + '\n').encode()))
    for name, data in files:
        if (out / name).exists() and (out / name).read_bytes() != data:
            raise ValueError('Existing review file differs; use a separate output directory')
    for name, data in files:
        write_once(out / name, data)
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('plan', 'supply', 'output'):
        parser.add_argument('--' + name, required=True)
    parser.add_argument('--prior', help='Existing per-item evidence receipts CSV, not approvals')
    parser.add_argument('--terms', help='Optional CSV with source_url, terms_url and local_path')
    parser.add_argument('--root', default='.')
    args = parser.parse_args()
    summary = run(records(args.plan), records(args.supply), records(args.prior) if args.prior else (),
                  records(args.terms) if args.terms else (), args.root, args.output)
    print(json.dumps(summary, ensure_ascii=False))


if __name__ == '__main__':
    main()
