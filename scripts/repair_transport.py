"""Requeue explicit failed GitHub IDs using their original inventory's transport. No network."""
import argparse
from contextlib import closing, nullcontext
import json
from pathlib import Path
import re
import sys

if __package__ in (None, ''):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datacollect.discovery import _candidate, _manifest_row, _rights, transport_change
from datacollect.origins import path_parts
from datacollect.pair_review import transaction
from datacollect.store import Store


def inventory(directory):
    directory = Path(directory)
    report = json.loads((directory/'discovery.json').read_bytes())
    stats, = report['projects']
    source, commit, project = stats['tree_source'], stats['commit'], stats['project']
    path_parts(project)
    if (source not in ('api', 'archive') or stats['status'] != 'complete'
            or not re.fullmatch('[a-f0-9]{40}', commit)):
        raise ValueError('A complete pinned project inventory is required')
    folder = directory/'trees'/project.casefold()
    tree = json.loads((folder/f'{source}.json').read_bytes())
    if (tree['truncated'] or tree['project'] != project or tree['commit'] != commit
            or (folder/'commit.txt').read_text().strip() != commit):
        raise ValueError('Directory identity differs from the original pinned inventory')
    return stats, tree['blobs'], _rights(tree['blobs'])


def inspect_failure(store, item_id, source):
    stats, blobs, licences = source
    found = store.items([item_id])
    if not found:
        raise ValueError('Unknown item')
    row = found[0]
    if row['status'] != 'failed' or any(row.get(k) is not None for k in (
            'text_id', 'raw_location', 'rights_location', 'boundary_note', 'processing_note')):
        raise ValueError('Only failed, unprocessed originals without retained evidence can change transport')
    key = row['native_key']
    if row['project'] != stats['project'] or key not in blobs:
        raise ValueError('Original missing from the specified inventory')
    obj = _candidate(stats['project'], key, *blobs[key], False, licences, blobs)
    if obj['reason'] != 'limit':
        raise ValueError('Not an eligible complete source with a licence witness')
    from_archive = stats['tree_source'] == 'archive'
    new = _manifest_row(dict(stats, transport='archive' if from_archive else 'raw'), obj)
    attempts = store.query('SELECT * FROM data_collection_attempt WHERE item_id=%s ORDER BY attempt_id', (item_id,))
    if (not attempts or len(attempts) != row['attempts']
            or any(a['outcome'] not in ('failed', 'interrupted', 'deferred') or not a['ended_at']
                   or a['raw_key'] or a['rights_key'] for a in attempts)):
        raise ValueError('Inconsistent attempt evidence or previous retained material')
    latest = attempts[-1]
    failure = latest['reason'] or ''
    if latest['outcome'] != 'failed' or failure != row['reason']:
        raise ValueError('Current status disagrees with the last completed failure')
    if from_archive:
        received = latest['bytes_in']
        if (received <= 0 or received == row['expected_bytes'] or failure not in (
                f"ValueError: Incomplete/changed original: received {received}, expected {row['expected_bytes']}",
                'ValueError: Received more bytes than the registered original' if received > row['expected_bytes'] else None)):
            raise ValueError('Expected a failed raw transfer with an observed length mismatch')
    elif failure not in ('ValueError: Missing, repeated or wrong-sized archive member',
                         'ValueError: Invalid archive rights witness'):
        raise ValueError('Expected a failed archive member or licence lookup against a Git tree')
    proof = dict(project=row['project'], native_key=key, expected_bytes=row['expected_bytes'],
                 witness=obj['witness'], commit=stats['commit'], tree_source=stats['tree_source'],
                 attempt_id=latest['attempt_id'], failure=failure, previous_url=row['url'], url=new['url'],
                 previous_rights_url=row['rights_url'], rights_url=new['rights_url'])
    if not transport_change(row, new, proof):
        raise ValueError('Source, licence, commit or byte count differs from the inventory')
    return proof


def repair(store, directory, item_ids, *, apply=False):
    source = inventory(directory)
    results = []
    # Requeue a single pinned archive in one short transaction so workers claim it as a unit.
    with transaction(store) if apply else nullcontext():
        for item in sorted(set(item_ids)):
            if apply:
                store.query('SELECT item_id FROM data_candidate WHERE item_id=%s FOR UPDATE', (item,))
            try:
                proof = inspect_failure(store, item, source)
            except ValueError as exc:
                results.append(dict(item_id=item, result='ineligible', reason=str(exc)))
                continue
            if apply:
                store.event(item, 'origin_transport', 'queued', json.dumps(proof, ensure_ascii=False))
                store.execute("UPDATE data_candidate SET url=%s,rights_url=%s,status='queued',worker=NULL,"
                              "lease_until=NULL,next_run_at=NOW(6) WHERE item_id=%s",
                              (proof['url'], proof['rights_url'], item))
            results.append(dict(item_id=item, result='queued' if apply else 'eligible', **proof))
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument('--inventory', type=Path, required=True, help='One project discovery directory')
    parser.add_argument('--item-id', type=int, action='append', required=True)
    parser.add_argument('--apply', action='store_true')
    args = parser.parse_args()
    with closing(Store()) as store:
        results = repair(store, args.inventory, args.item_id, apply=args.apply)
    print(json.dumps(results, ensure_ascii=False))
    return int(any(r['result'] == 'ineligible' for r in results))


if __name__ == '__main__':
    raise SystemExit(main())
