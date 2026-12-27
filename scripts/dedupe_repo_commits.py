"""Compare the original GitHub Repo pins offline. No schema initialization or task execution."""
import argparse
from collections import Counter
from contextlib import closing
import csv
import json
from pathlib import Path
import sys

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datacollect import repo_origin
from datacollect.repo_policy import grouped_command
from datacollect.store import Store


def reconcile_inventory(store, *, apply=False):
    """Inspect every source, then re-read only matching groups in short transactions."""
    count = store.query("SELECT COUNT(*) AS n FROM data_source_registry WHERE channel='GitHub'")[0]['n']
    lookup = repo_origin.CommitLookup()
    lookup.update(store)
    groups = lookup.others
    comparable = len(lookup.first) + sum(len(others) for others in groups.values())
    missing = store.query(
        "SELECT s.source_id,s.project FROM data_source_registry s WHERE s.channel='GitHub' AND NOT EXISTS "
        "(SELECT 1 FROM data_candidate c WHERE c.source_id=s.source_id AND c.kind='repo' AND c.native_key='repo') "
        "ORDER BY s.source_id")
    changes, skipped = [], []
    for commit in sorted(groups):
        sources = lookup.peers(commit)
        if apply:
            store.conn.begin()
        try:
            decisions = repo_origin.reconcile(store, commit, sources, apply=apply)
            if apply:
                store.conn.commit()
        except ValueError as exc:
            if apply:
                store.conn.rollback()
            skipped.append(dict(commit_sha=commit, reason=str(exc)))
            continue
        except BaseException:
            if apply:
                store.conn.rollback()
            raise
        if not decisions:
            skipped.append(dict(commit_sha=commit, reason='no eligible group'))
        changes.extend(decisions)
    losers = [r for r in changes if r['superseded_by']]
    summary = dict(database=store.database, applied=apply, sources=count, comparable=comparable,
                   missing_candidates=missing, invalid_candidates=count - len(missing) - comparable,
                   distinct_commits=len(lookup.first), duplicate_groups=len(groups),
                   group_sizes=dict(Counter(len(others) + 1 for others in groups.values())),
                   group_members=sum(1 + len(group) for group in groups.values()),
                   superseded=len(losers), changed_sources=sum(r['changed'] for r in changes),
                   changed_superseded=sum(r['changed'] for r in losers),
                   superseded_with_pr=sum((r['merged_prs'] or 0) > 0 for r in losers),
                   superseded_merged_prs=sum(r['merged_prs'] or 0 for r in losers),
                   skipped=skipped)
    return summary, changes


@grouped_command
def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--apply', action='store_true', help='Persist the election, retaining all candidates')
    parser.add_argument('--csv', type=Path)
    args = parser.parse_args(argv)
    with closing(Store()) as store:
        if not args.apply:
            store.execute('SET SESSION TRANSACTION READ ONLY')
        summary, changes = reconcile_inventory(store, apply=args.apply)
    if args.csv:
        with args.csv.open('w', encoding='utf-8-sig', newline='') as stream:
            writer = csv.DictWriter(stream, fieldnames=('commit_sha', 'source_id', 'project', 'stars',
                'merged_prs', 'winner', 'superseded_by', 'changed'))
            writer.writeheader()
            writer.writerows(changes)
    print(json.dumps(summary, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
