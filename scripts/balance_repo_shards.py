"""Rebalance existing repository shards offline while collectors are stopped.

Preview is read-only; no tables, candidates, cursors or group outcomes are changed.
Weights estimate remaining collection work, not accepted output or API cost.
"""
import argparse
import heapq
import json
import os
from pathlib import Path
import sys

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datacollect.repo_policy import excluded


def metadata(row):
    value = row.get('repo_meta') or {}
    return json.loads(value) if isinstance(value, str) else value



def remaining(row):
    total = metadata(row).get('merged_prs')
    known = type(total) is int and total >= 0
    queued = int(row.get('queued_prs') or 0)
    progress = metadata(row).get('pr_inventory') or {}
    # Exhausted inventory has no undiscovered tail. Unknown counts retain a
    # small weight, rather than being silently treated as completed work.
    if progress.get('exhausted') is True:
        return queued
    return max(queued, max(0, total - int(row.get('finished_prs') or 0)) if known else 1)


def protected(row):
    meta = metadata(row)
    progress = meta.get('pr_inventory') or {}
    if excluded(meta) or progress.get('sealed') or progress.get('closed_reason'):
        return 'closed_or_excluded'
    if row.get('working') or row.get('refill_owner'):
        return 'in_flight'
    total = metadata(row).get('merged_prs')
    if row.get('repo_rejected') or (type(total) is int and total == 0):
        return 'no_remaining_work'
    if not remaining(row) and not row.get('queued_repos'):
        return 'no_remaining_work'
    return None


def plan(rows, shard_ids):
    """Deterministic star-band / largest-remaining-first greedy placement."""
    shard_ids = tuple(sorted(set(shard_ids)))
    if not shard_ids or any(type(s) is not int or not 1 <= s <= 65535 for s in shard_ids):
        raise ValueError('shards must be positive SMALLINT IDs')
    loads = {s: 0 for s in shard_ids}
    movable, skipped = [], {}
    for row in rows:
        reason = protected(row)
        if reason:
            skipped[row['source_id']] = reason
            if reason == 'in_flight' and row['shard_id'] in loads:
                loads[row['shard_id']] += max(1, remaining(row))
        else:
            movable.append(row)
    heap = [(weight, shard) for shard, weight in loads.items()]
    heapq.heapify(heap)
    assignments = []
    for row in sorted(movable, key=lambda r: (int(r.get('repo_star_band', 5)),
                                            -remaining(r), r['source_id'])):
        weight, shard = heapq.heappop(heap)
        cost = max(1, remaining(row))  # keep Repo-only work visible
        assignments.append(dict(source_id=row['source_id'], old_shard=row['shard_id'],
                                shard_id=shard, weight=cost))
        loads[shard] = weight + cost
        heapq.heappush(heap, (weight + cost, shard))
    return assignments, loads, skipped


SELECT = """SELECT s.source_id,s.shard_id,s.repo_star_band,s.repo_meta,
 IS_USED_LOCK(CONCAT('dc:pr:',LEFT(DATABASE(),32),':',s.source_id)) refill_owner,
 COALESCE(c.working,0) working,COALESCE(c.queued_prs,0) queued_prs,
 COALESCE(c.finished_prs,0) finished_prs,COALESCE(c.queued_repos,0) queued_repos,
 COALESCE(c.repo_rejected,0) repo_rejected
 FROM data_source_registry s LEFT JOIN (
 SELECT source_id,SUM(status='working' OR lease_until IS NOT NULL) working,
 SUM(kind='pr' AND status='queued') queued_prs,
 SUM(kind='pr' AND status NOT IN ('queued','working')) finished_prs,
 SUM(kind='repo' AND status='queued') queued_repos,
 SUM(kind='repo' AND status IN ('rejected','quality_rejected','duplicate')) repo_rejected
 FROM data_candidate GROUP BY source_id) c ON c.source_id=s.source_id
 WHERE s.channel='GitHub'"""


def read_rows(store):
    # Sorting wide JSON in MySQL can exceed the default 256 KiB sort buffer.
    # Keep the original logical order without putting repo_meta in filesort.
    return sorted(store.query(SELECT), key=lambda row: row['source_id'])


def apply_plan(store, assignments):
    """One source per short transaction; recheck ownership and closed groups."""
    changed, skipped = 0, []
    for assignment in assignments:
        if assignment['old_shard'] == assignment['shard_id']:
            continue
        sid = assignment['source_id']
        lock = store._refill_lock_name(sid)
        if store.query('SELECT GET_LOCK(%s,0) AS acquired', (lock,))[0]['acquired'] != 1:
            skipped.append(sid)
            continue
        try:
            store.conn.begin()
            rows = store.query('SELECT source_id,shard_id,repo_meta FROM data_source_registry '
                               'WHERE source_id=%s FOR UPDATE', (sid,))
            if not rows or rows[0]['shard_id'] != assignment['old_shard']:
                skipped.append(sid)
                store.conn.rollback()
                continue
            row = rows[0]
            counts = store.query("SELECT SUM(status='working' OR lease_until IS NOT NULL) working, "
                "SUM(kind='pr' AND status='queued') queued_prs, "
                "SUM(kind='pr' AND status NOT IN ('queued','working')) finished_prs, "
                "SUM(kind='repo' AND status='queued') queued_repos, "
                "SUM(kind='repo' AND status IN ('rejected','quality_rejected','duplicate')) repo_rejected "
                "FROM data_candidate WHERE source_id=%s", (sid,))[0]
            row.update(counts)
            if protected(row):
                skipped.append(sid)
                store.conn.rollback()
                continue
            store.execute('UPDATE data_source_registry SET shard_id=%s WHERE source_id=%s',
                          (assignment['shard_id'], sid))
            store.conn.commit()
            changed += 1
        except BaseException:
            store.conn.rollback()
            raise
        finally:
            store.query('SELECT RELEASE_LOCK(%s)', (lock,))
    return dict(changed=changed, skipped_changed_or_busy=skipped)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--database', required=True, help='existing DB, must match DATACOLLECT_DB_NAME')
    parser.add_argument('--shards', required=True, help='comma-separated target shard IDs')
    parser.add_argument('--apply', action='store_true')
    parser.add_argument('--collectors-stopped', action='store_true', help='explicitly confirm all collectors and discovery are stopped')
    args = parser.parse_args(argv)
    if args.database != os.getenv('DATACOLLECT_DB_NAME'):
        parser.error('--database must match DATACOLLECT_DB_NAME; no implicit target')
    if args.apply and not args.collectors_stopped:
        parser.error('--apply requires --collectors-stopped; stop collection and discovery first')
    try:
        shards = tuple(int(s) for s in args.shards.split(','))
        plan([], shards)
        if len(set(shards)) != len(shards):
            raise ValueError('duplicate shard IDs')
    except ValueError as exc:
        parser.error(str(exc))
    from datacollect.store import Store
    store = Store()  # Connect only: never initialize or upgrade a target database.
    try:
        if not args.apply:
            store.execute('START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY')
        rows = read_rows(store)
        assignments, loads, skipped = plan(rows, shards)
        if not args.apply:
            store.conn.rollback()
        print(json.dumps(dict(database=args.database, preview=not args.apply,
            sources=len(rows), movable=len(assignments), protected=len(skipped),
            moves=sum(a['old_shard'] != a['shard_id'] for a in assignments),
            estimated_load=loads), sort_keys=True))
        if args.apply:
            print(json.dumps(apply_plan(store, assignments), sort_keys=True))
    finally:
        store.close()


if __name__ == '__main__':
    main()
