"""Closed repository groups at the delivery boundary; no persistent side ledger."""
from collections import Counter, defaultdict
import json
import os


def require_complete(store, ids, *, batch_id=None, lock=False):
    ids = set(ids)
    rows = store.items(sorted(ids))
    if len(rows) != len(ids):
        raise ValueError('Unknown object in repository group')
    sources = sorted({row['source_id'] for row in rows})
    if lock and sources:
        # Lock every source before any candidate/text row, in global source order.
        for start in range(0, len(sources), 1000):
            store.query('SELECT source_id FROM data_source_registry FORCE INDEX (PRIMARY) '
                        'WHERE source_id IN %s ORDER BY source_id FOR UPDATE', (sources[start:start+1000],))
        rows = store.items(sorted(ids))
    members = defaultdict(set)
    for row in rows:
        members[row['source_id']].add(row['item_id'])
    cutoffs = set()
    for source_id in sources:
        state = store.repo_group_state(source_id, batch_id=batch_id, lock=lock)
        if not state['ready']:
            raise ValueError('Repository group is not complete: ' + str(state.get('reason', source_id)))
        cutoffs.add(state.get('merged_before'))
        if len(cutoffs) > 1:
            raise ValueError('Delivery repository groups must share one merged cutoff')
        if members[source_id] != set(state['item_ids']):
            raise ValueError('Delivery must contain the entire repository group')
    return store.items(sorted(ids)) if lock else rows


def _candidate_rows(store):
    """One cheap inventory hint; only chosen sources incur authoritative group reads."""
    rows = store.query(
        "SELECT c.item_id,c.source_id,t.primary_language,"
        "CAST(JSON_UNQUOTE(JSON_EXTRACT(s.repo_meta,'$.pr_inventory.merged_before')) AS CHAR(64)) AS merged_before FROM data_text t "
        'JOIN data_candidate c ON c.item_id=t.winner_item_id '
        'JOIN data_source_registry s ON s.source_id=c.source_id '
        "WHERE t.content_status='selected' AND t.batch_id IS NULL "
        "AND t.dedup_state='checked' AND c.status='selected' "
        "AND (JSON_EXTRACT(s.repo_meta,'$.pr_inventory.exhausted')=true "
        "OR COALESCE(JSON_UNQUOTE(JSON_EXTRACT(s.repo_meta,'$.pr_inventory.closed_reason')),'') NOT IN ('','null')) "
        "AND COALESCE(JSON_EXTRACT(s.repo_meta,'$.pr_inventory.sealed'),0)=0 "
        "AND JSON_EXTRACT(s.repo_meta,'$.pr_inventory.merged_before') IS NOT NULL "
        "AND (c.kind='repo' OR (c.kind='pr' AND "
        "JSON_UNQUOTE(JSON_EXTRACT(c.boundary_note,'$.inventory_merged_before'))="
        "JSON_UNQUOTE(JSON_EXTRACT(s.repo_meta,'$.pr_inventory.merged_before'))))")
    return sorted(rows, key=lambda row: (row['source_id'], row['item_id']))


# Bound both memory and the number of subset transitions per candidate.
_MAX_BALANCE_STATES = 4096


def seal(store, rows, batch_id):
    """Called under source locks in the same transaction as whole-group assignment."""
    sources = sorted({row['source_id'] for row in rows})
    for source_id in sources:
        store.execute("UPDATE data_source_registry SET repo_meta=JSON_SET("
            "COALESCE(repo_meta,JSON_OBJECT()),'$.pr_inventory.sealed',%s),"
            "pr_queue_at=NULL,pr_refill_at=NULL WHERE source_id=%s", (batch_id, source_id))


def _greedy_addition(groups, counts, capacity):
    """Bounded fallback: try complementary languages first, checking the whole-batch denominator.

    Three linear scans after sorting keep large pools bounded. A temporarily
    unbalanced prefix is retained only if a later entire group repairs it.
    """
    from .delivery import language_share_report
    aggregate = counts.copy()
    for group in groups:
        aggregate.update(group[2])
    programming = language_share_report(counts)['programming']
    if not programming:
        programming = language_share_report(aggregate)['programming']
    dominant = max(programming, key=programming.get) if programming else None
    def complement(index):
        report = language_share_report(groups[index][2])
        other = sum(n for lang, n in report['programming'].items() if lang != dominant)
        return (other == 0, -other / len(groups[index][1]), len(groups[index][1]), index)
    indices = list(range(len(groups)))
    orders = [sorted(indices, key=complement), indices,
              sorted(indices, key=lambda i: (len(groups[i][1]), complement(i)))]
    best, best_size = None, 0
    for order in orders:
        combined, size, selected = counts.copy(), 0, []
        for index in order:
            _, ids, langs = groups[index]
            if size + len(ids) > capacity:
                continue
            size += len(ids)
            combined.update(langs)
            selected.append(index)
            if language_share_report(combined)['passed'] and size > best_size:
                best, best_size = tuple(selected), size
    return best


def _balanced_groups(groups, limit):
    """Search count-equivalent subsets up to a fixed cap, then use greedy balance."""
    from .delivery import language_share_report
    chosen, counts, total = [], Counter(), 0
    remaining = list(groups)
    while remaining:
        remaining = [g for g in remaining if total + len(g[1]) <= limit]
        if not remaining:
            break
        dominant = []
        for _, _, langs in remaining:
            report = language_share_report(counts + langs)
            dominant.append(None if report['passed'] else next(iter(report['all_denom_violations'])))
        if None not in dominant and len(set(dominant)) == 1:
            break
        states = {(0, tuple(sorted(counts.items()))): ()}
        addition = None
        for index, (_, ids, langs) in enumerate(remaining):
            additions = {}
            for (size, packed), indices in states.items():
                size += len(ids)
                if total + size > limit:
                    continue
                combined = Counter(dict(packed)) + langs
                key = size, tuple(sorted(combined.items()))
                additions.setdefault(key, indices + (index,))
            feasible = [(key, indices) for key, indices in additions.items()
                        if language_share_report(dict(key[1]))['passed']]
            if feasible:
                _, addition = max(feasible, key=lambda pair: (pair[0][0], tuple(-i for i in pair[1])))
                break
            if len(states) + len(additions) > _MAX_BALANCE_STATES:
                addition = _greedy_addition(remaining, counts, limit - total)
                break
            for key, indices in additions.items():
                states.setdefault(key, indices)
        if addition is None:
            break
        for index in addition:
            group = remaining[index]
            chosen.append(group)
            counts.update(group[2])
            total += len(group[1])
        added = set(addition)
        remaining = [g for i, g in enumerate(remaining) if i not in added]
    return chosen


def select_ids(store, rows, limit, excluded):
    """Select only complete groups, replacing unusable groups without cutting them."""
    members = defaultdict(list)
    for row in _candidate_rows(store) if rows is None else rows:
        members[row['source_id']].append(row)
    groups = []
    cutoffs = {}
    configured = os.getenv('DATACOLLECT_MERGED_BEFORE')
    if configured:
        from .repo_policy import merged_before
        configured = merged_before(configured)
    for source_id, group in sorted(members.items()):
        ids = sorted(row['item_id'] for row in group)
        cutoff = group[0].get('merged_before')
        if configured and cutoff != configured:
            continue
        if not set(ids).intersection(excluded) and len(ids) <= limit:
            cutoffs[source_id] = cutoff
            groups.append((source_id, ids, Counter(row['primary_language'] for row in group)))
    while groups:
        pools = defaultdict(list)
        for group in groups:
            pools[cutoffs[group[0]]].append(group)
        choices = [_balanced_groups(pool, limit) for pool in pools.values()]
        chosen = max(choices, key=lambda pool: sum(len(group[1]) for group in pool), default=[])
        if not chosen:
            break
        invalid = set()
        for source_id, ids, _ in chosen:
            state = store.repo_group_state(source_id)
            if (not state['ready'] or set(state['item_ids']) != set(ids)
                    or (cutoffs[source_id] is not None and state.get('merged_before') != cutoffs[source_id])):
                invalid.add(source_id)
                reason = state.get('reason') if not state['ready'] else 'group_members_changed'
                store.event(ids[0], 'delivery_group', 'skipped', json.dumps(dict(
                    source_id=source_id, item_ids=ids, reason=reason), sort_keys=True))
        if not invalid:
            return sorted(i for _, ids, _ in chosen for i in ids)
        groups = [group for group in groups if group[0] not in invalid]
    raise ValueError('No complete balanced repository groups available for delivery')
