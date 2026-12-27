"""Shared fixed-commit election for mining, offline reconciliation and collection."""
from collections import defaultdict
from contextlib import contextmanager
import json
import re

from .repo_policy import explicitly_excluded

PIN = re.compile(r'https://github\.com/[^/]+/[^/]+/tree/([0-9a-f]{40})', re.I)
FINAL = {'rejected', 'quality_rejected', 'duplicate'}


def pinned_commit(url):
    match = PIN.fullmatch(url or '')
    return match[1].lower() if match else None


def metadata(row):
    value = row.get('repo_meta')
    return value if isinstance(value, dict) else json.loads(value or '{}')


def closed_without_pr(store, source, meta):
    inventory = meta.get('pr_inventory') or {}
    if not inventory.get('merged_before') or not (inventory.get('exhausted') or inventory.get('closed_reason')):
        return False
    # A failed, deferred or unreviewed object may still qualify under its own ID.
    return not store.query(
        "SELECT item_id FROM data_candidate WHERE source_id=%s AND kind='pr' "
        "AND status NOT IN ('duplicate','rejected','quality_rejected') AND " +
        store._inventory_candidate_sql() + " LIMIT 1", (source,))


def related_sources(store, sources):
    """Follow only exact commits and verified (tree, true root) pairs, in either order."""
    found = set(sources)
    fields = 'source_id,origin_commit_sha,origin_tree_sha,origin_root_sha'
    rows = store.query('SELECT ' + fields + ' FROM data_source_registry WHERE source_id IN %s', (tuple(found),))
    commits, trees = set(), set()
    while rows:
        new_commits = {r['origin_commit_sha'] for r in rows if r['origin_commit_sha']} - commits
        new_trees = {(r['origin_tree_sha'], r['origin_root_sha']) for r in rows
                     if r['origin_tree_sha'] and r['origin_root_sha']} - trees
        rows = []
        if new_commits:
            commits.update(new_commits)
            rows += store.query('SELECT ' + fields + ' FROM data_source_registry FORCE INDEX (origin_commit) '
                "WHERE channel='GitHub' AND origin_commit_sha IN %s", (tuple(new_commits),))
        if new_trees:
            trees.update(new_trees)
            rows += store.query('SELECT ' + fields + ' FROM data_source_registry FORCE INDEX (origin_tree_root) '
                "WHERE channel='GitHub' AND (origin_tree_sha,origin_root_sha) IN %s", (tuple(new_trees),))
        found.update(r['source_id'] for r in rows)
    return tuple(sorted(found))


def lock_existing(store, lookup, rows):
    """Take existing peers before a registration can update an alias or a source's facts."""
    names = {r['project'] for r in rows}
    ids = {r.get('github_repo_id') or r.get('_repository_id') for r in rows} - {None}
    sources = set()
    for field, keys in (('project', names), ('github_repo_id', ids)):
        if keys:
            sources.update(r['source_id'] for r in store.query(
                "SELECT source_id FROM data_source_registry WHERE channel='GitHub' AND " + field + " IN %s",
                (tuple(keys),)))
    for row in rows:
        sources.update(lookup.peers(pinned_commit(row['url'])))
    if sources:
        store.query('SELECT source_id FROM data_source_registry WHERE source_id IN %s ORDER BY source_id FOR UPDATE',
                    (related_sources(store, sources),))


def representative(store, matches):
    """Assigned groups stay pinned. Never displace an admitted text with an untested copy."""
    ids = tuple(r['source_id'] for r in matches)
    assigned = {r['source_id'] for r in store.query('SELECT DISTINCT source_id FROM data_text '
        'WHERE source_id IN %s AND batch_id IS NOT NULL', (ids,))}
    states = {r['source_id']: r for r in store.query(
        "SELECT c.source_id,c.status,t.content_status FROM data_candidate c "
        "LEFT JOIN data_text t ON t.text_id=c.text_id WHERE c.source_id IN %s AND c.kind='repo'", (ids,))}
    options = []
    for row in matches:
        source = row['source_id']
        meta = metadata(row)
        if explicitly_excluded(meta):
            continue
        identity = meta.get('source_identity') or {}
        state = states.get(source, {})
        if source in assigned or (meta.get('pr_inventory') or {}).get('sealed'):
            rank = 0
        elif (state.get('status') in FINAL or state.get('content_status') in ('dup_rejected', 'rejected')
              or closed_without_pr(store, source, meta)):
            continue
        elif store._group_repo_selected(source):
            rank = 1
        elif identity.get('pinned_commit_sha') and state:
            # When the entire group has zero PRs, keep one stable, parked representative.
            rank = 3 if row['repo_pr_band'] == 6 else 2
        else:
            continue
        options.append((rank, -row['repo_star_sort'] if rank else 0, source))
    return min(options)[2] if options else None


def elect(store, matches, source_id):
    own = next((r for r in matches if r['source_id'] == source_id), None)
    default = None if not own or explicitly_excluded(metadata(own)) else source_id
    if not own or not own.get('origin_commit_sha'):
        return default
    winner = representative(store, matches)
    if winner is None:
        return default
    same_commit = len({m['origin_commit_sha'] for m in matches}) == 1
    for row in matches:
        source = row['source_id']
        meta = metadata(row)
        if not explicitly_excluded(meta):
            evidence = meta.get('source_identity') or {}
            target = None if source == winner else winner
            basis = ('pinned_commit' if evidence.get('pinned_commit_sha') and same_commit
                     else 'identical_commit_or_tree_and_true_root')
            updated = dict(evidence, superseded_by=target, origin_basis=basis)
            if updated != evidence:
                store._meta_set(source, 'source_identity', updated)
        store._refresh_source(source, refresh_priority=False)
    return winner


def scan_pins(store, after, stop):
    """Read only immutable Repo candidates, in bounded pages. Never use a moving head or a PR."""
    while after < stop:
        rows = store.query(
            "SELECT c.item_id,c.source_id,c.url FROM data_candidate c FORCE INDEX (PRIMARY) "
            "JOIN data_source_registry s ON s.source_id=c.source_id AND s.channel='GitHub' "
            "WHERE c.item_id>%s AND c.item_id<=%s AND c.kind='repo' AND c.native_key='repo' "
            "ORDER BY c.item_id LIMIT 10000", (after, stop))
        if not rows:
            break
        yield rows
        after = rows[-1]['item_id']


class CommitLookup:
    """An in-memory lookup for a mining writer. MySQL remains the authority for every match."""
    def __init__(self):
        self.end = 0
        self.first = {}
        self.others = defaultdict(set)

    def update(self, store):
        stop = store.query('SELECT COALESCE(MAX(item_id),0) AS stop FROM data_candidate')[0]['stop']
        if stop < self.end:
            self.first.clear()
            self.others.clear()
            self.end = 0
        for rows in scan_pins(store, self.end, stop):
            for row in rows:
                commit = pinned_commit(row['url'])
                if commit:
                    source = row['source_id']
                    first = self.first.setdefault(commit, source)
                    if first != source:
                        self.others[commit].add(source)
        self.end = stop

    def peers(self, commit):
        if commit not in self.first:
            return set()
        return {self.first[commit], *self.others.get(commit, ())}


# The daemon opens a fresh connection for each page. Only one ledger is cached per process.
_cache_key = None
_cache = None
_exclusion_cache = None


def clear_identity_exclusions():
    global _exclusion_cache
    _exclusion_cache = None


def _identity_exclusion_keys(rows):
    """Keep only the two exact IDs proved by an explicitly excluded fixed Repo."""
    result = {}
    for row in rows:
        identity = metadata(row).get('source_identity') or {}
        if not identity.get('excluded') or identity.get('exclusion_reason') != 'repository_identity_mismatch':
            continue
        note = row.get('boundary_note') or {}
        if isinstance(note, str):
            note = json.loads(note)
        repo = (note.get('inventory') or {}).get('repository') or {}
        primary, other = row.get('github_repo_id'), repo.get('id')
        if (not isinstance(primary, str) or not isinstance(other, str) or primary == other
                or primary.lower() != other.lower() or not pinned_commit(row.get('url'))):
            continue
        reason = identity['exclusion_reason']
        for repo_id in (primary, other):
            result['id', repo_id] = (repo_id, reason, row['source_id'])
        # The immutable candidate URL also covers an original CSV without an ID.
        names = {row['url'].split('/')[3] + '/' + row['url'].split('/')[4]}
        if isinstance(repo.get('nameWithOwner'), str):
            names.add(repo['nameWithOwner'])
        for name in names:
            result['name', name.lower()] = (other, reason, row['source_id'])
    return result


def identity_exclusions(store, encounters=None):
    """Load conflict evidence once per server/database, then reread only matched sources.

    Source-exclusion maintenance outside this process requires restarting writers,
    just like the daemon's registered-source cache. Never infer other case variants.
    """
    global _exclusion_cache
    server = getattr(store, '_identity_server', None)
    if server is None:
        server = store.query('SELECT @@server_uuid AS server')[0]['server']
        store._identity_server = server
    key = (server, store.database)
    select = ("SELECT s.source_id,s.github_repo_id,s.repo_meta,c.boundary_note,c.url "
              "FROM data_source_registry s JOIN data_candidate c ON c.source_id=s.source_id "
              "AND c.kind='repo' AND c.native_key='repo' WHERE ")
    cache = _exclusion_cache
    if cache is None or key != cache[0]:
        rows = store.query(select + "s.channel='GitHub' AND "
            "JSON_UNQUOTE(JSON_EXTRACT(s.repo_meta,'$.source_identity.exclusion_reason'))="
            "'repository_identity_mismatch'")
        cache = key, {row['source_id']: row for row in rows}
        _exclusion_cache = cache
    result = _identity_exclusion_keys(cache[1].values())
    matched = {result[item][2] for item in (encounters or ()) if item in result}
    if matched:
        current = {source: row for source, row in cache[1].items() if source not in matched}
        for row in store.query(select + 's.source_id IN %s', (tuple(sorted(matched)),)):
            current[row['source_id']] = row
        result = _identity_exclusion_keys(current.values())
    return {item: value[:2] for item, value in result.items()}


@contextmanager
def mining_lookup(store):
    """Serialize every Repo publication so the incremental lookup cannot skip a late commit."""
    global _cache_key, _cache
    name = 'dc:repo-pins:' + store.database[:48]
    row = store.query('SELECT @@server_uuid AS server,GET_LOCK(%s,60) AS acquired', (name,))[0]
    if row['acquired'] != 1:
        raise ValueError('Repository registration busy, retry the same pending page')
    try:
        key = (row['server'], store.database)
        store._identity_server = row['server']
        if key != _cache_key:
            _cache_key, _cache = key, CommitLookup()
        lookup = _cache
        lookup.update(store)
        yield lookup
    finally:
        store.query('SELECT RELEASE_LOCK(%s)', (name,))


def reconcile(store, commit, sources, *, apply):
    """Under ordered source locks, recompute one exact group from the original candidate URLs."""
    related = related_sources(store, sources)
    rows = store.query(
        "SELECT source_id,project,github_repo_id,repo_meta,repo_star_sort,repo_pr_band,origin_commit_sha,"
        "queue_state,queue_ready_at,repo_queue_at,pr_queue_at,pr_refill_at FROM data_source_registry "
        "WHERE channel='GitHub' AND source_id IN %s ORDER BY source_id" + (" FOR UPDATE" if apply else ""),
        (related,))
    pins = {r['source_id']: pinned_commit(r['url']) for r in store.query(
        "SELECT source_id,url FROM data_candidate WHERE source_id IN %s AND kind='repo' AND native_key='repo'",
        (tuple(sorted(sources)),))}
    members, verified = [], []
    for row in rows:
        if explicitly_excluded(metadata(row)):
            continue
        if row['source_id'] not in sources:
            verified.append(row)
            continue
        if pins.get(row['source_id']) != commit:
            continue
        meta = metadata(row)
        identity = meta.get('source_identity') or {}
        if row['origin_commit_sha'] not in (None, commit):
            raise ValueError('Verified source conflicts with fixed candidate commit')
        if identity.get('superseded_by') and identity['superseded_by'] not in related:
            # A verified tree/root link may already lead outside this exact-commit group.
            continue
        members.append(dict(row, previous=identity, repo_meta=dict(meta, source_identity=dict(
            identity, commit_sha=commit, pinned_commit_sha=commit))))
    if len(members) < 2:
        return []
    winner = representative(store, members + verified)
    if winner is None:
        return []
    decisions = []
    for row in members + verified:
        source = row['source_id']
        identity = metadata(row)['source_identity']
        basis = 'identical_commit_or_tree_and_true_root' if verified else 'pinned_commit'
        updated = dict(identity, origin_basis=basis, superseded_by=None if source == winner else winner)
        idle = row['queue_state'] == 'idle' and not any(row[k] for k in
            ('queue_ready_at', 'repo_queue_at', 'pr_queue_at', 'pr_refill_at'))
        changed = updated != row.get('previous', identity) or (source != winner and not idle)
        decisions.append(dict(commit_sha=identity['commit_sha'], source_id=source, project=row['project'],
                              stars=row['repo_star_sort'], merged_prs=metadata(row).get('merged_prs'),
                              winner=winner, superseded_by=updated['superseded_by'], changed=changed))
        if apply and changed:
            store._meta_set(source, 'source_identity', updated)
            if source == winner:
                if identity.get('superseded_by'):
                    store._refresh_source(source, refresh_priority=False)
            else:
                store.execute("UPDATE data_source_registry SET queue_state='idle',queue_ready_at=NULL,"
                              "repo_queue_at=NULL,pr_queue_at=NULL,pr_refill_at=NULL WHERE source_id=%s", (source,))
    return decisions


def register_pins(store, lookup, source_ids):
    groups = defaultdict(set)
    for row in store.query("SELECT source_id,url FROM data_candidate WHERE source_id IN %s AND kind='repo'",
                           (tuple(source_ids),)):
        commit = pinned_commit(row['url'])
        if commit:
            groups[commit].add(row['source_id'])
    for commit, sources in sorted(groups.items()):
        sources.update(lookup.peers(commit))
        if len(sources) > 1:
            reconcile(store, commit, sources, apply=True)
