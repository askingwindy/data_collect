"""Read-only reconciliation of discovery targets against the five-table ledger."""
from collections import Counter, defaultdict
import json
from pathlib import Path

from .pipeline import manifest


def _stats():
    return dict(discovered=0, target=0, registered=0, finished=0, failed=0, cost_deferred=0, pending_review=0,
                reached_min=0, selected=0, assigned=0, internal_verified=0,
                correction_required=0, qualified=0, below_32000=0, over_limit=0,
                machine_selected=0, independent_selected=0,
                statuses=Counter(), text_states=Counter())


def _summary(rows):
    stats = _stats()
    for row in rows:
        status = row['status']
        stats['discovered'] += 1
        stats['target'] += 1
        stats['registered'] += 1
        stats['statuses'][status] += 1
        if status not in ('queued', 'working', 'cost_deferred'):
            stats['finished'] += 1
        if status == 'cost_deferred':
            stats['cost_deferred'] += 1
        if status == 'failed':
            stats['failed'] += 1
        if status == 'pending_review':
            stats['pending_review'] += 1
        if status == 'selected':
            stats['selected'] += 1
            if row.get('proof_location'):
                stats['machine_selected'] += 1
            else:
                stats['independent_selected'] += 1
        token_count = row.get('token_count')
        if token_count is not None:
            if token_count >= 32000:
                stats['qualified'] += 1
                stats['reached_min'] += 1
            else:
                stats['below_32000'] += 1
        if row.get('content_status'):
            stats['text_states'][row['content_status']] += 1
        if row.get('batch_status') == 'internal_verified':
            stats['internal_verified'] += 1
        if row.get('batch_id'):
            stats['assigned'] += 1
            if row.get('batch_status') == 'correction_required':
                stats['correction_required'] += 1
    return stats


def _rows(store, directory=None):
    base = """
        SELECT c.item_id,c.source_id,c.kind,c.native_key,c.url,c.status,c.reason,c.token_count_placeholder,
               c.primary_language,c.domain,t.text_id,t.token_count,t.content_status,t.dedup_state,
               t.proof_location,t.batch_id,t.part_no,t.winner_item_id,
               b.status AS batch_status,b.external_status AS external_status,
               r.channel,r.project
        FROM data_candidate c JOIN data_source_registry r USING(source_id)
        LEFT JOIN data_text t ON t.text_id=c.text_id
        LEFT JOIN output_delivery_batch b ON b.batch_id=t.batch_id
    """
    # MySQL is not asked to materialise a nonexistent token placeholder; the statement is
    # assembled here only to keep selected column order stable for callers.
    base = base.replace('c.token_count_placeholder,', '')
    if directory is None:
        return store.query(base + " WHERE r.channel='GitHub' AND c.kind IN ('repo','pr')")
    targets, keys = [], {}
    for obj in manifest(Path(directory) / 'manifest.csv'):
        key = (obj['project'], obj['kind'], obj['native_key'])
        keys[key] = None
        targets.append(key)
    rows = []
    for key in targets:
        project, kind, native = key
        rows.extend(store.query(base + " WHERE r.channel='GitHub' AND r.project=%s AND c.kind=%s "
                                        "AND c.native_key=%s", (project, kind, native)))
    return rows


def supply_report(store, directory=None):
    store.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ')
    store.query('START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY')
    try:
        rows = _rows(store, directory)
        projects, channels, languages, lines = (defaultdict(list) for _ in range(4))
        for row in rows:
            projects[row['project']].append(row)
            channels[row['channel']].append(row)
            languages[row['primary_language'] or 'unknown'].append(row)
            lines[row['kind']].append(row)
        project_stats = [dict(project=k, stats=_summary(v)) for k, v in projects.items()]
        detail = [dict(project=r['project'], channel=r['channel'], kind=r['kind'],
                       item_id=r['item_id'], text_id=r.get('text_id'), status=r['status'],
                       reason=r.get('reason'), primary_language=r['primary_language'],
                       content_status=r.get('content_status'), dedup_state=r.get('dedup_state'),
                       token_count=r.get('token_count'), probe=r.get('proof_location')) for r in rows]
        return dict(environment=store.mode, simulation=store.simulation, database=store.database,
                    project_count=len(project_stats), projects=project_stats,
                    total=_summary(rows), channels={k: _summary(v) for k, v in channels.items()},
                    languages={k: _summary(v) for k, v in languages.items()},
                    lines={k: _summary(v) for k, v in lines.items()}, targets=detail,
                    scope='Registered GitHub repository and PR records in the five-table ledger. '
                          'Internal accounting only; no customer acceptance implied.')
    finally:
        store.conn.rollback()
