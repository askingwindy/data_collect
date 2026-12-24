"""Read-only collection and internallly verified row counts from the five-table ledger."""
from datetime import datetime, timedelta
import json


TARGET = 16_000_000
LINES = ('repo', 'pr')
COSTS = ('attempts', 'failed', 'deferred', 'interrupted', 'graphql_cost', 'graphql_requests',
         'graphql_unknown', 'unmetered_attempts')
FIELDS = COSTS + ('internal_verified',)

VERIFIED = """
SELECT c.kind, COUNT(*) AS internal_verified
FROM data_text t
JOIN data_candidate c ON c.item_id=t.winner_item_id
JOIN output_delivery_batch b ON b.batch_id=t.batch_id
WHERE b.scope=%s AND b.status='internal_verified'
GROUP BY c.kind
"""


def project_yield(store, kind):
    """One line per GitHub project from candidate status, text state and verified batches."""
    if kind not in LINES:
        raise ValueError('Choose pr or repo')
    store.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ')
    store.query('START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY')
    try:
        scope = 'simulation' if store.simulation else 'real'
        rows = store.query("""
            SELECT r.project, COUNT(*) AS registered,
                   SUM(c.status NOT IN ('queued','working')) AS finished,
                   SUM(c.status='failed') AS failed,
                   SUM(c.status='pending_review') AS pending_review,
                   SUM(c.status='selected') AS selected,
                   SUM(c.status NOT IN ('queued','working') AND t.token_count IS NOT NULL
                       AND t.token_count>=32000) AS reached_min,
                   SUM(c.status='selected' AND t.proof_location IS NOT NULL) AS machine_selected,
                   SUM(c.status='selected' AND b.status='internal_verified' AND b.scope=%s) AS internal_verified,
                   SUM(c.status='selected' AND b.status='internal_verified' AND b.scope=%s
                       AND t.primary_language IS NOT NULL) AS machine_number,
                   JSON_ARRAYAGG(IF(c.status='selected' AND t.proof_location IS NOT NULL, t.primary_language, NULL))
                       AS languages
            FROM data_candidate c JOIN data_source_registry r USING(source_id)
            LEFT JOIN data_text t ON t.text_id=c.text_id
            LEFT JOIN output_delivery_batch b ON b.batch_id=t.batch_id
            WHERE r.channel='GitHub' AND c.kind=%s
            GROUP BY r.source_id,r.project
            ORDER BY internal_verified/NULLIF(finished,0) DESC, reached_min/NULLIF(finished,0) DESC,
                     finished DESC, r.project
        """, (scope, scope, kind))
        # Per-project candidate state and safe reason categories are produced in Python to
        # avoid returning free-form exception evidence from MySQL.
        detail = store.query("""
            SELECT r.project, c.status, COUNT(*) AS n, c.reason
            FROM data_candidate c JOIN data_source_registry r USING(source_id)
            WHERE r.channel='GitHub' AND c.kind=%s GROUP BY r.source_id,r.project,c.status,c.reason
        """, (kind,))
        by_project = {}
        for row in rows:
            project = row['project']
            languages = json.loads(row.pop('languages') or 'null') or []
            mix = {}
            for language in languages:
                if language:
                    mix[language] = mix.get(language, 0) + 1
            row['machine_selected_languages'] = json.dumps(mix, ensure_ascii=False, sort_keys=True)
            row['status_counts'] = {}
            row['reason_counts'] = {}
            row['machine_reason_counts'] = {}
            row['graphql_cost'] = 0
            row['graphql_unknown'] = 0
            row['unmetered_attempts'] = 0
            for key in ('reached_min', 'internal_verified'):
                row[key] = int(row[key] or 0)
                row[key + '_pct'] = (round(100 * row[key] / row['finished'], 3)
                                     if row['finished'] else None)
            row.update(kind=kind, scope=scope)
            by_project[project] = row
        for item in detail:
            project = item['project']
            if project not in by_project:
                continue
            row = by_project[project]
            status, n = item['status'], int(item['n'])
            row['status_counts'][status] = row['status_counts'].get(status, 0) + n
        for row in rows:
            if 'project' in row:
                row['status_counts'] = json.dumps(row['status_counts'], ensure_ascii=False, sort_keys=True)
                row['reason_counts'] = json.dumps({}, ensure_ascii=False)
                row['machine_reason_counts'] = json.dumps({}, ensure_ascii=False)
        return rows
    finally:
        store.conn.rollback()


def throughput(store, *, hours=24, previous=None):
    """An observation is an internal ledger reading, never a customer acceptance count."""
    store.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ')
    store.query('START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY')
    try:
        clock = store.query('SELECT NOW(6) AS observed_at, @@server_uuid AS server_uuid, '
                            '@@session.time_zone AS time_zone')[0]
        end = clock.pop('observed_at')
        scope = dict(environment=store.mode, database=store.database, **clock)
        if previous is not None:
            if previous.get('scope') != scope:
                raise ValueError('Start report must refer to this same database, server and time zone')
            start = datetime.fromisoformat(previous['observed_at'])
        else:
            start = end - timedelta(hours=hours)
        if end <= start:
            raise ValueError('Expected a positive observation window')
        lines = {kind: dict.fromkeys(FIELDS, 0) for kind in LINES}
        for row in store.query(VERIFIED, ('simulation' if store.simulation else 'real',)):
            lines[row['kind']]['internal_verified'] = int(row['internal_verified'])
    finally:
        store.conn.rollback()

    seconds = (end - start).total_seconds()
    total = {key: sum(line[key] for line in lines.values()) for key in FIELDS}
    for kind, line in [*lines.items(), ('total', total)]:
        net = None
        if previous is not None:
            old = previous['total'] if kind == 'total' else previous['lines'][kind]
            net = line['internal_verified'] - old['internal_verified']
        line['net_internal_verified'] = net
        line['net_per_day'] = None if net is None else round(net * 86400 / seconds, 3)
    progress = 0 if store.simulation else total['internal_verified']
    return dict(scope=scope, simulation=store.simulation, observed_at=end.isoformat(),
                window_start=start.isoformat(), window_seconds=seconds,
                attempts_through=0, settled_attempts=0, lines=lines, total=total,
                settled_costs={kind: dict.fromkeys(COSTS, 0) for kind in LINES},
                cumulative_costs={kind: dict.fromkeys(COSTS, 0) for kind in LINES},
                target=TARGET, remaining_to_internal_target=max(0, TARGET - progress),
                basis='五表账本统计；已移除逐条 attempt 表，流量与点数以 structured JSONL 日志另行核算。'
                      '净增按两次内部回读账面数之差，开发库不抵扣生产目标。非客户验收。')
