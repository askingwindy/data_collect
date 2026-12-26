"""Read-only collection and internallly verified row counts from the five-table ledger."""
from datetime import datetime, timedelta
import json
import math
from pathlib import Path


TARGET = 16_000_000
LINES = ('repo', 'pr')
COSTS = ('attempts', 'failed', 'deferred', 'interrupted', 'graphql_cost', 'graphql_requests',
         'graphql_unknown', 'unmetered_attempts', 'retries', 'traffic_records', 'requests', 'bytes_in')
FIELDS = COSTS + ('internal_verified',)

VERIFIED = """
SELECT c.kind, COUNT(*) AS internal_verified
FROM data_text t
JOIN data_candidate c ON c.item_id=t.winner_item_id
JOIN output_delivery_batch b ON b.batch_id=t.batch_id
WHERE b.scope=%s AND b.status='internal_verified'
GROUP BY c.kind
"""


# A traffic row is an incremental metering event, not the lifetime cost of an item.
TRAFFIC_FIELDS = COSTS
PROJECT_TRAFFIC = ('graphql_cost', 'graphql_requests', 'graphql_unknown', 'unmetered_attempts',
                   'traffic_failed', 'traffic_deferred', 'traffic_interrupted', 'traffic_retries',
                   'traffic_records', 'requests', 'bytes_in')


def traffic_costs(store, paths=None, *, start=None, end=None):
    """Read the selected environment's incremental logs in bounded batches.

    Paths are deduplicated first. Multiple input files additionally deduplicate
    stable event IDs (or the complete legacy event identity). A single log can
    stream without retaining a copy of every metering row.
    """
    default = paths is None
    paths = [store.work / 'logs' / 'traffic.jsonl'] if default else paths
    files, missing = set(), []
    for value in paths:
        path = Path(value).expanduser().resolve()
        if path.is_dir():
            matches = list(path.glob('traffic*.jsonl'))
            files.update(p.resolve() for p in matches)
            if not matches:
                missing.append(str(path))
        elif path.is_file():
            files.add(path)
        elif default:
            missing.append(str(path))
        else:
            raise FileNotFoundError(path)
    meta = dict(files=[str(p) for p in sorted(files)], missing=missing,
                duplicate_records=0, malformed_records=0, unattributed_records=0,
                unclassified_records=0)
    groups, sources, attempts, seen = {}, {}, {}, set()

    def identifier(value):
        return value if type(value) is int and value > 0 else None

    def count(mapping, field):
        value = mapping.get(field)
        return value if type(value) is int and value >= 0 else 0

    def consume(records):
        item_ids = {identifier(r.get('item_id')) for r in records} - {None}
        items = {i['item_id']: i for i in store.query(
            'SELECT item_id,source_id,kind FROM data_candidate WHERE item_id IN %s',
            (tuple(sorted(item_ids)),))} if item_ids else {}
        source_ids = ({identifier(r.get('source_id')) for r in records} |
                      {i['source_id'] for i in items.values()}) - {None} - sources.keys()
        if source_ids:
            for source in store.query('SELECT source_id,project FROM data_source_registry WHERE source_id IN %s',
                                      (tuple(sorted(source_ids)),)):
                sources[source['source_id']] = source['project']
        for row in records:
            item = items.get(identifier(row.get('item_id')))
            source = identifier(row.get('source_id')) or (item or {}).get('source_id')
            if source not in sources or (item and source != item['source_id']):
                source = None
                meta['unattributed_records'] += 1
            kind = row.get('kind') or (item or {}).get('kind')
            if row.get('stage') == 'pr_refill':
                kind = 'pr'
            if kind not in LINES:
                kind = 'unknown'
                meta['unclassified_records'] += 1
            key = source, kind
            totals = groups.setdefault(key, dict.fromkeys(TRAFFIC_FIELDS, 0))
            totals['traffic_records'] += 1
            usage = row.get('usage', {})
            for field in ('requests', 'bytes_in'):
                totals[field] += count(row, field)
            for field in ('graphql_cost', 'graphql_requests', 'graphql_unknown', 'retries'):
                totals[field] += count(usage, field)
            if 'graphql_requests' in usage and 'graphql_cost' not in usage and 'graphql_unknown' not in usage:
                totals['graphql_unknown'] += count(usage, 'graphql_requests')
            if not all(type(usage.get(field)) is int and usage[field] >= 0 for field in
                       ('graphql_requests', 'graphql_cost', 'graphql_unknown')) and count(row, 'requests'):
                totals['unmetered_attempts'] += 1
            status = usage.get('status')
            if status in ('failed', 'ownership_lost') or (usage.get('error_type') and status not in ('deferred', 'interrupted')):
                totals['failed'] += 1
            elif status in ('deferred', 'interrupted'):
                totals[status] += 1
            item_id, attempt = identifier(row.get('item_id')), identifier(row.get('attempts'))
            if item_id and attempt:
                # Local/Git/GraphQL stages meter the same candidate attempt.
                attempt_key = item_id, row.get('worker'), attempt
                counted = attempts.setdefault(key, set())
                if attempt_key not in counted:
                    counted.add(attempt_key)
                    totals['attempts'] += 1
                    if attempt > 1:
                        totals['retries'] += 1
            elif row.get('stage') == 'pr_refill':
                totals['attempts'] += count(usage, 'page_attempts')

    batch = []
    for path in sorted(files):
        with path.open(encoding='utf-8') as stream:
            for line in stream:
                try:
                    row = json.loads(line)
                    if not isinstance(row, dict) or not isinstance(row.get('usage', {}), dict):
                        raise ValueError('traffic object required')
                    at = float(row['at'])
                    if not math.isfinite(at):
                        raise ValueError('invalid timestamp')
                except (ValueError, TypeError, KeyError):
                    meta['malformed_records'] += 1
                    continue
                if (start is not None and at < start) or (end is not None and at >= end):
                    continue
                if len(files) > 1:
                    key = (('id', row['event_id']) if isinstance(row.get('event_id'), str) and row['event_id']
                           else ('legacy', row['at'], row.get('item_id'), row.get('worker'), row.get('attempts'),
                                 row.get('source_id'), row.get('stage'), row.get('kind'), row.get('requests'),
                                 row.get('bytes_in'), json.dumps(row.get('usage', {}), sort_keys=True)))
                    if key in seen:
                        meta['duplicate_records'] += 1
                        continue
                    seen.add(key)
                batch.append(row)
                if len(batch) == 1000:
                    consume(batch)
                    batch.clear()
    if batch:
        consume(batch)
    return dict(groups=groups, sources=sources, metadata=meta)


def _project_costs(totals):
    return {key: totals.get(key.removeprefix('traffic_') if key in
                           ('traffic_failed', 'traffic_deferred', 'traffic_interrupted', 'traffic_retries')
                           else key, 0) for key in PROJECT_TRAFFIC}


def project_yield(store, kind, *, traffic_paths=None):
    """One line per GitHub project from candidate status, text state and verified batches."""
    if kind not in LINES:
        raise ValueError('Choose pr or repo')
    store.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ')
    store.query('START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY')
    try:
        scope = 'simulation' if store.simulation else 'real'
        rows = store.query("""
            SELECT r.source_id, r.project, COUNT(*) AS registered,
                   SUM(c.status NOT IN ('queued','working')) AS finished,
                   SUM(c.status='failed') AS failed,
                   SUM(c.status IN ('pending_review','needs_review')) AS pending_review,
                   SUM(c.status NOT IN ('queued','working') AND (
                       (t.token_count IS NOT NULL AND t.token_count>=32000)
                       OR CAST(COALESCE(JSON_UNQUOTE(JSON_EXTRACT(c.processing_note,'$.screened_out.token_count')),'0')
                               AS UNSIGNED)>=32000
                   )) AS reached_min,
                   SUM(c.status IN ('passed','selected') AND t.proof_location IS NOT NULL) AS machine_passed,
                   SUM(c.status='selected' AND t.proof_location IS NOT NULL) AS machine_selected,
                   SUM(c.status='selected' AND b.status='internal_verified' AND b.scope=%s) AS internal_verified,
                   JSON_ARRAYAGG(IF(c.status='selected' AND t.proof_location IS NOT NULL, t.primary_language, NULL))
                       AS languages
            FROM data_candidate c JOIN data_source_registry r USING(source_id)
            LEFT JOIN data_text t ON t.text_id=c.text_id
            LEFT JOIN output_delivery_batch b ON b.batch_id=t.batch_id
            WHERE r.channel='GitHub' AND c.kind=%s
            GROUP BY r.source_id,r.project
            ORDER BY internal_verified/NULLIF(finished,0) DESC, reached_min/NULLIF(finished,0) DESC,
                     finished DESC, r.project
        """, (scope, kind))
        detail = store.query("""
            SELECT r.project, c.status, c.reason_code, COUNT(*) AS n
            FROM data_candidate c JOIN data_source_registry r USING(source_id)
            WHERE r.channel='GitHub' AND c.kind=%s GROUP BY r.source_id,r.project,c.status,c.reason_code
        """, (kind,))
        metering = traffic_costs(store, traffic_paths)
        by_project = {}
        by_source = {}
        for row in rows:
            project = row['project']
            by_source[row.pop('source_id')] = row
            languages = json.loads(row.pop('languages') or 'null') or []
            mix = {}
            for language in languages:
                if language:
                    mix[language] = mix.get(language, 0) + 1
            row['machine_selected_languages'] = json.dumps(mix, ensure_ascii=False, sort_keys=True)
            row['status_counts'] = {}
            row['reason_counts'] = {}
            row['machine_reason_counts'] = {}
            row.update(_project_costs({}))
            for key in ('registered', 'finished', 'failed', 'pending_review',
                        'reached_min', 'machine_passed', 'machine_selected', 'internal_verified'):
                row[key] = int(row[key] or 0)
            for key in ('reached_min', 'internal_verified'):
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
            code = item.get('reason_code')
            if code and status not in ('queued', 'working', 'passed', 'selected'):
                target_map = row['machine_reason_counts'] if status == 'needs_review' else row['reason_counts']
                target_map[code] = target_map.get(code, 0) + n
        for (source, traffic_kind), totals in metering['groups'].items():
            if traffic_kind not in (kind, 'unknown'):
                continue
            row = by_source.get(source) if traffic_kind == kind else None
            if row is None:
                project = metering['sources'].get(source, '__unattributed__')
                row = dict(project=project, kind=traffic_kind, scope=scope,
                           **dict.fromkeys(('registered', 'finished', 'failed', 'pending_review',
                                            'reached_min', 'machine_passed', 'machine_selected', 'internal_verified'), 0),
                           reached_min_pct=None, internal_verified_pct=None,
                           machine_selected_languages='{}', status_counts={}, reason_counts={}, machine_reason_counts={})
                row.update(_project_costs({}))
                rows.append(row)
                if traffic_kind == kind:
                    by_source[source] = row
            for key, value in _project_costs(totals).items():
                row[key] += value
        for row in rows:
            if 'project' in row:
                row['traffic_note'] = json.dumps(metering['metadata'], ensure_ascii=False, sort_keys=True)
                row['status_counts'] = json.dumps(row['status_counts'], ensure_ascii=False, sort_keys=True)
                row['reason_counts'] = json.dumps(row['reason_counts'], ensure_ascii=False, sort_keys=True)
                row['machine_reason_counts'] = json.dumps(row['machine_reason_counts'], ensure_ascii=False, sort_keys=True)
        return rows
    finally:
        store.conn.rollback()


def throughput(store, *, hours=24, previous=None, traffic_paths=None):
    """An observation is an internal ledger reading, never a customer acceptance count."""
    store.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ')
    store.query('START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY')
    try:
        clock = store.query('SELECT NOW(6) AS observed_at, UNIX_TIMESTAMP(NOW(6)) AS observed_epoch, @@server_uuid AS server_uuid, '
                            '@@session.time_zone AS time_zone')[0]
        end = clock.pop('observed_at')
        end_epoch = float(clock.pop('observed_epoch'))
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
        start_epoch = (float(previous['observed_epoch'])
                       if previous is not None and previous.get('observed_epoch') is not None
                       else end_epoch - (end - start).total_seconds())
        seconds = end_epoch - start_epoch
        if not math.isfinite(seconds) or seconds <= 0:
            raise ValueError('Expected a positive observation window')
        metering = traffic_costs(store, traffic_paths, start=start_epoch, end=end_epoch)
        unattributed = dict.fromkeys(COSTS, 0)
        for (source, kind), costs in metering['groups'].items():
            target = lines[kind] if source is not None and kind in lines else unattributed
            for key in COSTS:
                target[key] += costs[key]
    finally:
        store.conn.rollback()

    total = {key: sum(line[key] for line in lines.values()) + unattributed.get(key, 0) for key in FIELDS}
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
                observed_epoch=end_epoch, lines=lines, total=total,
                attempts_through=None, settled_attempts=None, settled_costs=None, cumulative_costs=None,
                unattributed=unattributed, metering=metering['metadata'],
                target=TARGET, remaining_to_internal_target=max(0, TARGET - progress),
                basis='五表产出与指定环境 JSONL 增量流量；同事件跨日志只计一次，未知计费不当作零成本。'
                      '失败与重试仅按日志可识别记录统计，缺失日志不代表无消耗。'
                      '净增按两次内部回读账面数之差，开发库不抵扣生产目标。非客户验收。')
