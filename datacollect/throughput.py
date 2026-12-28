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
MEASUREMENTS = ('elapsed_s_known', 'elapsed_records', 'elapsed_missing_records', 'bytes_incomplete_records')
EFFICIENCY = ('elapsed_s', 'internal_verified_per_thousand_points', 'internal_verified_per_gb')
STAR_BANDS = ('ge_100000', '50000_99999', '10000_49999', '1000_9999', 'lt_1000', 'unknown')
STAR_SQL = "CASE WHEN JSON_TYPE(JSON_EXTRACT(r.repo_meta,'$.stars')) IN ('INTEGER','UNSIGNED INTEGER') THEN CAST(JSON_UNQUOTE(JSON_EXTRACT(r.repo_meta,'$.stars')) AS SIGNED) ELSE NULL END"


VERIFIED = """
SELECT c.kind, COUNT(*) AS internal_verified
FROM data_text t
JOIN data_candidate c ON c.item_id=t.winner_item_id
JOIN output_delivery_batch b ON b.batch_id=t.batch_id
WHERE b.scope=%s AND b.status='internal_verified'
GROUP BY c.kind
"""


# A traffic row is an incremental metering event, not the lifetime cost of an item.
TRAFFIC_FIELDS = COSTS + MEASUREMENTS
PROJECT_TRAFFIC = ('graphql_cost', 'graphql_requests', 'graphql_unknown', 'unmetered_attempts',
                   'traffic_failed', 'traffic_deferred', 'traffic_interrupted', 'traffic_retries',
                   'traffic_records', 'requests', 'bytes_in', *MEASUREMENTS)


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
    groups, sources, source_stars, attempts, seen = {}, {}, {}, {}, set()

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
            for source in store.query('SELECT source_id,project,repo_meta FROM data_source_registry WHERE source_id IN %s',
                                      (tuple(sorted(source_ids)),)):
                sources[source['source_id']] = source['project']
                value = source.get('repo_meta') or {}
                if isinstance(value, str):
                    try:
                        value = json.loads(value)
                    except ValueError:
                        value = {}
                stars = value.get('stars') if isinstance(value, dict) else None
                source_stars[source['source_id']] = stars if type(stars) is int and stars >= 0 else None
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
            elapsed = usage.get('elapsed_s')
            if type(elapsed) in (int, float) and math.isfinite(elapsed) and elapsed >= 0:
                totals['elapsed_s_known'] += elapsed
                totals['elapsed_records'] += 1
            else:
                totals['elapsed_missing_records'] += 1
            if usage.get('bytes_complete') is not True:
                totals['bytes_incomplete_records'] += 1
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
    return dict(groups=groups, sources=sources, source_stars=source_stars, metadata=meta)


def _project_costs(totals):
    return {key: totals.get(key.removeprefix('traffic_') if key in
                           ('traffic_failed', 'traffic_deferred', 'traffic_interrupted', 'traffic_retries')
                           else key, 0) for key in PROJECT_TRAFFIC}


def star_band(stars):
    if type(stars) is not int or stars < 0:
        return 'unknown'
    for floor, name in zip((100000, 50000, 10000, 1000, 0), STAR_BANDS):
        if stars >= floor:
            return name


def _efficiency(row, verified, metadata):
    complete = (bool(row.get('traffic_records')) and not metadata.get('missing')
                and not metadata.get('malformed_records'))
    row['elapsed_s'] = (round(row.get('elapsed_s_known', 0), 6) if complete
                        and not row.get('elapsed_missing_records') else None)
    points = row.get('graphql_cost', 0)
    row['internal_verified_per_thousand_points'] = (
        round(verified * 1000 / points, 6) if verified is not None and points > 0 and complete
        and not row.get('graphql_unknown') and not row.get('unmetered_attempts') else None)
    size = row.get('bytes_in', 0)
    row['internal_verified_per_gb'] = (
        round(verified * 1_000_000_000 / size, 6) if verified is not None and size > 0 and complete
        and not row.get('bytes_incomplete_records') else None)


def star_coverage(store, scope):
    """Registered GitHub repositories are the denominator, including untouched ones."""
    fields = ('registered_repositories', 'attempted_repositories', 'collected_repositories',
              'internal_verified_repositories', 'registered_candidates', 'attempted_candidates',
              'collected_candidates', 'failed_candidates', 'pending_review_candidates', 'internal_verified',
              'estimate_deferred_candidates', 'fetch_deferred_candidates', 'process_deferred_candidates')
    # Aggregate on the server: a large registry must not become millions of
    # Python dictionaries merely to produce twelve coverage rows.
    rows = store.query("""
        SELECT CASE WHEN r.stars>=100000 THEN 'ge_100000'
                    WHEN r.stars>=50000 THEN '50000_99999'
                    WHEN r.stars>=10000 THEN '10000_49999'
                    WHEN r.stars>=1000 THEN '1000_9999'
                    WHEN r.stars>=0 THEN 'lt_1000' ELSE 'unknown' END AS star_band,
               l.kind, COUNT(*) AS registered_repositories,
               SUM(COALESCE(a.attempted_candidates,0)>0) AS attempted_repositories,
               SUM(COALESCE(a.collected_candidates,0)>0) AS collected_repositories,
               SUM(COALESCE(a.internal_verified,0)>0) AS internal_verified_repositories,
               SUM(COALESCE(a.registered_candidates,0)) AS registered_candidates,
               SUM(COALESCE(a.attempted_candidates,0)) AS attempted_candidates,
               SUM(COALESCE(a.collected_candidates,0)) AS collected_candidates,
               SUM(COALESCE(a.failed_candidates,0)) AS failed_candidates,
               SUM(COALESCE(a.pending_review_candidates,0)) AS pending_review_candidates,
               SUM(COALESCE(a.internal_verified,0)) AS internal_verified,
               SUM(COALESCE(a.estimate_deferred_candidates,0)) AS estimate_deferred_candidates,
               SUM(COALESCE(a.fetch_deferred_candidates,0)) AS fetch_deferred_candidates,
               SUM(COALESCE(a.process_deferred_candidates,0)) AS process_deferred_candidates
        FROM (SELECT r.source_id, """ + STAR_SQL + """ AS stars
              FROM data_source_registry r WHERE r.channel='GitHub') r
        CROSS JOIN (SELECT 'repo' AS kind UNION ALL SELECT 'pr') l
        LEFT JOIN (
            SELECT c.source_id, c.kind, COUNT(*) AS registered_candidates,
                   SUM(c.attempts>0) AS attempted_candidates,
                   SUM(c.raw_location IS NOT NULL AND c.rights_location IS NOT NULL) AS collected_candidates,
                   SUM(c.status='failed') AS failed_candidates,
                   SUM(c.status='cost_deferred' AND c.reason_code='repo_estimate_deferred') AS estimate_deferred_candidates,
                   SUM(c.status='cost_deferred' AND c.reason_code='repo_cost_deferred') AS fetch_deferred_candidates,
                   SUM(c.status='cost_deferred' AND c.reason_code='repo_process_deferred') AS process_deferred_candidates,
                   SUM(c.status IN ('pending_review','needs_review')) AS pending_review_candidates,
                   SUM(c.status='selected' AND b.status='internal_verified' AND b.scope=%s) AS internal_verified
            FROM data_candidate c
            LEFT JOIN data_text t ON t.text_id=c.text_id AND t.winner_item_id=c.item_id
            LEFT JOIN output_delivery_batch b ON b.batch_id=t.batch_id
            GROUP BY c.source_id,c.kind
        ) a ON a.source_id=r.source_id AND a.kind=l.kind
        GROUP BY star_band,l.kind
    """, (scope,))
    groups = {(band, kind): dict(star_band=band, kind=kind, **dict.fromkeys(fields, 0))
              for band in STAR_BANDS for kind in LINES}
    for row in rows:
        target = groups[row['star_band'], row['kind']]
        for field in fields:
            target[field] = int(row.get(field) or 0)
    for row in groups.values():
        denominator = row['registered_repositories']
        for prefix in ('attempted', 'collected', 'internal_verified'):
            row[prefix + '_coverage_pct'] = (round(100 * row[prefix + '_repositories'] / denominator, 3)
                                             if denominator else None)
    return list(groups.values())


def project_yield(store, kind, *, traffic_paths=None):
    """One line per GitHub project from candidate status, text state and verified batches."""
    if kind not in LINES:
        raise ValueError('Choose pr or repo')
    store.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ')
    store.query('START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY')
    try:
        scope = 'simulation' if store.simulation else 'real'
        rows = store.query("""
            SELECT r.source_id, r.project, """ + STAR_SQL + """ AS stars, COUNT(*) AS registered,
                   SUM(c.status NOT IN ('queued','working','cost_deferred')) AS finished,
                   SUM(c.status='failed') AS failed,
                   SUM(c.status='cost_deferred' AND c.reason_code='repo_estimate_deferred') AS estimate_deferred,
                   SUM(c.status='cost_deferred' AND c.reason_code='repo_cost_deferred') AS fetch_deferred,
                   SUM(c.status='cost_deferred' AND c.reason_code='repo_process_deferred') AS process_deferred,
                   SUM(c.status IN ('pending_review','needs_review')) AS pending_review,
                   SUM(c.status NOT IN ('queued','working','cost_deferred') AND (
                       (t.token_count IS NOT NULL AND t.token_count>=32000)
                       OR CAST(COALESCE(JSON_UNQUOTE(JSON_EXTRACT(c.processing_note,'$.screened_out.token_count')),'0')
                               AS UNSIGNED)>=32000
                   )) AS reached_min,
                   SUM(c.status IN ('passed','selected') AND t.proof_location IS NOT NULL) AS machine_passed,
                   SUM(c.status='selected' AND t.proof_location IS NOT NULL) AS machine_selected,
                   SUM(c.status='selected' AND t.winner_item_id=c.item_id AND b.status='internal_verified' AND b.scope=%s) AS internal_verified,
                   JSON_ARRAYAGG(IF(c.status='selected' AND t.proof_location IS NOT NULL, t.primary_language, NULL))
                       AS languages
            FROM data_candidate c JOIN data_source_registry r USING(source_id)
            LEFT JOIN data_text t ON t.text_id=c.text_id
            LEFT JOIN output_delivery_batch b ON b.batch_id=t.batch_id
            WHERE r.channel='GitHub' AND c.kind=%s
            GROUP BY r.source_id,r.project
            ORDER BY stars DESC, internal_verified/NULLIF(finished,0) DESC, reached_min/NULLIF(finished,0) DESC,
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
            for key in ('registered', 'finished', 'failed', 'estimate_deferred', 'fetch_deferred', 'process_deferred', 'pending_review',
                        'reached_min', 'machine_passed', 'machine_selected', 'internal_verified'):
                row[key] = int(row.get(key) or 0)
            for key in ('reached_min', 'internal_verified'):
                row[key + '_pct'] = (round(100 * row[key] / row['finished'], 3)
                                     if row['finished'] else None)
            row.setdefault('stars', None)
            row.update(kind=kind, scope=scope, star_band=star_band(row.get('stars')))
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
                stars = metering['source_stars'].get(source)
                row = dict(project=project, kind=traffic_kind, scope=scope, stars=stars, star_band=star_band(stars),
                           **dict.fromkeys(('registered', 'finished', 'failed', 'estimate_deferred', 'fetch_deferred', 'process_deferred', 'pending_review',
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
                _efficiency(row, row['internal_verified'], metering['metadata'])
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
        lines = {kind: dict.fromkeys(FIELDS + MEASUREMENTS, 0) for kind in LINES}
        coverage = star_coverage(store, 'simulation' if store.simulation else 'real')
        for row in store.query(VERIFIED, ('simulation' if store.simulation else 'real',)):
            lines[row['kind']]['internal_verified'] = int(row['internal_verified'])
        start_epoch = (float(previous['observed_epoch'])
                       if previous is not None and previous.get('observed_epoch') is not None
                       else end_epoch - (end - start).total_seconds())
        seconds = end_epoch - start_epoch
        if not math.isfinite(seconds) or seconds <= 0:
            raise ValueError('Expected a positive observation window')
        metering = traffic_costs(store, traffic_paths, start=start_epoch, end=end_epoch)
        unattributed = dict.fromkeys(COSTS + MEASUREMENTS, 0)
        for (source, kind), costs in metering['groups'].items():
            target = lines[kind] if source is not None and kind in lines else unattributed
            for key in COSTS + MEASUREMENTS:
                target[key] += costs[key]
    finally:
        store.conn.rollback()

    total = {key: sum(line[key] for line in lines.values()) + unattributed.get(key, 0) for key in FIELDS + MEASUREMENTS}
    for kind, line in [*lines.items(), ('total', total)]:
        net = None
        if previous is not None:
            old = previous['total'] if kind == 'total' else previous['lines'][kind]
            net = line['internal_verified'] - old['internal_verified']
        line['net_internal_verified'] = net
        line['net_per_day'] = None if net is None else round(net * 86400 / seconds, 3)
        line['net_per_hour'] = None if net is None else round(net * 3600 / seconds, 6)
        _efficiency(line, net, metering['metadata'])
    progress = 0 if store.simulation else total['internal_verified']
    return dict(scope=scope, simulation=store.simulation, observed_at=end.isoformat(),
                window_start=start.isoformat(), window_seconds=seconds,
                observed_epoch=end_epoch, lines=lines, total=total, star_coverage=coverage,
                coverage_basis='Registered GitHub sources in each star band are the denominator for both lines. Collected means a retained complete raw/rights pair; attempted and internally verified are separate. Unknown stars are not zero.',
                efficiency_basis='Elapsed_s sums measured retrieval stage seconds, not wall-clock duration. Window net internally verified rows; project CSV uses cumulative verified rows and all supplied logs. GB=10^9 incoming payload bytes; Git wire bytes are unknown. Unknown point/byte/time coverage yields null.',
                attempts_through=None, settled_attempts=None, settled_costs=None, cumulative_costs=None,
                unattributed=unattributed, metering=metering['metadata'],
                target=TARGET, remaining_to_internal_target=max(0, TARGET - progress),
                basis='五表产出与指定环境 JSONL 增量流量；同事件跨日志只计一次，未知计费不当作零成本。'
                      '失败与重试仅按日志可识别记录统计，缺失日志不代表无消耗。'
                      '净增按两次内部回读账面数之差，开发库不抵扣生产目标。非客户验收。')
