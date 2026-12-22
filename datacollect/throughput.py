"""Read-only collection costs and net internally verified rows, aggregated in MySQL."""
from datetime import datetime, timedelta
import json


TARGET = 16_000_000
LINES = ('repo', 'pr')
COSTS = ('attempts', 'failed', 'deferred', 'interrupted', 'graphql_cost', 'graphql_requests',
         'graphql_unknown', 'unmetered_attempts')
FIELDS = COSTS + ('internal_verified',)


def _frontier(store, previous):
    """Skip settled attempts on a repeat reading, never a previously open lease."""
    lower, settled = 0, 0
    if previous:
        lower = previous['attempts_through']
        # Auto-increment IDs can commit out of order. Detect a previously unseen
        # older attempt with an index-only count before skipping the prefix.
        settled = store.query('SELECT COUNT(*) AS n FROM data_collection_attempt '
                              'FORCE INDEX (by_item) WHERE attempt_id<=%s', (lower,))[0]['n']
        if settled != previous['settled_attempts']:
            lower, settled = 0, 0
    tail = store.query('SELECT MAX(attempt_id) AS last_id, COUNT(*) AS n, '
                       'MIN(IF(ended_at IS NULL, attempt_id, NULL)) AS first_open '
                       'FROM data_collection_attempt WHERE attempt_id>%s', (lower,))[0]
    if tail['first_open'] is None:
        return lower, tail['last_id'] or lower, settled + tail['n']
    last = tail['first_open'] - 1
    n = store.query('SELECT COUNT(*) AS n FROM data_collection_attempt '
                    'WHERE attempt_id>%s AND attempt_id<=%s', (lower, last))[0]['n']
    return lower, last, settled + n


# Reprocessing saved material can carry a copy of the original proof. Only
# charge the attempt that actually made requests. Historical metering may be
# incomplete even if it supplies some known points.
TRAFFIC = """
WITH traffic AS (
  SELECT item_id, outcome, requests, attempt_id<=%s AS settled, ended_at>%s AS recent,
         JSON_VALUE(boundary_note, '$.graphql_cost' RETURNING UNSIGNED) AS cost,
         JSON_VALUE(boundary_note, '$.graphql_requests' RETURNING UNSIGNED) AS calls,
         JSON_VALUE(boundary_note, '$.graphql_unknown' RETURNING UNSIGNED) AS unpriced
  FROM data_collection_attempt
  WHERE attempt_id>%s AND ended_at IS NOT NULL
)
SELECT c.kind, a.settled, a.recent, COUNT(*) AS attempts, SUM(a.outcome='failed') AS failed,
       SUM(a.outcome='deferred') AS deferred, SUM(a.outcome='interrupted') AS interrupted,
       SUM(IF(a.requests>0,COALESCE(a.cost,0),0)) AS graphql_cost,
       SUM(IF(a.requests>0,COALESCE(a.calls,0),0)) AS graphql_requests,
       SUM(IF(a.requests>0,COALESCE(a.unpriced,0),0)) AS graphql_unknown,
       SUM((a.requests>0 OR a.outcome='interrupted') AND
           (a.cost IS NULL OR a.calls IS NULL OR a.unpriced IS NULL)) AS unmetered_attempts
FROM traffic a JOIN data_candidate c USING(item_id)
WHERE c.kind IN ('repo','pr')
GROUP BY c.kind, a.settled, a.recent
"""

# Each item_id and text_id can occupy only one position across all batches.
VERIFIED = """
SELECT c.kind, COUNT(*) AS internal_verified
FROM output_delivery_batch b
JOIN output_delivery_part p USING(batch_id)
JOIN output_delivery_sample s USING(batch_id,part_no)
JOIN data_candidate c USING(item_id,text_id)
WHERE b.scope=%s AND b.status='internal_verified' AND p.status='complete'
  AND s.line_no BETWEEN 1 AND p.row_count AND c.kind IN ('repo','pr')
GROUP BY c.kind
"""


def project_yield(store, kind):
    """One line per GitHub project. Count terminal candidates once, including failed retrievals."""
    if kind not in LINES:
        raise ValueError('Choose pr or repo')
    store.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ')
    store.query('START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY')
    try:
        return _project_yield(store, kind)
    finally:
        store.conn.rollback()


def _project_yield(store, kind):
    scope = 'simulation' if store.simulation else 'real'
    # Aggregate traffic before joining candidate and delivery rows. Retries
    # contribute their own costs but never multiply the finished population.
    rows = store.query("""
        WITH traffic AS (
            SELECT c.source_id, a.outcome, a.requests,
                   JSON_VALUE(a.boundary_note,'$.graphql_cost' RETURNING UNSIGNED) AS cost,
                   JSON_VALUE(a.boundary_note,'$.graphql_requests' RETURNING UNSIGNED) AS calls,
                   JSON_VALUE(a.boundary_note,'$.graphql_unknown' RETURNING UNSIGNED) AS unpriced
            FROM data_collection_attempt a JOIN data_candidate c USING(item_id)
            WHERE c.kind=%s AND a.ended_at IS NOT NULL AND (a.requests>0 OR a.outcome='interrupted')
        ), spent AS (
            SELECT source_id, SUM(IF(requests>0,COALESCE(cost,0),0)) AS points,
                   SUM(IF(requests>0,COALESCE(unpriced,0),0)) AS unknown_calls,
                   SUM(cost IS NULL OR calls IS NULL OR unpriced IS NULL) AS unmetered
            FROM traffic GROUP BY source_id
        )
        SELECT r.project, COUNT(*) AS registered,
               COALESCE(MAX(spent.points),0) AS graphql_cost,
               COALESCE(MAX(spent.unknown_calls),0) AS graphql_unknown,
               COALESCE(MAX(spent.unmetered),0) AS unmetered_attempts,
               SUM(c.status NOT IN ('queued','working')) AS finished,
               SUM(c.status='failed') AS failed,
               SUM(c.status='pending_review') AS pending_review,
               SUM(c.status NOT IN ('queued','working') AND
                   COALESCE(JSON_VALUE(c.processing_note,'$.over_limit'),'false')<>'true' AND
                   COALESCE(JSON_VALUE(c.processing_note,'$.platform_truncated'),'false')<>'true' AND
                   COALESCE(t.token_count,
                            JSON_VALUE(c.processing_note,'$.screened_out.token_count' RETURNING UNSIGNED),0)
                     >=32000) AS reached_min,
               SUM(c.status='selected' AND x.item_id IS NOT NULL AND
                   IFNULL(q.check_name='machine_quality' AND q.result='passed',0)) AS machine_selected,
               COUNT(b.batch_id) AS internal_verified
        FROM data_source_registry r
        JOIN data_candidate c USING(source_id)
        LEFT JOIN spent ON spent.source_id=r.source_id
        LEFT JOIN data_text t ON t.text_id=c.text_id
        LEFT JOIN data_selection x ON x.item_id=c.item_id AND x.text_id=c.text_id
        LEFT JOIN data_review q ON q.review_id=x.review_id AND q.item_id=x.item_id AND q.text_id=x.text_id
        LEFT JOIN output_delivery_sample s ON s.item_id=c.item_id AND s.text_id=c.text_id
        LEFT JOIN output_delivery_part p ON p.batch_id=s.batch_id AND p.part_no=s.part_no
            AND p.status='complete' AND s.line_no BETWEEN 1 AND p.row_count
        LEFT JOIN output_delivery_batch b ON b.batch_id=p.batch_id AND b.scope=%s
            AND b.status='internal_verified'
        WHERE r.channel='GitHub' AND c.kind=%s
        GROUP BY r.source_id,r.project
        ORDER BY internal_verified/NULLIF(finished,0) DESC, reached_min/NULLIF(finished,0) DESC,
                 finished DESC, r.project
        """, (kind, scope, kind))
    for row in rows:
        for key in ('reached_min', 'internal_verified'):
            row[key + '_pct'] = round(100 * row[key] / row['finished'], 3) if row['finished'] else None
        row.update(kind=kind, scope=scope)
        row.update(status_counts={}, reason_counts={}, machine_reason_counts={}, machine_selected_languages={})
    by_project = {row['project']: row for row in rows}
    # Return recorded categories, never free-form exceptions, paths or identities.
    # Group in MySQL rather than loading individual candidates or original bodies.
    for detail in store.query("""
        SELECT r.project, c.status, c.primary_language,
               CASE
                 WHEN JSON_VALUE(c.processing_note,'$.limit_kind') IN
                      ('platform_limit','platform_truncated','record_too_big','process_budget')
                   THEN JSON_VALUE(c.processing_note,'$.limit_kind')
                 WHEN JSON_VALUE(c.processing_note,'$.missing_root_license')='true' THEN 'missing_root_license'
                 WHEN JSON_VALUE(c.processing_note,'$.semantic_change_review_required')='true' THEN 'semantic_change'
                 WHEN c.reason='Final body below 32000 tokens' THEN 'below_32000'
                 WHEN c.reason='Reference noise or format' THEN 'reference_noise_or_format'
                 WHEN c.reason='Reference quality: bytes<min' THEN 'bytes_below_min'
                 WHEN LOCATE('Reference quality: fragmented_parts:',c.reason)=1 THEN 'fragmented_parts'
                 WHEN c.reason='Source and content reviews pending' THEN 'reviews_pending'
                 WHEN c.reason='Missing licence material' THEN 'missing_license'
                 WHEN c.reason='Explicitly restricted source licence' THEN 'restricted_license'
                 WHEN c.reason='Explicit confidential source header' THEN 'confidential_header'
                 WHEN c.reason='Explicit malicious payload declaration' THEN 'malicious_payload'
                 WHEN c.reason='Constant padding or numeric data without logic' THEN 'constant_padding'
                 WHEN c.reason IS NULL THEN 'unspecified'
                 ELSE 'recorded_other'
               END AS reason_code, COUNT(*) AS n,
               SUM(c.status='selected' AND x.item_id IS NOT NULL AND
                   IFNULL(q.check_name='machine_quality' AND q.result='passed',0)) AS machine_selected
        FROM data_candidate c JOIN data_source_registry r USING(source_id)
        LEFT JOIN data_selection x ON x.item_id=c.item_id AND x.text_id=c.text_id
        LEFT JOIN data_review q ON q.review_id=x.review_id AND q.item_id=x.item_id AND q.text_id=x.text_id
        WHERE r.channel='GitHub' AND c.kind=%s
        GROUP BY r.source_id,r.project,c.status,c.primary_language,reason_code
        """, (kind,)):
        row = by_project[detail['project']]
        status, n = detail['status'], int(detail['n'])
        row['status_counts'][status] = row['status_counts'].get(status, 0) + n
        if detail['machine_selected']:
            language = detail['primary_language'] or 'Unknown'
            counts = row['machine_selected_languages']
            counts[language] = counts.get(language, 0) + int(detail['machine_selected'])
        if status not in ('selected', 'duplicate', 'working') and (status != 'queued' or detail['reason_code'] != 'unspecified'):
            key = status + '/' + detail['reason_code']
            row['reason_counts'][key] = row['reason_counts'].get(key, 0) + n
    # Only the latest quality decision on the current body describes the current
    # pending candidate. Old screens and superseded bodies must not add failures.
    for detail in store.query("""
        SELECT r.project, j.code, COUNT(DISTINCT c.item_id) AS n
        FROM data_candidate c JOIN data_source_registry r USING(source_id)
        JOIN data_review q ON q.review_id=(
            SELECT MAX(z.review_id) FROM data_review z
            WHERE z.item_id=c.item_id AND z.text_id=c.text_id
              AND z.check_name IN ('machine_screen','machine_quality','independent_quality'))
        JOIN JSON_TABLE(IF(JSON_VALID(q.reason),q.reason,JSON_OBJECT()),
                        '$.reasons[*]' COLUMNS(code VARCHAR(128) PATH '$')) j ON TRUE
        WHERE r.channel='GitHub' AND c.kind=%s AND c.status='pending_review'
          AND q.check_name='machine_screen' AND q.result IN ('needs_review','rejected')
        GROUP BY r.source_id,r.project,j.code
        """, (kind,)):
        # These are the fixed codes written by assess/review_one/run_batch, not evidence.
        allowed = {'source_or_license_boundary', 'additional_license_review', 'no_training_clause',
                   'prohibited_license', 'no_license_grant', 'private_key_block',
                   'unconfirmed_origin_or_third_party', 'license_unconfirmed', 'license_conflict',
                   'attribution_missing', 'restricted_or_prohibited', 'missing_key_context_review',
                   'generated_or_bundled', 'privacy_signal', 'below_token_floor',
                   'invalid_or_truncated_text', 'repeated_padding', 'repository_license_review',
                   'historical_exact', 'historical_pair', 'unresolved_or_missing_evidence'}
        code = detail['code'] if detail['code'] in allowed else 'recorded_other'
        counts = by_project[detail['project']]['machine_reason_counts']
        counts[code] = counts.get(code, 0) + int(detail['n'])
    for row in rows:
        for key in ('status_counts', 'reason_counts', 'machine_reason_counts', 'machine_selected_languages'):
            row[key] = json.dumps(row[key], ensure_ascii=False, sort_keys=True)
    return rows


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
        lower, through, settled = _frontier(store, previous)
        lines = {kind: dict.fromkeys(FIELDS, 0) for kind in LINES}
        # A worker may set ended_at before the first reading and commit after it.
        # Use visible counter differences across readings, retaining only the
        # settled prefix and the totals, never a list of all active item IDs.
        prefix = {kind: (previous['settled_costs'][kind].copy() if lower else dict.fromkeys(COSTS, 0))
                  for kind in LINES}
        cumulative = {kind: values.copy() for kind, values in prefix.items()}
        for row in store.query(TRAFFIC, (through, start, lower)):
            kind = row['kind']
            for key in COSTS:
                amount = int(row[key])
                cumulative[kind][key] += amount
                if row['settled']:
                    prefix[kind][key] += amount
                if row['recent']:
                    lines[kind][key] += amount
        if previous:
            for kind in LINES:
                for key in COSTS:
                    lines[kind][key] = cumulative[kind][key] - previous['cumulative_costs'][kind][key]
        for row in store.query(VERIFIED, ('simulation' if store.simulation else 'real',)):
            lines[row['kind']]['internal_verified'] = int(row['internal_verified'])
    finally:
        store.conn.rollback()

    seconds = (end - start).total_seconds()
    total = {key: sum(line[key] for line in lines.values()) for key in FIELDS}
    for kind, line in [*lines.items(), ('total', total)]:
        # No verified_at column exists. Batch creation is not verification.
        net = None
        if previous is not None:
            old = previous['total'] if kind == 'total' else previous['lines'][kind]
            net = line['internal_verified'] - old['internal_verified']
        line['net_internal_verified'] = net
        line['net_per_day'] = None if net is None else round(net * 86400 / seconds, 3)
    progress = 0 if store.simulation else total['internal_verified']
    return dict(scope=scope, simulation=store.simulation, observed_at=end.isoformat(),
                window_start=start.isoformat(), window_seconds=seconds,
                attempts_through=through, settled_attempts=settled, lines=lines, total=total,
                settled_costs=prefix, cumulative_costs=cumulative,
                target=TARGET, remaining_to_internal_target=max(0, TARGET - progress),
                basis='单次按结束时间统计，两次读数按新增可见的已结束尝试统计。含失败和重试，不含发现。点数仅为已知值。'
                      '中断或旧记录缺少流量依据时单列，不能按零成本外推。'
                      '净增按两次内部回读账面数之差，包含撤回。开发库不抵扣生产目标。非客户验收。')
