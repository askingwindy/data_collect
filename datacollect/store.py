"""InnoDB task store for a single physical environment (five-table layout)."""
import json
import errno
import heapq
import os
import sys
import uuid
from socket import gethostname
from datetime import date, datetime
from hashlib import sha256
from itertools import chain
import time
from contextlib import contextmanager, nullcontext
from pathlib import Path

import pymysql

from .objects import Objects, proof_key
from . import repo_origin
from .repo_policy import grouped, merged_before, excluded as source_excluded, explicitly_excluded
from .scheduling import (bidirectional as bidirectional_pr, evaluate as evaluate_schedule,
                         page_feedback, settings as schedule_settings)
from .github_native import INVENTORY_TTL, RefillUnavailable, max_pr_batch, normalize, pr_batch_size

ROOT = Path(__file__).resolve().parent.parent
WORK = ROOT / 'work'

# Fixed set of five InnoDB tables (zero foreign keys, no legacy migration).
TABLES = frozenset({
    'data_source_registry',
    'data_candidate',
    'data_text',
    'data_pair_review_task',
    'output_delivery_batch',
})
BINARY = {'text_sha256', 'native_key_sha256', 'sha_a', 'sha_b', 'evidence_sha256', 'sig_blob',
          'proof_sha256', 'text_sig_blob', 'proof'}


class TaskOwnershipError(ValueError):
    """A superseded execution cannot publish files or change current item state."""


class SourceUnavailable(TaskOwnershipError):
    """The attempt still owns its record, but must stop starting source I/O."""
    def __init__(self, meta):
        self.reason = 'source_excluded' if explicitly_excluded(meta) else 'same_origin_superseded'
        super().__init__(self.reason + ': repository is no longer available for collection')


def node_id():
    name = os.getenv('DATACOLLECT_NODE_ID', gethostname()).strip()
    if not name or len(name.encode()) > 255:
        raise ValueError('DATACOLLECT_NODE_ID must contain 1 to 255 UTF-8 bytes')
    return name


def runtime_work():
    path = Path(os.environ.get('DATACOLLECT_WORK_ROOT', WORK / 'dev' / 'native')).resolve()
    if os.getenv('DATACOLLECT_MODE', 'dev') == 'dev' and path in (WORK, WORK / 'dev'):
        raise ValueError('Use work/dev/native for dev, separate from historical objects and signatures')
    return path


def engine_test_roots():
    """Roots allowed for the synthetic regression database, including an explicit fast disk."""
    roots = [WORK / 'engine-test']
    configured = os.getenv('DATACOLLECT_ENGINE_TEST_ROOT', '').strip()
    if configured:
        roots.append(Path(configured).expanduser().resolve())
    return roots


def decode(row):
    return {k: v.decode('utf-8') if isinstance(v, bytes) and k not in BINARY else v for k, v in row.items()}


def collection_kind():
    value = os.getenv('DATACOLLECT_COLLECT_KIND', 'both' if grouped() else 'pr' if os.getenv('DATACOLLECT_MODE') == 'prod' else '').strip()
    if value in ('', 'both'):
        return None
    if value not in ('pr', 'repo'):
        raise ValueError('DATACOLLECT_COLLECT_KIND must be pr, repo or both')
    return value


def source_feedback_enabled():
    return os.getenv('DATACOLLECT_SOURCE_YIELD_FEEDBACK',
                     '1' if os.getenv('DATACOLLECT_MODE') == 'prod' else '0') == '1'


def source_continue_limit():
    value = os.getenv('DATACOLLECT_SOURCE_CONTINUE', '0').strip()
    if not value.isdecimal() or not 0 <= int(value) <= 100:
        raise ValueError('DATACOLLECT_SOURCE_CONTINUE must be from 0 to 100')
    return int(value)


def _note_object(value):
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except (ValueError, TypeError):
            return {}
    return value if isinstance(value, dict) else {}


def _inventory_rejection(row, *, allow_cutoff=False):
    """Accept cached-body negatives only with matching current inventory facts."""
    rejection = _note_object(row.get('_refill_rejection'))
    reason = rejection.get('reason_code')
    if reason in ('over_limit', 'trivial_pr_change') or (allow_cutoff and reason == 'merged_after_cutoff'):
        return rejection
    if reason != 'token_short' or rejection.get('stage') != 'inventory' or rejection.get('evidence') != 'cached_pr_body':
        return {}
    head = rejection.get('head_sha')
    if (not isinstance(head, str) or len(head) != 40 or any(c not in '0123456789abcdef' for c in head.lower())
            or head != row.get('_head_sha') or not isinstance(rejection.get('repository_id'), str)
            or not rejection['repository_id']
            or rejection['repository_id'] != row.get('_repository_id')
            or type(rejection.get('commit_count')) is not int or rejection['commit_count'] != 1):
        return {}
    discussion = _note_object(rejection.get('discussion_counts'))
    counts = _note_object(row.get('_pull_counts'))
    if (counts.get('source') != 'graphql' or type(counts.get('commits')) is not int or counts['commits'] != 1
            or any(type(discussion.get(key)) is not int or discussion[key] != 0
                   or type(counts.get(key)) is not int or counts[key] != 0
                   for key in ('comments', 'reviews', 'reviewThreads', 'closingIssuesReferences'))):
        return {}
    actual = rejection.get('body_bytes')
    if type(actual) is int and 0 <= actual < 32000:
        return rejection
    return {}


def _post_paths(row):
    """Only final files actually present in a completed PR, never patch/commit paths."""
    assembly = _note_object(_note_object(row.get('processing_note')).get('assembly'))
    parts = assembly.get('parts') or ()
    return {p['path'] for p in parts if isinstance(p, dict) and p.get('role') == 'post-file'
            and isinstance(p.get('path'), str) and p['path']}


def segment_feedback(rows, covered_paths=()):
    """Marginal machine output for scheduling only; unknown files stay unknown.

    A repeated path is a concentration hint, not a duplicate verdict. No candidate
    or text status is changed here, including same-repository PR exceptions.
    """
    covered, novel, passed = set(covered_paths), 0, 0
    for row in sorted(rows, key=lambda row: row['item_id']):
        if (row.get('status') not in ('passed', 'selected') or not row.get('text_id')
                or row.get('winner_item_id') != row['item_id']
                or row.get('content_status') not in ('pending_dedup', 'eligible', 'selected')):
            continue
        passed += 1
        paths = _post_paths(row)
        if not paths or paths - covered:
            novel += 1
        covered.update(paths)
    finished = sum(row.get('status') in ('passed', 'selected', 'needs_review', 'pending_review',
                                         'rejected', 'quality_rejected', 'duplicate') for row in rows)
    return dict(finished=finished, passed=passed, novel=novel, covered=covered)


def order_candidate_window(rows, *, signals=None, covered_paths=()):
    """Reorder a bounded same-repository experiment window without dropping any rows.

    ``signals`` is optional existing inventory/cache evidence keyed by item_id;
    absent evidence stays unknown. This helper does no I/O and is not a queue gate.
    """
    from .github_native import _priority, order_by_signals

    rows = list(rows)
    hints, priorities, volumes = {}, {}, {}
    for index, row in enumerate(rows):
        note = row.get('boundary_note') or {}
        if isinstance(note, str):
            try:
                note = json.loads(note)
            except (ValueError, TypeError):
                note = {}
        counts = note.get('pull_counts') if isinstance(note, dict) else None
        counts = counts if isinstance(counts, dict) else {}
        count = counts.get('changedFiles', counts.get('changed_files'))
        commits = counts.get('commits')
        hint = dict(post_bytes=None, changedFiles=count if type(count) is int and count > 0 else None,
                    commits=commits if type(commits) is int and commits > 0 else None)
        hint.update(_note_object(note.get('pull_signals')) if isinstance(note, dict) else {})
        hint.update((signals or {}).get(row.get('item_id'), {}))
        hints[index] = hint
        priorities[index] = _priority(hint)
        sizes = [counts.get(key) for key in ('additions', 'deletions')]
        volumes[index] = sum(sizes) if all(type(n) is int and n >= 0 for n in sizes) else 0
    # Keep this tie-break subordinate to existing file-byte and pagination signals.
    numbers = sorted(range(len(rows)), key=lambda i: -volumes[i])
    return [rows[i] for i in order_by_signals(numbers, priorities, hints, covered_paths=covered_paths)]


class Store:
    def __init__(self):
        self.mode = os.getenv('DATACOLLECT_MODE', 'dev')
        self.database = os.getenv('DATACOLLECT_DB_NAME')
        user = os.getenv('DATACOLLECT_DB_USER')
        host, socket = os.getenv('DATACOLLECT_DB_HOST'), os.getenv('DATACOLLECT_DB_SOCKET')
        if not user or not self.database or bool(host) == bool(socket):
            raise ValueError('Configure DB_USER, DB_NAME and exactly one of DB_SOCKET or DB_HOST')
        if socket and not Path(socket).is_absolute():
            raise ValueError('Use an absolute path for DATACOLLECT_DB_SOCKET')
        local_host = host in ('localhost', '127.0.0.1', '::1')
        if self.mode == 'dev' and host and not local_host:
            raise ValueError('dev requires a local database')
        if self.mode == 'prod' and (not host or local_host or not os.getenv('DATACOLLECT_WORK_ROOT')):
            raise ValueError('prod requires shared MySQL over TCP and an explicit local working root')
        self.work = runtime_work()
        self.simulation = self.mode == 'dev'
        self.node_id = node_id()
        self.shard_id = int(os.getenv('DATACOLLECT_SHARD_ID', '1'))
        self.worker_index = int(os.getenv('DATACOLLECT_WORKER_INDEX', '0'))
        if self.shard_id < 1 or self.worker_index < 0:
            raise ValueError('DATACOLLECT_SHARD_ID must be positive and DATACOLLECT_WORKER_INDEX nonnegative')
        self._last_source = self.worker_index
        if self.database == 'datacollect_engine_test' and (
                not self.simulation
                or not any(self.work.is_relative_to(root) for root in engine_test_roots())):
            raise ValueError('Use an isolated local engine test directory')
        self.objects = Objects.configured(self.mode, self.work)
        self.conn = pymysql.connect(
            unix_socket=socket, host=host or 'localhost', port=int(os.getenv('DATACOLLECT_DB_PORT', '3306')),
            user=user, database=self.database, password=os.environ.get('DATACOLLECT_DB_PASSWORD', ''),
            init_command='SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED',
            binary_prefix=True, charset='utf8mb4', cursorclass=pymysql.cursors.DictCursor, autocommit=True)

    def close(self):
        self.conn.close()

    @contextmanager
    def group_lock(self, text_id):
        name = f'dc:text:{text_id}'
        start = time.perf_counter()
        result = self.query('SELECT GET_LOCK(%s,30) AS acquired', (name,))[0]['acquired']
        if result != 1:
            raise ValueError('Text candidate group busy; retry original item')
        metrics = {'group_wait_s': time.perf_counter() - start}
        try:
            yield metrics
        finally:
            self.query('SELECT RELEASE_LOCK(%s)', (name,))

    def iter_items(self, ids):
        for item_id in sorted(set(ids)):
            rows = self.items([item_id])
            if not rows:
                raise ValueError(f'Unknown object {item_id}')
            yield rows[0]

    def query(self, sql, args=()):
        with self.conn.cursor() as cur:
            cur.execute(sql, args)
            return [decode(r) for r in cur.fetchall()]

    def execute(self, sql, args=()):
        with self.conn.cursor() as cur:
            cur.execute(sql, args)
            return cur.lastrowid

    def executemany(self, sql, args):
        with self.conn.cursor() as cur:
            cur.executemany(sql, args)

    def named_tables(self, *, initializing=False):
        names = tuple(sorted(TABLES))
        rows = self.query(
            'SELECT TABLE_NAME,TABLE_TYPE,ENGINE FROM information_schema.TABLES '
            'WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME IN (' + ','.join(['%s'] * len(names)) + ')',
            names)
        tables = set()
        for row in rows:
            name = row['TABLE_NAME']
            if row['TABLE_TYPE'] != 'BASE TABLE' or row['ENGINE'] != 'InnoDB':
                raise ValueError(f'{name} must be an InnoDB base table')
            tables.add(name)
        return tables

    def _queue_ddl(self):
        """Repair scheduling hints with one ALTER per existing five-table ledger."""
        statements = []
        for table, columns, indexes in (
            ('data_source_registry', {'pr_priority': 'TINYINT UNSIGNED NOT NULL DEFAULT 1',
                'pr_rotation': 'BIGINT UNSIGNED NOT NULL DEFAULT 0',
                'pr_queue_at': 'DATETIME(6) NULL', 'repo_queue_at': 'DATETIME(6) NULL',
                'pr_refill_at': 'DATETIME(6) NULL DEFAULT CURRENT_TIMESTAMP(6)',
                'origin_commit_sha': "CHAR(40) CHARACTER SET ascii COLLATE ascii_bin GENERATED ALWAYS AS (CASE WHEN JSON_TYPE(JSON_EXTRACT(repo_meta,'$.source_identity.commit_sha'))='STRING' THEN JSON_UNQUOTE(JSON_EXTRACT(repo_meta,'$.source_identity.commit_sha')) ELSE NULL END) STORED",
                'origin_tree_sha': "CHAR(40) CHARACTER SET ascii COLLATE ascii_bin GENERATED ALWAYS AS (CASE WHEN JSON_TYPE(JSON_EXTRACT(repo_meta,'$.source_identity.tree_sha'))='STRING' THEN JSON_UNQUOTE(JSON_EXTRACT(repo_meta,'$.source_identity.tree_sha')) ELSE NULL END) STORED",
                'origin_root_sha': "CHAR(40) CHARACTER SET ascii COLLATE ascii_bin GENERATED ALWAYS AS (CASE WHEN JSON_TYPE(JSON_EXTRACT(repo_meta,'$.source_identity.root_commit_sha'))='STRING' THEN JSON_UNQUOTE(JSON_EXTRACT(repo_meta,'$.source_identity.root_commit_sha')) ELSE NULL END) STORED",
                'repo_star_sort': "BIGINT GENERATED ALWAYS AS (CASE WHEN JSON_TYPE(JSON_EXTRACT(repo_meta,'$.stars')) IN ('INTEGER','UNSIGNED INTEGER') THEN CAST(JSON_UNQUOTE(JSON_EXTRACT(repo_meta,'$.stars')) AS SIGNED) ELSE -1 END) STORED",
                'repo_star_band': "TINYINT GENERATED ALWAYS AS (CASE WHEN repo_star_sort>=100000 THEN 0 WHEN repo_star_sort>=50000 THEN 1 WHEN repo_star_sort>=10000 THEN 2 WHEN repo_star_sort>=1000 THEN 3 WHEN repo_star_sort>=0 THEN 4 ELSE 5 END) STORED",
                'repo_pr_sort': "BIGINT GENERATED ALWAYS AS (CASE WHEN JSON_TYPE(JSON_EXTRACT(repo_meta,'$.merged_prs')) IN ('INTEGER','UNSIGNED INTEGER') AND JSON_EXTRACT(repo_meta,'$.merged_prs')>=0 AND JSON_EXTRACT(repo_meta,'$.merged_prs')<=9223372036854775807 THEN CAST(JSON_UNQUOTE(JSON_EXTRACT(repo_meta,'$.merged_prs')) AS SIGNED) ELSE -1 END) STORED",
                'repo_pr_band': "TINYINT GENERATED ALWAYS AS (CASE WHEN JSON_TYPE(JSON_EXTRACT(repo_meta,'$.merged_prs')) NOT IN ('INTEGER','UNSIGNED INTEGER') OR JSON_EXTRACT(repo_meta,'$.merged_prs') IS NULL THEN 5 WHEN CAST(JSON_UNQUOTE(JSON_EXTRACT(repo_meta,'$.merged_prs')) AS UNSIGNED)>20000 THEN 0 WHEN CAST(JSON_UNQUOTE(JSON_EXTRACT(repo_meta,'$.merged_prs')) AS UNSIGNED)>10000 THEN 1 WHEN CAST(JSON_UNQUOTE(JSON_EXTRACT(repo_meta,'$.merged_prs')) AS UNSIGNED)>5000 THEN 2 WHEN CAST(JSON_UNQUOTE(JSON_EXTRACT(repo_meta,'$.merged_prs')) AS UNSIGNED)>1000 THEN 3 WHEN CAST(JSON_UNQUOTE(JSON_EXTRACT(repo_meta,'$.merged_prs')) AS UNSIGNED)>0 THEN 4 ELSE 6 END) STORED",
                'pr_reprobe_at': "DECIMAL(20,6) GENERATED ALWAYS AS (CASE WHEN JSON_TYPE(JSON_EXTRACT(repo_meta,'$.pr_schedule.retry_at')) IN ('INTEGER','UNSIGNED INTEGER','DOUBLE','DECIMAL') AND JSON_EXTRACT(repo_meta,'$.pr_schedule.retry_at')>0 AND JSON_EXTRACT(repo_meta,'$.pr_schedule.retry_at')<253402300800 THEN CAST(JSON_UNQUOTE(JSON_EXTRACT(repo_meta,'$.pr_schedule.retry_at')) AS DECIMAL(20,6)) ELSE 0 END) STORED",
                'pr_scheduled': 'TINYINT GENERATED ALWAYS AS (pr_queue_at IS NOT NULL) STORED',
                'repo_scheduled': 'TINYINT GENERATED ALWAYS AS (repo_queue_at IS NOT NULL) STORED',
                'refill_scheduled': 'TINYINT GENERATED ALWAYS AS (pr_refill_at IS NOT NULL) STORED',
                },
             {'origin_commit': '(channel,origin_commit_sha,source_id)',
              'origin_tree_root': '(channel,origin_tree_sha,origin_root_sha,source_id)',
              'by_pr_priority': '(shard_id,pr_priority,source_id)',
              'pr_queue': '(shard_id,pr_priority,pr_queue_at,source_id)',
              'repo_queue': '(shard_id,pr_priority,repo_queue_at,source_id)',
              'pr_refill': '(shard_id,pr_priority,pr_refill_at,source_id)',
              'pr_star_queue': '(shard_id,pr_scheduled,pr_reprobe_at,repo_star_band,repo_pr_sort DESC,repo_star_sort DESC,pr_rotation,pr_priority,pr_queue_at,source_id)',
              'repo_star_queue': '(shard_id,repo_scheduled,repo_star_band,repo_pr_sort DESC,repo_star_sort DESC,repo_queue_at,source_id)',
              'pr_star_refill': '(shard_id,refill_scheduled,pr_reprobe_at,repo_star_band,repo_pr_sort DESC,repo_star_sort DESC,pr_rotation,pr_priority,pr_refill_at,source_id)'}),
            ('data_candidate', {'schedule_page': 'INT UNSIGNED NULL'}, {'source_page': '(source_id,schedule_page,item_id)', 'source_recent': '(source_id,kind,status,updated_at DESC,item_id DESC)',
                                    'source_lane': '(source_id,kind,status,next_run_at,item_id)'})):
            column_rows = self.query('SELECT COLUMN_NAME,COLUMN_TYPE FROM information_schema.COLUMNS '
                'WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=%s', (table,))
            present = {r['COLUMN_NAME'] for r in column_rows}
            alterations = []
            if table == 'data_source_registry' and any(r['COLUMN_NAME'] == 'pr_rotation' and
                    r['COLUMN_TYPE'].lower() != 'bigint unsigned' for r in column_rows):
                alterations.append('MODIFY COLUMN pr_rotation BIGINT UNSIGNED NOT NULL DEFAULT 0')
            existing, invisible = {}, set()
            for row in self.query('SELECT INDEX_NAME,COLUMN_NAME,COLLATION,IS_VISIBLE FROM information_schema.STATISTICS '
                'WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=%s ORDER BY INDEX_NAME,SEQ_IN_INDEX', (table,)):
                existing.setdefault(row['INDEX_NAME'], []).append((row['COLUMN_NAME'], row.get('COLLATION', 'A')))
                if row.get('IS_VISIBLE', 'YES') != 'YES':
                    invisible.add(row['INDEX_NAME'])
            alterations.extend(f'ADD COLUMN {name} {definition}'
                              for name, definition in columns.items() if name not in present)
            for name, definition in indexes.items():
                expected = [(part.strip().split()[0], 'D' if part.strip().endswith(' DESC') else 'A')
                            for part in definition.strip('()').split(',')]
                if existing.get(name) != expected:
                    if name in existing:
                        alterations.append(f'DROP INDEX {name}')
                    alterations.append(f'ADD INDEX {name} {definition}')
                elif name in invisible:
                    alterations.append(f'ALTER INDEX {name} VISIBLE')
            if alterations:
                statements.append(f'ALTER TABLE {table} ' + ', '.join(alterations))
        return statements

    @staticmethod
    def _volume_sql(alias=''):
        value = f"JSON_EXTRACT({alias}repo_meta,'$.merged_prs')"
        return f"(CASE WHEN JSON_TYPE({value}) IN ('INTEGER','UNSIGNED INTEGER') THEN CAST(JSON_UNQUOTE({value}) AS UNSIGNED) ELSE NULL END)"

    @staticmethod
    def _refill_due_sql(alias=''):
        value = f"JSON_EXTRACT({alias}repo_meta,'$.pr_inventory.retry_at')"
        return (f"CASE WHEN JSON_EXTRACT({alias}repo_meta,'$.pr_inventory.exhausted')=true "
                f"OR COALESCE(JSON_UNQUOTE(JSON_EXTRACT({alias}repo_meta,'$.pr_inventory.closed_reason')),'')<>'' "
                f"OR COALESCE(JSON_UNQUOTE(JSON_EXTRACT({alias}repo_meta,'$.pr_inventory.sealed')),'')<>'' THEN NULL ELSE "
                f"GREATEST(NOW(6),FROM_UNIXTIME({alias}pr_reprobe_at),FROM_UNIXTIME(CASE WHEN JSON_TYPE({value}) IN ('INTEGER','DOUBLE','DECIMAL') "
                f"THEN CAST(JSON_UNQUOTE({value}) AS DECIMAL(20,6)) ELSE 0 END)) END")

    @staticmethod
    def _inventory_candidate_sql(candidate='data_candidate', source=''):
        meta = (source + '.repo_meta' if source else
                '(SELECT inventory_source.repo_meta FROM data_source_registry inventory_source '
                'WHERE inventory_source.source_id=' + candidate + '.source_id)')
        return ("JSON_EXTRACT(" + candidate + ".boundary_note,'$.inventory_merged_before')="
                "JSON_EXTRACT(" + meta + ",'$.pr_inventory.merged_before')")

    @staticmethod
    def _source_excluded_sql(source='s'):
        prefix = source + '.' if source else ''
        return ("COALESCE(JSON_UNQUOTE(JSON_EXTRACT(" + prefix +
                "repo_meta,'$.source_identity.excluded')),'') NOT IN ('','null','false','0')")

    @staticmethod
    def _source_unavailable_sql(source='s'):
        prefix = source + '.' if source else ''
        return '(' + Store._source_excluded_sql(source) + ' OR ' + (
            "COALESCE(JSON_UNQUOTE(JSON_EXTRACT(" + prefix +
            "repo_meta,'$.source_identity.superseded_by')),'') NOT IN ('','null','false','0'))")

    @staticmethod
    def _group_unavailable_sql(source='s'):
        sealed = ("COALESCE(JSON_UNQUOTE(JSON_EXTRACT(" + source +
                  ".repo_meta,'$.pr_inventory.sealed')),'') NOT IN ('','null','false','0')")
        return '(' + sealed + ' OR ' + Store._source_unavailable_sql(source) + ')'

    @staticmethod
    def _schedule_repair_sql(alias=''):
        return ("(NOT (JSON_EXTRACT(" + alias + "repo_meta,'$.queue_grouped') <=> " +
                ("true" if grouped() else "false") + ") OR (" + alias +
                "queue_state='active' AND " + alias + "pr_queue_at IS NULL AND " +
                alias + "repo_queue_at IS NULL) OR (" +
                Store._source_unavailable_sql(alias.rstrip('.')) + " AND (" +
                alias + "queue_state<>'idle' OR " + alias + "queue_ready_at IS NOT NULL OR " +
                alias + "pr_queue_at IS NOT NULL OR " + alias + "repo_queue_at IS NOT NULL OR " +
                alias + "pr_refill_at IS NOT NULL)))")

    def _backfill_source_schedule(self):
        """Recompute lane hints, retaining IDs, outcomes, inventory and cooldowns.

        This also handles changing the grouped diagnostic switch on an existing
        five-table ledger. Old unverified PRs remain recorded but cannot starve
        inventory discovery or enter the grouped collection lane.
        """
        eligible = self._inventory_candidate_sql('c', 'seed') if grouped() else 'true'
        unavailable = self._group_unavailable_sql()
        threshold = schedule_settings()['prefetch_threshold']
        refill_gate = (f"COALESCE(q.pr_queued,0)>={threshold}" if threshold > 0
                       else "COALESCE(q.pr_queued,0)>0")
        allowed = ("NOT " + unavailable + " AND EXISTS (SELECT 1 FROM data_candidate r "
                   "JOIN data_text t ON t.text_id=r.text_id WHERE r.source_id=s.source_id "
                   "AND r.kind='repo' AND r.status='selected' AND t.content_status='selected' "
                   "AND t.dedup_state='checked' AND t.winner_item_id=r.item_id)") if grouped() else 'NOT ' + unavailable
        # Clear the cache mode in the same statement as lane repair. If init is
        # interrupted before ready/state finalization, the next init retries it.
        self.execute("UPDATE data_source_registry s LEFT JOIN (SELECT c.source_id,"
            "MIN(CASE WHEN c.kind='pr' AND c.status='queued' AND " + eligible + " THEN c.next_run_at END) pr_at,"
            "MIN(CASE WHEN c.kind='repo' AND c.status='queued' THEN c.next_run_at END) repo_at,"
            "SUM(c.kind='pr' AND c.status='queued' AND " + eligible + ") pr_queued FROM data_candidate c "
            "JOIN data_source_registry seed ON seed.source_id=c.source_id "
            "WHERE " + self._schedule_repair_sql('seed.') + " AND c.status='queued' GROUP BY c.source_id) q ON q.source_id=s.source_id "
            "SET s.pr_queue_at=IF(" + allowed + ",IF(q.pr_at IS NULL,NULL,GREATEST(q.pr_at,"
            "FROM_UNIXTIME(s.pr_reprobe_at))),NULL),"
            "s.repo_queue_at=IF(" + unavailable + (" OR s.repo_pr_band=6" if grouped() else '') + ",NULL,q.repo_at),"
            "s.pr_refill_at=CASE WHEN NOT (" + allowed + ") OR " + refill_gate + " THEN NULL ELSE " + self._refill_due_sql('s.') + " END,"
            "s.repo_meta=JSON_REMOVE(COALESCE(s.repo_meta,JSON_OBJECT()),'$.queue_grouped') WHERE " + self._schedule_repair_sql('s.'))
        self.execute("UPDATE data_source_registry SET "
            "queue_ready_at=CASE WHEN pr_queue_at IS NULL THEN repo_queue_at "
            "WHEN repo_queue_at IS NULL THEN pr_queue_at ELSE LEAST(pr_queue_at,repo_queue_at) END,"
            "queue_state=IF(queue_ready_at IS NULL,'idle','active'),"
            "repo_meta=JSON_SET(COALESCE(repo_meta,JSON_OBJECT()),'$.queue_grouped'," +
            ("true" if grouped() else "false") + ") WHERE " + self._schedule_repair_sql())

    def _recover_source_schedule(self):
        """Repair missing or mode-mismatched hints, leaving healthy sources alone."""
        if self.query('SELECT source_id FROM data_source_registry WHERE ' +
                      self._schedule_repair_sql() + ' LIMIT 1'):
            self._backfill_source_schedule()

    def _source_item_index_ready(self):
        rows = self.query(
            'SELECT COLUMN_NAME,COLLATION,SUB_PART,IS_VISIBLE FROM information_schema.STATISTICS '
            "WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=%s "
            "AND INDEX_NAME='by_source_item' ORDER BY SEQ_IN_INDEX", ('data_candidate',))
        return (len(rows) == 2 and [row['COLUMN_NAME'] for row in rows] == ['source_id', 'item_id']
                and all(row['COLLATION'] == 'A' and row['SUB_PART'] is None
                        and row['IS_VISIBLE'] == 'YES' for row in rows))

    def init(self):
        present = self.named_tables(initializing=True)
        if present and present != TABLES:
            raise ValueError('Incomplete DataCollect tables; initialize a fresh database or recover missing tables')
        if present and not self._source_item_index_ready():
            raise ValueError('data_candidate.by_source_item must be a visible full-column '
                             '(source_id,item_id) ascending index; apply the explicit schema change before init')
        for statement in Path(__file__).with_name('schema.sql').read_text().split(';'):
            if statement.strip():
                self.execute(statement)
        changes = self._queue_ddl()
        for statement in changes:
            self.execute(statement)
        if changes:
            if any('ADD COLUMN repo_star_sort ' in statement for statement in changes):
                self.execute("UPDATE data_source_registry SET pr_priority=0 "
                             "WHERE JSON_EXTRACT(repo_meta,'$.pr_schedule.pages') IS NULL")
        if present:
            self._recover_source_schedule()

    def schema_report(self):
        """Read table inventory, identity collation and the existing scheduling contract."""
        rows = self.query(
            "SELECT TABLE_NAME,TABLE_TYPE,ENGINE FROM information_schema.TABLES "
            "WHERE TABLE_SCHEMA=DATABASE() ORDER BY TABLE_NAME")
        fks = self.query(
            "SELECT COUNT(*) AS n FROM information_schema.TABLE_CONSTRAINTS "
            "WHERE TABLE_SCHEMA=DATABASE() AND CONSTRAINT_TYPE='FOREIGN KEY'")
        identity = self.query(
            "SELECT COLLATION_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() "
            "AND TABLE_NAME='data_source_registry' AND COLUMN_NAME='github_repo_id'")
        return dict(tables=[r['TABLE_NAME'] for r in rows if r['TABLE_TYPE'] == 'BASE TABLE'],
                    engines={r['TABLE_NAME']: r['ENGINE'] for r in rows if r['TABLE_TYPE'] == 'BASE TABLE'},
                    views=[r['TABLE_NAME'] for r in rows if r['TABLE_TYPE'] != 'BASE TABLE'],
                    foreign_keys=int(fks[0]['n']),
                    github_repo_id_collation=identity[0]['COLLATION_NAME'] if identity else None,
                    scheduling_ready=not self._queue_ddl(),
                    source_item_index_ready=self._source_item_index_ready())

    def set_metadata(self, item_id, *, public_date=None, author=None, vuln_related=None, reviewer, basis):
        """Record explicitly verified optional facts; never change assigned metadata."""
        if not isinstance(reviewer, str) or not reviewer.strip() or not isinstance(basis, str) or not basis.strip():
            raise ValueError('Metadata requires reviewer and verification basis')
        if public_date is not None:
            if not isinstance(public_date, str) or date.fromisoformat(public_date).isoformat() != public_date:
                raise ValueError('Invalid public date')
        if author is not None and (not isinstance(author, str) or not author.strip()):
            raise ValueError('Invalid author')
        if vuln_related is not None and type(vuln_related) is not bool:
            raise ValueError('Invalid vulnerability boolean')
        note = dict(reviewer=reviewer, basis=basis)
        self.conn.begin()
        try:
            rows = self.query('SELECT * FROM data_candidate WHERE item_id=%s FOR UPDATE', (item_id,))
            if not rows:
                raise ValueError('Unknown metadata object')
            if self.query('SELECT 1 FROM data_text WHERE text_id=%s AND batch_id IS NOT NULL',
                          (rows[0]['text_id'],)):
                raise ValueError('Assigned object metadata cannot be changed; correction required')
            current = rows[0]
            if current['kind'] in ('repo', 'pr'):
                if ((public_date is not None and public_date != str(current['public_date']))
                        or (author is not None and author != current['author'])):
                    raise ValueError('Source author and date must match the assembled record')
                public_date, author = current['public_date'], current['author']
            from . import text as text_rules
            for value in (author,):
                if value and text_rules.find_pii_candidates(value):
                    raise ValueError('Residual personal information in metadata')
            self.execute('UPDATE data_candidate SET public_date=%s,author=%s,vuln_related=%s,metadata_note=%s '
                         'WHERE item_id=%s',
                         (public_date, author, vuln_related, json.dumps(note, ensure_ascii=False), item_id))
            self.event(item_id, 'metadata', 'verified', json.dumps(note, ensure_ascii=False))
            self.conn.commit()
        except BaseException:
            self.conn.rollback()
            raise

    # ------------------------------------------------------------------ registration

    def _repo_identity(self, row):
        repo = row.get('github_repo_id') or row.get('_github_repo_id') or row.get('_repository_id')
        root = row.get('root_commit_sha') or row.get('_root_commit_sha')
        if repo is not None:
            repo = str(repo)
            if not repo or len(repo) > 64:
                raise ValueError('github_repo_id must contain 1 to 64 characters')
        if root is not None:
            root = str(root)
            if len(root) != 40 or any(c not in '0123456789abcdefABCDEF' for c in root):
                raise ValueError('root_commit_sha must be a 40-character hexadecimal Git commit')
            root = root.lower()
        return repo, root

    def _meta_set(self, source_id, key, value):
        # A local JSON mutation avoids overwriting aliases, refill progress or
        # mining hints written concurrently by another connection.
        self.execute('UPDATE data_source_registry SET repo_meta=JSON_SET('
                     'COALESCE(repo_meta,JSON_OBJECT()),%s,CAST(%s AS JSON)) WHERE source_id=%s',
                     ('$.' + key, json.dumps(value, ensure_ascii=False), source_id))
        if (key == 'source_identity' and isinstance(value, dict) and value.get('excluded')
                and value.get('exclusion_reason') == 'repository_identity_mismatch'):
            repo_origin.clear_identity_exclusions()
        if key == 'pr_inventory':
            self._refresh_source(source_id, refresh_priority=False)

    def set_repo_facts(self, source_id, *, stars=None, merged_prs=None, disk_kb=None):
        """Update known repository facts without touching objects or other metadata."""
        return self.set_repo_facts_batch([dict(source_id=source_id, stars=stars,
                                              merged_prs=merged_prs, disk_kb=disk_kb)])

    def set_repo_facts_batch(self, records):
        """Bounded bulk updates; return input count, including unchanged observations.

        Missing/None facts stay unknown. Counts retain the largest observation;
        stars and GitHub disk usage retain the latest known observation.
        """
        count, combined = 0, {}
        for record in records:
            count += 1
            source = record['source_id']
            if type(source) is not int or source < 1:
                raise ValueError('source_id must be a positive integer')
            facts = combined.setdefault(source, dict(source_id=source))
            for key in ('stars', 'merged_prs', 'disk_kb'):
                value = record.get(key)
                if value is not None and (type(value) is not int or not 0 <= value <= 9223372036854775807):
                    raise ValueError(f'{key} must be a nonnegative integer or None')
                if value is not None:
                    facts[key] = max(facts.get(key, 0), value) if key == 'merged_prs' else value
        groups = {}
        for source in sorted(combined):
            facts = combined[source]
            fields = tuple(key for key in ('stars', 'merged_prs', 'disk_kb') if key in facts)
            if fields:
                groups.setdefault(fields, []).append(facts)
        for fields, values in groups.items():
            columns = ",".join(key + " BIGINT PATH '$." + key + "'" for key in fields)
            setters = []
            for key in fields:
                expression = ('CAST(GREATEST(COALESCE(' + self._volume_sql('s.') + ',0),f.merged_prs) AS UNSIGNED)'
                              if key == 'merged_prs' else 'f.' + key)
                setters.extend(["'$." + key + "'", expression])
            sql = ("UPDATE JSON_TABLE(CAST(%s AS JSON),'$[*]' COLUMNS("
                   "source_id BIGINT PATH '$.source_id'," + columns + ")) f "
                   "JOIN data_source_registry s ON s.source_id=f.source_id SET s.repo_meta="
                   "JSON_SET(COALESCE(s.repo_meta,JSON_OBJECT())," + ','.join(setters) + ')')
            for offset in range(0, len(values), 1000):
                self.execute(sql, (json.dumps(values[offset:offset + 1000]),))
                if 'disk_kb' in fields:
                    self.restore_repo_cost(source_ids=[r['source_id'] for r in values[offset:offset + 1000]])
        if grouped():
            for source, record in combined.items():
                if 'merged_prs' in record:
                    self._refresh_source(source, refresh_priority=False)
        changed = [source for source, record in combined.items() if 'stars' in record or 'merged_prs' in record]
        for offset in range(0, len(changed), 1000):
            for row in self.query("SELECT source_id,JSON_EXTRACT(repo_meta,'$.source_identity.pinned_commit_sha') AS pin "
                    "FROM data_source_registry WHERE source_id IN %s AND origin_commit_sha IS NOT NULL",
                    (tuple(changed[offset:offset + 1000]),)):
                if row['pin'] or (grouped() and 'stars' in combined[row['source_id']]):
                    self.elect_source_origin(row['source_id'])
        return count

    def set_repo_volume(self, source_id, merged_prs):
        """Compatibility entry point; unknown is never interpreted as zero."""
        if type(merged_prs) is not int or merged_prs < 0:
            raise ValueError('merged_prs must be a nonnegative integer')
        return self.set_repo_facts(source_id, merged_prs=merged_prs)

    def set_repo_discovery_batch(self, records):
        """Save observed default commit/tree pairs without changing verified origin evidence."""
        combined = {}
        for record in records:
            source = record.get('source_id')
            repo_id = record.get('github_repo_id')
            commit, tree = record.get('commit_sha'), record.get('tree_sha')
            if (type(source) is not int or source < 1 or not isinstance(repo_id, str) or not repo_id
                    or any(not isinstance(oid, str) or len(oid) != 40
                           or any(c not in '0123456789abcdefABCDEF' for c in oid)
                           for oid in (commit, tree))):
                raise ValueError('Repository discovery requires source ID, GitHub ID and a commit/tree pair')
            combined[source] = dict(source_id=source, github_repo_id=repo_id,
                                    commit_sha=commit.lower(), tree_sha=tree.lower())
        values = list(combined.values())
        sql = ("UPDATE JSON_TABLE(CAST(%s AS JSON),'$[*]' COLUMNS("
               "source_id BIGINT PATH '$.source_id',github_repo_id VARCHAR(255) PATH '$.github_repo_id',"
               "commit_sha CHAR(40) PATH '$.commit_sha',tree_sha CHAR(40) PATH '$.tree_sha')) f "
               "JOIN data_source_registry s ON s.source_id=f.source_id AND BINARY s.github_repo_id=BINARY f.github_repo_id "
               "SET s.repo_meta=JSON_SET(COALESCE(s.repo_meta,JSON_OBJECT()),'$.discovery',"
               "JSON_OBJECT('commit_sha',f.commit_sha,'tree_sha',f.tree_sha))")
        for offset in range(0, len(values), 1000):
            self.execute(sql, (json.dumps(values[offset:offset + 1000]),))
        return len(values)

    def refresh_repo_priority(self, source_ids, *, feedback=None, force=False):
        # Share the candidate/source transaction when called by finalization;
        # package callbacks outside a transaction own only this short update.
        # Locking the source prevents a concurrent page assignment being lost.
        own_transaction = not bool(self.conn.server_status & 1)
        if own_transaction:
            self.conn.begin()
        try:
            self._refresh_repo_priority(source_ids, feedback=feedback, force=force)
            if own_transaction:
                self.conn.commit()
        except BaseException:
            if own_transaction:
                self.conn.rollback()
            raise

    def _refresh_repo_priority(self, source_ids, *, feedback=None, force=False):
        """Evaluate bounded native pages; unverified output cannot be zero yield."""
        for source in sorted(set(source_ids)):
            records = self.query('SELECT repo_meta FROM data_source_registry WHERE source_id=%s FOR UPDATE', (source,))
            if not records:
                continue
            meta = _note_object(records[0]['repo_meta'])
            previous = _note_object(meta.get('pr_schedule'))
            pages_seen = previous.get('pages', 0)
            config = schedule_settings()
            exhausted = _note_object(meta.get('pr_inventory')).get('exhausted') is True
            completed_pages = pages_seen
            if pages_seen:
                active = self.query("SELECT item_id FROM data_candidate FORCE INDEX (source_page) "
                    "WHERE source_id=%s AND schedule_page=%s AND status IN ('queued','working') LIMIT 1",
                    (source, pages_seen))
                if active:
                    if not force:
                        continue
                    completed_pages -= 1
            pages = []
            if completed_pages:
                rows = self.query(
                    'SELECT c.item_id,c.schedule_page,c.status,c.last_error,t.winner_item_id,'
                    't.dedup_state,t.content_status,b.status AS batch_status '
                    'FROM data_candidate c FORCE INDEX (source_page) '
                    'LEFT JOIN data_text t ON t.text_id=c.text_id '
                    'LEFT JOIN output_delivery_batch b ON b.batch_id=t.batch_id '
                    'WHERE c.source_id=%s AND c.schedule_page BETWEEN %s AND %s '
                    'ORDER BY c.schedule_page,c.item_id',
                    (source, max(1, completed_pages - config['rolling_pages'] + 1), completed_pages))
                page_groups = {}
                for row in rows:
                    page_groups.setdefault(row['schedule_page'], []).append(row)
                pages = [dict(page=number, active=sum(row['status'] in ('queued','working') for row in group),
                              processing=sum(row['status'] in ('passed', 'pending_dedup', 'queued_for_dedup', 'pending_review') for row in group),
                              **page_feedback(group, provisional=grouped())) for number, group in sorted(page_groups.items())]
                pages = [page for page in pages if not page['active']]
            due = (force or exhausted or completed_pages <= config['validation_pages']
                   or (completed_pages - config['validation_pages']) % config['reevaluate_pages'] == 0)
            result = evaluate_schedule(meta.get('stars'), pages, pages_seen=completed_pages,
                exhausted=exhausted and completed_pages == pages_seen,
                previous=previous, now=time.time(), config=config)
            # Option B: automatic low_yield sealing is disabled so normal
            # engineering repos scan to exhaustion. Convert 'paused' to 'later'
            # in grouped mode so low-yield repos deprioritize cleanly without
            # stalling for a 24-hour cooldown.
            if grouped() and result['state'] == 'paused':
                result.update(state='later', priority=4, continuous=False, retry_at=0)
            if not grouped() and not due and previous.get('state') != 'awaiting_package' and result['state'] != 'awaiting_package':
                for key in ('state', 'priority', 'continuous', 'retry_at', 'zero_probe_until'):
                    if key in previous:
                        result[key] = previous[key]
            result.update(pages=pages_seen, completed_pages=completed_pages,
                          evaluated_pages=completed_pages if due else previous.get('evaluated_pages', 0),
                          recent_pages=pages)
            # A turn is a complete native page, never a detail-download batch.
            # Deep output keeps a bounded block of rolling_pages continuous pages.
            # A genuine promotion clears the old turn once; repeated callbacks do not.
            entered_deep = result['state'] == 'deep' and previous.get('state') != 'deep'
            turn_page = previous.get('rotation_page', 0) or 0
            if entered_deep:
                turn_page = completed_pages
            rotate = bool(pages and completed_pages > turn_page and (
                not result['continuous'] or (result['state'] == 'deep' and
                    completed_pages - turn_page >= config['rolling_pages'])))
            result['rotation_page'] = completed_pages if rotate else turn_page
            # An identical callback must not extend a cooldown indefinitely.
            signature = [(p['page'], p['accepted'], p['rejected'], p['pending'], p['failed']) for p in pages]
            old_signature = [(p['page'], p['accepted'], p['rejected'], p['pending'], p['failed'])
                             for p in previous.get('recent_pages', [])]
            if (signature == old_signature and previous.get('pages') == pages_seen
                    and not grouped() and previous.get('state') in ('paused', 'later') and previous.get('rate') == 0
                    and result.get('state') in ('paused', 'later') and result.get('rate') == 0):
                result['retry_at'] = previous.get('retry_at', 0)
            self._meta_set(source, 'pr_schedule', result)
            self.execute('UPDATE data_source_registry SET pr_priority=%s' +
                         (',pr_rotation=0' if entered_deep else ',pr_rotation=pr_rotation+1' if rotate else '') +
                         ' WHERE source_id=%s',
                         (result['priority'], source))
            # Finalization can remove the last pipeline blocker while the cached
            # refill hint is NULL. Rebuild eligibility, then apply its cooldown.
            self._refresh_source(source, refresh_priority=False)
            if grouped() and (exhausted or (meta.get('pr_inventory') or {}).get('closed_reason')):
                self.fallback_origin(source, meta=meta)

    def _apply_pr_cooldown(self, source):
        self.execute("UPDATE data_source_registry SET pr_queue_at=IF(pr_queue_at IS NULL,NULL,"
            "GREATEST(pr_queue_at,FROM_UNIXTIME(pr_reprobe_at))),"
            "pr_refill_at=IF(pr_refill_at IS NULL,NULL," + self._refill_due_sql() + ') WHERE source_id=%s',
            (source,))

    def promote_batch_sources(self, batch_id):
        """Refresh only the repositories affected by newly verified package feedback."""
        try:
            rows = self.query("SELECT DISTINCT t.source_id FROM data_text t JOIN output_delivery_batch b "
                "ON b.batch_id=t.batch_id WHERE t.batch_id=%s AND t.kind='pr' "
                "AND b.status='internal_verified'", (batch_id,))
            self.refresh_repo_priority([row['source_id'] for row in rows], force=True)
            self._priority_feedback_error = None
            return True
        except pymysql.MySQLError as exc:
            self._priority_feedback_error = f'Batch {batch_id}: {type(exc).__name__}: {exc}'
            print('PR scheduling package feedback failed: ' + self._priority_feedback_error, file=sys.stderr)
            return False

    def set_source_identity(self, source_id, *, github_repo_id=None, root_commit_sha=None, source_identity=None):
        """Fill immutable repository identity after Git/GraphQL evidence is available."""
        if github_repo_id is not None:
            github_repo_id = str(github_repo_id)
            if not github_repo_id or len(github_repo_id) > 64:
                raise ValueError('github_repo_id must contain 1 to 64 characters')
        if root_commit_sha is not None:
            root_commit_sha = str(root_commit_sha).lower()
            if len(root_commit_sha) != 40 or any(c not in '0123456789abcdef' for c in root_commit_sha):
                raise ValueError('root_commit_sha must be a 40-character hexadecimal Git commit')
        try:
            with self.conn.cursor() as cur:
                cur.execute('UPDATE data_source_registry SET github_repo_id=COALESCE(github_repo_id,%s), '
                    'root_commit_sha=COALESCE(root_commit_sha,%s) WHERE source_id=%s '
                    'AND (%s IS NULL OR github_repo_id IS NULL OR BINARY github_repo_id=BINARY %s)',
                    (github_repo_id, root_commit_sha, source_id, github_repo_id, github_repo_id))
                unchanged = cur.rowcount == 0
        except pymysql.err.IntegrityError as exc:
            if exc.args[0] == 1062 and 'uq_channel_repo_id' in str(exc):
                raise RefillUnavailable('GitHub repository identity is already bound to another source') from exc
            raise
        if github_repo_id is not None and unchanged:
            current = self.query('SELECT github_repo_id FROM data_source_registry WHERE source_id=%s', (source_id,))
            if not current or current[0]['github_repo_id'] != github_repo_id:
                raise RefillUnavailable('Repository source is bound to a different GitHub identity')
        if source_identity is not None:
            evidence = dict(source_identity)
            for key in ('commit_sha', 'tree_sha', 'root_commit_sha'):
                value = evidence.get(key)
                if value is not None and (not isinstance(value, str) or len(value) != 40 or any(c not in '0123456789abcdef' for c in value)):
                    raise ValueError('Git source identity must contain full object IDs')
            # A concurrent mining election may have changed superseded_by. Merge only the
            # Git fields, never replace the whole source identity from a stale read.
            rows = self.query('SELECT repo_meta FROM data_source_registry WHERE source_id=%s', (source_id,))
            previous = _note_object(_note_object(rows[0]['repo_meta']).get('source_identity')) if rows else {}
            if previous.get('pinned_commit_sha') and previous['pinned_commit_sha'] != evidence.get('commit_sha'):
                raise ValueError('Git identity conflicts with the pinned repository candidate')
            if any(previous.get(key) != evidence.get(key) for key in ('commit_sha', 'tree_sha', 'root_commit_sha')):
                self.execute("UPDATE data_source_registry SET repo_meta=JSON_SET(COALESCE(repo_meta,JSON_OBJECT()),"
                    "'$.source_identity',JSON_SET(COALESCE(JSON_EXTRACT(repo_meta,'$.source_identity'),JSON_OBJECT()),"
                    "'$.commit_sha',%s,'$.tree_sha',%s,'$.root_commit_sha',%s)) WHERE source_id=%s",
                    (evidence.get('commit_sha'), evidence.get('tree_sha'), evidence.get('root_commit_sha'), source_id))
                if grouped() or previous.get('pinned_commit_sha'):
                    self.elect_source_origin(source_id)

    def lock_source_origin(self, source_id):
        """Lock the exact Git group in source order before touching candidate or text rows."""
        sources = repo_origin.related_sources(self, [source_id])
        return self.query('SELECT source_id,repo_meta,repo_star_sort,repo_pr_band,origin_commit_sha '
                          'FROM data_source_registry WHERE source_id IN %s ORDER BY source_id FOR UPDATE',
                          (sources,))

    def elect_source_origin(self, source_id):
        """Resolve a native Git match without publishing intermediate PR eligibility."""
        own_transaction = not bool(self.conn.server_status & 1)
        if own_transaction:
            self.conn.begin()
        try:
            matches = self.lock_source_origin(source_id)
            winner = repo_origin.elect(self, matches, source_id)
            if own_transaction:
                self.conn.commit()
            return winner
        except BaseException:
            if own_transaction:
                self.conn.rollback()
            raise

    def fallback_origin(self, source_id, *, meta=None, repo=False):
        """Try the next fixed candidate only on a terminal Repo or closed empty PR inventory."""
        if meta is None:
            found = self.query("SELECT repo_meta FROM data_source_registry WHERE source_id=%s "
                               "AND JSON_EXTRACT(repo_meta,'$.source_identity.pinned_commit_sha') IS NOT NULL",
                               (source_id,))
            if not found:
                return
            meta = _note_object(found[0]['repo_meta'])
        identity = meta.get('source_identity') or {}
        if (identity.get('pinned_commit_sha') and not identity.get('superseded_by') and
                (repo or repo_origin.closed_without_pr(self, source_id, meta))):
            self.elect_source_origin(source_id)

    def _alias_add(self, source_id, project):
        self.execute("UPDATE data_source_registry SET repo_meta=JSON_SET("
                     "COALESCE(repo_meta,JSON_OBJECT()),'$.aliases',JSON_ARRAY_APPEND("
                     "COALESCE(JSON_EXTRACT(repo_meta,'$.aliases'),JSON_ARRAY()),'$',%s)) "
                     "WHERE source_id=%s AND NOT JSON_CONTAINS(COALESCE("
                     "JSON_EXTRACT(repo_meta,'$.aliases'),JSON_ARRAY()),JSON_QUOTE(%s))",
                     (project, source_id, project))

    def _shard_for(self, channel, project, shard_ids):
        if len(shard_ids) == 1:
            return shard_ids[0]
        digest = sha256(f'{channel}\0{project.lower()}'.encode('utf-8')).digest()
        return shard_ids[int.from_bytes(digest[:4], 'big') % len(shard_ids)]

    def _resolve_sources(self, rows, shard_ids):
        """Resolve source ids for one page, keeping one id for renamed repositories."""
        keys = sorted({(row['channel'], row['project']) for row in rows})
        identities = {}
        for row in rows:
            repo, root = self._repo_identity(row)
            old = identities.setdefault((row['channel'], row['project']), [repo, root])
            if repo is not None and old[0] not in (None, repo):
                raise RefillUnavailable('Repository page contains conflicting GitHub identities')
            if old[0] is None and repo is not None:
                old[0] = repo
            if old[1] is None and root is not None:
                old[1] = root
        encounters = []
        for row in rows:
            if row['channel'] == 'GitHub':
                repo = identities[row['channel'], row['project']][0]
                repo = repo or _note_object(_note_object(row.get('_repo_inventory')).get('repository')).get('id')
                encounters.append(('id', str(repo)) if repo else ('name', row['project'].lower()))
        if encounters:
            exclusions = repo_origin.identity_exclusions(self, encounters)
            if any(key in exclusions for key in encounters):
                raise RefillUnavailable('source_excluded: repository identity conflict is explicitly excluded')
        result = {}
        for channel, project in keys:
            repo, root = identities[(channel, project)]
            existing = self.query(
                'SELECT source_id,github_repo_id FROM data_source_registry WHERE channel=%s AND project=%s', (channel, project))
            if existing:
                if repo is not None and existing[0].get('github_repo_id') not in (None, repo):
                    raise RefillUnavailable('Repository name is already bound to a different GitHub identity')
                source_id = existing[0]['source_id']
                result[(channel, project)] = source_id
                if root is not None or (repo is not None and existing[0]['github_repo_id'] is None):
                    self.set_source_identity(source_id, github_repo_id=repo, root_commit_sha=root)
                continue
            alias = None
            if repo is not None:
                rows_alias = self.query(
                    'SELECT source_id,github_repo_id FROM data_source_registry WHERE channel=%s AND github_repo_id=%s',
                    (channel, repo))
                if rows_alias:
                    if rows_alias[0]['github_repo_id'] != repo:
                        raise RefillUnavailable('GitHub repository ID collides with a different source identity')
                    alias = rows_alias[0]['source_id']
            if alias is not None:
                result[(channel, project)] = alias
                self._alias_add(alias, project)
                if root is not None:
                    self.execute('UPDATE data_source_registry SET root_commit_sha=COALESCE(root_commit_sha,%s) '
                                 'WHERE source_id=%s', (root, alias))
                continue
            shard = self._shard_for(channel, project, shard_ids)
            try:
                source_id = self.execute(
                    'INSERT INTO data_source_registry(channel,project,github_repo_id,root_commit_sha,shard_id,'
                    "queue_state,queue_ready_at) VALUES(%s,%s,%s,%s,%s,'idle',NULL)",
                    (channel, project, repo, root, shard))
            except pymysql.err.IntegrityError as exc:
                if exc.args[0] != 1062:
                    raise
                existing = self.query(
                    'SELECT source_id,github_repo_id FROM data_source_registry WHERE channel=%s AND project=%s',
                    (channel, project))
                if existing and repo is not None and existing[0]['github_repo_id'] not in (None, repo):
                    raise RefillUnavailable('Repository name is already bound to a different GitHub identity') from exc
                if not existing and repo is not None:
                    existing = self.query(
                        'SELECT source_id,github_repo_id FROM data_source_registry WHERE channel=%s AND github_repo_id=%s',
                        (channel, repo))
                    if existing:
                        if existing[0]['github_repo_id'] != repo:
                            raise RefillUnavailable('GitHub repository ID collides with a different source identity') from exc
                        self._alias_add(existing[0]['source_id'], project)
                if not existing:
                    raise
                source_id = existing[0]['source_id']
                if root is not None or (repo is not None and existing[0]['github_repo_id'] is None):
                    self.set_source_identity(source_id, github_repo_id=repo, root_commit_sha=root)
            result[(channel, project)] = source_id
        return result

    def register(self, row, shard_ids=(1,)):
        return self.register_group([row], shard_ids=shard_ids)[0]

    def register_group(self, rows, shard_ids=(1,)):
        """Publish a page under its source locks. A replay always keeps the first registration."""
        rows = list(rows)
        if shard_ids is None:
            shard_ids = (1,)
        if isinstance(shard_ids, int):
            shard_ids = (shard_ids,)
        shard_ids = tuple(int(x) for x in shard_ids)
        if not shard_ids or any(x < 1 or x > 65535 for x in shard_ids):
            raise ValueError('shard_ids must be a nonempty list of positive SMALLINT values')
        entries = []
        for row in rows:
            if not (self.simulation and row.get('channel') == 'Test'):
                row = normalize(row)
            identity = tuple(row[k].encode('utf-8') for k in ('channel', 'project', 'kind', 'native_key'))
            if any(not v or len(v) > cap for v, cap in zip(identity, (64, 512, 64, 2048))):
                raise ValueError('Empty or too-long business key; never truncate native paths')
            entries.append((identity, row))
        if not entries:
            return []
        repos = any(row['channel'] == 'GitHub' and row['kind'] == 'repo' for _, row in entries)
        with repo_origin.mining_lookup(self) if repos else nullcontext() as lookup:
            return self._register_entries(entries, shard_ids, lookup)

    def _register_entries(self, entries, shard_ids, lookup):
        normalized_rows = [row for _, row in entries]
        self.conn.begin()
        try:
            if lookup is not None:
                repo_origin.lock_existing(self, lookup, normalized_rows)
            source_ids = self._resolve_sources(normalized_rows, shard_ids)
            all_sources = sorted(set(source_ids.values()))
            locked_sources = self.query('SELECT source_id,project,repo_meta FROM data_source_registry WHERE source_id IN %s '
                                        'ORDER BY source_id FOR UPDATE', (all_sources,))
            source_projects = {row['source_id']: row['project'] for row in locked_sources}
            if any(explicitly_excluded(_note_object(row.get('repo_meta'))) for row in locked_sources):
                raise RefillUnavailable('source_excluded: repository is explicitly excluded from collection')
            blocked = {r['source_id'] for r in locked_sources if source_excluded(_note_object(r['repo_meta']))}
            if blocked and any(row['kind'] != 'repo' and source_ids[row['channel'], row['project']] in blocked
                               for row in normalized_rows):
                raise RefillUnavailable('same_origin_superseded: source cannot receive PR candidates')
            ordered, unique = [], {}
            for identity, row in entries:
                key = (source_ids[row['channel'], row['project']], row['kind'].encode(),
                       sha256(row['native_key'].encode()).digest())
                if unique.setdefault(key, row)['native_key'] != row['native_key']:
                    raise ValueError('Source digest conflicts with original key')
                ordered.append(key)
            keys, ids, inserted_sources = list(unique), {}, set()
            for offset in range(0, len(keys), 250):
                group = keys[offset:offset + 250]
                for row in self.query(
                        'SELECT source_id,kind,native_key_sha256,native_key,item_id FROM data_candidate '
                        'WHERE (source_id,kind,native_key_sha256) IN %s', (group,)):
                    key = row['source_id'], row['kind'].encode(), row['native_key_sha256']
                    if row['native_key'] != unique[key]['native_key']:
                        raise ValueError('Source digest conflicts with original key')
                    ids[key] = row['item_id']
                missing = [key for key in group if key not in ids]
                if not missing:
                    continue
                values = []
                for source, kind, digest in missing:
                    inserted_sources.add(source)
                    row = unique[source, kind, digest]
                    note = None
                    if kind == b'repo' and row.get('_repo_inventory'):
                        note = json.dumps({'inventory': row['_repo_inventory']})
                    elif kind == b'pr':
                        evidence = {k: row['_' + k] for k in ('repository_id', 'pull_counts', 'pull_signals', 'base_sha', 'head_sha', 'merged_at')
                                    if row.get('_' + k)}
                        if source_projects[source] != row['project']:
                            evidence['canonical_project'] = row['project']
                        if evidence:
                            note = json.dumps(evidence)
                    rejection = _inventory_rejection(row, allow_cutoff=True)
                    rejected = kind == b'pr' and bool(rejection)
                    if rejected:
                        evidence = _note_object(note)
                        evidence['inventory_rejection'] = rejection
                        note = json.dumps(evidence)
                    values.append((source, kind, row['native_key'].encode(), row['url'], row.get('rights_url'),
                                   row.get('domain'), row.get('primary_language'), row.get('type'),
                                   row.get('expected_bytes'), digest, note,
                                   'rejected' if rejected else 'queued',
                                   rejection['reason_code'] if rejected else None,
                                   str(rejection.get('reason') or rejection['reason_code'])[:512] if rejected else None))
                self.executemany(
                    'INSERT IGNORE INTO data_candidate(source_id,kind,native_key,url,rights_url,domain,'
                    'primary_language,type,expected_bytes,native_key_sha256,boundary_note,status,reason_code,reason) '
                    'VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)',
                    values)
                for row in self.query(
                        'SELECT source_id,kind,native_key_sha256,native_key,item_id FROM data_candidate '
                        'WHERE (source_id,kind,native_key_sha256) IN %s', (group,)):
                    key = row['source_id'], row['kind'].encode(), row['native_key_sha256']
                    if row['native_key'] != unique[key]['native_key']:
                        raise ValueError('Source digest conflicts with original key')
                    ids[key] = row['item_id']
            if lookup is not None:
                mining = {source_ids[row['channel'], row['project']]: row['_mining_facts']
                          for row in normalized_rows if row['kind'] == 'repo' and '_mining_facts' in row}
                if mining:
                    self.set_repo_facts_batch([dict(facts, source_id=source) for source, facts in mining.items()])
                repos = {source_ids[row['channel'], row['project']] for row in normalized_rows
                         if row['channel'] == 'GitHub' and row['kind'] == 'repo'}
                repo_origin.register_pins(self, lookup, repos)
            for source in sorted(inserted_sources):
                self._refresh_source(source, refresh_priority=False)
            result = [ids[key] for key in ordered]
            for row in normalized_rows:
                if row.get('_fork_unverified'):
                    self._meta_set(source_ids[row['channel'], row['project']], 'fork_unverified', True)
            self.conn.commit()
            return result
        except BaseException:
            self.conn.rollback()
            raise

    def repo_label(self, source_id):
        rows = self.query('SELECT item_id,domain FROM data_candidate '
                          'WHERE source_id=%s AND kind=%s AND native_key_sha256=%s AND native_key=%s',
                          (source_id, b'repo', sha256(b'repo').digest(), b'repo'))
        return rows[0] if rows else None

    def lookup(self, row):
        if not (self.simulation and row.get('channel') == 'Test'):
            row = normalize(row)
        digest = sha256(row['native_key'].encode()).digest()
        repo, _ = self._repo_identity(row)
        result = self.query(
            'SELECT item_id,native_key,s.github_repo_id FROM data_candidate c JOIN data_source_registry s USING (source_id) '
            'WHERE s.channel=%s AND s.project=%s AND c.kind=%s AND c.native_key_sha256=%s',
            (row['channel'], row['project'], row['kind'], digest))
        if not result:
            # A renamed repository is reachable through its immutable platform id.
            if repo is not None:
                result = self.query(
                    'SELECT item_id,native_key,s.github_repo_id FROM data_candidate c JOIN data_source_registry s USING (source_id) '
                    'WHERE s.channel=%s AND s.github_repo_id=%s AND c.kind=%s AND c.native_key_sha256=%s',
                    (row['channel'], str(repo), row['kind'], digest))
            if not result and repo is None and row['channel'] == 'GitHub':
                # The name may be an unregistered repository or a historical
                # alias. Both require a verified immutable ID before binding;
                # do not scan all wide source metadata looking for aliases.
                known = self.query('SELECT source_id FROM data_source_registry '
                                   'WHERE channel=%s AND project=%s', (row['channel'], row['project']))
                if not known:
                    raise RefillUnavailable('Repository alias or unregistered name requires a verified GitHub repository identity')
        if result and repo is not None and result[0]['github_repo_id'] != repo:
            raise RefillUnavailable('Registered candidate belongs to a different GitHub repository identity')
        if result and result[0]['native_key'] != row['native_key']:
            raise ValueError('Source digest conflicts with original path')
        if not result:
            raise ValueError(f'Object not registered: {row["native_key"]}')
        return result[0]['item_id']

    def items(self, ids=None):
        if ids is not None:
            ids = sorted(set(ids))
            if not ids:
                return []
        chunks = [None] if ids is None else [ids[offset:offset + 1000] for offset in range(0, len(ids), 1000)]
        rows = []
        for chunk in chunks:
            where = '' if chunk is None else ' WHERE c.item_id IN %s'
            rows.extend(self.query(
                'SELECT c.*,s.channel,s.project,s.github_repo_id AS _registry_github_repo_id,'
                't.text_location,t.text_bytes,t.line_breaks,t.token_count,'
                't.text_sha256,t.dedup_state,t.content_status,t.proof_location,t.proof_sha256,'
                't.batch_id,t.part_no,t.line_no,t.winner_item_id,t.sig_blob AS text_sig_blob '
                'FROM data_candidate c JOIN data_source_registry s USING(source_id) '
                'LEFT JOIN data_text t ON t.text_id=c.text_id' + where, () if chunk is None else (tuple(chunk),)))
        rows.sort(key=lambda r: r['item_id'])
        for row in rows:
            if row.get('channel') == 'GitHub' and row.get('kind') == 'pr':
                project = _note_object(row.get('boundary_note')).get('canonical_project')
                if project:
                    # The native URL keeps the verified name at registration,
                    # while the registry retains its stable historical name.
                    row.update(normalize(dict(row, project=project)))
            if row['text_id'] is None and row.get('processing_note'):
                row.update(json.loads(row['processing_note']).get('screened_out', {}))
        return rows

    # ------------------------------------------------------------------ queue + ownership

    @staticmethod
    def _iso_dt(value):
        if not isinstance(value, str) or not value:
            return None
        try:
            return datetime.fromisoformat(value.replace('Z', '+00:00'))
        except ValueError:
            return None

    @staticmethod
    def _empty_dir_state():
        return dict(cursor=None, exhausted=False, recent_cursors=[], pages=0,
                    first_created_at=None, first_number=None,
                    last_created_at=None, last_number=None,
                    min_created_at=None, max_created_at=None,
                    failures=0, retry_at=0)

    @classmethod
    def _normalize_dual_progress(cls, progress):
        """Normalize pr_inventory JSON into dual-cursor desc/asc sub-dicts with zero DDL."""
        progress = dict(progress or {})
        raw_desc = progress.get('desc')
        raw_asc = progress.get('asc')
        desc = cls._empty_dir_state()
        asc = cls._empty_dir_state()
        if isinstance(raw_desc, dict):
            desc.update(raw_desc)
            if not isinstance(desc.get('recent_cursors'), list):
                desc['recent_cursors'] = []
        else:
            # Seamless migration of legacy single-cursor DESC rows.
            # Legacy non-DESC rows (e.g. old ASC) are NOT migrated into desc so
            # we never corrupt a saved legacy field.
            if progress.get('direction') in (None, 'DESC'):
                desc.update(
                    cursor=progress.get('cursor'),
                    exhausted=bool(progress.get('exhausted') is True),
                    recent_cursors=list(progress.get('recent_cursors') or []),
                    failures=progress.get('failures', 0) if type(progress.get('failures', 0)) is int else 0,
                    retry_at=progress.get('retry_at', 0) if type(progress.get('retry_at', 0)) in (int, float) else 0,
                )
        if isinstance(raw_asc, dict):
            asc.update(raw_asc)
            if not isinstance(asc.get('recent_cursors'), list):
                asc['recent_cursors'] = []
        progress['desc'] = desc
        progress['asc'] = asc
        return progress

    @classmethod
    def _dual_inventory_exhausted(cls, progress):
        """Strict meet-in-the-middle proof: zero missed PRs even with same-second ties."""
        if progress.get('exhausted') is True:
            return True
        desc = _note_object(progress.get('desc'))
        asc = _note_object(progress.get('asc'))
        desc_done = desc.get('exhausted') is True
        asc_done = asc.get('exhausted') is True
        asc_pages = asc.get('pages', 0) if type(asc.get('pages', 0)) is int else 0
        desc_pages = desc.get('pages', 0) if type(desc.get('pages', 0)) is int else 0
        # Both DESC and ASC start from cursor=None (their true ends), so either
        # direction reaching hasNextPage=False (or ASC crossing merged_before)
        # proves 100% inventory coverage on its own.
        if desc_done or asc_done:
            return True
        if desc_pages >= 1 and asc_pages >= 1:
            asc_last = cls._iso_dt(asc.get('last_created_at'))
            desc_last = cls._iso_dt(desc.get('last_created_at'))
            # Closed intervals [T_min, asc_last] and [desc_last, T_max] overlap
            # with a non-empty interior iff asc_last > desc_last strictly.
            if asc_last is not None and desc_last is not None and asc_last > desc_last:
                return True
        return False

    def _refill_lock_name(self, source_id, direction=None):
        base = f'dc:pr:{self.database[:32]}:{source_id}'
        if direction in (None, 'DESC'):
            return base
        return f'{base}:{direction.lower()}'

    def _refill_lock_busy(self, source_id):
        for direction in ('DESC', 'ASC'):
            if self.query('SELECT IS_USED_LOCK(%s) AS owner',
                          (self._refill_lock_name(source_id, direction),))[0]['owner'] is not None:
                return True
        return False

    def _require_refill_owner(self, source_id, worker, direction=None):
        if direction is None:
            direction = getattr(self, '_refill_directions', {}).get(source_id, 'DESC')
        name = self._refill_lock_name(source_id, direction)
        rows = self.query('SELECT IS_USED_LOCK(%s)=CONNECTION_ID() AS owned,repo_meta '
                          'FROM data_source_registry WHERE source_id=%s', (name, source_id))
        if rows and source_excluded(_note_object(rows[0].get('repo_meta'))):
            raise SourceUnavailable(_note_object(rows[0].get('repo_meta')))
        if not rows or rows[0]['owned'] != 1 or getattr(self, '_refill_owners', {}).get(source_id) != worker:
            raise TaskOwnershipError('PR inventory is no longer owned by this collector')

    def _release_refill_lock(self, source_id, direction=None):
        if direction is None:
            direction = getattr(self, '_refill_directions', {}).pop(source_id, 'DESC')
        try:
            self.query('SELECT RELEASE_LOCK(%s)', (self._refill_lock_name(source_id, direction),))
        except Exception as exc:
            self._refill_cleanup_error = str(exc)

    @staticmethod
    def _refill_progress_state(meta):
        progress = dict(_note_object(_note_object(meta).get('pr_inventory')))
        if progress.get('direction') != 'DESC' and progress.get('exhausted') is not True:
            progress.update(cursor=None, recent_cursors=[])
        return progress

    @staticmethod
    def _prefetch_needed(pr_queued, threshold):
        return pr_queued < threshold if threshold > 0 else pr_queued == 0

    def _pr_queued_count(self, source_id, merged_before_val=None):
        if grouped() and merged_before_val is not None:
            row = self.query(
                "SELECT COUNT(*) AS n FROM data_candidate FORCE INDEX (source_queue) "
                "WHERE source_id=%s AND kind='pr' AND status='queued' "
                "AND JSON_UNQUOTE(JSON_EXTRACT(boundary_note,'$.inventory_merged_before'))=%s",
                (source_id, merged_before_val))[0]
        else:
            row = self.query(
                "SELECT COUNT(*) AS n FROM data_candidate FORCE INDEX (source_queue) "
                "WHERE source_id=%s AND kind='pr' AND status='queued'",
                (source_id,))[0]
        return int(row['n'] or 0)

    def close_repo_inventory(self, source_id, reason='manual_close'):
        """Explicitly close a repository's PR inventory (manual ops action)."""
        if not isinstance(reason, str) or not reason.strip():
            raise ValueError('Closing a repository inventory requires a nonempty reason')
        reason = reason.strip()[:64]
        self.conn.begin()
        try:
            rows = self.query('SELECT repo_meta FROM data_source_registry WHERE source_id=%s FOR UPDATE',
                              (source_id,))
            if not rows:
                raise ValueError(f'Source not found: {source_id}')
            meta = _note_object(rows[0].get('repo_meta'))
            inventory = dict(_note_object(meta.get('pr_inventory')))
            if inventory.get('sealed'):
                raise ValueError('Repository inventory is already sealed into a delivery batch')
            inventory.update(closed_reason=reason, closed_at=time.time())
            meta['pr_inventory'] = inventory
            self._meta_set(source_id, 'pr_inventory', inventory)
            self._refresh_source(source_id, refresh_priority=False)
            if grouped():
                self.fallback_origin(source_id, meta=meta)
            self.conn.commit()
            return dict(source_id=source_id, closed_reason=reason, closed_at=inventory['closed_at'])
        except BaseException:
            self.conn.rollback()
            raise

    def _group_repo_selected(self, source_id):
        return bool(self.query("SELECT c.item_id FROM data_candidate c JOIN data_text t ON t.text_id=c.text_id "
            "WHERE c.source_id=%s AND c.kind='repo' AND c.status='selected' "
            "AND t.content_status='selected' AND t.dedup_state='checked' "
            "AND t.winner_item_id=c.item_id LIMIT 1", (source_id,)))

    def repo_group_state(self, source_id, *, batch_id=None, lock=False):
        """Read completion from saved inventory and every native candidate, never a page hint."""
        suffix = ' FOR UPDATE' if lock else ''
        sources = self.query('SELECT repo_meta FROM data_source_registry WHERE source_id=%s' + suffix,
                             (source_id,))
        result = dict(source_id=source_id, ready=False, item_ids=[], reason='source_missing')
        if not sources:
            return result
        meta = _note_object(sources[0]['repo_meta'])
        progress = _note_object(meta.get('pr_inventory'))
        result.update(merged_before=progress.get('merged_before'), exhausted=progress.get('exhausted') is True)
        if explicitly_excluded(meta):
            result['reason'] = 'source_excluded'
            return result
        if source_excluded(meta):
            result['reason'] = 'same_origin_superseded'
            return result
        if lock:
            # Own sources, then candidates in native ID order, then texts in
            # text ID order. Sort only narrow keys, never JSON/TEXT payloads.
            candidates = self.query('SELECT item_id,text_id FROM data_candidate FORCE INDEX (by_source_item) '
                                    'WHERE source_id=%s ORDER BY item_id FOR UPDATE', (source_id,))
            text_ids = sorted({row['text_id'] for row in candidates if row['text_id'] is not None})
            for offset in range(0, len(text_ids), 1000):
                self.query('SELECT text_id FROM data_text FORCE INDEX (PRIMARY) '
                           'WHERE text_id IN %s ORDER BY text_id FOR UPDATE',
                           (tuple(text_ids[offset:offset + 1000]),))
        cutoff_value = "JSON_UNQUOTE(JSON_EXTRACT(c.boundary_note,'$.inventory_merged_before'))"
        # A long or non-string value must not turn into a matching valid cutoff
        # merely because CHAR(64) truncates it. Keep the sort payload bounded.
        cutoff_sql = ("CASE WHEN JSON_TYPE(JSON_EXTRACT(c.boundary_note,'$.inventory_merged_before'))='STRING' "
                      f"AND CHAR_LENGTH({cutoff_value})<=64 THEN CAST({cutoff_value} AS CHAR(64)) END")
        rows = self.query('SELECT c.item_id,c.kind,c.status,c.reason_code,' + cutoff_sql + ' AS inventory_merged_before,'
            't.content_status,t.dedup_state,t.winner_item_id,t.batch_id,t.text_id,'
            't.source_id AS text_source_id,t.kind AS text_kind FROM data_candidate c '
            'LEFT JOIN data_text t ON t.text_id=c.text_id WHERE c.source_id=%s', (source_id,))
        rows.sort(key=lambda row: row['item_id'])
        selected = [row for row in rows if row['status'] == 'selected' and row['content_status'] == 'selected'
                    and row['dedup_state'] == 'checked' and row['winner_item_id'] == row['item_id']
                    and row['text_source_id'] == source_id and row['text_kind'] == row['kind']]
        repos = [row for row in selected if row['kind'] == 'repo']
        prs = [row for row in selected if row['kind'] == 'pr' and
               row.get('inventory_merged_before') == progress.get('merged_before')]
        working = [row['item_id'] for row in rows if row['status'] == 'working']
        pending = [row['item_id'] for row in rows if row['kind'] == 'pr' and
                   row['status'] in ('queued', 'passed', 'pending_dedup', 'queued_for_dedup', 'pending_review')]
        failed = [row['item_id'] for row in rows if row['status'] in ('failed', 'interrupted', 'error')]
        review = [row['item_id'] for row in rows if row['status'] == 'needs_review']
        uncovered = [row['item_id'] for row in rows if row['kind'] == 'pr' and
                     row.get('inventory_merged_before') != progress.get('merged_before')]
        processing = [row['item_id'] for row in rows if row['kind'] == 'pr' and
                      row['status'] in ('queued', 'passed', 'pending_dedup', 'queued_for_dedup', 'pending_review') and
                      row.get('inventory_merged_before') == progress.get('merged_before')]
        result.update(item_ids=[row['item_id'] for row in repos + prs], pending_ids=pending,
                      working_ids=working, processing_ids=processing, failed_ids=failed, review_ids=review, uncovered_ids=uncovered,
                      repo_count=len(repos), pr_count=len(prs),
                      closed_reason=progress.get('closed_reason'), sealed=progress.get('sealed'),
                      coverage_complete=progress.get('coverage_complete'))
        selected = repos + prs
        if len(repos) != 1:
            result['reason'] = 'repo_not_selected'
        elif not progress.get('merged_before') or not (progress.get('exhausted') is True or progress.get('closed_reason')):
            result['reason'] = 'inventory_incomplete'
        elif processing:
            result['reason'] = 'processing_candidates'
        elif working or self._refill_lock_busy(source_id):
            result['reason'] = 'working_candidates'
        elif progress.get('sealed') and progress['sealed'] != batch_id:
            result['reason'] = 'group_already_assigned'
        elif not prs:
            result['reason'] = 'no_qualified_pr'
        elif len({row['text_id'] for row in selected}) != len(selected):
            result['reason'] = 'shared_text_identity'
        elif any(row['batch_id'] is not None and row['batch_id'] != batch_id for row in selected):
            result['reason'] = 'group_already_assigned'
        else:
            result.update(ready=True, reason='complete')
        return result

    @staticmethod
    def _asc_refill_allowed(row, progress):
        # Unknown counts (-1) and small repositories should normally finish in one request.
        pages = progress['desc'].get('pages')
        return (grouped() and bidirectional_pr()
                and (row['repo_pr_sort'] > 100 or (type(pages) is int and pages > 0)))

    def claim_refill_source(self, source_id, worker, direction=None):
        """Own one direction (DESC/ASC) of a repository inventory across I/O without InnoDB locks."""
        if direction is not None and direction not in ('DESC', 'ASC'):
            raise ValueError('PR refill direction must be DESC or ASC')
        scope = self.__dict__.get('_collection_source_ids')
        if scope is not None and source_id not in scope:
            return None
        if source_id in getattr(self, '_refill_owners', {}):
            return None
        now = time.time()
        threshold = schedule_settings()['prefetch_threshold']
        # Quick non-locking hint to pick direction order before taking an advisory lock.
        hint_rows = self.query('SELECT channel,repo_meta,pr_reprobe_at,repo_pr_sort FROM data_source_registry '
                               'WHERE source_id=%s AND shard_id=%s', (source_id, self.shard_id))
        if not hint_rows or hint_rows[0]['channel'] != 'GitHub':
            return None
        hint_meta = _note_object(hint_rows[0].get('repo_meta'))
        if source_excluded(hint_meta):
            return None
        if hint_rows[0]['pr_reprobe_at'] > now:
            return None
        hint_progress = self._normalize_dual_progress(_note_object(hint_meta.get('pr_inventory')))
        if (hint_progress.get('exhausted') is True or hint_progress.get('closed_reason')
                or hint_progress.get('sealed')):
            return None
        if hint_progress.get('retry_at', 0) > now:
            return None
        candidates = []
        for side in ('DESC', 'ASC'):
            if direction and side != direction:
                continue
            if side == 'ASC' and not self._asc_refill_allowed(hint_rows[0], hint_progress):
                continue
            state = hint_progress[side.lower()]
            if not state.get('exhausted') and state.get('retry_at', 0) <= now:
                pages = state.get('pages')
                candidates.append((pages if type(pages) is int else 0, side))
        # Stable sort keeps DESC first on ties. The other worker can immediately try ASC.
        candidates.sort(key=lambda entry: entry[0])
        if not candidates:
            return None
        chosen = None
        for _, cand in candidates:
            if self.query('SELECT GET_LOCK(%s,0) AS acquired',
                          (self._refill_lock_name(source_id, cand),))[0]['acquired'] == 1:
                chosen = cand
                break
        if chosen is None:
            return None
        acquired = False
        try:
            self.conn.begin()
            rows = self.query('SELECT source_id,channel,project,github_repo_id,repo_meta,pr_reprobe_at,repo_pr_sort '
                              'FROM data_source_registry WHERE source_id=%s AND shard_id=%s '
                              'FOR UPDATE', (source_id, self.shard_id))
            state = None
            if (rows and rows[0]['channel'] == 'GitHub' and
                    not source_excluded(_note_object(rows[0].get('repo_meta'))) and
                    (not grouped() or self._group_repo_selected(source_id))):
                row = rows[0]
                raw_inv = self._refill_progress_state(row.get('repo_meta'))
                progress = self._normalize_dual_progress(raw_inv)
                if grouped() and progress.get('merged_before') and progress['merged_before'] != merged_before():
                    raise ValueError('DATACOLLECT_MERGED_BEFORE differs from the saved repository cutoff')
                if grouped() and not progress.get('merged_before'):
                    progress.update(merged_before=merged_before(), cursor=None, exhausted=False,
                                    recent_cursors=[], listed_count=0, coverage_complete=False,
                                    desc=self._empty_dir_state(), asc=self._empty_dir_state())
                    self._meta_set(source_id, 'pr_inventory', progress)
                dir_key = chosen.lower()
                dir_state = progress[dir_key]
                now_locked = time.time()
                pr_queued = self._pr_queued_count(
                    source_id, progress.get('merged_before') if grouped() else None)
                if (not self._dual_inventory_exhausted(progress)
                        and (chosen != 'ASC' or self._asc_refill_allowed(row, progress))
                        and progress.get('exhausted') is not True
                        and not progress.get('closed_reason')
                        and not progress.get('sealed')
                        and not dir_state.get('exhausted')
                        and progress.get('retry_at', 0) <= now_locked
                        and dir_state.get('retry_at', 0) <= now_locked
                        and row['pr_reprobe_at'] <= now_locked
                        and self._prefetch_needed(pr_queued, threshold)):
                    state = dict(source_id=source_id, channel=row['channel'], project=row['project'],
                                 github_repo_id=row.get('github_repo_id'),
                                 cursor=dir_state.get('cursor'),
                                 recent_cursors=list(dir_state.get('recent_cursors') or []),
                                 exhausted=False,
                                 direction=chosen,
                                 failures=dir_state.get('failures', 0),
                                 **({'merged_before': progress['merged_before']} if progress.get('merged_before') else {}))
            self.conn.commit()
            if state is not None:
                self._refill_owners = getattr(self, '_refill_owners', {})
                self._refill_directions = getattr(self, '_refill_directions', {})
                self._refill_owners[source_id] = worker
                self._refill_directions[source_id] = chosen
                acquired = True
            return state
        except BaseException:
            try:
                self.conn.rollback()
            except Exception as exc:
                self._refill_cleanup_error = str(exc)
            raise
        finally:
            if not acquired:
                self._release_refill_lock(source_id, chosen)
                getattr(self, '_refill_owners', {}).pop(source_id, None)
                getattr(self, '_refill_directions', {}).pop(source_id, None)

    def _assign_schedule_page(self, source_id, item_ids):
        """Assign distinct native candidates once, inside the owning source transaction."""
        if not item_ids:
            return None
        pending = self.query('SELECT item_id FROM data_candidate WHERE source_id=%s '
                             'AND item_id IN %s AND schedule_page IS NULL ORDER BY item_id',
                             (source_id, tuple(set(item_ids))))
        if not pending:
            return None
        if len(pending) > 100:
            raise ValueError('A scheduling page contains at most 100 distinct PRs')
        meta = _note_object(self.query('SELECT repo_meta FROM data_source_registry WHERE source_id=%s',
                                       (source_id,))[0]['repo_meta'])
        schedule = dict(_note_object(meta.get('pr_schedule')))
        number = schedule.get('pages', 0) + 1
        self.execute('UPDATE data_candidate SET schedule_page=%s WHERE source_id=%s '
                     'AND item_id IN %s AND schedule_page IS NULL',
                     (number, source_id, tuple(row['item_id'] for row in pending)))
        schedule.update(pages=number, last_page_size=len(pending))
        if number <= schedule_settings()['validation_pages']:
            schedule.update(state='validation', priority=0, continuous=True, retry_at=0)
        self._meta_set(source_id, 'pr_schedule', schedule)
        if number <= schedule_settings()['validation_pages']:
            self.execute('UPDATE data_source_registry SET pr_priority=0 WHERE source_id=%s', (source_id,))
        return number

    def commit_refill_page(self, source_id, worker, expected_cursor, rows, next_cursor, exhausted,
                           *, repo_id=None, project=None, total=None, direction='DESC', boundary=None):
        """Publish a replayable page before advancing its direction cursor.

        Registration commits first. A crash between registration and the cursor
        update replays the same page while keeping every existing candidate ID,
        status, failure reason and attempt unchanged.
        """
        if direction not in ('DESC', 'ASC'):
            raise ValueError('PR refill cursor direction must be DESC or ASC')
        if type(exhausted) is not bool:
            raise ValueError('exhausted must be boolean')
        if next_cursor is not None and (not isinstance(next_cursor, str) or not next_cursor):
            raise ValueError('next_cursor must be a nonempty string or None')
        if not exhausted and (next_cursor is None or next_cursor == expected_cursor):
            raise ValueError('A continuing PR page must advance its cursor')
        self._require_refill_owner(source_id, worker, direction=direction)
        dir_key = direction.lower()
        state = self.query('SELECT channel,project,github_repo_id,repo_meta FROM data_source_registry '
                           'WHERE source_id=%s', (source_id,))[0]
        raw_inv = self._refill_progress_state(state.get('repo_meta'))
        progress = self._normalize_dual_progress(raw_inv)
        dir_state = progress[dir_key]
        if (progress.get('exhausted') is True
                and dir_state.get('cursor') == expected_cursor
                and not dir_state.get('exhausted')
                and not progress.get('closed_reason')
                and not progress.get('sealed')):
            # Sibling direction concurrently finished the repo while this page
            # was in flight: register idempotently and return cleanly.
            pass
        elif (dir_state.get('cursor') != expected_cursor or progress.get('exhausted') is True
                or dir_state.get('exhausted') is True
                or progress.get('closed_reason') or progress.get('sealed')):
            raise TaskOwnershipError('PR inventory cursor has changed; replay from the saved cursor')
        if not exhausted and next_cursor in (dir_state.get('recent_cursors') or []):
            raise ValueError('PR inventory cursor cycle; saved cursor was not advanced')
        if total is not None and (type(total) is not int or total < 0):
            raise ValueError('total must be a nonnegative integer')
        if repo_id is not None:
            repo_id = str(repo_id)
            if state.get('github_repo_id') and state['github_repo_id'] != repo_id:
                raise RefillUnavailable('Refill repository identity changed')
            self.set_source_identity(source_id, github_repo_id=repo_id)
            actual = self.query('SELECT github_repo_id FROM data_source_registry WHERE source_id=%s',
                                (source_id,))[0]['github_repo_id']
            if actual != repo_id:
                raise RefillUnavailable('Refill repository identity changed concurrently')
            state['github_repo_id'] = actual
        if project is not None and project != state['project']:
            if repo_id is None or repo_id != state.get('github_repo_id'):
                raise ValueError('A repository alias requires matching GitHub identity')
            conflicts = self.query('SELECT source_id FROM data_source_registry WHERE channel=%s AND project=%s',
                                   (state['channel'], project))
            if conflicts and conflicts[0]['source_id'] != source_id:
                raise RefillUnavailable('Repository alias is already bound to a different source')
            self._alias_add(source_id, project)
        rows = [normalize(row) for row in rows]
        if grouped():
            cutoff = datetime.fromisoformat(progress['merged_before'].replace('Z', '+00:00'))
            rows = [row for row in rows if row.get('_merged_at') is None or
                    datetime.fromisoformat(row['_merged_at'].replace('Z', '+00:00')) <= cutoff]
        if len({row.get('native_key') for row in rows}) > 100:
            raise ValueError('A refill page contains at most 100 distinct merged PRs')
        for row in rows:
            identity, _ = self._repo_identity(row)
            if (row.get('channel') != state['channel'] or row.get('kind') != 'pr'
                    or (project is not None and row['project'] != project.lower())
                    or (identity is not None and state.get('github_repo_id') is not None
                        and identity != state['github_repo_id'])
                    or (row.get('project') != state['project'] and
                        (identity is None or identity != state.get('github_repo_id')))):
                raise ValueError('Refill rows must belong to the claimed repository')
        ids = self.register_group(rows, shard_ids=(self.shard_id,)) if rows else []
        if ids and self.query('SELECT item_id FROM data_candidate WHERE item_id IN %s AND source_id<>%s LIMIT 1',
                              (tuple(ids), source_id)):
            raise RefillUnavailable('Refill candidates must remain bound to the claimed repository')
        self.conn.begin()
        try:
            self._require_refill_owner(source_id, worker, direction=direction)
            current = self.query('SELECT repo_meta FROM data_source_registry WHERE source_id=%s '
                                 'FOR UPDATE', (source_id,))[0]
            if source_excluded(_note_object(current.get('repo_meta'))):
                raise SourceUnavailable(_note_object(current.get('repo_meta')))
            raw_inv = self._refill_progress_state(current.get('repo_meta'))
            progress = self._normalize_dual_progress(raw_inv)
            dir_state = dict(progress[dir_key])
            # If the opposite direction concurrently crossed and marked the
            # whole repository exhausted while this page was in flight, treat
            # our already-registered page as a clean idempotent completion.
            if (progress.get('exhausted') is True
                    and dir_state.get('cursor') == expected_cursor
                    and not dir_state.get('exhausted')
                    and not progress.get('closed_reason')
                    and not progress.get('sealed')):
                self._merge_refill_evidence(source_id, rows, ids, state,
                                            progress.get('merged_before') if grouped() else None)
                self._refresh_source(source_id, refresh_priority=False)
                self.conn.commit()
                return ids
            if (dir_state.get('cursor') != expected_cursor or progress.get('exhausted') is True
                or dir_state.get('exhausted') is True
                or progress.get('closed_reason') or progress.get('sealed')):
                raise TaskOwnershipError('PR inventory cursor has changed; replay from the saved cursor')
            history = list(dir_state.get('recent_cursors') or [])
            if not exhausted and next_cursor in history:
                raise ValueError('PR inventory cursor cycle; saved cursor was not advanced')
            self._merge_refill_evidence(source_id, rows, ids, state,
                                        progress.get('merged_before') if grouped() else None)
            now = time.time()
            new_history = (history + ([expected_cursor] if expected_cursor else []))[-32:]
            dir_state.update(
                cursor=next_cursor,
                exhausted=exhausted,
                failures=0,
                retry_at=0,
                pages=int(dir_state.get('pages', 0) or 0) + 1,
                checked_at=now,
                recent_cursors=new_history,
            )
            if isinstance(boundary, dict):
                for bkey in ('first_created_at', 'first_number', 'last_created_at', 'last_number',
                             'min_created_at', 'max_created_at', 'asc_cutoff_reached'):
                    if bkey in boundary and boundary[bkey] is not None:
                        dir_state[bkey] = boundary[bkey]
            progress[dir_key] = dir_state
            whole_exhausted = self._dual_inventory_exhausted(progress)
            if grouped():
                progress['listed_count'] = progress.get('listed_count', 0) + len(set(ids))
                if total is not None:
                    progress['coverage_total'] = total
                progress['coverage_complete'] = bool(whole_exhausted and total is not None and progress['listed_count'] == total)
            # Mirror DESC state at top-level for backward compatibility with
            # existing diagnostics and readers.
            if direction == 'DESC':
                progress['cursor'] = next_cursor
                progress['recent_cursors'] = new_history
                progress['direction'] = 'DESC'
            elif not progress.get('direction'):
                progress['direction'] = 'DESC'
            progress.update(exhausted=whole_exhausted, failures=0, checked_at=now)
            self._meta_set(source_id, 'pr_inventory', progress)
            if grouped():
                if whole_exhausted:
                    covered = self.query("SELECT COUNT(*) AS n FROM data_candidate WHERE source_id=%s AND kind='pr' AND JSON_UNQUOTE(JSON_EXTRACT(boundary_note,'$.inventory_merged_before'))=%s", (source_id, progress['merged_before']))[0]['n']
                    progress.update(listed_count=covered, coverage_complete=total is not None and covered == total)
                    self._meta_set(source_id, 'pr_inventory', progress)
            page = self._assign_schedule_page(source_id, ids)
            if page or whole_exhausted:
                self.refresh_repo_priority([source_id])
            self._refresh_source(source_id, refresh_priority=False)
            if total is not None:
                self.set_repo_volume(source_id, total)
            if grouped() and whole_exhausted:
                self.fallback_origin(source_id)
            self.conn.commit()
        except BaseException:
            self.conn.rollback()
            raise
        return ids

    def _merge_refill_evidence(self, source_id, rows, ids, source, cutoff):
        """Merge current inventory hints under the page publication lock.

        Stable facts never change on replay. Counts are mutable hints, and REST
        review_comments remains distinct from GraphQL reviews/reviewThreads.
        Conflicting objects retain their original evidence and audit binding.
        """
        if not ids:
            return
        incoming = {}
        for item_id, row in zip(ids, rows):
            if item_id in incoming and incoming[item_id] != row:
                raise ValueError('Conflicting duplicate PR evidence in refill page')
            incoming[item_id] = row
        saved = self.query('SELECT item_id,kind,native_key,url,boundary_note,status,attempts,worker,'
                           'reason,reason_code,last_error,raw_location,rights_location,text_id,'
                           '(processing_note IS NOT NULL) AS has_processing '
                           'FROM data_candidate FORCE INDEX (PRIMARY) WHERE source_id=%s AND item_id IN %s '
                           'ORDER BY item_id FOR UPDATE', (source_id, tuple(incoming)))
        if len(saved) != len(incoming):
            raise RefillUnavailable('Refill candidate disappeared from the claimed repository')
        cutoff_ids = []
        for old in saved:
            row = incoming[old['item_id']]
            note = dict(_note_object(old.get('boundary_note')))
            evidence = {k: row['_' + k] for k in
                        ('repository_id', 'base_sha', 'head_sha', 'merged_at') if row.get('_' + k)}
            if source.get('github_repo_id'):
                evidence.setdefault('repository_id', source['github_repo_id'])
            conflicts = {key: dict(saved=note[key], incoming=value) for key, value in evidence.items()
                         if note.get(key) is not None and note[key] != value}
            if cutoff and note.get('inventory_merged_before') not in (None, cutoff):
                conflicts['inventory_merged_before'] = dict(saved=note['inventory_merged_before'], incoming=cutoff)
            canonical = note.get('canonical_project') or source['project']
            try:
                normalize(dict(old, channel=source['channel'], project=canonical))
            except ValueError:
                conflicts['url'] = dict(saved=old['url'], incoming=row['url'])
            backed = old.get('has_processing') or any(old.get(key) is not None for key in
                                                     ('raw_location', 'rights_location', 'text_id'))
            pristine = (old['status'] == 'queued' and old['attempts'] == 0 and not backed
                        and not any(old.get(key) for key in ('worker', 'reason', 'reason_code', 'last_error')))
            if conflicts:
                # JSONL is the existing per-object evidence log. Do not mutate
                # a boundary already used by an attempt or proof to report it.
                self.event(old['item_id'], 'refill_evidence', 'conflict', json.dumps(conflicts))
                if old['status'] == 'queued':
                    if pristine:
                        self.execute("UPDATE data_candidate SET status='needs_review',reason_code='inventory_conflict',"
                                     "reason='Conflicting PR inventory evidence; see refill_evidence audit' WHERE item_id=%s",
                                     (old['item_id'],))
                    else:
                        # Preserve retry reasons, attempts and original locations.
                        self.execute("UPDATE data_candidate SET status='needs_review' WHERE item_id=%s", (old['item_id'],))
                continue
            if cutoff and not note.get('inventory_merged_before'):
                cutoff_ids.append(old['item_id'])
            # Completed/raw-backed records retain the boundary used to build
            # their original material. Their result is never reinterpreted here.
            if backed or old['status'] not in ('queued', 'failed', 'interrupted', 'rejected'):
                continue
            note.update(evidence)
            for key in ('pull_counts', 'pull_signals'):
                current = _note_object(row.get('_' + key))
                if current:
                    previous = _note_object(note.get(key))
                    if key == 'pull_counts':
                        # Do not relabel historical REST zeros as fresh GraphQL
                        # evidence when this page leaves that measure unknown.
                        if previous and previous != current:
                            note.setdefault('registration_pull_counts', previous)
                        note[key] = {k: v for k, v in current.items() if v is not None}
                    else:
                        note[key] = dict(previous) | {k: v for k, v in current.items() if v is not None}
            if row['project'] != source['project'] or 'canonical_project' in note:
                if evidence.get('repository_id') != source.get('github_repo_id'):
                    raise RefillUnavailable('Repository rename requires matching verified identity')
                note['canonical_project'] = row['project']
            rejection = _inventory_rejection(row)
            rejected = pristine and bool(rejection)
            if rejected:
                note['inventory_rejection'] = rejection
            if note != _note_object(old.get('boundary_note')) or old['url'] != row['url']:
                self.execute('UPDATE data_candidate SET boundary_note=%s,url=%s WHERE item_id=%s',
                             (json.dumps(note), row['url'], old['item_id']))
            if rejected:
                self.execute("UPDATE data_candidate SET status='rejected',reason_code=%s,reason=%s WHERE item_id=%s",
                             (rejection['reason_code'], str(rejection.get('reason') or rejection['reason_code'])[:512],
                              old['item_id']))
        if cutoff_ids:
            self.execute("UPDATE data_candidate SET boundary_note=JSON_SET(COALESCE(boundary_note,JSON_OBJECT()),"
                         "'$.inventory_merged_before',%s) WHERE source_id=%s AND item_id IN %s",
                         (cutoff, source_id, tuple(cutoff_ids)))

    def release_refill_source(self, source_id, worker, *, retry_after=0, error=None, unavailable=False, failure=True):
        """Always clear local ownership; failed requests back off per repository/direction."""
        local_owner = getattr(self, '_refill_owners', {}).get(source_id)
        if local_owner != worker:
            return False
        direction = getattr(self, '_refill_directions', {}).get(source_id, 'DESC')
        try:
            try:
                self._require_refill_owner(source_id, worker, direction=direction)
            except TaskOwnershipError:
                return False
            if retry_after or error or unavailable:
                self.conn.begin()
                try:
                    row = self.query('SELECT repo_meta FROM data_source_registry WHERE source_id=%s FOR UPDATE',
                                     (source_id,))[0]
                    raw_inv = dict(_note_object(_note_object(row['repo_meta']).get('pr_inventory')))
                    progress = self._normalize_dual_progress(raw_inv)
                    previous = progress.get('failures', 0)
                    failures = (previous if type(previous) is int and previous >= 0 else 0) + int(failure)
                    schedule = (60, 300, 1800, 21600, 86400)
                    delay = max(float(retry_after), schedule[min(failures, len(schedule)) - 1] if failure else 1,
                                21600 if unavailable else 0)
                    retry_ts = time.time() + delay
                    dir_key = direction.lower()
                    dir_state = dict(progress[dir_key])
                    dir_prev = dir_state.get('failures', 0)
                    dir_state.update(
                        failures=(dir_prev if type(dir_prev) is int and dir_prev >= 0 else 0) + int(failure),
                        retry_at=retry_ts,
                    )
                    if error:
                        progress['error'] = str(error)[:512]
                        dir_state['error'] = str(error)[:512]
                    progress[dir_key] = dir_state
                    progress['failures'] = failures
                    # Transient per-direction errors back off that direction only;
                    # repo-level unavailability or single-direction mode backs off top-level too.
                    if unavailable or not grouped() or not bidirectional_pr():
                        progress['retry_at'] = retry_ts
                    self._meta_set(source_id, 'pr_inventory', progress)
                    self.conn.commit()
                    return delay
                except BaseException:
                    try:
                        self.conn.rollback()
                    except Exception as exc:
                        self._refill_cleanup_error = str(exc)
                    raise
            return True
        finally:
            getattr(self, '_refill_owners', {}).pop(source_id, None)
            self._release_refill_lock(source_id, direction=direction)

    def _schedule_stream(self, lane, *, kind, local_only=False, reprobe=False):
        """Read one indexed lane with the exact same tuple used by stream merging."""
        due = lane + '_at'
        ready = {'pr_queue': 'pr_scheduled', 'repo_queue': 'repo_scheduled',
                 'pr_refill': 'refill_scheduled'}[lane]
        index = {'pr_queue': 'pr_star_queue', 'repo_queue': 'repo_star_queue',
                 'pr_refill': 'pr_star_refill'}[lane]
        columns = [('repo_star_band', '>'), ('repo_pr_sort', '<'), ('repo_star_sort', '<')]
        if kind != 'repo' and lane != 'repo_queue':
            columns += [('pr_rotation', '>'), ('pr_priority', '>')]
        columns += [(due, '>'), ('source_id', '>')]
        cursor = None
        while True:
            bounds, args = '', [self.shard_id]
            if cursor is not None:
                terms = []
                for i, (column, direction) in enumerate(columns):
                    terms.append('(' + ' AND '.join([name + '=%s' for name, _ in columns[:i]] +
                                                     [column + direction + '%s']) + ')')
                    args.extend(cursor[:i + 1])
                bounds = ' AND (' + ' OR '.join(terms) + ')'
            matching = " AND channel='GitHub'" if lane == 'pr_refill' else ''
            matching += ' AND NOT (' + self._source_unavailable_sql('') + ')'
            if kind != 'repo' and lane != 'repo_queue':
                matching += (' AND pr_reprobe_at>0 AND pr_reprobe_at<=UNIX_TIMESTAMP(NOW(6))'
                             if reprobe else ' AND pr_reprobe_at=0')
            if local_only:
                matching += (" AND EXISTS (SELECT 1 FROM data_candidate q FORCE INDEX (source_lane) "
                             "WHERE q.source_id=data_source_registry.source_id " + ("AND q.kind=%s " if kind else "") +
                             "AND q.status='queued' AND q.next_run_at<=NOW(6)" + self._without_graphql +
                             (" AND (q.kind<>'pr' OR " + self._inventory_candidate_sql('q', 'data_source_registry') + ")" if grouped() else '') + ')')
                if kind:
                    args.append(kind)
            ordering = ','.join(column + (' DESC' if direction == '<' else '') for column, direction in columns)
            try:
                rows = self.query('SELECT source_id,repo_star_sort,repo_star_band,repo_pr_sort,pr_priority,pr_rotation,' + due +
                    ' AS schedule_at FROM data_source_registry FORCE INDEX (' + index + ') '
                    'WHERE shard_id=%s AND ' + ready + '=1 AND ' + due + '<=NOW(6)' + bounds + matching+
                    ' ORDER BY ' + ordering + ' LIMIT 32', tuple(args))
            except pymysql.err.OperationalError as exc:
                if exc.args[0] in (1054, 1176):
                    raise ValueError('Run datacollect init to add repository scheduling hints; '
                                     'existing five-table records are retained') from exc
                raise
            if not rows:
                return
            for row in rows:
                yield dict(row, lane=lane)
            last = rows[-1]
            cursor = tuple(last['schedule_at'] if name == due else last[name] for name, _ in columns)
            if len(rows) < 32:
                return

    def _ranked_sources(self, kind, *, include_empty=False, local_only=False):
        """Rank Star bands, exact merged-PR counts and Stars before page feedback."""
        self._source_rank_turn = getattr(self, '_source_rank_turn', self.worker_index) + 1
        lanes = (['repo_queue', 'pr_queue'] + (['pr_refill'] if include_empty else [])) if kind is None else (['pr_queue', 'pr_refill'] if include_empty else ['repo_queue' if kind == 'repo' else 'pr_queue'])
        streams = [self._schedule_stream(lane, kind=kind, local_only=local_only, reprobe=reprobe)
                   for lane in lanes for reprobe in ((False,) if lane == 'repo_queue' else (False, True))]
        seen = set()
        def order(row):
            ties = () if kind == 'repo' else ((0, 0) if row['lane'] == 'repo_queue' else (row['pr_rotation'], row['pr_priority']))
            return (row['repo_star_band'], -row['repo_pr_sort'], -row['repo_star_sort'], *ties, row['schedule_at'], row['source_id'])
        for row in heapq.merge(*streams, key=order):
            if row['source_id'] not in seen:
                seen.add(row['source_id'])
                yield row['source_id']

    _without_graphql = (" AND ((raw_location IS NOT NULL AND rights_location IS NOT NULL) OR "
                        "(kind='repo' AND raw_location IS NULL AND rights_location IS NULL AND "
                        "UNIX_TIMESTAMP(NOW(6))-JSON_EXTRACT(boundary_note,'$.inventory.checked_at') "
                        f"BETWEEN 0 AND {INVENTORY_TTL - 1}))")

    def queued_delay(self, ids, *, local_only=False):
        if not ids:
            return None
        kind = collection_kind()
        row = self.query(
            "SELECT TIMESTAMPDIFF(MICROSECOND,NOW(6),MIN(next_run_at)) AS remaining "
            "FROM data_candidate JOIN data_source_registry s USING(source_id) "
            "WHERE status='queued' AND item_id IN %s AND NOT " + self._source_unavailable_sql('s') +
            (' AND kind=%s' if kind else '') +
            (self._without_graphql if local_only else ''),
            (tuple(ids), *((kind,) if kind else ())))[0]
        return None if row['remaining'] is None else row['remaining'] / 1_000_000

    def claim(self, ids, worker):
        rows = self.claim_batch(ids, worker, bundle=False)
        return rows[0] if rows else None

    def _ready_sources(self, *, prioritize=False, include_empty=False, local_only=False):
        """Use global indexed tiers for either lane; preserve mixed custom queues."""
        kind = collection_kind()
        if kind or grouped():
            yield from self._ranked_sources(kind, include_empty=include_empty and kind != 'repo', local_only=local_only)
            return
        cursor_at, cursor_id = None, 0
        while True:
            hints = self.query(
                "SELECT source_id, queue_ready_at FROM data_source_registry FORCE INDEX (by_shard_queue) "
                "WHERE shard_id=%s AND queue_state='active' AND queue_ready_at<=NOW(6)" +
                ' AND NOT (' + self._source_unavailable_sql('') + ')' +
                (" AND EXISTS (SELECT 1 FROM data_candidate q FORCE INDEX (source_queue) "
                 "WHERE q.source_id=data_source_registry.source_id AND q.status='queued' "
                 "AND q.next_run_at<=NOW(6)" + self._without_graphql + ')' if local_only else '') +
                (" AND (queue_ready_at>%s OR (queue_ready_at=%s AND source_id>%s))" if cursor_at is not None else '') +
                " ORDER BY queue_ready_at, source_id LIMIT %s",
                (self.shard_id, *((cursor_at, cursor_at, cursor_id) if cursor_at is not None else ()), 32))
            if not hints:
                return
            cursor_at, cursor_id = hints[-1]['queue_ready_at'], hints[-1]['source_id']
            offset = (self.worker_index + self._last_source) % len(hints) if len(hints) > 1 else 0
            for hint in hints[offset:] + hints[:offset]:
                yield hint['source_id']
            if len(hints) < 32:
                return

    def _productive_sources(self, sources):
        """Bounded recent internal package output, distinct from machine passes.

        Each source probes at most 32 selected texts via the existing index;
        one batched query handles the ready page. An absent match is unknown,
        never a rejection or a claim of customer acceptance.
        """
        if not sources:
            return set()
        rows = self.query(
            'SELECT s.source_id FROM data_source_registry s JOIN LATERAL ('
            'SELECT t.text_id,t.winner_item_id,t.batch_id,t.dedup_state FROM data_text t '
            'FORCE INDEX (by_source_kind) WHERE t.source_id=s.source_id '
            "AND t.kind='pr' AND t.content_status='selected' ORDER BY t.text_id DESC LIMIT 32"
            ') recent ON TRUE '
            'JOIN data_candidate c ON c.item_id=recent.winner_item_id AND c.text_id=recent.text_id '
            "AND c.source_id=s.source_id AND c.kind='pr' AND c.status='selected' "
            'JOIN output_delivery_batch b ON b.batch_id=recent.batch_id '
            "AND b.status='internal_verified' WHERE s.source_id IN %s AND recent.dedup_state='checked' "
            'GROUP BY s.source_id', (tuple(sources),))
        return {row['source_id'] for row in rows}

    def _source_pr_yield(self, source_id, *, details=False):
        # At most 20 completed results per status, then <=140 records to merge.
        # Inventory-only rejections are excluded before LIMIT so they cannot
        # hide older actual completions. Very long runs of such rejections may
        # require a longer indexed rejected-branch walk, only on completion feedback.
        statuses = ('passed','selected','needs_review','pending_review','rejected','quality_rejected','duplicate')
        token = "JSON_EXTRACT(processing_note,'$.screened_out.token_count')"
        screened_tokens = (f"CASE WHEN JSON_TYPE({token}) IN ('INTEGER','UNSIGNED INTEGER') "
                           f"THEN CAST(JSON_UNQUOTE({token}) AS UNSIGNED) END")
        branches = ["(SELECT item_id,text_id,status," + screened_tokens + " AS screened_tokens,updated_at FROM data_candidate "
                    "FORCE INDEX (source_recent) WHERE source_id=%s AND kind='pr' "
                    f"AND status='{status}' " +
                    ("AND JSON_EXTRACT(boundary_note,'$.inventory_rejection') IS NULL "
                     "AND NOT (attempts=0 AND COALESCE(reason_code,'') IN ('over_limit','trivial_pr_change')) "
                     if status == 'rejected' else '') +
                    "ORDER BY updated_at DESC,item_id DESC LIMIT 20)" for status in statuses]
        row = self.query("SELECT COUNT(*) AS finished, SUM(CASE WHEN COALESCE(t.token_count, "
            "c.screened_tokens,0)>=32000 THEN 1 ELSE 0 END) AS yielded, "
            "SUM(c.status IN ('passed','selected')) AS passed, "
            "SUM(c.status IN ('needs_review','pending_review')) AS pending "
            "FROM (SELECT item_id,text_id,status,screened_tokens,updated_at FROM (" + ' UNION ALL '.join(branches) +
            ") trials ORDER BY updated_at DESC,item_id DESC LIMIT 20) c "
            "LEFT JOIN data_text t ON t.text_id=c.text_id", (source_id,) * len(statuses))[0]
        result = dict(finished=int(row['finished'] or 0), reached=int(row['yielded'] or 0),
                      passed=int(row['passed'] or 0), pending=int(row['pending'] or 0))
        return result if details else (result['finished'], result['reached'])

    def deprioritize_low_yield_sources(self, *, min_finished=20, delay_seconds=3600):
        """Push queued 0%-yield PR sources to the back of by_shard_queue without dropping candidates."""
        if min_finished < 1 or delay_seconds < 1:
            raise ValueError('min_finished and delay_seconds must be positive integers')
        # Traverse active sources once; each outcome probe reads at most twenty
        # completed rows. A future cooldown is left intact on repeated invocations.
        rows = self.query("SELECT source_id FROM data_source_registry WHERE queue_state='active' "
                          "AND queue_ready_at<=NOW(6)")
        deprioritized = []
        for row in rows:
            sid = row['source_id']
            finished, reached = self._source_pr_yield(sid)
            if finished < min_finished or reached:
                continue
            self.execute(
                "UPDATE data_source_registry "
                "SET queue_ready_at=TIMESTAMPADD(SECOND,%s,NOW(6)) "
                "WHERE source_id=%s AND queue_state='active' AND queue_ready_at<=NOW(6)",
                (int(delay_seconds), sid))
            deprioritized.append(sid)
        return deprioritized

    def _refresh_source(self, source, *, refresh_priority=None):
        """Maintain both lane caches in the same short transaction as candidate state."""
        own_transaction = not bool(self.conn.server_status & 1)
        if not own_transaction:
            return self._refresh_source_locked(source, refresh_priority=refresh_priority)
        self.conn.begin()
        try:
            # Independent fact imports also refresh queues. Serialize their
            # aggregate with retry/finalization, which lock source before item.
            self.query('SELECT source_id FROM data_source_registry WHERE source_id=%s FOR UPDATE', (source,))
            self._refresh_source_locked(source, refresh_priority=refresh_priority)
            self.conn.commit()
        except BaseException:
            self.conn.rollback()
            raise

    def _refresh_source_locked(self, source, *, refresh_priority=None):
        if refresh_priority is None:
            refresh_priority = collection_kind() == 'pr' and not getattr(self, '_explicit_claim', False)
        eligible = (" AND " + self._inventory_candidate_sql()) if grouped() else ""
        row = self.query("SELECT COUNT(CASE WHEN status='queued' THEN 1 END) AS queued, "
            "COUNT(CASE WHEN kind='pr' AND status='queued'" + eligible + " THEN 1 END) AS pr_queued, "
            "MIN(CASE WHEN status='queued' THEN next_run_at END) AS ready_at, "
            "MIN(CASE WHEN kind='pr' AND status='queued'" + eligible +
            " THEN next_run_at END) AS pr_at, "
            "MIN(CASE WHEN kind='repo' AND status='queued' THEN next_run_at END) AS repo_at "
            "FROM data_candidate WHERE source_id=%s AND status='queued'", (source,))[0]
        pr_at, repo_at = row.get('pr_at'), row.get('repo_at')
        pr_queued = int(row.get('pr_queued') or 0)
        threshold = schedule_settings()['prefetch_threshold']
        current = self.query('SELECT repo_meta,repo_pr_band FROM data_source_registry WHERE source_id=%s', (source,))
        meta = _note_object(current[0].get('repo_meta')) if current else {}
        sealed = bool(_note_object(meta.get('pr_inventory')).get('sealed'))
        blocked = sealed or source_excluded(meta)
        pr_blocked = blocked
        if grouped():
            unavailable = source_excluded(meta) or sealed
            pr_blocked = unavailable or not self._group_repo_selected(source)
            if pr_blocked:
                pr_at = None
            if unavailable or (current and current[0].get('repo_pr_band') == 6):
                repo_at = None
        if blocked:
            pr_at = repo_at = None
        ready = None if blocked else (min((value for value in (pr_at, repo_at) if value is not None), default=None)
                                    if grouped() else row.get('ready_at'))
        refill_blocked = pr_blocked or not self._prefetch_needed(pr_queued, threshold)
        self.execute("UPDATE data_source_registry SET queue_state=%s,queue_ready_at=%s,"
            "pr_queue_at=%s,repo_queue_at=%s,pr_refill_at=CASE WHEN %s THEN NULL ELSE " +
            self._refill_due_sql() + " END,repo_meta=JSON_SET(COALESCE(repo_meta,JSON_OBJECT()),'$.queue_grouped'," +
            ('true' if grouped() else 'false') + ') WHERE source_id=%s',
            ('active' if ready is not None else 'idle', ready, pr_at, repo_at,
             refill_blocked, source))
        self._apply_pr_cooldown(source)
        if refresh_priority:
            current = self.query('SELECT repo_meta FROM data_source_registry WHERE source_id=%s', (source,))
            meta = _note_object(current[0].get('repo_meta')) if current else {}
            schedule = _note_object(meta.get('pr_schedule'))
            page = schedule.get('pages', 0)
            exhausted = _note_object(meta.get('pr_inventory')).get('exhausted') is True
            if page:
                active = self.query("SELECT item_id FROM data_candidate FORCE INDEX (source_page) "
                    "WHERE source_id=%s AND schedule_page=%s AND status IN ('queued','working') LIMIT 1",
                    (source, page))
                if not active:
                    self.refresh_repo_priority([source])

    def claim_batch(self, ids, worker, bundle=True, *, local_only=False, pr_limit=1, refill=None):
        try:
            return self._claim_batch(ids, worker, bundle=bundle, local_only=local_only, pr_limit=pr_limit, refill=refill)
        finally:
            self._explicit_claim = False

    def _report_inventory_cutoff(self, source, saved, configured):
        # Keep the saved boundary intact. Report each conflict once per worker
        # connection; the locked metadata is still rechecked on every claim.
        reported = self.__dict__.setdefault('_reported_inventory_cutoffs', set())
        conflict = (source, json.dumps(saved, sort_keys=True), configured)
        if conflict not in reported:
            reported.add(conflict)
            print(json.dumps(dict(stage='collection_claim', source_id=source,
                status='skipped', reason_code='inventory_cutoff_conflict',
                saved_merged_before=saved, configured_merged_before=configured)), flush=True)

    def _claim_batch(self, ids, worker, bundle=True, *, local_only=False, pr_limit=1, refill=None):
        """Claim one lane; optional continuation uses machine passes, not delivery acceptance."""
        self._explicit_claim = False
        self._refill_progress = False
        if ids is not None and not ids:
            return []
        kind = collection_kind()
        cutoff = merged_before() if grouped() and kind != 'repo' else None
        adaptive = kind != 'repo' and pr_limit is None
        if kind == 'repo':
            # Every Repo claim is a single object, independent of PR tuning.
            pr_limit = 1
        else:
            if adaptive:
                pr_limit = pr_batch_size()
            cap = max_pr_batch()
            if type(pr_limit) is not int or not 1 <= pr_limit <= cap:
                raise ValueError(f'Expected a PR batch size from 1 to {cap}')
        # Validate the requested batch before recovery can read or mutate DB
        # state. PR-only workers never inspect Repo processing budgets.
        if kind != 'pr':
            self.restore_repo_cost(ids=ids)
        saved = self._without_graphql if local_only else ''
        # Strict working exclusivity: never auto-reclaim in-flight working rows.
        # Stuck working rows stay locked until explicitly audited and recovered via retry/recover.
        condition = "status='queued' AND next_run_at<=NOW(6)" + saved
        if kind:
            condition += ' AND kind=%s'
        if grouped():
            condition += " AND (kind<>'pr' OR " + self._inventory_candidate_sql() + ') '
        prioritize = bundle and os.getenv('DATACOLLECT_PR_PRIORITY', '1' if kind == 'pr' and ids is None else '0') == '1'
        explicit = ids is not None
        refill = refill if not explicit and bundle and not local_only and (kind == 'pr' or (grouped() and kind is None)) else None
        refill_budget = 4
        self._explicit_claim = explicit
        continuation = source_continue_limit() if bundle and (explicit or kind != 'pr') else 0
        last = getattr(self, '_last_pr_batch', None) if continuation else None
        preferred = yielded = None
        feedback = None
        if last and last['worker'] == worker:
            yielded = last['source']
            if last['count'] < continuation and kind != 'repo':
                completed = self.query(
                    'SELECT c.item_id,c.status,c.text_id,c.processing_note,t.winner_item_id,t.content_status '
                    'FROM data_candidate c LEFT JOIN data_text t ON t.text_id=c.text_id '
                    'WHERE c.item_id IN %s', (last['items'],))
                feedback = segment_feedback(completed, last.get('covered', ()))
                if feedback['novel']:
                    preferred, yielded = yielded, None
                    previous = last.get('segment')
                    # Rotate after a declining segment. Keep normal batch sizes
                    # for the next source; fetch faults are not output failures.
                    if (previous and feedback['novel'] * previous['finished']
                            < previous['novel'] * feedback['finished']):
                        preferred, yielded = None, last['source']
        if explicit:
            sources = [r['source_id'] for r in self.query(
                'SELECT DISTINCT source_id FROM data_candidate WHERE item_id IN %s' +
                (' AND kind=%s' if kind else ''), (tuple(ids), *((kind,) if kind else ())))]
            if preferred not in sources:
                preferred = None
            if yielded not in sources:
                yielded = None
            source_iter = iter(sources)
        else:
            source_iter = self._ready_sources(prioritize=prioritize, include_empty=refill is not None,
                                               local_only=local_only)
        def ordered_sources():
            if preferred is not None:
                yield preferred
            for source in source_iter:
                scope = self.__dict__.get('_collection_source_ids')
                if scope is not None and source not in scope:
                    continue
                if source != preferred and source != yielded:
                    yield source
            if yielded is not None:
                yield yielded
        # Prefer another ready repository over waiting on a peer's Git fetch.lock.
        # A second pass still visits busy sources: a stopped working item must
        # not hide independently recoverable candidates or end a finite run early.
        deferred = []
        sources = chain(((source, False) for source in ordered_sources()),
                        ((source, True) for source in deferred))
        for source, revisit in sources:
            self.conn.begin()
            try:
                # Stream reads are hints. Recheck all lane and cooldown conditions
                # after owning this source, including the post-refill reacquisition.
                schedule_where = ''
                schedule_args = ()
                if not explicit:
                    if kind == 'pr':
                        schedule_where = (" AND shard_id=%s AND (pr_queue_at<=NOW(6)" +
                            (" OR pr_refill_at<=NOW(6)" if refill else '') + ") AND "
                            "pr_reprobe_at<=UNIX_TIMESTAMP(NOW(6))")
                    elif kind == 'repo':
                        schedule_where = ' AND shard_id=%s AND repo_queue_at<=NOW(6)'
                    elif grouped():
                        schedule_where = " AND shard_id=%s AND (repo_queue_at<=NOW(6) OR pr_queue_at<=NOW(6)" + (" OR pr_refill_at<=NOW(6)" if refill else "") + ")"
                    else:
                        schedule_where = " AND shard_id=%s AND queue_state='active' AND queue_ready_at<=NOW(6)"
                    schedule_args = (self.shard_id,)
                lock_sql = ('SELECT source_id,repo_meta FROM data_source_registry WHERE source_id=%s' +
                            schedule_where + ' FOR UPDATE SKIP LOCKED')
                locked = self.query(lock_sql, (source, *schedule_args))
                if not locked:
                    self.conn.rollback()
                    continue
                meta = _note_object(locked[0].get('repo_meta'))
                if (_note_object(meta.get('pr_inventory')).get('sealed') or
                        source_excluded(meta) or
                        (grouped() and kind == 'pr' and not self._group_repo_selected(source))):
                    self.conn.rollback()
                    continue
                saved_cutoff = _note_object(meta.get('pr_inventory')).get('merged_before')
                cutoff_conflict = cutoff is not None and saved_cutoff is not None and saved_cutoff != cutoff
                if cutoff_conflict and kind == 'pr' and not explicit:
                    self.conn.rollback()
                    self._report_inventory_cutoff(source, saved_cutoff, cutoff)
                    continue
                if cutoff_conflict and not explicit:
                    self._report_inventory_cutoff(source, saved_cutoff, cutoff)
                if bundle and not revisit and self.query(
                        "SELECT item_id FROM data_candidate FORCE INDEX (source_queue) "
                        "WHERE source_id=%s AND status='working' AND raw_location IS NULL" +
                        (' AND kind=%s' if kind else '') + ' LIMIT 1',
                        (source, *((kind,) if kind else ()))):
                    self.conn.rollback()
                    deferred.append(source)
                    continue
                take = min(pr_limit, continuation - last['count']) if source == preferred else pr_limit
                group_filter = (" AND kind='repo'" if grouped() and kind is None and
                                (not self._group_repo_selected(source) or (cutoff_conflict and not explicit)) else '')
                if grouped() and explicit and kind != 'repo' and not group_filter:
                    # An uncovered legacy row remains unclaimable. A saved,
                    # conflicting boundary on a named PR needs an explicit
                    # error rather than disappearing behind the SQL filter.
                    named = self.query("SELECT item_id,boundary_note FROM data_candidate "
                        "WHERE source_id=%s AND item_id IN %s AND kind='pr' "
                        "AND status='queued' AND next_run_at<=NOW(6)" + saved + ' FOR UPDATE',
                        (source, tuple(ids)))
                    if any(_note_object(row.get('boundary_note')).get('inventory_merged_before') and
                           _note_object(row.get('boundary_note'))['inventory_merged_before'] != saved_cutoff
                           for row in named):
                        raise RefillUnavailable('Candidate inventory cutoff differs from the saved repository cutoff')
                sql = ('SELECT item_id FROM data_candidate ' +
                       ('' if explicit else 'FORCE INDEX (' +
                        ('native_object' if kind == 'repo' else 'source_queue') + ') ') +
                       'WHERE source_id=%s AND ' + condition + group_filter +
                       (' AND item_id IN %s' if explicit else '') +
                       ' ORDER BY item_id LIMIT %s FOR UPDATE SKIP LOCKED')
                args = (source, *((kind,) if kind else ()), *((tuple(ids),) if explicit else ()),
                        100 if prioritize or (not explicit and kind == 'pr') else take)

                def claim_rows():
                    keys = self.query(sql, args)
                    if not keys:
                        return []
                    # The first query has already locked every returned native
                    # ID. Primary-key reads cannot sort their wide payloads.
                    fetched = self.query(
                        'SELECT item_id,status,kind,raw_location,boundary_note,schedule_page '
                        'FROM data_candidate FORCE INDEX (PRIMARY) WHERE item_id IN %s',
                        (tuple(row['item_id'] for row in keys),))
                    fetched.sort(key=lambda row: row['item_id'])
                    return fetched
                rows = claim_rows()
                if not rows:
                    if kind is None:
                        self._refresh_source(source, refresh_priority=False)
                    threshold = schedule_settings()['prefetch_threshold']
                    pr_queued = self._pr_queued_count(
                        source, saved_cutoff if grouped() else None) if refill else 0
                    self.conn.commit()
                    if not refill or not self._prefetch_needed(pr_queued, threshold) or cutoff_conflict or group_filter:
                        continue
                    # Never keep a source/candidate row lock while the callback
                    # talks to GitHub. Each claim has a bounded request budget.
                    if refill_budget <= 0:
                        break
                    refill_budget -= 1
                    if not refill(source):
                        if refill_budget == 0:
                            break
                        continue
                    self._refill_progress = True
                    self.conn.begin()
                    locked = self.query(lock_sql, (source, *schedule_args))
                    if not locked:
                        self.conn.rollback()
                        if refill_budget == 0:
                            break
                        continue
                    meta = _note_object(locked[0].get('repo_meta'))
                    if (source_excluded(meta) or _note_object(meta.get('pr_inventory')).get('sealed') or
                            (grouped() and kind == 'pr' and not self._group_repo_selected(source))):
                        self.conn.rollback()
                        continue
                    rows = claim_rows()
                    if not rows:
                        self.conn.commit()
                        if refill_budget == 0:
                            break
                        continue
                if grouped() and any(row['kind'] == 'pr' for row in rows):
                    saved_cutoff = _note_object(_note_object(locked[0].get('repo_meta')).get('pr_inventory')).get('merged_before')
                    if not saved_cutoff or saved_cutoff != cutoff:
                        if explicit:
                            raise RefillUnavailable('Repository inventory cutoff differs from DATACOLLECT_MERGED_BEFORE')
                        self.conn.rollback()
                        self._report_inventory_cutoff(source, saved_cutoff, cutoff)
                        continue
                if not explicit and kind == 'pr' and rows[0]['raw_location'] is None:
                    first_page = rows[0].get('schedule_page')
                    if first_page is None:
                        candidates = [r['item_id'] for r in rows if r.get('schedule_page') is None][
                            :schedule_settings()['page_size']]
                        first_page = self._assign_schedule_page(source, candidates)
                        for row in rows:
                            if row['item_id'] in candidates:
                                row['schedule_page'] = first_page
                    rows = [r for r in rows if r.get('schedule_page') == first_page]
                if rows[0]['kind'] != 'pr' or rows[0]['raw_location'] is not None:
                    rows = rows[:1]
                else:
                    if prioritize:
                        # Do not move a Repo or a retained original behind fresh
                        # downloads. Only sort the eligible leading PR window.
                        end = next((i for i, r in enumerate(rows)
                                    if r['kind'] != 'pr' or r['raw_location'] is not None), len(rows))
                        window = rows[:end]
                        rows = order_candidate_window(window, covered_paths=(
                            feedback['covered'] if source == preferred and feedback else ()))
                    actual_take = min(take, pr_batch_size(rows)) if adaptive else take
                    if prioritize:
                        # Apply the oldest-item floor after adaptive sizing so
                        # a smaller real batch cannot cut the floor back off.
                        oldest = window[0]
                        if oldest not in rows[:actual_take]:
                            rows.insert(max(0, actual_take - 1), rows.pop(rows.index(oldest)))
                    rows = rows[:actual_take]
                items = tuple(r['item_id'] for i, r in enumerate(rows)
                              if i == 0 or (r['kind'] == 'pr' and r['raw_location'] is None))
                if rows[0]['kind'] == 'repo' and self._defer_repo_estimate(items[0], locked[0].get('repo_meta')):
                    self._refresh_source(source, refresh_priority=False)
                    self.conn.commit()
                    if kind is None and not revisit:
                        deferred.append(source)
                    continue
                self.execute(
                    "UPDATE data_candidate SET status='working',worker=%s,attempts=attempts+1,"
                    "lease_until=NULL,reason=NULL WHERE item_id IN %s",
                    (worker, items))
                attempts = {r['item_id']: r['attempts'] for r in self.query(
                    'SELECT item_id,attempts FROM data_candidate WHERE item_id IN %s', (items,))}
                self._refresh_source(source, refresh_priority=False)
                claimed = self.items(items)
                if prioritize:
                    position = {item: i for i, item in enumerate(items)}
                    claimed.sort(key=lambda r: position[r['item_id']])
                facts = _note_object(locked[0].get('repo_meta'))
                for row in claimed:
                    row['attempt_id'] = attempts[row['item_id']]
                    for key in ('stars', 'merged_prs', 'disk_kb'):
                        value = facts.get(key)
                        row['repo_' + key] = value if type(value) is int and value >= 0 else None
                self._cost_claims = {row['item_id']: row for row in claimed if row['kind'] == 'repo'}
                prefetch_after = False
                if (refill and refill_budget > 0 and not cutoff_conflict and not group_filter
                        and rows[0]['kind'] == 'pr'):
                    inv = _note_object(facts.get('pr_inventory'))
                    if (inv.get('exhausted') is not True and not inv.get('closed_reason')
                            and not inv.get('sealed')):
                        threshold = schedule_settings()['prefetch_threshold']
                        remaining_queued = self._pr_queued_count(
                            source, saved_cutoff if grouped() else None)
                        prefetch_after = self._prefetch_needed(remaining_queued, threshold)
                self.conn.commit()
                if prefetch_after:
                    # Release InnoDB row locks FIRST, then top up the buffer.
                    refill_budget -= 1
                    if refill(source):
                        self._refill_progress = True
                if continuation and rows[0]['kind'] == 'pr' and rows[0]['raw_location'] is None:
                    count = (last['count'] if last and last['source'] == source
                             and last['worker'] == worker and last['count'] < continuation else 0)
                    self._last_pr_batch = dict(
                        source=source, items=items, count=count + len(items), worker=worker,
                        covered=(feedback['covered'] if source == preferred and feedback else set()),
                        segment=(feedback if source == preferred else None))
                else:
                    self._last_pr_batch = None
                if not explicit:
                    self._last_source = source
                return claimed
            except BaseException:
                self.conn.rollback()
                raise
        if refill and refill_budget == 0:
            progressed = self._refill_progress
            turn = self._source_rank_turn
            # A bounded series of empty/failed pages must not hide inventory
            # elsewhere in the database. This pass never performs network I/O.
            try:
                rows = self.claim_batch(ids, worker, bundle=bundle, local_only=local_only,
                                        pr_limit=None if adaptive else pr_limit)
            finally:
                # This is one scheduling turn. Counting the inventory fallback
                # again would skip every ordinary/low exploration turn.
                self._source_rank_turn = turn
            self._refill_progress = self._refill_progress or progressed
            return rows
        return []

    def _defer_repo_estimate(self, item_id, repo_meta):
        """Called under the source/candidate locks, before allocating an attempt."""
        from .git_material import RepoCostDeferred, prescreen_repo_cost
        row = self.query('SELECT kind,raw_location,rights_location FROM data_candidate WHERE item_id=%s',
                         (item_id,))[0]
        row['repo_disk_kb'] = _note_object(repo_meta).get('disk_kb')
        try:
            prescreen_repo_cost(row)
        except RepoCostDeferred as exc:
            facts = json.dumps(dict(kind='estimate', limit=exc.budget_limit, estimate=row['repo_disk_kb']))
            self.execute("UPDATE data_candidate SET status='cost_deferred',worker=NULL,lease_until=NULL,"
                         "reason_code='repo_estimate_deferred',reason=%s,processing_note=JSON_SET("
                         "COALESCE(processing_note,JSON_OBJECT()),'$.repo_cost',CAST(%s AS JSON)) WHERE item_id=%s",
                         (str(exc)[:512], facts, item_id))
            return True
        return False

    def restore_repo_cost(self, *, ids=None, source_ids=None):
        """Revisit only deferred rows, once per process/policy or a changed source.

        A status-index walk is bounded in memory; each source is restored in a
        short transaction. Unchanged budgets never create daily empty attempts.
        """
        from .git_material import repo_disk_kb_limit, repo_fetch_byte_limit
        from .resources import byte_budget
        policy = repo_disk_kb_limit(), repo_fetch_byte_limit(), byte_budget()
        targeted = ids is not None or source_ids is not None
        explicit_ids = ids is not None
        # A code-default change is not authorization to resume historical IDs.
        estimate_enabled = explicit_ids or 'DATACOLLECT_REPO_MAX_DISK_KB' in os.environ
        fetch_enabled = explicit_ids or 'DATACOLLECT_REPO_FETCH_MAX_BYTES' in os.environ
        process_enabled = explicit_ids or 'DATACOLLECT_PROCESS_MAX_BYTES' in os.environ
        policy_scope = (self.shard_id, *policy, estimate_enabled, fetch_enabled, process_enabled)
        if not targeted and getattr(self, '_repo_cost_policy', None) == policy_scope:
            return
        if targeted and not (ids or source_ids):
            return
        estimate = "JSON_EXTRACT(s.repo_meta,'$.disk_kb')"
        previous = "JSON_EXTRACT(c.processing_note,'$.repo_cost.limit')"
        # A fresh process with the same policy must not lock every deferred
        # source. Filter potentially recoverable rows before taking any locks.
        cost_kind = "JSON_UNQUOTE(JSON_EXTRACT(c.processing_note,'$.repo_cost.kind'))"
        eligibility_sql = ("((c.reason_code<>'repo_process_deferred' AND "
            "(c.raw_location IS NOT NULL OR c.rights_location IS NOT NULL)) OR "
            "(%s=1 AND c.reason_code='repo_estimate_deferred' AND (%s=0 OR "
            f"JSON_TYPE({estimate}) NOT IN ('INTEGER','UNSIGNED INTEGER') OR {estimate} IS NULL OR "
            f"CAST(JSON_UNQUOTE({estimate}) AS UNSIGNED)<=%s)) OR "
            "(c.reason_code='repo_cost_deferred' AND "
            f"JSON_TYPE({previous}) IN ('INTEGER','UNSIGNED INTEGER') AND ("
            f"(%s=1 AND ({cost_kind} IS NULL OR {cost_kind} IN ('fetch_bytes','codeload_bytes')) AND "
            f"(%s=0 OR CAST(JSON_UNQUOTE({previous}) AS UNSIGNED)<%s)) OR "
            f"(%s=1 AND {cost_kind}='extracted_bytes'))) OR "
            "(c.reason_code='repo_process_deferred' AND (%s=1 OR "
            f"(%s=1 AND JSON_TYPE({previous}) IN ('INTEGER','UNSIGNED INTEGER') AND "
            f"CAST(JSON_UNQUOTE({previous}) AS UNSIGNED)<%s))))")
        # JSON fact updates may run inside their caller's transaction. Reuse
        # that transaction so its rollback also rolls back candidate recovery.
        owns_transaction = not bool(self.conn.server_status & 1)
        # Use the existing ready(status,next_run_at,PK) index, never a scan
        # over the much larger ordinary candidate queue.
        cursor = None
        while True:
            hints = self.query(
                "SELECT c.item_id,c.source_id,c.next_run_at FROM data_candidate c " +
                ("FORCE INDEX (PRIMARY) " if ids is not None else
                 "FORCE INDEX (source_queue) " if source_ids is not None else "FORCE INDEX (ready) ") +
                "STRAIGHT_JOIN data_source_registry s ON s.source_id=c.source_id "
                "WHERE c.status='cost_deferred' AND c.kind='repo' AND NOT (" +
                self._source_unavailable_sql('s') + ') AND ' + eligibility_sql +
                (' AND s.shard_id=%s' if not targeted else '') +
                (' AND c.item_id IN %s' if ids is not None else '') +
                (' AND c.source_id IN %s' if source_ids is not None else '') +
                (' AND (c.next_run_at>%s OR (c.next_run_at=%s AND c.item_id>%s))' if cursor else '') +
                ' ORDER BY c.next_run_at,c.item_id LIMIT 256',
                (int(estimate_enabled), policy[0], policy[0], int(fetch_enabled), policy[1], policy[1],
                 int(explicit_ids), int(explicit_ids), int(process_enabled), policy[2],
                 *((self.shard_id,) if not targeted else ()), *((tuple(ids),) if ids is not None else ()),
                 *((tuple(source_ids),) if source_ids is not None else ()), *(cursor or ())))
            if not hints:
                break
            cursor = hints[-1]['next_run_at'], hints[-1]['next_run_at'], hints[-1]['item_id']
            for source in sorted({h['source_id'] for h in hints}):
                if owns_transaction:
                    self.conn.begin()
                try:
                    locked = self.query('SELECT repo_meta FROM data_source_registry WHERE source_id=%s' +
                                        (' AND shard_id=%s' if not targeted else '') + ' FOR UPDATE',
                                        (source, *((self.shard_id,) if not targeted else ())))
                    if not locked:
                        if owns_transaction:
                            self.conn.commit()
                        continue
                    meta = locked[0]['repo_meta']
                    if source_excluded(_note_object(meta)):
                        if owns_transaction:
                            self.conn.commit()
                        continue
                    estimate = _note_object(meta).get('disk_kb')
                    rows = self.query("SELECT item_id,raw_location,rights_location,processing_note,reason_code "
                        "FROM data_candidate WHERE source_id=%s AND status='cost_deferred' AND item_id IN %s "
                        'FOR UPDATE', (source, tuple(h['item_id'] for h in hints if h['source_id'] == source)))
                    restored = []
                    for row in rows:
                        facts = _note_object(_note_object(row.get('processing_note')).get('repo_cost'))
                        known_large = (policy[0] and type(estimate) is int and estimate > policy[0])
                        actual_limit = facts.get('limit')
                        if row['reason_code'] == 'repo_process_deferred':
                            can_restore = (explicit_ids or (process_enabled and type(actual_limit) is int
                                                       and policy[2] > actual_limit))
                        elif row['reason_code'] == 'repo_estimate_deferred':
                            can_restore = estimate_enabled and not known_large
                        else:
                            can_restore = (explicit_ids if facts.get('kind') == 'extracted_bytes' else
                                           fetch_enabled and type(actual_limit) is int and
                                           (policy[1] == 0 or policy[1] > actual_limit))
                        retained = bool(row.get('raw_location') or row.get('rights_location'))
                        if can_restore or (retained and row['reason_code'] != 'repo_process_deferred'):
                            restored.append(row['item_id'])
                    if restored:
                        self.execute("UPDATE data_candidate SET status='queued',next_run_at=NOW(6) "
                                     'WHERE item_id IN %s', (tuple(restored),))
                        self._refresh_source(source, refresh_priority=False)
                    if owns_transaction:
                        self.conn.commit()
                except BaseException:
                    if owns_transaction:
                        self.conn.rollback()
                    raise
            if len(hints) < 256:
                break
        if not targeted and owns_transaction:
            self._repo_cost_policy = policy_scope

    def defer_repo_cost(self, row_or_id, reason, *, retry_after=86400,
                        budget_kind='fetch_bytes', budget_limit=None):
        """Keep a costly Repo recoverable under its original ID and ownership."""
        row = row_or_id if isinstance(row_or_id, dict) else getattr(self, '_cost_claims', {}).get(row_or_id)
        if not row or row.get('kind') != 'repo':
            raise TaskOwnershipError('Cost deferral requires this Store claim or its owned Repo row')
        if not isinstance(reason, str) or not reason or retry_after < 1:
            raise ValueError('Cost deferral requires a reason and positive retry_after')
        from .git_material import repo_fetch_byte_limit, repo_disk_kb_limit
        from .resources import byte_budget
        if budget_kind not in ('estimate', 'fetch_bytes', 'codeload_bytes', 'extracted_bytes', 'process_resources'):
            raise ValueError('Unknown Repo cost budget')
        budget_limit = budget_limit if budget_limit is not None else (
            repo_disk_kb_limit() if budget_kind == 'estimate' else
            byte_budget() if budget_kind == 'process_resources' else
            0 if budget_kind == 'extracted_bytes' else
            repo_fetch_byte_limit())
        self.conn.begin()
        try:
            self.query('SELECT source_id FROM data_source_registry WHERE source_id=%s FOR UPDATE',
                       (row['source_id'],))
            self._owned(row)
            code = ('repo_estimate_deferred' if budget_kind == 'estimate' else
                    'repo_process_deferred' if budget_kind == 'process_resources' else 'repo_cost_deferred')
            facts = json.dumps(dict(kind=budget_kind, limit=budget_limit))
            self.execute("UPDATE data_candidate SET status='cost_deferred',worker=NULL,lease_until=NULL,"
                         "reason_code=%s,reason=%s,processing_note=JSON_SET("
                         "COALESCE(processing_note,JSON_OBJECT()),'$.repo_cost',CAST(%s AS JSON),"
                         "'$.repo_cost_attempts',COALESCE(JSON_EXTRACT(processing_note,'$.repo_cost_attempts'),0)+1) "
                         'WHERE item_id=%s', (code, reason[:512], facts, row['item_id']))
            self._refresh_source(row['source_id'], refresh_priority=False)
            self.conn.commit()
        except BaseException:
            self.conn.rollback()
            raise
        return True

    def _owned(self, row):
        current = self.query(
            'SELECT item_id,status,worker,attempts,(SELECT repo_meta FROM data_source_registry s '
            'WHERE s.source_id=data_candidate.source_id) AS source_meta '
            'FROM data_candidate WHERE item_id=%s FOR UPDATE', (row['item_id'],))
        if (not current or current[0]['status'] != 'working'
                or current[0]['worker'] != row['worker']
                or current[0]['attempts'] != row['attempts']):
            raise TaskOwnershipError('Task no longer owned by this attempt')
        if explicitly_excluded(_note_object(current[0].get('source_meta'))):
            raise SourceUnavailable(_note_object(current[0].get('source_meta')))

    def require_owner(self, row):
        self._owned(row)

    def check_fetch_owner(self, row):
        """A fresh nonlocking read before I/O. Writes also acquire the candidate row first."""
        current = self.query(
            'SELECT item_id,status,worker,attempts,(SELECT repo_meta FROM data_source_registry s '
            'WHERE s.source_id=data_candidate.source_id) AS source_meta '
            'FROM data_candidate WHERE item_id=%s', (row['item_id'],))
        if (not current or current[0]['status'] != 'working'
                or current[0]['worker'] != row['worker']
                or current[0]['attempts'] != row['attempts']):
            raise TaskOwnershipError('Task no longer owned by this attempt')
        if source_excluded(_note_object(current[0].get('source_meta'))):
            raise SourceUnavailable(_note_object(current[0].get('source_meta')))

    def cancel_unavailable_source(self, row, *, reason=None):
        """Return only this owned attempt to its original queue when its source stops.

        Keep originals, failures and attempt counts. A later representative election
        can make the same candidate runnable again without manufacturing a new item.
        """
        self.conn.begin()
        try:
            if not self._cancel_unavailable_source_locked(row, reason=reason):
                self.conn.rollback()
                return False
            self._refresh_source(row['source_id'], refresh_priority=False)
            self.conn.commit()
            return True
        except BaseException:
            self.conn.rollback()
            raise

    def _cancel_unavailable_source_locked(self, row, *, reason=None):
        """Cancel one owned attempt inside the caller's source-first transaction."""
        sources = self.query('SELECT repo_meta FROM data_source_registry WHERE source_id=%s FOR UPDATE',
                             (row['source_id'],))
        meta = _note_object(sources[0].get('repo_meta')) if sources else {}
        current = self.query('SELECT status,worker,attempts FROM data_candidate '
                             'WHERE item_id=%s AND source_id=%s FOR UPDATE',
                             (row['item_id'], row['source_id']))
        observed = reason in ('source_excluded', 'same_origin_superseded')
        if ((not source_excluded(meta) and not observed) or not current or current[0]['status'] != 'working'
                or current[0]['worker'] != row['worker'] or current[0]['attempts'] != row['attempts']):
            return False
        reason = reason if observed else SourceUnavailable(meta).reason
        self.execute("UPDATE data_candidate SET status='queued',worker=NULL,lease_until=NULL,"
            "processing_note=JSON_SET(COALESCE(processing_note,JSON_OBJECT()),'$.source_unavailable',CAST(%s AS JSON)) "
            "WHERE item_id=%s", (json.dumps(dict(reason=reason, attempt=row['attempts'])), row['item_id']))
        return True

    def renew(self, rows):
        """Retained for API compatibility; strict working ownership does not time out."""
        ordered_rows = sorted(rows, key=lambda r: r['item_id'])
        self.conn.begin()
        try:
            for row in ordered_rows:
                try:
                    self._owned(row)
                except TaskOwnershipError:
                    continue
            self.conn.commit()
        except BaseException:
            self.conn.rollback()
            raise

    def prefetch_prs(self, row, ids, limit=99):
        """Only peek at queued PRs. Git I/O takes place after releasing the source lock."""
        self.conn.begin()
        try:
            self._owned(row)
            if ids is not None and not ids:
                return []
            return self.query(
                "SELECT native_key FROM data_candidate " + ('' if ids else 'FORCE INDEX (source_queue) ') +
                "WHERE source_id=%s AND kind='pr' "
                "AND status='queued' AND next_run_at<=NOW(6) AND raw_location IS NULL " +
                ('AND item_id IN %s ' if ids else '') +
                ('AND ' + self._inventory_candidate_sql() + ' ' if grouped() else '') +
                'ORDER BY item_id LIMIT %s',
                (row['source_id'], *((tuple(ids),) if ids else ()), limit))
        finally:
            self.conn.rollback()

    def record_traffic(self, row, requests, bytes_in, *, usage=None):
        """Write metering to structured JSONL logs; the queue table keeps no attempt history."""
        usage = dict(usage or {})
        error = sys.exc_info()[1]
        if error is not None:
            from .git_material import RepoCostDeferred
            from .resources import ResourceLimitError
            resource_failure = row.get('kind') == 'repo' and (
                isinstance(error, (ResourceLimitError, MemoryError)) or
                isinstance(error, OSError) and error.errno in (errno.ENOSPC, errno.EDQUOT))
            usage.setdefault('status', 'deferred' if isinstance(error, RepoCostDeferred) or resource_failure else
                             'interrupted' if isinstance(error, (KeyboardInterrupt, SystemExit)) else 'failed')
            usage.setdefault('error_type', type(error).__name__)
        record = dict(event_id=uuid.uuid4().hex, at=time.time(), item_id=row.get('item_id'), worker=row.get('worker'),
                      attempts=row.get('attempts'), requests=int(requests), bytes_in=int(bytes_in),
                      usage=usage)
        for key in ('source_id', 'stage', 'kind'):
            if key in row:
                record[key] = row[key]
        directory = self.work / 'logs'
        directory.mkdir(parents=True, exist_ok=True)
        line = (json.dumps(record, ensure_ascii=False, separators=(',', ':')) + '\n').encode()
        fd = os.open(directory / 'traffic.jsonl', os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        try:
            os.write(fd, line)
        finally:
            os.close(fd)

    def retain_pr(self, row, *, raw_location, rights_location, expected_bytes, rights_url, boundary_note):
        """Bind both uploads before assembly. Keep the lease and text state intact."""
        self.conn.begin()
        try:
            self._owned(row)
            current = self.query('SELECT boundary_note FROM data_candidate WHERE item_id=%s', (row['item_id'],))[0]
            cutoff = _note_object(current.get('boundary_note')).get('inventory_merged_before')
            if cutoff:
                note = dict(_note_object(boundary_note))
                note['inventory_merged_before'] = cutoff
                boundary_note = json.dumps(note)
            self.execute('UPDATE data_candidate SET raw_location=%s,rights_location=%s,expected_bytes=%s,'
                         'rights_url=%s,boundary_note=%s WHERE item_id=%s',
                         (raw_location, rights_location, expected_bytes, rights_url, boundary_note, row['item_id']))
            self.conn.commit()
        except BaseException:
            self.conn.rollback()
            raise

    # ------------------------------------------------------------------ text publication

    def find_text(self, digest):
        rows = self.query('SELECT * FROM data_text WHERE text_sha256=%s', (digest,))
        return rows[0] if rows else None

    def bind_text(self, plan, *, buffer_signature=True, row=None, proof=None, content_status='pending_dedup'):
        """Publish one text row (signature included) or bind a duplicate to its winner."""
        if not plan:
            return None
        if plan.get('text_id'):
            existing = self.query('SELECT * FROM data_text WHERE text_id=%s FOR SHARE', (plan['text_id'],))
            if not existing:
                raise ValueError('Stale text id')
            if grouped() and row and row.get('kind') == 'pr' and existing[0]['winner_item_id'] == row['item_id']:
                self.execute("UPDATE data_text SET dedup_state='checked',sig_blob=NULL WHERE text_id=%s",
                             (plan['text_id'],))
                return plan['text_id']
            if (row is None or existing[0]['winner_item_id'] == row['item_id']) and \
                    buffer_signature and plan.get('sig_blob') and existing[0]['dedup_state'] == 'pending' \
                    and existing[0].get('sig_blob') is None:
                self.execute('UPDATE data_text SET sig_blob=%s WHERE text_id=%s AND dedup_state=%s',
                             (plan['sig_blob'], plan['text_id'], 'pending'))
            return plan['text_id']
        payload = dict(plan)
        info = row or {}
        sha = bytes(payload['text_sha256']) if not isinstance(payload['text_sha256'], bytes) \
            else payload['text_sha256']
        winner = info.get('item_id') or payload.get('winner_item_id')
        if not winner:
            # Direct bind_text callers without a candidate use a reserved, hashed item range.
            winner = int.from_bytes(sha[:8], 'big') | (1 << 63)
        values = (
            sha,
            winner,
            info.get('source_id') or payload.get('source_id') or 0,
            info.get('kind') or payload.get('kind') or b'repo',
            info.get('primary_language') or payload.get('primary_language') or 'Unknown',
            info.get('domain') or payload.get('domain') or 'Unknown',
            payload['text_bytes'], payload['line_breaks'], payload['token_count'],
            info.get('raw_location') or payload.get('raw_location'),
            info.get('rights_location') or payload.get('rights_location'),
            payload['text_location'],
            (proof or {}).get('location'), (proof or {}).get('sha256'),
            'checked' if grouped() and info.get('kind') == 'pr' else 'pending',
            payload.get('sig_blob') if buffer_signature and not (grouped() and info.get('kind') == 'pr') else None,
            content_status,
        )
        try:
            text_id = self.execute(
                'INSERT INTO data_text(text_sha256,winner_item_id,source_id,kind,primary_language,domain,'
                'text_bytes,line_breaks,token_count,raw_location,rights_location,text_location,'
                'proof_location,proof_sha256,dedup_state,sig_blob,content_status) '
                'VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)', values)
            return text_id
        except pymysql.err.IntegrityError as exc:
            if exc.args[0] != 1062:
                raise
            row_existing = self.query(
                'SELECT * FROM data_text WHERE text_sha256=%s FOR SHARE', (sha,))[0]
            for key in ('text_bytes', 'token_count', 'line_breaks', 'text_location'):
                if row_existing[key] != payload[key]:
                    raise ValueError('Concurrent final text metadata differs')
            if (row is None or row_existing['winner_item_id'] == row['item_id']) and \
                    buffer_signature and payload.get('sig_blob') and row_existing['dedup_state'] == 'pending' \
                    and row_existing.get('sig_blob') is None:
                self.execute('UPDATE data_text SET sig_blob=%s WHERE text_id=%s AND dedup_state=%s',
                             (payload['sig_blob'], row_existing['text_id'], 'pending'))
            return row_existing['text_id']

    def _proof(self, plan, pre_review, item_id):
        """Upload content-addressed passed pre-screen proof BEFORE opening the DB transaction."""
        if not pre_review or not isinstance(pre_review[2], dict):
            return None
        reference_hold = (pre_review[1] == 'needs_review' and pre_review[2].get('passed') is True
                          and bool(pre_review[2].get('reference_delivery_issues')))
        if pre_review[1] != 'passed' and not reference_hold:
            return None
        if pre_review[2].get('passed') is not True:
            raise ValueError('Passed machine evidence must contain passed=true')
        proof = dict(pre_review[2], item_id=item_id)
        raw = json.dumps(proof, ensure_ascii=False, sort_keys=True).encode()
        digest = sha256(raw).digest()
        key = proof_key(digest)
        self.objects.put(key, raw)
        return dict(location=key, sha256=digest, proof=proof)

    @staticmethod
    def _reason_code(status, reason, pre_review=None):
        if pre_review is not None and isinstance(pre_review[2], dict):
            if (pre_review[1] == 'needs_review' and pre_review[2].get('passed') is True
                    and pre_review[2].get('reference_delivery_issues')):
                return 'reference_delivery_incompatible'
            reasons = pre_review[2].get('reasons') or []
            if reasons:
                return str(reasons[0])[:64]
            if pre_review[1] == 'passed':
                return 'machine_screen_passed'
        text = (reason or status or '').strip()
        if not text:
            return None
        code = text.split(':', 1)[0].strip().lower().replace(' ', '_')
        return (code[:64] or status[:64])

    def finish(self, row, status, reason, *, plan=None, pre_review=None, **fields):
        if fields.keys() - {'raw_location', 'rights_location', 'boundary_note', 'processing_note',
                           'expected_bytes', 'rights_url', 'domain', 'primary_language', 'type',
                           'public_date', 'author', 'reason_code', 'last_error'}:
            raise ValueError('Unknown item fields')
        # Upload passed proof outside the MySQL transaction so slow OSS I/O never holds row locks.
        proof_info = None
        if plan and pre_review is not None:
            proof_info = self._proof(plan, pre_review, row['item_id'])
        self.conn.begin()
        try:
            locked_source = self.query('SELECT source_id,repo_meta FROM data_source_registry WHERE source_id=%s FOR UPDATE',
                                       (row['source_id'],))[0]
            self._owned(row)
            current = self.query('SELECT * FROM data_candidate WHERE item_id=%s', (row['item_id'],))[0]
            if 'boundary_note' in fields:
                old_boundary = _note_object(current.get('boundary_note'))
                if old_boundary.get('inventory_merged_before'):
                    new_boundary = dict(_note_object(fields['boundary_note']))
                    new_boundary['inventory_merged_before'] = old_boundary['inventory_merged_before']
                    fields['boundary_note'] = json.dumps(new_boundary)
            # Apply the freshly assembled metadata before it is copied to data_text.
            merged = dict(current)
            merged.update({k: v for k, v in fields.items() if k in merged})
            outcome = pre_review[1] if pre_review else None
            if pre_review is not None:
                if outcome == 'passed' and plan:
                    status = 'passed'
                elif outcome == 'rejected':
                    status = 'rejected'
                elif outcome == 'needs_review':
                    status = 'needs_review'
            previous_text = None
            if row.get('_recheck') and current.get('text_id'):
                previous_text = self.query('SELECT * FROM data_text WHERE text_id=%s FOR UPDATE',
                                           (current['text_id'],))[0]
                if previous_text['content_status'] == 'selected' or previous_text.get('batch_id') is not None:
                    raise ValueError('Selected or delivered text cannot be replaced by recheck')
                if plan and previous_text['text_sha256'] != plan['text_sha256'] \
                        and previous_text['winner_item_id'] == row['item_id'] and not plan.get('text_id'):
                    # One winner owns one text row. Only an unmerged, unshared
                    # deferral can replace its facts in place; the old object and
                    # its complete binding remain in the recovery event.
                    shared = self.query('SELECT item_id FROM data_candidate WHERE text_id=%s AND item_id<>%s LIMIT 1',
                                        (previous_text['text_id'], row['item_id']))
                    paired = self.query('SELECT task_id FROM data_pair_review_task WHERE '
                                        'text_id_a=%s OR text_id_b=%s LIMIT 1',
                                        (previous_text['text_id'], previous_text['text_id']))
                    if previous_text['dedup_state'] != 'pending' or previous_text.get('sig_blob') or shared or paired:
                        raise ValueError('Changed deferred text is already merged, shared or paired; preserve it for review')
                    self.execute('UPDATE data_text SET text_sha256=%s,text_location=%s,text_bytes=%s,'
                                 'line_breaks=%s,token_count=%s,primary_language=%s,domain=%s '
                                 'WHERE text_id=%s',
                                 (plan['text_sha256'], plan['text_location'], plan['text_bytes'],
                                  plan['line_breaks'], plan['token_count'], merged['primary_language'],
                                  merged['domain'], previous_text['text_id']))
                    plan = dict(plan, text_id=previous_text['text_id'])
            duplicate = False
            text_id = None
            if plan:
                if plan.get('text_id'):
                    existing = self.query('SELECT text_id,winner_item_id FROM data_text WHERE text_id=%s',
                                          (plan['text_id'],))
                    duplicate = bool(existing and existing[0]['winner_item_id'] != row['item_id'])
                if status in ('pending_review', 'passed', 'pending_dedup', 'queued_for_dedup'):
                    content_status = 'pending_dedup' if status in ('passed', 'pending_dedup',
                                                                   'queued_for_dedup') else 'pending_review'
                else:
                    content_status = 'held' if status == 'needs_review' else 'rejected'
                # Prefer fields newly passed to finish over the older DB row values.
                info = dict(merged)
                info['item_id'] = row['item_id']
                text_id = self.bind_text(plan, buffer_signature=bool(plan.get('sig_blob')), row=info,
                                         proof=proof_info,
                                         content_status=content_status)
                winner = self.query('SELECT winner_item_id FROM data_text WHERE text_id=%s',
                                    (text_id,))[0]['winner_item_id']
                duplicate = duplicate or winner != row['item_id']
                if row.get('_recheck') and previous_text and previous_text['text_id'] != text_id:
                    if previous_text['winner_item_id'] == row['item_id']:
                        self.execute("UPDATE data_text SET content_status='held',sig_blob=NULL WHERE text_id=%s",
                                     (previous_text['text_id'],))
                if row.get('_recheck') and winner == row['item_id']:
                    # Rebuilt text always re-enters the ordinary merge. No retained
                    # checked flag or prior machine pass can shortcut deduplication.
                    self.execute('UPDATE data_text SET content_status=%s,dedup_state=%s,sig_blob=%s,'
                                 'proof_location=%s,proof_sha256=%s WHERE text_id=%s',
                                 (content_status, 'checked' if grouped() and info.get('kind') == 'pr' else 'pending',
                                  plan.get('sig_blob') if status == 'passed' and not (grouped() and info.get('kind') == 'pr') else None,
                                  (proof_info or {}).get('location'), (proof_info or {}).get('sha256'), text_id))
                if proof_info is not None and winner == row['item_id']:
                    self.execute('UPDATE data_text SET proof_location=COALESCE(proof_location,%s),'
                                 'proof_sha256=COALESCE(proof_sha256,%s) WHERE text_id=%s',
                                 (proof_info['location'], proof_info['sha256'], text_id))
                if duplicate:
                    status = 'duplicate'
                    reason = 'Exact duplicate of text ' + str(text_id)
                fields['text_id'] = text_id
                if duplicate and grouped():
                    other = self.query('SELECT kind FROM data_text WHERE text_id=%s', (text_id,))[0]
                    if row.get('kind') == 'pr' or other['kind'] == 'pr':
                        status, reason = 'needs_review', 'Customer SHA-256 ID conflicts with another native object'
                        fields['reason_code'] = 'customer_id_conflict'
                        note = dict(_note_object(fields.get('processing_note') or current.get('processing_note')))
                        note['customer_id_conflict'] = dict(text_id=text_id, winner_item_id=winner,
                            text_sha256=bytes(plan['text_sha256']).hex(), text_location=plan['text_location'])
                        fields['processing_note'] = json.dumps(note)
                        fields['text_id'] = None
                        text_id = None
            elif row.get('_recheck') and previous_text:
                if previous_text['winner_item_id'] == row['item_id']:
                    self.execute("UPDATE data_text SET content_status='rejected',sig_blob=NULL WHERE text_id=%s",
                                 (previous_text['text_id'],))
                fields['text_id'] = None
            fields.setdefault('reason_code', self._reason_code(status, reason, pre_review))
            if status in ('failed', 'interrupted') and 'last_error' not in fields:
                fields['last_error'] = (reason or '')[:512]
            assignments = ''.join(f',{key}=%s' for key in fields)
            self.execute('UPDATE data_candidate SET status=%s,reason=%s,lease_until=NULL' + assignments +
                         ' WHERE item_id=%s', (status, reason, *fields.values(), row['item_id']))
            self._refresh_source(row['source_id'], refresh_priority=(row.get('kind') == 'pr' and status in (
                'passed','selected','needs_review','pending_review','rejected','quality_rejected','duplicate',
                'failed','interrupted','error')))
            if status in repo_origin.FINAL:
                self.fallback_origin(row['source_id'], meta=_note_object(locked_source['repo_meta']),
                                     repo=row.get('kind') == 'repo')
            self.conn.commit()
            return text_id
        except BaseException:
            self.conn.rollback()
            raise

    def begin_recheck(self, item_id, worker):
        """Explicitly lease a deferred original under its existing business ID."""
        rows = self.items([item_id])
        if not rows:
            raise ValueError('Unknown recheck object')
        source_id = rows[0]['source_id']
        self.conn.begin()
        try:
            source = self.query('SELECT source_id,repo_meta FROM data_source_registry WHERE source_id=%s FOR UPDATE', (source_id,))[0]
            if _note_object(_note_object(source['repo_meta']).get('pr_inventory')).get('sealed'):
                raise ValueError('Repository group is sealed')
            current = self.query('SELECT * FROM data_candidate WHERE item_id=%s FOR UPDATE', (item_id,))[0]
            if current['status'] != 'needs_review':
                raise ValueError('Recheck only previous machine deferrals')
            if not current.get('raw_location') or not current.get('rights_location'):
                raise ValueError('Recheck requires retained original and licence')
            if current.get('text_id'):
                text = self.query('SELECT * FROM data_text WHERE text_id=%s FOR UPDATE', (current['text_id'],))[0]
                if text['content_status'] not in ('held', 'pending_review') or text.get('batch_id') is not None:
                    raise ValueError('Selected or delivered text cannot be rechecked')
            # The immutable objects stay at their original locations. Preserve the
            # prior conclusion and processing evidence before replacing current facts.
            prior = {
                key: current.get(key) for key in ('status', 'reason', 'reason_code', 'last_error',
                                                 'text_id', 'processing_note', 'boundary_note')}
            if current.get('text_id'):
                prior['text_binding'] = {key: (value.hex() if isinstance(value, bytes) else value)
                                         for key, value in text.items() if key != 'sig_blob'}
            self.event(item_id, 'machine_recheck', 'started', json.dumps(prior, default=str))
            self.execute("UPDATE data_candidate SET status='working',worker=%s,attempts=attempts+1,"
                         "lease_until=NULL WHERE item_id=%s", (worker, item_id))
            self._refresh_source(source_id, refresh_priority=False)
            claimed = self.items([item_id])[0]
            claimed.update(attempt_id=claimed['attempts'], _recheck=True)
            self.conn.commit()
            return claimed
        except BaseException:
            self.conn.rollback()
            raise

    def failed_download_counts(self, rows):
        return {r['item_id']: max(0, r['attempts'] - 1 - int(
            _note_object(r.get('processing_note')).get('repo_cost_attempts', 0)))
            for r in rows if r['attempts'] > 1}

    def fail_downloads(self, rows, reason, delays, *, deferred=False):
        """Preserve failure evidence when scheduling another attempt."""
        stale = set()
        sources = sorted({r['source_id'] for r in rows})
        ordered_rows = sorted(rows, key=lambda r: r['item_id'])
        code = self._reason_code('failed', reason)
        err_text = (reason or '')[:512]
        self.conn.begin()
        try:
            if sources:
                self.query('SELECT source_id FROM data_source_registry WHERE source_id IN %s '
                           'ORDER BY source_id FOR UPDATE', (sources,))
            touched, pr_sources = set(), set()
            for row in ordered_rows:
                item = row['item_id']
                try:
                    self._owned(row)
                except SourceUnavailable as exc:
                    if self._cancel_unavailable_source_locked(row, reason=exc.reason):
                        touched.add(row['source_id'])
                    else:
                        stale.add(item)
                    continue
                except TaskOwnershipError:
                    stale.add(item)
                    continue
                status = 'queued' if delays[item] is not None else 'failed'
                self.execute("UPDATE data_candidate SET status=%s,reason=%s,reason_code=%s,last_error=%s,"
                             "lease_until=NULL,worker=NULL,"
                             "next_run_at=TIMESTAMPADD(SECOND,%s,NOW(6)) WHERE item_id=%s",
                             (status, reason, code, err_text, delays[item] or 0, item))
                touched.add(row['source_id'])
                if row.get('kind') == 'pr' and status == 'failed':
                    pr_sources.add(row['source_id'])
            for source in sorted(touched):
                self._refresh_source(source, refresh_priority=source in pr_sources)
            self.conn.commit()
            return stale
        except BaseException:
            self.conn.rollback()
            raise

    def retry(self, item_id, reason, worker=None, *, attempt=None):
        peek = self.query('SELECT source_id FROM data_candidate WHERE item_id=%s', (item_id,))
        if not peek:
            raise ValueError('Unknown recovery item')
        source_id = peek[0]['source_id']
        self.conn.begin()
        try:
            source = self.query('SELECT source_id,repo_meta FROM data_source_registry WHERE source_id=%s FOR UPDATE', (source_id,))[0]
            if _note_object(_note_object(source['repo_meta']).get('pr_inventory')).get('sealed'):
                raise ValueError('Repository group is sealed')
            rows = self.query('SELECT item_id,source_id,status,worker,attempts FROM data_candidate '
                              'WHERE item_id=%s FOR UPDATE', (item_id,))
            if not rows:
                raise ValueError('Unknown recovery item')
            if worker is not None or attempt is not None:
                if not worker or type(attempt) is not int or attempt < 1:
                    raise ValueError('Recovery requires the stopped worker and its attempt number')
                current = rows[0]
                if not (current['status'] == 'working' and current['worker'] == worker
                        and current['attempts'] == attempt):
                    raise TaskOwnershipError('Task no longer owned by this attempt')
            elif rows[0]['status'] not in ('failed', 'interrupted'):
                raise ValueError('Retry only failed/interrupted objects')
            self.execute("UPDATE data_candidate SET status='queued',worker=NULL,lease_until=NULL,"
                         "next_run_at=NOW(6),reason=%s,reason_code='retry' WHERE item_id=%s", (reason, item_id))
            self._refresh_source(rows[0]['source_id'], refresh_priority=False)
            self.conn.commit()
        except BaseException:
            self.conn.rollback()
            raise

    # ------------------------------------------------------------------ audit log

    def event(self, item_id, check, result, reason, related=None):
        """Append a compact JSONL audit event. Returns a time-ordered local identifier."""
        event_id = time.time_ns()
        record = dict(review_id=event_id, at=time.time(), item_id=item_id, check_name=check,
                      result=result, reason=reason, related_item_id=related)
        directory = self.work / 'logs'
        directory.mkdir(parents=True, exist_ok=True)
        line = (json.dumps(record, ensure_ascii=False, separators=(',', ':'), default=str) + '\n').encode()
        fd = os.open(directory / 'events.jsonl', os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        try:
            os.write(fd, line)
        finally:
            os.close(fd)
        return event_id
