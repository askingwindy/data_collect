"""InnoDB task store for a single physical environment (five-table layout)."""
import json
import heapq
import os
import sys
import uuid
from socket import gethostname
from datetime import date
from hashlib import sha256
from itertools import chain
import time
from contextlib import contextmanager
from pathlib import Path

import pymysql

from .objects import Objects, proof_key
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
    value = os.getenv('DATACOLLECT_COLLECT_KIND', 'pr' if os.getenv('DATACOLLECT_MODE') == 'prod' else '').strip()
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
        """Add only missing scheduling columns/indexes to existing five-table ledgers."""
        statements = []
        for table, columns, indexes in (
            ('data_source_registry', {'pr_priority': 'TINYINT UNSIGNED NOT NULL DEFAULT 1',
                'pr_queue_at': 'DATETIME(6) NULL', 'repo_queue_at': 'DATETIME(6) NULL',
                'pr_refill_at': 'DATETIME(6) NULL DEFAULT CURRENT_TIMESTAMP(6)'},
             {'by_pr_priority': '(shard_id,pr_priority,source_id)',
              'pr_queue': '(shard_id,pr_priority,pr_queue_at,source_id)',
              'repo_queue': '(shard_id,pr_priority,repo_queue_at,source_id)',
              'pr_refill': '(shard_id,pr_priority,pr_refill_at,source_id)'}),
            ('data_candidate', {}, {'source_recent': '(source_id,kind,status,updated_at DESC,item_id DESC)',
                                    'source_lane': '(source_id,kind,status,next_run_at,item_id)'})):
            present = {r['COLUMN_NAME'] for r in self.query('SELECT COLUMN_NAME FROM information_schema.COLUMNS '
                'WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=%s', (table,))}
            existing = {}
            for row in self.query('SELECT INDEX_NAME,COLUMN_NAME FROM information_schema.STATISTICS '
                'WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=%s ORDER BY INDEX_NAME,SEQ_IN_INDEX', (table,)):
                existing.setdefault(row['INDEX_NAME'], []).append(row['COLUMN_NAME'])
            statements.extend(f'ALTER TABLE {table} ADD COLUMN {name} {definition}'
                              for name, definition in columns.items() if name not in present)
            for name, definition in indexes.items():
                expected = [part.strip().split()[0] for part in definition.strip('()').split(',')]
                if existing.get(name) != expected:
                    if name in existing:
                        statements.append(f'ALTER TABLE {table} DROP INDEX {name}')
                    statements.append(f'ALTER TABLE {table} ADD INDEX {name} {definition}')
        return statements

    @staticmethod
    def _volume_sql(alias=''):
        value = f"JSON_EXTRACT({alias}repo_meta,'$.merged_prs')"
        return f"(CASE WHEN JSON_TYPE({value}) IN ('INTEGER','UNSIGNED INTEGER') THEN CAST(JSON_UNQUOTE({value}) AS UNSIGNED) ELSE NULL END)"

    @staticmethod
    def _refill_due_sql(alias=''):
        value = f"JSON_EXTRACT({alias}repo_meta,'$.pr_inventory.retry_at')"
        return (f"CASE WHEN JSON_EXTRACT({alias}repo_meta,'$.pr_inventory.exhausted')=true THEN NULL ELSE "
                f"GREATEST(NOW(6),FROM_UNIXTIME(CASE WHEN JSON_TYPE({value}) IN ('INTEGER','DOUBLE','DECIMAL') "
                f"THEN CAST(JSON_UNQUOTE({value}) AS DECIMAL(20,6)) ELSE 0 END)) END")

    def _backfill_source_schedule(self):
        self.execute("UPDATE data_source_registry s LEFT JOIN (SELECT source_id,"
            "MIN(CASE WHEN status='queued' THEN next_run_at END) ready_at,"
            "MIN(CASE WHEN kind='pr' AND status='queued' THEN next_run_at END) pr_at,"
            "MIN(CASE WHEN kind='repo' AND status='queued' THEN next_run_at END) repo_at,"
            "SUM(kind='pr' AND status='working') pr_working FROM data_candidate "
            "WHERE status IN ('queued','working') GROUP BY source_id) q USING(source_id) "
            "SET s.queue_state=IF(q.ready_at IS NULL,'idle','active'),s.queue_ready_at=q.ready_at,"
            "s.pr_queue_at=q.pr_at,s.repo_queue_at=q.repo_at,s.pr_refill_at=CASE "
            "WHEN q.pr_at IS NOT NULL OR COALESCE(q.pr_working,0)>0 THEN NULL ELSE " + self._refill_due_sql('s.') + ' END')

    def init(self):
        present = self.named_tables(initializing=True)
        if present and present != TABLES:
            raise ValueError('Incomplete DataCollect tables; initialize a fresh database or recover missing tables')
        for statement in Path(__file__).with_name('schema.sql').read_text().split(';'):
            if statement.strip():
                self.execute(statement)
        changes = self._queue_ddl()
        for statement in changes:
            if 'ADD COLUMN' in statement:
                self.execute(statement)
        if changes:
            # Historical package evidence is only a scheduling signal. This
            # does not alter a candidate, a text, or a delivery decision.
            self._backfill_source_schedule()
            self.execute("UPDATE data_source_registry s SET pr_priority=0 WHERE pr_priority<>2 AND (" +
                         self._volume_sql('s.') + ">=500 "
                         "OR EXISTS (SELECT 1 FROM data_text t JOIN output_delivery_batch b "
                         "ON b.batch_id=t.batch_id WHERE t.source_id=s.source_id AND t.kind='pr' "
                         "AND t.content_status='selected' AND t.dedup_state='checked' "
                         "AND b.status='internal_verified'))")
            self.execute("UPDATE data_source_registry s JOIN data_text t ON t.source_id=s.source_id "
                         "JOIN output_delivery_batch b ON b.batch_id=t.batch_id SET "
                         "s.repo_meta=JSON_SET(COALESCE(s.repo_meta,JSON_OBJECT()),'$.pr_productive',true) "
                         "WHERE t.kind='pr' AND t.content_status='selected' AND t.dedup_state='checked' "
                         "AND b.status='internal_verified'")
            for statement in changes:
                if 'ADD COLUMN' not in statement:
                    self.execute(statement)

    def schema_report(self):
        """Read the actual table inventory needed by the five-table acceptance gate."""
        rows = self.query(
            "SELECT TABLE_NAME,TABLE_TYPE,ENGINE FROM information_schema.TABLES "
            "WHERE TABLE_SCHEMA=DATABASE() ORDER BY TABLE_NAME")
        fks = self.query(
            "SELECT COUNT(*) AS n FROM information_schema.TABLE_CONSTRAINTS "
            "WHERE TABLE_SCHEMA=DATABASE() AND CONSTRAINT_TYPE='FOREIGN KEY'")
        return dict(tables=[r['TABLE_NAME'] for r in rows if r['TABLE_TYPE'] == 'BASE TABLE'],
                    engines={r['TABLE_NAME']: r['ENGINE'] for r in rows if r['TABLE_TYPE'] == 'BASE TABLE'},
                    views=[r['TABLE_NAME'] for r in rows if r['TABLE_TYPE'] != 'BASE TABLE'],
                    foreign_keys=int(fks[0]['n']))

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
        if key == 'pr_inventory':
            self.execute('UPDATE data_source_registry SET pr_refill_at=' + self._refill_due_sql() +
                         ' WHERE source_id=%s AND pr_refill_at IS NOT NULL', (source_id,))

    def set_repo_volume(self, source_id, merged_prs):
        """Atomically retain the largest observed count; unknown is never zero."""
        if type(merged_prs) is not int or merged_prs < 0:
            raise ValueError('merged_prs must be a nonnegative integer')
        self.execute("UPDATE data_source_registry SET repo_meta=JSON_SET("
                     "COALESCE(repo_meta,JSON_OBJECT()),'$.merged_prs',%s), "
                     "pr_priority=CASE WHEN pr_priority=2 THEN 2 "
                     "WHEN JSON_EXTRACT(repo_meta,'$.pr_review_backlog')=true THEN 1 WHEN %s>=500 THEN 0 "
                     "ELSE pr_priority END WHERE source_id=%s AND (" + self._volume_sql() +
                     ' IS NULL OR ' + self._volume_sql() + '<%s)',
                     (merged_prs, merged_prs, source_id, merged_prs))

    def refresh_repo_priority(self, source_ids, *, feedback=None):
        """Bounded recent results adjust scheduling only, never candidate decisions."""
        for source in sorted(set(source_ids)):
            result = (feedback or {}).get(source)
            if result is None:
                result = self._source_pr_yield(source, details=True)
            if isinstance(result, dict):
                finished, reached = result['finished'], result['reached']
                passed, pending = result['passed'], result['pending']
            else:
                finished, reached = result
                passed = pending = 0
            low = finished >= 20 and reached == 0
            backlog = finished >= 20 and reached > 0 and passed == 0 and pending > 0
            self.execute("UPDATE data_source_registry SET pr_priority=CASE WHEN %s THEN 2 "
                         "WHEN %s THEN 1 WHEN %s OR JSON_EXTRACT(repo_meta,'$.pr_productive')=true OR " +
                         self._volume_sql() + ">=500 THEN 0 ELSE 1 END, "
                         "repo_meta=JSON_SET(COALESCE(repo_meta,JSON_OBJECT()),'$.pr_review_backlog',"
                         "CAST(%s AS JSON)) WHERE source_id=%s",
                         (low, backlog, passed > 0, json.dumps(backlog), source))

    def promote_batch_sources(self, batch_id):
        """Best-effort package scheduling feedback, independent of batch validity."""
        try:
            self.execute("UPDATE data_source_registry s JOIN data_text t ON t.source_id=s.source_id "
                         "JOIN output_delivery_batch b ON b.batch_id=t.batch_id SET s.pr_priority=0, "
                         "s.repo_meta=JSON_SET(COALESCE(s.repo_meta,JSON_OBJECT()),'$.pr_productive',true,'$.pr_review_backlog',false) "
                         "WHERE t.batch_id=%s AND t.kind='pr' AND t.content_status='selected' "
                         "AND t.dedup_state='checked' AND b.status='internal_verified'", (batch_id,))
            return True
        except pymysql.MySQLError as exc:
            # Read-only verification of an older five-table installation must
            # still report the actual batch result. A later init/consumption
            # refresh can recover this non-authoritative scheduling hint.
            self._priority_feedback_error = str(exc)
            return False

    def set_source_identity(self, source_id, *, github_repo_id=None, root_commit_sha=None):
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
            self.execute('UPDATE data_source_registry SET github_repo_id=COALESCE(github_repo_id,%s), '
                         'root_commit_sha=COALESCE(root_commit_sha,%s) WHERE source_id=%s',
                         (github_repo_id, root_commit_sha, source_id))
        except pymysql.err.IntegrityError as exc:
            if exc.args[0] == 1062 and 'uq_channel_repo_id' in str(exc):
                raise RefillUnavailable('GitHub repository identity is already bound to another source') from exc
            raise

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
            if old[0] is None and repo is not None:
                old[0] = repo
            if old[1] is None and root is not None:
                old[1] = root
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
                if repo is not None or root is not None:
                    self.execute(
                        'UPDATE data_source_registry SET github_repo_id=COALESCE(github_repo_id,%s),'
                        ' root_commit_sha=COALESCE(root_commit_sha,%s) WHERE source_id=%s',
                        (repo, root, source_id))
                continue
            alias = None
            if repo is not None:
                rows_alias = self.query(
                    'SELECT source_id FROM data_source_registry WHERE channel=%s AND github_repo_id=%s',
                    (channel, repo))
                if rows_alias:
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
                    'SELECT source_id FROM data_source_registry WHERE channel=%s AND project=%s',
                    (channel, project))
                if not existing and repo is not None:
                    existing = self.query(
                        'SELECT source_id FROM data_source_registry WHERE channel=%s AND github_repo_id=%s',
                        (channel, repo))
                    if existing:
                        self._alias_add(existing[0]['source_id'], project)
                if not existing:
                    raise
                source_id = existing[0]['source_id']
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
        normalized_rows = [row for _, row in entries]
        self.conn.begin()
        try:
            source_ids = self._resolve_sources(normalized_rows, shard_ids)
            all_sources = sorted(set(source_ids.values()))
            locked_sources = self.query('SELECT source_id,project FROM data_source_registry WHERE source_id IN %s '
                                        'ORDER BY source_id FOR UPDATE', (all_sources,))
            source_projects = {row['source_id']: row['project'] for row in locked_sources}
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
                        evidence = {k: row['_' + k] for k in ('repository_id', 'pull_counts', 'pull_signals', 'base_sha', 'head_sha')
                                    if row.get('_' + k)}
                        if source_projects[source] != row['project']:
                            evidence['canonical_project'] = row['project']
                        if evidence:
                            note = json.dumps(evidence)
                    rejection = _note_object(row.get('_refill_rejection'))
                    rejected = kind == b'pr' and rejection.get('reason_code') in ('over_limit', 'trivial_pr_change')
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
        result = self.query(
            'SELECT item_id,native_key FROM data_candidate c JOIN data_source_registry s USING (source_id) '
            'WHERE s.channel=%s AND s.project=%s AND c.kind=%s AND c.native_key_sha256=%s',
            (row['channel'], row['project'], row['kind'], digest))
        if not result:
            # A renamed repository is reachable through its immutable platform id.
            repo = row.get('github_repo_id') or row.get('_repository_id')
            if repo is not None:
                result = self.query(
                    'SELECT item_id,native_key FROM data_candidate c JOIN data_source_registry s USING (source_id) '
                    'WHERE s.channel=%s AND s.github_repo_id=%s AND c.kind=%s AND c.native_key_sha256=%s',
                    (row['channel'], str(repo), row['kind'], digest))
            if not result:
                alias = self.query(
                    'SELECT 1 FROM data_source_registry WHERE channel=%s AND JSON_VALID(repo_meta) '
                    "AND JSON_CONTAINS(COALESCE(JSON_EXTRACT(repo_meta,'$.aliases'),JSON_ARRAY()), "
                    'JSON_QUOTE(%s)) LIMIT 1', (row['channel'], row['project']))
                if alias:
                    result = self.query(
                        'SELECT item_id,native_key FROM data_candidate c JOIN data_source_registry s '
                        'USING (source_id) WHERE s.channel=%s AND JSON_VALID(s.repo_meta) '
                        "AND JSON_CONTAINS(COALESCE(JSON_EXTRACT(s.repo_meta,'$.aliases'),JSON_ARRAY()), "
                        'JSON_QUOTE(%s)) AND c.kind=%s AND c.native_key_sha256=%s',
                        (row['channel'], row['project'], row['kind'], digest))
        if result and result[0]['native_key'] != row['native_key']:
            raise ValueError('Source digest conflicts with original path')
        if not result:
            raise ValueError(f'Object not registered: {row["native_key"]}')
        return result[0]['item_id']

    def items(self, ids=None):
        if ids is not None:
            ids = list(ids)
            if not ids:
                return []
        where = '' if ids is None else ' WHERE c.item_id IN (' + ','.join(['%s'] * len(ids)) + ')'
        rows = self.query(
            'SELECT c.*,s.channel,s.project,t.text_location,t.text_bytes,t.line_breaks,t.token_count,'
            't.text_sha256,t.dedup_state,t.content_status,t.proof_location,t.proof_sha256,'
            't.batch_id,t.part_no,t.line_no,t.winner_item_id,t.sig_blob AS text_sig_blob '
            'FROM data_candidate c JOIN data_source_registry s USING(source_id) '
            'LEFT JOIN data_text t ON t.text_id=c.text_id' + where, ids or ())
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

    def _refill_lock_name(self, source_id):
        return f'dc:pr:{self.database[:32]}:{source_id}'

    def _require_refill_owner(self, source_id, worker):
        name = self._refill_lock_name(source_id)
        owned = self.query('SELECT IS_USED_LOCK(%s)=CONNECTION_ID() AS owned', (name,))[0]['owned']
        if owned != 1 or getattr(self, '_refill_owners', {}).get(source_id) != worker:
            raise TaskOwnershipError('PR inventory is no longer owned by this collector')

    def _release_refill_lock(self, source_id):
        try:
            self.query('SELECT RELEASE_LOCK(%s)', (self._refill_lock_name(source_id),))
        except Exception as exc:
            self._refill_cleanup_error = str(exc)

    @staticmethod
    def _refill_progress_state(meta):
        progress = dict(_note_object(_note_object(meta).get('pr_inventory')))
        if progress.get('direction') != 'DESC' and progress.get('exhausted') is not True:
            progress.update(cursor=None, recent_cursors=[])
        return progress

    def claim_refill_source(self, source_id, worker):
        """Own an empty inventory across I/O, without retaining InnoDB row locks."""
        if source_id in getattr(self, '_refill_owners', {}):
            return None
        if self.query('SELECT GET_LOCK(%s,0) AS acquired', (self._refill_lock_name(source_id),))[0]['acquired'] != 1:
            return None
        acquired = False
        try:
            self.conn.begin()
            rows = self.query('SELECT source_id,channel,project,github_repo_id,repo_meta '
                              'FROM data_source_registry WHERE source_id=%s AND shard_id=%s '
                              'FOR UPDATE', (source_id, self.shard_id))
            state = None
            if rows and rows[0]['channel'] == 'GitHub':
                row = rows[0]
                progress = self._refill_progress_state(row.get('repo_meta'))
                if (progress.get('exhausted') is not True and progress.get('retry_at', 0) <= time.time()
                        and not self.query("SELECT item_id FROM data_candidate FORCE INDEX (source_queue) "
                            "WHERE source_id=%s AND kind='pr' AND status IN ('queued','working') LIMIT 1", (source_id,))):
                    state = dict(source_id=source_id, channel=row['channel'], project=row['project'],
                                 github_repo_id=row.get('github_repo_id'), cursor=progress.get('cursor'),
                                 recent_cursors=progress.get('recent_cursors') or [], exhausted=False,
                                 direction='DESC', failures=progress.get('failures', 0))
            self.conn.commit()
            if state is not None:
                self._refill_owners = getattr(self, '_refill_owners', {})
                self._refill_owners[source_id] = worker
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
                self._release_refill_lock(source_id)
                getattr(self, '_refill_owners', {}).pop(source_id, None)

    def commit_refill_page(self, source_id, worker, expected_cursor, rows, next_cursor, exhausted,
                           *, repo_id=None, project=None, total=None, direction='DESC'):
        """Publish a replayable page before advancing its cursor.

        Registration commits first. A crash between registration and the cursor
        update replays the same page while keeping every existing candidate ID,
        status, failure reason and attempt unchanged.
        """
        if direction != 'DESC':
            raise ValueError('PR refill cursor direction must be DESC')
        if type(exhausted) is not bool:
            raise ValueError('exhausted must be boolean')
        if next_cursor is not None and (not isinstance(next_cursor, str) or not next_cursor):
            raise ValueError('next_cursor must be a nonempty string or None')
        if not exhausted and (next_cursor is None or next_cursor == expected_cursor):
            raise ValueError('A continuing PR page must advance its cursor')
        self._require_refill_owner(source_id, worker)
        state = self.query('SELECT channel,project,github_repo_id,repo_meta FROM data_source_registry '
                           'WHERE source_id=%s', (source_id,))[0]
        progress = self._refill_progress_state(state.get('repo_meta'))
        if progress.get('cursor') != expected_cursor or progress.get('exhausted') is True:
            raise TaskOwnershipError('PR inventory cursor has changed; replay from the saved cursor')
        if not exhausted and next_cursor in (progress.get('recent_cursors') or []):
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
        rows = list(rows)
        for row in rows:
            identity, _ = self._repo_identity(row)
            if (row.get('channel') != state['channel'] or row.get('kind') != 'pr'
                    or (identity is not None and state.get('github_repo_id') is not None
                        and identity != state['github_repo_id'])
                    or (row.get('project') != state['project'] and
                        (identity is None or identity != state.get('github_repo_id')))):
                raise ValueError('Refill rows must belong to the claimed repository')
        ids = self.register_group(rows, shard_ids=(self.shard_id,)) if rows else []
        self.conn.begin()
        try:
            self._require_refill_owner(source_id, worker)
            current = self.query('SELECT repo_meta FROM data_source_registry WHERE source_id=%s '
                                 'FOR UPDATE', (source_id,))[0]
            progress = self._refill_progress_state(current.get('repo_meta'))
            if progress.get('cursor') != expected_cursor or progress.get('exhausted') is True:
                raise TaskOwnershipError('PR inventory cursor has changed; replay from the saved cursor')
            history = progress.get('recent_cursors') or []
            if not exhausted and next_cursor in history:
                raise ValueError('PR inventory cursor cycle; saved cursor was not advanced')
            progress = dict(cursor=next_cursor, direction=direction, exhausted=exhausted, failures=0, checked_at=time.time(),
                            recent_cursors=(history + ([expected_cursor] if expected_cursor else []))[-32:])
            self._meta_set(source_id, 'pr_inventory', progress)
            if total is not None:
                self.set_repo_volume(source_id, total)
            self.conn.commit()
        except BaseException:
            self.conn.rollback()
            raise
        return ids

    def release_refill_source(self, source_id, worker, *, retry_after=0, error=None, unavailable=False, failure=True):
        """Always clear local ownership; failed requests back off per repository."""
        local_owner = getattr(self, '_refill_owners', {}).get(source_id)
        if local_owner != worker:
            return False
        try:
            try:
                self._require_refill_owner(source_id, worker)
            except TaskOwnershipError:
                return False
            if retry_after or error or unavailable:
                self.conn.begin()
                try:
                    row = self.query('SELECT repo_meta FROM data_source_registry WHERE source_id=%s FOR UPDATE',
                                     (source_id,))[0]
                    progress = dict(_note_object(_note_object(row['repo_meta']).get('pr_inventory')))
                    previous = progress.get('failures', 0)
                    failures = (previous if type(previous) is int and previous >= 0 else 0) + int(failure)
                    schedule = (60, 300, 1800, 21600, 86400)
                    delay = max(float(retry_after), schedule[min(failures, len(schedule)) - 1] if failure else 1,
                                21600 if unavailable else 0)
                    progress.update(failures=failures, retry_at=time.time() + delay)
                    if error:
                        progress['error'] = str(error)[:512]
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
            self._release_refill_lock(source_id)

    def _schedule_stream(self, lane, tier, start, *, kind, local_only, upper=None):
        """One bounded keyset stream in exactly the order of its covering index."""
        due = lane + '_at'
        cursor = start
        while True:
            bounds, args = '', [self.shard_id, tier]
            if cursor is not None:
                bounds += f' AND ({due}>%s OR ({due}=%s AND source_id>%s))'
                args.extend((cursor[0], cursor[0], cursor[1]))
            if upper is not None:
                bounds += f' AND ({due}<%s OR ({due}=%s AND source_id<=%s))'
                args.extend((upper[0], upper[0], upper[1]))
            matching = " AND channel='GitHub'" if lane == 'pr_refill' else ''
            if local_only:
                matching += (" AND EXISTS (SELECT 1 FROM data_candidate q FORCE INDEX (source_lane) "
                             "WHERE q.source_id=data_source_registry.source_id AND q.kind=%s "
                             "AND q.status='queued' AND q.next_run_at<=NOW(6)" + self._without_graphql + ')')
                args.append(kind)
            try:
                rows = self.query(f'SELECT source_id,pr_priority,{due} AS schedule_at FROM data_source_registry '
                    f'FORCE INDEX ({lane}) WHERE shard_id=%s AND pr_priority=%s AND {due}<=NOW(6)' +
                    bounds + matching + f' ORDER BY {due},source_id LIMIT 32', tuple(args))
            except pymysql.err.OperationalError as exc:
                if exc.args[0] in (1054, 1176):
                    raise ValueError('Run datacollect init to add repository scheduling hints; '
                                     'existing five-table records are retained') from exc
                raise
            if not rows:
                break
            for row in rows:
                yield dict(row, lane=lane)
            cursor = rows[-1]['schedule_at'], rows[-1]['source_id']
            if len(rows) < 32:
                break

    def _ranked_sources(self, kind, *, include_empty=False, local_only=False):
        """Merge indexed due streams; rotate all tiers without scanning completed repositories."""
        self._source_rank_turn = getattr(self, '_source_rank_turn', self.worker_index) + 1
        first = 1 if self._source_rank_turn % 8 == 4 else 2 if self._source_rank_turn % 8 == 0 else 0
        tiers = [first] + [tier for tier in (0, 1, 2) if tier != first]
        lanes = ['pr_queue', 'pr_refill'] if include_empty else ['repo_queue' if kind == 'repo' else 'pr_queue']
        positions = getattr(self, '_source_positions', {})
        seen = set()
        for tier in tiers:
            start = positions.get((kind, tier))
            phases = ((start, None), (None, start)) if start is not None else ((None, None),)
            for lower, upper in phases:
                streams = [self._schedule_stream(lane, tier, lower, upper=upper,
                           kind=kind, local_only=local_only) for lane in lanes]
                for row in heapq.merge(*streams, key=lambda row: (row['schedule_at'], row['source_id'])):
                    source = row['source_id']
                    positions[(kind, tier)] = row['schedule_at'], source
                    self._source_positions = positions
                    if source not in seen:
                        seen.add(source)
                        yield source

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
            "FROM data_candidate WHERE status='queued' AND item_id IN %s" +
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
        if kind:
            yield from self._ranked_sources(kind, include_empty=include_empty and kind == 'pr', local_only=local_only)
            return
        cursor_at, cursor_id = None, 0
        while True:
            hints = self.query(
                "SELECT source_id, queue_ready_at FROM data_source_registry FORCE INDEX (by_shard_queue) "
                "WHERE shard_id=%s AND queue_state='active' AND queue_ready_at<=NOW(6)" +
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
        branches = ["(SELECT item_id,text_id,status,processing_note,updated_at FROM data_candidate "
                    "FORCE INDEX (source_recent) WHERE source_id=%s AND kind='pr' "
                    f"AND status='{status}' " +
                    ("AND JSON_EXTRACT(boundary_note,'$.inventory_rejection') IS NULL "
                     "AND NOT (attempts=0 AND COALESCE(reason_code,'') IN ('over_limit','trivial_pr_change')) "
                     if status == 'rejected' else '') +
                    "ORDER BY updated_at DESC,item_id DESC LIMIT 20)" for status in statuses]
        token = "JSON_EXTRACT(c.processing_note,'$.screened_out.token_count')"
        row = self.query("SELECT COUNT(*) AS finished, SUM(CASE WHEN COALESCE(t.token_count, "
            f"CASE WHEN JSON_TYPE({token}) IN ('INTEGER','UNSIGNED INTEGER') "
            f"THEN CAST(JSON_UNQUOTE({token}) AS UNSIGNED) END,0)>=32000 THEN 1 ELSE 0 END) AS yielded, "
            "SUM(c.status IN ('passed','selected')) AS passed, "
            "SUM(c.status IN ('needs_review','pending_review')) AS pending "
            "FROM (SELECT * FROM (" + ' UNION ALL '.join(branches) +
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
        if refresh_priority is None:
            refresh_priority = collection_kind() == 'pr' and not getattr(self, '_explicit_claim', False)
        row = self.query("SELECT COUNT(CASE WHEN status='queued' THEN 1 END) AS queued, "
            "MIN(CASE WHEN status='queued' THEN next_run_at END) AS ready_at, "
            "MIN(CASE WHEN kind='pr' AND status='queued' THEN next_run_at END) AS pr_at, "
            "MIN(CASE WHEN kind='repo' AND status='queued' THEN next_run_at END) AS repo_at, "
            "SUM(kind='pr' AND status='working') AS pr_working "
            "FROM data_candidate WHERE source_id=%s AND status IN ('queued','working')", (source,))[0]
        self.execute("UPDATE data_source_registry SET queue_state=%s,queue_ready_at=%s,"
            "pr_queue_at=%s,repo_queue_at=%s,pr_refill_at=CASE WHEN %s OR %s THEN NULL ELSE " +
            self._refill_due_sql() + ' END WHERE source_id=%s',
            ('active' if row['queued'] else 'idle', row.get('ready_at'), row.get('pr_at'), row.get('repo_at'),
             row.get('pr_at') is not None, bool(row.get('pr_working')), source))
        if refresh_priority:
            self.refresh_repo_priority([source])

    def claim_batch(self, ids, worker, bundle=True, *, local_only=False, pr_limit=1, refill=None):
        try:
            return self._claim_batch(ids, worker, bundle=bundle, local_only=local_only, pr_limit=pr_limit, refill=refill)
        finally:
            self._explicit_claim = False

    def _claim_batch(self, ids, worker, bundle=True, *, local_only=False, pr_limit=1, refill=None):
        """Claim one lane; optional continuation uses machine passes, not delivery acceptance."""
        self._explicit_claim = False
        self._refill_progress = False
        if ids is not None and not ids:
            return []
        adaptive = pr_limit is None
        if adaptive:
            pr_limit = pr_batch_size()
        cap = max_pr_batch()
        if type(pr_limit) is not int or not 1 <= pr_limit <= cap:
            raise ValueError(f'Expected a PR batch size from 1 to {cap}')
        saved = self._without_graphql if local_only else ''
        # Strict working exclusivity: never auto-reclaim in-flight working rows.
        # Stuck working rows stay locked until explicitly audited and recovered via retry/recover.
        condition = "status='queued' AND next_run_at<=NOW(6)" + saved
        kind = collection_kind()
        if kind:
            condition += ' AND kind=%s'
        prioritize = bundle and os.getenv('DATACOLLECT_PR_PRIORITY', '0') == '1'
        explicit = ids is not None
        refill = refill if not explicit and bundle and not local_only and kind == 'pr' else None
        refill_budget = 4
        self._explicit_claim = explicit
        continuation = source_continue_limit() if bundle else 0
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
                check_schedule = not explicit and source in (preferred, yielded)
                locked = self.query(
                    'SELECT source_id FROM data_source_registry WHERE source_id=%s' +
                    ((" AND shard_id=%s AND (pr_queue_at<=NOW(6) OR pr_refill_at<=NOW(6))" if refill else
                      " AND shard_id=%s AND queue_state='active' AND queue_ready_at<=NOW(6)")
                     if check_schedule else '') + ' FOR UPDATE SKIP LOCKED',
                    (source, *((self.shard_id,) if check_schedule else ())))
                if not locked:
                    self.conn.rollback()
                    continue
                if bundle and not revisit and self.query(
                        "SELECT item_id FROM data_candidate FORCE INDEX (source_queue) "
                        "WHERE source_id=%s AND status='working' AND raw_location IS NULL LIMIT 1",
                        (source,)):
                    self.conn.rollback()
                    deferred.append(source)
                    continue
                take = min(pr_limit, continuation - last['count']) if source == preferred else pr_limit
                sql = ('SELECT item_id,status,kind,raw_location,boundary_note FROM data_candidate ' +
                       ('' if explicit else 'FORCE INDEX (' +
                        ('native_object' if kind == 'repo' else 'source_queue') + ') ') +
                       'WHERE source_id=%s AND ' + condition +
                       (' AND item_id IN %s' if explicit else '') +
                       ' ORDER BY item_id LIMIT %s FOR UPDATE SKIP LOCKED')
                args = (source, *((kind,) if kind else ()), *((tuple(ids),) if explicit else ()),
                        take * (2 if prioritize else 1))
                rows = self.query(sql, args)
                if not rows:
                    if kind is None:
                        self._refresh_source(source, refresh_priority=False)
                    pending = refill and self.query(
                        "SELECT item_id FROM data_candidate FORCE INDEX (source_queue) "
                        "WHERE source_id=%s AND kind='pr' AND status IN ('queued','working') LIMIT 1",
                        (source,))
                    self.conn.commit()
                    if not refill or pending:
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
                    locked = self.query('SELECT source_id FROM data_source_registry WHERE source_id=%s '
                                        'FOR UPDATE SKIP LOCKED', (source,))
                    if not locked:
                        self.conn.rollback()
                        if refill_budget == 0:
                            break
                        continue
                    rows = self.query(sql, args)
                    if not rows:
                        self.conn.commit()
                        if refill_budget == 0:
                            break
                        continue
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
                for row in claimed:
                    row['attempt_id'] = attempts[row['item_id']]
                self.conn.commit()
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

    def _owned(self, row):
        current = self.query(
            'SELECT item_id,status,worker,attempts '
            'FROM data_candidate WHERE item_id=%s FOR UPDATE', (row['item_id'],))
        if (not current or current[0]['status'] != 'working'
                or current[0]['worker'] != row['worker']
                or current[0]['attempts'] != row['attempts']):
            raise TaskOwnershipError('Task no longer owned by this attempt')

    def require_owner(self, row):
        self._owned(row)

    def check_fetch_owner(self, row):
        """A fresh nonlocking read before I/O. Writes also acquire the candidate row first."""
        current = self.query(
            'SELECT item_id,status,worker,attempts '
            'FROM data_candidate WHERE item_id=%s', (row['item_id'],))
        if (not current or current[0]['status'] != 'working'
                or current[0]['worker'] != row['worker']
                or current[0]['attempts'] != row['attempts']):
            raise TaskOwnershipError('Task no longer owned by this attempt')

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
                ('AND item_id IN %s ' if ids else '') + 'ORDER BY item_id LIMIT %s',
                (row['source_id'], *((tuple(ids),) if ids else ()), limit))
        finally:
            self.conn.rollback()

    def record_traffic(self, row, requests, bytes_in, *, usage=None):
        """Write metering to structured JSONL logs; the queue table keeps no attempt history."""
        usage = dict(usage or {})
        error = sys.exc_info()[1]
        if error is not None:
            usage.setdefault('status', 'interrupted' if isinstance(error, (KeyboardInterrupt, SystemExit)) else 'failed')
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
            'pending',
            payload.get('sig_blob') if buffer_signature else None,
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
        if not pre_review or pre_review[1] != 'passed' or not isinstance(pre_review[2], dict):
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
        if plan and pre_review is not None and pre_review[1] == 'passed':
            proof_info = self._proof(plan, pre_review, row['item_id'])
        self.conn.begin()
        try:
            self.query('SELECT source_id FROM data_source_registry WHERE source_id=%s FOR UPDATE',
                       (row['source_id'],))
            self._owned(row)
            current = self.query('SELECT * FROM data_candidate WHERE item_id=%s', (row['item_id'],))[0]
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
                                 (content_status, 'pending', plan.get('sig_blob') if status == 'passed' else None,
                                  (proof_info or {}).get('location'), (proof_info or {}).get('sha256'), text_id))
                if proof_info is not None and winner == row['item_id']:
                    self.execute('UPDATE data_text SET proof_location=COALESCE(proof_location,%s),'
                                 'proof_sha256=COALESCE(proof_sha256,%s) WHERE text_id=%s',
                                 (proof_info['location'], proof_info['sha256'], text_id))
                if duplicate:
                    status = 'duplicate'
                    reason = 'Exact duplicate of text ' + str(text_id)
                fields['text_id'] = text_id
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
                'passed','selected','needs_review','pending_review','rejected','quality_rejected','duplicate')))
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
            self.query('SELECT source_id FROM data_source_registry WHERE source_id=%s FOR UPDATE', (source_id,))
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
        return {r['item_id']: max(0, r['attempts'] - 1) for r in rows if r['attempts'] > 1}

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
            touched = set()
            for row in ordered_rows:
                item = row['item_id']
                try:
                    self._owned(row)
                except TaskOwnershipError:
                    stale.add(item)
                    continue
                status = 'queued' if delays[item] is not None else 'failed'
                self.execute("UPDATE data_candidate SET status=%s,reason=%s,reason_code=%s,last_error=%s,"
                             "lease_until=NULL,worker=NULL,"
                             "next_run_at=TIMESTAMPADD(SECOND,%s,NOW(6)) WHERE item_id=%s",
                             (status, reason, code, err_text, delays[item] or 0, item))
                touched.add(row['source_id'])
            for source in sorted(touched):
                self._refresh_source(source, refresh_priority=False)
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
            self.query('SELECT source_id FROM data_source_registry WHERE source_id=%s FOR UPDATE', (source_id,))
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
