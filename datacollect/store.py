"""InnoDB task store for a single physical environment."""
import json
import os
from socket import gethostname
from datetime import date
from hashlib import sha256
import time
from contextlib import contextmanager
from pathlib import Path

import pymysql

from .objects import Objects
from .github_native import INVENTORY_TTL, MAX_PR_BATCH, normalize, pr_batch_size

ROOT = Path(__file__).resolve().parent.parent
WORK = ROOT / 'work'

# Fixed set of 11 InnoDB tables (zero foreign keys, no legacy migration).
TABLES = frozenset({
    'data_source_registry',
    'data_candidate',
    'data_collection_attempt',
    'data_text',
    'data_text_signature',
    'data_pair_review_task',
    'data_review',
    'data_selection',
    'output_delivery_batch',
    'output_delivery_sample',
    'output_delivery_part',
})
BINARY = {'text_sha256', 'native_key_sha256', 'sha_a', 'sha_b', 'evidence_sha256', 'sig_blob'}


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
        self._last_source = 0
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

    def named_tables(self, *, initializing=False):
        names = tuple(sorted(TABLES))
        rows = self.query(
            'SELECT TABLE_NAME,TABLE_TYPE,ENGINE, EXISTS(SELECT 1 FROM information_schema.COLUMNS '
            "WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='data_candidate' AND COLUMN_NAME='next_run_at') "
            "AS queue_ready, (SELECT COUNT(*) FROM information_schema.COLUMNS "
            "WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='data_candidate' AND IS_NULLABLE='YES' "
            "AND COLUMN_NAME IN ('expected_bytes','domain','type','primary_language','rights_url')) "
            "AS nullable_fields FROM information_schema.TABLES "
            'WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME IN (' + ','.join(['%s'] * len(names)) + ')',
            names)
        tables = set()
        for row in rows:
            name = row['TABLE_NAME']
            if row['TABLE_TYPE'] != 'BASE TABLE' or row['ENGINE'] != 'InnoDB':
                raise ValueError(f'{name} must be an InnoDB base table')
            if name == 'data_candidate' and row.get('queue_ready') == 0:
                raise ValueError('Existing data_candidate lacks next_run_at. Initialize a fresh database. '
                                 'Existing data has not been modified.')
            if name == 'data_candidate' and row.get('nullable_fields', 5) != 5:
                raise ValueError('Candidate table requires nullable source and label fields')
            tables.add(name)
        if not initializing and tables == TABLES and self._queue_ddl():
            raise ValueError('Run datacollect init once before starting collection nodes')
        return tables

    def _queue_ddl(self):
        columns = {r['COLUMN_NAME'] for r in self.query(
            "SELECT COLUMN_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() "
            "AND TABLE_NAME='data_source_registry'")}
        missing = [f'ADD COLUMN {name} {kind}' for name, kind in
                   [('owner_node', 'VARBINARY(255)'), ('owner_until', 'DATETIME(6)')] if name not in columns]
        statements = ['ALTER TABLE data_source_registry ' + ','.join(missing)] if missing else []
        if not self.query("SELECT 1 FROM information_schema.STATISTICS WHERE TABLE_SCHEMA=DATABASE() "
                          "AND TABLE_NAME='data_candidate' AND INDEX_NAME='source_queue' LIMIT 1"):
            statements.append('ALTER TABLE data_candidate ADD KEY source_queue (source_id, status, item_id)')
        return statements

    def init(self):
        present = self.named_tables(initializing=True)
        if present and present != TABLES:
            raise ValueError('Incomplete DataCollect tables; initialize a fresh database or recover missing tables')
        for statement in Path(__file__).with_name('schema.sql').read_text().split(';'):
            if statement.strip():
                self.execute(statement)
        if present:
            for statement in self._queue_ddl():
                self.execute(statement)
            columns = self.query("SELECT COLUMN_NAME FROM information_schema.STATISTICS "
                                 "WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='data_review' "
                                 "AND INDEX_NAME='by_item' ORDER BY SEQ_IN_INDEX")
            if [r['COLUMN_NAME'] for r in columns] != ['item_id', 'text_id', 'check_name']:
                drop = 'DROP INDEX by_item, ' if columns else ''
                self.execute('ALTER TABLE data_review ' + drop + 'ADD KEY by_item (item_id,text_id,check_name)')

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
            if self.query('SELECT item_id FROM output_delivery_sample WHERE item_id=%s', (item_id,)):
                raise ValueError('Assigned object metadata cannot be changed; correction required')
            current = rows[0]
            if current['kind'] in ('repo', 'pr'):
                if ((public_date is not None and public_date != str(current['public_date']))
                        or (author is not None and author != current['author'])):
                    raise ValueError('Source author and date must match the assembled record')
                public_date, author = current['public_date'], current['author']
            # Validate optional values and their privacy without requiring a processed body.
            from . import text as text_rules
            for value in (author,):
                if value and text_rules.find_pii_candidates(value):
                    raise ValueError('Residual personal information in metadata')
            self.execute('UPDATE data_candidate SET public_date=%s,author=%s,vuln_related=%s,metadata_note=%s WHERE item_id=%s',
                         (public_date, author, vuln_related, json.dumps(note, ensure_ascii=False), item_id))
            self.event(item_id, 'metadata', 'verified', json.dumps(note, ensure_ascii=False))
            self.conn.commit()
        except BaseException:
            self.conn.rollback()
            raise

    def register(self, row):
        return self.register_group([row])[0]

    def register_group(self, rows):
        """Publish a page under its source locks. A replay always keeps the first registration."""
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
        self.conn.begin()
        try:
            sources = sorted({key[:2] for key, _ in entries})
            with self.conn.cursor() as cur:
                cur.executemany('INSERT INTO data_source_registry(channel,project) VALUES(%s,%s) '
                                'ON DUPLICATE KEY UPDATE source_id=source_id', sources)
                cur.execute('SELECT channel,project,source_id FROM data_source_registry '
                            'WHERE (channel,project) IN %s', (sources,))
                source_ids = {(r['channel'], r['project']): r['source_id'] for r in cur.fetchall()}
                ordered, unique = [], {}
                for (channel, project, kind, native), row in entries:
                    key = (source_ids[channel, project], kind, sha256(native).digest())
                    if unique.setdefault(key, row)['native_key'] != row['native_key']:
                        raise ValueError('Source digest conflicts with original key')
                    ordered.append(key)
                # Bound tuple predicates even for a large import. Keep the original
                # transaction and read actual IDs, never infer an auto-increment range.
                keys, ids = list(unique), {}
                for offset in range(0, len(keys), 250):
                    group = keys[offset:offset + 250]
                    self._registered(cur, group, unique, ids)
                    missing = [key for key in group if key not in ids]
                    if not missing:
                        continue
                    values = []
                    for source, kind, digest in missing:
                        row = unique[source, kind, digest]
                        note = None
                        if kind == b'repo' and row.get('_repo_inventory'):
                            note = json.dumps({'inventory': row['_repo_inventory']})
                        elif kind == b'pr':
                            evidence = {k: row['_' + k] for k in ('repository_id', 'pull_counts') if row.get('_' + k)}
                            if evidence:
                                note = json.dumps(evidence)
                        values.append((source, kind, row['native_key'].encode(), row['url'], row.get('rights_url'),
                                       row.get('domain'), row.get('primary_language'), row.get('type'),
                                       row.get('expected_bytes'), digest, note))
                    cur.executemany(
                        'INSERT INTO data_candidate(source_id,kind,native_key,url,rights_url,domain,primary_language,'
                        'type,expected_bytes,native_key_sha256,boundary_note) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)',
                        values)
                    self._registered(cur, missing, unique, ids)
            result = [ids[key] for key in ordered]
            self.conn.commit()
            return result
        except BaseException:
            self.conn.rollback()
            raise

    @staticmethod
    def _registered(cur, keys, unique, ids):
        cur.execute('SELECT source_id,kind,native_key_sha256,native_key,item_id FROM data_candidate '
                    'WHERE (source_id,kind,native_key_sha256) IN %s', (keys,))
        for row in cur.fetchall():
            key = row['source_id'], row['kind'], row['native_key_sha256']
            if row['native_key'] != unique[key]['native_key'].encode():
                raise ValueError('Source digest conflicts with original key')
            ids[key] = row['item_id']

    def repo_label(self, source_id):
        # Exact native_object lookup. Do not scan the PR inventory of large repositories.
        rows = self.query('SELECT item_id,domain FROM data_candidate '
                          'WHERE source_id=%s AND kind=%s AND native_key_sha256=%s AND native_key=%s',
                          (source_id, b'repo', sha256(b'repo').digest(), b'repo'))
        return rows[0] if rows else None

    def lookup(self, row):
        if not (self.simulation and row.get('channel') == 'Test'):
            row = normalize(row)
        keys = ('channel', 'project', 'kind', 'native_key')
        result = self.query('SELECT item_id,native_key FROM data_candidate JOIN data_source_registry USING (source_id) '
                            'WHERE channel=%s AND project=%s AND kind=%s AND native_key_sha256=%s',
                            (*(row[k].encode() for k in keys[:3]), sha256(row['native_key'].encode()).digest()))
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
        # A single repository's JSON evidence can exceed sort_buffer_size.
        # Sort references to the already materialized rows, never the JSON in MySQL.
        rows = self.query('SELECT c.*,channel,project,t.text_location,t.text_bytes,t.line_breaks,t.token_count,'
                          't.text_sha256,t.dedup_state,t.content_status FROM data_candidate c '
                          'JOIN data_source_registry USING(source_id) LEFT JOIN data_text t USING(text_id)' +
                          where, ids or ())
        rows.sort(key=lambda r: r['item_id'])
        for row in rows:
            if row['text_id'] is None and row['processing_note']:
                row.update(json.loads(row['processing_note']).get('screened_out', {}))
        return rows

    def claim(self, ids, worker):
        rows = self.claim_batch(ids, worker, bundle=False)
        return rows[0] if rows else None

    # A source is common to the pinned repository and all of its PRs.
    _available = "(owner_node=%s OR owner_until IS NULL OR owner_until<=NOW(6))"
    # Fresh inventory binds a canonical public repository to its pinned commit.
    # This path still needs Git, but does not consume the GraphQL quota.
    _without_graphql = (" AND ((raw_location IS NOT NULL AND rights_location IS NOT NULL) OR "
                        "(kind='repo' AND raw_location IS NULL AND rights_location IS NULL AND "
                        "UNIX_TIMESTAMP(NOW(6))-JSON_EXTRACT(boundary_note,'$.inventory.checked_at') "
                        f"BETWEEN 0 AND {INVENTORY_TTL - 1}))")

    def queued_delay(self, ids, *, local_only=False):
        if not ids:
            return None
        row = self.query("SELECT TIMESTAMPDIFF(MICROSECOND,NOW(6),MIN(next_run_at)) AS remaining "
                         "FROM data_candidate JOIN data_source_registry USING(source_id) "
                         "WHERE status='queued' AND item_id IN %s AND " + self._available +
                         (self._without_graphql if local_only else ''),
                         (tuple(ids), self.node_id))[0]
        return None if row['remaining'] is None else row['remaining'] / 1_000_000

    def _sources(self, conditions, args, rotate):
        """Page through eligible sources once, wrapping at the last successful claim."""
        start = self._last_source if rotate else 0
        if args:
            available = 'EXISTS (SELECT 1 FROM data_candidate WHERE source_id=s.source_id AND (' + (
                ' OR '.join(f'({condition})' for condition in conditions)) + ') AND item_id IN %s)'
        else:
            # Scalar probes prevent MySQL from materializing the entire queue for EXISTS.
            available = '(' + ' OR '.join(
                '(SELECT 1 FROM data_candidate FORCE INDEX (source_queue) WHERE source_id=s.source_id '
                f'AND {condition} LIMIT 1)' for condition in conditions) + ')'
        for lower, upper in ((start, None), (0, start)):
            if upper == 0:
                break
            while True:
                # Hints only. A locking join could lock unrelated repositories during a sort.
                hints = self.query(
                    'SELECT s.source_id FROM data_source_registry s WHERE s.source_id>%s AND ' +
                    ('s.source_id<=%s AND ' if upper else '') + self._available +
                    ' AND ' + available + ' ORDER BY s.source_id LIMIT 16',
                    (lower, *((upper,) if upper else ()), self.node_id, *args))
                for hint in hints:
                    lower = hint['source_id']
                    yield lower
                if len(hints) < 16:
                    break

    def claim_batch(self, ids, worker, bundle=True, *, local_only=False, pr_limit=1):
        if ids is not None and not ids:
            return []
        adaptive = pr_limit is None
        if adaptive:
            pr_limit = pr_batch_size()
        if type(pr_limit) is not int or not 1 <= pr_limit <= MAX_PR_BATCH:
            raise ValueError(f'Expected a PR batch size from 1 to {MAX_PR_BATCH}')
        saved = self._without_graphql if local_only else ''
        conditions = ("status='working' AND lease_until<=NOW(6)" + saved,
                      "status='queued' AND next_run_at<=NOW(6)" + saved)
        args = (tuple(ids),) if ids is not None else ()
        rotate = ids is None and bundle
        for source in self._sources(conditions, args, rotate):
            self.conn.begin()
            try:
                locked = self.query('SELECT owner_node FROM data_source_registry WHERE source_id=%s AND ' +
                                    self._available + ' FOR UPDATE SKIP LOCKED', (source, self.node_id))
                if not locked:
                    self.conn.rollback()
                    continue
                # Before the first claim on a populated database there can be active
                # items with no node binding. Never take these away from a live worker.
                if locked[0]['owner_node'] != self.node_id and self.query(
                        "SELECT 1 FROM data_candidate WHERE source_id=%s AND status='working' "
                        "AND lease_until>NOW(6) LIMIT 1", (source,)):
                    self.conn.rollback()
                    continue
                # Fix both leading index columns so LIMIT stops at this source's first ready IDs.
                for condition in conditions:
                    rows = self.query('SELECT item_id,status,kind,raw_location,boundary_note FROM data_candidate ' +
                                      ('' if args else 'FORCE INDEX (source_queue) ') +
                                      'WHERE source_id=%s AND ' + condition + (' AND item_id IN %s' if args else '') +
                                      ' ORDER BY item_id LIMIT %s FOR UPDATE SKIP LOCKED', (source, *args, pr_limit))
                    if rows:
                        break
                if not rows:
                    self.conn.rollback()
                    continue
                if rows[0]['kind'] != 'pr' or rows[0]['raw_location'] is not None:
                    rows = rows[:1]
                elif adaptive:
                    # Decide before creating attempts or extending item leases.
                    rows = rows[:pr_batch_size(rows)]
                items = tuple(r['item_id'] for i, r in enumerate(rows)
                              if i == 0 or (r['kind'] == 'pr' and r['raw_location'] is None))
                if rows[0]['status'] == 'working':
                    self.execute("UPDATE data_collection_attempt SET outcome='interrupted',reason='Lease expired',"
                                 "ended_at=NOW(6) WHERE item_id IN %s AND outcome='working'", (items,))
                self.execute("UPDATE data_candidate SET status='working',worker=%s,attempts=attempts+1,"
                             "lease_until=NOW(6)+INTERVAL 10 MINUTE,reason=NULL WHERE item_id IN %s", (worker, items))
                self.executemany('INSERT INTO data_collection_attempt(item_id,worker) VALUES(%s,%s)',
                                 [(item, worker) for item in items])
                attempts = {r['item_id']: r['attempt_id'] for r in self.query(
                    "SELECT item_id,MAX(attempt_id) attempt_id FROM data_collection_attempt "
                    "WHERE item_id IN %s GROUP BY item_id", (items,))}
                self._extend_source(source)
                claimed = self.items(items)
                for row in claimed:
                    row['attempt_id'] = attempts[row['item_id']]
                self.conn.commit()
                if rotate:
                    self._last_source = source
                return claimed
            except BaseException:
                self.conn.rollback()
                raise
        return []

    def _extend_source(self, source):
        # Called last under the source lock so no item outlives its node lease.
        self.execute('UPDATE data_source_registry SET owner_node=%s,'
                     'owner_until=GREATEST(COALESCE(owner_until,NOW(6)),NOW(6)+INTERVAL 10 MINUTE) '
                     'WHERE source_id=%s', (self.node_id, source))

    def renew(self, rows):
        self.conn.begin()
        try:
            sources = set()
            for row in rows:
                try:
                    self.require_owner(row)
                except TaskOwnershipError:
                    continue
                self.execute('UPDATE data_candidate SET lease_until=NOW(6)+INTERVAL 10 MINUTE WHERE item_id=%s',
                             (row['item_id'],))
                sources.add(row['source_id'])
            for source in sources:
                self._extend_source(source)
            self.conn.commit()
        except BaseException:
            self.conn.rollback()
            raise

    def executemany(self, sql, args):
        with self.conn.cursor() as cur:
            cur.executemany(sql, args)

    def event(self, item_id, check, result, reason, related=None):
        return self.execute('INSERT INTO data_review(item_id,text_id,check_name,result,reason,related_item_id) '
                            'SELECT item_id,text_id,%s,%s,%s,%s FROM data_candidate WHERE item_id=%s',
                            (check, result, reason, related, item_id))

    def require_owner(self, row):
        self.query('SELECT source_id FROM data_source_registry WHERE source_id=%s FOR UPDATE',
                   (row['source_id'],))
        self.query('SELECT i.item_id FROM data_candidate i JOIN data_collection_attempt a USING(item_id) '
                   'WHERE i.item_id=%s AND a.attempt_id=%s FOR UPDATE', (row['item_id'], row['attempt_id']))
        # NOW() is fixed at statement start, even when FOR UPDATE has to wait.
        self.check_fetch_owner(row)

    def check_fetch_owner(self, row):
        """A fresh nonlocking read before I/O. Writes also acquire all three row locks first."""
        current = self.query("SELECT i.status,i.worker,i.attempts,a.outcome,a.worker AS attempt_worker "
                             "FROM data_candidate i JOIN data_collection_attempt a USING(item_id) "
                             "JOIN data_source_registry s USING(source_id) "
                             "WHERE i.source_id=%s AND i.item_id=%s AND a.attempt_id=%s AND s.owner_node=%s "
                             "AND i.lease_until>NOW(6) AND s.owner_until>NOW(6)",
                             (row['source_id'], row['item_id'], row['attempt_id'], self.node_id))
        if not current or current[0] != dict(status='working', worker=row['worker'], attempts=row['attempts'],
                                             outcome='working', attempt_worker=row['worker']):
            raise TaskOwnershipError('Task no longer owned by this attempt')

    def prefetch_prs(self, row, ids, limit=99):
        """Only peek at queued PRs. Git I/O takes place after releasing the source lock."""
        self.conn.begin()
        try:
            self.require_owner(row)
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
        self.conn.begin()
        try:
            self.require_owner(row)
            self.execute('UPDATE data_collection_attempt SET requests=%s,bytes_in=%s,'
                         'boundary_note=COALESCE(%s,boundary_note) WHERE attempt_id=%s',
                         (requests, bytes_in, json.dumps(usage) if usage else None, row['attempt_id']))
            self.conn.commit()
        except BaseException:
            self.conn.rollback()
            raise

    def retain_pr(self, row, *, raw_location, rights_location, expected_bytes, rights_url, boundary_note):
        """Bind both uploads before assembly. Keep the lease, traffic and text state intact."""
        self.conn.begin()
        try:
            self.require_owner(row)
            self.execute('UPDATE data_candidate SET raw_location=%s,rights_location=%s,expected_bytes=%s,'
                         'rights_url=%s,boundary_note=%s WHERE item_id=%s',
                         (raw_location, rights_location, expected_bytes, rights_url, boundary_note, row['item_id']))
            self.execute('UPDATE data_collection_attempt SET raw_key=%s,rights_key=%s,boundary_note=%s '
                         'WHERE attempt_id=%s', (raw_location, rights_location, boundary_note, row['attempt_id']))
            self.conn.commit()
        except BaseException:
            self.conn.rollback()
            raise

    def find_text(self, digest):
        rows = self.query('SELECT * FROM data_text WHERE text_sha256=%s', (digest,))
        return rows[0] if rows else None

    def bind_text(self, plan, *, buffer_signature=True):
        """Called inside the source transaction. Buffers a signature when pending."""
        if not plan:
            return None
        if plan.get('text_id'):
            if buffer_signature and plan.get('sig_blob'):
                row = self.query('SELECT dedup_state FROM data_text WHERE text_id=%s FOR SHARE', (plan['text_id'],))
                if row and row[0].get('dedup_state') == 'pending':
                    self.execute('INSERT IGNORE INTO data_text_signature(text_id,sig_blob) VALUES(%s,%s)',
                                 (plan['text_id'], plan['sig_blob']))
            return plan['text_id']
        try:
            text_id = self.execute('INSERT INTO data_text(text_sha256,text_bytes,line_breaks,token_count,text_location) '
                                   'VALUES(%s,%s,%s,%s,%s)', tuple(plan[k] for k in
                                   ('text_sha256','text_bytes','line_breaks','token_count','text_location')))
        except pymysql.err.IntegrityError as exc:
            if exc.args[0] != 1062:
                raise
            # Current read sees a concurrent winner even under REPEATABLE READ.
            row = self.query('SELECT * FROM data_text WHERE text_sha256=%s FOR SHARE', (plan['text_sha256'],))[0]
            if any(row[k] != plan[k] for k in ('text_bytes','token_count','line_breaks','text_location')):
                raise ValueError('Concurrent final text metadata differs')
            if buffer_signature and plan.get('sig_blob') and row.get('dedup_state') == 'pending':
                self.execute('INSERT IGNORE INTO data_text_signature(text_id,sig_blob) VALUES(%s,%s)',
                             (row['text_id'], plan['sig_blob']))
            return row['text_id']
        if buffer_signature and plan.get('sig_blob'):
            self.execute('INSERT INTO data_text_signature(text_id,sig_blob) VALUES(%s,%s)',
                         (text_id, plan['sig_blob']))
        return text_id

    def finish(self, row, status, reason, *, plan=None, pre_review=None, **fields):
        if fields.keys() - {'raw_location', 'rights_location', 'boundary_note', 'processing_note',
                           'expected_bytes', 'rights_url', 'domain', 'primary_language', 'type',
                           'public_date', 'author'}:
            raise ValueError('Unknown item fields')
        self.conn.begin()
        try:
            self.require_owner(row)
            if plan:
                fields['text_id'] = self.bind_text(plan, buffer_signature=bool(plan.get('sig_blob')))
                self.check_fetch_owner(row)
            assignments = ''.join(f',{key}=%s' for key in fields)
            self.execute('UPDATE data_candidate SET status=%s,reason=%s,lease_until=NULL' + assignments +
                         ' WHERE item_id=%s', (status, reason, *fields.values(), row['item_id']))
            self.execute('UPDATE data_collection_attempt SET outcome=%s,reason=%s,ended_at=NOW(6),'
                         'raw_key=%s,rights_key=%s,boundary_note=COALESCE(%s,boundary_note) WHERE attempt_id=%s',
                         (status, reason, fields.get('raw_location'), fields.get('rights_location'),
                          fields.get('boundary_note'), row['attempt_id']))
            self.event(row['item_id'], 'processing', status, reason)
            if pre_review is not None:
                check_name, outcome, proof = pre_review
                if isinstance(proof, dict):
                    proof = dict(proof, item_id=row['item_id'], text_id=fields.get('text_id'))
                    if plan and plan.get('text_sha256') and not proof.get('text_sha256'):
                        proof['text_sha256'] = plan['text_sha256'].hex()
                    proof_text = json.dumps(proof, ensure_ascii=False)
                else:
                    proof_text = proof
                self.event(row['item_id'], check_name, outcome, proof_text)
            self.conn.commit()
        except BaseException:
            self.conn.rollback()
            raise

    def failed_download_counts(self, rows):
        ids = [r['item_id'] for r in rows if r['attempts'] > 1]
        if not ids:
            return {}
        counts = self.query("SELECT item_id,COUNT(*) AS failures FROM data_collection_attempt "
                            "WHERE outcome='failed' AND item_id IN (" + ','.join(['%s'] * len(ids)) +
                            ") GROUP BY item_id", ids)
        return {r['item_id']: r['failures'] for r in counts}

    def fail_downloads(self, rows, reason, delays, *, deferred=False):
        """Preserve failure evidence when scheduling another attempt."""
        stale = set()
        outcome = 'deferred' if deferred else 'failed'
        self.conn.begin()
        try:
            for row in rows:
                item = row['item_id']
                try:
                    self.require_owner(row)
                except TaskOwnershipError:
                    stale.add(item)
                    continue
                status = 'queued' if delays[item] is not None else 'failed'
                self.execute("UPDATE data_candidate SET status=%s,reason=%s,lease_until=NULL,worker=NULL,"
                             "next_run_at=TIMESTAMPADD(SECOND,%s,NOW(6)) WHERE item_id=%s",
                             (status, reason, delays[item] or 0, item))
                self.execute("UPDATE data_collection_attempt SET outcome=%s,reason=%s,ended_at=NOW(6) "
                             "WHERE attempt_id=%s", (outcome, reason, row['attempt_id']))
                self.event(item, 'processing', outcome, reason)
            self.conn.commit()
            return stale
        except BaseException:
            self.conn.rollback()
            raise

    def retry(self, item_id, reason, worker=None, *, attempt=None):
        self.conn.begin()
        try:
            if worker is not None or attempt is not None:
                if not worker or type(attempt) is not int or attempt < 1:
                    raise ValueError('Recovery requires the stopped worker and its attempt ID')
                rows = self.query('SELECT item_id,source_id,attempts FROM data_candidate WHERE item_id=%s',
                                  (item_id,))
                if not rows:
                    raise ValueError('Unknown recovery item')
                self.require_owner(dict(rows[0], worker=worker, attempt_id=attempt))
                self.execute("UPDATE data_collection_attempt SET outcome='interrupted',reason=%s,ended_at=NOW(6) "
                             "WHERE attempt_id=%s", (reason, attempt))
            elif not self.query("SELECT item_id FROM data_candidate WHERE item_id=%s "
                                "AND status IN ('failed','interrupted') FOR UPDATE", (item_id,)):
                raise ValueError('Retry only failed/interrupted objects')
            self.event(item_id, 'retry', 'queued', reason)
            self.execute("UPDATE data_candidate SET status='queued',worker=NULL,lease_until=NULL,next_run_at=NOW(6),"
                         "reason=%s WHERE item_id=%s", (reason, item_id))
            self.conn.commit()
        except BaseException:
            self.conn.rollback()
            raise
