"""InnoDB task store for a single physical environment (five-table layout)."""
import json
import os
from socket import gethostname
from datetime import date
from hashlib import sha256
import time
from contextlib import contextmanager
from pathlib import Path

import pymysql

from .objects import Objects, proof_key
from .github_native import INVENTORY_TTL, max_pr_batch, normalize, pr_batch_size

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
        if not initializing and tables == TABLES and self._queue_ddl():
            raise ValueError('Run datacollect init once before starting collection nodes')
        return tables

    def _queue_ddl(self):
        """The five-table schema is fixed; existing installations are not migrated in place."""
        return []

    def init(self):
        present = self.named_tables(initializing=True)
        if present and present != TABLES:
            raise ValueError('Incomplete DataCollect tables; initialize a fresh database or recover missing tables')
        for statement in Path(__file__).with_name('schema.sql').read_text().split(';'):
            if statement.strip():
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
        rows = self.query('SELECT repo_meta FROM data_source_registry WHERE source_id=%s', (source_id,))
        current = json.loads(rows[0]['repo_meta'] or '{}') if rows else {}
        if not isinstance(current, dict):
            current = {}
        if current.get(key) != value:
            current[key] = value
            self.execute('UPDATE data_source_registry SET repo_meta=%s WHERE source_id=%s',
                         (json.dumps(current, ensure_ascii=False), source_id))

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
        self.execute('UPDATE data_source_registry SET github_repo_id=COALESCE(github_repo_id,%s), '
                     'root_commit_sha=COALESCE(root_commit_sha,%s) WHERE source_id=%s',
                     (github_repo_id, root_commit_sha, source_id))

    def _alias_add(self, source_id, project):
        rows = self.query('SELECT repo_meta FROM data_source_registry WHERE source_id=%s', (source_id,))
        current = json.loads(rows[0]['repo_meta'] or '{}') if rows else {}
        aliases = current.get('aliases') if isinstance(current, dict) else None
        aliases = list(aliases) if isinstance(aliases, list) else []
        if project not in aliases:
            aliases.append(project)
            current['aliases'] = aliases
            self.execute('UPDATE data_source_registry SET repo_meta=%s WHERE source_id=%s',
                         (json.dumps(current, ensure_ascii=False), source_id))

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
                'SELECT source_id FROM data_source_registry WHERE channel=%s AND project=%s', (channel, project))
            if existing:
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
            self.query('SELECT source_id FROM data_source_registry WHERE source_id IN %s '
                       'ORDER BY source_id FOR UPDATE', (all_sources,))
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
                        evidence = {k: row['_' + k] for k in ('repository_id', 'pull_counts', 'base_sha', 'head_sha')
                                    if row.get('_' + k)}
                        if evidence:
                            note = json.dumps(evidence)
                    values.append((source, kind, row['native_key'].encode(), row['url'], row.get('rights_url'),
                                   row.get('domain'), row.get('primary_language'), row.get('type'),
                                   row.get('expected_bytes'), digest, note))
                self.executemany(
                    'INSERT IGNORE INTO data_candidate(source_id,kind,native_key,url,rights_url,domain,'
                    'primary_language,type,expected_bytes,native_key_sha256,boundary_note) '
                    'VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)',
                    values)
                for row in self.query(
                        'SELECT source_id,kind,native_key_sha256,native_key,item_id FROM data_candidate '
                        'WHERE (source_id,kind,native_key_sha256) IN %s', (group,)):
                    key = row['source_id'], row['kind'].encode(), row['native_key_sha256']
                    if row['native_key'] != unique[key]['native_key']:
                        raise ValueError('Source digest conflicts with original key')
                    ids[key] = row['item_id']
            if inserted_sources:
                self.execute(
                    "UPDATE data_source_registry SET queue_state='active',"
                    " queue_ready_at=LEAST(COALESCE(queue_ready_at,NOW(6)),NOW(6)) "
                    'WHERE source_id IN %s', (sorted(inserted_sources),))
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
            if row['text_id'] is None and row.get('processing_note'):
                row.update(json.loads(row['processing_note']).get('screened_out', {}))
        return rows

    # ------------------------------------------------------------------ queue + ownership

    _without_graphql = (" AND ((raw_location IS NOT NULL AND rights_location IS NOT NULL) OR "
                        "(kind='repo' AND raw_location IS NULL AND rights_location IS NULL AND "
                        "UNIX_TIMESTAMP(NOW(6))-JSON_EXTRACT(boundary_note,'$.inventory.checked_at') "
                        f"BETWEEN 0 AND {INVENTORY_TTL - 1}))")

    def queued_delay(self, ids, *, local_only=False):
        if not ids:
            return None
        row = self.query(
            "SELECT TIMESTAMPDIFF(MICROSECOND,NOW(6),MIN(next_run_at)) AS remaining "
            "FROM data_candidate WHERE status='queued' AND item_id IN %s" +
            (self._without_graphql if local_only else ''), (tuple(ids),))[0]
        return None if row['remaining'] is None else row['remaining'] / 1_000_000

    def claim(self, ids, worker):
        rows = self.claim_batch(ids, worker, bundle=False)
        return rows[0] if rows else None

    def _ready_sources(self):
        """Yield ready sources in by_shard_queue order with exact keyset pagination."""
        cursor_at, cursor_id = None, 0
        page_size = 32
        while True:
            if cursor_at is None:
                hints = self.query(
                    "SELECT source_id, queue_ready_at FROM data_source_registry FORCE INDEX (by_shard_queue) "
                    "WHERE shard_id=%s AND queue_state='active' AND queue_ready_at<=NOW(6) "
                    "ORDER BY queue_ready_at, source_id LIMIT %s",
                    (self.shard_id, page_size))
            else:
                hints = self.query(
                    "SELECT source_id, queue_ready_at FROM data_source_registry FORCE INDEX (by_shard_queue) "
                    "WHERE shard_id=%s AND queue_state='active' AND queue_ready_at<=NOW(6) "
                    "AND (queue_ready_at>%s OR (queue_ready_at=%s AND source_id>%s)) "
                    "ORDER BY queue_ready_at, source_id LIMIT %s",
                    (self.shard_id, cursor_at, cursor_at, cursor_id, page_size))
            if not hints:
                break
            cursor_at = hints[-1]['queue_ready_at']
            cursor_id = hints[-1]['source_id']
            offset = (self.worker_index + self._last_source) % len(hints) if len(hints) > 1 else 0
            for hint in hints[offset:] + hints[:offset]:
                yield hint['source_id']
            if len(hints) < page_size:
                break

    def _source_pr_yield(self, source_id):
        row = self.query(
            "SELECT COUNT(*) AS finished, "
            "SUM(CASE WHEN status IN ('passed','selected') THEN 1 ELSE 0 END) AS yielded "
            "FROM data_candidate WHERE source_id=%s AND kind='pr' "
            "AND status IN ('passed','selected','needs_review','rejected','quality_rejected','duplicate')",
            (source_id,))[0]
        return int(row['finished'] or 0), int(row['yielded'] or 0)

    def deprioritize_low_yield_sources(self, *, min_finished=8, delay_seconds=3600):
        """Push queued 0%-yield PR sources to the back of by_shard_queue without dropping candidates."""
        if min_finished < 1 or delay_seconds < 1:
            raise ValueError('min_finished and delay_seconds must be positive integers')
        rows = self.query(
            "SELECT c.source_id, COUNT(*) AS finished, "
            "SUM(CASE WHEN c.status IN ('passed','selected') THEN 1 ELSE 0 END) AS yielded "
            "FROM data_candidate c JOIN data_source_registry s ON s.source_id=c.source_id "
            "WHERE c.kind='pr' AND s.queue_state='active' "
            "AND c.status IN ('passed','selected','needs_review','rejected','quality_rejected','duplicate') "
            "GROUP BY c.source_id "
            "HAVING finished >= %s AND yielded = 0",
            (int(min_finished),))
        deprioritized = []
        for row in rows:
            sid = row['source_id']
            self.execute(
                "UPDATE data_source_registry "
                "SET queue_ready_at=GREATEST(COALESCE(queue_ready_at,NOW(6)),TIMESTAMPADD(SECOND,%s,NOW(6))) "
                "WHERE source_id=%s AND queue_state='active'",
                (int(delay_seconds), sid))
            deprioritized.append(sid)
        return deprioritized

    def _refresh_source(self, source):
        """Recompute the active flag and earliest queued due time under the source row lock.

        In-flight ``working`` items are strictly exclusive and never auto-reclaimed, so
        only ``queued`` items keep the repository active in ``by_shard_queue``.
        """
        row = self.query("SELECT COUNT(*) AS queued, MIN(next_run_at) AS ready_at "
                         "FROM data_candidate WHERE source_id=%s AND status='queued'",
                         (source,))[0]
        if not int(row['queued'] or 0):
            self.execute("UPDATE data_source_registry SET queue_state='idle',queue_ready_at=NULL "
                         'WHERE source_id=%s', (source,))
        else:
            ready = row.get('ready_at')
            if os.getenv('DATACOLLECT_SOURCE_YIELD_FEEDBACK', '0') == '1':
                finished, yielded = self._source_pr_yield(source)
                if finished >= 8 and yielded == 0:
                    self.execute(
                        "UPDATE data_source_registry SET queue_state='active',"
                        "queue_ready_at=GREATEST(COALESCE(%s,NOW(6)),TIMESTAMPADD(SECOND,3600,NOW(6))) "
                        'WHERE source_id=%s', (ready, source))
                    return
            self.execute("UPDATE data_source_registry SET queue_state='active',"
                         "queue_ready_at=COALESCE(%s,NOW(6)) WHERE source_id=%s", (ready, source))

    def claim_batch(self, ids, worker, bundle=True, *, local_only=False, pr_limit=1):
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
        explicit = ids is not None
        if explicit:
            sources = [r['source_id'] for r in self.query(
                'SELECT DISTINCT source_id FROM data_candidate WHERE item_id IN %s', (tuple(ids),))]
            source_iter = iter(sources)
        else:
            source_iter = self._ready_sources()
        for source in source_iter:
            self.conn.begin()
            try:
                locked = self.query(
                    'SELECT source_id FROM data_source_registry WHERE source_id=%s FOR UPDATE SKIP LOCKED',
                    (source,))
                if not locked:
                    self.conn.rollback()
                    continue
                sql = ('SELECT item_id,status,kind,raw_location,boundary_note FROM data_candidate ' +
                       ('' if explicit else 'FORCE INDEX (source_queue) ') +
                       'WHERE source_id=%s AND ' + condition +
                       (' AND item_id IN %s' if explicit else '') +
                       ' ORDER BY item_id LIMIT %s FOR UPDATE SKIP LOCKED')
                args = (source, *((tuple(ids),) if explicit else ()), pr_limit)
                rows = self.query(sql, args)
                if not rows:
                    self._refresh_source(source)
                    self.conn.commit()
                    continue
                if rows[0]['kind'] != 'pr' or rows[0]['raw_location'] is not None:
                    rows = rows[:1]
                elif adaptive:
                    rows = rows[:pr_batch_size(rows)]
                items = tuple(r['item_id'] for i, r in enumerate(rows)
                              if i == 0 or (r['kind'] == 'pr' and r['raw_location'] is None))
                self.execute(
                    "UPDATE data_candidate SET status='working',worker=%s,attempts=attempts+1,"
                    "lease_until=NULL,reason=NULL WHERE item_id IN %s",
                    (worker, items))
                attempts = {r['item_id']: r['attempts'] for r in self.query(
                    'SELECT item_id,attempts FROM data_candidate WHERE item_id IN %s', (items,))}
                self._refresh_source(source)
                claimed = self.items(items)
                for row in claimed:
                    row['attempt_id'] = attempts[row['item_id']]
                self.conn.commit()
                if not explicit:
                    self._last_source = source
                return claimed
            except BaseException:
                self.conn.rollback()
                raise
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
        record = dict(at=time.time(), item_id=row['item_id'], worker=row.get('worker'),
                      attempts=row.get('attempts'), requests=int(requests), bytes_in=int(bytes_in),
                      usage=usage or {})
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
            if buffer_signature and plan.get('sig_blob') and existing[0]['dedup_state'] == 'pending' \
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
            if buffer_signature and payload.get('sig_blob') and row_existing['dedup_state'] == 'pending' \
                    and row_existing.get('sig_blob') is None:
                self.execute('UPDATE data_text SET sig_blob=%s WHERE text_id=%s AND dedup_state=%s',
                             (payload['sig_blob'], row_existing['text_id'], 'pending'))
            return row_existing['text_id']

    def _proof(self, plan, pre_review, item_id):
        """Upload content-addressed passed pre-screen proof BEFORE opening the DB transaction."""
        if not pre_review or pre_review[1] != 'passed' or not isinstance(pre_review[2], dict):
            return None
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
                    content_status = 'pending_review'
                # Prefer fields newly passed to finish over the older DB row values.
                info = dict(merged)
                info['item_id'] = row['item_id']
                text_id = self.bind_text(plan, buffer_signature=bool(plan.get('sig_blob')), row=info,
                                         proof=proof_info,
                                         content_status=content_status)
                winner = self.query('SELECT winner_item_id FROM data_text WHERE text_id=%s',
                                    (text_id,))[0]['winner_item_id']
                duplicate = duplicate or winner != row['item_id']
                if proof_info is not None and winner == row['item_id']:
                    self.execute('UPDATE data_text SET proof_location=COALESCE(proof_location,%s),'
                                 'proof_sha256=COALESCE(proof_sha256,%s) WHERE text_id=%s',
                                 (proof_info['location'], proof_info['sha256'], text_id))
                if duplicate:
                    status = 'duplicate'
                    reason = 'Exact duplicate of text ' + str(text_id)
                fields['text_id'] = text_id
            fields.setdefault('reason_code', self._reason_code(status, reason, pre_review))
            if status in ('failed', 'interrupted') and 'last_error' not in fields:
                fields['last_error'] = (reason or '')[:512]
            assignments = ''.join(f',{key}=%s' for key in fields)
            self.execute('UPDATE data_candidate SET status=%s,reason=%s,lease_until=NULL' + assignments +
                         ' WHERE item_id=%s', (status, reason, *fields.values(), row['item_id']))
            self._refresh_source(row['source_id'])
            self.conn.commit()
            return text_id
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
                self._refresh_source(source)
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
            self._refresh_source(rows[0]['source_id'])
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
