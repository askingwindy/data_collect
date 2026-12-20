"""InnoDB task store for a single physical environment."""
import json
import os
from collections import deque
from datetime import date
from hashlib import sha256
import time
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import quote

import pymysql

from .objects import Objects
from .origins import archive_source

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


def runtime_work():
    return Path(os.environ.get('DATACOLLECT_WORK_ROOT', str(WORK))).resolve()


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
            raise ValueError('prod requires RDS TCP and an explicit local working root')
        self.work = runtime_work()
        self.simulation = self.mode == 'dev'
        self._source_turns = deque()
        if self.database == 'datacollect_engine_test' and (
                not self.simulation or not self.work.is_relative_to(WORK / 'engine-test')):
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

    def named_tables(self):
        names = tuple(sorted(TABLES))
        rows = self.query(
            'SELECT TABLE_NAME,TABLE_TYPE,ENGINE, EXISTS(SELECT 1 FROM information_schema.COLUMNS '
            "WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='data_candidate' AND COLUMN_NAME='next_run_at') "
            'AS queue_ready FROM information_schema.TABLES '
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
            tables.add(name)
        return tables

    def init(self):
        present = self.named_tables()
        if present and present != TABLES:
            raise ValueError('Incomplete DataCollect tables; initialize a fresh database or recover missing tables')
        for statement in Path(__file__).with_name('schema.sql').read_text().split(';'):
            if statement.strip():
                self.execute(statement)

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
        """Publish the members of a pinned archive together, before collectors see any new row."""
        self.conn.begin()
        try:
            ids = [self._register(row) for row in rows]
            self.conn.commit()
            return ids
        except BaseException:
            self.conn.rollback()
            raise

    def _register(self, row):
        # Binary business keys preserve case and the entire supported native path.
        channel, project, kind, native = (row[k].encode('utf-8') for k in
                                          ('channel', 'project', 'kind', 'native_key'))
        for value, limit in zip((channel, project, kind, native), (64, 512, 64, 2048)):
            if not value or len(value) > limit:
                raise ValueError('Empty or too-long business key; never truncate native paths')
        digest = sha256(native).digest()
        self.execute('INSERT INTO data_source_registry(channel,project) VALUES(%s,%s) '
                     'ON DUPLICATE KEY UPDATE source_id=LAST_INSERT_ID(source_id)', (channel, project))
        source_id = self.query('SELECT source_id FROM data_source_registry WHERE channel=%s AND project=%s',
                               (channel, project))[0]['source_id']
        fields = ('url', 'rights_url', 'domain', 'primary_language', 'type', 'expected_bytes')
        existing = self.query('SELECT * FROM data_candidate WHERE source_id=%s AND kind=%s AND native_key_sha256=%s FOR UPDATE',
                              (source_id, kind, digest))
        values = [row[k] for k in fields]
        values[-1] = int(values[-1])
        if existing:
            old = existing[0]
            if (old['url'] != row['url'] and old['native_key'] == row['native_key']
                    and all(old[k] == v for k, v in zip(fields[2:], values[2:]))):
                # A registration replay after a crash must not undo a documented fallback.
                change = self.query("SELECT reason FROM data_review WHERE item_id=%s AND "
                                    "check_name='origin_transport' AND result='queued' ORDER BY review_id DESC LIMIT 1",
                                    (old['item_id'],))
                if change:
                    proof = json.loads(change[0]['reason'])
                    if all(proof.get('previous_' + k) == row[k] and proof.get(k) == old[k]
                           for k in ('url', 'rights_url')):
                        return old['item_id']
            if any(old[k] != v for k, v in zip(fields, values)) or old['native_key'] != row['native_key']:
                raise ValueError(f'Existing object {old["item_id"]} has different registration; review explicitly')
            item_id = old['item_id']
        else:
            item_id = self.execute(
                'INSERT INTO data_candidate(source_id,kind,native_key,url,rights_url,domain,primary_language,type,'
                'expected_bytes,native_key_sha256) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)',
                (source_id, kind, native, *values, digest))
            if row.get('_api_archive'):
                self.event(item_id, 'origin_plan', 'api_archive', row['url'])
        return item_id

    def lookup(self, row):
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
        rows = self.query('SELECT c.*,channel,project,t.text_location,t.text_bytes,t.line_breaks,t.token_count,'
                          't.text_sha256,t.dedup_state,t.content_status FROM data_candidate c '
                          'JOIN data_source_registry USING(source_id) LEFT JOIN data_text t USING(text_id)' +
                          where + ' ORDER BY c.item_id', ids or ())
        for row in rows:
            if row['text_id'] is None and row['processing_note']:
                row.update(json.loads(row['processing_note']).get('screened_out', {}))
        return rows

    def claim(self, ids, worker):
        rows = self.claim_batch(ids, worker, bundle=False)
        return rows[0] if rows else None

    def queued_delay(self, ids):
        if not ids:
            return None
        row = self.query("SELECT TIMESTAMPDIFF(MICROSECOND,NOW(6),MIN(next_run_at)) AS remaining "
                         "FROM data_candidate WHERE status='queued' AND item_id IN (" +
                         ','.join(['%s'] * len(ids)) + ')', ids)[0]
        return None if row['remaining'] is None else row['remaining'] / 1_000_000

    def _next_source(self, ready):
        # Hints only. No ownership or item reservation outside the locking transaction.
        if not self._source_turns:
            projects = self.query("SELECT source_id, MIN(item_id) AS first_item FROM data_candidate WHERE "
                                  + ready + " GROUP BY source_id ORDER BY first_item")
            self._source_turns.extend(p['source_id'] for p in projects)
        return self._source_turns.popleft() if self._source_turns else None

    def claim_batch(self, ids, worker, bundle=True):
        if ids is not None and not ids:
            return []
        scope = '1' if ids is None else 'item_id IN (' + ','.join(['%s'] * len(ids)) + ')'
        ids = ids or ()
        ready = "((status='queued' AND next_run_at<=NOW(6)) OR (status='working' AND lease_until<NOW(6)))"
        rotate = scope == '1' and bundle
        while True:
            source = self._next_source(ready) if rotate else None
            if rotate and source is None:
                return []
            where = 'source_id=%s' if rotate else scope
            self.conn.begin()
            try:
                rows = self.query('SELECT item_id,url,status,source_id FROM data_candidate WHERE ' + ready + ' AND ' + where +
                                  ' ORDER BY item_id LIMIT 1 FOR UPDATE SKIP LOCKED', (source,) if rotate else ids)
                if not rows:
                    self.conn.commit()
                    if rotate and self._source_turns:
                        continue
                    if rotate:
                        # All hints were stale or locked. Try the ordinary queue once.
                        rotate = False
                        continue
                    return []
                first = rows[0]
                if bundle and first['url'].startswith('https://codeload.github.com/'):
                    # Re-lock the entire fixed archive in item order, so competing
                    # workers cannot split it by skipping one another's locked rows.
                    self.conn.rollback()
                    self.conn.begin()
                    rows = self.query('SELECT item_id,status FROM data_candidate WHERE ' + ready + ' AND ' + scope +
                                      " AND source_id=%s AND BINARY SUBSTRING_INDEX(url,'#',1)=%s ORDER BY item_id FOR UPDATE",
                                      (*ids, first['source_id'], first['url'].split('#')[0]))
                    if not rows:
                        # Another worker claimed this archive between rollback and re-lock; try the next ready object.
                        self.conn.commit()
                        continue
                attempts = {}
                for entry in rows:
                    item = entry['item_id']
                    if entry['status'] == 'working':
                        self.execute("UPDATE data_collection_attempt SET outcome='interrupted',reason='Lease expired',"
                                 "ended_at=NOW(6) WHERE item_id=%s AND outcome='working'", (item,))
                    self.execute("UPDATE data_candidate SET status='working',worker=%s,attempts=attempts+1,"
                                 "lease_until=NOW(6)+INTERVAL 10 MINUTE,reason=NULL WHERE item_id=%s", (worker, item))
                    attempts[item] = self.execute('INSERT INTO data_collection_attempt(item_id,worker) VALUES(%s,%s)',
                                                  (item, worker))
                claimed = self.items(attempts)
                for row in claimed:
                    row['attempt_id'] = attempts[row['item_id']]
                self.conn.commit()
                return claimed
            except BaseException:
                self.conn.rollback()
                raise

    def renew(self, rows):
        self.executemany("UPDATE data_candidate SET lease_until=NOW(6)+INTERVAL 10 MINUTE "
                         "WHERE item_id=%s AND worker=%s AND attempts=%s AND status='working'",
                         [(r['item_id'], r['worker'], r['attempts']) for r in rows])

    def executemany(self, sql, args):
        with self.conn.cursor() as cur:
            cur.executemany(sql, args)

    def event(self, item_id, check, result, reason, related=None):
        return self.execute('INSERT INTO data_review(item_id,text_id,check_name,result,reason,related_item_id) '
                            'SELECT item_id,text_id,%s,%s,%s,%s FROM data_candidate WHERE item_id=%s',
                            (check, result, reason, related, item_id))

    def require_owner(self, row):
        current = self.query("SELECT i.status,i.worker,i.attempts,a.outcome,a.worker AS attempt_worker "
                             "FROM data_candidate i JOIN data_collection_attempt a USING(item_id) WHERE i.item_id=%s AND a.attempt_id=%s FOR UPDATE",
                             (row['item_id'], row['attempt_id']))
        if not current or current[0] != dict(status='working', worker=row['worker'], attempts=row['attempts'],
                                             outcome='working', attempt_worker=row['worker']):
            raise TaskOwnershipError('Task no longer owned by this attempt')

    def find_text(self, digest):
        rows = self.query('SELECT * FROM data_text WHERE text_sha256=%s', (digest,))
        return rows[0] if rows else None

    def bind_text(self, plan):
        """Called inside the source transaction. Only the unique-key winner buffers a signature."""
        if not plan:
            return None
        if plan.get('text_id'):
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
            return row['text_id']
        self.execute('INSERT INTO data_text_signature(text_id,sig_blob) VALUES(%s,%s)', (text_id, plan['sig_blob']))
        return text_id

    def finish(self, row, status, reason, *, plan=None, **fields):
        if fields.keys() - {'raw_location', 'rights_location', 'boundary_note', 'processing_note'}:
            raise ValueError('Unknown item fields')
        self.conn.begin()
        try:
            self.require_owner(row)
            if plan:
                fields['text_id'] = self.bind_text(plan)
            assignments = ''.join(f',{key}=%s' for key in fields)
            self.execute('UPDATE data_candidate SET status=%s,reason=%s,lease_until=NULL' + assignments +
                         ' WHERE item_id=%s', (status, reason, *fields.values(), row['item_id']))
            self.execute('UPDATE data_collection_attempt SET outcome=%s,reason=%s,ended_at=NOW(6),'
                         'raw_key=%s,rights_key=%s,boundary_note=COALESCE(%s,boundary_note) WHERE attempt_id=%s',
                         (status, reason, fields.get('raw_location'), fields.get('rights_location'),
                          fields.get('boundary_note'), row['attempt_id']))
            self.event(row['item_id'], 'processing', status, reason)
            note = json.loads(fields.get('processing_note') or '{}')
            if note.get('semantic_change_review_required'):
                self.event(row['item_id'], 'semantic_change', 'hold',
                           json.dumps({'processing_note': note}, ensure_ascii=False))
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

    def _fallback_to_raw(self, row, reason):
        """Only a failed automatic Git-tree export may return to the measured blob."""
        if (reason not in (
                'ValueError: Compressed archive exceeds the transport bound',
                'ValueError: Expanded tar exceeds the transport bound',
                'ValueError: Archive root does not match the pinned repository',
                'ValueError: Missing, repeated or wrong-sized archive member',
                'ValueError: Invalid archive rights witness')
                or row.get('raw_location') or row.get('rights_location') or row.get('_retained')
                or not row['url'].startswith('https://codeload.github.com/')):
            return False
        original = self.query("SELECT reason FROM data_review WHERE item_id=%s AND "
                              "check_name='origin_plan' AND result='api_archive' LIMIT 1", (row['item_id'],))
        if not original or original[0]['reason'] != row['url']:
            return False
        base, key, witness = archive_source(row)
        commit = base.rsplit('/', 1)[1]
        project = row['project']
        proof = dict(project=project, native_key=key, expected_bytes=row['expected_bytes'],
                     witness=witness, commit=commit, tree_source='api',
                     attempt_id=row['attempt_id'], failure=reason,
                     previous_url=row['url'], previous_rights_url=row['rights_url'],
                     url=f'https://raw.githubusercontent.com/{project}/{commit}/{quote(key)}',
                     rights_url=f'https://github.com/{project}/blob/{commit}/{quote(witness)}')
        self.execute('UPDATE data_candidate SET url=%s,rights_url=%s WHERE item_id=%s',
                     (proof['url'], proof['rights_url'], row['item_id']))
        self.event(row['item_id'], 'origin_transport', 'queued', json.dumps(proof, ensure_ascii=False))
        return True

    def fail_downloads(self, rows, reason, delays, *, deferred=False):
        """Close failed attempts together. One database deadline keeps an archive intact."""
        stale = set()
        outcome = 'deferred' if deferred else 'failed'
        self.conn.begin()
        try:
            delay = max((d for d in delays.values() if d is not None), default=0)
            due = self.query('SELECT TIMESTAMPADD(SECOND,%s,NOW(6)) AS due', (delay,))[0]['due']
            for row in rows:
                item = row['item_id']
                try:
                    self.require_owner(row)
                except TaskOwnershipError:
                    stale.add(item)
                    continue
                switched = not deferred and self._fallback_to_raw(row, reason)
                status = 'queued' if switched or delays[item] is not None else 'failed'
                self.execute("UPDATE data_candidate SET status=%s,reason=%s,lease_until=NULL,worker=NULL,"
                             "next_run_at=%s WHERE item_id=%s", (status, reason, due, item))
                self.execute("UPDATE data_collection_attempt SET outcome=%s,reason=%s,ended_at=NOW(6) "
                             "WHERE attempt_id=%s", (outcome, reason, row['attempt_id']))
                self.event(item, 'processing', outcome, reason)
            self.conn.commit()
            return stale
        except BaseException:
            self.conn.rollback()
            raise

    def retry(self, item_id, reason, worker=None):
        self.conn.begin()
        try:
            row = self.query('SELECT * FROM data_candidate WHERE item_id=%s FOR UPDATE', (item_id,))[0]
            if row['status'] == 'working':
                if worker != row['worker']:
                    raise ValueError('Recovery requires the confirmed stopped worker name')
                self.execute("UPDATE data_collection_attempt SET outcome='interrupted',reason=%s,ended_at=NOW(6) "
                             "WHERE item_id=%s AND outcome='working'", (reason, item_id))
            elif row['status'] not in ('failed', 'interrupted'):
                raise ValueError('Retry only failed/interrupted objects')
            self.event(item_id, 'retry', 'queued', reason)
            self.execute("UPDATE data_candidate SET status='queued',worker=NULL,lease_until=NULL,next_run_at=NOW(6),"
                         "reason=%s WHERE item_id=%s", (reason, item_id))
            self.conn.commit()
        except BaseException:
            self.conn.rollback()
            raise
