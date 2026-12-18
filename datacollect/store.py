"""Small InnoDB task store, connected only through the explicit trial socket."""
import os
import json
from datetime import date
import time
from contextlib import contextmanager
from pathlib import Path

import pymysql

ROOT = Path(__file__).resolve().parent.parent
WORK = ROOT / 'work'

# Fixed mapping for the explicit one-time table-name transition.
TABLE_NAMES = {
    'source': 'data_source_registry',
    'item': 'data_candidate',
    'attempt': 'data_collection_attempt',
    'review': 'data_review',
    'selection': 'data_selection',
    'delivery_batch': 'output_delivery_batch',
    'delivery_item': 'output_delivery_sample',
    'delivery_part': 'output_delivery_part',
}


class TaskOwnershipError(ValueError):
    """A superseded execution cannot publish files or change current item state."""


def runtime_work():
    return Path(os.environ.get('DATACOLLECT_WORK_ROOT', str(WORK))).resolve()


def decode(row):
    return {k: v.decode('utf-8') if isinstance(v, bytes) else v for k, v in row.items()}


class Store:
    def __init__(self):
        names = ('DATACOLLECT_DB_SOCKET', 'DATACOLLECT_DB_USER', 'DATACOLLECT_DB_NAME')
        if any(not os.environ.get(n) for n in names):
            raise ValueError('Explicit DATACOLLECT_DB_SOCKET, DATACOLLECT_DB_USER and DATACOLLECT_DB_NAME required')
        socket = Path(os.environ[names[0]])
        if not socket.is_absolute():
            raise ValueError('Use an absolute path for DATACOLLECT_DB_SOCKET')
        self.database = os.environ[names[2]]
        self.work = runtime_work()
        self.simulation = self.database == 'datacollect_engine_test'
        if self.simulation and not self.work.is_relative_to(WORK / 'engine-test'):
            raise ValueError('Engine test database requires DATACOLLECT_WORK_ROOT under work/engine-test')
        self.conn = pymysql.connect(
            unix_socket=str(socket), user=os.environ[names[1]], database=os.environ[names[2]],
            password=os.environ.get('DATACOLLECT_DB_PASSWORD', ''), charset='utf8mb4',
            cursorclass=pymysql.cursors.DictCursor, autocommit=True,
        )

    def close(self):
        self.conn.close()

    @contextmanager
    def group_lock(self, text_bytes, line_breaks, sample_group):
        scope = 'test' if sample_group == 'test' else 'real'
        name = f'dc:{self.database}:{scope}:{text_bytes}:{line_breaks}'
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
        names = (*TABLE_NAMES, *TABLE_NAMES.values())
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

    def migrate_table_names(self, *, apply=False):
        present = self.named_tables()
        old, new = set(TABLE_NAMES), set(TABLE_NAMES.values())
        if present == new:
            status = 'already_renamed'
        elif present == old:
            status = 'pending'
            if apply:
                # One statement: MySQL either renames the whole set or changes nothing.
                pairs = ', '.join(f'`{before}` TO `{after}`' for before, after in TABLE_NAMES.items())
                self.execute('RENAME TABLE ' + pairs)
                status = 'renamed'
        elif not present:
            raise ValueError('No DataCollect tables found; use init only for a new empty database')
        else:
            raise ValueError('Mixed or incomplete DataCollect tables; no tables changed: '
                             + ', '.join(sorted(present)))
        return dict(status=status, table_names=TABLE_NAMES)

    def init(self):
        present = self.named_tables()
        if present & TABLE_NAMES.keys():
            raise ValueError('Legacy DataCollect tables found; preview migrate-table-names before init')
        if present and present != set(TABLE_NAMES.values()):
            raise ValueError('Incomplete DataCollect tables; recover missing tables before init')
        for statement in Path(__file__).with_name('schema.sql').read_text().split(';'):
            if statement.strip():
                self.execute(statement)
        columns = {r['COLUMN_NAME'] for r in self.query(
            "SELECT COLUMN_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=%s AND TABLE_NAME='data_candidate'",
            (self.database,))}
        for name, definition in (('public_date', 'DATE NULL'), ('author', 'VARCHAR(255) NULL'),
                                 ('vuln_related', 'TINYINT(1) NULL'), ('metadata_note', 'JSON NULL')):
            if name not in columns:
                self.execute(f'ALTER TABLE data_candidate ADD COLUMN {name} {definition}')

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

    def register(self, row, sample_group='pilot'):
        # Binary business keys preserve case and the entire supported native path.
        channel, project, kind, native = (row[k].encode('utf-8') for k in
                                          ('channel', 'project', 'kind', 'native_key'))
        for value, limit in zip((channel, project, kind, native), (64, 512, 64, 2048)):
            if not value or len(value) > limit:
                raise ValueError('Empty or too-long business key; never truncate native paths')
        self.conn.begin()
        try:
            self.execute('INSERT INTO data_source_registry(channel,project) VALUES(%s,%s) '
                         'ON DUPLICATE KEY UPDATE source_id=LAST_INSERT_ID(source_id)', (channel, project))
            source_id = self.query('SELECT source_id FROM data_source_registry WHERE channel=%s AND project=%s',
                                   (channel, project))[0]['source_id']
            fields = ('url', 'rights_url', 'domain', 'primary_language', 'type', 'expected_bytes')
            existing = self.query('SELECT * FROM data_candidate WHERE source_id=%s AND kind=%s AND native_key=%s FOR UPDATE',
                                  (source_id, kind, native))
            values = [row[k] for k in fields]
            values[-1] = int(values[-1])
            if existing:
                old = existing[0]
                if any(old[k] != v for k, v in zip(fields, values)) or old['sample_group'] != sample_group:
                    raise ValueError(f'Existing object {old["item_id"]} has different registration; review explicitly')
                item_id = old['item_id']
            else:
                item_id = self.execute(
                    'INSERT INTO data_candidate(source_id,kind,native_key,url,rights_url,domain,primary_language,type,'
                    'expected_bytes,sample_group) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)',
                    (source_id, kind, native, *values, sample_group))
            self.conn.commit()
            return item_id
        except BaseException:
            self.conn.rollback()
            raise

    def lookup(self, row):
        keys = ('channel', 'project', 'kind', 'native_key')
        result = self.query('SELECT item_id FROM data_candidate JOIN data_source_registry USING (source_id) '
                            'WHERE channel=%s AND project=%s AND kind=%s AND native_key=%s',
                            tuple(row[k].encode('utf-8') for k in keys))
        if not result:
            raise ValueError(f'Object not registered: {row["native_key"]}')
        return result[0]['item_id']

    def items(self, ids=None):
        if ids is not None:
            ids = list(ids)
        where = '' if ids is None else ' WHERE item_id IN (' + ','.join(['%s'] * len(ids)) + ')'
        if ids == []:
            return []
        return self.query('SELECT data_candidate.*,channel,project FROM data_candidate JOIN data_source_registry USING(source_id)' +
                          where + ' ORDER BY item_id', () if ids is None else ids)

    def claim(self, ids, worker):
        if not ids:
            return None
        self.conn.begin()
        try:
            rows = self.query("SELECT item_id FROM data_candidate WHERE status='queued' AND item_id IN (" +
                              ','.join(['%s'] * len(ids)) + ') ORDER BY item_id LIMIT 1 FOR UPDATE SKIP LOCKED', ids)
            if not rows:
                self.conn.commit()
                return None
            item_id = rows[0]['item_id']
            self.execute("UPDATE data_candidate SET status='working',worker=%s,attempts=attempts+1,reason=NULL WHERE item_id=%s",
                         (worker, item_id))
            attempt_id = self.execute('INSERT INTO data_collection_attempt(item_id,worker) VALUES(%s,%s)', (item_id, worker))
            row = self.items([item_id])[0]
            row['attempt_id'] = attempt_id
            self.conn.commit()
            return row
        except BaseException:
            self.conn.rollback()
            raise

    def event(self, item_id, check, result, reason, related=None):
        self.execute('INSERT INTO data_review(item_id,check_name,result,reason,related_item_id) VALUES(%s,%s,%s,%s,%s)',
                     (item_id, check, result, reason, related))

    def require_owner(self, row):
        current = self.query("SELECT i.status,i.worker,i.attempts,a.outcome,a.worker AS attempt_worker "
                             "FROM data_candidate i JOIN data_collection_attempt a USING(item_id) WHERE i.item_id=%s AND a.attempt_id=%s FOR UPDATE",
                             (row['item_id'], row['attempt_id']))
        if not current or current[0] != dict(status='working', worker=row['worker'], attempts=row['attempts'],
                                             outcome='working', attempt_worker=row['worker']):
            raise TaskOwnershipError('Task no longer owned by this attempt')

    def publish(self, row, path, data, boundary=None):
        """Publish a complete file while recovery/claim is excluded by the item row lock."""
        from .pipeline import write_once
        self.conn.begin()
        try:
            self.require_owner(row)
            write_once(Path(path), data)
            if boundary is not None:
                self.execute('UPDATE data_candidate SET raw_location=%s,boundary_note=%s WHERE item_id=%s',
                             (str(path), json.dumps(boundary, ensure_ascii=False), row['item_id']))
            self.conn.commit()
        except BaseException:
            self.conn.rollback()
            raise

    def finish(self, row, status, reason, **fields):
        allowed = {'raw_location', 'text_location', 'boundary_note', 'processing_note', 'text_bytes',
                   'line_breaks', 'token_count', 'duplicate_of'}
        if fields.keys() - allowed:
            raise ValueError('Unknown item fields')
        self.conn.begin()
        try:
            self.require_owner(row)
            assignments = ','.join(f'{key}=%s' for key in fields)
            if assignments:
                assignments = ',' + assignments
            self.execute('UPDATE data_candidate SET status=%s,reason=%s' + assignments + ' WHERE item_id=%s',
                         (status, reason, *fields.values(), row['item_id']))
            self.execute('UPDATE data_collection_attempt SET outcome=%s,reason=%s,ended_at=NOW(6) WHERE attempt_id=%s',
                         (status, reason, row['attempt_id']))
            self.event(row['item_id'], 'processing', status, reason, fields.get('duplicate_of'))
            note = fields.get('processing_note')
            note = json.loads(note) if isinstance(note, str) else note
            if isinstance(note, dict) and note.get('semantic_change_review_required'):
                self.event(row['item_id'], 'semantic_change', 'hold',
                           json.dumps({'processing_note': note}, ensure_ascii=False))
            self.conn.commit()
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
            self.execute("UPDATE data_candidate SET status='queued',worker=NULL,reason=%s WHERE item_id=%s", (reason, item_id))
            self.conn.commit()
        except BaseException:
            self.conn.rollback()
            raise
