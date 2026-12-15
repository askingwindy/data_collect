"""Small InnoDB task store, connected only through the explicit trial socket."""
import os
from pathlib import Path

import pymysql

ROOT = Path(__file__).resolve().parent.parent
WORK = ROOT / 'work'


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
        self.conn = pymysql.connect(
            unix_socket=str(socket), user=os.environ[names[1]], database=os.environ[names[2]],
            password=os.environ.get('DATACOLLECT_DB_PASSWORD', ''), charset='utf8mb4',
            cursorclass=pymysql.cursors.DictCursor, autocommit=True,
        )

    def close(self):
        self.conn.close()

    def query(self, sql, args=()):
        with self.conn.cursor() as cur:
            cur.execute(sql, args)
            return [decode(r) for r in cur.fetchall()]

    def execute(self, sql, args=()):
        with self.conn.cursor() as cur:
            cur.execute(sql, args)
            return cur.lastrowid

    def init(self):
        for statement in Path(__file__).with_name('schema.sql').read_text().split(';'):
            if statement.strip():
                self.execute(statement)

    def register(self, row, sample_group='pilot'):
        # Binary business keys preserve case and the entire supported native path.
        channel, project, kind, native = (row[k].encode('utf-8') for k in
                                          ('channel', 'project', 'kind', 'native_key'))
        for value, limit in zip((channel, project, kind, native), (64, 512, 64, 2048)):
            if not value or len(value) > limit:
                raise ValueError('Empty or too-long business key; never truncate native paths')
        self.conn.begin()
        try:
            self.execute('INSERT INTO source(channel,project) VALUES(%s,%s) '
                         'ON DUPLICATE KEY UPDATE source_id=LAST_INSERT_ID(source_id)', (channel, project))
            source_id = self.query('SELECT source_id FROM source WHERE channel=%s AND project=%s',
                                   (channel, project))[0]['source_id']
            fields = ('url', 'rights_url', 'domain', 'primary_language', 'type', 'expected_bytes')
            existing = self.query('SELECT * FROM item WHERE source_id=%s AND kind=%s AND native_key=%s FOR UPDATE',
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
                    'INSERT INTO item(source_id,kind,native_key,url,rights_url,domain,primary_language,type,'
                    'expected_bytes,sample_group) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)',
                    (source_id, kind, native, *values, sample_group))
            self.conn.commit()
            return item_id
        except BaseException:
            self.conn.rollback()
            raise

    def lookup(self, row):
        keys = ('channel', 'project', 'kind', 'native_key')
        result = self.query('SELECT item_id FROM item JOIN source USING (source_id) '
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
        return self.query('SELECT item.*,channel,project FROM item JOIN source USING(source_id)' +
                          where + ' ORDER BY item_id', () if ids is None else ids)

    def claim(self, ids, worker):
        if not ids:
            return None
        self.conn.begin()
        try:
            rows = self.query("SELECT item_id FROM item WHERE status='queued' AND item_id IN (" +
                              ','.join(['%s'] * len(ids)) + ') ORDER BY item_id LIMIT 1 FOR UPDATE SKIP LOCKED', ids)
            if not rows:
                self.conn.commit()
                return None
            item_id = rows[0]['item_id']
            self.execute("UPDATE item SET status='working',worker=%s,attempts=attempts+1,reason=NULL WHERE item_id=%s",
                         (worker, item_id))
            attempt_id = self.execute('INSERT INTO attempt(item_id,worker) VALUES(%s,%s)', (item_id, worker))
            row = self.items([item_id])[0]
            row['attempt_id'] = attempt_id
            self.conn.commit()
            return row
        except BaseException:
            self.conn.rollback()
            raise

    def event(self, item_id, check, result, reason, related=None):
        self.execute('INSERT INTO review(item_id,check_name,result,reason,related_item_id) VALUES(%s,%s,%s,%s,%s)',
                     (item_id, check, result, reason, related))

    def finish(self, row, status, reason, **fields):
        allowed = {'raw_location', 'text_location', 'boundary_note', 'processing_note', 'text_bytes',
                   'line_breaks', 'token_count', 'duplicate_of'}
        if fields.keys() - allowed:
            raise ValueError('Unknown item fields')
        self.conn.begin()
        try:
            current = self.query(
                "SELECT i.status,i.worker FROM item i JOIN attempt a USING(item_id) "
                "WHERE i.item_id=%s AND a.attempt_id=%s AND a.outcome='working' FOR UPDATE",
                (row['item_id'], row['attempt_id']))
            if not current or current[0] != {'status': 'working', 'worker': row['worker']}:
                raise ValueError('Task no longer owned by this worker')
            assignments = ','.join(f'{key}=%s' for key in fields)
            if assignments:
                assignments = ',' + assignments
            self.execute('UPDATE item SET status=%s,reason=%s' + assignments + ' WHERE item_id=%s',
                         (status, reason, *fields.values(), row['item_id']))
            self.execute('UPDATE attempt SET outcome=%s,reason=%s,ended_at=NOW(6) WHERE attempt_id=%s',
                         (status, reason, row['attempt_id']))
            self.event(row['item_id'], 'processing', status, reason, fields.get('duplicate_of'))
            self.conn.commit()
        except BaseException:
            self.conn.rollback()
            raise

    def retry(self, item_id, reason, worker=None):
        self.conn.begin()
        try:
            row = self.query('SELECT * FROM item WHERE item_id=%s FOR UPDATE', (item_id,))[0]
            if row['status'] == 'working':
                if worker != row['worker']:
                    raise ValueError('Recovery requires the confirmed stopped worker name')
                self.execute("UPDATE attempt SET outcome='interrupted',reason=%s,ended_at=NOW(6) "
                             "WHERE item_id=%s AND outcome='working'", (reason, item_id))
            elif row['status'] not in ('failed', 'interrupted'):
                raise ValueError('Retry only failed/interrupted objects')
            self.event(item_id, 'retry', 'queued', reason)
            self.execute("UPDATE item SET status='queued',worker=NULL,reason=%s WHERE item_id=%s", (reason, item_id))
            self.conn.commit()
        except BaseException:
            self.conn.rollback()
            raise
