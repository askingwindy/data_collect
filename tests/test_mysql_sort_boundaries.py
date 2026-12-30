"""Exercise real SQL with oversized JSON and MySQL's default 256 KiB sort buffer.

These are database fixtures, not collected or deliverable corpus samples. Every
test creates and drops its own database on the explicitly enabled test server.
"""
from contextlib import contextmanager
from hashlib import sha256
import json
import os
import re
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from datacollect import pair_review, repo_groups
from datacollect.github_native import candidate
from datacollect.store import Store
from scripts.discover_github import collected_paths


_CUTOFF = '2026-12-27T00:00:00Z'
_BOUNDARY = json.dumps(dict(inventory_merged_before=_CUTOFF, padding='b' * (2 * 1024 * 1024)))
_PADDING = 'p' * (600 * 1024)
_WIDE = (r'boundary_note|processing_note|repo_meta|hit_summary|raw_location|'
         r'rights_location|native_key|url|reason')


def _nodes(value):
    if isinstance(value, dict):
        yield value
        for child in value.values():
            yield from _nodes(child)
    elif isinstance(value, list):
        for child in value:
            yield from _nodes(child)


def _ordered_wide_projections(sql):
    """Identify wide output at each SELECT's own nesting level, not JSON inputs.

    A scalar CAST(JSON_EXTRACT(...)) may read a wide column without sorting it.
    Conversely, SELECT * over a base table and raw JSON output are wide. This
    small lexer deliberately checks only the SELECT/ORDER shapes under test.
    """
    tokens, depth = [], 0
    for match in re.finditer(r"'(?:''|\\.|[^'])*'|`[^`]*`|[A-Za-z_][\w]*|\S", sql):
        word = match.group()
        if word == ')':
            depth -= 1
        tokens.append((word, depth))
        if word == '(':
            depth += 1
    result = []
    for start, (word, level) in enumerate(tokens):
        if word.upper() != 'SELECT':
            continue
        stop = next((i for i in range(start + 1, len(tokens))
                     if tokens[i][1] < level or
                     (tokens[i][1] == level and tokens[i][0].upper() == 'UNION')), len(tokens))
        source = next((i for i in range(start + 1, stop)
                       if tokens[i][1] == level and tokens[i][0].upper() == 'FROM'), None)
        if source is None or not any(tokens[i][1] == level and tokens[i][0].upper() == 'ORDER'
                                     for i in range(source + 1, stop)):
            continue
        fields, field = [], []
        for token, nesting in tokens[start + 1:source]:
            if token == ',' and nesting == level:
                fields.append(''.join(field))
                field = []
            else:
                field.append(token)
        fields.append(''.join(field))
        for field in fields:
            raw = re.fullmatch(r'(?:\w+\.)?(?:' + _WIDE + r')(?:AS\w+)?', field, re.I)
            unbounded = 'JSON_UNQUOTE(' in field.upper() and 'CAST(' not in field.upper()
            wildcard = re.fullmatch(r'(?:\w+\.)?\*', field)
            base_table = tokens[source + 1][0].lower().startswith('data_')
            if raw or unbounded or (wildcard and base_table):
                result.append(field)
    return result


@unittest.skipUnless(os.getenv('DATACOLLECT_MYSQL_TESTS') == '1' and
                     os.getenv('DATACOLLECT_DB_NAME') == 'datacollect_engine_test',
                     'Isolated MySQL only')
class MySQLSortBoundaryTests(unittest.TestCase):
    def test_balance_shards_wide_metadata_at_default_sort_buffer(self):
        from scripts.balance_repo_shards import SELECT, read_rows
        items = [self.item(f'fixture/shard-{5-n}', wide=False) for n in range(6)]
        for item in items:
            self.db.execute('UPDATE data_source_registry SET repo_meta=%s WHERE source_id=%s',
                            (json.dumps(dict(merged_prs=100, padding='x' * (2 * 1024 * 1024))), item['source_id']))
        with self.plans('balance_repo_shards.read_rows') as plans:
            rows = read_rows(self.db)
        self.assertEqual([r['source_id'] for r in rows], sorted(r['source_id'] for r in rows))
        self.assertEqual(len(rows), 6)
        self.assertTrue(all(len(r['repo_meta']) > 2 * 1024 * 1024 for r in rows))
        # Pin the observed origin-index plan to reproduce the historical wide
        # filesort independently of cost estimates on this tiny fixture.
        old = SELECT.replace('data_source_registry s LEFT', 'data_source_registry s FORCE INDEX (origin) LEFT') + ' ORDER BY s.source_id'
        explain = self.db.query('EXPLAIN ' + old)
        self.assertTrue(any('Using filesort' in (r.get('Extra') or '') for r in explain))
        import pymysql
        with self.assertRaises(pymysql.err.OperationalError) as failed:
            self.db.query(old)
        self.assertEqual(failed.exception.args[0], 1038)

    def setUp(self):
        admin = Store()
        self.addCleanup(admin.close)
        name = f'datacollect_sort_{time.time_ns()}'
        admin.execute(f'CREATE DATABASE {name} CHARACTER SET utf8mb4 COLLATE utf8mb4_bin')
        self.addCleanup(admin.execute, f'DROP DATABASE {name}')
        temporary = tempfile.TemporaryDirectory(prefix='datacollect-sort-')
        self.addCleanup(temporary.cleanup)
        self.enterContext(patch.dict(os.environ, DATACOLLECT_DB_NAME=name,
            DATACOLLECT_WORK_ROOT=temporary.name, DATACOLLECT_OBJECT_STORAGE='local',
            DATACOLLECT_GROUPED='0', DATACOLLECT_COLLECT_KIND='both',
            DATACOLLECT_MERGED_BEFORE=_CUTOFF, DATACOLLECT_PR_PRIORITY='0'))
        self.db = self.connection()
        self.db.init()

    def connection(self):
        db = Store()
        self.addCleanup(db.close)
        db.execute('SET SESSION sort_buffer_size = 262144')
        db.execute('SET SESSION innodb_lock_wait_timeout = 5')
        self.assertEqual(db.query('SELECT @@SESSION.sort_buffer_size AS n')[0]['n'], 262144)
        return db

    @contextmanager
    def plans(self, label, db=None):
        """Capture the actual production calls, execute them, then explain them."""
        db = db or self.db
        original = db.query
        plans = []
        with patch.object(db, 'query', wraps=original) as calls:
            yield plans
        explained = 0
        for recorded in calls.call_args_list:
            sql, *rest = recorded.args
            if not re.match(r'\s*(?:SELECT|WITH)\b', sql, re.I) or not re.search(r'\bFROM\s+data_', sql, re.I):
                continue
            args = rest[0] if rest else recorded.kwargs.get('args')
            plan = json.loads(next(iter(original('EXPLAIN FORMAT=JSON ' + sql, args)[0].values())))
            nodes = list(_nodes(plan))
            filesort = any(node.get('using_filesort') for node in nodes)
            tables = [(node.get('table_name'), node.get('key'), node.get('access_type'))
                      for node in nodes if 'table_name' in node]
            wide = _ordered_wide_projections(sql)
            plans.append((sql, args, tables, filesort))
            print('sort-plan ' + json.dumps(dict(path=label, query=explained,
                  filesort=filesort, tables=tables, ordered_wide=wide), sort_keys=True), flush=True)
            self.assertFalse(filesort and wide,
                f'{label}: filesort carries wide projection {wide}; SQL={sql}')
            # The pair graph must stay narrow even when a tiny fixture happens
            # to persuade this optimizer to use a primary-key ordered scan.
            if label == 'pair_review._settle' and 'ORDER BY task_id' in sql:
                self.assertFalse(wide, 'Pair frontier must lock IDs before reading hit_summary')
            explained += 1
        self.assertGreater(explained, 0, f'{label}: did not execute any production SELECT')

    def item(self, project, number=None, *, status='queued', wide=True, text=False, note=None):
        row = candidate(project, 'a' * 40, number)
        item_id = self.db.register(row)
        processing = dict(padding=_PADDING, screened_out=dict(token_count=32000)) if wide else {}
        if note:
            processing.update(note)
        self.db.execute('UPDATE data_candidate SET status=%s,boundary_note=%s,processing_note=%s '
                        'WHERE item_id=%s',
                        (status, _BOUNDARY if wide else '{}', json.dumps(processing), item_id))
        item = self.db.items([item_id])[0]
        if text:
            body = f'SQL fixture {item_id}'.encode()
            digest = sha256(body).digest()
            item.update(primary_language='Python' if number is None else 'Go', domain='General Library')
            tid = self.db.bind_text(dict(text_sha256=digest, text_location='text/' + digest.hex(),
                text_bytes=len(body), line_breaks=0, token_count=32500), row=item, content_status='selected')
            self.db.execute("UPDATE data_text SET dedup_state='checked' WHERE text_id=%s", (tid,))
            self.db.execute('UPDATE data_candidate SET status=%s,text_id=%s WHERE item_id=%s',
                            (status, tid, item_id))
            item['text_id'] = tid
        return item

    def group(self):
        rows = [self.item('fixture/sort-group', n, status='selected', text=True)
                for n in (None, 1, 2, 3)]
        self.sid = rows[0]['source_id']
        self.db.execute('UPDATE data_source_registry SET repo_meta=%s WHERE source_id=%s',
            (json.dumps(dict(pr_inventory=dict(merged_before=_CUTOFF, exhausted=True))), self.sid))
        return rows

    def test_existing_schema_needs_explicit_index_upgrade(self):
        self.assertTrue(self.db.schema_report()['source_item_index_ready'])
        self.db.execute('ALTER TABLE data_candidate DROP INDEX by_source_item')
        self.assertFalse(self.db.schema_report()['source_item_index_ready'])
        with self.assertRaisesRegex(ValueError, 'by_source_item'):
            self.db.init()
        self.assertFalse(self.db.schema_report()['source_item_index_ready'])

    def test_group_reads_and_candidate_inventory_with_oversized_json(self):
        rows = self.group()
        sizes = self.db.query('SELECT MIN(JSON_STORAGE_SIZE(boundary_note)) AS boundary_bytes,'
            'MIN(JSON_STORAGE_SIZE(processing_note)) AS processing_bytes FROM data_candidate')[0]
        self.assertGreaterEqual(sizes['boundary_bytes'], 2 * 1024 * 1024)
        self.assertGreaterEqual(sizes['processing_bytes'], 600 * 1024)
        for lock in (False, True):
            self.db.conn.begin()
            try:
                with self.plans(f'repo_group_state lock={lock}'):
                    state = self.db.repo_group_state(self.sid, lock=lock)
                    self.assertTrue(state['ready'], state)
                    self.assertEqual(state['item_ids'], [r['item_id'] for r in rows])
                self.db.conn.commit()
            except BaseException:
                self.db.conn.rollback()
                raise
        with self.plans('repo_groups._candidate_rows'):
            found = repo_groups._candidate_rows(self.db)
            self.assertEqual([(r['source_id'], r['item_id']) for r in found],
                             [(self.sid, r['item_id']) for r in rows])
            self.assertEqual({r['merged_before'] for r in found}, {_CUTOFF})

    def test_source_pr_yield_sorts_only_scalar_token_evidence(self):
        statuses = ('passed', 'selected', 'needs_review', 'pending_review',
                    'rejected', 'quality_rejected', 'duplicate')
        for i in range(21):
            row = self.item('fixture/sort-yield', i + 1, status=statuses[i // 3], wide=False)
            self.db.execute('UPDATE data_candidate SET processing_note=%s,'
                'updated_at=TIMESTAMPADD(SECOND,%s,%s) WHERE item_id=%s',
                (json.dumps(dict(padding=_PADDING, screened_out=dict(token_count=32000 if i % 2 == 0 else '32000'))),
                 i, '2026-12-01 00:00:00', row['item_id']))
        with self.plans('Store._source_pr_yield'):
            self.assertEqual(self.db._source_pr_yield(row['source_id'], details=True),
                             dict(finished=20, reached=10, passed=5, pending=6))

    def test_claim_both_lanes_and_commit_refill_page_read_wide_rows(self):
        repo = self.item('fixture/sort-claim')
        pr = self.item('fixture/sort-claim', 1)
        for kind, expected in [('repo', repo), ('pr', pr)]:
            with patch.dict(os.environ, DATACOLLECT_COLLECT_KIND=kind):
                with self.plans('Store.claim ' + kind):
                    claimed = self.db.claim(None, 'sort-' + kind)
                    self.assertEqual(claimed['item_id'], expected['item_id'])
                    self.assertGreaterEqual(len(claimed['boundary_note']), 2 * 1024 * 1024)
        # Replay the existing large candidate through the real publication
        # method; do not call _merge_refill_evidence in isolation.
        with self.plans('Store.commit_refill_page'):
            owner = self.db.claim_refill_source(repo['source_id'], 'sort-refill', direction='DESC')
            self.assertIsNotNone(owner)
            ids = self.db.commit_refill_page(repo['source_id'], 'sort-refill', owner['cursor'],
                [candidate('fixture/sort-claim', 'a' * 40, 1)], None, True, total=1)
            self.assertEqual(ids, [pr['item_id']])

    @patch.dict(os.environ, DATACOLLECT_GROUPED='1', DATACOLLECT_PR_PREFETCH_THRESHOLD='300')
    def test_commit_refill_page_locks_wide_pr_range_without_filesort(self):
        project = 'fixture/refill-range'
        sid = self.item(project, status='selected', wide=False, text=True)['source_id']
        page = [candidate(project, number=n) for n in range(1, 21)]
        original = self.db.register_group(page)
        self.db.execute('UPDATE data_candidate SET boundary_note=%s,processing_note=%s '
                        "WHERE source_id=%s AND kind='pr'",
                        (_BOUNDARY, json.dumps(dict(padding=_PADDING)), sid))
        owner = self.db.claim_refill_source(sid, 'refill-range', direction='DESC')
        self.assertIsNotNone(owner)
        try:
            with self.plans('Store.commit_refill_page wide range') as plans:
                ids = self.db.commit_refill_page(sid, 'refill-range', owner['cursor'],
                                                 page[::-1], None, True, total=len(page))
        finally:
            self.db.release_refill_source(sid, 'refill-range')
        locks = [(args, tables, sort) for sql, args, tables, sort in plans
                 if 'boundary_note' in sql and 'ORDER BY item_id FOR UPDATE' in sql]
        self.assertEqual(len(locks), 1)
        args, tables, filesort = locks[0]
        self.assertCountEqual(args[1], original)
        self.assertIn(('data_candidate', 'PRIMARY', 'range'), tables)
        self.assertFalse(filesort)
        self.assertEqual(ids, original[::-1])
        peer = self.connection()
        rows = peer.query("SELECT item_id,native_key,status,schedule_page,JSON_STORAGE_SIZE(boundary_note) AS bytes, "
                          "JSON_STORAGE_SIZE(processing_note) AS processing_bytes "
                          "FROM data_candidate WHERE source_id=%s AND kind='pr'", (sid,))
        # Check every committed card without asking the verifier to sort wide JSON.
        self.assertCountEqual(
            [(r['item_id'], r['native_key'], r['status'], r['schedule_page']) for r in rows],
            [(i, f'pull/{n}', 'queued', 1) for n, i in enumerate(original, 1)])
        self.assertGreaterEqual(min(r['bytes'] for r in rows), 2 * 1024 * 1024)
        self.assertGreaterEqual(min(r['processing_bytes'] for r in rows), 600 * 1024)
        meta = json.loads(peer.query('SELECT repo_meta FROM data_source_registry WHERE source_id=%s',
                                     (sid,))[0]['repo_meta'])
        inv = meta['pr_inventory']
        self.assertTrue(inv['exhausted'] and inv['coverage_complete'])
        self.assertEqual((inv['desc']['pages'], inv['listed_count'], inv['coverage_total'],
                          meta['pr_schedule']['last_page_size']), (1, 20, 20, 20))
        print('refill-range', dict(ids=ids, page=rows[0]['schedule_page'], listed=inv['listed_count'],
                                   coverage_complete=inv['coverage_complete']), flush=True)

    def test_discover_github_top128_keeps_wide_json_outside_sort(self):
        signals = {1: dict(path_bytes={'keep.go': 64000, 'old.go': 64000, 'reject.go': 64000})}
        for i in range(132):
            path = 'old.go' if i < 4 else 'keep.go'
            status = 'selected' if i % 2 else 'pending_review'
            self.item('fixture/sort-paths', i + 1, status=status, wide=i >= 130, text=True,
                      note=dict(assembly=dict(parts=[dict(role='post-file', path=path)])))
        self.item('fixture/sort-paths', 200, status='rejected', wide=True,
                  note=dict(assembly=dict(parts=[dict(role='post-file', path='reject.go')])))
        with self.plans('discover_github.collected_paths'):
            self.assertEqual(collected_paths(self.db, 'fixture/sort-paths', signals), {'keep.go'})

    def test_pair_review_frontier_locks_ids_before_wide_hit_summary(self):
        rows = self.group()
        for left, right in zip(rows, rows[1:]):
            a, b = left['text_id'], right['text_id']
            digests = self.db.query('SELECT text_sha256 FROM data_text WHERE text_id IN %s '
                                    'ORDER BY text_id', ((a, b),))
            self.db.execute('INSERT INTO data_pair_review_task '
                '(text_id_a,text_id_b,sha_a,sha_b,status,hit_summary) VALUES (%s,%s,%s,%s,%s,%s)',
                (a, b, digests[0]['text_sha256'], digests[1]['text_sha256'], 'verified',
                 json.dumps(dict(history=[], padding=_PADDING))))
        self.db.conn.begin()
        try:
            with self.plans('pair_review._settle'):
                self.assertEqual(pair_review._settle(self.db, [rows[0]['text_id']]), {})
            self.db.conn.commit()
        except BaseException:
            self.db.conn.rollback()
            raise
        self.assertEqual(self.db.query("SELECT COUNT(*) AS n FROM data_pair_review_task WHERE status='done'")[0]['n'], 3)

    def test_two_connections_lock_same_complete_group_without_deadlock(self):
        rows = self.group()
        first, second = self.connection(), self.connection()
        second_id = second.query('SELECT CONNECTION_ID() AS n')[0]['n']
        locked, competing, release = threading.Event(), threading.Event(), threading.Event()
        results, errors = [], []

        def run(db, leader):
            try:
                if not leader:
                    if not locked.wait(5):
                        raise AssertionError('First transaction never acquired group locks')
                    competing.set()
                db.conn.begin()
                state = db.repo_group_state(self.sid, lock=True)
                if leader:
                    locked.set()
                    if not release.wait(5):
                        raise AssertionError('Concurrent reader was never released')
                db.conn.commit()
                results.append(state)
            except BaseException as exc:
                db.conn.rollback()
                errors.append(exc)
                locked.set()

        threads = [threading.Thread(target=run, args=(first, True), daemon=True),
                   threading.Thread(target=run, args=(second, False), daemon=True)]
        for thread in threads:
            thread.start()
        blocked = False
        try:
            self.assertTrue(competing.wait(5), 'Second transaction did not start its lock read')
            deadline = time.monotonic() + 2
            while time.monotonic() < deadline:
                waiting = self.db.query('SELECT trx_state FROM information_schema.INNODB_TRX '
                                        'WHERE trx_mysql_thread_id=%s', (second_id,))
                if waiting and waiting[0]['trx_state'] == 'LOCK WAIT':
                    blocked = True
                    break
                time.sleep(.01)
        finally:
            release.set()
            for thread in threads:
                thread.join(10)
        self.assertTrue(blocked, 'Second connection never waited on the first group transaction')
        self.assertFalse(any(thread.is_alive() for thread in threads), 'Group locking did not finish')
        self.assertEqual(errors, [], f'Concurrent lock=True raised {errors!r}')
        self.assertEqual(len(results), 2)
        for result in results:
            self.assertTrue(result['ready'], result)
            self.assertEqual(result['item_ids'], [r['item_id'] for r in rows])
