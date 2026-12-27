"""Real InnoDB interleavings for fact refresh and owned download recovery."""
import json
import os
from hashlib import sha1
from concurrent.futures import ThreadPoolExecutor
from threading import Event
from time import time_ns
import unittest
from unittest.mock import patch

from datacollect.github_native import candidate
from datacollect.store import Store

CUTOFF = '2026-12-01T00:00:00Z'


@unittest.skipUnless(os.getenv('DATACOLLECT_MYSQL_TESTS') == '1' and
                     os.getenv('DATACOLLECT_DB_NAME') == 'datacollect_engine_test', 'Isolated MySQL only')
class DownloadRecoveryRaceTests(unittest.TestCase):
    def setUp(self):
        self.admin = Store()
        self.addCleanup(self.admin.close)
        name = f'datacollect_download_recovery_{time_ns()}'
        self.admin.execute(f'CREATE DATABASE {name} CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci')
        self.addCleanup(self.admin.execute, f'DROP DATABASE {name}')
        self.enterContext(patch.dict(os.environ, DATACOLLECT_DB_NAME=name, DATACOLLECT_GROUPED='0',
            DATACOLLECT_COLLECT_KIND='', DATACOLLECT_MERGED_BEFORE=CUTOFF))
        self.db = Store()
        self.addCleanup(self.db.close)
        self.db.init()

    def seed(self, name='org/source', *, pr=False):
        rows = [dict(candidate(name, sha1(name.encode()).hexdigest()), github_repo_id='R_' + name.split('/')[1])]
        if pr:
            rows.append(dict(candidate(name, number=1), github_repo_id='R_' + name.split('/')[1]))
        ids = self.db.register_group(rows)
        source = self.db.items(ids)[0]['source_id']
        if pr:
            text = self.db.execute("INSERT INTO data_text(text_sha256,winner_item_id,source_id,kind,"
                "primary_language,domain,text_bytes,line_breaks,token_count,text_location,dedup_state,content_status) "
                "VALUES(%s,%s,%s,'repo','Python','Software',100,1,32000,'objects/test','checked','selected')",
                (bytes([source % 256]) * 32, ids[0], source))
            self.db.execute("UPDATE data_candidate SET status='selected',text_id=%s WHERE item_id=%s", (text, ids[0]))
            self.db._meta_set(source, 'pr_inventory', dict(merged_before=CUTOFF, cursor=None, direction='DESC'))
            self.db.execute("UPDATE data_candidate SET boundary_note=JSON_SET(COALESCE(boundary_note,JSON_OBJECT()),"
                "'$.inventory_merged_before',%s) WHERE item_id=%s", (CUTOFF, ids[1]))
        return source, ids

    def test_fact_refresh_serializes_with_real_download_retry(self):
        source, ids = self.seed(pr=True)
        self.db.set_repo_facts(source, merged_prs=41)
        with patch.dict(os.environ, DATACOLLECT_GROUPED='1'):
            row = self.db.claim([ids[1]], 'downloader')
            self.assertIsNotNone(row)
            # Two independent real connections execute the production methods.
            facts, retry = Store(), Store()
            self.addCleanup(facts.close)
            self.addCleanup(retry.close)
            ids_seen = [s.query('SELECT CONNECTION_ID() AS id')[0]['id'] for s in (facts, retry)]
            self.assertNotEqual(*ids_seen)
            aggregated, release, started, finished = Event(), Event(), Event(), Event()
            query = facts.query
            aggregate_rows = []

            def pause_after_aggregate(sql, args=None):
                result = query(sql, args)
                if sql.startswith('SELECT COUNT(CASE WHEN status='):
                    aggregate_rows.append(result)
                    aggregated.set()
                    if not release.wait(10):
                        raise AssertionError('Timed out releasing fact aggregation')
                return result

            def fail():
                started.set()
                result = retry.fail_downloads([row], 'ConnectionError: controlled retry', {row['item_id']: 30})
                finished.set()
                return result

            with ThreadPoolExecutor(max_workers=2) as pool, patch.object(facts, 'query', side_effect=pause_after_aggregate):
                refresh = pool.submit(facts.set_repo_facts, source, merged_prs=42)
                self.assertTrue(aggregated.wait(10))
                failure = pool.submit(fail)
                self.assertTrue(started.wait(10))
                completed_while_aggregation_paused = finished.wait(0.4)
                release.set()
                self.assertEqual(refresh.result(timeout=10), 1)
                self.assertEqual(failure.result(timeout=10), set())
            saved = self.db.items([row['item_id']])[0]
            hints = self.db.query('SELECT queue_state,queue_ready_at,pr_queue_at FROM data_source_registry '
                                  'WHERE source_id=%s', (source,))[0]
            print(json.dumps(dict(real_connection_ids=ids_seen, aggregate=aggregate_rows,
                retry_completed_before_refresh_resumed=completed_while_aggregation_paused,
                candidate={k: saved[k] for k in ('item_id','status','next_run_at','reason','attempts')},
                source=hints), default=str), flush=True)
            self.assertEqual(saved['status'], 'queued')
            self.assertEqual(hints['queue_state'], 'active')
            self.assertEqual(hints['pr_queue_at'], saved['next_run_at'])
            self.assertEqual(hints['queue_ready_at'], saved['next_run_at'])
            self.assertFalse(completed_while_aggregation_paused, 'Retry must wait for the fact refresh source lock')

    def mark(self, source, **identity):
        rows = self.db.query('SELECT repo_meta FROM data_source_registry WHERE source_id=%s', (source,))
        meta = json.loads(rows[0]['repo_meta'] or '{}')
        self.db._meta_set(source, 'source_identity', meta.get('source_identity', {}) | identity)

    def test_mixed_failure_batch_cancels_only_owned_explicitly_excluded_attempts(self):
        rows, ids_by_name = [], {}
        names = ('excluded_retry', 'excluded_final', 'normal_retry', 'normal_final', 'replaced', 'new_owner')
        for name in names:
            source, ids = self.seed('org/' + name)
            row = self.db.claim(ids, 'collector')
            self.assertIsNotNone(row)
            self.db.execute("UPDATE data_candidate SET reason='prior failure',reason_code='old_failure',"
                "last_error='prior failure evidence',raw_location='saved/raw',rights_location='saved/rights',"
                "processing_note=JSON_OBJECT('failed_downloads',3) WHERE item_id=%s", (row['item_id'],))
            ids_by_name[name] = ids[0]
            rows.append(row)
            if name.startswith('excluded'):
                self.mark(source, excluded=True, evidence='confirmed exclusion')
            elif name == 'replaced':
                original = self.db.items(ids)[0]
                replacement = self.db.register(dict(candidate('org/representative',
                    original['url'].rsplit('/', 1)[1]), github_repo_id='R_representative'))
                representative = self.db.items([replacement])[0]['source_id']
                self.db.set_repo_facts(representative, stars=1000)
                meta = json.loads(self.db.query('SELECT repo_meta FROM data_source_registry WHERE source_id=%s',
                    (source,))[0]['repo_meta'])
                self.assertEqual(meta['source_identity']['superseded_by'], representative)
            elif name == 'new_owner':
                # Explicit recovery and a subsequent claim use the same original
                # ID. The stopped collector must never overwrite this attempt.
                self.db.retry(row['item_id'], 'audited recovery', worker=row['worker'], attempt=row['attempts'])
                peer = self.db.claim(ids, 'peer')
                self.assertEqual(peer['attempts'], row['attempts'] + 1)
                self.mark(source, excluded=True)
        before = {r['item_id']: r for r in self.db.items()}
        delays = {row['item_id']: (None if name.endswith('final') else 30) for name, row in zip(names, rows)}
        with patch.object(self.db.conn, 'begin', wraps=self.db.conn.begin) as begin, \
                patch.object(self.db.conn, 'commit', wraps=self.db.conn.commit) as commit:
            stale = self.db.fail_downloads(rows, 'ConnectionError: mixed batch', delays)
        self.assertEqual(begin.call_count, 1)
        self.assertEqual(commit.call_count, 1)
        self.assertEqual(stale, {ids_by_name['new_owner']})
        after = {r['item_id']: r for r in self.db.items()}
        for name in ('excluded_retry', 'excluded_final'):
            item = ids_by_name[name]
            self.assertEqual(after[item]['status'], 'queued')
            self.assertIsNone(after[item]['worker'])
            for field in ('item_id','source_id','attempts','reason','reason_code','last_error',
                          'raw_location','rights_location','next_run_at'):
                self.assertEqual(after[item][field], before[item][field], (name, field))
            note = json.loads(after[item]['processing_note'])
            self.assertEqual(note['failed_downloads'], 3)
            self.assertEqual(note['source_unavailable'], dict(reason='source_excluded', attempt=1))
            hints = self.db.query('SELECT queue_state,queue_ready_at FROM data_source_registry WHERE source_id=%s',
                                  (after[item]['source_id'],))[0]
            self.assertEqual(hints, dict(queue_state='idle', queue_ready_at=None))
        for name in ('normal_retry', 'normal_final', 'replaced'):
            item = ids_by_name[name]
            self.assertEqual(after[item]['status'], 'failed' if name == 'normal_final' else 'queued')
            self.assertEqual(after[item]['reason'], 'ConnectionError: mixed batch')
            self.assertEqual(after[item]['last_error'], 'ConnectionError: mixed batch')
            self.assertEqual(after[item]['attempts'], before[item]['attempts'])
            self.assertEqual(after[item]['raw_location'], before[item]['raw_location'])
            self.assertEqual(after[item]['rights_location'], before[item]['rights_location'])
        new_owner = ids_by_name['new_owner']
        self.assertEqual(after[new_owner], before[new_owner])
        self.assertEqual(self.db.fail_downloads(rows, 'late duplicate callback', delays), set(ids_by_name.values()))
        self.assertEqual(self.db.items(), list(after.values()))

    def test_fact_refresh_keeps_callers_transaction_and_rollback(self):
        source, _ = self.seed(pr=True)
        self.db.set_repo_facts(source, merged_prs=41)
        peer = Store()
        self.addCleanup(peer.close)
        self.db.conn.begin()
        try:
            with patch.dict(os.environ, DATACOLLECT_GROUPED='1'), \
                    patch.object(self.db.conn, 'begin', wraps=self.db.conn.begin) as begin, \
                    patch.object(self.db.conn, 'commit', wraps=self.db.conn.commit) as commit:
                self.db.set_repo_facts(source, merged_prs=42)
            self.assertEqual(begin.call_count, 0)
            self.assertEqual(commit.call_count, 0)
            sql = "SELECT JSON_EXTRACT(repo_meta,'$.merged_prs') AS volume FROM data_source_registry WHERE source_id=%s"
            self.assertEqual(peer.query(sql, (source,))[0]['volume'], '41')
            self.assertEqual(self.db.query(sql, (source,))[0]['volume'], '42')
        finally:
            self.db.conn.rollback()
        self.assertEqual(self.db.query(sql, (source,))[0]['volume'], '41')


if __name__ == '__main__':
    unittest.main()
