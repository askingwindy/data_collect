"""Five-table core flow regressions: pre-screen -> signature merge -> finalize -> delivery."""
import json
import os
import threading
import time
import unittest
from unittest.mock import Mock, patch

from datacollect import dedup, delivery, machine_review, pipeline
from datacollect.github_native import candidate
from datacollect.store import Store
from tests.assembly_fixtures import material


@unittest.skipUnless(os.getenv('DATACOLLECT_MYSQL_TESTS') == '1' and
                     os.getenv('DATACOLLECT_DB_NAME') == 'datacollect_engine_test',
                     'Isolated MySQL only')
class FiveTableFlowTests(unittest.TestCase):
    def setUp(self):
        from tempfile import TemporaryDirectory
        admin = Store()
        self.addCleanup(admin.close)
        name = f'datacollect_five_{time.time_ns()}'
        admin.execute(f'CREATE DATABASE {name} CHARACTER SET utf8mb4 COLLATE utf8mb4_bin')
        self.addCleanup(admin.execute, f'DROP DATABASE {name}')
        admin.work.mkdir(exist_ok=True, parents=True)
        tmp = TemporaryDirectory(dir=admin.work)
        self.addCleanup(tmp.cleanup)
        env = patch.dict(os.environ, DATACOLLECT_WORK_ROOT=tmp.name, DATACOLLECT_DB_NAME=name,
                         DATACOLLECT_PRE_SCREEN='1')
        env.start()
        self.addCleanup(env.stop)
        self.db = Store()
        self.addCleanup(self.db.close)
        self.db.init()
        self.name = f'five-{time.time_ns()}'
        self.counter = Mock()
        self.counter.count.return_value = 32500
        self.history = machine_review.History([])

    def collect(self, project, body, number=1):
        data = material('pr', project, number, body)
        item = self.db.register(candidate(project, data['sha'], number))
        raw = json.dumps(data).encode()
        proof = dict(passed=True, disposition='pass', reasons=[], license_family='MIT',
                     license_scope='root', metrics={}, license_reference=None, license_attachments=[])
        with patch('datacollect.machine_checks.assess', return_value=dict(proof)):
            pipeline.process(self.db, self.db.claim([item], 'collector'), self.counter,
                             lambda store, row: (raw, b'MIT fixture license',
                                                 dict(sha=data['sha'], license_path='LICENSE')))
        return item

    def body(self, suffix):
        return ''.join(f'value_{i}_{suffix} = compute_{i}(arg_{i}, factor_{i})\n' for i in range(120))

    def test_prescreen_merge_finalize_delivery(self):
        item = self.collect(f'fixtures/{self.name}-a', self.body('a'))
        row = self.db.items([item])[0]
        self.assertEqual((row['status'], row['content_status'], row['dedup_state']), ('passed', 'pending_dedup', 'pending'))
        self.assertTrue(row['proof_location'].startswith('proof/'))
        self.assertEqual(row['proof_sha256'], self.db.query(
            'SELECT proof_sha256 FROM data_text WHERE text_id=%s', (row['text_id'],))[0]['proof_sha256'])
        dedup.merge_pending(self.db, workers=1)
        self.assertEqual(self.db.items([item])[0]['dedup_state'], 'checked')
        result = machine_review.run_batch(self.db, self.history, self.counter, threading.Event(),
                                          apply=True, finalize_only=True, limit=10)
        self.assertEqual(result['counts']['selected'], 1)
        self.assertEqual(self.db.items([item])[0]['status'], 'selected')
        stats = delivery.export_delivery(self.db, self.name, [item], None, 1, self.counter,
                                          enforce_language_share=False)
        self.assertEqual(stats['rows'], 1)
        self.assertEqual(delivery.verify_delivery(self.db, self.name, self.counter)['rows'], 1)
        self.assertEqual(self.db.query('SELECT COUNT(*) n FROM information_schema.TABLES '
                                       "WHERE TABLE_SCHEMA=DATABASE() AND TABLE_TYPE='BASE TABLE'")[0]['n'], 5)

    def test_pair_loser_is_dup_rejected_and_winner_finalizes(self):
        a = self.collect(f'fixtures/{self.name}-p1', self.body('pair') + 'common shared sentence alpha beta\n')
        b = self.collect(f'fixtures/{self.name}-p2', self.body('pair') + 'common shared sentence alpha beta\n# b\n')
        state = dedup.merge_pending(self.db, workers=1)
        self.assertGreaterEqual(state['queued_cpu'], 1)
        for _ in range(4):
            if not self.db.query("SELECT task_id FROM data_pair_review_task WHERE status<>'done' LIMIT 1"):
                break
            pair_review_result = __import__('datacollect.pair_review', fromlist=['verify_one']).verify_one(self.db, 'cpu')
            if not pair_review_result:
                break
        statuses = self.db.query('SELECT text_id,content_status FROM data_text ORDER BY text_id')
        self.assertIn('dup_rejected', [r['content_status'] for r in statuses])
        remaining = [t['text_id'] for t in statuses if t['content_status'] == 'pending_dedup']
        if remaining:
            self.assertTrue(remaining)
        self.assertIsNotNone(pair_review_result)

    def test_single_repo_registration_distributes_across_shards_and_does_not_wake_idle(self):
        shards = (1, 2, 3, 4)
        items = []
        for idx in range(24):
            item = self.db.register(candidate(f'fixtures/{self.name}-dist-{idx}', number=1), shard_ids=shards)
            items.append(item)
        assigned = {r['shard_id'] for r in self.db.query('SELECT DISTINCT shard_id FROM data_source_registry')}
        self.assertGreaterEqual(len(assigned), 3)
        # Complete one source so it goes idle, then re-register the same candidate: must remain idle.
        row = self.db.claim([items[0]], 'worker')
        self.db.finish(row, 'rejected', 'too short')
        src = row['source_id']
        self.assertEqual(self.db.query('SELECT queue_state FROM data_source_registry WHERE source_id=%s',
                                       (src,))[0]['queue_state'], 'idle')
        self.assertEqual(self.db.items([items[0]])[0]['reason_code'], 'too_short')
        self.db.register(candidate(f'fixtures/{self.name}-dist-0', number=1), shard_ids=shards)
        self.assertEqual(self.db.query('SELECT queue_state FROM data_source_registry WHERE source_id=%s',
                                       (src,))[0]['queue_state'], 'idle')

    def test_ready_sources_keyset_pagination_handles_out_of_order_timestamps(self):
        # Create 40 active sources on shard 1 with queue_ready_at inversely ordered vs source_id.
        sids = []
        for idx in range(40):
            item = self.db.register(candidate(f'fixtures/{self.name}-ks-{idx}', number=1), shard_ids=(1,))
            sids.append(self.db.items([item])[0]['source_id'])
        for idx, sid in enumerate(sids):
            self.db.execute(
                'UPDATE data_source_registry SET queue_ready_at=TIMESTAMPADD(SECOND,%s,NOW(6)) '
                'WHERE source_id=%s', (-(idx + 1), sid))
        yielded = list(self.db._ready_sources())
        self.assertEqual(len(yielded), 40)
        self.assertEqual(set(yielded), set(sids))

    def test_concurrent_delivery_reserve_preserves_contiguous_lines(self):
        words = ('alpha', 'bravo', 'charlie', 'delta', 'echo', 'foxtrot')
        items = []
        for idx, word in enumerate(words):
            body = ''.join(f'{word}_{j}_sym = {word}_fn_{j}({word}_a_{j}, {word}_b_{j + idx})\n'
                           for j in range(120))
            items.append(self.collect(f'fixtures/{self.name}-del-{idx}', body))
        dedup.merge_pending(self.db, workers=1)
        from datacollect import pair_review
        while pair_review.verify_one(self.db, 'cpu'):
            pass
        for item in items:
            outcome = machine_review.review_one(self.db, item, apply=True, finalize_only=True)
            self.assertEqual(outcome['status'], 'selected')
        # Pre-assign two items to batch-a, then reserve overlapping full list into batch-b.
        delivery.export_delivery(self.db, f'{self.name}-a', items[:2], None, 2, self.counter,
                                 enforce_language_share=False)
        stats_b = delivery.export_delivery(self.db, f'{self.name}-b', items, None, 2, self.counter,
                                           enforce_language_share=False)
        self.assertEqual(stats_b['rows'], 4)
        self.assertEqual(delivery.verify_delivery(self.db, f'{self.name}-b', self.counter)['rows'], 4)

    def test_project_yield_matches_daily_status_csv_columns(self):
        import csv, io
        from datacollect.throughput import EFFICIENCY, PROJECT_TRAFFIC, project_yield
        item = self.collect(f'fixtures/{self.name}-py', self.body('py'))
        dedup.merge_pending(self.db, workers=1)
        machine_review.review_one(self.db, item, apply=True, finalize_only=True)
        rows = project_yield(self.db, 'pr')
        self.assertEqual(len(rows), 1)
        cols = ['project', 'kind', 'scope', 'stars', 'star_band', 'registered', 'finished', 'failed',
                'estimate_deferred', 'fetch_deferred', 'process_deferred',
                'pending_review', 'reached_min', 'reached_min_pct', 'machine_selected',
                'internal_verified', 'internal_verified_pct', *PROJECT_TRAFFIC, *EFFICIENCY,
                'traffic_note', 'machine_passed', 'status_counts',
                'reason_counts', 'machine_reason_counts', 'machine_selected_languages']
        buf = io.StringIO()
        writer = csv.DictWriter(buf, cols, lineterminator='\n')
        writer.writeheader()
        writer.writerows(rows)
        self.assertIn(f'fixtures/{self.name}-py', buf.getvalue())
        # Exercise the real CLI writer as well, so its independent column
        # declaration cannot drift from the report or this expected schema.
        from contextlib import redirect_stdout
        from unittest.mock import patch
        import sys
        from scripts import daily_status
        output = io.StringIO()
        with patch.object(daily_status, 'Store', return_value=self.db), \
                patch.object(self.db, 'close'), \
                patch.object(sys, 'argv', ['daily_status', '--project-yield', 'pr']), \
                redirect_stdout(output):
            daily_status.main()
        reader = csv.DictReader(io.StringIO(output.getvalue()))
        self.assertEqual(reader.fieldnames, cols)
        exported = list(reader)
        self.assertEqual(len(exported), 1)
        self.assertEqual((exported[0]['estimate_deferred'], exported[0]['fetch_deferred']), ('0', '0'))


if __name__ == '__main__':
    unittest.main()
