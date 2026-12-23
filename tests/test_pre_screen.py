"""Collector-side pre-screening and central zero-ScanCode finalize-only tests."""
import json
import os
from tempfile import TemporaryDirectory
import threading
import time
import unittest
from unittest.mock import Mock, patch

from datacollect import dedup, machine_review, pipeline, supply_report
from datacollect.github_native import candidate
from datacollect.store import Store
from tests.assembly_fixtures import material


@unittest.skipUnless(
    os.getenv('DATACOLLECT_MYSQL_TESTS') == '1' and os.getenv('DATACOLLECT_DB_NAME') == 'datacollect_engine_test',
    'Isolated MySQL only',
)
class PreScreenTests(unittest.TestCase):
    def setUp(self):
        admin = Store()
        self.addCleanup(admin.close)
        name = f'datacollect_prescreen_{time.time_ns()}'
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
        self.body = ''.join(f'value_{i} = compute_{i}(arg_{i}, factor_{i})\n' for i in range(110))
        self.counter = Mock(count=lambda text: 32500)

    def _collect(self, project, number, proof, *, body=None):
        data = material('pr' if number else 'repo', project, number or 42, body or self.body)
        item = self.db.register(candidate(project, data['sha'], number))
        raw = json.dumps(data).encode()
        claimed = self.db.claim([item], 'collector-a')
        with patch('datacollect.machine_checks.assess', return_value=dict(proof)) as assess_mock:
            pipeline.process(
                self.db, claimed, self.counter,
                lambda store, row: (raw, b'MIT fixture license', dict(sha=data['sha'], license_path='LICENSE')),
            )
        return item, self.db.items([item])[0], assess_mock

    def test_three_branches_and_signature_gating(self):
        passed_proof = dict(passed=True, disposition='pass', reasons=[], license_family='MIT',
                            license_scope='root', metrics={}, license_reference=None, license_attachments=[])
        rejected_proof = dict(passed=False, disposition='reject', reasons=['prohibited_license'],
                              license_family=None, license_scope='root', metrics={},
                              license_reference=None, license_attachments=[])
        deferred_proof = dict(passed=False, disposition='review', reasons=['additional_license_review'],
                              license_family='MIT', license_scope='multiple', metrics={},
                              license_reference=None, license_attachments=[])

        i_pass, r_pass, _ = self._collect('org/a', 1, passed_proof)
        i_rej, r_rej, _ = self._collect('org/b', 2, rejected_proof, body=self.body + '# rej\n')
        i_def, r_def, _ = self._collect('org/c', 3, deferred_proof, body=self.body + '# def\n')

        self.assertEqual(r_pass['status'], 'pending_review')
        self.assertEqual(r_rej['status'], 'quality_rejected')
        self.assertEqual(r_def['status'], 'pending_review')
        self.assertEqual(r_def['reason'], 'machine_screen: needs_review')

        # Default mode: ONLY passed writes raw/, rights/, text/ and data_text/data_text_signature.
        self.assertIsNotNone(r_pass['raw_location'])
        self.assertIsNotNone(r_pass['text_id'])
        self.assertIsNone(r_rej['raw_location'])
        self.assertIsNone(r_rej['rights_location'])
        self.assertIsNone(r_rej['text_id'])
        self.assertIsNone(r_def['raw_location'])
        self.assertIsNone(r_def['rights_location'])
        self.assertIsNone(r_def['text_id'])

        # Rejected/deferred retain boundary_note hashes and token_count in processing_note.
        self.assertIn('raw_sha256', json.loads(r_rej['boundary_note']))
        self.assertEqual(json.loads(r_rej['processing_note'])['screened_out']['token_count'], 32500)
        self.assertEqual(json.loads(r_def['processing_note'])['screened_out']['token_count'], 32500)

        note_pass = json.loads(r_pass['processing_note'])
        self.assertIn('pre_screen_s', note_pass['stage_metrics'])

        sig_ids = {r['text_id'] for r in self.db.query('SELECT text_id FROM data_text_signature')}
        self.assertEqual(sig_ids, {r_pass['text_id']})

        reviews = {r['item_id']: (r['check_name'], r['result'])
                   for r in self.db.query("SELECT item_id,check_name,result FROM data_review WHERE check_name='machine_screen'")}
        self.assertEqual(reviews[i_pass], ('machine_screen', 'passed'))
        self.assertEqual(reviews[i_rej], ('machine_screen', 'rejected'))
        self.assertEqual(reviews[i_def], ('machine_screen', 'needs_review'))

        # Supply report must count deferred/rejected accurately even with text_id IS NULL.
        report = supply_report.supply_report(self.db)
        total = report['total']
        self.assertEqual(total['qualified'], 3)
        self.assertEqual(total['machine_deferred'], 1)
        self.assertEqual(total['machine_rejected'], 1)
        self.assertEqual(total['machine_excluded'], 1)
        self.assertEqual(total['pending_merge'], 1)  # only the passed item

    def test_shared_text_backfills_signature_when_second_source_passes(self):
        deferred_proof = dict(passed=False, disposition='review', reasons=['license_conflict'],
                              license_family=None, license_scope='multiple', metrics={},
                              license_reference=None, license_attachments=[])
        with patch.dict(os.environ, DATACOLLECT_RETAIN_NEEDS_REVIEW='1'):
            _, r1, _ = self._collect('org/first', 10, deferred_proof, body=self.body)
        self.assertEqual(self.db.query('SELECT * FROM data_text_signature'), [])

        # Simulate a second source arriving with the exact same text_sha256 that passes pre-screen.
        from datacollect.signatures import signature
        plan = dict(
            text_id=r1['text_id'],
            dedup_state='pending',
            text_sha256=r1['text_sha256'],
            text_bytes=r1['text_bytes'],
            line_breaks=r1['line_breaks'],
            token_count=r1['token_count'],
            text_location=r1['text_location'],
            sig_blob=signature(self.body, 'Python'),
        )
        tid = self.db.bind_text(plan, buffer_signature=True)
        self.assertEqual(tid, r1['text_id'])
        sigs = self.db.query('SELECT text_id FROM data_text_signature')
        self.assertEqual([s['text_id'] for s in sigs], [r1['text_id']])

    def test_bind_text_skips_orphan_signature_when_db_already_checked(self):
        passed_proof = dict(passed=True, disposition='pass', reasons=[], license_family='MIT',
                            license_scope='root', metrics={}, license_reference=None, license_attachments=[])
        _, r1, _ = self._collect('org/checked', 11, passed_proof, body=self.body)
        dedup.merge_pending(self.db, workers=1)
        self.assertEqual(self.db.query('SELECT * FROM data_text_signature WHERE text_id=%s', (r1['text_id'],)), [])
        # Stale in-memory plan still claims dedup_state='pending', but DB is now 'checked'.
        from datacollect.signatures import signature
        stale_plan = dict(
            text_id=r1['text_id'],
            dedup_state='pending',
            text_sha256=r1['text_sha256'],
            text_bytes=r1['text_bytes'],
            line_breaks=r1['line_breaks'],
            token_count=r1['token_count'],
            text_location=r1['text_location'],
            sig_blob=signature(self.body, 'Python'),
        )
        tid = self.db.bind_text(stale_plan, buffer_signature=True)
        self.assertEqual(tid, r1['text_id'])
        self.assertEqual(self.db.query('SELECT * FROM data_text_signature WHERE text_id=%s', (r1['text_id'],)), [])

    def test_finalize_only_uses_zero_scancode_and_zero_raw_reads(self):
        passed_proof = dict(passed=True, disposition='pass', reasons=[], license_family='MIT',
                            license_scope='root', metrics={}, license_reference=None, license_attachments=[])
        i_pass, r_pass, _ = self._collect('org/pass', 11, passed_proof)
        dedup.merge_pending(self.db, workers=1)

        history = machine_review.History([])
        # Spy on store.objects.read to ensure raw/ is never read during finalize-only.
        orig_read = self.db.objects.read
        read_keys = []

        def spy_read(key):
            read_keys.append(key)
            return orig_read(key)

        with patch.object(self.db.objects, 'read', side_effect=spy_read), \
                patch('datacollect.machine_checks.assess', side_effect=AssertionError('assess must not run')):
            result = machine_review.run_batch(
                self.db, history, self.counter, threading.Event(),
                apply=True, finalize_only=True, limit=10,
            )
        self.assertEqual(result['counts']['selected'], 1)
        self.assertFalse(any(k.startswith('raw/') for k in read_keys), f'Unexpected raw reads: {read_keys}')

    def test_finalize_only_blocks_unscreened_item(self):
        history = machine_review.History([])
        # Item without pre-screen evidence is blocked under finalize_only=True.
        distinct_body = ''.join(f'other_fn_{i}(alpha_{i}, beta_{i}, gamma_{i})\n' for i in range(110))
        data = material('pr', 'org/unscreened', 99, distinct_body)
        i_un = self.db.register(candidate('org/unscreened', data['sha'], 99))
        raw = json.dumps(data).encode()
        with patch.dict(os.environ, DATACOLLECT_PRE_SCREEN='0'):
            pipeline.process(
                self.db, self.db.claim([i_un], 'old-collector'), self.counter,
                lambda store, row: (raw, b'MIT fixture license', dict(sha=data['sha'], license_path='LICENSE')),
            )
        dedup.merge_pending(self.db, workers=1)
        with patch('datacollect.machine_checks.assess', side_effect=AssertionError('assess must not run')):
            blocked = machine_review.review_one(self.db, i_un, history, self.counter, apply=True, finalize_only=True)
        self.assertEqual(blocked['status'], 'blocked')
        self.assertEqual(blocked['reasons'], ['pre_screen_required'])

        # candidates(..., finalize_only=True) skips unscreened rows so screened rows never starve.
        # Use a distinct repo fixture so it shares no PR boilerplate bands with i_un.
        passed_proof = dict(passed=True, disposition='pass', reasons=[], license_family='MIT',
                            license_scope='root', metrics={}, license_reference=None, license_attachments=[])
        i_ok, _, _ = self._collect('org/screened', None, passed_proof, body=''.join(
            f'screened_fn_{i}(x_{i}, y_{i}, z_{i})\n' for i in range(110)))
        dedup.merge_pending(self.db, workers=1)
        self.assertEqual(machine_review.candidates(self.db, 1, finalize_only=True), [i_ok])
        self.assertEqual(machine_review.candidates(self.db, 1, finalize_only=False), [i_un])

    def test_recheck_enqueues_signature_before_selection(self):
        deferred_proof = dict(passed=False, disposition='review', reasons=['additional_license_review'],
                              license_family='MIT', license_scope='multiple', metrics={},
                              license_reference=None, license_attachments=[])
        passed_proof = dict(passed=True, disposition='pass', reasons=[], license_family='MIT',
                            license_scope='root', metrics={}, license_reference=None, license_attachments=[])
        with patch.dict(os.environ, DATACOLLECT_RETAIN_NEEDS_REVIEW='1'):
            item, row, _ = self._collect('org/recheck', 33, deferred_proof, body=self.body + '# recheck\n')
        self.assertEqual(self.db.query('SELECT * FROM data_text_signature'), [])
        self.assertIsNotNone(row['raw_location'])

        history = machine_review.History([])
        with patch('datacollect.machine_checks.assess', return_value=passed_proof):
            res = machine_review.review_one(self.db, item, history, self.counter, apply=True, recheck=True)
        self.assertEqual(res['status'], 'queued_for_dedup')
        self.assertEqual(self.db.query('SELECT * FROM data_selection WHERE item_id=%s', (item,)), [])
        self.assertEqual([s['text_id'] for s in self.db.query('SELECT text_id FROM data_text_signature')],
                         [row['text_id']])

        # Once merged, finalize-only selects it with zero assess().
        dedup.merge_pending(self.db, workers=1)
        with patch('datacollect.machine_checks.assess', side_effect=AssertionError('assess must not run')):
            fin = machine_review.review_one(self.db, item, history, self.counter, apply=True, finalize_only=True)
        self.assertEqual(fin['status'], 'selected')

    def test_deferred_upload_retryable_error_queues_retry_instead_of_failing(self):
        data = material('pr', 'org/retryable', 77, self.body + '# retry\n')
        item = self.db.register(candidate('org/retryable', data['sha'], 77))
        raw = json.dumps(data).encode()
        passed_proof = dict(passed=True, disposition='pass', reasons=[], license_family='MIT',
                            license_scope='root', metrics={}, license_reference=None, license_attachments=[])
        with patch('datacollect.machine_checks.assess', return_value=passed_proof), \
                patch.object(self.db.objects, 'put', side_effect=TimeoutError('transient upload timeout')):
            results = pipeline.run(
                self.db, [item], 'collector-retry', self.counter,
                lambda store, row: (raw, b'MIT fixture license', dict(sha=data['sha'], license_path='LICENSE')),
                once=True,
            )
        self.assertEqual(results[0]['status'], 'queued')
        row = self.db.items([item])[0]
        self.assertEqual(row['status'], 'queued')
        self.assertIsNone(row['raw_location'])


if __name__ == '__main__':
    unittest.main()
