"""Complete Repo body budgets use final UTF-8 bytes, without network or business DB."""
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import time
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from datacollect import pr_checks, repo_checks
from datacollect import assembly, pipeline
from datacollect.resources import DEFAULT_REPO_BODY_MAX_BYTES, repo_body_byte_limit
from datacollect.repo_stream import stage_source
from datacollect.store import Store
from datacollect.github_native import candidate
from tests.assembly_fixtures import material, row_for


class RepoBodyResourceLimitTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.dict(os.environ, {}, clear=True))
        self.enterContext(patch('datacollect.reference.checks', return_value=None))

    def test_configurable_worker_budget_has_exact_boundary_and_can_be_disabled(self):
        self.assertEqual(DEFAULT_REPO_BODY_MAX_BYTES, 1024 * 1024 * 1024)
        self.assertEqual(repo_body_byte_limit(), DEFAULT_REPO_BODY_MAX_BYTES)
        for limit in (32 * 1024 * 1024, 64 * 1024 * 1024, DEFAULT_REPO_BODY_MAX_BYTES):
            with patch.dict(os.environ, DATACOLLECT_REPO_BODY_MAX_BYTES=str(limit)):
                self.assertIsNone(repo_checks.limit_reason(limit, 10**12))
                self.assertIn('Repo body resource limit', repo_checks.limit_reason(limit + 1))
        with patch.dict(os.environ, DATACOLLECT_REPO_BODY_MAX_BYTES='0'):
            self.assertIsNone(repo_checks.limit_reason(10**12, 10**12))
        for value in ('-1', 'invalid', '1.5', ''):
            with self.subTest(value=value), patch.dict(os.environ, DATACOLLECT_REPO_BODY_MAX_BYTES=value):
                with self.assertRaisesRegex(ValueError, 'DATACOLLECT_REPO_BODY_MAX_BYTES'):
                    repo_body_byte_limit()

    def test_final_unicode_bytes_checked_before_exact_lookup_tokenization_and_signature(self):
        store, counter = Mock(), Mock()
        with patch.dict(os.environ, DATACOLLECT_REPO_BODY_MAX_BYTES='5'), \
                patch('datacollect.pipeline.signature') as signature:
            status, reason, plan, note = pipeline.prepare(store, dict(kind='repo'), '相同', b'license', counter)
        self.assertEqual((status, plan), ('rejected', None))
        self.assertEqual(Store._reason_code(status, reason), 'repo_body_resource_limit')
        self.assertEqual(note['limit_kind'], 'local_resource_limit')
        self.assertEqual(note['resource_skip'], dict(kind='repo_final_body_bytes', actual=6, limit=5))
        self.assertEqual(note['screened_out']['token_count'], None)
        store.find_text.assert_not_called()
        counter.count.assert_not_called()
        signature.assert_not_called()

    def test_raw_file_sum_history_and_download_size_do_not_limit_final_body(self):
        data = material(text='def run():\n    return "相同"\n')
        data['files'].append(dict(path='image.png', text='unretained image material ' * 200))
        row = row_for(data)
        raw = json.dumps(data).encode()
        text, _ = assembly.build(row, raw)
        final_size = len(text.encode())
        self.assertGreater(len(raw), final_size)
        store, counter = Mock(), Mock()
        store.find_text.return_value = None
        counter.count.return_value = 32000
        row.update(primary_language='Python', repo_disk_kb=10**12, expected_bytes=10**12)
        with patch.dict(os.environ, DATACOLLECT_REPO_BODY_MAX_BYTES=str(final_size)), \
                patch('datacollect.pipeline.signature', return_value=b'signature'):
            status, _, plan, note = pipeline.prepare(store, row, text, b'license', counter)
        self.assertEqual(status, 'pending_review')
        self.assertEqual(plan['text_bytes'], final_size)
        self.assertNotIn('resource_skip', note)
        counter.count.assert_called_once_with(text)

    def test_resource_skip_retains_originals_across_streaming_prescreen_and_recheck_paths(self):
        data = material(text='def run():\n    return "相同"\n')
        raw = json.dumps(data).encode()
        text, _ = assembly.build(row_for(data), raw)
        limit = len(text.encode()) - 1
        for streaming, prescreen, recheck, preview in (
                (False, '0', False, False), (False, '1', False, False),
                (True, '0', False, False), (True, '1', False, False),
                (False, '1', True, False), (True, '1', True, True)):
            with self.subTest(streaming=streaming, prescreen=prescreen, recheck=recheck, preview=preview), \
                    TemporaryDirectory() as work, patch.dict(os.environ,
                        DATACOLLECT_REPO_BODY_MAX_BYTES=str(limit), DATACOLLECT_PRE_SCREEN=prescreen):
                saved = {}

                def put(key, value):
                    saved[key] = value
                    return key

                objects = SimpleNamespace(put=put, put_file=lambda key, path: put(key, Path(path).read_bytes()))
                store, counter = Mock(objects=objects, work=Path(work)), Mock()
                row = dict(row_for(data), item_id=9, source_id=2, attempt_id=1)
                original = stage_source(data, work) if streaming else raw
                staged_path = original.path if streaming else None
                fetcher = lambda *_: (original, b'license', dict(sha=data['sha'], license_path='LICENSE'))
                with patch('datacollect.repo_checks.assess') as assess:
                    result = pipeline.process(store, row, counter, fetcher=fetcher,
                                              recheck=recheck, preview=preview)
                assess.assert_not_called()
                counter.count.assert_not_called()
                store.find_text.assert_not_called()
                store.defer_repo_cost.assert_not_called()
                if preview:
                    self.assertEqual(result['reason_code'], 'repo_body_resource_limit')
                    store.finish.assert_not_called()
                    self.assertEqual(saved, {})
                else:
                    args, fields = store.finish.call_args
                    self.assertEqual(args[1], 'rejected')
                    self.assertIn('Repo body resource limit', args[2])
                    self.assertIsNone(fields['plan'])
                    self.assertEqual(saved[fields['rights_location']], b'license')
                    self.assertEqual(json.loads(saved[fields['raw_location']]), data)
                    note = json.loads(fields['processing_note'])
                    self.assertEqual(note['resource_skip']['actual'], len(text.encode()))
                    self.assertEqual(fields['expected_bytes'], len(saved[fields['raw_location']]))
                if streaming:
                    self.assertFalse(staged_path.exists())

    def test_pr_does_not_read_repo_budget(self):
        with patch.dict(os.environ, DATACOLLECT_REPO_BODY_MAX_BYTES='invalid'):
            self.assertIsNone(pr_checks.limit_reason(64 * 1024 * 1024))


@unittest.skipUnless(os.getenv('DATACOLLECT_MYSQL_TESTS') == '1' and
                     os.getenv('DATACOLLECT_DB_NAME') == 'datacollect_engine_test',
                     'Requires explicitly isolated MySQL')
class RepoBodyResourceSqlTests(unittest.TestCase):
    def setUp(self):
        admin = Store()
        self.addCleanup(admin.close)
        database = f'datacollect_body_resource_{os.getpid()}_{time.time_ns()}'
        admin.execute(f'CREATE DATABASE `{database}` CHARACTER SET utf8mb4')
        self.addCleanup(admin.execute, f'DROP DATABASE `{database}`')
        work = self.enterContext(TemporaryDirectory())
        self.enterContext(patch.dict(os.environ, DATACOLLECT_DB_NAME=database,
            DATACOLLECT_WORK_ROOT=work, DATACOLLECT_GROUPED='1', DATACOLLECT_PRE_SCREEN='1',
            DATACOLLECT_REPO_MAX_DISK_KB='0', DATACOLLECT_REPO_BODY_MAX_BYTES='8',
            DATACOLLECT_MERGED_BEFORE='2026-01-01T00:00:00Z'))
        self.enterContext(patch('datacollect.reference.checks', return_value=None))
        self.db = Store()
        self.addCleanup(self.db.close)
        self.db.init()

    def test_resource_skipped_repo_preserves_evidence_and_blocks_bound_pr(self):
        data = material(project='fixture/limited', text='def run():\n    return 1\n')
        repo = self.db.register(candidate(data['project'], data['sha']))
        pr = self.db.register(candidate(data['project'], number=1))
        original = json.dumps(data).encode()
        rights = b'Fixture license'
        row = self.db.claim_batch([repo], 'body-budget')[0]
        counter = Mock()
        pipeline.process(self.db, row, counter, fetcher=lambda *_: (
            original, rights, dict(sha=data['sha'], license_path='LICENSE')))
        result = self.db.items([repo])[0]
        self.assertEqual((result['status'], result['reason_code'], result['text_id']),
                         ('rejected', 'repo_body_resource_limit', None))
        self.assertEqual(self.db.objects.read(result['raw_location']), original)
        self.assertEqual(self.db.objects.read(result['rights_location']), rights)
        self.assertGreater(json.loads(result['processing_note'])['resource_skip']['actual'], 8)
        counter.count.assert_not_called()
        self.assertEqual(self.db.query('SELECT COUNT(*) n FROM data_text')[0]['n'], 0)
        with patch('datacollect.github_native.graphql', side_effect=AssertionError('Unexpected network')):
            self.assertEqual(self.db.claim_batch([pr], 'bound-pr'), [])
        bound = self.db.items([pr])[0]
        self.assertEqual((bound['status'], bound['attempts']), ('queued', 0))
        queues = self.db.query('SELECT pr_queue_at,pr_refill_at FROM data_source_registry '
                               'WHERE source_id=%s', (result['source_id'],))[0]
        self.assertEqual(queues, dict(pr_queue_at=None, pr_refill_at=None))
        self.assertFalse(self.db.repo_group_state(result['source_id'])['ready'])


if __name__ == '__main__':
    unittest.main()
