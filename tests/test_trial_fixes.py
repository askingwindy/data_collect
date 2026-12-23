"""Tests for InnoDB deadlock retry, line-filtered _pii_spans, and license scan LRU cache."""
from contextlib import contextmanager
from hashlib import sha256
import io
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import pymysql

from datacollect import pair_review
from datacollect import repository_licenses as rl
from datacollect import text as dc_text
from scripts import verify_pairs


class FakeObjects:
    def __init__(self):
        self.data = {}

    def put(self, key, raw):
        self.data[key] = raw
        return key

    def read(self, key):
        return self.data[key]


class FakeConn:
    def __init__(self):
        self.begins = 0
        self.commits = 0
        self.rollbacks = 0

    def begin(self):
        self.begins += 1

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1


class PairReviewDeadlockTests(unittest.TestCase):
    def test_is_lock_retryable(self):
        self.assertTrue(pair_review._is_lock_retryable(pymysql.err.OperationalError(1213, 'Deadlock')))
        self.assertTrue(pair_review._is_lock_retryable(pymysql.err.OperationalError(1205, 'Lock wait timeout')))
        self.assertFalse(pair_review._is_lock_retryable(pymysql.err.OperationalError(1062, 'Duplicate entry')))
        self.assertFalse(pair_review._is_lock_retryable(ValueError('other')))

    def test_with_deadlock_retry_succeeds_and_bounds(self):
        calls = 0

        def flaky():
            nonlocal calls
            calls += 1
            if calls < 3:
                raise pymysql.err.OperationalError(1213, 'Deadlock found')
            return 'ok'

        with patch('datacollect.pair_review.time.sleep') as sleep_mock:
            self.assertEqual(pair_review._with_deadlock_retry(flaky, max_attempts=5, base_delay=0.01), 'ok')
        self.assertEqual(calls, 3)
        self.assertEqual(sleep_mock.call_count, 2)

        always_deadlock = lambda: (_ for _ in ()).throw(pymysql.err.OperationalError(1205, 'timeout'))
        with patch('datacollect.pair_review.time.sleep'):
            with self.assertRaises(pymysql.err.OperationalError):
                pair_review._with_deadlock_retry(always_deadlock, max_attempts=3, base_delay=0.001)

    def test_claim_retries_on_deadlock(self):
        class FakeStore:
            def __init__(self):
                self.conn = FakeConn()
                self.calls = 0

            def query(self, sql, params=()):
                self.calls += 1
                if self.calls == 1:
                    raise pymysql.err.OperationalError(1213, 'Deadlock')
                return []

        store = FakeStore()
        with patch('datacollect.pair_review.time.sleep'):
            self.assertIsNone(pair_review.claim(store, 'w1'))
        self.assertEqual(store.calls, 3)
        self.assertEqual(store.conn.rollbacks, 1)
        self.assertEqual(store.conn.commits, 1)

    def test_whole_pair_retries_db_commit_only_without_recomputing_overlap(self):
        a_bytes = b'alpha beta gamma\n' * 10
        b_bytes = b'delta epsilon zeta\n' * 10
        task = {
            'task_id': 7,
            'text_id_a': 1,
            'text_id_b': 2,
            'sha_a': sha256(a_bytes).digest(),
            'sha_b': sha256(b_bytes).digest(),
            'evidence_key': 'k',
            'evidence_sha256': b'\x00' * 32,
            'hit_summary': '{}',
            'status': 'running_cpu',
            'worker': 'w1',
            'attempt_no': 1,
        }

        class FakeStore:
            def __init__(self):
                self.conn = FakeConn()
                self.objects = FakeObjects()
                self.commit_attempts = 0

            def query(self, sql, params=()):
                if 'data_text' in sql:
                    return [{'text_id': 1, 'text_sha256': task['sha_a']},
                            {'text_id': 2, 'text_sha256': task['sha_b']}]
                if 'data_pair_review_task' in sql:
                    return [task]
                return []

            def execute(self, sql, params=()):
                if sql.startswith('UPDATE data_pair_review_task SET evidence_key='):
                    self.commit_attempts += 1
                    if self.commit_attempts == 1:
                        raise pymysql.err.OperationalError(1213, 'Deadlock inside _commit')
                return 99

        store = FakeStore()
        with (patch('datacollect.pair_review.time.sleep'),
              patch('datacollect.pair_review.overlap', wraps=pair_review.overlap) as ov_mock,
              patch('datacollect.pair_review._settle', return_value={}),
              patch('datacollect.dedup._sources', return_value={
                  1: [{'project': 'owner/a', 'kind': 'pr', 'native_key': 'pull/1'}],
                  2: [{'project': 'owner/b', 'kind': 'pr', 'native_key': 'pull/2'}],
              })):
            out = pair_review._whole_pair(store, task, a_bytes.decode(), b_bytes.decode())
        self.assertEqual(out['decision'], 'independent')
        self.assertEqual(ov_mock.call_count, 1)
        self.assertEqual(store.commit_attempts, 2)
        self.assertEqual(store.conn.rollbacks, 1)
        self.assertEqual(store.conn.commits, 1)

    def test_verify_pairs_continuous_survives_transient_1213(self):
        class FakeStop:
            def __init__(self):
                self.calls = 0

            def is_set(self):
                return self.calls >= 2

            def wait(self, timeout):
                self.calls += 1

        stop = FakeStop()

        @contextmanager
        def fake_stop_ctx():
            yield stop

        class DummyStore:
            def close(self):
                pass

        responses = [
            pymysql.err.OperationalError(1213, 'Deadlock found when trying to get lock'),
            {'task_id': 1, 'status': 'done'},
        ]

        def fake_verify(store, worker, lease):
            item = responses.pop(0)
            if isinstance(item, Exception):
                raise item
            stop.calls = 2
            return item

        buf = io.StringIO()
        with (patch.object(verify_pairs, 'stop_on_signal', fake_stop_ctx),
              patch.object(verify_pairs, 'Store', DummyStore),
              patch.object(verify_pairs, 'verify_one', side_effect=fake_verify),
              patch('sys.argv', ['verify_pairs.py', '--continuous', '--interval', '0.01']),
              patch('sys.stdout', buf)):
            verify_pairs.main()
        lines = [json.loads(line) for line in buf.getvalue().strip().splitlines()]
        self.assertEqual(len(lines), 2)
        self.assertEqual(lines[0]['error'], 'OperationalError')
        self.assertIn('1213', lines[0]['message'])
        self.assertEqual(lines[1]['status'], 'done')


class PiiSpansEquivalenceTests(unittest.TestCase):
    def _compare(self, sample):
        # Force the short full-string path and the >4096 line-filtered path to agree exactly.
        with patch.object(dc_text, '_PII_LINE_THRESHOLD', 10**9):
            expected = dc_text._pii_spans(sample)
        with patch.object(dc_text, '_PII_LINE_THRESHOLD', 0):
            actual = dc_text._pii_spans(sample)
        self.assertEqual(actual, expected)

    def test_large_and_edge_cases_identical(self):
        filler = '\n'.join(f'int value_{i} = {i}; // ordinary code line' for i in range(150))
        sample = '\n'.join([
            filler,
            'email: alice@example.com and bob%40example.org',
            'contact: jane_at_example_dot_com',
            'e-mail: john dot doe at example dot org',
            'author <alice at example.com>',
            'http://lists.example.org/pipermail/dev/2020.txt\nfrom alice at example.com',
            'phone: "13812345678"',
            '联系电话: 13912345678',
            'wechat: @alice_dev',
            '微信号: alice_wx',
            'AWS key AKIAIOSFODNN7EXAMPLE',
            'GH token ghp_ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789',
            'UUID cross newline 123e4567-e89b-12d3-a456-426614174000\n// secret',
            'phone +1\n234 5678',
            '+1\n234 5678 phone',
            '(415)\n890-1234 phone',
            'phone (415)\n890-1234',
            'phone (415) 890-1234',
            'card number 4539148803436467',
            'id 11010519491231002X',
            '-----BEGIN RSA PRIVATE KEY-----\n' + 'A' * 60 + '\n-----END RSA PRIVATE KEY-----',
            'patches/pkg-foo@1.2.3.patch',
            'mailto:alice@example.com@extra.org',
        ])
        self._compare(sample)
        # Also verify percent-encoded path where decoded is value is False
        self._compare(sample + '\n%61%6c%69%63%65%40%65%78%61%6d%70%6c%65%2e%63%6f%6d\n')


class LicenseMemCacheTests(unittest.TestCase):
    def tearDown(self):
        rl.clear_scan_cache()

    def _valid_payload(self):
        return {
            'headers': [],
            'files': [{
                'detected_license_expression_spdx': 'MIT',
                'license_detections': [{
                    'matches': [{
                        'rule_identifier': 'mit_test',
                        'license_expression_spdx': 'MIT',
                        'start_line': 1,
                        'end_line': 1,
                        'score': 100,
                        'match_coverage': 100,
                        'rule_relevance': 100,
                    }]
                }],
            }],
            'license_rule_references': [{
                'identifier': 'mit_test',
                'is_license_text': True,
                'text': 'Permission is hereby granted.',
            }],
            'license_references': [{
                'spdx_license_key': 'MIT',
                'text': 'Permission is hereby granted.',
            }],
        }

    def test_disk_cache_populates_memory_cache_and_returns_isolated_copies(self):
        rl.clear_scan_cache()
        rights = b'Permission is hereby granted.\n'
        with TemporaryDirectory() as tmp:
            fake_bin = Path(tmp) / 'scancode'
            fake_bin.write_text('#!/bin/sh\n', encoding='utf-8')
            fake_bin.chmod(0o755)
            cache_dir = Path(tmp) / 'cache'
            calls = []

            def fake_run(binary, output, target, timeout):
                calls.append(1)
                output.write_text(json.dumps(self._valid_payload()), encoding='utf-8')

            with (patch.dict(os.environ, {'DATACOLLECT_SCANCODE_BIN': str(fake_bin)}, clear=False),
                  patch.object(rl, '_run_scancode', side_effect=fake_run)):
                r1 = rl.scan_license(rights, cache_dir=cache_dir)
                self.assertEqual(r1['status'], 'allow')
                self.assertEqual(len(calls), 1)
                # Mutate returned dict; cached result must remain intact.
                r1['matched_grants'].append({'bad': True})

                # Second call hits memory cache without calling _run_scancode or reading disk.
                with patch.object(Path, 'read_text', side_effect=AssertionError('unexpected disk read')):
                    r2 = rl.scan_license(rights, cache_dir=cache_dir)
                self.assertEqual(r2['status'], 'allow')
                self.assertEqual(len(r2['matched_grants']), 1)
                self.assertEqual(len(calls), 1)

                # Clear memory cache -> loads from disk and re-populates memory cache.
                rl.clear_scan_cache()
                r3 = rl.scan_license(rights, cache_dir=cache_dir)
                self.assertEqual(r3['status'], 'allow')
                self.assertEqual(len(calls), 1)
                with patch.object(Path, 'read_text', side_effect=AssertionError('unexpected disk read')):
                    r4 = rl.scan_license(rights, cache_dir=cache_dir)
                self.assertEqual(r4['status'], 'allow')
                self.assertEqual(len(calls), 1)

    def test_transient_errors_are_not_cached(self):
        rl.clear_scan_cache()
        rights = b'Permission is hereby granted.\n'
        with TemporaryDirectory() as tmp:
            fake_bin = Path(tmp) / 'scancode'
            fake_bin.write_text('#!/bin/sh\n', encoding='utf-8')
            fake_bin.chmod(0o755)
            cache_dir = Path(tmp) / 'cache'
            attempts = []

            def flaky_run(binary, output, target, timeout):
                attempts.append(1)
                if len(attempts) == 1:
                    raise TimeoutError('scancode timeout')
                output.write_text(json.dumps(self._valid_payload()), encoding='utf-8')

            with (patch.dict(os.environ, {'DATACOLLECT_SCANCODE_BIN': str(fake_bin)}, clear=False),
                  patch.object(rl, '_run_scancode', side_effect=flaky_run)):
                r1 = rl.scan_license(rights, cache_dir=cache_dir)
                self.assertEqual(r1['status'], 'error')
                r2 = rl.scan_license(rights, cache_dir=cache_dir)
                self.assertEqual(r2['status'], 'allow')
                self.assertEqual(len(attempts), 2)


if __name__ == '__main__':
    unittest.main()
