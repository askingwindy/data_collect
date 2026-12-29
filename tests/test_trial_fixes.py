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

from datacollect import errors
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
        self.assertEqual(store.calls, 2)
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

            def fake_run(binary, output, target, timeout, **kw):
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

            def flaky_run(binary, output, target, timeout, **kw):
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


class ScanCodeSingleFlightAndPrewarmTests(unittest.TestCase):
    def test_scancode_server_single_flight_deduplicates_concurrent_digest(self):
        import signal as _signal
        import subprocess
        import sys
        import threading
        import time

        with TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            sock_path = tmp_path / 'scancode.sock'
            counter_file = tmp_path / 'count.txt'
            worker_script = tmp_path / 'fake_rl.py'
            worker_script.write_text(
                f'''
import json, sys, time
from pathlib import Path
cnt = Path({str(counter_file)!r})
for line in sys.stdin:
    args = json.loads(line)
    if args == {{'identity': True}}:
        sys.stdout.write(json.dumps({{'engine': 'scancode', 'python': sys.executable,
                                     'cli_path': __file__}}) + '\\n')
        sys.stdout.flush()
        continue
    out = Path(args[args.index('--json-pp') + 1])
    n = int(cnt.read_text()) if cnt.exists() else 0
    cnt.write_text(str(n + 1))
    time.sleep(0.15)
    out.write_text(json.dumps({{"headers": [], "files": [], "run": n + 1}}), encoding='utf-8')
    sys.stdout.write('0\\n')
    sys.stdout.flush()
''',
                encoding='utf-8',
            )
            # Launch the real _scancode_server_main in a thread using our fake worker script
            # by temporarily overriding Path(__file__) resolution via a wrapper subprocess?
            # Even simpler: start a tiny subprocess with monkeypatched Popen!
            server_code = (
                "import sys, subprocess, threading, signal; "
                "from datacollect import repository_licenses as rl; "
                "orig_popen = subprocess.Popen; "
                f"subprocess.Popen = lambda cmd, **kw: orig_popen([sys.executable, '-u', {str(worker_script)!r}], **kw); "
                f"rl._scancode_server_main({str(sock_path)!r}, workers=2, python_bin=sys.executable)"
            )
            proc = subprocess.Popen([sys.executable, '-u', '-c', server_code])
            try:
                deadline = time.time() + 5
                while not sock_path.exists() and time.time() < deadline:
                    time.sleep(0.02)
                self.assertTrue(sock_path.exists())
                out1, out2 = tmp_path / 'out1.json', tmp_path / 'out2.json'
                in1, in2 = tmp_path / 'in1.txt', tmp_path / 'in2.txt'
                in1.write_text('MIT', encoding='utf-8')
                in2.write_text('MIT', encoding='utf-8')
                errors = []

                def send(out, target):
                    try:
                        rl._run_scancode_socket(
                            str(sock_path),
                            Path('scancode'),
                            ['--json-pp', str(out), str(target)],
                            10,
                            digest='same-digest-123',
                            output=out,
                        )
                    except Exception as exc:
                        errors.append(exc)

                t1 = threading.Thread(target=send, args=(out1, in1))
                t2 = threading.Thread(target=send, args=(out2, in2))
                t1.start()
                t2.start()
                t1.join(timeout=10)
                t2.join(timeout=10)
                self.assertEqual(errors, [])
                self.assertEqual(out1.read_text(encoding='utf-8'), out2.read_text(encoding='utf-8'))
                self.assertEqual(int(counter_file.read_text(encoding='utf-8')), 1)
            finally:
                proc.send_signal(_signal.SIGTERM)
                proc.wait(timeout=5)

    def test_machine_checks_prewarm_matches_sequential(self):
        from datacollect import repo_checks as mc
        from datacollect import assembly
        from datacollect.selection import checked_boundary

        mit = (Path(__file__).resolve().parents[1] / 'tests' / 'fixtures' / 'licenses' / 'MIT.txt')
        rights = mit.read_bytes() if mit.exists() else (
            b'MIT License\n\nCopyright (c) 2024 Example\n\n'
            b'Permission is hereby granted, free of charge, to any person obtaining a copy\n'
            b'of this software and associated documentation files (the "Software"), to deal\n'
            b'in the Software without restriction, including without limitation the rights\n'
            b'to use, copy, modify, merge, publish, distribute, sublicense, and/or sell\n'
            b'copies of the Software, and to permit persons to whom the Software is\n'
            b'furnished to do so, subject to the following conditions:\n\n'
            b'The above copyright notice and this permission notice shall be included in all\n'
            b'copies or substantial portions of the Software.\n\n'
            b'THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR\n'
            b'IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,\n'
            b'FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE\n'
            b'AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER\n'
            b'LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,\n'
            b'OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE\n'
            b'SOFTWARE.\n'
        )
        from hashlib import sha1 as _sha1

        def blob(b):
            return _sha1(f'blob {len(b)}\0'.encode() + b).hexdigest()

        file_a = '// SPDX-License-Identifier: LicenseRef-Custom-A\nint alpha(void) { return 1; }\n'
        file_b = '// SPDX-License-Identifier: LicenseRef-Custom-B\nint beta(void) { return 2; }\n'
        sha = 'a' * 40
        data = {
            'kind': 'repo',
            'project': 'org/demo',
            'sha': sha,
            'url': 'https://github.com/org/demo',
            'licenses': [{'path': 'LICENSE', 'mode': '100644', 'blob': blob(rights), 'text': rights.decode()}],
            'files': [
                {'path': 'src/a.c', 'status': 'added', 'mode': '100644', 'blob': blob(file_a.encode()), 'text': file_a},
                {'path': 'src/b.c', 'status': 'added', 'mode': '100644', 'blob': blob(file_b.encode()), 'text': file_b},
            ],
            'commits': [],
        }
        raw = json.dumps(data).encode('utf-8')
        row = {
            'project': 'org/demo',
            'channel': 'GitHub',
            'kind': 'repo',
            'native_key': 'repo',
            'url': f'https://github.com/org/demo/tree/{sha}',
            'domain': 'General Library',
            'type': '开源项目源码长文件',
            'primary_language': 'C',
            'author': None,
            'public_date': '2024-01-01',
            'expected_bytes': len(raw),
            'token_count': 40000,
            'boundary_note': json.dumps({
                'project': 'org/demo',
                'kind': 'repo',
                'native_key': 'repo',
                'url': f'https://github.com/org/demo/tree/{sha}',
                'sha': sha,
                'license_path': 'LICENSE',
                'license_paths': ['LICENSE'],
                'received_bytes': len(raw),
                'expected_bytes': len(raw),
                'rights_sha256': sha256(rights).hexdigest(),
                'raw_sha256': sha256(raw).hexdigest(),
                'rights_bytes': len(rights),
            }),
        }
        text, note = assembly.build(row, raw)
        calls = []

        def fake_scan(body_bytes, **kw):
            calls.append(body_bytes)
            return {'status': 'defer', 'expression': None, 'reason': 'mocked',
                    'sha256': sha256(body_bytes).hexdigest()}

        with patch.object(mc, 'scan_component', side_effect=fake_scan):
            with patch.dict(os.environ, {'DATACOLLECT_SCANCODE_SOCKET': ''}, clear=False):
                calls.clear()
                seq = mc.assess(row, text, rights, note, raw)
                seq_calls = list(calls)
            with patch.dict(os.environ, {'DATACOLLECT_SCANCODE_SOCKET': '/tmp/fake.sock',
                                         'DATACOLLECT_SCANCODE_CONCURRENCY': '2'}, clear=False):
                calls.clear()
                par = mc.assess(row, text, rights, note, raw)
        self.assertEqual(par, seq)
        self.assertEqual(len(seq_calls), 2)
        self.assertGreaterEqual(len(calls), 2)


class CounterAndContextScanTests(unittest.TestCase):
    def test_counter_tokens_chunked_exact_equivalence(self):
        tok_path = Path(__file__).resolve().parents[1] / 'work' / 'models' / 'qwen2.5.json'
        if not tok_path.is_file():
            self.skipTest('local qwen2.5.json tokenizer absent')
        counter = dc_text.CounterTokens(tok_path)
        self.assertTrue(counter._chunk_safe)
        sample = (
            '```python\n'
            'def hello(name: str) -> str:\n'
            '    """你好世界 — trailing spaces   \n\n\n"""\n'
            '    return f"hi {name}  "\n'
            '```\n\n   \n\t\n'
        ) * 3000
        self.assertGreater(len(sample), counter._chunk_bytes)
        expected = len(counter.tokenizer.encode(sample, add_special_tokens=False))
        actual = counter.count(sample)
        self.assertEqual(actual, expected)

    def test_context_scan_include_masked_false_matches_true(self):
        cases = [
            ('Python', 'def f():\n    # c1\n    # c2\n    s = "hello"\n    return s\n'),
            ('Python', 'x = "unterminated\n'),
            ('Python', 'def f():\n    a = 1\n  b = 2\n'),
            ('Rust', "fn f<'a>(x: &'a str) -> &'a str { // hi\n let y = r#\"raw\"#; x }\n"),
            ('C++', "auto n = 1'000'000; /* block\ncomment */ auto s = R\"(abc)\";\n"),
            ('Go', '// c\nfunc main() { s := `multi\nline` }\n'),
            ('JavaScript', '/* a */\n// b\nconst s = "x";\n'),
        ]
        for lang, code in cases:
            _, reg_true, err_true = dc_text.context_scan(code, lang, include_masked=True)
            masked_false, reg_false, err_false = dc_text.context_scan(code, lang, include_masked=False)
            self.assertEqual(masked_false, '')
            self.assertEqual(reg_false, reg_true, f'{lang}: {code!r}')
            self.assertEqual(err_false, err_true, f'{lang}: {code!r}')

    def test_build_parsed_and_assess_parsed_match_raw(self):
        from hashlib import sha1 as _sha1
        from datacollect import assembly, repo_checks as mc

        def blob(b):
            return _sha1(f'blob {len(b)}\0'.encode() + b).hexdigest()

        rights = (
            b'MIT License\n\nCopyright (c) 2024 Example\n\n'
            b'Permission is hereby granted, free of charge, to any person obtaining a copy\n'
            b'of this software and associated documentation files (the "Software"), to deal\n'
            b'in the Software without restriction, including without limitation the rights\n'
            b'to use, copy, modify, merge, publish, distribute, sublicense, and/or sell\n'
            b'copies of the Software, and to permit persons to whom the Software is\n'
            b'furnished to do so, subject to the following conditions:\n\n'
            b'The above copyright notice and this permission notice shall be included in all\n'
            b'copies or substantial portions of the Software.\n\n'
            b'THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR\n'
            b'IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,\n'
            b'FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE\n'
            b'AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER\n'
            b'LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,\n'
            b'OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE\n'
            b'SOFTWARE.\n'
        )
        src = 'def add(a, b):\n    return a + b\n'
        sha = 'b' * 40
        data = {
            'kind': 'repo',
            'project': 'org/parsed',
            'sha': sha,
            'url': 'https://github.com/org/parsed',
            'licenses': [{'path': 'LICENSE', 'mode': '100644', 'blob': blob(rights), 'text': rights.decode()}],
            'files': [{'path': 'pkg/math.py', 'status': 'added', 'mode': '100644', 'blob': blob(src.encode()), 'text': src}],
            'commits': [],
        }
        raw = json.dumps(data).encode('utf-8')
        row = {
            'project': 'org/parsed',
            'channel': 'GitHub',
            'kind': 'repo',
            'native_key': 'repo',
            'url': f'https://github.com/org/parsed/tree/{sha}',
            'domain': 'General Library',
            'type': '开源项目源码长文件',
            'primary_language': 'Python',
            'author': None,
            'public_date': '2024-01-01',
            'expected_bytes': len(raw),
            'token_count': 40000,
            'boundary_note': json.dumps({
                'project': 'org/parsed',
                'kind': 'repo',
                'native_key': 'repo',
                'url': f'https://github.com/org/parsed/tree/{sha}',
                'sha': sha,
                'license_path': 'LICENSE',
                'license_paths': ['LICENSE'],
                'received_bytes': len(raw),
                'expected_bytes': len(raw),
                'rights_sha256': sha256(rights).hexdigest(),
                'raw_sha256': sha256(raw).hexdigest(),
                'rights_bytes': len(rights),
            }),
        }
        t1, n1 = assembly.build(dict(row), raw)
        t2, n2 = assembly.build_parsed(dict(row), json.loads(raw.decode('utf-8')))
        self.assertEqual(t1, t2)
        self.assertEqual(n1, n2)
        p1 = mc.assess(dict(row), t1, rights, n1, raw)
        p2 = mc.assess(dict(row), t2, rights, n2, raw, parsed=json.loads(raw.decode('utf-8')))
        self.assertEqual(p1, p2)


if __name__ == '__main__':
    unittest.main()
