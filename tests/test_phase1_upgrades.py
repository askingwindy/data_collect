import gzip
import hashlib
import io
import json
import os
import tarfile
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from datacollect import delivery, git_material, machine_checks, pipeline, selection
from datacollect.store import TaskOwnershipError


MIT_LICENSE = (
    'MIT License\n\n'
    'Copyright (c) 2025 Example Corp\n\n'
    'Permission is hereby granted, free of charge, to any person obtaining a copy\n'
    'of this software and associated documentation files (the "Software"), to deal\n'
    'in the Software without restriction, including without limitation the rights\n'
    'to use, copy, modify, merge, publish, distribute, sublicense, and/or sell\n'
    'copies of the Software, and to permit persons to whom the Software is\n'
    'furnished to do so, subject to the following conditions:\n\n'
    'The above copyright notice and this permission notice shall be included in all\n'
    'copies or substantial portions of the Software.\n\n'
    'THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR\n'
    'IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,\n'
    'FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE\n'
    'AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER\n'
    'LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,\n'
    'OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE\n'
    'SOFTWARE.\n'
)


def _blob_oid(text):
    raw = text.encode('utf-8')
    return hashlib.sha1(f'blob {len(raw)}\0'.encode() + raw).hexdigest()


def _make_sample(files, *, extra_licenses=None, author='octocat', project='org/demo', rights_text=MIT_LICENSE):
    sha = 'a' * 40
    rights = rights_text.encode('utf-8')
    lic_entries = [{'path': 'LICENSE', 'blob': _blob_oid(rights_text), 'mode': '100644', 'text': rights_text}]
    if extra_licenses:
        for path, body in extra_licenses.items():
            lic_entries.append({'path': path, 'blob': _blob_oid(body), 'mode': '100644', 'text': body})
    data = {
        'project': project,
        'kind': 'repo',
        'sha': sha,
        'files': [{'path': p, 'blob': _blob_oid(b), 'mode': '100644', 'text': b} for p, b in files.items()],
        'licenses': lic_entries,
        'commits': [],
    }
    raw = json.dumps(data).encode('utf-8')
    parts = [{'path': p, 'role': 'file'} for p in files]
    doc_spans = []
    chunks = []
    cursor = 0
    for p, b in files.items():
        block = f'## {p}\n```\n{b}\n```\n'
        chunks.append(block)
        cursor += len(block)
    text = ''.join(chunks)
    if not text.endswith('\n'):
        text += '\n'
    note = {
        'assembly': {'method': 'repo-level', 'parts': parts},
        'document_spans': doc_spans,
        'domain': 'Web',
        'primary_language': 'Python',
        'type': 'repo',
        'author': author,
        'public_date': '2025-01-01',
    }
    rights_url = f'https://github.com/{project}/blob/{sha}/LICENSE'
    boundary = {
        'project': project,
        'kind': 'repo',
        'native_key': 'repo',
        'url': f'https://github.com/{project}/tree/{sha}',
        'sha': sha,
        'license_path': 'LICENSE',
        'license_paths': [e['path'] for e in lic_entries],
        'rights_location': 'rights/1/1.txt',
        'rights_url': rights_url,
        'rights_bytes': len(rights),
        'rights_sha256': hashlib.sha256(rights).hexdigest(),
        'expected_bytes': len(raw),
        'received_bytes': len(raw),
        'raw_sha256': hashlib.sha256(raw).hexdigest(),
    }
    row = {
        'item_id': 1,
        'source_id': 1,
        'channel': 'GitHub',
        'project': project,
        'kind': 'repo',
        'native_key': 'repo',
        'url': boundary['url'],
        'domain': 'Web',
        'type': 'repo',
        'primary_language': 'Python',
        'author': author,
        'token_count': 35000,
        'expected_bytes': len(raw),
        'rights_location': 'rights/1/1.txt',
        'rights_url': rights_url,
        'boundary_note': json.dumps(boundary),
    }
    return row, text, rights, note, raw, data


class MachineDiagnosticsTests(unittest.TestCase):
    def test_passing_proof_omits_diagnostics(self):
        row, text, rights, note, raw, data = _make_sample({'src/app.py': 'def ok():\n    return 1\n'})
        proof = machine_checks.assess(row, text, rights, note, raw, parsed=data)
        self.assertTrue(proof['passed'])
        self.assertNotIn('diagnostics', proof)

    def test_privacy_and_key_diagnostics_never_leak_raw_values(self):
        secret_email = 'alice.secret@example.org'
        fake_key = (
            '-----BEGIN RSA PRIVATE KEY-----\n'
            'MIIEowIBAAKCAQEA1234567890abcdefSECRETBODY\n'
            '-----END RSA PRIVATE KEY-----\n'
        )
        row, text, rights, note, raw, data = _make_sample({
            'src/app.py': f'# contact {secret_email}\nKEY = """\n{fake_key}"""\n',
        })
        proof = machine_checks.assess(row, text, rights, note, raw, parsed=data)
        self.assertFalse(proof['passed'])
        diag = proof['diagnostics']
        self.assertTrue(diag['private_key_block'])
        self.assertTrue(diag['privacy_signal']['pii_text'])
        self.assertIn('email', diag['privacy_signal']['pii_categories'])
        serialized = json.dumps(diag)
        self.assertNotIn(secret_email, serialized)
        self.assertNotIn('SECRETBODY', serialized)
        self.assertNotIn('BEGIN RSA PRIVATE KEY', serialized)

    def test_generated_bundled_and_additional_license_diagnostics_capped(self):
        files = {
            f'third_party/pkg{i}/mod.py': '# @generated by tool\nx = 1\n'
            for i in range(7)
        }
        extra = {f'third_party/pkg{i}/LICENSE': 'Custom terms' for i in range(7)}
        row, text, rights, note, raw, data = _make_sample(files, extra_licenses=extra)
        proof = machine_checks.assess(
            row, text, rights, note, raw, parsed=data,
            scancode_runner=lambda _: {'status': 'review', 'expression': 'LicenseRef-Custom', 'reason': 'custom'},
        )
        self.assertFalse(proof['passed'])
        diag = proof['diagnostics']
        self.assertLessEqual(len(diag['additional_license_review']['additional_paths']), 5)
        self.assertLessEqual(len(diag['unconfirmed_origin_or_third_party']), 5)
        self.assertLessEqual(len(diag['generated_or_bundled']), 5)
        self.assertTrue(all(x['tag'] == 'bundled_or_dependency' for x in diag['unconfirmed_origin_or_third_party']))

    def test_pipeline_attaches_machine_screen_summary_on_needs_review(self):
        class FakeObjects:
            def put(self, key, data):
                return key

        class FakeStore:
            def __init__(self):
                self.objects = FakeObjects()
                self.finished = None

            def finish(self, row, status, reason, **fields):
                self.finished = (status, reason, fields)

            def find_text(self, digest):
                return None

        class FakeCounter:
            def count(self, text):
                return 35000

        row, text, rights, note, raw, data = _make_sample({'src/gen.py': '# @generated by codegen\nprint(1)\n'})
        row['raw_location'] = None
        row['rights_location'] = None
        row['expected_bytes'] = None
        row['attempt_id'] = 1
        row['worker'] = 'w1'
        row['attempts'] = 1
        boundary = json.loads(row['boundary_note'])

        def fake_fetch(store, r):
            return raw, rights, dict(boundary)

        fake_store = FakeStore()
        with mock.patch.dict(os.environ, {'DATACOLLECT_PRE_SCREEN': '1', 'DATACOLLECT_RETAIN_NEEDS_REVIEW': '0'}):
            with mock.patch('datacollect.assembly.build', return_value=(text, note)):
                with mock.patch('datacollect.assembly.build_parsed', return_value=(text, note)):
                    pipeline.process(fake_store, row, FakeCounter(), fetcher=fake_fetch)

        self.assertIsNotNone(fake_store.finished)
        status, reason, fields = fake_store.finished
        self.assertEqual(status, 'pending_review')
        self.assertEqual(reason, 'machine_screen: needs_review')
        saved_note = json.loads(fields['processing_note'])
        summary = saved_note['machine_screen_summary']
        self.assertEqual(summary['disposition'], 'review')
        self.assertIn('generated_or_bundled', summary['reasons'])
        self.assertIn('diagnostics', summary)


class RepoEarlySkipAndTimeoutTests(unittest.TestCase):
    def test_repo_early_byte_limit_env_margin(self):
        with mock.patch.dict(os.environ, {'DATACOLLECT_REPO_MAX_BYTES': str(16 * 1024 * 1024)}, clear=False):
            self.assertEqual(git_material.repo_early_byte_limit(), 16 * 1024 * 1024 + 512 * 1024)
        env = dict(os.environ)
        env.pop('DATACOLLECT_REPO_MAX_BYTES', None)
        with mock.patch.dict(os.environ, env, clear=True):
            with mock.patch('datacollect.git_material.reference.checks', return_value=None):
                self.assertIsNone(git_material.repo_early_byte_limit())

    def test_blobs_borderline_allowed_and_over_limit_raises(self):
        with tempfile.TemporaryDirectory() as tmp:
            git = git_material.GitObjects(Path(tmp), 'org/demo')
            limit = 100
            borderline = b'a' * 100
            over = b'b' * 101
            entries_ok = [
                {'path': 'LICENSE', 'blob': '1' * 40, 'size': 20},
                {'path': 'src/ok.py', 'blob': '2' * 40, 'size': len(borderline)},
            ]
            with mock.patch.object(git, '_contents', return_value=iter([b'MIT License Text!!!!', borderline])):
                git.blobs(entries_ok, max_text_bytes=limit)
            self.assertEqual(entries_ok[1]['text'], borderline.decode())

            entries_over = [
                {'path': 'LICENSE', 'blob': '1' * 40, 'size': 20},
                {'path': 'src/big.py', 'blob': '3' * 40, 'size': len(over)},
            ]
            with mock.patch.object(git, '_contents', return_value=iter([b'MIT License Text!!!!', over])):
                with self.assertRaises(git_material.RepoOverLimit):
                    git.blobs(entries_over, max_text_bytes=limit)

    def test_codeload_early_skip(self):
        buf = io.BytesIO()
        with gzip.GzipFile(fileobj=buf, mode='wb') as gz, tarfile.open(fileobj=gz, mode='w') as tar:
            for name, payload in [('demo-sha/LICENSE', MIT_LICENSE.encode()), ('demo-sha/big.py', b'x' * 600_000)]:
                info = tarfile.TarInfo(name)
                info.size = len(payload)
                tar.addfile(info, io.BytesIO(payload))
        archive = buf.getvalue()

        class FakeResp(io.BytesIO):
            def __enter__(self):
                return self
            def __exit__(self, *a):
                return False

        class FakeOpener:
            def open(self, req, timeout=120):
                return FakeResp(archive)

        with mock.patch.dict(os.environ, {'DATACOLLECT_REPO_MAX_BYTES': '1024'}):
            with self.assertRaises(git_material.RepoOverLimit):
                git_material.fetch_codeload_repo(Path('.'), 'org/demo', 'a' * 40, opener=FakeOpener())

    def test_pipeline_catches_repo_over_limit_without_retry(self):
        class FakeStore:
            def __init__(self):
                self.finished = None
            def finish(self, row, status, reason, **fields):
                self.finished = (status, reason, fields)

        store = FakeStore()
        row = {'item_id': 9, 'source_id': 1, 'kind': 'repo', 'native_key': 'repo', 'project': 'org/big'}

        def fail_over_limit(s, r):
            raise git_material.RepoOverLimit('Reference quality: record_too_big (early_repo_text_bytes=999)')

        pipeline.process(store, row, None, fetcher=fail_over_limit)
        status, reason, fields = store.finished
        self.assertEqual(status, 'rejected')
        self.assertEqual(reason, 'Reference quality: record_too_big')
        self.assertEqual(fields['reason_code'], 'reference_quality')
        note = json.loads(fields['processing_note'])
        self.assertTrue(note['early_skip'])
        self.assertTrue(note['over_limit'])

    def test_prescreen_timeout_fail_open(self):
        with tempfile.TemporaryDirectory() as tmp:
            git = git_material.GitObjects(Path(tmp), 'org/cold')
            seen_timeouts = []

            def fake_prefetch(nums, *, head=None, timeout=1800):
                seen_timeouts.append(timeout)
                raise TimeoutError('Git fetch timed out')

            def fake_ensure(commits, *, timeout=1800, depth=1):
                seen_timeouts.append(timeout)
                raise TimeoutError('Git fetch timed out')

            quiet = dict(commits=1, comments=0, reviews=0, reviewThreads=0, closingIssuesReferences=0, body_bytes=0)
            rows = [
                {'native_key': 'pull/1', 'boundary_note': json.dumps({'pull_counts': quiet})},
                {'native_key': 'pull/2', 'boundary_note': json.dumps({'base_sha': 'b' * 40, 'head_sha': 'c' * 40, 'pull_counts': quiet})},
            ]
            with mock.patch.dict(os.environ, {'DATACOLLECT_LOCAL_GIT_PRESCREEN_TIMEOUT': '7.5'}):
                with mock.patch.object(git, '_local_commits', return_value={}):
                    with mock.patch.object(git, 'prefetch', side_effect=fake_prefetch):
                        with mock.patch.object(git, 'ensure', side_effect=fake_ensure):
                            verdicts = git.prescreen_pr_batch(rows)
            self.assertEqual(verdicts, {})
            self.assertEqual(seen_timeouts, [7.5, 7.5])


class DeliveryAutoMixTests(unittest.TestCase):
    def _fake_store(self, rows, open_pairs=(), planning=()):
        class FakeStore:
            def query(self, sql, args=()):
                if 'output_delivery_batch' in sql:
                    return [dict(requested_ids=json.dumps(ids)) for ids in planning]
                if 'data_pair_review_task' in sql:
                    return list(open_pairs)
                if 'FROM data_text t' in sql:
                    return list(rows)
                raise AssertionError(sql)
        return FakeStore()

    def test_select_balanced_ids_90_py_10_go_10_yaml(self):
        rows = (
            [{'item_id': i, 'text_id': i, 'primary_language': 'Python'} for i in range(1, 91)]
            + [{'item_id': 90 + i, 'text_id': 90 + i, 'primary_language': 'Go'} for i in range(1, 11)]
            + [{'item_id': 100 + i, 'text_id': 100 + i, 'primary_language': 'YAML'} for i in range(1, 11)]
        )
        store = self._fake_store(rows)
        selected = delivery.select_balanced_ids(store, 100)
        by_id = {r['item_id']: r['primary_language'] for r in rows}
        counts = {}
        for iid in selected:
            lang = by_id[iid]
            counts[lang] = counts.get(lang, 0) + 1
        self.assertEqual(counts, {'Go': 10, 'Python': 40, 'YAML': 10})
        report = delivery.language_share_report(counts)
        self.assertTrue(report['passed'])

    def test_select_balanced_ids_single_language_raises(self):
        rows = [{'item_id': i, 'text_id': i, 'primary_language': 'Python'} for i in range(1, 6)]
        store = self._fake_store(rows)
        with self.assertRaises(ValueError):
            delivery.select_balanced_ids(store, 5)

    def test_select_balanced_ids_excludes_open_pair(self):
        rows = [
            {'item_id': 1, 'text_id': 101, 'primary_language': 'Python'},
            {'item_id': 2, 'text_id': 102, 'primary_language': 'Go'},
        ]
        store = self._fake_store(rows, open_pairs=[{'text_id_a': 101, 'text_id_b': 999}])
        with self.assertRaises(ValueError):
            delivery.select_balanced_ids(store, 2)

    def test_select_balanced_ids_excludes_other_planning_reservations(self):
        rows = [dict(item_id=i, text_id=i, primary_language='Python' if i < 5 else 'Go')
                for i in range(1,7)]
        selected = delivery.select_balanced_ids(self._fake_store(rows, planning=[[5]]), 6)
        self.assertNotIn(5, selected)
        self.assertIn(6, selected)
        self.assertEqual(len(selected), 5)


class FinalizeTextReasonTests(unittest.TestCase):
    def test_finalize_text_sets_reason(self):
        executed = []
        refreshed_sources = []

        class FakeConn:
            def begin(self):
                pass
            def commit(self):
                pass
            def rollback(self):
                pass

        class FakeStore:
            conn = FakeConn()
            proof_location = 'proof/7.json'
            def query(self, sql, args=()):
                return [{
                    'text_id': 7,
                    'winner_item_id': 42,
                    'content_status': 'pending_dedup',
                    'dedup_state': 'checked',
                }]
            def items(self, ids):
                return [{'item_id': 42, 'text_id': 7, 'kind': 'pr', 'source_id': 12,
                         'status': 'passed', 'proof_location': self.proof_location}]
            def execute(self, sql, args=()):
                executed.append((sql, args))
            def refresh_repo_priority(self, source_ids):
                refreshed_sources.append(source_ids)

        store = FakeStore()
        with mock.patch('datacollect.selection.open_pair', return_value=False):
            with mock.patch('datacollect.selection.checked_source') as cs:
                cs.return_value = mock.Mock(text='ok')
                with mock.patch('datacollect.selection.sample', return_value={}):
                    with mock.patch('datacollect.selection.validate_sample'):
                        res = selection.finalize_text(store, 7)
        self.assertEqual(res, {'text_id': 7, 'item_id': 42, 'status': 'selected'})
        self.assertEqual(refreshed_sources, [[12]])
        cand_updates = [sql for sql, _ in executed if 'UPDATE data_candidate' in sql]
        self.assertEqual(len(cand_updates), 1)
        self.assertIn("reason='Selected after dedup and machine screen'", cand_updates[0])
        # The same path must remain blocked before proof validation when no
        # machine-screen proof exists, even with a passed candidate status.
        executed.clear()
        store.proof_location = None
        with mock.patch('datacollect.selection.open_pair', return_value=False), mock.patch(
                'datacollect.selection.checked_source') as checked:
            self.assertEqual(selection.finalize_text(store, 7),
                             {'text_id': 7, 'status': 'blocked', 'reasons': ['machine_proof_missing']})
            checked.assert_not_called()
        self.assertEqual(executed, [])
        self.assertEqual(refreshed_sources, [[12]])


if __name__ == '__main__':
    unittest.main()
