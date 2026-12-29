"""Unit tests for GraphQL cost compression and fast delivery decoupling."""
from contextlib import contextmanager
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

from datacollect import delivery, github_native as gh
from datacollect.git_material import GitObjects, LOCAL_GIT_SHORT_BYTE_LIMIT
from datacollect.sample import sample
from scripts import reference_delivery


class _FakeObjects:
    def __init__(self, root):
        self.root = Path(root)

    def names(self, directory):
        folder = self.root / directory
        return {p.name for p in folder.iterdir()} if folder.is_dir() else set()

    @contextmanager
    def local(self, key):
        yield self.root / key


def _init_repo(repo_dir):
    repo_dir.mkdir(parents=True, exist_ok=True)
    env = dict(
        os.environ,
        GIT_AUTHOR_NAME='Bot',
        GIT_AUTHOR_EMAIL='bot@example.invalid',
        GIT_COMMITTER_NAME='Bot',
        GIT_COMMITTER_EMAIL='bot@example.invalid',
    )

    def git(*args):
        return subprocess.run(
            ['git', *args], cwd=repo_dir, env=env, check=True,
            capture_output=True, text=True,
        ).stdout.strip()

    git('init', '-b', 'main')
    (repo_dir / 'LICENSE').write_text('MIT License\n', encoding='utf-8')
    git('add', 'LICENSE')
    git('commit', '-m', 'init')
    return git


class TestGraphQLAndFastDelivery(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.work = Path(self._tmp.name)
        gh.clear_repo_meta_cache()

    def tearDown(self):
        gh.clear_repo_meta_cache()
        self._tmp.cleanup()

    def test_reconstruct_pr_deepens_after_depth1_prescreen(self):
        repo_dir = self.work / 'src-multi'
        git = _init_repo(repo_dir)
        (repo_dir / 'a.py').write_text('v = 0\n', encoding='utf-8')
        git('add', 'a.py')
        git('commit', '-m', 'base')
        base = git('rev-parse', 'HEAD')

        for i in range(1, 4):
            (repo_dir / 'a.py').write_text(f'v = {i}\n', encoding='utf-8')
            if i == 2:
                (repo_dir / 'b.py').write_text('w = 2\n', encoding='utf-8')
            git('add', '.')
            git('commit', '-m', f'commit {i}')
        head = git('rev-parse', 'HEAD')

        cold = GitObjects(self.work, 'org/multi')
        cold.remote = str(repo_dir)
        # Simulate prescreen fetching both commits with --depth=1.
        cold.ensure([base, head])
        self.assertEqual(cold.fetches, 1)

        commits, files = cold.reconstruct_pr(base, head, None, 3, 2)
        self.assertEqual(cold.fetches, 2)
        self.assertEqual(len(commits), 3)
        self.assertEqual(commits[-1]['oid'], head)
        self.assertEqual(
            {f['path']: f['changeType'] for f in files},
            {'a.py': 'MODIFIED', 'b.py': 'ADDED'},
        )

    def test_slim_connections_inventory_ttl_and_repo_light_from_github_repo_id(self):
        self.assertEqual(
            gh.SLIM_FIRST,
            {'comments': 30, 'reviews': 25, 'reviewThreads': 6, 'closingIssuesReferences': 1},
        )
        self.assertIn('timelineItems', gh.SLIM_CONNECTIONS['closingIssuesReferences'])
        self.assertIn('comments(', gh.SLIM_CONNECTIONS['closingIssuesReferences'])
        self.assertIn('comments(first:10)', gh.SLIM_CONNECTIONS['reviewThreads'])
        self.assertEqual(gh.INVENTORY_TTL, 86400)
        with patch.dict(os.environ, DATACOLLECT_INVENTORY_TTL='1234'):
            self.assertEqual(gh._inventory_ttl(), 1234)

        sha = 'c' * 40
        full_repo = dict(
            id='R_77', nameWithOwner='Org/Track1', isPrivate=False, isFork=False,
            isMirror=False, isArchived=False, description='Track1 repo',
            licenseInfo={'spdxId': 'MIT'}, defaultBranchRef={'target': {'oid': sha}},
            repositoryTopics={'nodes': []},
        )
        light_repo = dict(
            id='R_77', nameWithOwner='Org/Track1', isPrivate=False, isFork=False, isMirror=False,
        )
        row = dict(
            gh.candidate('org/track1', number=5),
            boundary_note=json.dumps({'base_sha': 'b' * 40, 'head_sha': sha}),
            github_repo_id='R_77',
        )
        cache_dir = self.work / 'meta'
        with (patch.object(gh, 'graphql', side_effect=[{'repository': full_repo}, {'repository': light_repo}]) as api,):
            gh._repository('org/track1', [5], [row], cache_dir=cache_dir, slim=True)
            merged = gh._repository('org/track1', [5], [row], cache_dir=cache_dir, slim=True)
        self.assertIn('repositoryTopics', api.call_args_list[0].args[0])
        self.assertNotIn('repositoryTopics', api.call_args_list[1].args[0])
        self.assertEqual(merged['description'], 'Track1 repo')

    def test_prescreen_diff_aware_short_check(self):
        project = 'org/diffcheck'
        repo_dir = self.work / 'src-diff'
        git = _init_repo(repo_dir)
        base_content = 'x = 1\n' * 9800  # ~58,800 bytes (> 56,000, < 72,000)
        (repo_dir / 'big.py').write_text(base_content, encoding='utf-8')
        git('add', 'big.py')
        git('commit', '-m', 'base')
        base = git('rev-parse', 'HEAD')

        # Find one non-sampled and one 1% audit-sampled PR number.
        n_small = next(n for n in range(1, 50) if int(sha256(f'{project}#{n}'.encode()).hexdigest(), 16) % 100 != 0)
        n_large = next(n for n in range(n_small + 1, 100) if int(sha256(f'{project}#{n}'.encode()).hexdigest(), 16) % 100 != 0)
        n_audit = next(n for n in range(1, 5000) if int(sha256(f'{project}#{n}'.encode()).hexdigest(), 16) % 100 == 0)

        # Small diff PR: post_bytes ~58,800 + tiny diff < 64,000.
        git('checkout', '-b', 'small', base)
        (repo_dir / 'big.py').write_text(base_content + '# tiny\n', encoding='utf-8')
        git('commit', '-am', 'small diff')
        head_small = git('rev-parse', 'HEAD')

        # Large diff PR: post_bytes ~58,800 + ~12 KB diff > 64,000.
        git('checkout', '-b', 'large', base)
        (repo_dir / 'big.py').write_text(('y = 2\n' * 1000) + base_content[6000:], encoding='utf-8')
        git('commit', '-am', 'large diff')
        head_large = git('rev-parse', 'HEAD')

        git_obj = GitObjects(self.work, project)
        git_obj.root = repo_dir
        git_obj.remote = str(repo_dir)

        quiet = dict(commits=1, comments=0, reviews=0, reviewThreads=0, closingIssuesReferences=0, body_bytes=0)
        rows = [
            dict(native_key=f'pull/{n_small}', boundary_note=json.dumps({'base_sha': base, 'head_sha': head_small, 'pull_counts': quiet})),
            dict(native_key=f'pull/{n_large}', boundary_note=json.dumps({'base_sha': base, 'head_sha': head_large, 'pull_counts': quiet})),
            dict(native_key=f'pull/{n_audit}', boundary_note=json.dumps({'base_sha': base, 'head_sha': head_small, 'pull_counts': quiet})),
        ]
        fake_gate = Mock(file_reject=Mock(return_value=None))
        with patch('datacollect.git_material.reference.checks', return_value=fake_gate):
            old = dict(native_key=f'pull/{n_small}', boundary_note=dict(base_sha=base, head_sha=head_small))
            self.assertEqual(git_obj.prescreen_pr_batch([old]), {})
            verdicts = git_obj.prescreen_pr_batch(rows, byte_limit=LOCAL_GIT_SHORT_BYTE_LIMIT)
        self.assertFalse(verdicts[n_small]['reject'])
        self.assertTrue(verdicts[n_small]['short_signal'])
        self.assertFalse(verdicts[n_large]['reject'])
        self.assertFalse(verdicts[n_audit]['reject'])
        self.assertTrue(verdicts[n_audit].get('audit'))

        # Without reference gate (default diff_limit=0), >56 KB PR fails open.
        with patch('datacollect.git_material.reference.checks', return_value=None):
            verdicts_no_gate = git_obj.prescreen_pr_batch(rows, byte_limit=LOCAL_GIT_SHORT_BYTE_LIMIT)
        self.assertFalse(verdicts_no_gate[n_small]['reject'])

    def test_delivery_fast_mode_skips_recount_and_rebuild_and_catches_tampering(self):
        batch = dict(batch_id=1, name='b1', directory='delivery/b1', scope='real', rows_per_part=10)
        part_dir = self.work / 'delivery' / 'b1'
        part_dir.mkdir(parents=True)
        text = 'def f():\n    return 1\n' * 10
        row = dict(
            item_id=1, text_id=1, batch_id=1, part_no=1, line_no=1, kind='pr',
            primary_language='Python', domain='General Library', channel='GitHub',
            project='org/repo', token_count=32000, status='selected', content_status='selected',
            url='https://github.com/org/repo/pull/1', rights_url='https://github.com/org/repo/blob/' + 'a' * 40 + '/LICENSE',
            type='pr', created_at='2026-01-01', author='alice',
            public_date='2026-01-01', merged_at='2026-01-02', vuln_related=None,
            is_truncated=False, cleaning_status={'deduplicated': True},
            assembly={'method': 'pull-request', 'parts': []},
            _file_counts={},
        )
        obj = dict(
            id=sha256(text.encode('utf-8')).hexdigest(),
            text=text,
            meta=dict(
                source='GitHub PR: org/repo#1',
                domain='General Library',
                primary_language='Python',
                token_count=32000,
                type='pr',
                public_date='2026-01-01',
                merged_at='2026-01-02',
                url='https://github.com/org/repo/pull/1',
                author='alice',
                vuln_related=None,
                is_truncated=False,
                cleaning_status={'deduplicated': True},
                assembly={'method': 'pull-request', 'parts': []},
            ),
        )
        row['text_sha256'] = bytes.fromhex(obj['id'])
        part_file = part_dir / 'part-000001.jsonl'
        part_file.write_text(json.dumps(obj, ensure_ascii=False) + '\n', encoding='utf-8')

        store = Mock()
        store.objects = _FakeObjects(self.work)
        store.query.return_value = []
        counter = Mock()
        counter.count.return_value = 32000
        planned = [dict(item_id=1, text_id=1, batch_id=1, part_no=1, line_no=1)]
        copy_target = self.work / 'copy.jsonl'

        def run_scan(*, fast, copy=False, override_row=None, override_line=None):
            if override_line is not None:
                part_file.write_text(override_line, encoding='utf-8')
            else:
                part_file.write_text(json.dumps(obj, ensure_ascii=False) + '\n', encoding='utf-8')
            use_row = override_row or row
            output_part = (lambda _idx: copy_target.open('w', encoding='utf-8')) if copy else None
            with (patch.object(delivery, '_part_inventory', return_value=[dict(part_no=1, row_count=1, first_line=1, last_line=1)]),
                  patch.object(delivery, 'mappings', return_value=planned),
                  patch.object(delivery, 'qualified_rows', return_value=iter([(use_row, obj)])),
                  patch.object(delivery, 'validate_sample', side_effect=lambda x, **kw: x),
                  patch.object(delivery, '_verify_assigned_state'),
                  patch.object(delivery.sampling.Sampling, 'from_ledger',
                               return_value=Mock(errors=[], accepted=None, bind=Mock(), summary=Mock(return_value={}))),
                  patch.object(delivery, 'rebuild') as rebuild_mock):
                stats, _ = delivery.scan(store, batch, counter, output_part=output_part, fast=fast)
                return stats, rebuild_mock

        stats, rebuild_mock = run_scan(fast=True, copy=True)
        self.assertEqual(stats['rows'], 1)
        self.assertEqual(stats['total_tokens'], 32000)
        counter.count.assert_not_called()
        rebuild_mock.assert_not_called()

        # Tampered text (SHA-256 mismatch) must still fail in fast mode.
        bad_obj = json.loads(json.dumps(obj))
        bad_obj['text'] = text + 'tampered'
        with self.assertRaisesRegex(ValueError, 'Wrong ID/body/meta|digest'):
            run_scan(fast=True, override_line=json.dumps(bad_obj) + '\n')

        # Tampered token_count (< 32000) must still fail in fast mode.
        short_row = dict(row, token_count=100)
        with self.assertRaisesRegex(ValueError, 'digest or token count'):
            run_scan(fast=True, override_row=short_row)

        # Default strict mode still calls counter.count().
        run_scan(fast=False, copy=False)
        counter.count.assert_called_once_with(text)

    def test_reference_delivery_fast_and_default_flags(self):
        fake_gate = Mock()
        fake_stats = {'rows': 100, 'language_share': reference_delivery.delivery.language_share_report({'Python': 50, 'Go': 50})}
        env = {'DATACOLLECT_REFERENCE_PACK': str(self.work), 'QWEN_TOKENIZER': 'tok.json'}

        for fast, expected_exact, expect_jobs, expected_verify_flag in [
            (False, '100', False, '--recount-all'),
            (True, '20', True, '--recount-sample'),
        ]:
            with (patch.dict(os.environ, env, clear=False),
                  patch.object(reference_delivery.reference, 'checks', return_value=fake_gate),
                  patch.object(reference_delivery, 'CounterTokens', return_value=Mock()),
                  patch.object(reference_delivery.delivery, 'verify_delivery', return_value=fake_stats) as vd,
                  patch.object(reference_delivery, 'documents', return_value=[]),
                  patch.object(reference_delivery, 'finished_audit_rows', return_value=[]),
                  patch.object(reference_delivery.delivery, 'batch_row', return_value={'status': 'internal_verified', 'batch_id': 1}),
                  patch.object(reference_delivery.delivery, 'mappings', return_value=[]),
                  patch.object(reference_delivery.delivery, 'qualified_sources', return_value=iter([])),
                  patch.object(reference_delivery, 'audit_finished', return_value=dict(
                      records=100, blocked_records=0, observation_records=0,
                      exact_recount_records=100)) as audit,
                  patch('datacollect.verify_package.verify_directory', return_value=(
                      Mock(rows=[], failed=[]), dict(records=100, failed_count=0))) as independent,
                  patch.object(reference_delivery.subprocess, 'run', return_value=Mock(returncode=0, stdout='', stderr='')) as run):
                out_dir = self.work / ('fast' if fast else 'strict')
                reference_delivery.export(None, 'fixture', out_dir, fast=fast, qc_jobs=3 if fast else None)
            self.assertEqual(vd.call_args.kwargs['fast'], fast)
            self.assertEqual(run.call_count, 3)
            audit.assert_called_once()
            independent.assert_called_once()
            self.assertEqual(independent.call_args.kwargs['recount_sample'], 0.05 if fast else 1.0)
            qc_cmd = list(run.call_args_list[0].args[0])
            verify_cmd = list(run.call_args_list[2].args[0])
            self.assertEqual(qc_cmd[qc_cmd.index('--exact-n') + 1], expected_exact)
            if expect_jobs:
                self.assertIn('--jobs', qc_cmd)
                self.assertEqual(qc_cmd[qc_cmd.index('--jobs') + 1], '3')
            else:
                self.assertNotIn('--jobs', qc_cmd)
            self.assertIn(expected_verify_flag, verify_cmd)
            if fast:
                self.assertEqual(verify_cmd[verify_cmd.index('--recount-sample') + 1], '0.05')


if __name__ == '__main__':
    unittest.main()
