"""Offline leased-batch recovery and independent Repo retrieval cost limits."""
from copy import deepcopy
import io
import json
import os
from pathlib import Path
import re
import subprocess
import tarfile
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch
from urllib.error import HTTPError

from datacollect import github_native as gh, http_client as http, pipeline
from datacollect.assembly import build
from datacollect.git_material import (GitObjects, RepoCostDeferred, fetch_codeload_repo,
                                      prescreen_repo_cost, repo_disk_kb_limit)
from tests.test_github_native import page, repo


class CostBatchTests(unittest.TestCase):
    def setUp(self):
        self.work = Path(self.enterContext(TemporaryDirectory()))
        self.enterContext(patch.dict(os.environ, {}, clear=True))
        self.enterContext(patch.object(gh, 'Opener', side_effect=AssertionError('Unexpected network')))
        self.enterContext(patch.object(http, 'Opener', side_effect=AssertionError('Unexpected network')))
        self.enterContext(patch('builtins.print'))

    def rows(self, count=20):
        return [dict(gh.candidate('org/fixture', number=n), boundary_note=json.dumps(dict(
            repository_id='R_fixture', pull_counts=dict(commits=1, reviewThreads=0, closingIssuesReferences=0))))
            for n in range(1, count + 1)]

    def test_default_ten_unknown_counts_five_slim_twenty_explicit_only(self):
        with patch.dict(os.environ, DATACOLLECT_PR_SLIM='1'):
            self.assertEqual(gh.pr_batch_size(self.rows()), 10)
            self.assertEqual(gh.pr_batch_size([{}]), 5)
            with patch.dict(os.environ, DATACOLLECT_PR_BATCH='20'):
                self.assertEqual(gh.pr_batch_size([{}]), 20)
        self.assertEqual(gh.pr_batch_size(self.rows()), 10)

    def test_twenty_to_ten_to_five_recovery_meters_shared_attempts_once(self):
        rows, calls = self.rows(), []
        def request(project, numbers, *args, **kwargs):
            calls.append(list(numbers))
            http._count('graphql_requests', 1)
            http._count('graphql_cost', 2)
            http._count('bytes_in', 37)
            if len(numbers) > 5:
                raise HTTPError('fixture', 504, 'timeout', {}, None)
            return repo(**{f'p{n}': dict(number=n) for n in numbers})
        with patch.dict(os.environ, DATACOLLECT_PR_SLIM='1'), patch.object(gh, '_repository', side_effect=request):
            gh.prefetch_details(rows)
        self.assertEqual([len(c) for c in calls], [20, 10, 5, 5, 5, 5])
        self.assertEqual([r['_detail'][1]['number'] for r in rows], list(range(1, 21)))
        self.assertEqual(sum(r.get('_traffic', {}).get('graphql_requests', 0) for r in rows), 6)
        self.assertEqual(sum(r.get('_traffic', {}).get('graphql_cost', 0) for r in rows), 12)
        self.assertEqual(sum(r.get('_traffic', {}).get('bytes_in', 0) for r in rows), 222)

    def test_terminal_errors_and_throttle_never_split_or_retry_siblings(self):
        for code in (401, 403, 429):
            rows = self.rows()
            error = HTTPError('fixture', code, 'blocked', {}, None)
            with patch.dict(os.environ, DATACOLLECT_PR_SLIM='1'), patch.object(gh, '_repository', side_effect=error) as query:
                gh.prefetch_details(rows)
            query.assert_called_once()
            self.assertTrue(all(r['_detail_error'] is error for r in rows))
        rows = self.rows()
        with patch.dict(os.environ, DATACOLLECT_PR_SLIM='1'), patch.object(gh, '_repository', side_effect=[
                TimeoutError(), HTTPError('fixture', 503, 'slow down', {'Retry-After': '60'}, None)]) as query:
            gh.prefetch_details(rows)
        self.assertEqual(query.call_count, 2)
        self.assertTrue(all(isinstance(r['_detail_error'], HTTPError) for r in rows))

    def test_partial_permission_error_is_per_item_without_individual_refetch(self):
        failure = ValueError('forbidden')
        failure.graphql_error_types = {'FORBIDDEN'}
        rows = self.rows(2)
        shared = repo(p2=dict(number=2), _pull_errors={'p1': failure})
        with patch.object(gh, '_repository', return_value=shared) as query:
            gh.prefetch_details(rows)
        query.assert_called_once()
        self.assertIs(rows[0]['_detail_error'], failure)
        self.assertEqual(rows[1]['_detail'][1]['number'], 2)

    def test_five_failures_preserve_each_row_error_without_single_requests(self):
        rows = self.rows()
        with patch.dict(os.environ, DATACOLLECT_PR_SLIM='1'), patch.object(gh, '_repository', side_effect=TimeoutError()) as query:
            gh.prefetch_details(rows)
        self.assertEqual([len(c.args[1]) for c in query.call_args_list], [20, 10, 5, 5, 5, 5])
        self.assertTrue(all(isinstance(r['_detail_error'], TimeoutError) for r in rows))

    def test_estimate_prescreen_before_remote_io_pr_and_saved_original_unaffected(self):
        row = dict(gh.candidate('org/fixture', 'a'*40), repo_disk_kb=20481, item_id=7)
        with patch.object(gh, '_repo_source') as remote:
            with self.assertRaisesRegex(RepoCostDeferred, 'estimate'):
                gh.collect(Mock(work=self.work), row)
        remote.assert_not_called()
        self.assertEqual(repo_disk_kb_limit(), 20480)
        for kind, saved, estimate in [('pr', False, 999999), ('repo', True, 999999),
                                      ('repo', False, None), ('repo', False, 20480)]:
            prescreen_repo_cost(dict(row, kind=kind, raw_location='raw/saved' if saved else None,
                                    repo_disk_kb=estimate))
        with patch.dict(os.environ, DATACOLLECT_REPO_MAX_DISK_KB='0'):
            prescreen_repo_cost(row)
        with patch.dict(os.environ, DATACOLLECT_REPO_MAX_DISK_KB='16384'):
            with self.assertRaises(RepoCostDeferred):
                prescreen_repo_cost(dict(row, repo_disk_kb=17000))

    def test_cost_defer_uses_same_id_without_quality_rejection(self):
        store = Mock()
        row = dict(kind='repo', item_id=8)
        def costly(*args):
            raise RepoCostDeferred('Repo cost policy: estimate above configured ceiling')
        pipeline.process(store, row, None, fetcher=costly)
        store.defer_repo_cost.assert_called_once_with(row, 'Repo cost policy: estimate above configured ceiling',
            budget_kind='fetch_bytes', budget_limit=None)
        store.finish.assert_not_called()

    def test_codeload_stops_at_actual_compressed_budget_as_cost_not_quality(self):
        response = Mock()
        response.__enter__ = Mock(return_value=io.BytesIO(b'x' * 40))
        response.__exit__ = Mock(return_value=False)
        opener = Mock()
        opener.open.return_value = response
        with patch.dict(os.environ, DATACOLLECT_REPO_FETCH_MAX_BYTES='32'):
            with self.assertRaisesRegex(RepoCostDeferred, 'actual compressed'):
                fetch_codeload_repo(self.work, 'org/fixture', 'a'*40, opener=opener)

    def test_codeload_extracted_limit_records_its_processing_budget(self):
        archive = io.BytesIO()
        with tarfile.open(fileobj=archive, mode='w:gz') as tar:
            member = tarfile.TarInfo('fixture/LICENSE')
            member.size = 64
            tar.addfile(member, io.BytesIO(b'x' * member.size))
        response = Mock()
        response.__enter__ = Mock(return_value=io.BytesIO(archive.getvalue()))
        response.__exit__ = Mock(return_value=False)
        opener = Mock()
        opener.open.return_value = response
        with patch.dict(os.environ, DATACOLLECT_PROCESS_MAX_BYTES='32', DATACOLLECT_REPO_FETCH_MAX_BYTES='100000'):
            with self.assertRaisesRegex(RepoCostDeferred, 'extracted') as caught:
                fetch_codeload_repo(self.work, 'org/fixture', 'a'*40, opener=opener)
        self.assertEqual((caught.exception.budget_kind, caught.exception.budget_limit), ('extracted_bytes', 32))

    def local_source(self):
        source = self.work / 'source'
        source.mkdir()
        def git(*args):
            return subprocess.check_output(['git', '-c', 'user.name=Fixture', '-c',
                'user.email=fixture@example.invalid', '-c', 'commit.gpgsign=false', *args],
                cwd=source, text=True).strip()
        git('init', '-q')
        git('config', 'uploadpack.allowFilter', 'true')
        git('config', 'uploadpack.allowAnySHA1InWant', 'true')
        (source / 'LICENSE').write_text('MIT License\n')
        (source / 'code.py').write_text('def old():\n    return 1\n')
        git('add', '.')
        git('commit', '-qm', 'base')
        base = git('rev-parse', 'HEAD')
        (source / 'code.py').write_text('def changed():\n    return 2\n')
        git('commit', '-qam', 'feature')
        return source, base, git('rev-parse', 'HEAD')

    def test_actual_git_growth_budget_stops_complete_and_selective_repo_downloads(self):
        source, _, head = self.local_source()
        for transport in ('git', 'selective'):
            cache = GitObjects(self.work / transport, 'org/fixture')
            cache.remote = source.as_uri()
            with patch.dict(os.environ, DATACOLLECT_REPO_TRANSPORT=transport, DATACOLLECT_REPO_FETCH_MAX_BYTES='1'):
                with self.assertRaisesRegex(RepoCostDeferred, 'actual Git object cache growth'):
                    cache.read(dict(kind='repo', sha=head), [], None)
            # The cost ceiling is Repo-only. PR material is independently eligible.
            pr = GitObjects(self.work / ('pr-' + transport), 'org/fixture')
            pr.remote = source.as_uri()
            with patch.dict(os.environ, DATACOLLECT_REPO_FETCH_MAX_BYTES='1'):
                material = dict(kind='pr', sha=head)
                pr.read(material, [dict(oid=head, message='feature')], [dict(path='code.py', changeType='MODIFIED')])
            self.assertIn('return 2', next(f['text'] for f in material['files'] if f['path']=='code.py'))

    def test_same_twenty_prs_ten_fifteen_twenty_match_source_git_and_final_assembly(self):
        source, base, head = self.local_source()
        store = Mock(work=self.work)
        store.prefetch_prs.return_value = []
        outputs, requests = [], []
        def pull(n):
            return dict(id=f'P{n}', number=n, state='MERGED', merged=True,
                title=f'Implement behaviour {n}', body='Complete change description', author=None,
                createdAt='2025-01-01', closedAt='2025-01-02', mergedAt='2025-01-02',
                mergeCommit=None, headRefOid=head, baseRefOid=base, changedFiles=1,
                comments=page(), reviews=page(), reviewThreads=page(), closingIssuesReferences=page(),
                commits=page(dict(commit=dict(oid=head, message='feature'))),
                files=page(dict(path='code.py', changeType='MODIFIED')))
        def query(query, **kwargs):
            ns = [int(n) for n in re.findall(r'pullRequest\(number:(\d+)\)', query)]
            requests[-1] += 1
            return dict(repository=repo(**({f'p{n}': pull(n) for n in ns} if len(ns)>1 else {'pullRequest':pull(ns[0])})))
        for size in (10, 15, 20):
            rows, result = self.rows(), []
            requests.append(0)
            cache = GitObjects(self.work / str(size), 'org/fixture')
            cache.remote = source.as_uri()
            cache.ensure([base, head], depth=5)  # Local fixture; no network URL.
            with patch.dict(os.environ, DATACOLLECT_PR_SLIM='1', DATACOLLECT_PR_BATCH=str(size)), \
                    patch.object(gh, 'graphql', side_effect=query), \
                    patch('datacollect.git_material.GitObjects', return_value=cache):
                for start in range(0, len(rows), size):
                    gh.prefetch_details(rows[start:start+size])
                for row in rows:
                    raw, rights, proof = gh.collect(store, row)
                    text, assembly = build(row, raw)
                    result.append((json.loads(raw), rights, text, assembly, proof['pages']))
            outputs.append(deepcopy(result))
        self.assertEqual(requests, [2, 2, 1])
        self.assertEqual(outputs[0], outputs[1])
        self.assertEqual(outputs[0], outputs[2])
