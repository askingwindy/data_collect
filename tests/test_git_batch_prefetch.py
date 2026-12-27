"""Compare immutable PR material from independent local cold Git caches."""
from copy import deepcopy
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import ANY, Mock, patch

from datacollect.git_material import GitObjects
from datacollect.pipeline import prefetch_single_commit_git
from datacollect.store import TaskOwnershipError


class GitBatchPrefetchTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.src = self.root / 'source'
        self.src.mkdir()
        self.git('init', '-q')
        (self.src / 'LICENSE').write_text('MIT License\n')
        (self.src / 'README.md').write_text('Project documentation\n')
        (self.src / 'src').mkdir()
        (self.src / 'src/a.py').write_text('value = 0\n')
        self.git('add', '.')
        self.git('commit', '-qm', 'base')
        self.base = self.git('rev-parse', 'HEAD')
        self.heads = []
        for number in range(1, 4):
            self.git('checkout', '-q', '-B', f'pr-{number}', self.base)
            (self.src / 'src/a.py').write_text(f'value = {number}\n')
            self.git('commit', '-qam', f'feature {number}')
            self.heads.append(self.git('rev-parse', 'HEAD'))
        self.rows = [self.row(n, head) for n, head in enumerate(self.heads, 1)]
        self.store = Mock(work=self.root / 'batch')
        self.enterContext(patch.dict(os.environ, DATACOLLECT_GIT_BATCH='1', DATACOLLECT_PR_SLIM='1'))

    def git(self, *args):
        return subprocess.check_output(
            ['git', '-c', 'user.name=Fixture', '-c', 'user.email=test@example.invalid',
             '-c', 'commit.gpgsign=false', *args], cwd=self.src, text=True).strip()

    def row(self, number, head):
        repo = dict(id='R_fixture', nameWithOwner='org/fixture', isPrivate=False, isFork=False,
                    isMirror=False, defaultBranchRef={'target': {'oid': head}})
        pr = dict(id=f'PR_{number}', number=number, merged=True, state='MERGED', mergedAt='2026-01-01',
                  commits={'totalCount': 1}, baseRefOid=self.base, headRefOid=head)
        return dict(item_id=number, kind='pr', project='org/fixture', native_key=f'pull/{number}',
                    boundary_note=json.dumps({'repository_id': 'R_fixture'}), _detail=(repo, pr),
                    _traffic={'graphql_cost': 3, 'graphql_requests': 1})

    def cache(self, name):
        cache = GitObjects(self.root / name, 'org/fixture')
        cache.remote = self.src.as_uri()
        return cache

    def read(self, cache, head):
        commits, changed = cache.reconstruct_pr(self.base, head, None, 1, 1)
        source = dict(kind='pr', sha=head)
        cache.read(source, commits, changed)
        return source

    def test_one_fetch_matches_three_independent_single_pr_fetches_byte_for_byte(self):
        baseline, batched = self.cache('baseline'), self.cache('batch')
        expected = [self.read(baseline, head) for head in self.heads]
        before = deepcopy(self.rows)
        with patch('datacollect.git_material.GitObjects', return_value=batched):
            prefetch_single_commit_git(self.store, self.rows)
        actual = [self.read(batched, head) for head in self.heads]
        self.assertEqual((baseline.fetches, batched.fetches), (3, 1))
        self.assertEqual([json.dumps(s, sort_keys=True).encode() for s in actual],
                         [json.dumps(s, sort_keys=True).encode() for s in expected])
        self.assertEqual(self.rows, before)
        self.store.record_traffic.assert_called_once_with(
            self.rows[0], 1, 0,
            usage=dict(graphql_cost=0, graphql_requests=0, graphql_unknown=0, git_batch_fetches=1,
                       bytes_complete=False, elapsed_s=ANY))
        self.assertGreaterEqual(self.store.record_traffic.call_args.kwargs['usage']['elapsed_s'], 0)
        # A different reader uses the immutable shared cache without another fetch.
        warm = self.cache('batch')
        self.assertEqual(self.read(warm, self.heads[0]), expected[0])
        self.assertEqual(warm.fetches, 0)

    def test_invalid_peer_sha_falls_back_to_individual_fixed_commit_without_losing_details(self):
        baseline, batched = self.cache('baseline'), self.cache('batch')
        expected = self.read(baseline, self.heads[0])
        self.rows[1]['_detail'][1]['headRefOid'] = 'e' * 40
        before = deepcopy(self.rows)
        with patch('datacollect.git_material.GitObjects', return_value=batched):
            prefetch_single_commit_git(self.store, self.rows[:2])
        self.assertEqual(batched.fetches, 1)
        self.store.record_traffic.assert_called_once()
        self.assertEqual(self.read(batched, self.heads[0]), expected)
        self.assertEqual(self.rows, before)

    def test_unverified_multicommit_private_stale_and_mismatched_rows_are_not_batched(self):
        mutations = [
            lambda r: r['_detail'][1]['commits'].update(totalCount=2),
            lambda r: r['_detail'][0].update(isPrivate=True),
            lambda r: r['_detail'][0].update(isFork=True),
            lambda r: r['_detail'][0].update(nameWithOwner='org/another'),
            lambda r: r['_detail'][0].update(id='R_changed'),
            lambda r: r['_detail'][1].update(number=88),
            lambda r: r['_detail'][1].update(headRefOid='invalid'),
            lambda r: r['_detail'][1].update(merged=False),
            lambda r: r.update(raw_location='raw/1/1.bin'),
            lambda r: r.pop('_detail'),
        ]
        for mutate in mutations:
            rows = deepcopy(self.rows[:2])
            mutate(rows[1])
            with self.subTest(row=rows[1]), patch('datacollect.git_material.GitObjects') as cls:
                prefetch_single_commit_git(self.store, rows)
                cls.assert_not_called()
        self.store.check_fetch_owner.side_effect = [None, TaskOwnershipError('stopped')]
        with patch('datacollect.git_material.GitObjects') as cls:
            prefetch_single_commit_git(self.store, self.rows[:2])
            cls.assert_not_called()

    def test_default_disabled_and_non_slim_keep_existing_download_path(self):
        for settings in [dict(DATACOLLECT_GIT_BATCH='0'), dict(DATACOLLECT_PR_SLIM='0')]:
            with patch.dict(os.environ, settings), patch('datacollect.git_material.GitObjects') as cls:
                prefetch_single_commit_git(self.store, self.rows)
                cls.assert_not_called()

    def complete_multi_row(self):
        self.git('config', 'uploadpack.allowFilter', 'true')
        self.git('config', 'uploadpack.allowAnySHA1InWant', 'true')
        self.git('checkout', '-q', '-B', 'multi', self.heads[0])
        (self.src / 'src/a.py').write_text('value = 4\n')
        self.git('commit', '-qam', 'feature second')
        head = self.git('rev-parse', 'HEAD')
        row = self.row(4, head)
        pr = row['_detail'][1]
        pr.update(changedFiles=1, commits=dict(totalCount=2,
            pageInfo=dict(hasNextPage=False, endCursor=None), nodes=[
                dict(commit=dict(oid=self.heads[0], message='feature 1\n')),
                dict(commit=dict(oid=head, message='feature second\n'))]),
            files=dict(totalCount=1, pageInfo=dict(hasNextPage=False, endCursor=None),
                       nodes=[dict(path='src/a.py', changeType='MODIFIED')]))
        return row

    def test_selective_complete_multi_inventory_batches_metadata_and_preserves_material(self):
        multi = self.complete_multi_row()
        baseline = self.cache('multi-complete')
        pr = multi['_detail'][1]
        commits, changed = baseline.reconstruct_pr(self.base, pr['headRefOid'], None, 2, 1)
        expected = dict(kind='pr', sha=pr['headRefOid'])
        baseline.read(expected, commits, changed)
        with patch.dict(os.environ, DATACOLLECT_GIT_SELECTIVE='1'):
            batched = self.cache('multi-batch')
            before = deepcopy([multi, self.rows[1]])
            with patch('datacollect.git_material.GitObjects', return_value=batched):
                prefetch_single_commit_git(self.store, [multi, self.rows[1]])
            self.assertEqual(batched.fetches, 1)
            actual = dict(kind='pr', sha=pr['headRefOid'])
            batched.read(actual, commits, changed)
            # One explicit body batch; no per-item commit/parent fetches.
            self.assertEqual(batched.fetches, 2)
            self.assertEqual(actual, expected)
            self.assertEqual([multi, self.rows[1]], before)

    def test_incomplete_or_invalid_multi_inventory_keeps_individual_fallback(self):
        multi = self.complete_multi_row()
        mutations = [
            lambda p: p['commits']['pageInfo'].update(hasNextPage=True),
            lambda p: p['files']['pageInfo'].update(hasNextPage=True),
            lambda p: p['commits'].update(totalCount=3),
            lambda p: p['files'].update(totalCount=2),
            lambda p: p.update(changedFiles=2),
            lambda p: p['commits']['nodes'][-1]['commit'].update(oid=self.base),
            lambda p: p['commits']['nodes'][0]['commit'].update(oid='invalid'),
            lambda p: p['commits']['nodes'][0]['commit'].pop('message'),
            lambda p: p['commits']['nodes'][0]['commit'].update(oid=p['headRefOid']),
            lambda p: p['files']['nodes'][0].update(changeType='INVALID'),
        ]
        for mutate in mutations:
            bad = deepcopy(multi)
            mutate(bad['_detail'][1])
            with self.subTest(mutate=mutate), patch.dict(os.environ, DATACOLLECT_GIT_SELECTIVE='1'), \
                    patch('datacollect.git_material.GitObjects') as cls:
                prefetch_single_commit_git(self.store, [bad, self.rows[1]])
                cls.assert_not_called()
        with patch.dict(os.environ, DATACOLLECT_GIT_SELECTIVE='0'), \
                patch('datacollect.git_material.GitObjects') as cls:
            prefetch_single_commit_git(self.store, [multi, self.rows[1]])
            cls.assert_not_called()

    def test_complete_merge_inventory_warms_both_parents_without_item_metadata_fetch(self):
        multi = self.complete_multi_row()
        self.git('checkout', '-q', '-B', 'upstream', self.base)
        (self.src / 'b.py').write_text('upstream = True\n')
        self.git('add', '.')
        self.git('commit', '-qm', 'upstream')
        self.git('checkout', '-q', 'multi')
        self.git('merge', '-q', '--no-ff', '-m', 'merge upstream', 'upstream')
        head = self.git('rev-parse', 'HEAD')
        pr = multi['_detail'][1]
        shas = self.git('rev-list', '--reverse', '--topo-order', f'{self.base}..{head}').splitlines()
        pr.update(headRefOid=head, changedFiles=2)
        pr['commits'].update(totalCount=len(shas), nodes=[dict(commit=dict(
            oid=oid, message=self.git('show', '-s', '--format=%B', oid) + '\n')) for oid in shas])
        pr['files'].update(totalCount=2, nodes=[dict(path='src/a.py', changeType='MODIFIED'),
                                               dict(path='b.py', changeType='ADDED')])
        full = self.cache('merge-complete')
        commits, changed = full.reconstruct_pr(self.base, head, None, len(shas), 2)
        expected = dict(kind='pr', sha=head)
        full.read(expected, commits, changed)
        with patch.dict(os.environ, DATACOLLECT_GIT_SELECTIVE='1'):
            batched = self.cache('merge-batch')
            with patch('datacollect.git_material.GitObjects', return_value=batched):
                prefetch_single_commit_git(self.store, [multi, self.rows[1]])
            self.assertEqual(batched.fetches, 1)
            actual = dict(kind='pr', sha=head)
            batched.read(actual, commits, changed)
            self.assertEqual(batched.fetches, 2)
            self.assertEqual(actual, expected)


if __name__ == '__main__':
    unittest.main()
