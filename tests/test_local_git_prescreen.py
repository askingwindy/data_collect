"""Unit tests for pre-GraphQL local Git fast PR prescreening."""
from hashlib import sha256
from copy import deepcopy
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest import mock

from datacollect import pipeline
from datacollect import github_native as gh
from datacollect.git_material import GitObjects, LOCAL_GIT_SHORT_BYTE_LIMIT


QUIET = dict(commits=1, comments=0, reviews=0, reviewThreads=0, closingIssuesReferences=0, body_bytes=0)


def _find_audit_number(project):
    for n in range(1, 5000):
        if int(sha256(f'{project}#{n}'.encode()).hexdigest(), 16) % 100 == 0:
            return n
    raise RuntimeError('No audit PR number found')


def _find_non_audit_numbers(project, count=10):
    found = []
    for n in range(1, 5000):
        if int(sha256(f'{project}#{n}'.encode()).hexdigest(), 16) % 100 != 0:
            found.append(n)
            if len(found) == count:
                return found
    raise RuntimeError('Not enough non-audit PR numbers found')


class LocalGitPrescreenTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.work = Path(self.tmp.name)
        self.project = 'acme/widget'
        self.src = self.work / 'src_repo'
        self.src.mkdir()
        self._git(self.src, 'init', '-b', 'main')
        self._git(self.src, 'config', 'user.name', 'Test User')
        self._git(self.src, 'config', 'user.email', 'test@example.com')

        # Base commit with a small file and a 120 KB code file.
        (self.src / 'small.py').write_text('x = 1\n', encoding='utf-8')
        big_lines = ['def fn_%d(): return %d\n' % (i, i) for i in range(6000)]
        big_text = ''.join(big_lines)
        self.assertGreater(len(big_text.encode('utf-8')), 100_000)
        (self.src / 'big.py').write_text(big_text, encoding='utf-8')
        self._git(self.src, 'add', '.')
        self._git(self.src, 'commit', '-m', 'base')
        self.base_sha = self._git(self.src, 'rev-parse', 'HEAD').strip()

        self.git_obj = GitObjects(self.work, self.project)
        self.git_obj.root.parent.mkdir(parents=True, exist_ok=True)

    def tearDown(self):
        self.tmp.cleanup()

    def _git(self, cwd, *args):
        proc = subprocess.run(
            ['git', *args],
            cwd=cwd,
            capture_output=True,
            text=True,
            check=True,
            env=dict(os.environ, GIT_TERMINAL_PROMPT='0', LC_ALL='C'),
        )
        return proc.stdout

    def _sync_bare(self):
        if not (self.git_obj.root / 'HEAD').exists():
            subprocess.run(
                ['git', 'clone', '--bare', str(self.src), str(self.git_obj.root)],
                check=True, capture_output=True,
            )
        subprocess.run(
            ['git', 'fetch', '--force', str(self.src), 'refs/heads/*:refs/heads/*', 'refs/cache/*:refs/cache/*'],
            cwd=self.git_obj.root, check=True, capture_output=True,
        )

    def _make_pr_branch(self, number, commits):
        """Create a branch from base_sha with list of (files_dict, message) commits."""
        branch = f'pr-{number}'
        self._git(self.src, 'checkout', '-B', branch, self.base_sha)
        for files, msg in commits:
            for rel, content in files.items():
                path = self.src / rel
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(content, encoding='utf-8')
                self._git(self.src, 'add', rel)
            self._git(self.src, 'commit', '-m', msg)
        head_sha = self._git(self.src, 'rev-parse', 'HEAD').strip()
        self._git(self.src, 'update-ref', f'refs/cache/pull/{number}', head_sha)
        self._git(self.src, 'checkout', 'main')
        return head_sha

    def _row(self, item_id, number, boundary_note=None):
        return dict(
            item_id=item_id,
            channel='GitHub',
            project=self.project,
            kind='pr',
            native_key=f'pull/{number}',
            url=f'https://github.com/{self.project}/pull/{number}',
            raw_location=None,
            rights_location=None,
            boundary_note=json.dumps(boundary_note) if isinstance(boundary_note, dict) else boundary_note,
        )

    def _detail_row(self, item, number, head, **updates):
        pr = dict(id=f'P{number}', number=number, merged=True, mergedAt='2026-01-01', state='MERGED',
                  baseRefOid=self.base_sha, headRefOid=head, changedFiles=1, body='真实描述',
                  commits=dict(totalCount=1, nodes=[dict(commit=dict(oid=head))],
                               pageInfo=dict(hasNextPage=False)))
        pr.update({key: dict(totalCount=0, nodes=[], pageInfo=dict(hasNextPage=False, endCursor=None))
                   for key in ('comments', 'reviews', 'reviewThreads', 'closingIssuesReferences')})
        pr.update(updates)
        repo = dict(id='R_fixture', nameWithOwner=self.project, isPrivate=False, isFork=False, isMirror=False,
                    defaultBranchRef=dict(target=dict(oid=head)), description='Fixture',
                    repositoryTopics=dict(nodes=[]))
        row = self._row(item, number, dict(repository_id='R_fixture', pull_counts=dict(source='gharchive')))
        row['_detail'] = (repo, pr)
        return row

    def test_live_details_reuse_current_counts_without_api_or_heavy_body_reads(self):
        ci, code = _find_non_audit_numbers(self.project, 2)
        ci_head = self._make_pr_branch(ci, [({'.github/dependabot.yml': 'name: ci\n'}, 'ci')])
        code_head = self._make_pr_branch(code, [({'small.py': 'value = 2\n'}, 'x' * 100_000)])
        self._sync_bare()
        rows = [self._detail_row(1, ci, ci_head), self._detail_row(2, code, code_head)]
        original = deepcopy(rows)
        store = mock.Mock(work=self.work)
        with (mock.patch.dict(os.environ, DATACOLLECT_LOCAL_GIT_PRESCREEN='1'),
              mock.patch.object(gh, 'graphql', side_effect=AssertionError('extra API')),
              mock.patch.object(self.git_obj, 'sizes', side_effect=AssertionError('unneeded sizes')),
              mock.patch.object(self.git_obj, 'blobs', side_effect=AssertionError('unneeded blobs'))):
            gh.prescreen_details(store, rows, git=self.git_obj)
        self.assertTrue(rows[0]['_detail_prescreen']['reject'])
        self.assertFalse(rows[1]['_detail_prescreen']['reject'])
        for row, before in zip(rows, original, strict=True):
            self.assertEqual(row['boundary_note'], before['boundary_note'])
            self.assertEqual(row['_detail'], before['_detail'])
        usage = store.record_traffic.call_args.kwargs['usage']
        self.assertEqual([usage[k] for k in ('local_git_after_candidates', 'local_git_after_eligible',
                                             'local_git_after_checked', 'local_git_after_rejected')], [2, 2, 2, 1])
        self.assertTrue(all(type(v) in (int, float, bool) for v in usage.values()))
        self.assertGreaterEqual(usage['elapsed_s'], 0)
        self.assertIs(type(usage['bytes_complete']), bool)
        self.assertEqual(self.git_obj.fetches, 0)
        fresh = gh._live_prescreen_row(rows[1], *rows[1]['_detail'])
        self.assertEqual(json.loads(fresh['boundary_note'])['pull_counts']['body_bytes'], len('真实描述'.encode()))

    def test_missing_nonempty_inconsistent_or_historical_counts_never_become_live_zeros(self):
        row = self._detail_row(1, 1, 'a' * 40)
        for mutate in [lambda p: p.pop('body'), lambda p: p.update(body=None),
                       lambda p: p['commits'].update(totalCount=2),
                       lambda p: p['reviewThreads'].update(totalCount=1),
                       lambda p: p['reviews'].pop('totalCount'),
                       lambda p: p['comments'].update(totalCount=False),
                       lambda p: p['comments'].update(nodes=[dict(id='new')]),
                       lambda p: p['closingIssuesReferences']['pageInfo'].update(hasNextPage=True)]:
            bad = deepcopy(row)
            mutate(bad['_detail'][1])
            self.assertIsNone(gh._live_prescreen_row(bad, *bad['_detail']))
        unknown = deepcopy(row)
        unknown['_detail'][1]['reviews'].pop('totalCount')
        store = mock.Mock(work=self.work)
        with (mock.patch.dict(os.environ, DATACOLLECT_LOCAL_GIT_PRESCREEN='1'),
              mock.patch('datacollect.git_material.GitObjects') as reader):
            gh.prescreen_details(store, [unknown])
        reader.assert_not_called()
        self.assertEqual(store.record_traffic.call_args.kwargs['usage']['local_git_after_candidates'], 1)
        self.assertEqual(store.record_traffic.call_args.kwargs['usage']['local_git_after_eligible'], 0)
        historical = self._row(1, 1, dict(base_sha=self.base_sha, head_sha='a' * 40,
                                         pull_counts=dict(QUIET, source='gharchive')))
        with mock.patch.object(self.git_obj, '_local_commits') as probe:
            self.assertEqual(self.git_obj.prescreen_pr_batch([historical]), {})
            probe.assert_not_called()

    def test_advanced_live_base_uses_unique_parent_but_file_mismatch_fails_open(self):
        n, = _find_non_audit_numbers(self.project, 1)
        head = self._make_pr_branch(n, [({'.github/dependabot.yml': 'name: ci\n'}, 'ci')])
        # Advance main independently; the PR still consists of the one pinned commit.
        (self.src / 'unrelated.py').write_text('value = 7\n')
        self._git(self.src, 'add', '.')
        self._git(self.src, 'commit', '-m', 'advance main')
        advanced = self._git(self.src, 'rev-parse', 'HEAD').strip()
        self._sync_bare()
        row = self._detail_row(1, n, head, baseRefOid=advanced)
        fresh = gh._live_prescreen_row(row, *row['_detail'])
        verdict = self.git_obj.prescreen_pr_batch([fresh], housekeeping_only=True)
        self.assertTrue(verdict[n]['reject'])
        row['_detail'][1]['changedFiles'] = 2
        wrong = gh._live_prescreen_row(row, *row['_detail'])
        self.assertEqual(self.git_obj.prescreen_pr_batch([wrong], housekeeping_only=True), {})

    def test_first_screen_rejection_preserves_shared_graphql_metering(self):
        row = self._detail_row(1, 1, 'a' * 40)
        row['_detail_prescreen'] = dict(stage='after_details', applicable=True, reject=True,
                                        reason_code='trivial_pr_change', reason='Trivial PR change (ci_only)')
        row['_traffic'] = dict(requests=1, bytes_in=123, graphql_cost=2, graphql_requests=1, graphql_priced=1)
        store = mock.Mock(work=self.work)
        git = mock.Mock(fetches=0)
        with (mock.patch('datacollect.git_material.GitObjects', return_value=git),
              self.assertRaises(gh.LocalGitRejected)):
            gh.collect(store, row)
        git.reconstruct_pr.assert_not_called()
        self.assertEqual(store.record_traffic.call_args.args[1:], (1, 123))
        usage = store.record_traffic.call_args.kwargs['usage']
        self.assertEqual({key: usage[key] for key in ('graphql_cost', 'graphql_requests', 'graphql_unknown')},
                         dict(graphql_cost=2, graphql_requests=1, graphql_unknown=0))
        self.assertGreaterEqual(usage['elapsed_s'], 0)
        self.assertTrue(usage['bytes_complete'])
        self.assertEqual(usage['git_fetches'], 0)

    def test_default_disabled(self):
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop('DATACOLLECT_LOCAL_GIT_PRESCREEN', None)
            self.assertFalse(pipeline.local_git_prescreen_enabled())
        with mock.patch.dict(os.environ, {'DATACOLLECT_LOCAL_GIT_PRESCREEN': '1'}):
            self.assertTrue(pipeline.local_git_prescreen_enabled())

    def test_metadata_only_bot_rule_runs_before_git_even_when_local_screen_disabled(self):
        row = self._detail_row(1, 1, 'a' * 40, title='Bump requests from 1 to 2',
                               author=dict(login='dependabot[bot]'), files=dict(totalCount=1,
                                   nodes=[dict(path='Cargo.toml', changeType='MODIFIED')],
                                   pageInfo=dict(hasNextPage=False)))
        store = mock.Mock(work=self.work)
        with (mock.patch.dict(os.environ, DATACOLLECT_LOCAL_GIT_PRESCREEN='0'),
              mock.patch('datacollect.git_material.GitObjects') as git):
            gh.prescreen_details(store, [row])
        git.assert_not_called()
        self.assertEqual(row['_detail_prescreen']['reason_code'], 'trivial_pr_change')
        self.assertEqual(row['_detail_prescreen']['stage'], 'details_metadata')

    def test_path_metadata_requires_complete_single_commit_inventory(self):
        nodes = [dict(path='Cargo.toml', changeType='MODIFIED')]
        row = self._detail_row(1, 1, 'a' * 40, title='Update dependencies',
                               author=dict(login='custom-bot'),
                               files=dict(totalCount=1, nodes=nodes, pageInfo=dict(hasNextPage=False)))
        self.assertTrue(gh.detail_rejection(row, *row['_detail'])['reject'])
        for mutate in (lambda p: p['files']['pageInfo'].update(hasNextPage=True),
                       lambda p: p['files'].update(totalCount=2),
                       lambda p: p['commits'].update(totalCount=2),
                       lambda p: p['files']['nodes'][0].update(path='src/parser.rs'),
                       lambda p: p['files']['nodes'][0].update(path='.github/workflows/build.yml')):
            changed = deepcopy(row)
            mutate(changed['_detail'][1])
            self.assertIsNone(gh.detail_rejection(changed, *changed['_detail']))
        # Bot alone and a Stargate-like title remain observations.
        changed = deepcopy(row)
        changed['_detail'][1].update(title='Bumping version for next v2.0 release', files=None)
        self.assertIsNone(gh.detail_rejection(changed, *changed['_detail']))
        for change in (dict(raw_location='retained'),
                       dict(boundary_note=json.dumps(dict(repository_id='different')))):
            changed = dict(row, **change)
            self.assertIsNone(gh.detail_rejection(changed, *changed['_detail']))

    def test_new_workflow_logic_is_not_path_only_housekeeping(self):
        n, = _find_non_audit_numbers(self.project, 1)
        head = self._make_pr_branch(n, [({'.github/workflows/build.yml':
              'name: integration\non: [push]\njobs:\n  tests:\n    runs-on: ubuntu-latest\n'
              '    steps:\n      - run: pytest tests/integration\n'}, 'add integration job')])
        self._sync_bare()
        row = self._detail_row(1, n, head)
        fresh = gh._live_prescreen_row(row, *row['_detail'])
        verdict = self.git_obj.prescreen_pr_batch([fresh], housekeeping_only=True)
        self.assertFalse(verdict[n]['reject'])

    def test_prescreen_all_cases(self):
        n_short, n_big_edit, n_ci, n_multi_known, n_multi_unknown = _find_non_audit_numbers(self.project, 5)
        n_audit = _find_audit_number(self.project)

        # 1. Small 1-commit PR is a size signal, never a byte-only rejection.
        self._make_pr_branch(n_short, [({'small.py': 'x = ' + '1' * 490 + '\n'}, 'small edit')])

        # 2. Small 1-line edit to 120 KB file -> KEPT
        orig_big = (self.src / 'big.py').read_text(encoding='utf-8')
        self._make_pr_branch(n_big_edit, [({'big.py': orig_big + '# one line\n'}, 'tiny edit on big file')])

        # 3. Pure .github/dependabot.yml PR (> 60 KB) -> rejected trivial_pr_change
        ci_body = 'name: ci\n' + ('# padding line for workflow yaml\n' * 2200)
        self.assertGreater(len(ci_body.encode('utf-8')), 60_000)
        self._make_pr_branch(n_ci, [({'.github/dependabot.yml': ci_body}, 'ci update')])

        # 4. Multi-commit PR with known base_sha & head_sha (commit 1 touches 100KB+, commit 2 touches 100B) -> KEPT
        head_multi_known = self._make_pr_branch(n_multi_known, [
            ({'big.py': orig_big + '# c1\n'}, 'commit 1 big'),
            ({'tiny.py': 'y = 1\n' * 15}, 'commit 2 tiny'),
        ])

        # 5. Multi-commit PR with UNKNOWN base_sha -> FAIL OPEN (omitted from verdicts)
        self._make_pr_branch(n_multi_unknown, [
            ({'small.py': 'a = 1\n'}, 'commit 1'),
            ({'small.py': 'a = 2\n'}, 'commit 2'),
        ])

        # 6. Deterministic 1% audit PR with post_bytes ~100 -> KEPT (audit=True)
        self._make_pr_branch(n_audit, [({'small.py': 'z = ' + '2' * 90 + '\n'}, 'audit small')])

        self._sync_bare()

        rows = [
            self._row(1, n_short, {'pull_counts': QUIET}),
            self._row(2, n_big_edit, {'pull_counts': QUIET}),
            self._row(3, n_ci, {'pull_counts': QUIET}),
            self._row(4, n_multi_known, {'base_sha': self.base_sha, 'head_sha': head_multi_known, 'pull_counts': dict(QUIET, commits=2)}),
            self._row(5, n_multi_unknown, {'pull_counts': dict(QUIET, commits=2)}),
            self._row(6, n_audit, {'pull_counts': QUIET}),
        ]

        verdicts = self.git_obj.prescreen_pr_batch(rows, byte_limit=LOCAL_GIT_SHORT_BYTE_LIMIT)

        self.assertFalse(verdicts[n_short]['reject'])
        self.assertTrue(verdicts[n_short]['short_signal'])
        self.assertLessEqual(verdicts[n_short]['post_bytes'], LOCAL_GIT_SHORT_BYTE_LIMIT)

        large_body = self._row(1, n_short, {'pull_counts': dict(QUIET, body_bytes=100_000)})
        self.assertFalse(self.git_obj.prescreen_pr_batch([large_body])[n_short]['reject'])

        # 2. Small edit on 120 KB file kept
        self.assertFalse(verdicts[n_big_edit]['reject'])
        self.assertGreater(verdicts[n_big_edit]['post_bytes'], 100_000)

        # 3. Housekeeping-only CI PR rejected as trivial_pr_change even when > 60 KB
        self.assertTrue(verdicts[n_ci]['reject'])
        self.assertEqual(verdicts[n_ci]['reason_code'], 'trivial_pr_change')

        # 4. Multiple commits require full collection, even with pinned endpoints.
        self.assertNotIn(n_multi_known, verdicts)

        # 5. Multi-commit PR with unknown base_sha fails open (not rejected)
        self.assertNotIn(n_multi_unknown, verdicts)

        # 6. Deterministic 1% audit PR kept with audit=True
        self.assertFalse(verdicts[n_audit]['reject'])
        self.assertTrue(verdicts[n_audit]['audit'])

    def test_unknown_or_nonempty_context_bypasses_git_before_fetch(self):
        counts = [{}, {'commits': 1}, dict(commits=1, comments=0, review_comments=0)]
        for key in QUIET:
            counts.extend([{k: v for k, v in QUIET.items() if k != key}, dict(QUIET, **{key: False}),
                           dict(QUIET, **{key: -1}), dict(QUIET, **{key: None})])
        counts.extend([dict(QUIET, comments=1), dict(QUIET, reviews=1), dict(QUIET, reviewThreads=1),
                       dict(QUIET, closingIssuesReferences=1), dict(QUIET, commits=2)])
        rows = [self._row(n, n, dict(base_sha=self.base_sha, head_sha='b' * 40, pull_counts=hints))
                for n, hints in enumerate(counts, 1)]
        with mock.patch.object(self.git_obj, '_local_commits') as probe:
            self.assertEqual(self.git_obj.prescreen_pr_batch(rows), {})
            probe.assert_not_called()

    def test_small_post_file_large_deletion_fails_open(self):
        n, = _find_non_audit_numbers(self.project, 1)
        self._make_pr_branch(n, [({'big.py': 'x = 42\n'}, 'replace')])
        self._sync_bare()
        result = self.git_obj.prescreen_pr_batch([self._row(1, n, {'pull_counts': QUIET})])
        self.assertFalse(result[n]['reject'])
        self.assertGreater(result[n]['diff_bytes'], 100_000)

    def test_large_discussion_fails_open(self):
        (n_disc,) = _find_non_audit_numbers(self.project, 1)
        self._make_pr_branch(n_disc, [({'small.py': 'x = 2\n'}, 'short code')])
        self._sync_bare()

        rows = [
            self._row(1, n_disc, {
                'pull_counts': {'commits': 1, 'comments': 10, 'reviews': 5, 'reviewThreads': 5},
            }),
        ]
        verdicts = self.git_obj.prescreen_pr_batch(rows)
        self.assertNotIn(n_disc, verdicts)

    def test_pipeline_run_prescreens_before_prefetch_details(self):
        n_short, n_long1, n_long2 = _find_non_audit_numbers(self.project, 3)
        self._make_pr_branch(n_short, [({'.github/dependabot.yml': 'name: ci\n'}, 'tiny')])
        orig_big = (self.src / 'big.py').read_text(encoding='utf-8')
        self._make_pr_branch(n_long1, [({'big.py': orig_big + '# a\n'}, 'big1')])
        self._make_pr_branch(n_long2, [({'big.py': orig_big + '# b\n'}, 'big2')])
        self._sync_bare()

        rows = [
            self._row(101, n_short, {'pull_counts': QUIET}),
            self._row(102, n_long1, {'pull_counts': QUIET}),
            self._row(103, n_long2, {'pull_counts': QUIET}),
        ]
        state = {r['item_id']: dict(status='queued', token_count=None) for r in rows}
        finished = []
        prefetched_numbers = []

        class FakeStore:
            work = self.work

            def claim_batch(self, ids, worker, bundle=True, local_only=False, pr_limit=None):
                return list(rows)

            def queued_delay(self, ids):
                return None

            def check_fetch_owner(self, row):
                return None

            def record_traffic(self, row, reqs, bytes_in, usage=None):
                pass

            def finish(self, row, status, reason, **fields):
                state[row['item_id']]['status'] = status
                finished.append((row['item_id'], status, fields.get('reason_code'), reason))

            def items(self, item_ids):
                return [dict(item_id=i, status=state[i]['status'], token_count=state[i]['token_count']) for i in item_ids]

        def fake_prefetch(batch_rows):
            prefetched_numbers.extend(r['native_key'] for r in batch_rows)

        def fake_process(store, row, counter, fetcher=None, *, pending=(), prime=False):
            if prime:
                fake_prefetch((row, *pending))
            state[row['item_id']]['status'] = 'pending_review'

        with mock.patch.dict(os.environ, {'DATACOLLECT_LOCAL_GIT_PRESCREEN': '1'}):
            with mock.patch.object(pipeline, 'github_wait', return_value=0), \
                    mock.patch.object(pipeline, 'process', side_effect=fake_process):
                results = pipeline.run(FakeStore(), [101, 102, 103], 'w1', counter=None, once=True)

        # Short PR rejected without GraphQL prefetch_details; only surviving long PRs prefetched.
        self.assertEqual(finished[0][0], 101)
        self.assertEqual(finished[0][1], 'rejected')
        self.assertEqual(finished[0][2], 'trivial_pr_change')
        self.assertEqual(prefetched_numbers, [f'pull/{n_long1}', f'pull/{n_long2}'])
        by_id = {r['item_id']: r['status'] for r in results}
        self.assertEqual(by_id, {101: 'rejected', 102: 'pending_review', 103: 'pending_review'})


if __name__ == '__main__':
    unittest.main()
