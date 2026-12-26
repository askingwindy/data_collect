"""PR boundaries use platform commit facts and exact Git path identities."""
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from datacollect.git_material import GitObjects, ReconstructionMismatch
from datacollect import github_native as gh


class PrReconstructionTests(unittest.TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.git('init', '-q')
        self.cache = GitObjects(self.root, 'test/fixture')
        self.cache.root = self.root / '.git'
        self.cache.remote = self.root.as_uri()

    def git(self, *args):
        return subprocess.check_output(['git', '-c', 'user.name=Fixture', '-c',
                                       'user.email=fixture@example.invalid', '-c',
                                       'commit.gpgsign=false', *args], cwd=self.root, text=True).strip()

    def save(self, name, changes):
        for path, body in changes.items():
            target = self.root / path
            target.parent.mkdir(parents=True, exist_ok=True)
            if body is None:
                target.unlink()
            else:
                target.write_text(body)
        self.git('add', '-A')
        self.git('commit', '-qm', name)
        return self.git('rev-parse', 'HEAD')

    def test_anchored_chain_ignores_shallow_base_without_guessing(self):
        base = self.save('base', {'main.py': 'old'})
        first = self.save('first', {'main.py': 'one'})
        head = self.save('second', {'main.py': 'two'})
        self.git('checkout', '--detach', base)
        current_base = self.save('advanced base', {'other.py': 'unrelated'})
        # Shallow endpoints conceal merge-base reachability, but the raw
        # objects still prove the PR's exact first-parent chain.
        (self.cache.root / 'shallow').write_text(current_base + '\n' + head + '\n')
        commits, files = self.cache.reconstruct_pr(current_base, head, None, 2, 1, first_commit=first)
        self.assertEqual([c['oid'] for c in commits], [first, head])
        self.assertEqual(files, [dict(path='main.py', changeType='MODIFIED')])
        with patch.object(self.cache, 'git', wraps=self.cache.git) as calls:
            self.cache.reconstruct_pr(current_base, head, None, 2, 1, first_commit=first)
        self.assertFalse(any(c.args[0] == 'fetch' for c in calls.call_args_list))

    def test_single_commit_and_unique_exact_rename_have_complete_path_evidence(self):
        base = self.save('base', {'old.py': 'unchanged\n'})
        head = self.save('move', {'old.py': None, 'nested/new.py': 'unchanged\n'})
        commits, files = self.cache.reconstruct_pr(base, head, None, 1, 1)
        self.assertEqual([c['oid'] for c in commits], [head])
        self.assertEqual(files, [dict(path='nested/new.py', changeType='RENAMED')])
        source = dict(sha=head, domain='Software Engineering')
        # Normal read() retains both deletion and addition patches. No
        # content move is silently discarded by the net-file rename.
        patches = self.cache.patches(head, base)
        self.assertEqual({p['path'] for p in patches}, {'old.py', 'nested/new.py'})
        self.assertTrue(all(p['diff'] for p in patches))

    def test_ambiguous_or_modified_moves_require_platform_inventory(self):
        base = self.save('base', {'a.py': 'identical', 'b.py': 'identical'})
        head = self.save('moves', {'a.py': None, 'b.py': None, 'c.py': 'identical', 'd.py': 'identical'})
        with self.assertRaisesRegex(ReconstructionMismatch, 'Ambiguous'):
            self.cache._pr_net_files(base, head, 2)
        later = self.save('changed move', {'c.py': None, 'e.py': 'different'})
        with self.assertRaisesRegex(ReconstructionMismatch, 'count mismatch'):
            self.cache._pr_net_files(head, later, 1)

    def test_wrong_anchor_does_not_truncate_a_chain(self):
        base = self.save('base', {'a.py': 'a'})
        first = self.save('first', {'a.py': 'b'})
        head = self.save('second', {'a.py': 'c'})
        # A wrong claimed first commit cannot turn the final two of three
        # commits into a complete two-commit PR.
        (self.cache.root / 'shallow').write_text(head + '\n' + base + '\n')
        with self.assertRaises(ReconstructionMismatch):
            self.cache.reconstruct_pr(base, head, None, 2, 1, first_commit=base)

    def test_slim_query_requests_bounded_flat_platform_evidence(self):
        query = gh._pull_fields({}, slim=True)
        self.assertIn('commits(first:32){' + gh.PAGE + ' nodes{commit{oid message}}}', query)
        self.assertIn('files(first:32){' + gh.PAGE + ' nodes{path changeType}}', query)

    def platform_pr(self):
        def page(*nodes, total=None, cursor=None):
            return dict(totalCount=len(nodes) if total is None else total, nodes=list(nodes),
                        pageInfo=dict(hasNextPage=cursor is not None, endCursor=cursor))
        commit = dict(commit=dict(oid='b' * 40, message='complete message'))
        file = dict(path='new.py', changeType='RENAMED')
        return dict(id='P', number=1, title='Change', body='Description', author=None,
                    state='MERGED', merged=True, mergedAt='2026-01-02', createdAt='2026-01-01',
                    closedAt='2026-01-02', headRefOid='b' * 40, changedFiles=1,
                    commits=page(commit), files=page(file), comments=page(), reviews=page(),
                    reviewThreads=page(), closingIssuesReferences=page())

    def test_complete_slim_flat_pages_use_verified_platform_order_without_git_or_api(self):
        from unittest.mock import Mock
        pr = self.platform_pr()
        expected = gh.pull_material(pr, {})
        git = Mock()
        with patch.object(gh, 'graphql', side_effect=AssertionError('No extra request')):
            actual = gh.pull_material(pr, {}, git=git, slim=True)
        self.assertEqual(actual, expected)
        git.reconstruct_pr.assert_not_called()

    def test_complete_slim_flat_pages_keep_count_head_uniqueness_and_pagination_checks(self):
        import copy
        pr = self.platform_pr()
        invalid = []
        item = copy.deepcopy(pr)
        item['commits']['totalCount'] = 2
        invalid.append((item, 'Incomplete commits'))
        item = copy.deepcopy(pr)
        item['commits']['nodes'] *= 2
        item['commits']['totalCount'] = 2
        invalid.append((item, 'Duplicate'))
        item = copy.deepcopy(pr)
        item['headRefOid'] = 'c' * 40
        invalid.append((item, 'HEAD'))
        item = copy.deepcopy(pr)
        item['files']['nodes'] *= 2
        item['files']['totalCount'] = 2
        invalid.append((item, 'Duplicate'))
        item = copy.deepcopy(pr)
        item['changedFiles'] = 2
        invalid.append((item, 'changed file'))
        for item, message in invalid:
            with self.subTest(message=message), self.assertRaisesRegex(ValueError, message):
                gh.pull_material(item, {}, slim=True)

    def test_partial_slim_flat_page_uses_anchored_git_and_keeps_discussion_pages(self):
        from unittest.mock import Mock
        pr = self.platform_pr()
        # A partial connection is not silently accepted as the complete list.
        pr['files']['pageInfo'] = dict(hasNextPage=True, endCursor='more')
        pr['files']['totalCount'] = 2
        pr['changedFiles'] = 2
        git = Mock()
        files = [dict(path='new.py', changeType='ADDED'), dict(path='old.py', changeType='DELETED')]
        git.reconstruct_pr.return_value = ([pr['commits']['nodes'][0]['commit']], files)
        with patch.object(gh, 'graphql', side_effect=AssertionError('No extra request')):
            _, commits, actual_files = gh.pull_material(pr, {}, git=git, slim=True)
        self.assertEqual(actual_files, files)
        self.assertEqual(git.reconstruct_pr.call_args.kwargs['first_commit'], commits[0]['oid'])

    def test_slim_thread_first_page_caps_unknown_known_and_expanded_counts(self):
        import json
        for count in (None, 0, 1, 4, 6, 8, 10, 108):
            hints = {} if count is None else dict(reviewThreads=count, commits=1, closingIssuesReferences=0)
            row = dict(boundary_note=json.dumps(dict(pull_counts=hints)))
            # Both unknown counts (full planner defaults to eight) and spare
            # budget expansions must keep the slim detail query at six.
            sizes = gh.first_pages([row])[0]
            query = gh._pull_fields(sizes, slim=True)
            expected = 6 if count is None else max(1, min(count, 6))
            self.assertIn(f'reviewThreads(first:{expected})', query)
            self.assertNotIn('reviewThreads(first:8)', query)
        self.assertIn('reviewThreads(first:8)', gh._pull_fields(gh.FIRST, slim=False))
        self.assertIn('reviewThreads(first:6)', gh._pull_fields(dict(reviewThreads=108), slim=True))

    def test_slim_six_thread_page_keeps_all_later_threads_and_comments(self):
        def page(nodes, total=None, cursor=None):
            return dict(totalCount=len(nodes) if total is None else total, nodes=nodes,
                        pageInfo=dict(hasNextPage=cursor is not None, endCursor=cursor))
        pr = self.platform_pr()
        threads = []
        for index in range(8):
            comment = dict(id=f'C{index}', author=None, body=f'Actual review {index}',
                           createdAt='2026-01-02', url=f'fixture/{index}', path='new.py',
                           originalCommit=dict(oid=pr['headRefOid']), diffHunk='+actual')
            threads.append(dict(id=f'T{index}', comments=page([comment])))
        full = dict(pr, reviewThreads=page(threads))
        expected = gh.pull_material(full, {}, slim=True)
        first = dict(pr, reviewThreads=page(threads[:6], total=8, cursor='after-six'))
        counts = {}
        with patch.object(gh, 'graphql', return_value=dict(node=dict(
                id=pr['id'], reviewThreads=page(threads[6:], total=8)))) as api:
            actual = gh.pull_material(first, counts, slim=True)
        self.assertEqual(actual, expected)
        self.assertEqual(len(actual[0]['review_comments']), 8)
        api.assert_called_once()
        self.assertIn('reviewThreads(first:2,after:$after)', api.call_args.args[0])
        self.assertEqual(api.call_args.kwargs, dict(id=pr['id'], after='after-six'))
        self.assertEqual(counts['reviewThreads'], 2)
