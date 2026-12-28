"""Offline Slim fallback fixtures: preserve first pages and verify missing pages."""
import unittest
from unittest.mock import Mock, patch

from datacollect import github_native as gh
from datacollect.git_material import ReconstructionMismatch
from tests.test_github_native import page


def fixture():
    commits = [dict(commit=dict(oid=c * 40, message=c)) for c in ('a', 'b', 'c')]
    files = [dict(path=c + '.py', changeType='ADDED') for c in ('a', 'b', 'c')]
    pr = dict(id='P', number=1, title='Change', body='Info', author=None, state='MERGED', merged=True,
              createdAt='2026-01-01', closedAt='2026-01-02', mergedAt='2026-01-02', headRefOid='c' * 40,
              comments=page(), reviews=page(), changedFiles=3, reviewThreads=page(),
              closingIssuesReferences=page(), commits=page(*commits), files=page(*files))
    return pr, commits, files


class SlimFallbackTests(unittest.TestCase):
    def test_reuses_both_first_pages_and_checks_boundary_with_first_missing_pages(self):
        full, commits, files = fixture()
        expected = gh.pull_material(full, {})
        slim = dict(full, commits=page(commits[0], total=3, cursor='commits-1'),
                    files=page(files[0], total=3, cursor='files-1'))
        git = Mock()
        git.reconstruct_pr.side_effect = ReconstructionMismatch('missing objects')
        reply = dict(id='P', headRefOid=full['headRefOid'], changedFiles=3,
                     commits=page(*commits[1:], total=3), files=page(*files[1:], total=3))
        counts = {}
        with patch.object(gh, 'graphql', return_value=dict(node=reply)) as api:
            self.assertEqual(gh.pull_material(slim, counts, git=git, slim=True), expected)
        self.assertEqual(api.call_count, 1)
        self.assertEqual(api.call_args.kwargs, dict(id='P', commitsAfter='commits-1', filesAfter='files-1'))
        self.assertIn('headRefOid changedFiles', api.call_args.args[0])
        self.assertEqual((counts['commits'], counts['files']), (2, 2))
        self.assertEqual(counts['_git_reconstruct'], 'fallback')

    def test_complete_connection_reused_with_count_recheck(self):
        full, commits, files = fixture()
        slim = dict(full, files=page(files[0], total=3, cursor='files-1'))
        reply = dict(id='P', headRefOid=full['headRefOid'], changedFiles=3,
                     commits={'totalCount': 3}, files=page(*files[1:], total=3))
        with patch.object(gh, 'graphql', return_value=dict(node=reply)) as api:
            self.assertEqual(gh.pull_material(slim, {}, slim=True), gh.pull_material(full, {}))
        self.assertNotIn('commits(first:', api.call_args.args[0])
        self.assertIn('commits{totalCount}', api.call_args.args[0])
        self.assertEqual(api.call_args.kwargs, dict(id='P', filesAfter='files-1'))

    def test_partial_commit_page_reused_when_file_first_page_missing(self):
        full, commits, files = fixture()
        slim = dict(full, commits=page(commits[0], total=3, cursor='commits-1'))
        del slim['files']
        reply = dict(id='P', headRefOid=full['headRefOid'], changedFiles=3,
                     commits=page(*commits[1:], total=3), files=page(*files))
        with patch.object(gh, 'graphql', return_value=dict(node=reply)) as api:
            self.assertEqual(gh.pull_material(slim, {}, slim=True), gh.pull_material(full, {}))
        self.assertEqual(api.call_count, 1)
        self.assertEqual(api.call_args.kwargs, dict(id='P', commitsAfter='commits-1', filesAfter=None))

    def test_successful_git_reconstruction_does_not_prefetch_missing_pages(self):
        full, commits, files = fixture()
        slim = dict(full, commits=page(commits[0], total=3, cursor='commits-1'),
                    files=page(files[0], total=3, cursor='files-1'))
        git = Mock()
        git.reconstruct_pr.return_value = ([c['commit'] for c in commits], files)
        with patch.object(gh, 'graphql', side_effect=AssertionError('unneeded page')):
            self.assertEqual(gh.pull_material(slim, {}, git=git, slim=True), gh.pull_material(full, {}))

    def test_reused_pages_reject_drift_duplicates_truncation_and_stalled_cursors(self):
        full, commits, files = fixture()
        slim = dict(full, commits=page(commits[0], total=3, cursor='commits-1'),
                    files=page(files[0], total=3, cursor='files-1'))
        good = dict(id='P', headRefOid=full['headRefOid'], changedFiles=3,
                    commits=page(*commits[1:], total=3), files=page(*files[1:], total=3))
        invalid = [dict(good, id='other'), dict(good, headRefOid='z' * 40), dict(good, changedFiles=4),
                   dict(good, commits=page(*commits[1:], total=4)),
                   dict(good, files=page(*files[1:], total=4)),
                   dict(good, commits=page(commits[0], commits[2], total=3)),
                   dict(good, files=page(files[0], files[2], total=3)),
                   dict(good, commits=page(commits[1], total=3)),
                   dict(good, files=page(files[1], total=3)),
                   dict(good, commits=page(commits[1], total=3, cursor='commits-1')),
                   dict(good, files=page(files[1], total=3, cursor='files-1'))]
        for reply in invalid:
            with self.subTest(reply=reply), patch.object(gh, 'graphql', return_value=dict(node=reply)):
                with self.assertRaises(ValueError):
                    gh.pull_material(slim, {}, slim=True)

    def test_later_combined_pages_keep_identity_and_count_checks(self):
        full, commits, files = fixture()
        slim = dict(full, commits=page(commits[0], total=3, cursor='commits-1'),
                    files=page(files[0], total=3, cursor='files-1'))
        first = dict(id='P', headRefOid=full['headRefOid'], changedFiles=3,
                     commits=page(commits[1], total=3, cursor='commits-2'),
                     files=page(files[1], total=3, cursor='files-2'))
        good = dict(id='P', commits=page(commits[2], total=3), files=page(files[2], total=3))
        for final in (dict(good, id='other'), dict(good, files=page(files[2], total=4)),
                      dict(good, commits=page(total=3))):
            with self.subTest(final=final), patch.object(gh, 'graphql', side_effect=[dict(node=first), dict(node=final)]):
                with self.assertRaises(ValueError):
                    gh.pull_material(slim, {}, slim=True)

    def test_connections_finish_independently_and_failures_do_not_mutate_first_pages(self):
        full, commits, files = fixture()
        slim = dict(full, commits=page(commits[0], total=3, cursor='commits-1'),
                    files=page(files[0], total=3, cursor='files-1'))
        first = dict(id='P', headRefOid=full['headRefOid'], changedFiles=3,
                     commits=page(*commits[1:], total=3), files=page(files[1], total=3, cursor='files-2'))
        final = dict(id='P', files=page(files[2], total=3))
        with patch.object(gh, 'graphql', side_effect=[dict(node=first), ConnectionError('offline')]):
            with self.assertRaises(ConnectionError):
                gh.pull_material(slim, {}, slim=True)
        self.assertEqual(slim['commits']['nodes'], commits[:1])
        self.assertEqual(slim['files']['nodes'], files[:1])
        with patch.object(gh, 'graphql', side_effect=[dict(node=first), dict(node=final)]) as api:
            self.assertEqual(gh.pull_material(slim, {}, slim=True), gh.pull_material(full, {}))
        self.assertEqual(api.call_count, 2)
        self.assertEqual(api.call_args.kwargs, dict(id='P', filesAfter='files-2'))
        self.assertNotIn('commits(', api.call_args.args[0])
