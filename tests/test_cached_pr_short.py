"""Current-list short-body decisions read warm local Git objects only."""
import os
from pathlib import Path
import subprocess
import shutil
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from datacollect import errors
from datacollect import assembly, github_native as gh, http_client
from datacollect.git_material import GitObjects


class CachedPRShortTests(unittest.TestCase):
    def setUp(self):
        self.work = Path(self.enterContext(TemporaryDirectory()))
        self.enterContext(patch.dict(os.environ, dict(DATACOLLECT_GROUPED='1'), clear=True))
        self.enterContext(patch.object(gh, 'graphql', side_effect=AssertionError('Unexpected GraphQL')))
        self.enterContext(patch.object(http_client, 'Opener', side_effect=AssertionError('Unexpected network')))
        self.repo = self.work / 'fixture'
        self.repo.mkdir()
        self.git('init', '-q')
        (self.repo/'LICENSE').write_text('MIT License\n')
        (self.repo/'code.py').write_text('def parse(value):\n    return value.strip()\n')
        self.git('add', '.')
        self.git('commit', '-qm', 'Implement parser')
        self.parent = self.git('rev-parse', 'HEAD')
        (self.repo/'code.py').write_text('def parse(value):\n    return value.strip().lower()\n')
        self.git('commit', '-qam', 'Handle parser case consistently')
        self.head = self.git('rev-parse', 'HEAD')
        self.cache = GitObjects(self.work, 'org/fixture')
        self.cache.select_pr_cache()
        self.cache.root.parent.mkdir(parents=True)
        subprocess.run(['git', 'clone', '-q', '--bare', str(self.repo), str(self.cache.root)], check=True)
        self.pr = dict(number=7, title='Handle parser case consistently', body='Normalize parser input case.',
                       author=dict(login='fixture-user'), mergedAt='2025-01-02T00:00:00Z',
                       headRefOid=self.head, changedFiles=1, commits=dict(totalCount=1),
                       **{k:dict(totalCount=0) for k in
                          ('comments','reviews','reviewThreads','closingIssuesReferences')})
        self.row = dict(gh.candidate('org/fixture', number=7), _repository_id='R_fixture',
                        _head_sha=self.head, _pull_counts=dict(source='graphql', commits=1,
                        **{k:0 for k in ('comments','reviews','reviewThreads','closingIssuesReferences')}))
        original = GitObjects.git
        def readonly(obj, *args, **kwargs):
            if args[0] in ('fetch', 'clone', 'init'):
                raise AssertionError('Cache short screening attempted a write/fetch')
            return original(obj, *args, **kwargs)
        self.enterContext(patch.object(GitObjects, 'git', readonly))

    def git(self, *args):
        return subprocess.check_output(['git', '-c', 'user.name=Fixture', '-c',
            'user.email=fixture@example.invalid', '-c', 'commit.gpgsign=false', *args],
            cwd=self.repo, text=True).strip()

    def test_complete_cache_uses_actual_rendered_byte_count(self):
        source = self.cache.cached_pr_source(self.pr)
        self.assertEqual(source['commits'][0]['message'], 'Handle parser case consistently\n')
        text, _ = assembly.build_parsed(self.row, source)
        result = gh.cached_pr_rejections(self.work, [(self.row, self.pr)])
        self.assertEqual(result[7]['body_bytes'], len(text.encode()))
        self.assertLess(result[7]['body_bytes'], 32000)
        self.assertEqual(result[7]['head_sha'], self.head)
        self.assertEqual(result[7]['evidence'], 'cached_pr_body')
        self.assertNotIn('body', result[7])
        self.assertNotIn('title', result[7])
        self.assertEqual(self.cache.fetches, 0)

    def test_cached_body_matches_existing_full_git_material_assembly(self):
        source = self.cache.cached_pr_source(self.pr)
        expected, _ = assembly.build_parsed(self.row, source)
        normal = dict(source)
        self.cache.read(normal, [dict(oid=self.head, message=source['commits'][0]['message'])],
                        [dict(path='code.py', changeType='MODIFIED')])
        actual, _ = assembly.build_parsed(self.row, normal)
        self.assertEqual(expected, actual)
        self.assertEqual(self.cache.fetches, 0)

    def test_reference_short_exception_preserves_real_bytes_and_old_message(self):
        exc = errors.BodyBelowTokenMinimum(1234)
        self.assertIsInstance(exc, errors.AssemblyRejected)
        self.assertEqual(str(exc), 'Reference quality: bytes<token_min')
        self.assertEqual(exc.body_bytes, 1234)
        with patch.object(assembly, 'build_parsed', side_effect=exc):
            result = gh.cached_pr_rejections(self.work, [(self.row, self.pr)])
        self.assertEqual(result[7]['body_bytes'], 1234)

    def test_large_rendered_title_or_body_is_never_discarded(self):
        for field in ('title', 'body'):
            pr = dict(self.pr, **{field:' '.join(f'ParserDetail{i}' for i in range(6000))})
            self.assertEqual(gh.cached_pr_rejections(self.work, [(self.row, pr)]), {})

    def test_cold_cache_and_missing_blob_never_fetch(self):
        self.assertEqual(gh.cached_pr_rejections(self.work/'cold', [(self.row, self.pr)]), {})
        blob = self.git('rev-parse', self.head+':code.py')
        (self.cache.root/'objects'/blob[:2]/blob[2:]).unlink()
        self.assertEqual(gh.cached_pr_rejections(self.work, [(self.row, self.pr)]), {})

    def test_unknown_malformed_or_nonzero_counts_leave_original_route(self):
        cases = [dict(self.pr, commits=dict(totalCount=2)), dict(self.pr, changedFiles=5),
                 dict(self.pr, comments=dict(totalCount=1)), dict(self.pr, comments=None),
                 dict(self.pr, reviewThreads=0), dict(self.pr, changedFiles=2)]
        missing_author = dict(self.pr)
        del missing_author['author']
        cases.append(missing_author)
        for pr in cases:
            self.assertEqual(gh.cached_pr_rejections(self.work, [(self.row, pr)]), {})
        good = gh.cached_pr_rejections(self.work, [(self.row, cases[3]), (self.row, self.pr)])
        self.assertIn(7, good)

    def test_any_non_short_assembly_failure_is_unknown(self):
        with patch.object(assembly, 'build_parsed', side_effect=errors.AssemblyRejected('Missing context')):
            self.assertEqual(gh.cached_pr_rejections(self.work, [(self.row, self.pr)]), {})

    def refresh_cache(self):
        shutil.rmtree(self.cache.root)
        subprocess.run(['git', 'clone', '-q', '--bare', str(self.repo), str(self.cache.root)], check=True)

    def test_deletions_and_renames_are_unknown(self):
        for rename in (False, True):
            self.git('reset', '--hard', self.parent)
            if rename:
                self.git('mv', 'code.py', 'renamed.py')
            else:
                self.git('rm', 'code.py')
            self.git('commit', '-qm', 'Reorganize parser code')
            self.refresh_cache()
            head = self.git('rev-parse', 'HEAD')
            pr = dict(self.pr, headRefOid=head, changedFiles=2 if rename else 1)
            self.assertEqual(gh.cached_pr_rejections(self.work, [(self.row, pr)]), {})

    def test_multiple_parents_and_non_utf8_commit_messages_are_unknown(self):
        tree = self.git('rev-parse', self.head+'^{tree}')
        head = self.git('commit-tree', tree, '-p', self.head, '-p', self.parent, '-m', 'Merge parser')
        self.git('reset', '--hard', head)
        self.refresh_cache()
        self.assertIsNone(self.cache.cached_pr_source(dict(self.pr, headRefOid=head)))
        original = self.cache._contents
        raw = next(original([self.head], 'commit'))
        bad = raw.replace(b'\n\n', b'\nencoding ISO-8859-1\n\n', 1)
        with patch.object(self.cache, '_contents', return_value=iter([bad])):
            self.assertIsNone(self.cache.cached_pr_source(self.pr))

    def test_filtered_or_large_files_are_not_read(self):
        with patch.object(GitObjects, 'sizes', return_value={
                self.git('rev-parse', self.head+':code.py'): 60000}), \
             patch.object(GitObjects, 'blobs', side_effect=AssertionError('Unexpected body read')):
            self.assertEqual(gh.cached_pr_rejections(self.work, [(self.row, self.pr)]), {})

    def test_list_callback_gets_raw_material_only_in_memory(self):
        page = dict(nodes=[self.pr], totalCount=1, pageInfo=dict(hasNextPage=False,endCursor=None))
        repo = dict(id='R_fixture', nameWithOwner='Org/Fixture', isPrivate=False,isFork=False,isMirror=False,
                    pullRequests=page)
        with patch.object(gh, 'graphql', return_value=dict(node=repo)) as api:
            result = gh.merged_pr_page('org/fixture', repository_id='R_fixture',
                cached_screen=lambda pairs: gh.cached_pr_rejections(self.work, pairs))
        api.assert_called_once()
        row, = result['rows']
        self.assertEqual(row['_refill_rejection']['reason_code'], 'token_short')
        self.assertNotIn('title', row)
        self.assertNotIn('body', row)
        self.assertEqual(row['_pull_counts']['body_bytes'], len(self.pr['body'].encode()))

    def test_callback_failure_keeps_entire_page_and_cursor(self):
        page = dict(nodes=[self.pr], totalCount=1, pageInfo=dict(hasNextPage=False,endCursor='last'))
        repo = dict(id='R_fixture',nameWithOwner='Org/Fixture',isPrivate=False,isFork=False,isMirror=False,
                    pullRequests=page)
        with patch.object(gh, 'graphql', return_value=dict(node=repo)):
            result = gh.merged_pr_page('org/fixture', repository_id='R_fixture',
                cached_screen=lambda pairs: (_ for _ in ()).throw(OSError('cache unavailable')))
        self.assertEqual(len(result['rows']), 1)
        self.assertNotIn('_refill_rejection', result['rows'][0])
        self.assertEqual(result['next_cursor'], 'last')
