"""Offline Git objects and GitHub pagination fixtures. No calls to public repositories."""
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

from datacollect.assembly import build
from datacollect import github_native as gh
from datacollect.git_material import GitObjects
from datacollect.pipeline import manifest
from datacollect.store import runtime_work, WORK
from scripts import discover_github


def page(*items, total=None, cursor=None):
    return dict(nodes=list(items), totalCount=len(items) if total is None else total,
                pageInfo=dict(endCursor=cursor, hasNextPage=bool(cursor)))


def repo(**kwargs):
    return dict(nameWithOwner='Org/Fixture', isPrivate=False, isFork=False, isMirror=False,
                defaultBranchRef={'target': {'oid': 'a' * 40}}, description='Source',
                repositoryTopics={'nodes': []}, **kwargs)


def comment(key, **kwargs):
    return dict(id=key, author={'login': 'member'}, body='Review ' + key, createdAt='2021-01-01',
                url='https://github.com/org/fixture', **kwargs)


class GitHubTests(unittest.TestCase):
    def setUp(self):
        self.work = Path(self.enterContext(TemporaryDirectory()))
        self.enterContext(patch('builtins.print'))

    def test_inventory_skips_unverified_pr_resumes_and_keeps_completed_cursor(self):
        valid = dict(number=1, headRefOid='f' * 40, mergedAt='2021-01-02')
        first = repo(pullRequests=page(valid, dict(valid, mergedAt=None, number=2), cursor='next'))
        second = repo(pullRequests=page(dict(valid, number=3)))
        path = self.work / 'manifest.csv'
        seeds = self.work / 'projects.csv'
        seeds.write_text('project,domain\nORG/Fixture,Database\n')
        args = ['--projects-file', str(seeds), '--manifest', str(path),
                '--state', str(self.work / 'state.json'), '--pages', '1']
        with patch.object(gh, 'graphql', side_effect=[dict(repository=r) for r in [first, second, first]]) as api:
            self.assertEqual(discover_github.main(args), 1)
            self.assertEqual(discover_github.main(args), 0)
            self.assertEqual(api.call_args.kwargs['after'], 'next')
            self.assertEqual(discover_github.main(args), 0)
            self.assertEqual(api.call_count, 2)
            self.assertEqual(discover_github.main(args + ['--refresh']), 1)
        rows = manifest(path)
        self.assertTrue(all(r['domain'] == 'Database' for r in rows))
        self.assertEqual([row['native_key'] for row in rows], ['repo', 'pull/1', 'pull/3'])
        self.assertTrue(all(r['project'] == 'org/fixture' and r['expected_bytes'] is None for r in rows))

    def test_collection_matches_real_git_tree_and_pr_head_without_network(self):
        local = self.work / 'origin'
        local.mkdir()

        def git(*args):
            return subprocess.check_output(['git', '-c', 'user.name=Fixture', '-c', 'user.email=test@example.invalid',
                                            '-c', 'commit.gpgsign=false', *args], cwd=local).decode().strip()

        git('init', '-q')
        (local / 'LICENSE').write_text('Fixture license')
        (local / 'README.md').write_text('Database engine\n')
        (local / 'old.py').write_text('old = 1\n')
        git('add', '.')
        git('commit', '-qm', 'initial')
        parent = git('rev-parse', 'HEAD')
        (local / 'old.py').unlink()
        (local / 'README.md').write_text('Compiler guide\n')
        (local / 'src').mkdir()
        (local / 'src' / 'a b.py').write_text('new = 2\n')
        (local / 'src' / 'COPYING').write_text('Additional conditions')
        (local / 'icon.png').write_bytes(b'\0\1')
        git('add', '-A')
        git('commit', '-qm', 'change')
        sha = git('rev-parse', 'HEAD')
        project = 'org/fixture'
        cache = GitObjects(self.work, project)
        cache.remote = local.as_uri()
        witness = dict(id='I', number=9, title='Bug report', body='Issue text', author=None,
                       repository=dict(nameWithOwner='Org/Fixture', isPrivate=False), url='fixture',
                       timelineItems=page(dict(id='event', closer={'id': 'target'})), comments=page(comment('linked')))
        other = dict(witness, id='II', number=10, timelineItems=page(dict(id='event', closer={'id': 'other'})))
        pr = dict(id='target', number=4, title='Change', body='Description', author={'login': 'member'},
                  state='MERGED', merged=True, createdAt='2021-01-01', closedAt='2021-01-02', mergedAt='2021-01-02',
                  headRefOid=sha, mergeCommit={'oid': 'b' * 40}, changedFiles=5,
                  comments=page(comment('one'), total=2, cursor='more'),
                  reviews=page(comment('two', commit={'oid': sha}, state='APPROVED')),
                  reviewThreads=page(dict(id='thread', comments=page(comment('three', path='src/a b.py',
                                      originalCommit={'oid': sha}, diffHunk='+new')))),
                  closingIssuesReferences=page(witness, other),
                  commits=page(dict(commit=dict(oid=sha, parents=dict(nodes=[dict(oid=parent)]), message='change'))),
                  files=page(*[dict(path=p, changeType={'old.py': 'DELETED', 'README.md': 'MODIFIED'}.get(p, 'ADDED'))
                               for p in ('old.py', 'src/a b.py', 'icon.png', 'src/COPYING', 'README.md')]))
        store = Mock(work=self.work)
        api = [dict(repository=repo(pullRequest=pr)), dict(node=dict(comments=page(comment('four'), total=2))),
               dict(repository=repo())]
        with patch.object(gh, 'graphql', side_effect=api), patch('datacollect.git_material.GitObjects', return_value=cache):
            row = dict(gh.candidate(project, number=4), attempt_id=2)
            raw, rights, proof = gh.collect(store, row)
            self.assertEqual(proof['sha'], sha)
            self.assertEqual(proof['license_paths'], ['LICENSE', 'src/COPYING'])
            self.assertEqual(rights, b'Fixture license')
            self.assertEqual([i['number'] for i in json.loads(raw)['issues']], [9])
            text, note = build(row, raw)
            self.assertEqual(note['domain'], 'Database')
            self.assertEqual(json.loads(raw)['repository_readme']['sha'], parent)
            self.assertIn('-old = 1', text)
            self.assertIn('new = 2', text)
            self.assertEqual(text.count('Review three'), 1)
            self.assertIn('Review four', text)
            self.assertTrue(note['is_truncated'])
            calls = cache.fetches
            row = dict(gh.candidate(project, sha), attempt_id=3)
            raw, rights, proof = gh.collect(store, row)
            self.assertEqual(calls, cache.fetches)
            self.assertEqual(proof['file_count'], 5)
            text, note = build(row, raw)
            self.assertIn('new = 2', text)
            self.assertEqual(note['domain'], 'Compiler / Language Toolchain')
            self.assertIsNone(note['public_date'])
            self.assertIn('shallow', proof['first_date_basis'])
            cache.root = local / '.git'
            complete = dict(sha=sha)
            cache.read(complete, [], None)
            entries = {r['path']: r for r in complete['files']}
            self.assertEqual(entries['LICENSE']['first_commit'], parent)
            self.assertEqual(entries['src/a b.py']['first_commit'], sha)

    def test_identity_missing_pages_and_partial_graphql_are_not_accepted(self):
        with self.assertRaises(ValueError):
            gh.normalize(dict(gh.candidate('org/fixture', number=1), native_key='pull/2'))
        with self.assertRaisesRegex(ValueError, 'not verified'):
            gh.pull_material(dict(merged=False), {})
        with self.assertRaisesRegex(ValueError, 'Incomplete'):
            gh.pages(dict(files=page(dict(path='x'), total=2)), 'PullRequest', 'files', 'path', {})
        with patch.dict(os.environ, DATACOLLECT_GITHUB_TOKEN='fixture'), patch.object(gh, 'Opener') as opener:
            response = opener.return_value.open.return_value.__enter__.return_value
            response.headers = {}
            response.read.return_value = b'{"errors":[{"message":"incomplete"}],"data":{}}'
            with self.assertRaisesRegex(ValueError, 'partial'):
                gh.graphql('query{viewer{login}}')
            self.assertEqual(opener.return_value.open.call_args.args[0].get_method(), 'POST')

    def test_dev_root_avoids_retired_signature_index(self):
        with patch.dict(os.environ, {}, clear=True):
            self.assertEqual(runtime_work(), WORK / 'dev/native')
            os.environ['DATACOLLECT_WORK_ROOT'] = str(WORK / 'dev')
            with self.assertRaisesRegex(ValueError, 'historical'):
                runtime_work()
