"""Offline PR limit changes preserve complete histories and paired file filtering."""
from copy import deepcopy
from hashlib import sha1
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from datacollect import assembly, github_native as gh, resources
from datacollect.git_material import GitObjects, ReconstructionMismatch
from tests.assembly_fixtures import material, row_for


def page(nodes=(), total=None):
    return dict(nodes=list(nodes), totalCount=len(nodes) if total is None else total,
                pageInfo=dict(hasNextPage=False, endCursor=None))


def platform_pr(count=1000):
    commits = [dict(commit=dict(oid=f'{n:040x}', message=f'Native change {n}'))
               for n in range(1, count + 1)]
    return dict(id='P_fixture', number=1, title='Implement bounded traversal', body='Native description',
                author=None, state='MERGED', merged=True, createdAt='2020-01-01',
                closedAt='2020-01-02', mergedAt='2020-01-02', headRefOid=f'{count:040x}',
                changedFiles=1, commits=page(commits),
                files=page([dict(path='src/engine.py', changeType='MODIFIED')]),
                comments=page(), reviews=page(), reviewThreads=page(), closingIssuesReferences=page())


class PlatformResourceBoundaryTests(unittest.TestCase):
    def test_complete_thousand_commit_inventory_keeps_every_native_message(self):
        pr = platform_pr()
        for slim in (False, True):
            with self.subTest(slim=slim), patch.object(gh, 'graphql', side_effect=AssertionError('offline')):
                _, commits, files = gh.pull_material(pr, {}, slim=slim)
            self.assertEqual(commits, [node['commit'] for node in pr['commits']['nodes']])
            self.assertEqual(len(commits), 1000)
            self.assertEqual(files, pr['files']['nodes'])

    def test_commit_and_file_caps_remain_independent_and_inclusive(self):
        pr = platform_pr()
        pr['changedFiles'] = 3000
        self.assertIsNone(gh._over_limit(pr))
        for field, value, reason in [('commits', 1001, 'commits 1001 > 1000'),
                                     ('files', 3001, 'files 3001 > 3000')]:
            item = deepcopy(pr)
            if field == 'commits':
                item['commits']['totalCount'] = value
            else:
                item['changedFiles'] = value
            with self.subTest(field=field), self.assertRaisesRegex(gh.PullLimit, reason), \
                    patch.object(gh, 'graphql', side_effect=AssertionError('must reject before I/O')):
                gh.pull_material(item, {}, slim=True)

    def test_larger_inventory_still_rejects_missing_duplicate_and_wrong_head(self):
        pr = platform_pr()
        cases = []
        item = deepcopy(pr)
        item['commits']['nodes'].pop(500)
        cases.append((item, 'Incomplete commits'))
        item = deepcopy(pr)
        item['commits']['nodes'][500] = deepcopy(item['commits']['nodes'][499])
        cases.append((item, 'Duplicate'))
        item = deepcopy(pr)
        item['headRefOid'] = 'f' * 40
        cases.append((item, 'HEAD'))
        item = deepcopy(pr)
        item['changedFiles'] = 2
        cases.append((item, 'changed file'))
        for item, reason in cases:
            with self.subTest(reason=reason), self.assertRaisesRegex(ValueError, reason), \
                    patch.object(gh, 'graphql', side_effect=AssertionError('offline')):
                gh.pull_material(item, {}, slim=True)


class RenderedFileBoundaryTests(unittest.TestCase):
    @staticmethod
    def render_with_file(body, path='src/boundary.py', *, patch_size=None):
        data = material('pr')
        raw = body.encode()
        blob = sha1(f'blob {len(raw)}\0'.encode() + raw).hexdigest()
        data['files'].append(dict(path=path, text=body, size=len(raw), blob=blob))
        change = dict(path=path, status='added',
                      diff=f'diff --git a/{path} b/{path}\nnew file mode 100644\n'
                           '--- /dev/null\n' + f'+++ b/{path}\n@@ -0,0 +1 @@\n+BOUNDARY_PATCH\n')
        if patch_size is not None:
            change['size'] = patch_size
        data['commits'][0]['patches'].append(change)
        return assembly.build(row_for(data), json.dumps(data, ensure_ascii=False).encode())

    def test_newly_admitted_and_exact_limit_files_keep_full_text_and_patch(self):
        for size in (500001, 1500000):
            # Multi-byte text ensures the contract measures UTF-8 bytes, not characters.
            body = '汉' * (size // 3) + 'x' * (size % 3)
            with self.subTest(size=size):
                text, note = self.render_with_file(body, patch_size=size)
                self.assertIn(body, text)
                self.assertIn('BOUNDARY_PATCH', text)
                self.assertFalse(note['is_truncated'])
                self.assertTrue(any(p['path'] == 'src/boundary.py' and p['role'] == 'post-file'
                                    for p in note['assembly']['parts']))

    def test_one_byte_over_limit_omits_file_and_its_patch_together(self):
        body = '汉' * 500000 + 'x'
        text, note = self.render_with_file(body, patch_size=1500001)
        self.assertNotIn(body, text)
        self.assertNotIn('BOUNDARY_PATCH', text)
        self.assertTrue(note['is_truncated'])
        omitted = [p for p in note['assembly']['omitted_parts'] if p['path'] == 'src/boundary.py']
        self.assertEqual({p['role'] for p in omitted}, {'post-file', 'patch'})
        self.assertTrue(all(p['why'] == 'oversize' for p in omitted))

    def test_large_previous_blob_still_omits_patch_after_file_shrinks(self):
        text, note = self.render_with_file('return 2\n', patch_size=1500001)
        self.assertNotIn('BOUNDARY_PATCH', text)
        self.assertTrue(any(p['role'] == 'patch' and p['why'] == 'oversize'
                            for p in note['assembly']['omitted_parts']))

    def test_generation_and_dependency_filters_remain_active_below_new_cap(self):
        for body, path in [('# Code generated by compiler. DO NOT EDIT.\n', 'src/generated.py'),
                           ('native_dependency = 1\n', 'vendor/dep.py')]:
            with self.subTest(path=path):
                text, note = self.render_with_file(body, path)
                self.assertNotIn(body, text)
                self.assertNotIn('BOUNDARY_PATCH', text)
                self.assertTrue(note['is_truncated'])
                self.assertTrue(any(p['path'] == path for p in note['assembly']['omitted_parts']))

    def test_file_byte_count_evidence_cannot_lie_to_cross_the_limit(self):
        data = material('pr', text='汉' * 500000 + 'x')
        data['files'][0]['size'] = 1500000
        with self.assertRaisesRegex(ValueError, 'inconsistent original length'):
            assembly.build(row_for(data), json.dumps(data, ensure_ascii=False).encode())

    def test_processing_and_repo_body_budgets_are_unchanged(self):
        with patch.dict(os.environ, {}, clear=True):
            self.assertEqual(resources.byte_budget(), 64 * 1024 * 1024)
            self.assertEqual(resources.repo_body_byte_limit(), 1024 * 1024 * 1024)
            resources.check_bytes(64 * 1024 * 1024)
            with self.assertRaises(resources.ResourceLimitError):
                resources.check_bytes(64 * 1024 * 1024 + 1)


class LocalGitResourceBoundaryTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp = TemporaryDirectory()
        cls.root = Path(cls.temp.name)
        cls.run_git('init', '-q')
        # fast-import creates real immutable objects in one process, avoiding
        # a thousand worktree updates or heavyweight commit subprocesses.
        stream = bytearray()
        for number in range(1002):
            message = f'Native change {number}\n'.encode()
            body = f'return {number}\n'.encode()
            stream += (f'commit refs/heads/main\nmark :{number + 1}\n'
                       'committer Fixture <fixture@example.invalid> 1600000000 +0000\n'
                       f'data {len(message)}\n').encode() + message
            if number:
                stream += f'from :{number}\n'.encode()
            stream += f'M 100644 inline src/engine.py\ndata {len(body)}\n'.encode() + body + b'\n'
        cls.run_git('fast-import', '--quiet', data=bytes(stream))
        cls.oids = cls.run_git('rev-list', '--reverse', 'main').decode().splitlines()

    @classmethod
    def tearDownClass(cls):
        cls.temp.cleanup()

    @classmethod
    def run_git(cls, *args, data=None):
        return subprocess.check_output(['git', '-c', 'protocol.allow=never', *args],
                                       cwd=cls.root, input=data, stderr=subprocess.PIPE)

    def setUp(self):
        self.cache = GitObjects(self.root, 'fixture/native')
        self.cache.root = self.root / '.git'
        self.enterContext(patch.object(self.cache, 'select_pr_cache'))
        native_git = self.cache.git

        def offline_git(*args, **kwargs):
            if args[0] == 'fetch':
                raise ConnectionError('Offline fixture: no fetch permitted')
            return native_git(*args, **kwargs)

        self.enterContext(patch.object(self.cache, 'git', side_effect=offline_git))

    def test_real_thousand_commit_chain_is_rebuilt_without_truncation(self):
        commits, files = self.cache.reconstruct_pr(self.oids[0], self.oids[1000], None, 1000, 1)
        self.assertEqual([c['oid'] for c in commits], self.oids[1:1001])
        self.assertEqual([c['message'].strip() for c in commits],
                         [f'Native change {n}' for n in range(1, 1001)])
        self.assertEqual(files, [dict(path='src/engine.py', changeType='MODIFIED')])
        self.assertFalse(any(c.args[0] == 'fetch' for c in self.cache.git.call_args_list))

    def test_anchored_real_chain_above_old_cap_keeps_first_and_last_commit(self):
        commits, _ = self.cache.reconstruct_pr(self.oids[0], self.oids[251], None, 251, 1,
                                              first_commit=self.oids[1])
        self.assertEqual([c['oid'] for c in commits], self.oids[1:252])

    def test_cold_endpoint_fetch_depth_covers_the_full_thousand_commit_history(self):
        offline_git = self.cache.git.side_effect
        fetched = []

        def cold_endpoints(*args, **kwargs):
            if args[:2] == ('cat-file', '--batch-check'):
                return ''.join(f'{oid} missing\n' for oid in kwargs['data'].decode().split()).encode()
            if args[0] == 'fetch':
                # The objects are already in this offline repository. Emulate
                # the initial endpoint cache miss without invoking a transport.
                fetched.append(args)
                return b''
            return offline_git(*args, **kwargs)

        with patch.object(self.cache, 'git', side_effect=cold_endpoints):
            commits, _ = self.cache.reconstruct_pr(self.oids[0], self.oids[1000], None, 1000, 1)
        self.assertEqual([c['oid'] for c in commits], self.oids[1:1001])
        self.assertEqual(len(fetched), 1)
        self.assertIn('--depth=1004', fetched[0])

    def test_thousand_and_one_commits_and_three_thousand_and_one_files_reject_before_git(self):
        for count, files in [(1001, 1), (1000, 3001)]:
            with self.subTest(commits=count, files=files), self.assertRaises(ReconstructionMismatch):
                self.cache.reconstruct_pr(self.oids[0], self.oids[1001], None, count, files)
        self.cache.git.assert_not_called()

    def test_larger_cap_does_not_accept_short_history_or_wrong_file_inventory(self):
        for count, files, reason in [(1000, 1, 'Commit chain mismatch'),
                                     (251, 2, 'Changed file count mismatch')]:
            with self.subTest(commits=count, files=files), \
                    self.assertRaisesRegex(ReconstructionMismatch, reason):
                self.cache.reconstruct_pr(self.oids[0], self.oids[251], None, count, files)
