"""Offline regression fixtures for fixed-tree Repo streaming; never use GitHub."""
import gzip
from hashlib import sha1
import io
import json
import os
from pathlib import Path
import tarfile
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

from datacollect.git_material import RepoCostDeferred
from datacollect.repo_stream import (ArchiveTreeMismatch, DiskTextRecord, read_codeload,
                                    stage_source, stage_source_json)
from datacollect.resources import ResourceLimitError


def fixed_git(work, entries):
    git = Mock(work=Path(work), project='org/repo', fetches=0)
    git._object_bytes.return_value = 0
    records = []
    for path, payload, mode in entries:
        payload = payload.encode() if isinstance(payload, str) else payload
        oid = sha1(f'blob {len(payload)}\0'.encode() + payload).hexdigest()
        records.append(f'{mode} blob {oid}\t{path}'.encode())
    git.tree_entries.return_value = records
    return git


def archive_bytes(entries):
    output = io.BytesIO()
    with tarfile.open(fileobj=output, mode='w:gz') as archive:
        for path, payload, mode in entries:
            member = tarfile.TarInfo('repo-fixed/' + path)
            if mode == '120000':
                member.type, member.linkname = tarfile.SYMTYPE, payload
                archive.addfile(member)
            else:
                payload = payload.encode() if isinstance(payload, str) else payload
                member.size, member.mode = len(payload), 0o755 if mode == '100755' else 0o644
                archive.addfile(member, io.BytesIO(payload))
    return output.getvalue()


class RepoStreamTests(unittest.TestCase):
    def setUp(self):
        self.work = Path(self.enterContext(TemporaryDirectory()))
        self.enterContext(patch.dict(os.environ, {}, clear=True))
        self.enterContext(patch('datacollect.repo_stream.reference.checks', return_value=None))
        self.entries = [('LICENSE', 'MIT License\n', '100644'),
                        ('src/main.py', 'def main():\r\n    return 1\r\n', '100644'),
                        ('assets/picture.png', b'\0binary', '100644')]

    def load(self, entries=None, payload=None, **kwargs):
        entries = self.entries if entries is None else entries
        opener = Mock()
        payload = archive_bytes(entries) if payload is None else payload
        class BoundedResponse(io.BytesIO):
            def read(self, size=-1):
                if size < 0:
                    raise AssertionError('Archive response must never be read wholesale')
                return super().read(min(size, 97))
        opener.open.return_value = BoundedResponse(payload)
        loaded = read_codeload(fixed_git(self.work, entries), 'a' * 40, opener=opener, **kwargs)
        self.addCleanup(loaded['_staging'].cleanup)
        return loaded

    def test_filtered_stream_preserves_fixed_blobs_and_line_endings(self):
        loaded = self.load()
        by_path = {record['path']: record for record in loaded['files']}
        self.assertIsInstance(by_path['src/main.py'], DiskTextRecord)
        self.assertEqual(by_path['src/main.py']['text'], self.entries[1][1])
        self.assertIn('why', by_path['assets/picture.png'])
        self.assertNotIn('text', by_path['assets/picture.png'])

    def test_catalog_blobs_are_evidence_without_becoming_root_grants(self):
        loaded = self.load(self.entries + [('LICENSES/MIT.txt', 'MIT terms', '100644'),
                                          ('licenses/Extra', 'Extra terms', '100644'),
                                          ('docs/licenses/demo.txt', 'Sample', '100644')])
        self.assertEqual([record['path'] for record in loaded['licenses']],
                         ['LICENSE', 'LICENSES/MIT.txt', 'licenses/Extra'])
        self.assertEqual(loaded['licenses'][1]['text'], 'MIT terms')

    def test_inventory_sort_and_list_do_not_load_body(self):
        record = next(item for item in self.load()['files'] if item['path'] == 'src/main.py')
        with patch.object(Path, 'open', side_effect=AssertionError('body was read')):
            self.assertIn('text', record)
            self.assertEqual(sorted([record], key=lambda item: item['path']), [record])
            self.assertEqual(list([record]), [record])

    def test_missing_or_transformed_export_requires_git_fallback(self):
        for entries in (self.entries[:1], [self.entries[0], ('src/main.py', 'export-subst', '100644')]):
            with self.subTest(entries=entries), self.assertRaises(ArchiveTreeMismatch):
                self.load(payload=archive_bytes(entries))

    def test_crc_truncation_and_duplicate_member_are_not_complete_originals(self):
        good = archive_bytes(self.entries)
        broken_crc = bytearray(good)
        broken_crc[-8] ^= 1
        for payload in (good[:-5], bytes(broken_crc), archive_bytes(self.entries + [self.entries[1]])):
            with self.subTest(size=len(payload)), self.assertRaises((ArchiveTreeMismatch, ValueError)):
                self.load(payload=payload)

    def test_repo_body_cap_is_ignored_and_explicit_cost_budget_is_recoverable(self):
        with patch.dict(os.environ, DATACOLLECT_REPO_MAX_BYTES='1'):
            self.assertIn('text', next(record for record in self.load()['files'] if record['path'] == 'src/main.py'))
        with self.assertRaises(RepoCostDeferred) as caught:
            self.load(max_compressed_bytes=10)
        self.assertEqual(caught.exception.budget_kind, 'codeload_bytes')

    def test_process_budget_applies_to_single_file_not_repo_sum(self):
        entries = [('LICENSE', 'MIT\n', '100644')] + [
            (f'src/{index}.py', 'x = 123456789\n', '100644') for index in range(20)]
        with patch.dict(os.environ, DATACOLLECT_PROCESS_MAX_BYTES='20'):
            self.assertEqual(len(self.load(entries=entries)['files']), 21)
            with self.assertRaises(ResourceLimitError):
                self.load(entries=[entries[0], ('src/big.py', 'x' * 21, '100644')])

    def test_large_binary_in_text_path_is_hashed_and_omitted_without_resource_deferral(self):
        entries = [('LICENSE', 'MIT\n', '100644'), ('src/binary.py', b'\0' + b'x' * 1000, '100644')]
        with patch.dict(os.environ, DATACOLLECT_PROCESS_MAX_BYTES='20'):
            loaded = self.load(entries=entries)
        record = next(record for record in loaded['files'] if record['path'] == 'src/binary.py')
        self.assertEqual((record['why'], record['size']), ('binary', 1001))
        self.assertNotIn('text', record)

    def test_staged_json_preserves_normal_wire_format_and_owns_all_files(self):
        loaded = self.load()
        source = dict(kind='repo', project='org/repo', sha='a' * 40,
                      files=loaded['files'], licenses=loaded['licenses'])
        raw = stage_source(source, self.work, owners=(loaded['_staging'],))
        self.addCleanup(raw.close)
        decoded = json.loads(raw.path.read_bytes())
        self.assertEqual(next(record['text'] for record in decoded['files'] if record['path'] == 'src/main.py'), self.entries[1][1])
        retained = stage_source_json(raw.path, self.work)
        self.addCleanup(retained.close)
        raw.close()
        self.assertTrue(retained.path.exists())
        self.assertEqual(next(record['text'] for record in retained.source['files'] if record['path'] == 'src/main.py'), self.entries[1][1])
        self.assertEqual(len(retained), retained.path.stat().st_size)
        retained.close()
        self.assertFalse(retained.path.exists())

    def test_retained_json_rejects_duplicate_keys_trailing_comma_and_bad_whitespace(self):
        path = self.work / 'raw.json'
        for value in ('{"files":[{"path":"a","path":"b"}]}', '{"files":[],}',
                      '{"files":[{"path":"a"},]}', '{"files":[]}\v'):
            path.write_text(value)
            with self.subTest(value=value), self.assertRaises(ValueError):
                stage_source_json(path, self.work)

    def test_grouped_default_collect_falls_back_at_same_sha_and_returns_owned_staged_original(self):
        from datacollect import github_native as gh
        from datacollect.repo_stream import StagedRepoRaw

        sha = 'a' * 40
        row = dict(gh.candidate('org/repo', sha=sha), item_id=7, source_id=3,
                   _stream_repo_raw=True)
        repository = dict(id='R_fixture', nameWithOwner='org/repo', isPrivate=False,
                          isFork=False, isMirror=False, description='Runtime implementation',
                          defaultBranchRef={'target': {'oid': sha}}, repositoryTopics={'nodes': []})
        git = Mock(work=self.work, fetches=0)
        git.source_identity.return_value = dict(commit_sha=sha, tree_sha='b' * 40,
                                               root_commit_sha='c' * 40)
        store = Mock(work=self.work)
        owner = TemporaryDirectory(dir=self.work)
        self.addCleanup(owner.cleanup)
        body = Path(owner.name) / 'body'
        body.write_text('def main():\n    return 1\n', encoding='utf-8')
        payload = body.read_bytes()
        oid = sha1(f'blob {len(payload)}\0'.encode() + payload).hexdigest()
        reason = 'Archive omits export-ignore file from pinned Git tree'

        def git_fallback(selected_git, source):
            self.assertIs(selected_git, git)
            self.assertEqual(source['sha'], sha)
            source.update(files=[DiskTextRecord(dict(path='src/main.py', blob=oid,
                                                      mode='100644', size=len(payload)), body, owner)],
                          licenses=[dict(path='LICENSE', text='MIT License\n')],
                          first_date_basis='unverified: fixed-tree fallback fixture')
            return owner

        with (patch.dict(os.environ, DATACOLLECT_GROUPED='1'),
              patch.object(gh, '_repo_source', return_value=(repository, None)),
              patch('datacollect.git_material.GitObjects', return_value=git),
              patch('datacollect.git_material.fetch_codeload_repo',
                    side_effect=ArchiveTreeMismatch(reason)) as archive,
              patch('datacollect.repo_stream.read_git_repo', side_effect=git_fallback) as fallback,
              patch.object(gh, 'graphql', side_effect=AssertionError('Network forbidden')),
              patch('datacollect.http_client.Opener', side_effect=AssertionError('Network forbidden'))):
            self.assertNotIn('DATACOLLECT_REPO_TRANSPORT', os.environ)
            raw, rights, proof = gh.collect(store, row)
        self.addCleanup(raw.close)
        archive.assert_called_once_with(self.work, 'org/repo', sha, git=git, staged=True)
        fallback.assert_called_once()
        git.ensure.assert_called_once_with([sha])
        self.assertIsInstance(raw, StagedRepoRaw)
        self.assertEqual((proof['sha'], proof['codeload_git_fallback']), (sha, reason))
        self.assertEqual(rights, b'MIT License\n')
        decoded = json.loads(raw.path.read_bytes())
        self.assertEqual((decoded['sha'], decoded['files'][0]['text']), (sha, payload.decode()))
        self.assertEqual(raw.source['files'][0]['text'], payload.decode())
        raw_path = raw.path
        raw.close()
        self.assertFalse(raw_path.exists())
        self.assertFalse(body.exists())

    def test_git_repo_license_symlink_never_becomes_text_and_root_symlink_is_unconfirmed(self):
        import subprocess
        from datacollect.git_material import GitObjects, MissingRootLicense
        from datacollect.repo_stream import read_git_repo

        def make_repo(name, setup_fn):
            src = self.work / name
            src.mkdir()
            def run(*args):
                return subprocess.check_output(
                    ['git', '-c', 'user.name=Fixture', '-c', 'user.email=t@example.invalid',
                     '-c', 'commit.gpgsign=false', *args], cwd=src, text=True).strip()
            run('init', '-q')
            setup_fn(src)
            run('add', '.')
            run('commit', '-qm', 'init')
            sha = run('rev-parse', 'HEAD')
            git = GitObjects(self.work / (name + '-work'), 'org/' + name)
            git.remote = src.as_uri()
            return git, sha

        # Case 1: root LICENSE is a symlink -> must raise MissingRootLicense, never use target path as text.
        def setup_root_link(src):
            (src / 'docs').mkdir()
            (src / 'docs/MIT.txt').write_text('MIT License\nPermission is hereby granted...\n')
            (src / 'LICENSE').symlink_to('docs/MIT.txt')
            (src / 'main.py').write_text('print(1)\n')

        git_root, sha_root = make_repo('root-link', setup_root_link)
        with self.assertRaises(MissingRootLicense):
            read_git_repo(git_root, dict(kind='repo', sha=sha_root))

        # Case 2: regular root LICENSE + subdir license symlink -> no bogus text on symlink, resolved populated.
        def setup_sub_link(src):
            (src / 'LICENSE').write_text('MIT License\nPermission is hereby granted...\n')
            (src / 'sub').mkdir()
            (src / 'sub/LICENSE').symlink_to('../LICENSE')
            (src / 'sub/app.py').write_text('def run():\n    return 1\n')

        git_sub, sha_sub = make_repo('sub-link', setup_sub_link)
        source = dict(kind='repo', sha=sha_sub)
        owner = read_git_repo(git_sub, source)
        self.addCleanup(owner.cleanup)
        by_path = {f['path']: f for f in source['files']}
        self.assertNotIn('text', by_path['sub/LICENSE'])
        self.assertEqual(by_path['sub/LICENSE']['why'], 'symlink')
        sub_lic = next(l for l in source['licenses'] if l['path'] == 'sub/LICENSE')
        self.assertNotIn('text', sub_lic)
        self.assertEqual(sub_lic['link_target'], '../LICENSE')
        self.assertEqual(sub_lic['resolved']['path'], 'LICENSE')
        self.assertIn('MIT License', sub_lic['resolved']['text'])


if __name__ == '__main__':
    unittest.main()
