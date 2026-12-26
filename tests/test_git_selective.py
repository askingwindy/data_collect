"""Selective PR fetches use explicit local-remote object batches, including offline replay."""
from copy import deepcopy
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from datacollect.git_material import GitObjects, git_selective_enabled


class GitSelectiveTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.src = self.root / 'source'
        self.src.mkdir()
        self.run_git('init', '-q')
        self.run_git('config', 'uploadpack.allowFilter', 'true')
        self.run_git('config', 'uploadpack.allowAnySHA1InWant', 'true')
        (self.src / 'src').mkdir()
        (self.src / 'media').mkdir()
        (self.src / 'LICENSE').write_text('MIT License\n')
        (self.src / 'README.md').write_text('Project documentation\n')
        (self.src / 'src/Cargo.toml').write_text('[package]\nname="fixture"\nlicense="MIT"\n')
        (self.src / 'src/LICENSE').symlink_to('../LICENSE')
        (self.src / 'src/a.rs').write_text('fn first() {}\n')
        (self.src / 'media/untouched.png').write_bytes(os.urandom(2_000_000))
        (self.src / 'media/changed.png').write_bytes(b'\0old')
        self.run_git('add', '.')
        self.run_git('commit', '-qm', 'base')
        self.base = self.run_git('rev-parse', 'HEAD')
        self.unrelated = self.run_git('rev-parse', 'HEAD:media/untouched.png')
        (self.src / 'src/a.rs').write_text('fn second() { first(); }\n')
        (self.src / 'media/changed.png').write_bytes(b'\0new')
        self.run_git('commit', '-qam', 'feature')
        self.head = self.run_git('rev-parse', 'HEAD')

    def run_git(self, *args):
        return subprocess.check_output(['git', '-c', 'user.name=Fixture',
            '-c', 'user.email=fixture@example.invalid', '-c', 'commit.gpgsign=false', *args],
            cwd=self.src, text=True).strip()

    def cache(self, name):
        cache = GitObjects(self.root / name, 'org/fixture')
        cache.remote = self.src.as_uri()
        return cache

    def read(self, cache):
        commits, changed = cache.reconstruct_pr(self.base, self.head, None, 1, 2)
        source = dict(kind='pr', sha=self.head)
        cache.read(source, commits, changed)
        return source

    def test_selective_default_agrees_between_pipeline_and_object_paths(self):
        from datacollect.pipeline import git_selective_enabled as pipeline_enabled
        for mode, explicit, expected in [('prod', None, True), ('dev', None, False),
                                         ('prod','0',False), ('dev','1',True)]:
            with patch.dict(os.environ, {'DATACOLLECT_MODE': mode}):
                with patch.dict(os.environ):
                    if explicit is None:
                        os.environ.pop('DATACOLLECT_GIT_SELECTIVE', None)
                    else:
                        os.environ['DATACOLLECT_GIT_SELECTIVE'] = explicit
                    self.assertIs(pipeline_enabled(), expected)
                    cache = self.cache(mode + str(explicit))
                    cache.select_pr_cache()
                    self.assertIs(cache.selective, expected)

    def test_explicit_batches_equal_complete_material_and_omit_unrelated_asset(self):
        with patch.dict(os.environ, DATACOLLECT_GIT_SELECTIVE='0'):
            expected = self.read(self.cache('complete'))
        with patch.dict(os.environ, DATACOLLECT_GIT_SELECTIVE='1'):
            selective = self.cache('partial')
            actual = self.read(selective)
            self.assertEqual(actual, expected)
            self.assertIn('git-selective', str(selective.root))
            self.assertEqual(selective.fetches, 2)  # One metadata and one body batch.
            self.assertIn(b'missing', selective.git('cat-file', '--batch-check', data=(self.unrelated+'\n').encode()))
            self.assertNotIn('text', next(f for f in actual['files'] if f['path'].endswith('.png')))
            replay = self.cache('partial')
            replay.remote = (self.root / 'absent').as_uri()
            self.assertEqual(self.read(replay), expected)
            self.assertEqual(replay.fetches, 0)
            repo = self.cache('partial')
            self.assertFalse(repo.selective)
            self.assertIn('/git/', str(repo.root))

    def test_repo_tree_filters_assets_before_explicit_blob_fetch_and_replays(self):
        with patch.dict(os.environ, DATACOLLECT_REPO_TRANSPORT='git'):
            complete = self.cache('repo-complete')
            expected = dict(kind='repo', sha=self.head)
            complete.read(expected, [], None)
        with patch.dict(os.environ, DATACOLLECT_REPO_TRANSPORT='selective'):
            partial = self.cache('repo-partial')
            actual = dict(kind='repo', sha=self.head)
            partial.read(actual, [], None)
            self.assertIn('git-repo-selective', str(partial.root))
            self.assertIn(b'missing', partial.git('cat-file', '--batch-check', data=(self.unrelated+'\n').encode()))
            self.assertEqual(actual['licenses'], expected['licenses'])
            kept = lambda source: {f['path']: f for f in source['files'] if not f.get('why')}
            self.assertEqual(kept(actual), kept(expected))
            skipped = next(f for f in actual['files'] if f['path'] == 'media/untouched.png')
            self.assertFalse(skipped['size_known'])
            self.assertEqual(skipped['why'], 'asset')
            replay = self.cache('repo-partial')
            replay.remote = (self.root / 'absent').as_uri()
            restored = dict(kind='repo', sha=self.head)
            replay.read(restored, [], None)
            self.assertEqual(restored, actual)
            self.assertEqual(replay.fetches, 0)

    def test_missing_required_blob_is_failure_and_read_cannot_lazy_fetch(self):
        with patch.dict(os.environ, DATACOLLECT_GIT_SELECTIVE='1'):
            cache = self.cache('missing')
            cache.select_pr_cache()
            cache.ensure([self.base, self.head], depth=5)
            oid = self.run_git('rev-parse', 'HEAD:src/a.rs')
            cache.git('config', 'remote.origin.url', cache.remote)
            cache.git('config', 'remote.origin.promisor', 'true')
            cache.git('config', 'remote.origin.partialclonefilter', 'blob:none')
            self.assertIn(b'missing', cache.git('cat-file', '--batch-check', data=(oid+'\n').encode()))
            with self.assertRaises(ValueError):
                cache.sizes([oid])
            self.assertIn(b'missing', cache.git('cat-file', '--batch-check', data=(oid+'\n').encode()))
            self.assertEqual(cache.fetches, 1)
            cache.remote = (self.root / 'absent').as_uri()
            with self.assertRaises(ConnectionError):
                self.read(cache)

    def test_one_hop_license_destinations_are_explicitly_batched(self):
        (self.src / 'legal').mkdir()
        (self.src / 'legal/terms.txt').write_text('Independent fixture terms\n')
        (self.src / 'src/NOTICE').symlink_to('../legal/terms.txt')
        self.run_git('add', '.')
        self.run_git('commit', '-qm', 'license evidence')
        self.base = self.run_git('rev-parse', 'HEAD')
        (self.src / 'src/a.rs').write_text('fn third() { second(); }\n')
        self.run_git('commit', '-qam', 'followup')
        self.head = self.run_git('rev-parse', 'HEAD')

        def read(cache):
            commits, changed = cache.reconstruct_pr(self.base, self.head, None, 1, 1)
            source = dict(kind='pr', sha=self.head)
            cache.read(source, commits, changed)
            return source

        with patch.dict(os.environ, DATACOLLECT_GIT_SELECTIVE='0'):
            expected = read(self.cache('license-complete'))
        with patch.dict(os.environ, DATACOLLECT_GIT_SELECTIVE='1'):
            cache = self.cache('license-partial')
            self.assertEqual(read(cache), expected)
            self.assertEqual(cache.fetches, 3)
            self.assertIn(b'missing', cache.git('cat-file', '--batch-check', data=(self.unrelated+'\n').encode()))

    def test_metadata_check_and_batch_fetch_validate_blob_type(self):
        with patch.dict(os.environ, DATACOLLECT_GIT_SELECTIVE='1'):
            cache = self.cache('wrong-kind')
            cache.select_pr_cache()
            cache.ensure([self.base, self.head], depth=5)
            with self.assertRaises(ValueError):
                cache.fetch_blobs([self.head])
            self.assertEqual(cache.fetches, 1)

    def test_blob_batches_disable_have_negotiation_but_tree_fetches_keep_it(self):
        with patch.dict(os.environ, DATACOLLECT_GIT_SELECTIVE='1'):
            cache = self.cache('negotiation')
            with patch('datacollect.git_material.subprocess.Popen', wraps=subprocess.Popen) as popen:
                self.read(cache)
            commands = [call.args[0] for call in popen.call_args_list if 'fetch' in call.args[0]]
            metadata = [cmd for cmd in commands if '--stdin' not in cmd]
            blobs = [cmd for cmd in commands if '--stdin' in cmd]
            self.assertEqual((len(metadata), len(blobs)), (1, 1))
            self.assertNotIn('fetch.negotiationAlgorithm=noop', metadata[0])
            self.assertIn('fetch.negotiationAlgorithm=noop', blobs[0])


if __name__ == '__main__':
    unittest.main()
