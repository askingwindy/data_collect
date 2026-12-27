"""Source-role checks and local Git evidence; no network or business database."""
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from datacollect.engineering import documentation_only_pr, repository_evidence
from datacollect.git_material import GitObjects, MissingRootLicense, ConfirmedMissingRootLicense
from datacollect import github_native


class EngineeringBoundaryTests(unittest.TestCase):
    def assess(self, *paths):
        return repository_evidence([dict(path=p, text='') for p in paths])

    def test_reject_material_collections_using_actual_file_roles(self):
        for paths in [('README.md', 'manual/api.rst'),
                      ('README.md', 'lessons/01.py', 'exercises/solution.py'),
                      ('README.md', 'experiments/model.py', 'notebooks/run.ipynb'),
                      ('README.md', 'chapter1.py', 'chapter2.py'),
                      ('README.md', 'experiments/train.py', 'research/run.ipynb', 'pyproject.toml'),
                      ('utils.py', 'lessons/one.py', 'lessons/two.py', 'pyproject.toml')]:
            with self.subTest(paths=paths):
                self.assertFalse(self.assess(*paths)['passed'])

    def test_preserve_runtime_with_docs_tests_and_learning_examples(self):
        result = self.assess('src/runtime.py', 'src/parser.py', 'tests/test_parser.py',
                             'docs/guide.md', 'examples/tutorial.py', 'pyproject.toml')
        self.assertTrue(result['passed'])
        self.assertEqual(result['product_files'], ['src/runtime.py', 'src/parser.py'])
        self.assertTrue(self.assess('library.py', 'tests/test_library.py')['passed'])
        self.assertTrue(self.assess('main.go', 'renderer/worker.go', 'renderer/core.go')['passed'])
        self.assertTrue(self.assess('runtime.js', 'demo/index.html', 'README.md')['passed'])
        self.assertTrue(self.assess('independent.py')['passed'])
        # Project name, star count, and a README's isolated keyword are not inputs.
        self.assertTrue(repository_evidence([dict(path='src/app.py', text='# interview example'),
                                               dict(path='src/api.py', text='pass')])['passed'])

    def test_doc_only_checks_deleted_and_temporary_code_changes(self):
        def material(paths):
            return dict(files=[dict(path='docs/guide.md')],
                        commits=[dict(patches=[dict(path=p) for p in paths])])
        self.assertTrue(documentation_only_pr(material(['README.md', 'docs/api.rst'])))
        self.assertFalse(documentation_only_pr(material(['README.md', 'src/parser.py'])))
        self.assertFalse(documentation_only_pr(material(['README.md', 'pyproject.toml'])))

    def test_confirmed_early_rejections_are_terminal_business_results(self):
        from unittest.mock import Mock
        from datacollect.engineering import SourceRejected
        from datacollect.pipeline import process
        for reason in ('non_engineering_documentation_only', 'documentation_only_pr', 'no_training_clause', 'non_original_repository', 'no_root_license'):
            store = Mock()
            row = dict(kind='repo', item_id=1)
            fetcher = Mock(side_effect=SourceRejected(reason))
            with self.subTest(reason=reason):
                process(store, row, Mock(), fetcher=fetcher)
                self.assertEqual(store.finish.call_args.args[:2], (row, 'rejected'))
                self.assertEqual(store.finish.call_args.kwargs['reason_code'], reason)
                store.fail.assert_not_called()
                store.defer_repo_cost.assert_not_called()
        with self.assertRaises(ValueError):
            process(Mock(), dict(kind='repo'), Mock(), fetcher=Mock(side_effect=ValueError('broken object')))
        evidence_store = Mock()
        absence = ConfirmedMissingRootLicense(sha='a' * 40)
        process(evidence_store, dict(kind='repo'), Mock(), fetcher=Mock(side_effect=absence))
        import json
        saved = json.loads(evidence_store.finish.call_args.kwargs['processing_note'])
        self.assertEqual(saved['source_rejection_evidence']['sha'], 'a' * 40)
        preview_store = Mock()
        result = process(preview_store, dict(kind='repo'), Mock(), preview=True,
                         fetcher=Mock(side_effect=SourceRejected('documentation_only_pr')))
        self.assertEqual(result['status'], 'rejected')
        preview_store.finish.assert_not_called()

    def test_grouped_rebuild_rechecks_files_instead_of_trusting_saved_evidence(self):
        from datacollect.assembly import build, AssemblyRejected
        from tests.assembly_fixtures import material, row_for
        import json
        docs = material(text='# Engineering manual\n')
        docs['files'][0]['path'] = 'README.md'
        docs['engineering_evidence'] = dict(passed=True)
        with patch.dict(os.environ, DATACOLLECT_GROUPED='1'):
            with self.assertRaisesRegex(AssemblyRejected, 'documentation_only'):
                build(row_for(docs), json.dumps(docs).encode())
            engine = material(text='def run():\n    return 1\n')
            engine['files'][0]['path'] = 'src/runtime.py'
            engine['files'].append(dict(path='src/worker.py', text='def work():\n    return 2\n'))
            self.assertIn('def run()', build(row_for(engine), json.dumps(engine).encode())[0])

    def test_direct_machine_review_enforces_same_source_boundary(self):
        from tests import test_machine_checks as checks
        from datacollect.machine_checks import assess
        with patch.object(checks, 'assess') as delegated:
            checks.evaluate(text=checks.DOC, key='README.md')
            args, kwargs = delegated.call_args
        with patch.dict(os.environ, DATACOLLECT_GROUPED='1'):
            result = assess(*args, **kwargs)
        self.assertFalse(result['passed'])
        self.assertIn('non_engineering_documentation_only', result['reasons'])
        self.assertEqual(result['disposition'], 'reject')

    def test_disk_estimate_default_is_disabled_only_for_grouped_collection(self):
        from datacollect.git_material import repo_disk_kb_limit, prescreen_repo_cost, RepoCostDeferred, repo_fetch_byte_limit
        with patch.dict(os.environ):
            os.environ.pop('DATACOLLECT_REPO_MAX_DISK_KB', None)
            os.environ.pop('DATACOLLECT_GROUPED', None)
            os.environ['DATACOLLECT_MODE'] = 'dev'
            self.assertEqual(repo_disk_kb_limit(), 20480)
            row = dict(kind='repo', repo_disk_kb=1000000)
            with self.assertRaises(RepoCostDeferred):
                prescreen_repo_cost(row)
            os.environ['DATACOLLECT_GROUPED'] = '1'
            self.assertEqual(repo_disk_kb_limit(), 0)
            prescreen_repo_cost(row)
            os.environ['DATACOLLECT_MODE'] = 'prod'
            os.environ['DATACOLLECT_GROUPED'] = '0'
            self.assertEqual(repo_disk_kb_limit(), 0)
            with patch.dict(os.environ, DATACOLLECT_REPO_MAX_DISK_KB='12', DATACOLLECT_REPO_FETCH_MAX_BYTES='2048'):
                self.assertEqual(repo_disk_kb_limit(), 12)
                with self.assertRaises(RepoCostDeferred):
                    prescreen_repo_cost(row)
                self.assertEqual(repo_fetch_byte_limit(), 2048)

    def test_known_forks_and_mirrors_are_business_rejections(self):
        from datacollect.engineering import SourceRejected
        for flag in ('isPrivate', 'isFork', 'isMirror'):
            repo = dict(isPrivate=False, isFork=False, isMirror=False,
                        nameWithOwner='org/runtime', defaultBranchRef={'target': {'oid': 'a' * 40}})
            repo[flag] = True
            with self.subTest(flag=flag), self.assertRaises(SourceRejected) as rejected:
                github_native.public_project(repo)
            self.assertEqual(rejected.exception.reason, 'non_original_repository')

    def test_ls_remote_cannot_bypass_fork_and_mirror_provenance(self):
        import json
        row = dict(project='org/engine', url='https://github.com/org/engine/tree/' + 'a' * 40,
                   boundary_note=json.dumps(dict(inventory=dict(mode='ls-remote', project='org/engine',
                                                               sha='a' * 40, checked_at=1))))
        with patch.dict(os.environ, DATACOLLECT_GROUPED='1'), patch.object(github_native, '_repository') as fetch:
            fetch.side_effect = ValueError('Need original public GitHub repository')
            with self.assertRaises(ValueError):
                github_native._repo_source(row)
            fetch.assert_called_once_with('org/engine', [])


class GroupedGitEvidenceTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.work = Path(self.tmp.name)
        self.src = self.work / 'source'
        self.src.mkdir()
        self.run_git('init', '-q', '-b', 'main')
        self.run_git('config', 'uploadpack.allowFilter', 'true')
        self.run_git('config', 'uploadpack.allowAnySHA1InWant', 'true')
        for path, text in [('LICENSE', 'MIT License\n'), ('README.md', '# Runtime\n'),
                           ('src/core.py', 'value = 1\n'), ('src/api.py', 'from .core import value\n')]:
            dest = self.src / path
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_text(text)
        self.run_git('add', '.')
        self.run_git('commit', '-qm', 'initial')
        self.base = self.run_git('rev-parse', 'HEAD')
        (self.src / 'src/core.py').write_text('value = 2\n')
        (self.src / 'image.bin').write_bytes(b'\0asset' * 200000)
        self.run_git('add', '.')
        self.run_git('commit', '-qm', 'runtime and binary')
        self.head = self.run_git('rev-parse', 'HEAD')
        self.binary = self.run_git('rev-parse', 'HEAD:image.bin')

    def run_git(self, *args):
        return subprocess.check_output(['git', '-c', 'user.name=Fixture', '-c',
                                        'user.email=fixture@example.invalid', '-c', 'commit.gpgsign=false',
                                        *args], cwd=self.src, text=True).strip()

    def cache(self, name='shared'):
        obj = GitObjects(self.work / name, 'org/engine')
        obj.remote = self.src.as_uri()
        return obj

    def test_shallow_boundary_is_not_a_real_root(self):
        with patch.dict(os.environ, DATACOLLECT_GROUPED='1'):
            obj = self.cache()
            obj.select_repo_cache()
            obj.ensure([self.head])
            self.assertIsNone(obj.root_commit(self.head))
            identity = obj.source_identity(self.head)
            self.assertEqual(identity['commit_sha'], self.head)
            self.assertEqual(identity['tree_sha'], self.run_git('rev-parse', 'HEAD^{tree}'))
            obj.ensure([self.base])
            self.assertEqual(obj.root_commit(self.base), self.base)

    def test_grouped_repo_and_pr_reuse_objects_without_binary_fetch(self):
        with patch.dict(os.environ, DATACOLLECT_GROUPED='1'):
            obj = self.cache()
            repo = dict(kind='repo', sha=self.head, domain='General Library')
            obj.read(repo, [], None)
            self.assertFalse(any(f.get('text') for f in repo['files'] if f['path'] == 'image.bin'))
            fresh = self.cache()
            fresh.select_pr_cache()
            self.assertEqual(fresh.root, obj.root)
            fresh.ensure([self.head])
            self.assertEqual(fresh.fetches, 0)
            commit = dict(oid=self.head, message='runtime and binary')
            changed = [dict(path='src/core.py', changeType='MODIFIED'), dict(path='image.bin', changeType='ADDED')]
            pr = dict(kind='pr', sha=self.head, domain='General Library')
            fresh.read(pr, [commit], changed)
            omitted = next(p for p in pr['commits'][0]['patches'] if p['path'] == 'image.bin')
            self.assertEqual((omitted['why'], omitted['diff'], omitted['size_known']), ('binary', '', False))
            self.assertIn(b'missing', fresh.git('cat-file', '--batch-check', data=(self.binary + '\n').encode()))
            self.assertEqual(next(f['text'] for f in repo['files'] if f['path'] == 'src/core.py'),
                             next(f['text'] for f in pr['files'] if f['path'] == 'src/core.py'))
            self.assertFalse((self.work / 'shared/git').exists())

    def test_documentation_only_pr_stops_before_body_download(self):
        (self.src / 'README.md').write_text('# Expanded documentation\n')
        self.run_git('add', 'README.md')
        self.run_git('commit', '-qm', 'documentation update')
        head = self.run_git('rev-parse', 'HEAD')
        with patch.dict(os.environ, DATACOLLECT_GROUPED='1'):
            obj = self.cache()
            with self.assertRaisesRegex(ValueError, 'Documentation-only PR'):
                obj.read(dict(kind='pr', sha=head), [dict(oid=head, message='docs')],
                         [dict(path='README.md', changeType='MODIFIED')])
            body = self.run_git('rev-parse', 'HEAD:README.md')
            self.assertIn(b'missing', obj.git('cat-file', '--batch-check', data=(body + '\n').encode()))

    def test_root_training_prohibition_stops_before_source_body_fetch(self):
        (self.src / 'LICENSE').write_text('MIT License\nThis software may not be used for training AI models.\n')
        self.run_git('add', 'LICENSE')
        self.run_git('commit', '-qm', 'training restriction')
        head = self.run_git('rev-parse', 'HEAD')
        with patch.dict(os.environ, DATACOLLECT_GROUPED='1'):
            obj = self.cache()
            with self.assertRaisesRegex(ValueError, 'no_training_clause'):
                obj.read(dict(kind='repo', sha=head), [], None)
            body = self.run_git('rev-parse', 'HEAD:src/core.py')
            self.assertIn(b'missing', obj.git('cat-file', '--batch-check', data=(body + '\n').encode()))

    def test_unreadable_root_and_transport_failures_are_not_confirmed_absence(self):
        from datacollect.engineering import SourceRejected
        (self.src / 'LICENSE').write_bytes(b'\0unreadable grant')
        self.run_git('add', 'LICENSE')
        self.run_git('commit', '-qm', 'unreadable license fixture')
        head = self.run_git('rev-parse', 'HEAD')
        with patch.dict(os.environ, DATACOLLECT_GROUPED='1'):
            obj = self.cache()
            with self.assertRaises(MissingRootLicense) as uncertain:
                obj.read(dict(kind='repo', sha=head), [], None)
            self.assertNotIsInstance(uncertain.exception, SourceRejected)
            network = self.cache('network-failure')
            with patch.object(network, 'fetch_blobs', side_effect=ConnectionError('license blob transport failed')):
                with self.assertRaises(ConnectionError):
                    network.read(dict(kind='repo', sha=head), [], None)

    def test_complete_pr_tree_without_root_license_is_business_rejected(self):
        self.run_git('rm', 'LICENSE')
        self.run_git('commit', '-qm', 'remove grant')
        head = self.run_git('rev-parse', 'HEAD')
        with patch.dict(os.environ, DATACOLLECT_GROUPED='1'):
            obj = self.cache()
            with self.assertRaises(ConfirmedMissingRootLicense):
                obj.read(dict(kind='pr', sha=head), [dict(oid=head, message='remove grant')],
                         [dict(path='LICENSE', changeType='DELETED')])

    def test_missing_root_license_stops_before_repo_body_fetch(self):
        self.run_git('rm', 'LICENSE')
        self.run_git('commit', '-qm', 'remove license')
        head = self.run_git('rev-parse', 'HEAD')
        with patch.dict(os.environ, DATACOLLECT_GROUPED='1'):
            obj = self.cache()
            with self.assertRaises(ConfirmedMissingRootLicense) as rejected:
                obj.read(dict(kind='repo', sha=head), [], None)
            self.assertEqual(rejected.exception.reason, 'no_root_license')
            self.assertEqual(rejected.exception.evidence['sha'], head)
            self.assertEqual(rejected.exception.evidence['root_grant_files'], 0)
            body = self.run_git('rev-parse', 'HEAD:src/core.py')
            self.assertIn(b'missing', obj.git('cat-file', '--batch-check', data=(body + '\n').encode()))


if __name__ == '__main__':
    unittest.main()
