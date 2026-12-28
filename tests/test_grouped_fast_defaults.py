"""Offline command defaults, adaptive claim sizing and shared detail requests."""
import json
import os
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from datacollect import github_native as gh
from datacollect.repo_policy import collection_defaults, command_environment
from tests.test_github_native import repo


class GroupedFastDefaultsTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.dict(os.environ, {}, clear=True))

    def rows(self, count=20):
        return [dict(gh.candidate('org/fixture', number=n), boundary_note=json.dumps(dict(
            pull_counts=dict(commits=1, reviewThreads=0, closingIssuesReferences=0))))
            for n in range(1, count + 1)]

    def test_grouped_size_and_actual_detail_request(self):
        os.environ['DATACOLLECT_GROUPED'] = '1'
        collection_defaults()
        self.assertEqual(os.environ['DATACOLLECT_GIT_BATCH'], '1')
        self.assertNotIn('DATACOLLECT_LOCAL_GIT_PRESCREEN', os.environ)
        self.assertEqual(gh.pr_batch_size(), 20)
        self.assertEqual(gh.pr_batch_size(self.rows()), 20)
        self.assertEqual(gh.pr_batch_size(self.rows() + [{}]), 20)
        rows = self.rows()
        with patch.object(gh, '_repository', return_value=repo(**{
                f'p{n}': dict(number=n) for n in range(1, 21)})) as query:
            gh.prefetch_details(rows)
        query.assert_called_once()
        self.assertEqual(query.call_args.args[1], list(range(1, 21)))
        self.assertTrue(all('_detail' in row for row in rows))

    def test_explicit_zero_and_batch_overrides_and_diagnostics(self):
        os.environ.update(DATACOLLECT_GROUPED='1', DATACOLLECT_PR_SLIM='0',
                          DATACOLLECT_GIT_BATCH='0', DATACOLLECT_LOCAL_GIT_PRESCREEN='0')
        collection_defaults()
        self.assertEqual(os.environ['DATACOLLECT_PR_SLIM'], '0')
        self.assertEqual(os.environ['DATACOLLECT_GIT_BATCH'], '0')
        self.assertEqual(os.environ['DATACOLLECT_LOCAL_GIT_PRESCREEN'], '0')
        self.assertEqual(gh.pr_batch_size(self.rows()), 10)
        self.assertEqual(gh.pr_batch_size([{}]), 5)
        os.environ.update(DATACOLLECT_PR_SLIM='1', DATACOLLECT_PR_BATCH='20')
        self.assertEqual(gh.pr_batch_size([{}]), 20)
        os.environ['DATACOLLECT_PR_BATCH'] = '15'
        self.assertEqual(gh.pr_batch_size(self.rows()), 15)
        self.assertEqual(gh.pr_batch_size([{}]), 15)
        os.environ.pop('DATACOLLECT_PR_BATCH')
        os.environ['DATACOLLECT_GROUPED'] = '0'
        self.assertEqual(gh.pr_batch_size(self.rows()), 10)
        os.environ.pop('DATACOLLECT_PR_SLIM')
        collection_defaults()
        self.assertNotIn('DATACOLLECT_PR_SLIM', os.environ)

    def test_cli_defaults_restore_on_error(self):
        from datacollect import __main__ as cli
        os.environ['DATACOLLECT_MERGED_BEFORE'] = '2026-01-01T00:00:00Z'
        before = dict(os.environ)
        def database():
            self.assertEqual(os.environ['DATACOLLECT_PR_SLIM'], '1')
            self.assertEqual(os.environ['DATACOLLECT_GIT_BATCH'], '1')
            self.assertEqual(gh.pr_batch_size(), 20)
            raise RuntimeError('offline fixture')
        with patch('sys.argv', ['datacollect', 'run', '--line', 'pr']), patch.object(cli, 'Store', side_effect=database):
            with self.assertRaisesRegex(RuntimeError, 'offline fixture'):
                cli.main()
        self.assertEqual(dict(os.environ), before)

    def test_single_machine_and_repeated_invocation_restore(self):
        from scripts import single_machine
        from tempfile import TemporaryDirectory
        os.environ['DATACOLLECT_MERGED_BEFORE'] = '2026-01-01T00:00:00Z'
        with TemporaryDirectory() as work:
            os.environ['DATACOLLECT_WORK_ROOT'] = work
            before = dict(os.environ)
            @command_environment
            def invoke():
                single_machine._apply_defaults(SimpleNamespace(line='pr'))
                self.assertEqual(os.environ['DATACOLLECT_GIT_BATCH'], '1')
                self.assertEqual(gh.pr_batch_size(), 20)
            invoke()
            self.assertEqual(dict(os.environ), before)
            self.assertEqual(gh.pr_batch_size(), 10)
