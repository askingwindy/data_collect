"""Isolated tests for the standalone single-machine runner entrypoint."""
from contextlib import closing
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest
from threading import Event
from unittest.mock import Mock, patch

from datacollect.store import Store
from scripts import single_machine


class SingleMachineOfflineTests(unittest.TestCase):
    def setUp(self):
        self.work = Path(self.enterContext(TemporaryDirectory()))

    def test_optional_local_scanner_and_explicit_configuration(self):
        tool = self.work / 'scancode/bin/scancode'
        tool.parent.mkdir(parents=True)
        tool.touch()
        with patch.object(single_machine, 'WORK', self.work), patch.dict(os.environ, {}, clear=True):
            work = single_machine._apply_defaults(None)
            self.assertEqual(os.environ['DATACOLLECT_SCANCODE_BIN'], str(tool))
            self.assertEqual(os.environ['DATACOLLECT_SCANCODE_CACHE'], str(work / 'scancode-cache'))
            self.assertNotIn('TYPECODE_LIBMAGIC_PATH', os.environ)
            os.environ.update(DATACOLLECT_SCANCODE_BIN='/other/bin', DATACOLLECT_SCANCODE_CACHE='/other/cache')
            single_machine._apply_defaults(None)
            self.assertEqual(os.environ['DATACOLLECT_SCANCODE_BIN'], '/other/bin')
            self.assertEqual(os.environ['DATACOLLECT_SCANCODE_CACHE'], '/other/cache')

    def test_status_without_pid_and_stop_graceful(self):
        with patch('builtins.print') as out, patch.dict(os.environ, DATACOLLECT_DB_USER='', DATACOLLECT_DB_NAME=''):
            rc = single_machine.show_status(self.work)
        self.assertEqual(rc, 0)
        payload = json.loads(out.call_args.args[0])
        self.assertFalse(payload['running'])
        self.assertIsNone(payload['pid'])

        # Spawn a dummy sleeping process and verify --stop terminates it cleanly.
        child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'])
        self.addCleanup(lambda: child.poll() is None and child.kill())
        (self.work / 'single_machine.pid').write_text(f'{child.pid}\n', encoding='utf-8')
        with patch('builtins.print') as out:
            rc = single_machine.stop_runner(self.work, timeout=5.0)
        self.assertEqual(rc, 0)
        self.assertIsNotNone(child.wait(timeout=5))
        self.assertFalse((self.work / 'single_machine.pid').exists())
        self.assertTrue(json.loads(out.call_args.args[0])['stopped'])

    def test_once_orchestrates_all_stages_and_isolates_discovery_error(self):
        args = single_machine.build_parser().parse_args([
            '--once', '--project', 'org/demo', '--line', 'repo', '--zero-api',
            '--batch', 'trial-b1', '--verify-datatrove',
        ])
        fake_store = Mock()
        fake_store.query.return_value = [{'n': 0}]
        fake_store.close.return_value = None
        stop = Mock()
        stop.is_set.return_value = False
        counter = Mock()
        with (patch.object(single_machine, 'Store', return_value=fake_store),
              patch.object(single_machine, '_run_discovery', return_value={'rc': 1, 'errors': ['partial']}),
              patch.object(single_machine.pipeline, 'run', side_effect=[
                  [dict(item_id=1, status='pending_review'), dict(item_id=2, status='failed')],
                  [dict(item_id=3, status='pending_review')], []]),
              patch.object(single_machine.dedup, 'merge_pending', return_value={'merged': 1}),
              patch.object(single_machine.pair_review, 'verify_one', side_effect=[{'decision': 'independent'}, None]),
              patch.object(single_machine.machine_review, 'History', return_value=Mock()),
              patch.object(single_machine.machine_review, 'run_batch', return_value={'counts': {'pass': 1}}),
              patch.object(single_machine, '_export_and_verify', return_value={'batch': 'trial-b1', 'datatrove': {'rc': 0}}),
              patch.object(single_machine, '_db_summary', return_value={'selections': 1})):
            summary = single_machine.run_round(args, self.work, counter, stop)
        # Partial discovery error did NOT block collection, merge, pairs, review, or delivery.
        self.assertEqual(summary['errors'], ['discover_nonzero'])
        self.assertEqual(summary['collect'], dict(batches=2, items=3, statuses={'pending_review': 2, 'failed': 1}))
        self.assertEqual(summary['merge'], {'merged': 1})
        self.assertEqual(summary['pairs']['processed'], 1)
        self.assertEqual(summary['machine_review'], {'pass': 1})
        self.assertEqual(summary['delivery']['batch'], 'trial-b1')

    def test_stage_metrics_are_deltas_and_skipped_stages_are_absent(self):
        args = single_machine.build_parser().parse_args(['--once', '--project', 'org/demo', '--batch', 'trial'])
        baseline = dict(graphql_requests=100, graphql_cost=400, graphql_priced=99)
        discovery = dict(graphql_requests=102, graphql_cost=407, graphql_priced=100)
        collection = dict(graphql_requests=105, graphql_cost=416, graphql_priced=103)
        snapshots = [baseline, discovery, discovery, collection] + [collection] * 9
        with (patch.object(single_machine, 'Store'),
              patch.object(single_machine, '_run_discovery', side_effect=ValueError('partial discovery')),
              patch.object(single_machine.pipeline, 'run', return_value=[]),
              patch.object(single_machine.dedup, 'merge_pending', return_value={}),
              patch.object(single_machine, '_drain_pairs', return_value={}),
              patch.object(single_machine.machine_review, 'History'),
              patch.object(single_machine.machine_review, 'run_batch', return_value={'counts': {}}),
              patch.object(single_machine, '_export_and_verify', side_effect=ValueError('delivery failed')),
              patch.object(single_machine, '_db_summary', return_value={}),
              patch.object(single_machine.http_client, 'stats', side_effect=snapshots),
              patch.object(single_machine.http_client, 'token_stats', return_value={}),
              patch.object(single_machine.time, 'perf_counter', side_effect=range(12))):
            result = single_machine.run_round(args, self.work, Mock(), Event())
        metrics = result['stage_metrics']
        self.assertEqual(list(metrics), ['discover', 'collect', 'merge', 'pairs', 'machine_review', 'delivery'])
        self.assertEqual(metrics['discover'], dict(elapsed_s=1, graphql_requests=2, graphql_cost=7,
                                                  graphql_priced=1, graphql_unknown=1))
        self.assertEqual(metrics['collect']['graphql_requests'], 3)
        self.assertEqual(metrics['collect']['graphql_cost'], 9)
        for name in ('merge', 'pairs', 'machine_review', 'delivery'):
            self.assertEqual(metrics[name]['elapsed_s'], 1)
            self.assertEqual(metrics[name]['graphql_requests'], 0)
        self.assertEqual(result['traffic'], collection)
        self.assertEqual(result['traffic_scope'], 'process_cumulative')
        self.assertEqual(result['errors'], ['discover_failed', 'delivery_failed'])
        stop = Event(); stop.set()
        args = single_machine.build_parser().parse_args(['--once'])
        with patch.object(single_machine, 'Store') as connect:
            result = single_machine.run_round(args, self.work, Mock(), stop)
        self.assertEqual(result['stage_metrics'], {})
        connect.assert_not_called()

    def test_distinct_lists_keep_lines_and_cursors_separate_after_failure(self):
        args = single_machine.build_parser().parse_args([
            '--once', '--repo-projects-file', 'repo-projects.csv',
            '--pr-projects-file', 'pr-projects.csv', '--zero-api',
        ])
        with patch.object(single_machine.discover_github, 'main', side_effect=[SystemExit(2), 0]) as discover:
            result = single_machine._run_discovery(args, self.work, Event())
        self.assertEqual(result['rc'], 1)
        repo, pr = [call.args[0] for call in discover.call_args_list]
        self.assertEqual(repo[repo.index('--line') + 1], 'repo')
        self.assertEqual(pr[pr.index('--line') + 1], 'pr')
        self.assertIn('repo-projects.csv', repo)
        self.assertNotIn('pr-projects.csv', repo)
        self.assertIn('pr-projects.csv', pr)
        self.assertNotIn('--zero-api', pr)
        self.assertNotEqual(repo[repo.index('--state') + 1], pr[pr.index('--state') + 1])

    def test_bounded_pr_trial_does_not_write_cursor(self):
        args = single_machine.build_parser().parse_args([
            '--once', '--repo-projects-file', 'repo-projects.csv',
            '--pr-projects-file', 'pr-projects.csv', '--pages', '1',
            '--pr-per-project', '5', '--prioritize',
        ])
        with patch.object(single_machine.discover_github, 'main', return_value=0) as discover:
            single_machine._run_discovery(args, self.work, Event())
        repo, pr = [call.args[0] for call in discover.call_args_list]
        self.assertNotIn('--pr-per-project', repo)
        self.assertNotIn('--prioritize', repo)
        self.assertNotIn('--state', pr)
        self.assertNotIn('--pr-trial-page', pr)
        self.assertEqual(pr[pr.index('--pr-per-project') + 1], '5')

        args.pr_trial_page = 3
        with patch.object(single_machine.discover_github, 'main', return_value=0) as discover:
            single_machine._run_discovery(args, self.work, Event())
        repo, pr = [call.args[0] for call in discover.call_args_list]
        self.assertNotIn('--pr-trial-page', repo)
        self.assertEqual(pr[pr.index('--pr-trial-page') + 1], '3')
        self.assertIn('--prioritize', pr)

    def test_delivery_resume_uses_original_ids_and_reports_missing_verifier(self):
        args = single_machine.build_parser().parse_args([
            '--once', '--batch', 'trial', '--verify-datatrove',
        ])
        store = Mock()
        store.query.return_value = [{'requested_ids': '[4, 7]'}]
        with (patch.object(single_machine.delivery, 'export_delivery', return_value={'rows': 2}) as export,
              patch.object(single_machine.delivery, 'verify_delivery', return_value={'rows': 2}),
              patch.object(Path, 'is_file', return_value=False)):
            result = single_machine._export_and_verify(store, args, Mock(), self.work)
        store.query.assert_called_once()
        self.assertEqual(export.call_args.args[2], [4, 7])
        self.assertEqual(result['verified'], {'rows': 2})
        self.assertEqual(result['datatrove']['rc'], 1)

    def test_datatrove_default_is_not_quadratic_and_all_pairs_is_opt_in(self):
        for extra, expected in (([], None), (['--verify-all-pairs'], '--all-pairs')):
            args = single_machine.build_parser().parse_args([
                '--once', '--batch', 'trial', '--verify-datatrove', *extra,
            ])
            store = Mock()
            store.query.return_value = [{'requested_ids': '[4]'}]
            with (patch.object(single_machine.delivery, 'export_delivery', return_value={'rows': 1}),
                  patch.object(single_machine.delivery, 'verify_delivery', return_value={'rows': 1}),
                  patch.object(Path, 'is_file', return_value=True),
                  patch.object(single_machine.subprocess, 'run',
                               return_value=subprocess.CompletedProcess([], 0, '{}', '')) as run):
                single_machine._export_and_verify(store, args, Mock(), self.work)
            command = run.call_args.args[0]
            if expected is None:
                self.assertNotIn('--all-pairs', command)
            else:
                self.assertIn(expected, command)

    def test_new_delivery_queries_unassigned_items_only_for_new_batch(self):
        args = single_machine.build_parser().parse_args(['--once', '--batch', 'new'])
        store = Mock()
        store.query.side_effect = [[], [], [], [{'item_id': 6}, {'item_id': 9}]]
        with (patch.object(single_machine.delivery, 'export_delivery') as export,
              patch.object(single_machine.delivery, 'verify_delivery')):
            self.assertEqual(single_machine._export_and_verify(store, args, Mock(), self.work),
                             dict(skipped=True, reason='no_new_selected_items'))
            export.assert_not_called()
            single_machine._export_and_verify(store, args, Mock(), self.work)
        self.assertEqual(export.call_args.args[2], [6, 9])

    def test_continuous_stop_after_discovery_exits_without_stage_keys(self):
        args = ['--continuous', '--project', 'org/demo']
        stop = Event()
        def stopped(*_):
            stop.set()
            return {'errors': [], 'discover': {'rc': 0}}
        from contextlib import nullcontext
        with (patch.object(single_machine, '_apply_defaults', return_value=self.work),
              patch.object(single_machine, 'CounterTokens'),
              patch.object(single_machine, 'stop_on_signal', return_value=nullcontext(stop)),
              patch.object(single_machine, 'run_round', side_effect=stopped),
              patch('builtins.print')):
            self.assertEqual(single_machine.main(args), 0)
        self.assertFalse(single_machine._pid_file(self.work).exists())

    def test_review_program_errors_remain_visible_without_treating_holds_as_errors(self):
        args = single_machine.build_parser().parse_args(['--once'])
        store = Mock()
        for failed in (False, True):
            with self.subTest(failed=failed):
                rows = [dict(item_id=i, status='error', error='RuntimeError') for i in range(21)] if failed else [
                    dict(item_id=3, status='blocked', error='ValueError'),
                    dict(item_id=4, status='needs_review'),
                ]
                counts = {'error': 21} if failed else {'blocked': 1, 'needs_review': 1}
                with (patch.object(single_machine, 'Store', return_value=store),
                      patch.object(single_machine.pipeline, 'run', return_value=[]),
                      patch.object(single_machine.dedup, 'merge_pending', return_value={}),
                      patch.object(single_machine, '_drain_pairs', return_value={'processed': 0}),
                      patch.object(single_machine.machine_review, 'run_batch', return_value={'counts': counts, 'items': rows}),
                      patch.object(single_machine, '_db_summary', return_value={})):
                    result = single_machine.run_round(args, self.work, Mock(), Event())
                self.assertEqual(result['errors'], ['machine_review_failed'] if failed else [])
                if failed:
                    self.assertEqual(len(result['machine_review_errors']), 20)
                    self.assertEqual(result['machine_review_errors'][0], {'item_id': 0, 'error': 'RuntimeError'})
                else:
                    self.assertNotIn('machine_review_errors', result)
                with (patch.object(single_machine, '_apply_defaults', return_value=self.work),
                      patch.object(single_machine, 'CounterTokens'),
                      patch.object(single_machine, 'run_round', return_value=result),
                      patch('builtins.print')):
                    self.assertEqual(single_machine.main(['--once']), int(failed))

    def test_trial_requires_project_sources_and_zero_api_requires_repo_input(self):
        invalid = [
            ['--pr-trial-page', '0'], ['--pr-trial-page', '-1'], ['--pr-trial-page', '2'], ['--pr-trial-page=1'],
            ['--line', 'pr', '--manifest', 'candidates.csv', '--pages', '1', '--pr-per-project', '5', '--prioritize'],
            ['--line', 'pr', '--pages', '1', '--pr-per-project', '5', '--prioritize'],
            ['--pr-projects-file', 'pr-projects.csv', '--zero-api'],
        ]
        for flags in invalid:
            with self.subTest(flags=flags), patch.object(single_machine, '_apply_defaults') as defaults, patch('sys.stderr'):
                with self.assertRaises(SystemExit) as raised:
                    single_machine.main(['--once', *flags])
                self.assertEqual(raised.exception.code, 2)
                defaults.assert_not_called()


@unittest.skipUnless(os.getenv('DATACOLLECT_MYSQL_TESTS') == '1' and
                     os.getenv('DATACOLLECT_DB_NAME') == 'datacollect_engine_test', 'Isolated MySQL only')
class SingleMachineMySQLTests(unittest.TestCase):
    def test_status_reads_real_isolated_ledger(self):
        with closing(Store()) as store:
            store.init()
            work = Path(os.environ['DATACOLLECT_WORK_ROOT'])
            with patch('builtins.print') as out:
                rc = single_machine.show_status(work)
            self.assertEqual(rc, 0)
            payload = json.loads(out.call_args.args[0])
            self.assertIn('ledger', payload)
            self.assertIn('candidates', payload['ledger'])


if __name__ == '__main__':
    unittest.main()
