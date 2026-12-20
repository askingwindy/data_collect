"""Bounded polls and graceful shutdown use the existing queue workers."""
from contextlib import redirect_stdout
from io import StringIO
import json
import signal
import unittest
from unittest.mock import patch

from datacollect import __main__ as cli
from scripts import merge_signatures, review_pairs, verify_pairs


class WorkerCommands(unittest.TestCase):
    def test_bounded_collection_uses_registered_mixed_queue_without_registering(self):
        direct = [dict(item_id=1, status='failed')]
        archive = [dict(item_id=2), dict(item_id=3)]
        for bound, expected in ((2, 2), (6, 3)):
            with (self.subTest(bound=bound), patch.object(cli, 'Store') as store,
                  patch.object(cli, 'CounterTokens'), patch.object(cli, 'register_manifest') as register,
                  patch.object(cli, 'run', side_effect=[direct, archive, []]) as run,
                  patch('sys.argv', ['datacollect', 'run', '--max-batches', str(bound)])):
                cli.main()
                self.assertEqual(run.call_count, expected)
                register.assert_not_called()
                for call in run.call_args_list:
                    self.assertIsNone(call.args[1])
                    self.assertTrue(call.kwargs['once'])
                store.return_value.close.assert_called_once()

    def test_verify_limit_counts_attempts_stops_idle_preserves_single_default(self):
        rows = [dict(task_id=1, error='OSError'), dict(task_id=2, status='queued'), None]
        for options, expected in (([], 1), (['--max-tasks', '2'], 2), (['--max-tasks', '3'], 3),
                                  (['--max-tasks', '9'], 3)):
            with (self.subTest(options=options), patch.object(verify_pairs, 'Store') as store,
                  patch.object(verify_pairs, 'verify_one', side_effect=rows) as verify,
                  patch('sys.argv', ['verify_pairs.py', *options]), redirect_stdout(StringIO()) as output):
                verify_pairs.main()
                self.assertEqual(verify.call_count, expected)
                results = [json.loads(line) for line in output.getvalue().splitlines()]
                self.assertEqual([r['task_id'] for r in results], [1, 2][:expected])
                self.assertTrue(all(r['elapsed_ms'] >= 0 for r in results))
                store.return_value.close.assert_called_once()

    def test_invalid_bounds_fail_before_store(self):
        cases = [(verify_pairs, ['--max-tasks', '0']),
                 (verify_pairs, ['--queued-low-overlap', '--continuous']),
                 (verify_pairs, ['--queued-low-overlap', '--refresh-task-id', '1']),
                 (verify_pairs, ['--queued-low-overlap', '--audit-rate', '0']),
                 (verify_pairs, ['--queued-low-overlap', '--interval', '-1']),
                 (verify_pairs, ['--interval', '1']),
                 (verify_pairs, ['--allow-low']),
                 (verify_pairs, ['--contin']),
                 (merge_signatures, ['--inter', '15']),
                 (review_pairs, ['--model', 'builtins:len', '--contin']),
                 (cli, ['run', '--contin']),
                 (verify_pairs, ['--max-tasks', '3', '--continuous']),
                 (verify_pairs, ['--max-tasks', '1', '--refresh-task-id', '2']),
                 (cli, ['run', '--max-batches', '-1']),
                 (cli, ['run', '--max-batches', '2', '--manifest', 'foo.csv']),
                 (cli, ['run', '--max-batches', '2', '--continuous']),
                 (cli, ['register', '--max-batches', '2'])]
        for module, options in cases:
            with (self.subTest(options=options), patch.object(module, 'Store') as store,
                  patch('sys.argv', ['cmd', *options]), patch('sys.stderr', StringIO()),
                  self.assertRaises(SystemExit) as exc):
                module.main()
            self.assertEqual(exc.exception.code, 2)
            store.assert_not_called()

    def test_low_overlap_sweep_is_preview_by_default_and_never_claims_cpu(self):
        for apply in (False, True):
            args = ['verify_pairs.py','--queued-low-overlap','--max-tasks','1','--worker','sweep']
            if apply:
                args += ['--allow-low-overlap','--interval','30']
            def close(*args, **kwargs):
                if apply:
                    signal.raise_signal(signal.SIGTERM)
                return dict(task_id=9,status='done' if apply else 'eligible')
            with (self.subTest(apply=apply), patch.object(verify_pairs, 'Store') as store,
                  patch.object(verify_pairs, 'queued_low_overlap_ids', return_value=[9]) as tasks,
                  patch.object(verify_pairs, 'queued_low_overlap', side_effect=close) as check,
                  patch.object(verify_pairs, 'verify_one') as claim,
                  patch('sys.argv', args), redirect_stdout(StringIO()) as output):
                verify_pairs.main()
                tasks.assert_called_once_with(store.return_value, 0, 1)
                check.assert_called_once_with(store.return_value, 9, 'sweep', apply=apply)
                claim.assert_not_called()
                report = json.loads(output.getvalue().splitlines()[-1])
                self.assertEqual(report['mode'], 'apply' if apply else 'preview')
                self.assertEqual(report['checked'], 1)

    def test_workers_finish_one_claim_on_interrupt_or_terminate_and_restore_handlers(self):
        for module, method, options in (
            (merge_signatures, 'merge_pending', ['--interval', '60']),
            (verify_pairs, 'verify_one', ['--continuous']),
            (verify_pairs, 'verify_one', ['--max-tasks', '4']),
            (verify_pairs, 'refresh_one', ['--refresh-task-id', '1', '--refresh-task-id', '2']),
            (review_pairs, 'consume', ['--model', 'builtins:len', '--continuous']),
        ):
            for sig in (signal.SIGINT, signal.SIGTERM):
                previous = signal.getsignal(sig)

                def finish(*args, **kwargs):
                    signal.raise_signal(sig)
                    return dict(task_id=1, status='done')

                with (self.subTest(worker=method, sig=sig), patch.object(module, 'Store') as store,
                      patch.object(module, method, side_effect=finish) as work,
                      patch('sys.argv', ['cmd', *options]), redirect_stdout(StringIO()) as output):
                    module.main()
                    self.assertEqual(json.loads(output.getvalue())['status'], 'done')
                    work.assert_called_once()
                    store.return_value.close.assert_called_once()
                    self.assertEqual(signal.getsignal(sig), previous)


if __name__ == '__main__':
    unittest.main()
