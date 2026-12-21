"""Isolated tests for the standalone single-machine runner entrypoint."""
from contextlib import closing
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

from datacollect.store import Store
from scripts import single_machine


class SingleMachineOfflineTests(unittest.TestCase):
    def setUp(self):
        self.work = Path(self.enterContext(TemporaryDirectory()))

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
              patch.object(single_machine.pipeline, 'run', side_effect=[[{'item_id': 1, 'status': 'pending_review'}], []]),
              patch.object(single_machine.dedup, 'merge_pending', return_value={'merged': 1}),
              patch.object(single_machine.pair_review, 'verify_one', side_effect=[{'decision': 'independent'}, None]),
              patch.object(single_machine.machine_review, 'History', return_value=Mock()),
              patch.object(single_machine.machine_review, 'run_batch', return_value={'counts': {'pass': 1}}),
              patch.object(single_machine, '_export_and_verify', return_value={'batch': 'trial-b1', 'datatrove': {'rc': 0}}),
              patch.object(single_machine, '_db_summary', return_value={'selections': 1})):
            summary = single_machine.run_round(args, self.work, counter, stop)
        # Partial discovery error did NOT block collection, merge, pairs, review, or delivery.
        self.assertEqual(summary['errors'], ['discover_nonzero'])
        self.assertEqual(summary['collect']['items'], 1)
        self.assertEqual(summary['merge'], {'merged': 1})
        self.assertEqual(summary['pairs']['processed'], 1)
        self.assertEqual(summary['machine_review'], {'pass': 1})
        self.assertEqual(summary['delivery']['batch'], 'trial-b1')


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
