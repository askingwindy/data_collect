"""Exercise spawned directory workers without network access or a database."""
import os
from contextlib import nullcontext, redirect_stderr
from io import StringIO
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
import time
import unittest
from unittest.mock import patch

from datacollect import http_client
from datacollect.supply_feeder import RollingScans
from scripts import supply_feeder as cli


def _count_in_worker(directory, size):
    pid = os.getpid()
    (directory / f'{pid}.ready').touch()
    # Keep every child occupied until all three are running.
    deadline = time.monotonic() + 10
    while len(list(directory.glob('*.ready'))) < 3:
        if time.monotonic() >= deadline:
            raise TimeoutError('Directory workers did not start concurrently')
        time.sleep(0.01)
    http_client._count('requests', 1)
    http_client._count('bytes_in', size)
    return pid


class ProcessCliTests(unittest.TestCase):
    def test_requires_continuous_mode_and_shared_pacing(self):
        argv = ['supply_feeder.py', '--output', '.', '--scan-processes']
        with patch.dict(os.environ, DATACOLLECT_HTTP_PACE_DIR=''), patch.object(cli, 'run') as run, \
                redirect_stderr(StringIO()):
            for extra in ([], ['--continuous']):
                with patch.object(cli.sys, 'argv', argv + extra), self.assertRaises(SystemExit) as error:
                    cli.main()
                self.assertEqual(error.exception.code, 2)
            run.assert_not_called()

    def test_coordinator_replaces_a_failed_scan_pool(self):
        root = Path(self.enterContext(TemporaryDirectory()))
        stop, calls, events = Event(), [], []
        argv = ['supply_feeder.py', '--output', str(root), '--scan-processes', '--continuous', '--interval', '0.01']

        def feed(store, output, *, scans, **kw):
            calls.append(scans)
            if len(calls) == 1:
                scans.jobs['org/bad'] = scans._submit(os._exit, 1)
                scans.jobs['org/bad'].result(timeout=10)
            stop.set()
            self.assertNotEqual(scans._submit(os.getpid).result(timeout=10), os.getpid())
            return dict(status='stopped')

        with patch.dict(os.environ, DATACOLLECT_HTTP_PACE_DIR=str(root)), \
                patch.object(cli.sys, 'argv', argv), patch.object(cli, 'Store'), \
                patch.object(cli, 'stop_on_signal', return_value=nullcontext(stop)), \
                patch.object(cli, 'feed', side_effect=feed), \
                patch.object(cli, 'log_event', side_effect=lambda path, start, event: events.append(event)):
            self.assertEqual(cli.main(), 0)
        self.assertEqual(len(calls), 2)
        self.assertIsNot(calls[0], calls[1])
        self.assertEqual(events[0]['error'], 'BrokenProcessPool')
        self.assertTrue(events[0]['network_incomplete'])
        self.assertEqual(events[0]['errors'][0]['source'], 'org/bad')
        self.assertEqual(events[-1]['status'], 'stopped')


class SupplyProcessesTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.enterContext(patch.dict(os.environ, DATACOLLECT_HTTP_PACE_DIR=str(self.root)))
        self.stop = Event()
        self.scans = RollingScans(3, self.stop, processes=True)
        self.addCleanup(self._shutdown)

    def _shutdown(self):
        self.stop.set()
        event = self.scans.close()
        self.assertEqual(event['status'], 'stopped')
        self.assertEqual(event['scanning'], [])
        self.assertFalse(event['search_inflight'])
        self.assertEqual(event['network'], dict(requests=0, bytes_in=0))

    def test_concurrent_child_counts_are_reported_once(self):
        jobs = [self.scans._submit(_count_in_worker, self.root, n) for n in (2, 3, 7)]
        workers = {job.result(timeout=15) for job in jobs}
        self.assertEqual(len(workers), 3)
        self.assertNotIn(os.getpid(), workers)
        event = {}
        self.scans.measure(event)
        self.assertEqual(event['scan_mode'], 'process')
        self.assertEqual(event['network'], dict(requests=3, bytes_in=12))
        self.scans.measure(event)
        self.assertEqual(event['network'], dict(requests=0, bytes_in=0))

    def test_failed_pin_is_reported_once_and_stop_prevents_new_jobs(self):
        # A supplied, malformed commit fails before any git or HTTP lookup.
        row = dict(project='Org/Example', domain='Software', commit='invalid')
        event = dict(scanned=[], errors=[])
        self.scans.launch(self.root, [row, row], 'api', event)
        self.assertEqual(event['submitted'], ['Org/Example'])
        self.scans.jobs['org/example'].result(timeout=15)
        self.scans.collect(event)
        self.scans.measure(event)
        self.assertEqual(event['scanned'], ['Org/Example'])
        self.assertNotEqual(event['scan_timings'][0]['pid'], os.getpid())
        self.assertEqual(len(event['errors']), 1)
        self.assertIn('invalid GitHub commit', event['errors'][0]['reason'])
        self.assertEqual(event['network'], dict(requests=0, bytes_in=0))
        self.stop.set()
        self.scans.launch(self.root, [row], 'api', event)
        self.assertEqual(event['submitted'], [])
        self.assertFalse(self.scans.jobs)
