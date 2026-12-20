"""Shared host pacing uses local files only. No public requests or live database."""
import os
import subprocess
import sys
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier
from unittest.mock import Mock, patch
from urllib.error import HTTPError

from datacollect import http_client as http


class SharedHostPacing(unittest.TestCase):
    def setUp(self):
        self.directory = self.enterContext(TemporaryDirectory())
        self.enterContext(patch.dict(os.environ, DATACOLLECT_HTTP_PACE_DIR=self.directory,
                                     DATACOLLECT_HTTP_INTERVAL='1'))
        self.clock = self.enterContext(patch.object(http.time, 'time', return_value=1000.0))

    def test_only_one_concurrent_caller_claims_the_due_slot(self):
        start = Barrier(4)

        def reserve(_):
            start.wait(timeout=5)
            return http._host_delay('source.invalid', 1)

        with ThreadPoolExecutor(max_workers=4) as workers:
            delays = list(workers.map(reserve, range(4)))
        self.assertEqual(sum(delay <= 0 for delay in delays), 1)
        self.assertEqual(delays.count(1), 3)
        self.assertEqual(len(list(Path(self.directory).iterdir())), 1)

    def test_restart_keeps_interval_and_sleep_rechecks_the_deadline(self):
        subprocess.run([sys.executable, '-c',
                        'from datacollect import http_client as http\n'
                        'http.time.time = lambda: 1000.0\n'
                        'http._pace("https://source.invalid/first")'],
                       cwd=Path(__file__).resolve().parents[1], timeout=10, check=True)

        def advance(delay):
            self.clock.return_value += delay
            if self.clock.return_value == 1001:
                http._host_delay('source.invalid', 3, cooldown=True)

        with patch.object(http.time, 'sleep', side_effect=advance) as sleep:
            http._pace('https://source.invalid/second')
        self.assertEqual([c.args for c in sleep.call_args_list], [(1,), (3,)])
        self.assertEqual(self.clock.return_value, 1004)

    def test_long_defer_stops_before_request_does_not_shorten_or_block_other_hosts(self):
        url = 'https://source.invalid/file'
        pool = Mock()
        pool.request.return_value = Mock(status=429, reason='fixture', headers={'Retry-After': '120'})
        with (patch.object(http, '_pool', return_value=pool),
              patch.object(http, 'proxy_bypass', return_value=True),
              patch.object(http, '_totals', dict(requests=0, bytes_in=0))):
            with self.assertRaises(HTTPError) as failed:
                http.get_bytes(url)
            self.assertEqual(failed.exception.code, 429)
            self.clock.return_value += 10
            http._host_delay('source.invalid', 2, cooldown=True)
            with self.assertRaises(http.HostDeferred) as deferred:
                http.get_bytes(url)
            self.assertTrue(deferred.exception.no_request)
            self.assertEqual(deferred.exception.retry_after, 110)
            pool.request.assert_called_once()
            self.assertEqual(http.stats()['requests'], 1)
            http._pace('https://other.invalid/file')
            self.clock.return_value += 110
            http._pace(url)


class GitHubQuotas(unittest.TestCase):
    search = 'https://api.github.com/search/repositories?q=fixture'
    core = 'https://api.github.com/repos/demo/fixture/git/trees/abc?recursive=1'

    def setUp(self):
        folder = self.enterContext(TemporaryDirectory())
        self.enterContext(patch.dict(os.environ, DATACOLLECT_HTTP_PACE_DIR=folder,
                                     DATACOLLECT_HTTP_INTERVAL='1', DATACOLLECT_GITHUB_TOKEN=''))
        self.enterContext(patch.object(http, '_totals', dict(requests=0, bytes_in=0)))
        self.enterContext(patch.object(http, 'proxy_bypass', return_value=True))
        self.pool = self.enterContext(patch.object(http, '_pool')).return_value
        self.clock = self.enterContext(patch.object(http.time, 'time', return_value=1000.0))
        self.sleep = self.enterContext(patch.object(http.time, 'sleep', side_effect=self.advance))

    def advance(self, seconds):
        self.clock.return_value += seconds

    def reply(self, status, **headers):
        raw = Mock(status=status, reason='fixture', headers=headers)
        raw.read.side_effect = [b'ok', b'']
        self.pool.request.return_value = raw

    def test_last_success_exhausts_search_only_and_tree_still_waits_one_second(self):
        self.reply(200, **{'x-ratelimit-resource': 'search', 'x-ratelimit-remaining': '0',
                           'x-ratelimit-reset': '1120'})
        self.assertEqual(http.get_bytes(self.search), b'ok')
        self.assertEqual(http.github_wait('search'), 120)
        self.assertEqual(http.github_wait('core'), 1)
        with self.assertRaises(http.HostDeferred):
            http.get_bytes(self.search + '&page=2')
        self.reply(200)
        self.assertEqual(http.get_bytes(self.core), b'ok')
        self.sleep.assert_called_once_with(1)
        self.assertEqual(http.github_wait('search'), 119)
        self.assertEqual(self.pool.request.call_count, 2)
        self.advance(119)
        self.assertEqual(http.github_wait('search'), 0)
        self.reply(200)
        self.assertEqual(http.get_bytes(self.search), b'ok')
        self.sleep.assert_called_once_with(1)

    def test_primary_core_limit_keeps_search_available(self):
        self.reply(403, **{'X-RateLimit-Resource': 'core', 'X-RateLimit-Remaining': '0',
                           'X-RateLimit-Reset': '1200'})
        with self.assertRaises(HTTPError) as failed:
            http.get_bytes(self.core)
        self.assertEqual(failed.exception.code, 403)
        self.assertEqual(http.github_wait('core'), 200)
        self.assertEqual(http.github_wait('search'), 1)
        self.reply(200)
        self.assertEqual(http.get_bytes(self.search), b'ok')
        self.sleep.assert_called_once_with(1)
        with self.assertRaises(http.HostDeferred):
            http.get_bytes(self.core)
        self.assertEqual(self.pool.request.call_count, 2)

    def test_retry_after_or_unclear_resource_defers_both_quotas(self):
        self.reply(200, **{'X-RateLimit-Remaining': '0', 'X-RateLimit-Reset': '1120'})
        self.assertEqual(http.get_bytes(self.core), b'ok')
        self.assertEqual(http.github_wait('search'), 120)
        self.advance(120)
        for extra in ({'X-RateLimit-Resource': 'core', 'Retry-After': '180'},
                      {}, {'X-RateLimit-Resource': 'search'}):
            with self.subTest(headers=extra):
                reset = str(int(self.clock.return_value) + 120)
                self.reply(403, **{'X-RateLimit-Remaining': '0', 'X-RateLimit-Reset': reset, **extra})
                with self.assertRaises(HTTPError) as failed:
                    http.get_bytes(self.core)
                self.assertEqual(failed.exception.code, 403)
                wait = 180 if 'Retry-After' in extra else 120
                for resource in ('search', 'core'):
                    self.assertEqual(http.github_wait(resource), wait)
                with self.assertRaises(http.HostDeferred):
                    http.get_bytes(self.search)
                self.advance(wait)
        self.sleep.assert_not_called()
        self.assertEqual(self.pool.request.call_count, 4)
