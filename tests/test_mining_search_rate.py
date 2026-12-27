"""Offline repository-search throttle, terminal-response and quota regressions."""
from datetime import datetime, timezone
from email.message import Message
from io import BytesIO
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
from urllib.error import HTTPError

import urllib3

from datacollect import github_auth, github_native, http_client
from scripts import mining_daemon as daemon


URL = 'https://api.github.com/graphql'


def page():
    return dict(search=dict(repositoryCount=0, nodes=[],
                            pageInfo=dict(hasNextPage=False, endCursor=None)))


class SearchRateTests(unittest.TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.log = Path(self.temp.name) / 'search.jsonl'
        self.env = patch.dict(os.environ, {
            'DATACOLLECT_HTTP_PACE_DIR': str(Path(self.temp.name) / 'pace'),
        })
        self.env.start()
        self.addCleanup(self.env.stop)
        self.stop = {'stop': False}

    def fetch(self, size=50):
        return daemon._fetch_search_page('stars:>=0', 'saved-cursor', size, self.stop, self.log)

    def test_http_throttle_keeps_longest_deadline_without_retry_or_halving(self):
        headers = {'Retry-After': '120', 'X-RateLimit-Remaining': '0', 'X-RateLimit-Reset': '1900'}
        for code in (403, 429):
            with self.subTest(code=code):
                error = HTTPError(URL, code, 'rate limited', headers, None)
                self.addCleanup(error.close)
                error.retry_after = 300
                with patch.object(daemon, 'graphql', side_effect=error) as query, \
                        patch.object(http_client.time, 'time', return_value=1000), \
                        patch.object(daemon, 'sleep_interruptible') as sleep:
                    with self.assertRaises(daemon.HostDeferred) as raised:
                        self.fetch()
                self.assertEqual(raised.exception.retry_after, 900)
                self.assertFalse(raised.exception.no_request)
                self.assertEqual(query.call_count, 1)
                self.assertEqual(query.call_args.kwargs['after'], 'saved-cursor')
                sleep.assert_not_called()

    def test_http_date_retry_after_and_explicit_transport_delay_are_both_honored(self):
        headers = {'Retry-After': 'Thu, 01 Jan 1970 00:30:00 GMT'}
        error = HTTPError(URL, 429, 'Too Many Requests', headers, None)
        self.addCleanup(error.close)
        error.retry_after = 1200
        with patch.object(daemon, 'graphql', side_effect=error), \
                patch.object(http_client.time, 'time', return_value=1000):
            with self.assertRaises(daemon.HostDeferred) as raised:
                self.fetch()
        self.assertEqual(raised.exception.retry_after, 1200)

    def test_secondary_message_only_403_defers(self):
        error = HTTPError(URL, 403, 'Forbidden', {},
                          BytesIO(json.dumps({'message': 'You have exceeded a secondary rate limit.'}).encode()))
        self.addCleanup(error.close)
        with patch.object(daemon, 'graphql', side_effect=error) as query, \
                patch.object(daemon, 'sleep_interruptible') as sleep:
            with self.assertRaises(daemon.HostDeferred) as raised:
                self.fetch()
        self.assertEqual(raised.exception.retry_after, 60)
        self.assertEqual(query.call_count, 1)
        sleep.assert_not_called()

    def test_permission_and_other_terminal_errors_do_not_retry_or_shrink(self):
        for code in (401, 403, 404, 422):
            with self.subTest(code=code):
                error = HTTPError(URL, code, 'Resource not accessible: timed out', {},
                                  BytesIO(b'{"message":"Resource not accessible by integration"}'))
                self.addCleanup(error.close)
                with patch.object(daemon, 'graphql', side_effect=error) as query, \
                        patch.object(daemon, 'sleep_interruptible') as sleep:
                    with self.assertRaises(HTTPError) as raised:
                        self.fetch()
                self.assertIs(raised.exception, error)
                self.assertEqual(query.call_count, 1)
                sleep.assert_not_called()

    def test_http_200_rate_limited_body_defers_without_second_request(self):
        class Response:
            headers = Message()

            def __enter__(self):
                return self

            def __exit__(self, *_args):
                pass

            def read(self):
                return json.dumps(dict(data=dict(rateLimit=dict(cost=1, remaining=4000,
                    resetAt=datetime.fromtimestamp(2000, timezone.utc).isoformat())),
                    errors=[dict(type='RATE_LIMITED', message='secondary rate limit')])).encode()

        response = Response()
        response.headers['Retry-After'] = '180'
        with patch.object(daemon, 'graphql', wraps=github_native.graphql) as query, \
                patch.object(github_auth, 'has_credentials', return_value=True), \
                patch.object(github_native.Opener, 'open', return_value=response) as opener, \
                patch.object(http_client, '_host_delay', return_value=0), \
                patch.object(daemon, 'sleep_interruptible') as sleep:
            with self.assertRaises(daemon.HostDeferred) as raised:
                self.fetch()
        self.assertEqual(raised.exception.retry_after, 180)
        self.assertEqual(query.call_count, 1)
        self.assertEqual(opener.call_count, 1)
        sleep.assert_not_called()

    def test_existing_deferral_is_preserved(self):
        error = daemon.HostDeferred(URL, 700)
        with patch.object(daemon, 'graphql', side_effect=error) as query:
            with self.assertRaises(daemon.HostDeferred) as raised:
                self.fetch()
        self.assertIs(raised.exception, error)
        self.assertEqual(query.call_count, 1)

    def test_primary_body_exhaustion_uses_another_subject_with_same_page_inputs(self):
        error = HTTPError(URL, 429, 'GraphQL primary exhausted', {}, None)
        self.addCleanup(error.close)
        error.primary_exhausted = True
        error.retry_after = 900
        quota = dict(remaining=3000, reset=2000, ready_tokens=1, pool_size=2)
        with http_client.mining_graphql_limits(200), \
                patch.object(github_auth, 'mining_quota', return_value=quota) as shared, \
                patch.object(daemon, 'graphql', side_effect=[error, page()]) as query, \
                patch.object(daemon, 'sleep_interruptible') as sleep:
            self.fetch()
        self.assertEqual(query.call_count, 2)
        self.assertEqual(query.call_args_list[0], query.call_args_list[1])
        shared.assert_called_once_with(quota_floor=200)
        sleep.assert_not_called()

    def test_primary_switching_is_bounded_and_does_not_apply_to_secondary_or_retry_after(self):
        for primary, headers, ready, expected in ((True, {}, 1, 2), (True, {}, 0, 1),
                                                (False, {}, 1, 1),
                                                (True, {'Retry-After': '300'}, 1, 1)):
            with self.subTest(primary=primary, headers=headers, ready=ready):
                error = HTTPError(URL, 429, 'GraphQL rate limited', headers, None)
                self.addCleanup(error.close)
                error.primary_exhausted = primary
                error.retry_after = 900
                quota = dict(remaining=3000 if ready else 0, reset=2000,
                             ready_tokens=ready, pool_size=2)
                with patch.object(github_auth, 'mining_quota', return_value=quota), \
                        patch.object(daemon, 'graphql', side_effect=error) as query:
                    with self.assertRaises(daemon.HostDeferred):
                        self.fetch()
                self.assertEqual(query.call_count, expected)
                self.assertTrue(all(c.kwargs['first'] == 50 for c in query.call_args_list))

    def test_successful_page_and_next_cursor_survive_later_throttle(self):
        first = dict(search=dict(repositoryCount=2, nodes=[dict(nameWithOwner='org/kept')],
                                 pageInfo=dict(hasNextPage=True, endCursor='next-page')))
        part = dict(tier=4, stars='stars:1..1', size='1..1', license=None,
                    start='2026-12-27', end='2026-12-27', cursor=None, fetched=0)
        error = HTTPError(URL, 429, 'Too Many Requests', {'Retry-After': '360'}, None)
        self.addCleanup(error.close)
        with patch.object(daemon, 'graphql', side_effect=[first, error]) as query:
            turn = daemon._run_search_slice_turn(part, 50, 3, self.stop, self.log)
        self.assertEqual(query.call_count, 2)
        self.assertEqual(turn['pages'], 1)
        self.assertEqual([node['nameWithOwner'] for node, _ in turn['nodes']], ['org/kept'])
        self.assertEqual(turn['next_slices'][0]['cursor'], 'next-page')
        self.assertEqual(turn['next_slices'][0]['fetched'], 1)
        self.assertFalse(turn['completed'])
        self.assertEqual(turn['deferred_exc'].retry_after, 360)

    def test_stopped_transport_is_not_retried(self):
        with patch.object(daemon, 'graphql', side_effect=http_client.MiningStopped('stopped')) as query, \
                patch.object(daemon, 'sleep_interruptible') as sleep:
            with self.assertRaises(KeyboardInterrupt):
                self.fetch()
        self.assertEqual(query.call_count, 1)
        sleep.assert_not_called()

    def test_timeouts_and_server_errors_keep_cursor_when_shrinking(self):
        for error in (TimeoutError('timed out'), urllib3.exceptions.ReadTimeoutError(None, URL, 'Read timed out'),
                      HTTPError(URL, 500, 'server error', {}, None),
                      HTTPError(URL, 502, 'Bad Gateway', {}, None),
                      HTTPError(URL, 503, 'Unavailable', {}, None),
                      HTTPError(URL, 504, 'Gateway Timeout', {}, None)):
            if isinstance(error, HTTPError):
                self.addCleanup(error.close)
            with self.subTest(error=str(error)), \
                    patch.object(daemon, 'graphql', side_effect=[error, page()]) as query:
                result, _, _ = self.fetch()
            self.assertEqual(result, page()['search'])
            self.assertEqual([c.kwargs['first'] for c in query.call_args_list], [50, 25])
            self.assertTrue(all(c.kwargs['after'] == 'saved-cursor' for c in query.call_args_list))

    def test_malformed_search_is_never_returned_as_empty_finished_page(self):
        malformed = [None, {}, {'search': None}, {'search': {}},
                     {'search': dict(repositoryCount=0, nodes=[])},
                     {'search': dict(repositoryCount=0, nodes=[], pageInfo={})},
                     {'search': dict(repositoryCount='0', nodes=[], pageInfo={'hasNextPage': False})},
                     {'search': dict(repositoryCount=0, nodes=None, pageInfo={'hasNextPage': False})},
                     {'search': dict(repositoryCount=1, nodes=[None], pageInfo={'hasNextPage': False})},
                     {'search': dict(repositoryCount=1, nodes=[{}], pageInfo={'hasNextPage': False})}]
        for response in malformed:
            with self.subTest(response=response), \
                    patch.object(daemon, 'graphql', return_value=response) as query, \
                    patch.object(daemon, 'sleep_interruptible') as sleep:
                with self.assertRaisesRegex(ValueError, 'malformed repository search'):
                    self.fetch()
            self.assertEqual(query.call_count, 1)
            sleep.assert_not_called()

    def test_quota_reuses_shared_state_and_passes_floor_without_rest(self):
        quota = dict(remaining=3000, reset=2000, ready_tokens=2, pool_size=3)
        with patch.object(github_auth, 'mining_quota', return_value=quota) as shared, \
                patch.object(daemon, 'get_bytes', side_effect=AssertionError('no REST probe')):
            self.assertIs(daemon.graphql_quota(self.stop, self.log, quota_floor=200), quota)
        shared.assert_called_once_with(quota_floor=200)

    def test_quota_unknown_and_no_credentials_remain_distinct(self):
        unknown = dict(remaining=None, reset=None, ready_tokens=1, pool_size=1)
        for quota in (unknown, None):
            with self.subTest(quota=quota), patch.object(github_auth, 'mining_quota', return_value=quota):
                self.assertIs(daemon.graphql_quota(self.stop), quota)

    def test_archive_single_probe_fills_shared_state_only_when_unknown(self):
        unknown = dict(remaining=None, reset=None, ready_tokens=1, pool_size=1)
        known = dict(remaining=4000, reset=2000, ready_tokens=1, pool_size=1)
        raw = json.dumps(dict(resources=dict(graphql=dict(remaining=4000, reset=2000)))).encode()
        with patch.dict(os.environ, {'DATACOLLECT_GITHUB_TOKEN': 'offline-fake-token',
                                     'DATACOLLECT_GITHUB_TOKENS_FILE': ''}), \
                patch.object(http_client, 'graphql_quota', return_value={}), \
                patch.object(github_auth, 'mining_quota', side_effect=[unknown, known, known]), \
                patch.object(github_auth, 'observe_token_state') as observe, \
                patch.object(daemon, 'get_bytes', return_value=raw) as rest:
            self.assertIs(daemon.graphql_quota(self.stop, probe_single=True), known)
            self.assertIs(daemon.graphql_quota(self.stop, probe_single=True), known)
        rest.assert_called_once_with('https://api.github.com/rate_limit')
        observe.assert_called_once_with('default', resource='graphql', remaining=4000, reset_at=2000.0)

    def test_archive_probe_honors_existing_shared_cooldown(self):
        cooling = dict(remaining=0, reset=2000, ready_tokens=0, pool_size=1)
        with patch.dict(os.environ, {'DATACOLLECT_GITHUB_TOKEN': 'offline-fake-token',
                                     'DATACOLLECT_GITHUB_TOKENS_FILE': ''}), \
                patch.object(http_client, 'graphql_quota', return_value={}), \
                patch.object(github_auth, 'mining_quota', return_value=cooling), \
                patch.object(daemon, 'get_bytes', side_effect=AssertionError('must not bypass cooldown')):
            self.assertIs(daemon.graphql_quota(self.stop, probe_single=True), cooling)

    def test_archive_ordinary_transport_observation_keeps_floor_current(self):
        latest = dict(remaining=200, resetAt='1970-01-01T00:33:20+00:00')
        cooling = dict(remaining=0, reset=2000, ready_tokens=0, pool_size=1)
        with patch.dict(os.environ, {'DATACOLLECT_GITHUB_TOKEN': 'offline-fake-token',
                                     'DATACOLLECT_GITHUB_TOKENS_FILE': ''}), \
                patch.object(http_client, 'graphql_quota', return_value=latest), \
                patch.object(daemon.time, 'time', return_value=1000), \
                patch.object(github_auth, 'observe_token_state') as observe, \
                patch.object(github_auth, 'mining_quota', return_value=cooling) as shared:
            self.assertIs(daemon.graphql_quota(self.stop, quota_floor=200, probe_single=True), cooling)
        observe.assert_called_once_with('default', resource='graphql', remaining=200, reset_at=2000.0)
        shared.assert_called_once_with(quota_floor=200)


if __name__ == '__main__':
    unittest.main()
