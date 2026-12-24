"""Offline HTTP and quota classification tests; never send a GitHub request."""
from email.message import Message
import json
import os
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.request import Request

from datacollect import github_native, http_client


class GraphQLLimits(unittest.TestCase):
    def test_headerless_403_retries_explicit_throttle_only_and_shares_cooldown(self):
        for body, delay in ((b'{"message":"You have exceeded a secondary rate limit."}', 60),
                            (b'{"errors":[{"type":"RATE_LIMITED"}]}', 60),
                            (b'{"message":"Resource not accessible by integration"}', None),
                            (b'Forbidden', None)):
            with (self.subTest(body=body), patch.object(http_client, '_next', {}),
                  patch.object(http_client, '_host_secondary_strikes', {}),
                  patch.object(http_client.os, 'getenv', side_effect=lambda key, default=None: default),
                  patch.object(http_client, 'proxy_bypass', return_value=True),
                  patch.object(http_client, '_pool') as pool):
                raw = pool.return_value.request.return_value
                raw.status, raw.headers, raw.reason = 403, {}, 'Forbidden'
                raw.read.return_value = body
                with self.assertRaises(HTTPError) as caught:
                    http_client.Opener(None).open(Request('https://api.github.com/graphql'), timeout=5)
                self.assertEqual(caught.exception.code, 403)
                self.assertEqual(http_client.retry_delay(caught.exception, 1), delay)
                self.assertEqual(http_client.github_wait('graphql') > 0, bool(delay))
                self.assertEqual(http_client.github_wait('core') > 0, bool(delay))
                pool.return_value.request.assert_called_once()

    def test_final_point_keeps_siblings_of_a_missing_repository_and_pauses_next_page(self):
        with (patch.dict(os.environ, DATACOLLECT_GITHUB_TOKEN='fixture', DATACOLLECT_HTTP_PACE_DIR=''),
              patch.object(http_client, '_next', {}), patch.object(github_native, 'Opener') as opener):
            response = opener.return_value.open.return_value.__enter__.return_value
            response.headers = {'X-RateLimit-Remaining': '0'}
            response.read.return_value = json.dumps(dict(
                data=dict(rateLimit=dict(cost=1, remaining=0), r0=dict(id='found'), r1=dict(id='partial')),
                errors=[dict(path=['r1', 'repositoryTopics'], type='NOT_FOUND')])).encode()
            result = github_native.repository_page(['org/one', 'org/two'])
            query = json.loads(opener.return_value.open.call_args.args[0].data)['query']
            self.assertEqual(query.count(':repository(owner:'), 2)
            self.assertEqual(result, {'org/one': dict(id='found'), 'org/two': None})
            self.assertGreater(http_client.github_wait('graphql'), 0)

    def test_headerless_429_and_body_zero_without_reset_pause_new_claims(self):
        with patch.dict(os.environ, DATACOLLECT_HTTP_PACE_DIR=''), patch.object(http_client, '_next', {}) as slots:
            http_client._remember_limit('https://api.github.com/graphql', SimpleNamespace(headers={}, status=429))
            self.assertGreater(http_client.github_wait('graphql'), 0)
            slots.clear()
            http_client.record_graphql(dict(remaining=0))
            self.assertGreater(http_client.github_wait('graphql'), 0)
            self.assertEqual(http_client.github_wait('core'), 0)

    def test_primary_limit_only_pauses_graphql(self):
        headers = Message()
        headers['X-RateLimit-Resource'] = 'graphql'
        headers['X-RateLimit-Remaining'] = '0'
        headers['X-RateLimit-Reset'] = '1100'
        url = 'https://api.github.com/graphql'
        with patch.object(http_client.time, 'time', return_value=1000), patch.object(http_client, '_host_delay') as pause:
            self.assertEqual(http_client._remember_limit(url, SimpleNamespace(headers=headers, status=200)), 100)
            pause.assert_called_once_with('api.github.com.graphql', 100, cooldown=True)
        self.assertEqual(http_client._resource('https://api.github.com/search/repositories'), 'search')

    def test_graphql_body_rate_limit_is_retryable_not_incomplete(self):
        url = 'https://api.github.com/graphql'
        for error, headers, expected in [
            ({'type': 'RATE_LIMITED'}, {'X-RateLimit-Remaining': '0', 'X-RateLimit-Reset': '1120'}, 120),
            ({'message': 'You have exceeded a secondary rate limit.'}, {}, 60),
        ]:
            with self.subTest(error=error), patch.dict(os.environ, DATACOLLECT_GITHUB_TOKEN='fixture'), \
                    patch.object(github_native, 'Opener') as opener, \
                    patch.object(http_client.time, 'time', return_value=1000), patch.object(http_client, '_host_delay') as pause:
                response = opener.return_value.open.return_value.__enter__.return_value
                response.headers = Message()
                for k, v in headers.items():
                    response.headers[k] = v
                response.read.return_value = json.dumps({'errors': [error], 'data': {'partial': True}}).encode()
                with self.assertRaises(HTTPError) as caught:
                    github_native.graphql('query{viewer{login}}')
                self.assertEqual(caught.exception.url, url)
                self.assertEqual(http_client.retry_delay(caught.exception, 1), expected)
                if not headers:
                    pause.assert_called_once_with('api.github.com', 60, cooldown=True)

    def test_graphql_points_and_body_only_primary_exhaustion(self):
        with patch.dict(os.environ, DATACOLLECT_GITHUB_TOKEN='fixture'), \
                patch.object(github_native, 'Opener') as opener, \
                patch.object(http_client.time, 'time', return_value=1000), \
                patch.object(http_client, '_host_delay') as pause:
            response = opener.return_value.open.return_value.__enter__.return_value
            response.headers = Message()
            quota = dict(cost=4, remaining=0, resetAt='1970-01-01T00:18:20Z')
            response.read.return_value = json.dumps(dict(data=dict(rateLimit=quota, viewer={}))).encode()
            before = http_client.stats()['graphql_cost']
            github_native.graphql('query{viewer{login}}')
            request = opener.return_value.open.call_args.args[0]
            self.assertIn('rateLimit{cost remaining resetAt}', json.loads(request.data)['query'])
            self.assertEqual(http_client.stats()['graphql_cost'] - before, 4)
            self.assertEqual(http_client.graphql_quota(), quota)
            pause.assert_called_once_with('api.github.com.graphql', 100, cooldown=True)

    def test_graphql_reads_overlap_but_never_ignore_secondary_delay(self):
        url = 'https://api.github.com/graphql'
        with patch.dict(os.environ, DATACOLLECT_HTTP_PACE_DIR='', DATACOLLECT_GRAPHQL_INTERVAL='0'), \
                patch.object(http_client, '_next', {}), patch.object(http_client, '_wait') as sleep:
            http_client._pace(url)
            http_client._pace(url)
            sleep.assert_not_called()
            http_client._host_delay('api.github.com', 100, cooldown=True)
            with self.assertRaises(http_client.HostDeferred):
                http_client._pace(url)
