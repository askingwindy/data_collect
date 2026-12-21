"""Offline HTTP and quota classification tests; never send a GitHub request."""
from email.message import Message
import json
import os
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from urllib.error import HTTPError

from datacollect import github_native, http_client


class GraphQLLimits(unittest.TestCase):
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
