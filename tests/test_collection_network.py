"""Transport and queue faults. Synthetic responses only, no public network."""
import json
import os
import signal
import ssl
import threading
import time
import unittest
from email.utils import formatdate
from http.client import IncompleteRead
from unittest.mock import Mock, patch
from urllib.error import HTTPError, URLError

import urllib3

from datacollect import http_client as http
from datacollect.__main__ import main
from datacollect.pipeline import run
from datacollect.github_native import candidate
from tests.assembly_fixtures import independent_commit, material
from datacollect.store import Store, TaskOwnershipError


def error(code, **headers):
    exc = HTTPError('https://example.invalid', code, 'fixture', headers, None)
    exc.close()
    return exc


class TransportTests(unittest.TestCase):
    def test_tls_eof_retries_within_budget_but_certificate_errors_stop(self):
        wrapped = urllib3.exceptions.SSLError
        eof = ssl.SSLEOFError(8, 'EOF occurred in violation of protocol')
        abrupt = ssl.SSLError(1, 'handshake aborted')
        abrupt.reason = 'UNEXPECTED_EOF_WHILE_READING'
        for exc in (eof, wrapped(eof), wrapped(abrupt), URLError(eof)):
            self.assertEqual([http.retry_delay(exc, n) for n in (1, 2, 3, 4, 5)], [1, 2, 4, 8, None])
        for exc in (ssl.SSLCertVerificationError(), ssl.SSLError(1, 'protocol'), wrapped('bad tls')):
            self.assertIsNone(http.retry_delay(wrapped(exc), 1))

    def test_short_graphql_wait_is_interruptible_before_network_claim(self):
        store, stop = Mock(), threading.Event()
        store.claim_batch.return_value = []
        with (patch('datacollect.pipeline.github_wait', return_value=50),
              patch.object(stop, 'wait', side_effect=lambda seconds: stop.set()) as wait):
            self.assertEqual(run(store, None, 'worker', None, once=True, stop=stop), [])
        store.claim_batch.assert_called_once_with(None, 'worker', bundle=True, local_only=True, pr_limit=1)
        wait.assert_called_once()

    def test_retry_classification_and_http_dates(self):
        with patch.object(http.time, 'time', return_value=1000):
            cases = [(error(403), None), (error(404, **{'Retry-After': '5'}), None),
                     (error(403, **{'X-RateLimit-Remaining': '0', 'X-RateLimit-Reset': '1010'}), 10),
                     (error(403, **{'Retry-After': 'invalid'}), None),
                     (error(429, **{'Retry-After': formatdate(1020, usegmt=True)}), 20),
                     (error(502), 2), (error(503), 2), (URLError(TimeoutError()), 2),
                     (ConnectionResetError(), 2), (IncompleteRead(b''), 2), (ValueError(), None)]
            for exc, expected in cases:
                with self.subTest(exc=exc):
                    self.assertEqual(http.retry_delay(exc, 2), expected)
                    self.assertIsNone(http.retry_delay(exc, http.MAX_ATTEMPTS))

    def test_host_pacing_pool_credential_scope_and_no_hidden_retry(self):
        api, raw = 'https://api.github.com/repos/example/project', 'https://raw.githubusercontent.com/a'
        def response(code, headers):
            r = Mock(status=code, headers=headers, reason='fixture')
            r.read.side_effect = [b'ok', b'']
            return r
        clock = [1.]
        def sleep(delay):
            clock[0] += delay
        pool = Mock()
        pool.request.side_effect = [response(429, {'Retry-After': '4'}), response(200, {}),
                                    response(200, {}), response(200, {})]
        with (patch.object(http, '_next', {}), patch.object(http, 'proxy_bypass', return_value=True),
              patch.object(http, '_totals', dict(requests=0, bytes_in=0)),
              patch.object(http, '_pool', return_value=pool),
              patch.object(http.time, 'monotonic', side_effect=lambda: clock[0]),
              patch.object(http.time, 'sleep', side_effect=sleep),
              patch.dict(os.environ, DATACOLLECT_HTTP_INTERVAL='2', DATACOLLECT_GITHUB_TOKEN='fixture')):
            self.assertEqual(http.get_bytes(api), b'ok')
            self.assertEqual(http.get_bytes(raw), b'ok')
            self.assertEqual(clock[0], 5)
            self.assertEqual(http.get_bytes(raw), b'ok')
            self.assertEqual(clock[0], 7)
            self.assertEqual(http.stats(), dict(requests=4, bytes_in=6))
            for index, call in enumerate(pool.request.call_args_list):
                self.assertEqual(call.args[0], 'GET')
                self.assertFalse(call.kwargs['redirect'])
                self.assertFalse(call.kwargs['retries'])
                self.assertEqual('Authorization' in call.kwargs['headers'], index < 2)
        self.assertIs(http._pool(None), http._pool(None))

    def test_term_stops_continuous_claim_and_restores_handler(self):
        previous = signal.getsignal(signal.SIGTERM)
        def work(*args, **kwargs):
            signal.raise_signal(signal.SIGTERM)
            self.assertTrue(kwargs['stop'].is_set())
            return [object()]
        with (patch.dict(os.environ, DATACOLLECT_MERGED_BEFORE='2026-01-01T00:00:00Z'),
              patch('sys.argv', ['datacollect', 'run', '--continuous']),
              patch('datacollect.__main__.Store'), patch('datacollect.__main__.CounterTokens'),
              patch('datacollect.__main__.run', side_effect=work) as worker):
            main()
            worker.assert_called_once()
        self.assertEqual(signal.getsignal(signal.SIGTERM), previous)


@unittest.skipUnless(os.getenv('DATACOLLECT_MYSQL_TESTS') == '1' and
                     os.getenv('DATACOLLECT_DB_NAME') == 'datacollect_engine_test', 'Isolated MySQL only')
class RetryTests(unittest.TestCase):
    def setUp(self):
        self.db = Store()
        self.addCleanup(self.db.close)
        self.db.init()
        self.project = f'fixture/network-{time.time_ns()}'
        self.counter = Mock()
        self.counter.count.return_value = 1
        self.enterContext(patch('builtins.print'))

    def register(self, key):
        return self.db.register(candidate(self.project + key, independent_commit(self.project + key)))

    def due(self, item):
        self.db.execute('UPDATE data_candidate SET next_run_at=NOW(6) WHERE item_id=%s', (item,))

    def history(self, item):
        return self.db.query('SELECT * FROM data_collection_attempt WHERE item_id=%s ORDER BY attempt_id', (item,))

    def test_single_attempt_recovered_on_same_node_keeps_valid_siblings(self):
        ids = self.db.register_group([candidate(self.project, number=n) for n in range(1, 4)])
        fresh = []
        def collect(store, row):
            if row['item_id'] == ids[0]:
                store.retry(ids[1], 'confirmed stopped', worker='worker', attempt=1)
                fresh.append(store.claim([ids[1]], 'worker'))
            raise ValueError('fixture')
        with (patch('datacollect.pipeline.github_wait', return_value=0),
              patch('datacollect.pipeline.prefetch_details'),
              patch('datacollect.pipeline.collect', side_effect=collect) as opened):
            results = run(self.db, ids, 'worker', self.counter, once=True)
        self.assertEqual([c.args[1]['item_id'] for c in opened.call_args_list], [ids[0], ids[2]])
        self.assertEqual([r['status'] for r in results], ['failed', 'superseded', 'failed'])
        self.db.finish(fresh[0], 'rejected', 'fixture')

    def test_stop_finishes_active_object_and_does_not_claim_next(self):
        ids = [self.register(k) for k in ('first.py', 'last.py')]
        stop = threading.Event()
        def fetching(*args):
            stop.set()
            data = material(project=args[1]['project'], sha=independent_commit(args[1]['project']))
            return json.dumps(data).encode(), b'fixture', dict(sha=data['sha'], license_path='LICENSE')
        run(self.db, ids, 'worker', self.counter, fetcher=fetching, stop=stop)
        self.assertEqual([r['status'] for r in self.db.items(ids)], ['rejected', 'queued'])
        self.db.finish(self.db.claim([ids[1]], 'cleanup'), 'rejected', 'synthetic fixture')
