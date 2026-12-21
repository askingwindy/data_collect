"""Transport and queue faults. Synthetic responses only, no public network."""
import io
import json
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
import os
import signal
import threading
import time
import unittest
from email.message import Message
from email.utils import formatdate
from http.client import IncompleteRead
from unittest.mock import Mock, patch
from urllib.error import HTTPError, URLError

from datacollect import http_client as http
from datacollect.__main__ import main
from datacollect.pipeline import run, register_manifest, FIELDS
from datacollect.store import Store, TaskOwnershipError


def error(code, **headers):
    exc = HTTPError('https://example.invalid', code, 'fixture', headers, None)
    exc.close()
    return exc


def body(url, data, length=None):
    stream = io.BytesIO(data)
    stream.status, stream.url, stream.headers = 200, url, Message()
    stream.headers['Content-Type'] = 'text/plain'
    stream.headers['Content-Length'] = str(len(data) if length is None else length)
    return stream


class TransportTests(unittest.TestCase):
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
        with (patch('sys.argv', ['datacollect', 'run', '--continuous']),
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

    def register(self, key, *, archive=False):
        if archive:
            prefix = f'https://codeload.github.com/{self.project}/tar.gz/' + 'a' * 40 + '#'
            source, witness = prefix + key, prefix + 'LICENSE'
        else:
            source = f'https://raw.githubusercontent.com/{self.project}/main/{key}'
            witness = f'https://github.com/{self.project}/blob/main/LICENSE'
        return self.db.register(dict(channel='GitHub', project=self.project, kind='code', native_key=key,
                                     url=source, rights_url=witness, primary_language='Python', domain='Test',
                                     type='fixture', expected_bytes=4))

    def due(self, item):
        self.db.execute('UPDATE data_candidate SET next_run_at=NOW(6) WHERE item_id=%s', (item,))

    def history(self, item):
        return self.db.query('SELECT * FROM data_collection_attempt WHERE item_id=%s ORDER BY attempt_id', (item,))

    def test_temporary_transfer_failure_permanent_origin_conflict_and_rights_bytes(self):
        one, two, three = [self.register(k) for k in ('a.py', 'b.py', 'c.py')]
        def serve(url, redirect):
            if url.endswith('b.py'):
                raise error(404)
            if url.endswith('c.py'):
                return body(url, b'bad')
            if url.endswith('LICENSE'):
                return body(url, b'part', 10)
            return body(url, b'a=1\n')
        with patch('datacollect.pipeline.open_native', side_effect=serve):
            results = run(self.db, [one, two, three], 'worker', self.counter, once=True)
            self.assertEqual(results[0]['status'], 'queued')
            self.assertIsNone(self.db.claim([one], 'early'))
            self.assertEqual(self.history(one)[0]['outcome'], 'failed')
            self.assertEqual(self.history(one)[0]['rights_bytes_in'], 4)
            self.assertEqual(self.history(one)[0]['rights_requests'], 1)
            results = run(self.db, [two, three], 'worker', self.counter)
            self.assertEqual([r['status'] for r in results], ['failed', 'failed'])
        self.due(one)
        with patch('datacollect.pipeline.open_native', side_effect=lambda url, _: body(url, b'a=1\n')):
            run(self.db, [one], 'worker', self.counter)
        self.assertEqual([r['outcome'] for r in self.history(one)], ['failed', 'rejected'])

    def test_host_cooldown_without_request_preserves_all_three_network_attempts(self):
        item = self.register('paused.py')
        with (patch.object(http, '_next', {'raw.githubusercontent.com': time.monotonic() + 600}),
              patch.object(http, '_pool') as pool):
            run(self.db, [item], 'worker', self.counter)
            pool.return_value.request.assert_not_called()
        self.assertEqual(self.history(item)[0]['requests'], 0)
        self.assertEqual(self.history(item)[0]['outcome'], 'deferred')
        with patch('datacollect.pipeline.open_native', side_effect=TimeoutError()) as opened:
            for expected in ('queued', 'queued', 'failed'):
                self.due(item)
                run(self.db, [item], 'worker', self.counter, once=True)
                self.assertEqual(self.db.items([item])[0]['status'], expected)
        self.assertEqual(opened.call_count, 3)
        self.assertEqual(len(self.history(item)), 4)

    def test_init_rejects_missing_due_column_before_any_ddl(self):
        old_schema = [dict(TABLE_NAME=name, TABLE_TYPE='BASE TABLE', ENGINE='InnoDB', queue_ready=0)
                      for name in self.db.named_tables()]
        with (patch.object(self.db, 'query', return_value=old_schema), patch.object(self.db, 'execute') as ddl,
              self.assertRaisesRegex(ValueError, 'next_run_at')):
            self.db.init()
        ddl.assert_not_called()

    def test_auto_archive_bound_requeues_same_ids_as_raw_and_preserves_failure(self):
        from datacollect.discovery import transport_change
        from datacollect.supply_feeder import ledger
        import csv
        path = Path(self.enterContext(TemporaryDirectory())) / 'manifest.csv'
        prefix = f'https://codeload.github.com/{self.project}/tar.gz/' + 'a' * 40
        sources = [dict(channel='GitHub', project=self.project, kind='code', native_key=f'{i}.py',
                        url=f'{prefix}#{i}.py', rights_url=prefix+'#LICENSE', primary_language='Python',
                        domain='Test', type='完整源码', expected_bytes=4) for i in range(3)]
        with path.open('w', newline='') as f:
            writer = csv.DictWriter(f, fieldnames=FIELDS)
            writer.writeheader()
            writer.writerows(sources)
        ids, errors = register_manifest(self.db, path, api_archives={prefix})
        self.assertFalse(errors)
        with patch('datacollect.pipeline.archive_download',
                   side_effect=ValueError('Compressed archive exceeds the transport bound')) as archive:
            run(self.db, ids, 'worker', self.counter, once=True)
            archive.assert_called_once()
        for old, row in zip(sources, self.db.items(ids), strict=True):
            self.assertEqual(row['status'], 'queued')
            self.assertEqual(self.history(row['item_id'])[0]['outcome'], 'failed')
            proof, = self.db.query("SELECT reason FROM data_review WHERE item_id=%s AND check_name='origin_transport'",
                                   (row['item_id'],))
            self.assertTrue(transport_change(old, row, json.loads(proof['reason'])))
        self.assertEqual(register_manifest(self.db, path, api_archives={prefix}), (ids, []))
        bad = set()
        ledger(self.db, oversized=bad)
        self.assertIn(prefix, bad)
        self.assertEqual(register_manifest(self.db, path), (ids, []))
        with patch('datacollect.pipeline.open_native',
                   side_effect=lambda url, redirect: body(url, b'a=1\n' if url.endswith('.py') else b'LICENSE')):
            run(self.db, ids, 'fallback-worker', self.counter)
        for item in ids:
            self.assertEqual([a['outcome'] for a in self.history(item)], ['failed', 'rejected'])
        self.assertTrue(all(r['raw_location'] and r['rights_location'] for r in self.db.items(ids)))

    def test_archive_listing_never_silently_switches_to_raw(self):
        item = self.register('native.py', archive=True)
        with patch('datacollect.pipeline.archive_download', return_value=({}, {})):
            run(self.db, [item], 'worker', self.counter, once=True)
        row, = self.db.items([item])
        self.assertEqual(row['status'], 'failed')
        self.assertTrue(row['url'].startswith('https://codeload.github.com/'))

    def test_unscoped_claim_rotates_preexisting_sources_without_splitting_archive(self):
        # Replenishing a deep queue must respect the next repository's turn
        # as well as older files from the same repository.
        stock = [self.register(f'old-{n}.py') for n in range(14)]
        original = self.project
        self.project += '-other'
        c = self.register('third.py', archive=True)
        d = self.register('last.py', archive=True)
        sources = {r['source_id'] for r in self.db.items([*stock, c, d])}
        real_query = self.db.query
        def isolated(sql, args=()):
            if sql.startswith('SELECT source_id, MIN(item_id)'):
                sql = sql.replace(' GROUP BY', ' AND source_id IN (%s,%s) GROUP BY')
                args = tuple(sources)
            return real_query(sql,args)
        with patch.object(self.db, 'query', side_effect=isolated):
            first, = self.db.claim_batch(None, 'round-robin')
            self.assertEqual(first['item_id'], stock[0])
            self.project = original
            newcomer = self.register('new.py')
            self.db.finish(first, 'rejected', 'fixture')
            for expected in [[c, d]] + [[item] for item in stock[1:] + [newcomer]]:
                got = self.db.claim_batch(None, 'round-robin')
                self.assertEqual([r['item_id'] for r in got], expected)
                for row in got:
                    self.db.finish(row, 'rejected', 'fixture')

    def test_expired_archive_is_taken_over_whole_by_one_of_two_workers(self):
        ids = [self.register(f'pack-{n}.py', archive=True) for n in range(16)]
        original = self.db.claim_batch(ids, 'expired')
        self.assertEqual([r['item_id'] for r in original], ids)
        self.db.execute('UPDATE data_candidate SET lease_until=NOW(6)-INTERVAL 1 SECOND '
                        'WHERE item_id IN %s', (ids,))
        ready = threading.Barrier(2)

        def resume(worker):
            with closing(Store()) as db:
                ready.wait(timeout=5)
                return db.claim_batch(ids, worker)

        with ThreadPoolExecutor(max_workers=2) as pool:
            groups = list(pool.map(resume, ('left', 'right')))
        self.assertEqual(sorted(map(len, groups)), [0, len(ids)])
        resumed = groups[0] or groups[1]
        self.assertEqual([row['item_id'] for row in resumed], ids)
        with self.assertRaises(TaskOwnershipError):
            self.db.finish(original[0], 'failed', 'stale writer')
        for row in resumed:
            self.db.finish(row, 'rejected', 'fixture')
            self.assertEqual([a['outcome'] for a in self.history(row['item_id'])],
                             ['interrupted', 'rejected'])

    def test_archive_one_request_one_deadline_and_retry_ceiling(self):
        ids = [self.register(key, archive=True) for key in ('one.py', 'two.py')]
        with patch('datacollect.pipeline.open_native', side_effect=error(429, **{'Retry-After': '180'})) as opened:
            for n in range(http.MAX_ATTEMPTS):
                results = run(self.db, ids, 'worker', self.counter)
                self.assertEqual(len(results), 2)
                rows = self.db.items(ids)
                self.assertEqual(rows[0]['next_run_at'], rows[1]['next_run_at'])
                self.assertEqual(rows[0]['status'], 'queued' if n < http.MAX_ATTEMPTS - 1 else 'failed')
                self.assertIsNone(self.db.claim(ids, 'early'))
                for item in ids:
                    self.due(item)
            self.assertEqual(opened.call_count, http.MAX_ATTEMPTS)
        for item, requests in zip(ids, (1, 0)):
            history = self.history(item)
            self.assertEqual(len(history), http.MAX_ATTEMPTS)
            self.assertTrue(all(a['requests'] == requests and a['outcome'] == 'failed' for a in history))
            self.assertTrue(all('429' in a['reason'] for a in history))

    def test_expired_work_ignores_future_due_time_and_late_failure(self):
        item = self.register('stale.py')
        old = self.db.claim([item], 'worker')
        self.db.execute('UPDATE data_candidate SET lease_until=NOW(6)-INTERVAL 1 MINUTE,'
                        'next_run_at=NOW(6)+INTERVAL 1 DAY WHERE item_id=%s', (item,))
        new = self.db.claim([item], 'worker')
        self.assertEqual(self.db.fail_downloads([old], 'late timeout', {item: 30}), {item})
        with self.assertRaises(TaskOwnershipError):
            self.db.finish(old, 'failed', 'late')
        self.db.finish(new, 'failed', 'new owner')
        self.assertEqual([r['outcome'] for r in self.history(item)], ['interrupted', 'failed'])

    def test_stop_finishes_active_object_and_does_not_claim_next(self):
        ids = [self.register(k) for k in ('first.py', 'last.py')]
        stop = threading.Event()
        def fetching(*args):
            stop.set()
            return b'a=1\n', b'fixture', {}
        run(self.db, ids, 'worker', self.counter, fetcher=fetching, stop=stop)
        self.assertEqual([r['status'] for r in self.db.items(ids)], ['rejected', 'queued'])
        self.db.finish(self.db.claim([ids[1]], 'cleanup'), 'rejected', 'synthetic fixture')
