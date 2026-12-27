"""Search quota coordination uses only temporary files, fake credentials and responses."""
from datetime import datetime, timezone
import io
import json
import multiprocessing
import os
from queue import Empty
from pathlib import Path
from tempfile import TemporaryDirectory
import threading
import time
import unittest
from unittest.mock import Mock, patch
from urllib.error import HTTPError

from datacollect import github_auth as auth, github_native as gh, http_client as http

URL = 'https://api.github.com/graphql'


def _claim_points(directory, start, results):
    os.environ['DATACOLLECT_HTTP_PACE_DIR'] = directory
    os.environ['DATACOLLECT_GITHUB_TOKEN'] = 'fixture'
    os.environ.pop('DATACOLLECT_GITHUB_TOKENS_FILE', None)
    auth.reset_pool_cache()
    start.wait(5)
    results.put(auth.reserve_mining_quota('default', 100)[0])


def _search_worker(directory, start, entered, release, stop):
    os.environ.update(DATACOLLECT_HTTP_PACE_DIR=directory, DATACOLLECT_GITHUB_TOKEN='fixture',
                      DATACOLLECT_GRAPHQL_INTERVAL='0', DATACOLLECT_GRAPHQL_MAX_INFLIGHT='4')
    os.environ.pop('DATACOLLECT_GITHUB_TOKENS_FILE', None)
    auth.reset_pool_cache()
    payload = json.dumps({'data': {'rateLimit': {'cost': 1, 'remaining': 4999,
                                                'resetAt': datetime.fromtimestamp(time.time() + 3600, timezone.utc).isoformat()},
                                   'search': {'nodes': []}}}).encode()
    raw = Mock(status=200, headers={}, reason='OK')
    def read(*args):
        entered.put('request')
        release.wait(8)
        return payload
    raw.read.side_effect = read
    pool = Mock()
    pool.request.return_value = raw
    start.wait(5)
    try:
        with patch.object(http, '_pool', return_value=pool), patch.object(http, 'proxy_bypass', return_value=True):
            with http.mining_graphql_limits(100, stop.is_set):
                gh.graphql('query{search{nodes{id}}}')
    except http.MiningStopped:
        pass


class MiningGraphQLLimits(unittest.TestCase):
    def setUp(self):
        self.directory = self.enterContext(TemporaryDirectory())
        self.enterContext(patch.dict(os.environ, {
            'DATACOLLECT_HTTP_PACE_DIR': self.directory,
            'DATACOLLECT_GITHUB_TOKEN': 'fixture', 'DATACOLLECT_GITHUB_TOKENS_FILE': '',
            'DATACOLLECT_GRAPHQL_INTERVAL': '0', 'DATACOLLECT_GRAPHQL_MAX_INFLIGHT': '2',
            'DATACOLLECT_GRAPHQL_CPU_BUDGET_S': '45',
        }))
        auth.reset_pool_cache()
        self.addCleanup(auth.reset_pool_cache)
        self.enterContext(patch.object(http, '_next', {}))
        self.enterContext(patch.object(http._thread, 'token_id', None, create=True))
        self.enterContext(patch.object(http._thread, 'graphql_200_reset', None, create=True))

    def pool(self):
        filename = Path(self.directory) / 'credentials.json'
        filename.write_text(json.dumps([{'id': 'a', 'token': 'fixture-a'}, {'id': 'b', 'token': 'fixture-b'}]))
        self.enterContext(patch.dict(os.environ, DATACOLLECT_GITHUB_TOKENS_FILE=str(filename)))
        return filename

    def response(self, body, status=200, headers=None):
        raw = Mock(status=status, headers=headers or {}, reason='fixture')
        raw.read.side_effect = io.BytesIO(json.dumps(body).encode()).read
        return raw

    def request_pool(self, responses):
        pool = Mock()
        pool.request.side_effect = responses
        self.enterContext(patch.object(http, '_pool', return_value=pool))
        self.enterContext(patch.object(http, 'proxy_bypass', return_value=True))
        return pool

    def test_unknown_expired_and_no_credentials_are_distinct(self):
        self.assertEqual(auth.mining_quota(100), dict(remaining=None, reset=None, ready_tokens=1, pool_size=1))
        now = time.time()
        auth.update_token_state('default', remaining=0, reset_at=now - 1)
        self.assertEqual(auth.mining_quota(100)['ready_tokens'], 1)
        self.assertIsNone(auth.mining_quota(100)['remaining'])
        with patch.dict(os.environ, DATACOLLECT_GITHUB_TOKEN=''):
            self.assertIsNone(auth.mining_quota())

    def test_legacy_shared_state_and_maximum_not_sum(self):
        self.pool()
        now = time.time()
        path = auth._state_path('a')
        path.write_text(json.dumps(dict(remaining=250, reset_at=now + 100)))
        auth.update_token_state('b', remaining=300, reset_at=now + 200)
        self.assertEqual(auth.mining_quota(100)['remaining'], 300)
        self.assertEqual(auth.mining_quota(100)['ready_tokens'], 2)
        auth.observe_token_state('a', remaining=270, reset_at=now + 100)
        self.assertEqual(auth.read_token_state('a')['remaining'], 250)
        auth.update_token_state('a', remaining=100)
        self.assertEqual(auth.mining_quota(100)['ready_tokens'], 1)
        auth.update_token_state('b', remaining=100)
        self.assertEqual(auth.mining_quota(100)['ready_tokens'], 0)
        self.assertAlmostEqual(auth.mining_quota(100)['reset'], now + 100)

    def test_late_observation_cannot_raise_same_window_or_rollback_new_window(self):
        now = time.time()
        auth.observe_token_state('default', remaining=110, reset_at=now + 100, cost=4)
        auth.observe_token_state('default', remaining=108, reset_at=now + 100)
        auth.observe_token_state('default', remaining=109, reset_at=now + 100)
        self.assertEqual(auth.read_token_state('default')['remaining'], 108)
        self.assertTrue(auth.reserve_mining_quota('default', 104)[0])
        self.assertFalse(auth.reserve_mining_quota('default', 104)[0])
        auth.observe_token_state('default', remaining=4999, reset_at=now + 3700, cost=1)
        auth.observe_token_state('default', remaining=99, reset_at=now + 100, cost=50)
        state = auth.read_token_state('default')
        self.assertEqual((state['remaining'], state['reserve_cost']), (4999, 1))

    def test_shared_primary_reservation_is_atomic_across_real_processes(self):
        auth.observe_token_state('default', remaining=101, reset_at=time.time() + 3600)
        ctx = multiprocessing.get_context('spawn')
        start, results = ctx.Event(), ctx.Queue()
        processes = [ctx.Process(target=_claim_points, args=(self.directory, start, results)) for _ in range(5)]
        for process in processes:
            process.start()
        try:
            start.set()
            self.assertEqual(sum(results.get(timeout=8) for _ in processes), 1)
            self.assertEqual(auth.read_token_state('default')['remaining'], 100)
        finally:
            for process in processes:
                process.join(8)
                if process.is_alive():
                    process.terminate()
                    process.join()
            results.close()

    def test_unknown_probe_holds_one_slot_through_body_across_real_processes(self):
        ctx = multiprocessing.get_context('spawn')
        start, release, stop = ctx.Event(), ctx.Event(), ctx.Event()
        entered = ctx.Queue()
        processes = [ctx.Process(target=_search_worker, args=(self.directory, start, entered, release, stop)) for _ in range(3)]
        for process in processes:
            process.start()
        try:
            start.set()
            self.assertEqual(entered.get(timeout=8), 'request')
            with self.assertRaises(Empty):
                entered.get(timeout=0.6)
            self.assertEqual(auth.read_graphql_budget('default')['inflight_count'], 1)
            stop.set()
            release.set()
        finally:
            stop.set()
            release.set()
            for process in processes:
                process.join(8)
                if process.is_alive():
                    process.terminate()
                    process.join()
                self.assertEqual(process.exitcode, 0)
            entered.close()
        self.assertEqual(auth.read_graphql_budget('default')['inflight_count'], 0)
        self.assertEqual(auth.read_token_state('default')['remaining'], 4999)

    def test_http_200_limit_body_sets_cross_subject_cooldown_without_retry_after(self):
        self.pool()
        pool = self.request_pool([self.response({'errors': [{'type': 'RATE_LIMITED'}], 'data': {}})])
        with http.mining_graphql_limits(100):
            with self.assertRaises(HTTPError) as limited:
                gh.graphql('query{viewer{login}}')
            self.assertEqual(limited.exception.retry_after, 60)
            self.assertEqual(auth.mining_quota(100)['ready_tokens'], 0)
            with self.assertRaises(http.HostDeferred) as deferred:
                gh.graphql('query{viewer{login}}')
            self.assertTrue(deferred.exception.no_request)
        self.assertEqual(pool.request.call_count, 1)
        self.assertEqual(auth.read_graphql_budget('a')['inflight_count'], 0)
        self.assertGreater(http.github_wait('core'), 0)

    def test_http_secondary_always_cools_host_and_recovers_after_deadline(self):
        self.pool()
        pool = self.request_pool([self.response({'message': 'secondary rate limit'}, status=403),
                                  self.response({'data': {'viewer': {}}})])
        now = time.time()
        with patch.object(http.time, 'time', return_value=now) as clock:
            with http.mining_graphql_limits(100):
                with self.assertRaises(HTTPError):
                    gh.graphql('query{viewer{login}}')
                with self.assertRaises(http.HostDeferred):
                    gh.graphql('query{viewer{login}}')
                clock.return_value += 61
                self.assertEqual(gh.graphql('query{viewer{login}}'), {'viewer': {}})
        self.assertEqual(pool.request.call_count, 2)

    def test_final_success_is_retained_and_following_page_respects_floor(self):
        now = int(time.time())
        auth.observe_token_state('default', remaining=101, reset_at=now + 3600)
        limit = dict(cost=1, remaining=100, resetAt=datetime.fromtimestamp(now + 3600, timezone.utc).isoformat())
        pool = self.request_pool([self.response({'data': {'rateLimit': limit, 'search': {'nodes': ['kept']}}})])
        with http.mining_graphql_limits(100):
            self.assertEqual(gh.graphql('query{search{nodes{id}}}')['search']['nodes'], ['kept'])
            with self.assertRaises(http.HostDeferred):
                gh.graphql('query{search{nodes{id}}}')
        self.assertEqual(pool.request.call_count, 1)

    def test_token_is_reselected_if_other_process_disables_it_while_waiting(self):
        self.pool()
        now = time.time()
        for tid in ('a', 'b'):
            auth.observe_token_state(tid, remaining=200, reset_at=now + 3600)
        auth.try_acquire_graphql_slot('a', 'occupied', max_inflight=1)
        pool = self.request_pool([self.response({'data': {'viewer': {}}})])
        def wait(_):
            auth.update_token_state('a', remaining=0, cooldown_until=now + 3600)
        with (patch.dict(os.environ, DATACOLLECT_GRAPHQL_MAX_INFLIGHT='1'),
              patch.object(auth, 'token_load', return_value=(0, 0)),
              patch.object(http, '_wait', side_effect=wait)):
            # Force a initially; the later selection must exclude the now-closed a.
            real_select = auth.select_token
            calls = []
            def select(**kwargs):
                calls.append(kwargs)
                if len(calls) == 1:
                    return 'a', 'fixture-a', 0
                return real_select(**kwargs)
            with patch.object(auth, 'select_token', side_effect=select), http.mining_graphql_limits(100):
                gh.graphql('query{viewer{login}}')
        self.assertEqual(pool.request.call_args.kwargs['headers']['Authorization'], 'Bearer fixture-b')

    def test_stop_interrupts_budget_wait_without_real_request_or_leaked_slot(self):
        auth.try_acquire_graphql_slot('default', 'occupied', max_inflight=1)
        pool = self.request_pool([])
        stopped = threading.Event()
        with (patch.dict(os.environ, DATACOLLECT_GRAPHQL_MAX_INFLIGHT='1'),
              patch.object(http, '_wait', side_effect=lambda _: stopped.set()),
              http.mining_graphql_limits(100, stopped.is_set)):
            with self.assertRaises(http.MiningStopped):
                gh.graphql('query{viewer{login}}')
        pool.request.assert_not_called()
        self.assertEqual(auth.read_graphql_budget('default')['inflight_count'], 1)

    def test_context_is_thread_local_nested_and_restores_after_error(self):
        with http.mining_graphql_limits(100):
            seen = []
            thread = threading.Thread(target=lambda: seen.append(http._mining_limits()))
            thread.start()
            thread.join()
            self.assertEqual(seen, [None])
            with self.assertRaises(ValueError):
                with http.mining_graphql_limits(200):
                    self.assertEqual(http._mining_limits()[0], 200)
                    raise ValueError('fixture')
            self.assertEqual(http._mining_limits()[0], 100)
        self.assertIsNone(http._mining_limits())

    def test_zero_without_reset_has_fixed_probe_deadline_and_recovers(self):
        with patch.object(auth.time, 'time', return_value=1000) as clock:
            auth.observe_token_state('default', remaining=0)
            self.assertEqual(auth.mining_quota(100)['reset'], 1060)
            clock.return_value = 1030
            self.assertEqual(auth.mining_quota(100)['reset'], 1060)
            clock.return_value = 1061
            quota = auth.mining_quota(100)
            self.assertEqual(quota['ready_tokens'], 1)
            self.assertIsNone(quota['remaining'])

    def test_zero_without_reset_recovers_after_longer_server_cooldown(self):
        http._thread.token_id = 'default'
        with patch.object(http.time, 'time', return_value=1000) as clock:
            auth.observe_token_state('default', remaining=0)
            with http.mining_graphql_limits(100):
                http.graphql_throttled(URL, {'Retry-After': '120', 'X-RateLimit-Remaining': '0'})
            clock.return_value = 1061
            self.assertEqual(auth.mining_quota(100)['ready_tokens'], 0)
            self.assertEqual(auth.mining_quota(100)['reset'], 1120)
            clock.return_value = 1121
            self.assertEqual(auth.mining_quota(100)['ready_tokens'], 1)
            self.assertIsNone(auth.mining_quota(100)['remaining'])

    def test_retry_after_and_primary_window_have_separate_recovery_deadlines(self):
        self.pool()
        now = time.time()
        http._thread.token_id = 'a'
        with patch.object(http.time, 'time', return_value=now) as clock:
            auth.observe_token_state('a', remaining=0, reset_at=now + 3600)
            auth.observe_token_state('b', remaining=4000, reset_at=now + 3600)
            with http.mining_graphql_limits(100):
                error = http.graphql_throttled(URL, {'Retry-After': '17', 'X-RateLimit-Remaining': '0'})
            self.assertEqual(error.retry_after, 17)
            self.assertEqual(auth.mining_quota(100)['ready_tokens'], 0)
            clock.return_value += 18
            self.assertEqual(auth.mining_quota(100)['ready_tokens'], 1)
            tid, _, _ = auth.select_token(mining_floor=100, resolve=False)
            self.assertEqual(tid, 'b')
            self.assertGreater(auth.mining_token_wait('a', 100), 3500)

    def test_non_mining_writer_cannot_raise_reserved_same_window_quota(self):
        reset = int(time.time()) + 3600
        auth.observe_token_state('default', remaining=101, reset_at=reset)
        self.assertTrue(auth.reserve_mining_quota('default', 100)[0])
        auth.update_token_state('default', remaining=150, reset_at=reset)
        self.assertEqual(auth.read_token_state('default')['remaining'], 100)
        auth.update_token_state('default', remaining=4999, reset_at=reset + 3600)
        self.assertEqual(auth.read_token_state('default')['remaining'], 4999)

    def test_late_inflight_success_does_not_reset_secondary_backoff_or_budget(self):
        from types import SimpleNamespace
        http._thread.token_id = 'default'
        with http.mining_graphql_limits(100):
            http.graphql_throttled(URL, {}, primary_exhausted=False)
            before = auth.read_graphql_budget('default')['effective_budget']
            strikes = auth.read_token_state('default')['secondary_strikes']
            http._classify_and_remember_limit(URL, SimpleNamespace(status=200, headers={}))
            self.assertEqual(auth.read_graphql_budget('default')['effective_budget'], before)
            self.assertEqual(auth.read_token_state('default')['secondary_strikes'], strikes)
            second = http.graphql_throttled(URL, {}, primary_exhausted=False)
            self.assertEqual(second.retry_after, 120)

    def test_short_ordinary_host_interval_waits_and_rechecks_stop(self):
        now = time.time()
        pool = self.request_pool([self.response({'data': {'viewer': {}}})])
        with patch.object(http.time, 'time', return_value=now) as clock:
            http._host_delay('api.github.com', 0.1)
            with patch.object(http, '_wait', side_effect=lambda seconds: setattr(clock, 'return_value', clock.return_value + seconds)) as wait:
                with http.mining_graphql_limits(100):
                    self.assertEqual(gh.graphql('query{viewer{login}}'), {'viewer': {}})
                self.assertEqual(wait.call_count, 1)
                self.assertAlmostEqual(wait.call_args.args[0], 0.1, places=5)
        pool.request.assert_called_once()

    def test_retry_after_with_zero_remaining_is_shared_secondary(self):
        self.pool()
        pool = self.request_pool([self.response({'errors': [{'type': 'RATE_LIMITED'}], 'data': {}},
                                               headers={'Retry-After': '17', 'X-RateLimit-Remaining': '0'})])
        with http.mining_graphql_limits(100):
            with self.assertRaises(HTTPError) as error:
                gh.graphql('query{viewer{login}}')
            self.assertFalse(error.exception.primary_exhausted)
            self.assertEqual(error.exception.retry_after, 17)
            with self.assertRaises(http.HostDeferred):
                gh.graphql('query{viewer{login}}')
        self.assertEqual(pool.request.call_count, 1)

    def test_malformed_body_releases_slot_and_cpu_budget_window_boundary(self):
        raw = self.response({})
        raw.read.side_effect = lambda *args: b'not-json'
        self.request_pool([raw])
        with http.mining_graphql_limits(100):
            with self.assertRaises(ValueError):
                gh.graphql('query{viewer{login}}')
        self.assertEqual(auth.read_graphql_budget('default')['inflight_count'], 0)
        auth.try_acquire_graphql_slot('budget', 's1', budget_s=1, now=1000)
        auth.release_graphql_slot('budget', 's1', elapsed_s=2, now=1002)
        self.assertFalse(auth.try_acquire_graphql_slot('budget', 's2', budget_s=1, now=1061.99)[0])
        self.assertTrue(auth.try_acquire_graphql_slot('budget', 's3', budget_s=1, now=1062)[0])

    def test_high_cost_then_cheap_requests_settle_to_server_balance(self):
        reset = int(time.time()) + 3600
        auth.observe_token_state('default', remaining=500, reset_at=reset, cost=5)
        responses = [self.response({'data': {'rateLimit': dict(cost=1, remaining=remaining,
                          resetAt=datetime.fromtimestamp(reset, timezone.utc).isoformat()), 'viewer': {}}})
                     for remaining in range(499, 494, -1)]
        self.request_pool(responses)
        with http.mining_graphql_limits(100):
            for remaining in range(499, 494, -1):
                gh.graphql('query{viewer{login}}')
                state = auth.read_token_state('default')
                self.assertEqual((state['server_remaining'], state['remaining'], state['reserve_cost']),
                                 (remaining, remaining, 1))
                self.assertEqual(state['inflight_reserved'], {})

    def test_concurrent_out_of_order_snapshots_do_not_poison_cost_or_double_charge(self):
        reset = int(time.time()) + 3600
        auth.observe_token_state('default', remaining=310, reset_at=reset, cost=5)
        for sid in ('first', 'second'):
            self.assertTrue(auth.reserve_mining_quota('default', 300, reservation_id=sid)[0])
        self.assertEqual(auth.read_token_state('default')['remaining'], 300)
        auth.observe_token_state('default', remaining=308, reset_at=reset, cost=1, reservation_id='second')
        auth.observe_token_state('default', remaining=309, reset_at=reset, cost=5, reservation_id='first')
        for sid in ('first', 'second'):
            auth.release_mining_quota('default', sid)
        state = auth.read_token_state('default')
        self.assertEqual((state['server_remaining'], state['remaining'], state['reserve_cost']), (308, 308, 1))

    def test_temporary_floor_wait_is_short_even_between_headers_and_body(self):
        now = time.time()
        reset = now + 3600
        auth.observe_token_state('default', remaining=305, reset_at=reset, cost=5)
        auth.reserve_mining_quota('default', 300, reservation_id='active')
        quota = auth.mining_quota(300)
        self.assertEqual(quota['ready_tokens'], 0)
        self.assertLess(quota['reset'] - now, 0.3)
        auth.observe_token_state('default', remaining=304, reset_at=reset, reservation_id='active')
        self.assertLess(auth.mining_token_wait('default', 300), 0.3)
        auth.observe_token_state('default', remaining=304, reset_at=reset, cost=1, reservation_id='active')
        auth.release_mining_quota('default', 'active')
        self.assertEqual(auth.mining_token_wait('default', 300), 0)

    def test_acquire_rechecks_temporary_points_locally_and_prefers_ready_subject(self):
        self.pool()
        reset = int(time.time()) + 3600
        for tid in ('a', 'b'):
            auth.observe_token_state(tid, remaining=101, reset_at=reset)
        auth.reserve_mining_quota('a', 100, reservation_id='active')
        self.assertEqual(auth.select_token(mining_floor=100, resolve=False)[0], 'b')
        def complete(_):
            auth.observe_token_state('a', remaining=101, reset_at=reset, cost=1, reservation_id='active')
            auth.release_mining_quota('a', 'active')
        with patch.object(http, '_wait', side_effect=complete) as wait, http.mining_graphql_limits(100):
            sid = http._acquire_graphql_slot(URL, 'a')
        self.assertEqual(wait.call_count, 1)
        self.assertLessEqual(wait.call_args.args[0], 0.25)
        auth.release_mining_quota('a', sid, request_started=False)
        auth.release_graphql_slot('a', sid, record_sample=False)

    def test_window_change_clears_old_reservations_and_rejects_late_no_reset_reply(self):
        reset = int(time.time()) + 3600
        auth.observe_token_state('default', remaining=305, reset_at=reset, cost=5)
        auth.reserve_mining_quota('default', 300, reservation_id='old')
        auth.observe_token_state('default', remaining=4999, reset_at=reset + 3600, cost=1)
        auth.observe_token_state('default', remaining=0, cost=50, reservation_id='old')
        auth.release_mining_quota('default', 'old')
        state = auth.read_token_state('default')
        self.assertEqual((state['remaining'], state['reserve_cost'], state['inflight_reserved']), (4999, 1, {}))

    def test_expired_window_without_new_reset_rejects_old_responses(self):
        with patch.object(auth.time, 'time', return_value=1000) as clock:
            auth.observe_token_state('default', remaining=110, reset_at=1001)
            auth.reserve_mining_quota('default', 100, reservation_id='old')
            clock.return_value = 1002
            auth.reserve_mining_quota('default', 100, reservation_id='new')
            auth.observe_token_state('default', remaining=300, cost=1, reservation_id='new')
            auth.release_mining_quota('default', 'new')
            auth.observe_token_state('default', remaining=0, cost=50, reservation_id='old')
            auth.observe_token_state('default', remaining=0, reset_at=1001, cost=50)
            self.assertEqual(auth.read_token_state('default')['remaining'], 300)

    def test_request_crossing_reset_can_establish_new_window_after_old_slot_expires(self):
        with patch.object(auth.time, 'time', return_value=1000) as clock:
            auth.observe_token_state('default', remaining=310, reset_at=1001)
            auth.reserve_mining_quota('default', 300, reservation_id='crossing')
            clock.return_value = 1002
            auth.observe_token_state('default', remaining=300, reset_at=4601,
                                     cost=1, reservation_id='crossing')
            auth.release_mining_quota('default', 'crossing')
            state = auth.read_token_state('default')
            self.assertEqual((state['remaining'], state['quota_known']), (300, True))
            self.assertFalse(auth.reserve_mining_quota('default', 300, reservation_id='blocked')[0])

    def test_no_reset_probe_deadline_refreshes_old_balance_instead_of_latching_min(self):
        with patch.object(auth.time, 'time', return_value=1000) as clock:
            auth.observe_token_state('default', remaining=0)
            clock.return_value = 1061
            auth.reserve_mining_quota('default', 100, reservation_id='new')
            auth.observe_token_state('default', remaining=4999, cost=1, reservation_id='new')
            auth.release_mining_quota('default', 'new')
            self.assertEqual(auth.read_token_state('default')['remaining'], 4999)
            self.assertEqual(auth.read_token_state('default')['probe_after'], 1121)

    def test_transport_exception_retains_estimate_until_later_authoritative_request(self):
        reset = int(time.time()) + 3600
        auth.observe_token_state('default', remaining=500, reset_at=reset, cost=5)
        pool = self.request_pool([OSError('fixture'), self.response({'data': {
            'rateLimit': dict(cost=1, remaining=498, resetAt=datetime.fromtimestamp(reset, timezone.utc).isoformat()),
            'viewer': {}}})])
        with http.mining_graphql_limits(100):
            with self.assertRaises(OSError):
                gh.graphql('query{viewer{login}}')
            state = auth.read_token_state('default')
            self.assertEqual((state['server_remaining'], state['remaining']), (500, 495))
            self.assertEqual(len(state['inflight_reserved']), 1)
            self.assertEqual(auth.read_graphql_budget('default')['inflight_count'], 0)
            gh.graphql('query{viewer{login}}')
        self.assertEqual(pool.request.call_count, 2)
        state = auth.read_token_state('default')
        self.assertEqual((state['remaining'], state['inflight_reserved']), (498, {}))

    def test_stop_after_reserving_but_before_request_cancels_points_and_slot(self):
        auth.observe_token_state('default', remaining=101, reset_at=time.time() + 3600)
        pool = self.request_pool([])
        calls = []
        def stopped():
            calls.append(True)
            return len(calls) == 4
        with http.mining_graphql_limits(100, stopped):
            with self.assertRaises(http.MiningStopped):
                gh.graphql('query{viewer{login}}')
        pool.request.assert_not_called()
        state = auth.read_token_state('default')
        self.assertEqual((state['remaining'], state['inflight_reserved']), (101, {}))
        self.assertEqual(auth.read_graphql_budget('default')['inflight_count'], 0)

    def test_abandoned_reservation_probe_still_preserves_known_server_floor(self):
        with patch.object(auth.time, 'time', return_value=1000) as clock:
            auth.observe_token_state('default', remaining=101, reset_at=4600)
            auth.reserve_mining_quota('default', 100, reservation_id='abandoned')
            clock.return_value = 1091
            self.assertTrue(auth.read_token_state('default')['quota_probe'])
            self.assertIsNone(auth.mining_quota(100)['remaining'])
            auth.observe_token_state('default', remaining=100, reset_at=4600)
            auth.reserve_mining_quota('default', 0, reservation_id='another')
            clock.return_value = 1182
            self.assertTrue(auth.read_token_state('default')['quota_probe'])
            self.assertEqual(auth.mining_quota(100)['ready_tokens'], 0)
            self.assertFalse(auth.reserve_mining_quota('default', 100)[0])

    def test_late_old_window_primary_errors_do_not_zero_or_cool_current_window(self):
        now = time.time()
        old_reset, new_reset = int(now - 1), int(now + 3600)
        for status, use_headers in ((200, False), (200, True), (403, True), (429, True)):
            with self.subTest(status=status, headers=use_headers):
                auth.reset_pool_cache()
                auth.observe_token_state('default', remaining=4999, reset_at=new_reset, cost=1)
                headers = {'X-RateLimit-Resource': 'graphql', 'X-RateLimit-Remaining': '0',
                           'X-RateLimit-Reset': str(old_reset)} if use_headers else {}
                body = {'data': {'rateLimit': dict(cost=1, remaining=0,
                    resetAt=datetime.fromtimestamp(old_reset, timezone.utc).isoformat())},
                    'errors': [{'type': 'RATE_LIMITED'}]}
                self.request_pool([self.response(body, status=status, headers=headers)])
                with http.mining_graphql_limits(100):
                    with self.assertRaises(HTTPError):
                        gh.graphql('query{viewer{login}}')
                state = auth.read_token_state('default')
                self.assertEqual((state['remaining'], state['server_remaining'], state['cooldown_until']),
                                 (4999, 4999, 0))
                self.assertEqual(state['inflight_reserved'], {})

    def test_low_balance_and_exception_cleanup_match_without_shared_directory(self):
        with patch.dict(os.environ, DATACOLLECT_HTTP_PACE_DIR=''):
            reset = int(time.time()) + 3600
            auth.observe_token_state('default', remaining=105, reset_at=reset, cost=5)
            self.assertTrue(auth.reserve_mining_quota('default', 100, reservation_id='one')[0])
            self.assertFalse(auth.reserve_mining_quota('default', 100, reservation_id='two')[0])
            auth.release_mining_quota('default', 'one', request_started=False)
            self.assertEqual(auth.read_token_state('default')['remaining'], 105)
            auth.observe_token_state('default', remaining=104, reset_at=reset, cost=1)
            self.assertTrue(auth.reserve_mining_quota('default', 100, reservation_id='three')[0])
            auth.release_mining_quota('default', 'three', request_started=False)
            self.assertEqual(auth.read_token_state('default')['remaining'], 104)

    def test_original_two_argument_reservations_settle_only_their_own_observations(self):
        reset = int(time.time()) + 3600
        auth.observe_token_state('default', remaining=4995, reset_at=reset, cost=5)
        for remaining in range(4994, 4990, -1):
            self.assertTrue(auth.reserve_mining_quota('default', 300)[0])
            auth.observe_token_state('default', remaining=remaining, reset_at=reset, cost=1)
            state = auth.read_token_state('default')
            self.assertEqual((state['remaining'], state['inflight_reserved']), (remaining, {}))
        auth.reserve_mining_quota('default', 300)
        auth.update_token_state('default', remaining=4990, reset_at=reset)
        state = auth.read_token_state('default')
        self.assertEqual(state['remaining'], 4989)
        self.assertEqual(len(state['inflight_reserved']), 1)

    def test_anonymous_reservations_do_not_settle_other_process_or_thread(self):
        reset = int(time.time()) + 3600
        auth.observe_token_state('default', remaining=500, reset_at=reset, cost=5)
        ctx = multiprocessing.get_context('spawn')
        start, results = ctx.Event(), ctx.Queue()
        process = ctx.Process(target=_claim_points, args=(self.directory, start, results))
        process.start()
        try:
            start.set()
            self.assertTrue(results.get(timeout=8))
            process.join(8)
            self.assertEqual(process.exitcode, 0)
            auth.reserve_mining_quota('default', 100)
            auth.observe_token_state('default', remaining=499, reset_at=reset, cost=1)
            state = auth.read_token_state('default')
            self.assertEqual((state['remaining'], len(state['inflight_reserved'])), (494, 1))
            thread = threading.Thread(target=lambda: auth.observe_token_state(
                'default', remaining=498, reset_at=reset, cost=1))
            thread.start()
            thread.join(8)
            state = auth.read_token_state('default')
            self.assertEqual((state['remaining'], len(state['inflight_reserved'])), (493, 1))
        finally:
            if process.is_alive():
                process.terminate()
                process.join()
            results.close()

    def test_floor_race_after_cpu_slot_or_atomic_point_reservation_rechecks_locally(self):
        base_reset = int(time.time()) + 3600
        for index, phase in enumerate(('cpu', 'points')):
            with self.subTest(phase=phase):
                reset = base_reset + index * 3600
                auth.observe_token_state('default', remaining=305, reset_at=reset, cost=5)
                acquire = auth.try_acquire_graphql_slot
                reserve = auth.reserve_mining_quota
                injected = []
                def occupy():
                    self.assertTrue(reserve('default', 300, reservation_id='peer')[0])
                    injected.append(True)
                def acquire_and_race(*args, **kwargs):
                    result = acquire(*args, **kwargs)
                    if phase == 'cpu' and result[0] and not injected:
                        occupy()
                    return result
                def reserve_and_race(*args, **kwargs):
                    if phase == 'points' and not injected:
                        occupy()
                    return reserve(*args, **kwargs)
                def complete(_):
                    auth.observe_token_state('default', remaining=304, reset_at=reset,
                                             cost=1, reservation_id='peer')
                    auth.release_mining_quota('default', 'peer')
                with (patch.object(auth, 'try_acquire_graphql_slot', side_effect=acquire_and_race),
                      patch.object(auth, 'reserve_mining_quota', side_effect=reserve_and_race),
                      patch.object(http, '_wait', side_effect=complete) as wait,
                      http.mining_graphql_limits(300)):
                    sid = http._acquire_graphql_slot(URL, 'default')
                self.assertEqual(wait.call_count, 1)
                self.assertLessEqual(wait.call_args.args[0], 0.25)
                auth.release_mining_quota('default', sid, request_started=False)
                auth.release_graphql_slot('default', sid, record_sample=False)
