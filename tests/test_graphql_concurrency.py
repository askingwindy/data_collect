"""Unit tests for GraphQL resource isolation, secondary backoff, CPU budget, slim inventory, and PR_SLIM batch cap."""
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import time
import unittest
from unittest.mock import Mock, patch
from urllib.error import HTTPError
from urllib.request import Request

from datacollect import github_auth, github_native as gh, http_client
from datacollect.store import Store


def _fake_raw(data, status=200, headers=None, reason='OK'):
    raw = Mock(status=status, headers=headers or {}, reason=reason)
    raw.read.side_effect = [data, b'']
    raw.close = Mock()
    raw.release_conn = Mock()
    return raw


class GraphQLConcurrencyUpgrades(unittest.TestCase):
    def setUp(self):
        self.work = Path(self.enterContext(TemporaryDirectory()))
        self.pace_dir = self.work / 'pace'
        github_auth.reset_pool_cache()
        self.addCleanup(github_auth.reset_pool_cache)
        self.enterContext(patch.object(http_client, '_next', {}))
        self.enterContext(patch.object(http_client, '_host_secondary_strikes', {}))
        self.enterContext(patch.dict(os.environ, {
            'DATACOLLECT_HTTP_PACE_DIR': str(self.pace_dir),
            'DATACOLLECT_GRAPHQL_INTERVAL': '0',
            'DATACOLLECT_HTTP_INTERVAL': '0',
        }))

    def _tokens_file(self, entries):
        path = self.work / 'tokens.json'
        path.write_text(json.dumps(entries), encoding='utf-8')
        return str(path)

    # --- Upgrade 1: Resource-isolated multi-token quota state ---

    def test_resource_isolation_core_and_search_never_overwrite_graphql(self):
        tfile = self._tokens_file([{'id': 'tok-a', 'type': 'token', 'token': 'SECRET_A'}])
        raw_pool = Mock()
        raw_pool.request.side_effect = [
            _fake_raw(b'{"data":{"rateLimit":{"cost":1,"remaining":4200,"resetAt":""}}}', 200,
                      {'X-RateLimit-Resource': 'graphql', 'X-RateLimit-Remaining': '4200',
                       'X-RateLimit-Reset': '2000'}),
            _fake_raw(b'{"items":[]}', 200,
                      {'X-RateLimit-Resource': 'core', 'X-RateLimit-Remaining': '0',
                       'X-RateLimit-Reset': str(int(time.time()) + 3600)}),
            _fake_raw(b'{"items":[]}', 200,
                      {'X-RateLimit-Resource': 'search', 'X-RateLimit-Remaining': '5',
                       'X-RateLimit-Reset': '3000'}),
        ]
        with (patch.dict(os.environ, DATACOLLECT_GITHUB_TOKENS_FILE=tfile, DATACOLLECT_GITHUB_TOKEN=''),
              patch.object(http_client, '_pool', return_value=raw_pool),
              patch.object(http_client, 'proxy_bypass', return_value=True)):
            with http_client.Opener(None).open(Request('https://api.github.com/graphql'), timeout=5):
                pass
            with http_client.Opener(None).open(
                Request('https://api.github.com/repos/org/repo/git/trees/abc'), timeout=5
            ):
                pass
            with http_client.Opener(None).open(
                Request('https://api.github.com/search/repositories?q=test'), timeout=5
            ):
                pass

            # Core exhaustion must NOT prevent selecting tok-a for graphql.
            tid, _, wait = github_auth.select_token(resource='graphql', resolve=False)
            self.assertEqual((tid, wait), ('tok-a', 0.0))
            # But core IS cooling down.
            tid_core, _, wait_core = github_auth.select_token(resource='core', resolve=False)
            self.assertIsNone(tid_core)
            self.assertGreater(wait_core, 60)

        gql = github_auth.read_token_state('tok-a', 'graphql')
        core = github_auth.read_token_state('tok-a', 'core')
        search = github_auth.read_token_state('tok-a', 'search')
        self.assertEqual(gql['remaining'], 4200)
        self.assertEqual(core['remaining'], 0)
        self.assertGreater(core['cooldown_until'], time.time())
        self.assertEqual(search['remaining'], 5)

    def test_opener_passes_resource_to_select_token(self):
        tfile = self._tokens_file([{'id': 'tok-a', 'type': 'token', 'token': 'SECRET_A'}])
        raw_pool = Mock()
        raw_pool.request.return_value = _fake_raw(b'{}', 200, {'X-RateLimit-Resource': 'search'})
        with (patch.dict(os.environ, DATACOLLECT_GITHUB_TOKENS_FILE=tfile, DATACOLLECT_GITHUB_TOKEN=''),
              patch.object(http_client, '_pool', return_value=raw_pool),
              patch.object(http_client, 'proxy_bypass', return_value=True),
              patch.object(github_auth, 'select_token', wraps=github_auth.select_token) as sel):
            with http_client.Opener(None).open(
                Request('https://api.github.com/search/repositories?q=x'), timeout=5
            ):
                pass
        self.assertEqual(sel.call_args.kwargs['resource'], 'search')

    # --- Upgrade 2: Primary vs. secondary rate limit & exponential backoff ---

    def test_secondary_rate_limit_never_rotates_and_backs_off_progressively(self):
        tfile = self._tokens_file([
            {'id': 'tok-a', 'type': 'token', 'token': 'SECRET_A'},
            {'id': 'tok-b', 'type': 'token', 'token': 'SECRET_B'},
        ])
        raw_pool = Mock()
        now = 1_700_000_000.0
        expected_waits = (60, 120, 300, 300)
        with (patch.dict(os.environ, DATACOLLECT_GITHUB_TOKENS_FILE=tfile, DATACOLLECT_GITHUB_TOKEN='',
                         DATACOLLECT_GRAPHQL_CPU_BUDGET_S='45.0'),
              patch.object(http_client, '_pool', return_value=raw_pool),
              patch.object(http_client, 'proxy_bypass', return_value=True),
              patch.object(http_client.time, 'time', side_effect=lambda: now),
              patch.object(github_auth.time, 'time', side_effect=lambda: now)):
            # Give tok-a higher remaining so it is consistently selected first after cooldown expires.
            github_auth.update_token_state('tok-a', resource='graphql', remaining=4900)
            github_auth.update_token_state('tok-b', resource='graphql', remaining=4000)
            for idx, expected in enumerate(expected_waits):
                raw_pool.request.return_value = _fake_raw(
                    b'{"message":"You have exceeded a secondary rate limit."}', 403,
                    {'X-RateLimit-Resource': 'graphql', 'X-RateLimit-Remaining': '4900'},
                    reason='Forbidden',
                )
                with self.assertRaises(HTTPError) as caught:
                    http_client.Opener(None).open(Request('https://api.github.com/graphql'), timeout=5)
                self.assertEqual(caught.exception.retry_after, expected)
                self.assertFalse(getattr(caught.exception, 'primary_exhausted', True))
                # Crucial: NEVER rotated to tok-b in the same open() loop.
                self.assertEqual(raw_pool.request.call_count, idx + 1)
                st = github_auth.read_token_state('tok-a', 'graphql')
                self.assertAlmostEqual(st['secondary_until'], now + expected, places=2)
                # AIMD stepped down effective budget.
                budget = github_auth.read_graphql_budget('tok-a', now=now)
                self.assertIsNotNone(budget['effective_budget'])
                self.assertLess(budget['effective_budget'], 45.0)
                # Advance clock past secondary cooldown for next strike.
                now += expected + 1

            # Clean success resets secondary strikes and gently recovers budget (+1.5s).
            before_budget = github_auth.read_graphql_budget('tok-a', now=now)['effective_budget']
            raw_pool.request.return_value = _fake_raw(
                b'{"data":{"viewer":{"login":"ok"}}}', 200,
                {'X-RateLimit-Resource': 'graphql', 'X-RateLimit-Remaining': '4899'},
            )
            with http_client.Opener(None).open(Request('https://api.github.com/graphql'), timeout=5):
                pass
            self.assertEqual(github_auth.read_token_state('tok-a', 'graphql')['secondary_strikes'], 0)
            after_budget = github_auth.read_graphql_budget('tok-a', now=now)['effective_budget']
            self.assertAlmostEqual(after_budget, min(45.0, before_budget + 1.5), places=3)

    def test_secondary_rate_limit_respects_explicit_retry_after(self):
        tfile = self._tokens_file([
            {'id': 'tok-a', 'type': 'token', 'token': 'SECRET_A'},
            {'id': 'tok-b', 'type': 'token', 'token': 'SECRET_B'},
        ])
        raw_pool = Mock()
        raw_pool.request.return_value = _fake_raw(
            b'{"message":"secondary rate limit"}', 429,
            {'X-RateLimit-Resource': 'graphql', 'X-RateLimit-Remaining': '4500', 'Retry-After': '17'},
            reason='Too Many Requests',
        )
        with (patch.dict(os.environ, DATACOLLECT_GITHUB_TOKENS_FILE=tfile, DATACOLLECT_GITHUB_TOKEN=''),
              patch.object(http_client, '_pool', return_value=raw_pool),
              patch.object(http_client, 'proxy_bypass', return_value=True)):
            with self.assertRaises(HTTPError) as caught:
                http_client.Opener(None).open(Request('https://api.github.com/graphql'), timeout=5)
        self.assertEqual(caught.exception.retry_after, 17)
        self.assertFalse(caught.exception.primary_exhausted)
        self.assertEqual(raw_pool.request.call_count, 1)

    def test_http_200_graphql_body_rate_limited_with_remaining_gt_0_is_secondary(self):
        tfile = self._tokens_file([{'id': 'tok-a', 'type': 'token', 'token': 'SECRET_A'}])
        with (patch.dict(os.environ, DATACOLLECT_GITHUB_TOKENS_FILE=tfile, DATACOLLECT_GITHUB_TOKEN=''),
              patch.object(http_client._thread, 'token_id', 'tok-a', create=True)):
            err = http_client.graphql_throttled(
                'https://api.github.com/graphql',
                {'X-RateLimit-Remaining': '3000'},
                primary_exhausted=False,
            )
        self.assertEqual(err.retry_after, 60)
        self.assertFalse(err.primary_exhausted)
        self.assertGreater(github_auth.read_token_state('tok-a', 'graphql')['secondary_until'], time.time())
        self.assertLess(github_auth.read_graphql_budget('tok-a')['effective_budget'], 45.0)

    # --- Upgrade 3: Sliding-window CPU budget, max-inflight, stale cleanup, finally release, load balance ---

    def test_default_graphql_interval_respects_pace_dir_and_override(self):
        with patch.dict(os.environ, {'DATACOLLECT_HTTP_PACE_DIR': str(self.pace_dir)}, clear=True):
            self.assertEqual(http_client._graphql_interval(), 0.25)
        with patch.dict(os.environ, {}, clear=True):
            self.assertEqual(http_client._graphql_interval(), 0.0)
        with patch.dict(os.environ, {'DATACOLLECT_HTTP_PACE_DIR': str(self.pace_dir),
                                     'DATACOLLECT_GRAPHQL_INTERVAL': '0'}, clear=True):
            self.assertEqual(http_client._graphql_interval(), 0.0)

    def test_max_inflight_and_stale_slot_cleanup(self):
        now = 1000.0
        ok1, w1 = github_auth.try_acquire_graphql_slot('tok-1', 's1', max_inflight=2, budget_s=45.0, now=now)
        ok2, w2 = github_auth.try_acquire_graphql_slot('tok-1', 's2', max_inflight=2, budget_s=45.0, now=now)
        ok3, w3 = github_auth.try_acquire_graphql_slot('tok-1', 's3', max_inflight=2, budget_s=45.0, now=now)
        self.assertEqual((ok1, w1, ok2, w2), (True, 0.0, True, 0.0))
        self.assertFalse(ok3)
        self.assertGreater(w3, 0)
        # Advancing past INFLIGHT_STALE_S (90s) automatically prunes leaked slots.
        ok4, w4 = github_auth.try_acquire_graphql_slot('tok-1', 's4', max_inflight=2, budget_s=45.0, now=now + 91.0)
        self.assertEqual((ok4, w4), (True, 0.0))
        github_auth.release_graphql_slot('tok-1', 's4', elapsed_s=0.5, now=now + 91.5)
        self.assertEqual(github_auth.read_graphql_budget('tok-1', now=now + 91.5)['inflight_count'], 0)

    def test_cpu_budget_window_and_min_rtt_estimation(self):
        now = 2000.0
        # First fast sample sets min_rtt floor at 0.3s.
        ok, _ = github_auth.try_acquire_graphql_slot('tok-b', 'r1', max_inflight=4, budget_s=5.0, now=now)
        self.assertTrue(ok)
        github_auth.release_graphql_slot('tok-b', 'r1', elapsed_s=0.3, now=now + 0.3)
        info = github_auth.read_graphql_budget('tok-b', now=now + 0.3)
        self.assertAlmostEqual(info['min_rtt'], 0.3, places=3)
        # server_s clamped to [0.2, elapsed_s] -> 0.2
        self.assertAlmostEqual(info['used_s'], 0.2, places=3)

        # Heavy 4.3s request -> estimated server_s = 4.3 - 0.3 = 4.0s (total 4.2s).
        ok, _ = github_auth.try_acquire_graphql_slot('tok-b', 'r2', max_inflight=4, budget_s=5.0, now=now + 1.0)
        self.assertTrue(ok)
        github_auth.release_graphql_slot('tok-b', 'r2', elapsed_s=4.3, now=now + 5.3)
        info = github_auth.read_graphql_budget('tok-b', now=now + 5.3)
        self.assertAlmostEqual(info['used_s'], 4.2, places=3)

        # Next request with reserve ~2.1s would push projected to 6.3s > 5.0s -> must wait for window expiry.
        ok, wait = github_auth.try_acquire_graphql_slot('tok-b', 'r3', max_inflight=4, budget_s=5.0, now=now + 6.0)
        self.assertFalse(ok)
        self.assertGreater(wait, 50.0)

        # After 60s window expires, budget resets and request is allowed.
        ok, wait = github_auth.try_acquire_graphql_slot('tok-b', 'r3', max_inflight=4, budget_s=5.0, now=now + 66.0)
        self.assertEqual((ok, wait), (True, 0.0))

    def test_opener_releases_inflight_slot_on_exception_and_http_error(self):
        tfile = self._tokens_file([{'id': 'tok-r', 'type': 'token', 'token': 'SECRET_R'}])
        raw_pool = Mock()
        raw_pool.request.side_effect = [
            ConnectionResetError('boom'),
            _fake_raw(b'{"message":"nope"}', 500, {}, reason='Server Error'),
            _fake_raw(b'{"data":{}}', 200, {'X-RateLimit-Resource': 'graphql'}),
        ]
        with (patch.dict(os.environ, DATACOLLECT_GITHUB_TOKENS_FILE=tfile, DATACOLLECT_GITHUB_TOKEN=''),
              patch.object(http_client, '_pool', return_value=raw_pool),
              patch.object(http_client, 'proxy_bypass', return_value=True)):
            with self.assertRaises(ConnectionResetError):
                http_client.Opener(None).open(Request('https://api.github.com/graphql'), timeout=5)
            self.assertEqual(github_auth.read_graphql_budget('tok-r')['inflight_count'], 0)

            with self.assertRaises(HTTPError):
                http_client.Opener(None).open(Request('https://api.github.com/graphql'), timeout=5)
            self.assertEqual(github_auth.read_graphql_budget('tok-r')['inflight_count'], 0)

            with http_client.Opener(None).open(Request('https://api.github.com/graphql'), timeout=5):
                pass
            self.assertEqual(github_auth.read_graphql_budget('tok-r')['inflight_count'], 0)

    def test_select_token_load_balances_graphql_by_cpu_load_then_remaining(self):
        tfile = self._tokens_file([
            {'id': 'tok-1', 'type': 'token', 'token': 'S1'},
            {'id': 'tok-2', 'type': 'token', 'token': 'S2'},
        ])
        now = 3000.0
        with (patch.dict(os.environ, DATACOLLECT_GITHUB_TOKENS_FILE=tfile, DATACOLLECT_GITHUB_TOKEN=''),
              patch.object(github_auth.time, 'time', return_value=now)):
            github_auth.update_token_state('tok-1', resource='graphql', remaining=4900)
            github_auth.update_token_state('tok-2', resource='graphql', remaining=4500)
            # Load up tok-1 with an active inflight slot; tok-2 should be chosen despite lower remaining.
            ok, _ = github_auth.try_acquire_graphql_slot('tok-1', 'busy', max_inflight=2, budget_s=45.0, now=now)
            self.assertTrue(ok)
            tid, _, wait = github_auth.select_token(resource='graphql', now=now, resolve=False)
            self.assertEqual((tid, wait), ('tok-2', 0.0))
            # Once tok-1 finishes with 0 load (expired), tie breaks by highest remaining -> tok-1.
            github_auth.release_graphql_slot('tok-1', 'busy', elapsed_s=0.1, now=now)
            tid2, _, _ = github_auth.select_token(resource='graphql', now=now + 61.0, resolve=False)
            self.assertEqual(tid2, 'tok-1')

    # --- Upgrade 4: Inventory REPO_LIGHT on continuation & 502/504 adaptive page-down ---

    def test_inventory_continuation_uses_repo_light_and_timeout_halves_page_size(self):
        light_repo = {
            'id': 'R_1',
            'nameWithOwner': 'org/mega',
            'isPrivate': False,
            'isFork': False,
            'isMirror': False,
            'pullRequests': {
                'totalCount': 1,
                'pageInfo': {'hasNextPage': False, 'endCursor': None},
                'nodes': [],
            },
        }
        queries = []

        def fake_graphql(query, **kwargs):
            queries.append(query)
            if len(queries) == 1:
                raise HTTPError('https://api.github.com/graphql', 504, 'Gateway Timeout', {}, None)
            return {'repository': light_repo}

        with (patch.object(gh, 'graphql', side_effect=fake_graphql),
              patch.object(http_client, '_wait')):
            info = {}
            rows, nxt = gh.inventory('org/mega', cursor='CUR_1', line='pr', page_info=info)
        self.assertEqual((rows, nxt), ([], None))
        self.assertTrue(info['lightweight_page'])
        # Continuation page uses REPO_LIGHT (no repositoryTopics, no defaultBranchRef).
        self.assertNotIn('repositoryTopics', queries[0])
        self.assertNotIn('defaultBranchRef', queries[0])
        self.assertIn('first:100', queries[0])
        # Retry after 504 halves page size and drops file diff fields.
        self.assertNotIn('repositoryTopics', queries[1])
        self.assertIn('first:50', queries[1])
        self.assertNotIn('files(first:4)', queries[1])

    # --- Upgrade 5: PR_SLIM=1 batch limit up to 20 ---

    def test_pr_slim_batch_limit_in_pr_batch_size_store_and_prefetch(self):
        self.assertEqual(gh.MAX_PR_BATCH, 10)
        self.assertEqual(gh.SLIM_MAX_PR_BATCH, 20)
        with patch.dict(os.environ, {'DATACOLLECT_PR_SLIM': '0'}, clear=False):
            self.assertEqual(gh.max_pr_batch(), 10)
            dummy_store = object.__new__(Store)
            with self.assertRaises(ValueError):
                dummy_store.claim_batch([1], 'w', pr_limit=11)
            with self.assertRaises(ValueError):
                dummy_store.claim_batch(None, 'w', pr_limit=11)

        with patch.dict(os.environ, {'DATACOLLECT_PR_SLIM': '1', 'DATACOLLECT_PR_BATCH': '20'}, clear=False):
            self.assertEqual(gh.max_pr_batch(), 20)
            self.assertEqual(gh.pr_batch_size([{}]), 20)
            rows = [
                dict(gh.candidate('org/fixture', number=n),
                     boundary_note=json.dumps({'repository_id': 'R_1'}))
                for n in range(1, 21)
            ]
            repo = dict(id='R_1', nameWithOwner='Org/Fixture', isPrivate=False, isFork=False, isMirror=False,
                        defaultBranchRef={'target': {'oid': 'a' * 40}}, description='d',
                        repositoryTopics={'nodes': []},
                        **{f'p{n}': {'number': n} for n in range(1, 21)})
            with patch.object(gh, 'graphql', return_value={'repository': repo}) as api:
                gh.prefetch_details(rows)
            api.assert_called_once()
            self.assertEqual([r['_detail'][1]['number'] for r in rows], list(range(1, 21)))

    # --- Review fixes: all-heavy min_rtt cap, HTTP-200 RATE_LIMITED escalation, AIMD ratio, double-504, jitter ---

    def test_all_heavy_queries_cap_rtt_baseline_so_cpu_budget_stays_accurate(self):
        now = 4000.0
        for idx, elapsed in enumerate((4.2, 4.5)):
            ok, _ = github_auth.try_acquire_graphql_slot('tok-h', f'h{idx}', max_inflight=4, budget_s=10.0, now=now)
            self.assertTrue(ok)
            github_auth.release_graphql_slot('tok-h', f'h{idx}', elapsed_s=elapsed, now=now + elapsed)
            now += elapsed + 0.1
        # Even though min_rtt == 4.2s, rtt_baseline is capped at MAX_RTT_SUBTRACT_S (0.5s),
        # so server_s is (3.7 + 4.0) = 7.7s and projected next (7.7 + 3.85 = 11.55s) > 10.0s!
        info = github_auth.read_graphql_budget('tok-h', now=now)
        self.assertAlmostEqual(info['used_s'], 7.7, places=2)
        ok, wait = github_auth.try_acquire_graphql_slot('tok-h', 'h2', max_inflight=4, budget_s=10.0, now=now)
        self.assertFalse(ok)
        self.assertGreater(wait, 0.0)
        self.assertLessEqual(wait, github_auth.BUDGET_WINDOW_S)

    def test_http_200_body_rate_limited_preserves_strike_escalation_and_aimd(self):
        tfile = self._tokens_file([{'id': 'tok-200', 'type': 'token', 'token': 'SECRET_200'}])
        raw_pool = Mock()
        now = 5_000_000.0
        body = json.dumps({
            'data': {'rateLimit': {'cost': 1, 'remaining': 4800, 'resetAt': ''}},
            'errors': [{'type': 'RATE_LIMITED', 'message': 'You have exceeded a secondary rate limit.'}],
        }).encode()
        expected_waits = (60, 120, 300)
        with (patch.dict(os.environ, DATACOLLECT_GITHUB_TOKENS_FILE=tfile, DATACOLLECT_GITHUB_TOKEN='',
                         DATACOLLECT_GRAPHQL_CPU_BUDGET_S='45.0'),
              patch.object(http_client, '_pool', return_value=raw_pool),
              patch.object(http_client, 'proxy_bypass', return_value=True),
              patch.object(http_client.time, 'time', side_effect=lambda: now),
              patch.object(github_auth.time, 'time', side_effect=lambda: now)):
            expected_budgets = (29.25, 20.0, 20.0)
            for expected, exp_budget in zip(expected_waits, expected_budgets):
                raw_pool.request.return_value = _fake_raw(
                    body, 200, {'X-RateLimit-Resource': 'graphql', 'X-RateLimit-Remaining': '4800'}
                )
                with self.assertRaises(HTTPError) as caught:
                    gh.graphql('query{viewer{login}}')
                self.assertEqual(caught.exception.retry_after, expected)
                self.assertFalse(caught.exception.primary_exhausted)
                eff = github_auth.read_graphql_budget('tok-200', now=now)['effective_budget']
                self.assertAlmostEqual(eff, exp_budget, places=2)
                now += expected + 1

    def test_select_token_ranks_by_utilization_ratio_under_asymmetric_aimd(self):
        tfile = self._tokens_file([
            {'id': 'tok-throttled', 'type': 'token', 'token': 'S1'},
            {'id': 'tok-healthy', 'type': 'token', 'token': 'S2'},
        ])
        now = 6000.0
        with (patch.dict(os.environ, DATACOLLECT_GITHUB_TOKENS_FILE=tfile, DATACOLLECT_GITHUB_TOKEN=''),
              patch.object(github_auth.time, 'time', return_value=now)):
            # tok-throttled has AIMD-reduced budget ~20s and used 18s (90% full).
            github_auth.record_graphql_secondary('tok-throttled', budget_s=45.0)
            github_auth.record_graphql_secondary('tok-throttled', budget_s=45.0)
            ok, _ = github_auth.try_acquire_graphql_slot('tok-throttled', 's1', max_inflight=4, budget_s=45.0, now=now)
            self.assertTrue(ok)
            github_auth.release_graphql_slot('tok-throttled', 's1', elapsed_s=18.5, now=now)
            # tok-healthy has full 45s budget and used 20s (44% full) — higher raw load, lower ratio.
            ok, _ = github_auth.try_acquire_graphql_slot('tok-healthy', 's2', max_inflight=4, budget_s=45.0, now=now)
            self.assertTrue(ok)
            github_auth.release_graphql_slot('tok-healthy', 's2', elapsed_s=20.5, now=now)
            tid, _, wait = github_auth.select_token(resource='graphql', now=now, resolve=False)
            self.assertEqual((tid, wait), ('tok-healthy', 0.0))

    def test_inventory_double_504_halves_100_to_50_to_25(self):
        light_repo = {
            'id': 'R_1', 'nameWithOwner': 'org/mega',
            'isPrivate': False, 'isFork': False, 'isMirror': False,
            'pullRequests': {'totalCount': 0, 'pageInfo': {'hasNextPage': False, 'endCursor': None}, 'nodes': []},
        }
        queries = []

        def fake_graphql(query, **kwargs):
            queries.append(query)
            if len(queries) <= 2:
                raise HTTPError('https://api.github.com/graphql', 504, 'Gateway Timeout', {}, None)
            return {'repository': light_repo}

        with (patch.object(gh, 'graphql', side_effect=fake_graphql),
              patch.object(http_client, '_wait')):
            rows, nxt = gh.inventory('org/mega', cursor='CUR_1', line='pr', page_info={})
        self.assertEqual((rows, nxt), ([], None))
        self.assertIn('first:100', queries[0])
        self.assertIn('first:50', queries[1])
        self.assertIn('commits{totalCount}', queries[1])
        self.assertIn('first:25', queries[2])
        self.assertNotIn('commits{totalCount}', queries[2])

    def test_clock_jitter_never_raises_host_deferred_on_local_cpu_budget(self):
        # Sample finished 0.05s in the "future" relative to another process's clock.
        ok, _ = github_auth.try_acquire_graphql_slot('tok-j', 's1', max_inflight=4, budget_s=5.0, now=7000.0)
        self.assertTrue(ok)
        github_auth.release_graphql_slot('tok-j', 's1', elapsed_s=5.5, now=7000.05)
        ok, wait = github_auth.try_acquire_graphql_slot('tok-j', 's2', max_inflight=4, budget_s=5.0, now=7000.0)
        self.assertFalse(ok)
        self.assertLessEqual(wait, github_auth.BUDGET_WINDOW_S)


if __name__ == '__main__':
    unittest.main()
