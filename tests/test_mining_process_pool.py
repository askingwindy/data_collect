"""Offline page scheduling, recovery and spawn lifecycle checks. No live mining."""
from concurrent.futures import Future, ThreadPoolExecutor
from concurrent.futures.process import BrokenProcessPool
from copy import deepcopy
from contextlib import redirect_stderr
import io
import json
import os
from pathlib import Path
import threading
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from scripts import mining_daemon as daemon
from tests.test_mining_search_coverage import leaf, search_state
from tests.test_repo_only_mining import repo_node


def complete(sl, name=None):
    node = dict(repo_node(), id='R_' + (name or sl['start']),
                nameWithOwner='org/' + (name or sl['start']))
    return dict(nodes=[(node, 1)], pages=1, next_slices=[], was_split=False,
                completed=True, deferred_exc=None,
                request_stats=dict(requests=1, points=2, unknown_requests=0))


class FakePool:
    """Same parent-facing API, deterministic scalar worker replies."""
    def __init__(self, worker, workers=3):
        self.workers = workers
        self.worker = worker
        self.calls = []
        self.pauses = self.resumes = self.invalidations = 0

    def submit(self, sl, size):
        self.calls.append(deepcopy(sl))
        value = self.worker(sl, size)
        if isinstance(value, Future):
            return value
        fut = Future()
        fut.set_result(value)
        return fut

    def pause(self):
        self.pauses += 1

    def resume(self):
        self.resumes += 1

    def invalidate(self):
        self.invalidations += 1


def run_batch(root, state, pool, *, budget=20, stop=None, **kwargs):
    return daemon.search_repos_batch(
        state, root / 'state', root / 'screen', 10000, 50, 9,
        set(), stop or {'stop': False}, root / 'log', process_pool=pool,
        max_pages_per_batch=budget, **kwargs)


class SearchProcessSchedulerTests(unittest.TestCase):
    def test_new_day_low_band_cannot_pass_retained_high_band_or_unseeded_next_band(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            high = dict(leaf(), tier=0, stars='stars:>=100000', cursor='retained', fetched=50)
            low = dict(leaf(), tier=4, priority=True, stars='stars:0..999', start='2026-12-28')
            state = search_state([high])
            state.update(tier_idx=0, priority_pending=[low])
            pool = FakePool(lambda sl, _: complete(sl), workers=3)
            run_batch(root, state, pool, budget=2)
            self.assertEqual([sl['tier'] for sl in pool.calls], [0, 1])
            self.assertEqual(pool.calls[0]['cursor'], 'retained')
            self.assertEqual(state['priority_pending'], [low])

    def test_split_star_children_wait_for_higher_band_before_lower_dispatch(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            higher = dict(leaf(), tier=0, stars='stars:>=1500000')
            lower = dict(leaf(), tier=0, stars='stars:100000..1499999')
            state = search_state([lower, higher])
            state['tier_idx'] = 0
            high_done = False
            def worker(sl, _size):
                nonlocal high_done
                if sl['stars'] == higher['stars']:
                    def finish():
                        nonlocal high_done
                        high_done = True
                        return complete(sl, 'million')
                    return executor.submit(finish)
                self.assertTrue(high_done)
                return complete(sl, 'lower')
            with ThreadPoolExecutor(max_workers=2) as executor:
                pool = FakePool(worker, workers=2)
                run_batch(root, state, pool, budget=2)
            self.assertEqual([sl['stars'] for sl in pool.calls], [higher['stars'], lower['stars']])

    def test_parallel_replies_and_pending_registration_sort_actual_stars(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            first = dict(leaf(), start='2026-12-25')
            second = dict(leaf(), start='2026-12-26')
            state = search_state([first, second])
            state['pending_registration'] = [dict(project='org/retry', stars=50000)]
            delayed = Future()
            def worker(sl, _size):
                if sl['start'] == first['start']:
                    return delayed
                result = complete(sl, 'low')
                result['nodes'][0][0]['stargazerCount'] = 100000
                high = complete(first, 'million')
                high['nodes'][0][0]['stargazerCount'] = 1500000
                delayed.set_result(high)
                return result
            kept, _, _, _ = run_batch(root, state, FakePool(worker, workers=2), budget=2)
            self.assertEqual([row['stars'] for row in kept], [1500000, 100000])
            self.assertEqual([row['project'] for row in state['pending_registration']],
                             ['org/million', 'org/low', 'org/retry'])

    def test_split_refills_same_band_without_early_lower_band_dispatch(self):
        barrier = threading.Barrier(2)
        with TemporaryDirectory() as temp, ThreadPoolExecutor(max_workers=2) as executor:
            root = Path(temp)
            parent = dict(leaf(), tier=0, stars='stars:>=100000', start='2026-12-25')
            state = search_state([parent])
            state['tier_idx'] = 0
            def worker(sl, _size):
                self.assertEqual(sl['tier'], 0)
                if sl['start'] == parent['start']:
                    result = complete(sl)
                    result.update(was_split=True, completed=False, next_slices=[
                        dict(sl, start='2026-12-26'), dict(sl, start='2026-12-27')])
                    return result
                def child():
                    barrier.wait(timeout=3)
                    return complete(sl)
                return executor.submit(child)
            pool = FakePool(worker, workers=2)
            _, _, _, stats = run_batch(root, state, pool, budget=3)
            self.assertEqual(len(pool.calls), 3)
            self.assertEqual(stats['peak_inflight'], 2)
            self.assertEqual(state['split_slices'], 1)
            self.assertFalse(state['exhausted'])
            self.assertEqual(state['tier_idx'], 1)

    def test_reserved_page_budget_and_duplicate_ownership(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            sl = leaf()
            slices = [sl, dict(sl)] + [dict(sl, start=f'2026-12-{day:02}') for day in range(20, 26)]
            state = search_state(slices)
            pool = FakePool(lambda sl, _size: complete(sl), workers=5)
            _, _, _, stats = run_batch(root, state, pool, budget=2)
            self.assertEqual(stats['pages'], 2)
            self.assertEqual(len(pool.calls), 2)
            self.assertNotEqual(pool.calls[0]['start'], pool.calls[1]['start'])
            self.assertEqual(len(state['pending']), 5)
            self.assertEqual(stats['workers'], 5)  # Never multiplied by screen_workers=9.

    def test_longest_defer_stops_dispatch_and_preserves_other_success(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            slices = [dict(leaf(), start=f'2026-12-{day:02}') for day in range(20, 24)]
            def worker(sl, _size):
                if sl['start'].endswith('20'):
                    return complete(sl)
                result = complete(sl)
                delay = 200 if sl['start'].endswith('22') else 60
                result.update(nodes=[], pages=0, next_slices=[sl], completed=False,
                              deferred=dict(url='https://api.github.com/graphql', retry_after=delay))
                return result
            state = search_state(slices)
            pool, deferred = FakePool(worker), {}
            kept, _, _, stats = run_batch(root, state, pool, deferred_out=deferred)
            self.assertEqual(len(pool.calls), 3)
            self.assertEqual(len(kept), 1)
            self.assertGreaterEqual(deferred['exc'].retry_after, 200)
            self.assertEqual(len(state['pending']), 3)
            self.assertEqual(len(state['pending_registration']), 1)
            self.assertFalse(state['exhausted'])
            self.assertEqual(stats['requests'], 3)
            self.assertEqual(stats['points'], 6)

    def test_submit_failure_and_broken_worker_keep_original_slices(self):
        for on_submit in (True, False):
            with self.subTest(on_submit=on_submit), TemporaryDirectory() as temp:
                root = Path(temp)
                slices = [dict(leaf(), start=f'2026-12-{day:02}') for day in range(20, 23)]
                state = search_state(slices)
                def worker(sl, _size):
                    if sl['start'].endswith('20'):
                        return complete(sl)
                    error = BrokenProcessPool('offline simulated child exit')
                    if on_submit:
                        raise error
                    fut = Future()
                    fut.set_exception(error)
                    return fut
                pool, deferred = FakePool(worker, workers=2), {}
                kept, _, _, _ = run_batch(root, state, pool, deferred_out=deferred)
                self.assertEqual(len(kept), 1)
                self.assertEqual(len(state['pending']), 2)
                self.assertEqual(pool.invalidations, 1)
                self.assertIsInstance(deferred['exc'], BrokenProcessPool)
                self.assertFalse(state['exhausted'])

    def test_merge_failure_retains_page_and_other_registered_candidates(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            slices = [dict(leaf(), start=f'2026-12-{day:02}') for day in range(20, 22)]
            state = search_state(slices)
            original = daemon.evaluate_search_repo_node
            def evaluate(node, **kwargs):
                if node['nameWithOwner'].endswith('21'):
                    raise ValueError('offline malformed repository')
                return original(node, **kwargs)
            deferred = {}
            with patch.object(daemon, 'evaluate_search_repo_node', side_effect=evaluate):
                kept, _, _, _ = run_batch(root, state, FakePool(lambda sl, _: complete(sl)),
                                           deferred_out=deferred)
            self.assertEqual(len(kept), 1)
            self.assertEqual([sl['start'] for sl in state['pending']], ['2026-12-21'])
            self.assertEqual(len(state['pending_registration']), 1)
            self.assertIsInstance(deferred['exc'], ValueError)

    def test_checkpoint_write_failure_keeps_original_state_and_seen(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            state = search_state([leaf()])
            state['pending_registration'] = [dict(project='org/old')]
            daemon.save_repo_search_state(root / 'state', state)
            before, disk_before = deepcopy(state), (root / 'state').read_bytes()
            seen = {'org/already'}
            with patch.object(daemon, 'save_repo_search_state', side_effect=OSError('disk full')):
                with self.assertRaises(OSError):
                    daemon.search_repos_batch(state, root / 'state', root / 'screen', 1, 50, 1,
                        seen, {'stop': False}, root / 'log',
                        process_pool=FakePool(lambda sl, _: complete(sl)))
            self.assertEqual(state, before)
            self.assertEqual((root / 'state').read_bytes(), disk_before)
            self.assertEqual(seen, {'org/already'})

    def test_stop_drains_successful_inflight_without_dispatching_new_pages(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            flag = {'stop': False}
            state = search_state([leaf(), dict(leaf(), start='2026-12-26')])
            def worker(sl, _size):
                flag['stop'] = True
                return complete(sl)
            pool = FakePool(worker)
            kept, _, _, _ = run_batch(root, state, pool, stop=flag)
            self.assertEqual(len(pool.calls), 1)
            self.assertEqual(len(kept), 1)
            self.assertEqual(len(state['pending']), 1)
            self.assertEqual(len(state['pending_registration']), 1)

    def test_process_reply_contains_only_serializable_defer_and_no_child_writes(self):
        sl = leaf()
        def fetch(_query, _cursor, _size, _stop, log):
            daemon.append_jsonl(log, dict(event='search_page_failed', attempts=1))
            raise daemon.HostDeferred('https://api.github.com/graphql', 90)
        with patch.object(daemon, '_fetch_search_page', side_effect=fetch), \
                patch.object(daemon, 'save_repo_search_state', side_effect=AssertionError('child save')):
            result = daemon._search_process_page(sl, 50, 300)
        json.dumps(result)
        self.assertNotIn('deferred_exc', result)
        self.assertGreaterEqual(result['deferred']['retry_after'], 90)
        self.assertEqual(result['next_slices'], [sl])
        self.assertEqual(result['events'][0]['event'], 'search_page_failed')

    def test_one_worker_ordinary_failure_yields_to_same_band_next_cycle(self):
        for processes in (False, True):
            with self.subTest(processes=processes), TemporaryDirectory() as temp:
                root = Path(temp)
                bad = dict(leaf(), tier=0, stars='stars:>=100000', priority=True,
                           start='2026-12-20', cursor='keep-original-cursor', fetched=50)
                good = dict(bad, start='2026-12-21', cursor=None, fetched=0)
                lower = dict(bad, tier=1, stars='stars:50000..99999', start='2026-12-22')
                state = search_state([])
                state['priority_pending'] = [bad, good, lower]
                calls = []
                def worker(sl, _size):
                    calls.append(sl['start'])
                    if sl['start'] == bad['start']:
                        fut = Future()
                        fut.set_exception(ValueError('malformed repository search'))
                        return fut
                    return complete(sl)
                def fetch(query, cursor, *_args):
                    if bad['start'] in query:
                        calls.append(bad['start'])
                        raise ValueError('malformed repository search')
                    calls.append(good['start'])
                    return dict(repositoryCount=1, nodes=[repo_node()],
                                pageInfo=dict(hasNextPage=False)), 1, 0
                pool = FakePool(worker, workers=1) if processes else None
                with patch.object(daemon, '_fetch_search_page', side_effect=fetch):
                    deferred = {}
                    daemon.search_repos_batch(state, root / 'state', root / 'screen', 100, 50, 1,
                        set(), {'stop': False}, root / 'log', process_pool=pool,
                        max_pages_per_batch=1, deferred_out=deferred)
                    self.assertIsInstance(deferred['exc'], (ValueError, RuntimeError))
                    self.assertEqual(state['priority_pending'], [good, bad, lower])
                    self.assertEqual(state['priority_pending'][1]['cursor'], 'keep-original-cursor')
                    kept, _, _, _ = daemon.search_repos_batch(
                        state, root / 'state', root / 'screen', 100, 50, 1,
                        set(), {'stop': False}, root / 'log', process_pool=pool,
                        max_pages_per_batch=1)
                self.assertEqual(calls, [bad['start'], good['start']])
                self.assertEqual(len(kept), 1)
                self.assertEqual(state['priority_pending'], [bad, lower])
                self.assertFalse(state['exhausted'])

    def test_empty_nodes_with_next_page_record_uncovered_without_false_completion(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            sl = dict(leaf(), cursor='original', fetched=50)
            state = search_state([sl])
            with patch.object(daemon, '_fetch_search_page', return_value=(dict(
                    repositoryCount=2000, nodes=[],
                    pageInfo=dict(hasNextPage=True, endCursor='untrusted-next')), 1, 0)):
                _, _, _, stats = daemon.search_repos_batch(
                    state, root / 'state', root / 'screen', 100, 50, 1,
                    set(), {'stop': False}, root / 'log')
            self.assertEqual(stats['completed_slices'], 0)
            self.assertFalse(stats['coverage_complete'])
            self.assertEqual(state['split_slices'], 0)
            gap = state['uncovered_slices'][0]
            self.assertEqual(gap['reason'], 'search_empty_page')
            self.assertEqual((gap['cursor'], gap['fetched']), ('original', 50))
            self.assertEqual(gap['query'], daemon.build_search_query(sl))

    def test_direct_multi_page_turn_keeps_success_when_later_response_is_malformed(self):
        first = dict(repositoryCount=2, nodes=[repo_node()],
                     pageInfo=dict(hasNextPage=True, endCursor='next'))
        with patch.object(daemon, '_fetch_search_page', side_effect=[
                (first, 1, 0), ValueError('malformed repository search')]):
            turn = daemon._run_search_slice_turn(leaf(), 50, 3, {'stop': False}, None)
        self.assertEqual(turn['pages'], 1)
        self.assertEqual(len(turn['nodes']), 1)
        self.assertEqual(turn['next_slices'][0]['cursor'], 'next')
        self.assertFalse(turn['completed'])
        self.assertIn('malformed', turn['error'])

    def test_child_events_and_request_costs_are_written_by_parent(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            result = complete(leaf())
            result.update(events=[dict(event='search_page_halve', from_size=50, to_size=25)],
                          request_stats=dict(requests=3, points=2, unknown_requests=2))
            _, _, _, stats = run_batch(root, search_state([leaf()]), FakePool(lambda *_: result))
            self.assertEqual((stats['requests'], stats['points'], stats['unknown_requests']), (3, 2, 2))
            self.assertIn('search_page_halve', (root / 'log').read_text())

    def test_parallel_slices_dispatches_distinct_star_ranges_but_keeps_modern_ahead_of_legacy(self):
        barrier = threading.Barrier(2)
        with TemporaryDirectory() as temp, ThreadPoolExecutor(max_workers=2) as executor:
            root = Path(temp)
            high = dict(leaf(), tier=4, stars='stars:939..946', start='2008-01-01', end='2026-12-26')
            mid = dict(leaf(), tier=4, stars='stars:878..938', start='2008-01-01', end='2026-12-26')
            old = dict(leaf(), tier=0, stars='stars:>=20', legacy=True, start='2026-01-01', end='2026-01-14')
            state = search_state([old, mid, high])
            state['tier_idx'] = 4
            modern_done = 0
            def worker(sl, _size):
                nonlocal modern_done
                if not sl.get('legacy'):
                    def run_modern():
                        nonlocal modern_done
                        barrier.wait(timeout=3)
                        modern_done += 1
                        return complete(sl, sl['stars'])
                    return executor.submit(run_modern)
                self.assertEqual(modern_done, 2)
                return complete(sl, 'legacy')
            pool = FakePool(worker, workers=3)
            _, _, _, stats = run_batch(root, state, pool, budget=3, parallel_slices=True)
            self.assertEqual(stats['peak_inflight'], 2)
            self.assertEqual([sl['stars'] for sl in pool.calls[:2]], ['stars:939..946', 'stars:878..938'])
            self.assertEqual(pool.calls[2]['stars'], 'stars:>=20')

    def test_graphql_slot_busy_switches_to_idle_token_without_waiting(self):
        from urllib.request import Request
        from datacollect import github_auth, http_client

        class FakeRaw:
            status = 200
            headers = {'X-RateLimit-Resource': 'graphql', 'X-RateLimit-Remaining': '4999',
                       'X-RateLimit-Reset': str(int(daemon.time.time()) + 3600)}
            def read(self, _n=-1):
                return b'{"data":{}}'
            def close(self):
                pass
            def release_conn(self):
                pass

        class FakeUrllibPool:
            def __init__(self):
                self.auth_headers = []
            def request(self, _method, _url, headers=None, **_kw):
                self.auth_headers.append((headers or {}).get('Authorization'))
                return FakeRaw()

        with TemporaryDirectory() as temp:
            tokens_path = Path(temp) / 'tokens.json'
            tokens_path.write_text(json.dumps([
                {'id': 'acct-1', 'type': 'token', 'token': 'tok-1'},
                {'id': 'acct-2', 'type': 'token', 'token': 'tok-2'},
            ]), encoding='utf-8')
            fake_pool = FakeUrllibPool()
            env = {
                'DATACOLLECT_GITHUB_TOKENS_FILE': str(tokens_path),
                'DATACOLLECT_HTTP_PACE_DIR': str(Path(temp) / 'pace'),
                'DATACOLLECT_GRAPHQL_MAX_INFLIGHT': '1',
                'DATACOLLECT_GRAPHQL_INTERVAL': '0',
            }
            with patch.dict(os.environ, env, clear=False), \
                    patch.object(http_client, '_pool', return_value=fake_pool), \
                    patch.object(http_client, '_wait', side_effect=AssertionError('should not sleep when acct-2 is idle')):
                github_auth.reset_pool_cache()
                try:
                    # Occupy acct-1's single inflight slot, then force first select_token call
                    # to simulate two workers racing onto acct-1 simultaneously.
                    ok, _ = github_auth.try_acquire_graphql_slot('acct-1', 'held-slot', interval=0.0, max_inflight=1)
                    self.assertTrue(ok)
                    real_select = github_auth.select_token
                    first_call = {'used': False}
                    def racing_select(**kwargs):
                        if not first_call['used'] and 'acct-1' not in set(kwargs.get('exclude') or ()):
                            first_call['used'] = True
                            return 'acct-1', 'tok-1', 0.0
                        return real_select(**kwargs)
                    with patch.object(github_auth, 'select_token', side_effect=racing_select), \
                            http_client.mining_graphql_limits(300):
                        req = Request('https://api.github.com/graphql', data=b'{"query":"{viewer{login}}"}')
                        with http_client.Opener(None).open(req, timeout=10) as resp:
                            self.assertEqual(resp.status, 200)
                    self.assertEqual(fake_pool.auth_headers, ['Bearer tok-2'])
                finally:
                    github_auth.release_graphql_slot('acct-1', 'held-slot', record_sample=False)
                    github_auth.reset_pool_cache()

    def test_invalid_process_options_are_rejected_before_any_database_access(self):
        for options in (['--search-processes', '-1'], ['--search-processes', '17'],
                        ['--search-processes', '1', '--repo-source', 'gharchive'],
                        ['--search-parallel-slices', '--repo-source', 'gharchive'],
                        ['--quota-floor', '-1']):
            with self.subTest(options=options), TemporaryDirectory() as temp, \
                    patch.object(daemon, 'Store', side_effect=AssertionError('database access')):
                with self.assertRaises(SystemExit) as exc, redirect_stderr(io.StringIO()):
                    daemon.main(['--work-dir', temp] + options)
                self.assertEqual(exc.exception.code, 2)


class SpawnLifecycleTests(unittest.TestCase):
    def test_spawn_pool_reuses_child_closes_and_rebuilds_after_crash(self):
        pool = daemon.SearchProcessPool(1, 300)
        self.assertEqual(pool.context.get_start_method(), 'spawn')
        self.assertIsNone(pool.executor)
        try:
            pool.pause()  # A stopped worker must never issue a request.
            reply = pool.submit(leaf(), 50).result(timeout=10)
            self.assertEqual(reply['pages'], 0)
            self.assertEqual(reply['request_stats']['requests'], 0)
            first_pid = pool.executor.submit(os.getpid).result(timeout=5)
            self.assertNotEqual(first_pid, os.getpid())
            self.assertEqual(pool.executor.submit(os.getpid).result(timeout=5), first_pid)
            with self.assertRaises(BrokenProcessPool):
                pool.executor.submit(os._exit, 9).result(timeout=5)
            pool.invalidate()
            self.assertIsNone(pool.executor)
            pool.submit(leaf(), 50).result(timeout=10)
            self.assertNotEqual(pool.executor.submit(os.getpid).result(timeout=5), first_pid)
        finally:
            pool.close()
        self.assertIsNone(pool.executor)


if __name__ == '__main__':
    unittest.main()
