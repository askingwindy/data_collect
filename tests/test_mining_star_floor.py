"""Offline star-floor scheduling and checkpoint recovery; no live mining or DB."""
from concurrent.futures import Future
from contextlib import redirect_stderr
from copy import deepcopy
from datetime import date
import io
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from scripts import mining_daemon as daemon


def part(stars='stars:0..999', **changes):
    sl = dict(tier=4, stars=stars, license=None, size=None,
              start='2008-01-01', end='2026-12-27', cursor=None, fetched=0)
    sl.update(changes)
    return sl


def state_for(slices, **changes):
    state = dict(tier_idx=4, pending=slices, exhausted=False, completed_slices=0,
                 split_slices=0, end_day='2026-12-27', priority_end_day='2026-12-27',
                 star_bands=[tier[0] for tier in daemon.SEARCH_TIERS], license_scope='source_policy')
    state.update(changes)
    return state


def completed():
    return dict(nodes=[], pages=1, next_slices=[], was_split=False, completed=True,
                deferred_exc=None)


class Pool:
    workers = 3

    def __init__(self, worker=None):
        self.calls = []
        self.worker = worker or (lambda sl: completed())

    def submit(self, sl, _size):
        self.calls.append(deepcopy(sl))
        result = Future()
        result.set_result(self.worker(sl))
        return result

    def pause(self):
        pass

    def resume(self):
        pass


def batch(root, state, pool=None, floor=0, **kwargs):
    return daemon.search_repos_batch(state, root / 'state', root / 'screen',
        1000, 50, 1, set(), {'stop': False}, root / 'log',
        process_pool=pool or Pool(), min_stars=floor, **kwargs)


class StarFloorTests(unittest.TestCase):
    def test_default_zero_keeps_legacy_query_and_cursor_unchanged(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            legacy = part('stars:>=20', legacy=True, min_size=500, license='mit',
                          cursor='old-cursor', fetched=100, cursor_history=['old-cursor'])
            original_query = daemon.build_search_query(legacy)
            pool = Pool()
            state = state_for([legacy], legacy_tail=True)
            _, _, _, stats = batch(root, state, pool)
            self.assertEqual(pool.calls, [legacy])
            self.assertEqual(daemon.build_search_query(pool.calls[0]), original_query)
            self.assertTrue(stats['coverage_complete'])
            self.assertNotIn('star_floor_deferred', state)
            self.assertEqual(stats['min_stars'], 0)

    def test_modern_fresh_crossing_splits_exactly_at_floor_on_every_axis(self):
        for stars in ('stars:0..999', 'stars:>=20'):
            with self.subTest(stars=stars):
                fresh = part(stars, size='500..900', open_splits=['size'],
                             start='2026-12-27T12:00:00Z', end='2026-12-27T12:00:59Z')
                state = state_for([fresh])
                daemon._prepare_search_star_floor(state, 500)
                active = state['pending'][0]
                parked = state['star_floor_deferred'][0]
                self.assertEqual(active['stars'], 'stars:>=500' if stars.endswith('20') else 'stars:500..999')
                self.assertEqual(parked['slice']['stars'], 'stars:20..499' if stars.endswith('20') else 'stars:0..499')
                for key in ('size', 'open_splits', 'start', 'end', 'cursor', 'fetched'):
                    self.assertEqual(active[key], fresh[key])
                    self.assertEqual(parked['slice'][key], fresh[key])
                self.assertEqual(state['completed_slices'], 0)
                self.assertFalse(daemon.search_progress(state)['search_coverage_complete'])

    def test_522_legacy_crossing_slices_are_parked_without_reissuing_queries(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            legacy = [part('stars:>=20', legacy=True, min_size=500, license='mit',
                           start=f'2008-01-{index % 28 + 1:02}',
                           cursor=f'cursor-{index}' if index < 2 else None,
                           fetched=50 if index < 2 else 0) for index in range(522)]
            state = state_for(deepcopy(legacy), legacy_tail=True)
            pool = Pool()
            _, _, _, stats = batch(root, state, pool, floor=500)
            self.assertEqual(pool.calls, [])
            self.assertEqual([record['slice'] for record in state['star_floor_deferred']], legacy)
            self.assertEqual({record['reason'] for record in state['star_floor_deferred']},
                             {'legacy_crosses_min_stars'})
            self.assertEqual(stats['star_floor_deferred_crossing_slices'], 522)
            self.assertTrue(stats['coverage_scope']['legacy_query_limits_preserved'])
            self.assertEqual(stats['completed_slices'], 0)
            self.assertTrue(stats['exhausted'])
            self.assertFalse(stats['coverage_complete'])

    def test_live_cursor_crossing_is_parked_and_lowering_floor_restores_exact_query(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            old = part('stars:20..999', cursor='retained', fetched=150,
                       cursor_history=['one', 'two', 'retained'])
            query = daemon.build_search_query(old)
            state = state_for([deepcopy(old)])
            first_pool = Pool()
            batch(root, state, first_pool, floor=500)
            self.assertEqual(first_pool.calls, [])
            self.assertEqual(state['star_floor_deferred'][0]['slice'], old)
            restored = daemon.load_repo_search_state(root / 'state', date(2026, 12, 27))
            resumed_pool = Pool()
            _, _, _, stats = batch(root, restored, resumed_pool, floor=20)
            self.assertEqual(resumed_pool.calls, [old])
            self.assertEqual(daemon.build_search_query(resumed_pool.calls[0]), query)
            self.assertEqual(stats['star_floor_deferred_slices'], 0)
            self.assertFalse(stats['coverage_complete'])  # explicit limited search

    def test_all_queues_are_gated_and_zero_restores_their_original_ranges(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            low = part('stars:0..99')
            priority = part('stars:100..199', priority=True, start='2026-12-28')
            remaining = part('stars:200..299')
            state = state_for([low], priority_pending=[priority], remaining_pending=[remaining])
            _, _, _, stats = batch(root, state, floor=500)
            self.assertEqual(stats['pages'], 0)
            self.assertEqual(stats['star_floor_deferred_slices'], 3)
            self.assertEqual({item['queue'] for item in state['star_floor_deferred']},
                             {'pending', 'priority_pending', 'remaining_pending'})
            pool = Pool()
            _, _, _, stats = batch(root, state, pool, floor=0)
            self.assertCountEqual(pool.calls, [low, priority, remaining])
            self.assertTrue(stats['coverage_complete'])
            self.assertEqual(stats['star_floor_deferred_slices'], 0)

    def test_lazily_generated_bands_and_legacy_ranges_cannot_bypass_floor(self):
        for legacy in (False, True):
            with self.subTest(legacy=legacy), TemporaryDirectory() as temp:
                state = state_for([], tier_idx=0, legacy_search=legacy)
                pool = Pool()
                _, _, _, stats = batch(Path(temp), state, pool, floor=500)
                self.assertTrue(all(daemon._search_star_bounds(sl)[0] >= 500 for sl in pool.calls))
                self.assertTrue(stats['exhausted'])
                self.assertEqual(stats['completed_slices'], len(pool.calls))
                if legacy:
                    self.assertEqual(pool.calls, [])
                    self.assertEqual(stats['star_floor_deferred_slices'], 0)
                    self.assertEqual(stats['star_floor_next_band'], 'stars:10..19')
                    self.assertEqual(state['tier_idx'], 0)
                else:
                    self.assertGreater(stats['star_floor_deferred_slices'], 0)

    def test_existing_528_slice_geometry_stays_lazy_and_restores_in_original_order(self):
        pending = [part('stars:>=20', legacy=True, min_size=500, license='mit',
                        start=f'2008-01-{index % 28 + 1:02}',
                        cursor=f'cursor-{index}' if index < 2 else None,
                        fetched=50 if index < 2 else 0) for index in range(522)]
        pending.insert(17, part('stars:500..999', start='2026-12-26'))
        priority = [dict(daemon.seed_tier_slices(tier, date(2026, 12, 27))[0], priority=True)
                    for tier in range(4)]
        state = state_for(pending, priority_pending=priority, remaining_pending=[part()],
                          legacy_search=True, tier_idx=0)
        original = deepcopy(state)
        with patch.object(daemon, '_legacy_tier_slices', side_effect=AssertionError('keep lazy')):
            daemon._prepare_search_star_floor(state, 1000)
        progress = daemon.search_progress(state)
        self.assertEqual(progress['search_pending_slices'], 4)
        self.assertEqual(progress['search_star_floor_deferred_slices'], 524)
        self.assertEqual(state['tier_idx'], 0)
        daemon._prepare_search_star_floor(state, 0)
        for key in ('pending', 'priority_pending', 'remaining_pending', 'tier_idx'):
            self.assertEqual(state[key], original[key])
        self.assertNotIn('star_floor_next_band', state)
        self.assertNotIn('star_floor_deferred', state)

    def test_mixed_active_and_deferred_ranges_retain_queue_positions_on_restore(self):
        pending = [part('stars:10..19', cursor='low1'), part('stars:1000..1999', cursor='high1'),
                   part('stars:20..29', cursor='low2'), part('stars:2000..2999', cursor='high2')]
        state = state_for(deepcopy(pending))
        daemon._prepare_search_star_floor(state, 500)
        daemon._prepare_search_star_floor(state, 0)
        self.assertEqual(state['pending'], pending)

    def test_restart_keeps_the_low_band_lazy_and_lowering_restores_before_advancing(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            pending = [part('stars:>=20', legacy=True, cursor='legacy-cursor', fetched=50),
                       part('stars:>=20', legacy=True, start='2026-12-26')]
            state = state_for(deepcopy(pending), legacy_search=True, tier_idx=0)
            daemon._prepare_search_star_floor(state, 1000)
            daemon.save_repo_search_state(root / 'state', state)
            with patch.object(daemon, '_legacy_tier_slices', side_effect=AssertionError('keep lazy')):
                restarted = daemon.load_repo_search_state(root / 'state', date(2026, 12, 27), min_stars=1000)
                self.assertEqual(restarted['tier_idx'], 0)
                self.assertEqual(len(restarted['star_floor_deferred']), 2)
                resumed = daemon.load_repo_search_state(root / 'state', date(2026, 12, 27), min_stars=0)
            self.assertEqual(resumed['tier_idx'], 0)
            self.assertEqual(resumed['pending'], pending)
            self.assertFalse(resumed['exhausted'])
            self.assertNotIn('star_floor_deferred', resumed)

    def test_deep_split_children_are_checked_before_dispatch(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            parent = part('stars:0..999', size='800..800',
                          start='2026-12-27T12:00:00Z', end='2026-12-27T12:00:00Z')
            def worker(sl):
                if sl['stars'] == 'stars:500..999':
                    return dict(completed(), completed=False, was_split=True,
                                next_slices=daemon.split_search_slice(sl))
                return completed()
            pool = Pool(worker)
            state = state_for([parent])
            _, _, _, stats = batch(root, state, pool, floor=500)
            self.assertEqual([sl['stars'] for sl in pool.calls],
                             ['stars:500..999', 'stars:750..999', 'stars:500..749'])
            self.assertEqual(stats['completed_slices'], 2)
            self.assertEqual(stats['star_floor_deferred_slices'], 1)
            self.assertEqual(state['star_floor_deferred'][0]['slice']['stars'], 'stars:0..499')

    def test_new_day_supplement_obeys_floor_without_losing_previous_parked_work(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            state = state_for([part('stars:0..499')])
            batch(root, state, floor=500)
            old_parked = deepcopy(state['star_floor_deferred'])
            state = daemon.load_repo_search_state(root / 'state', date(2026, 12, 28))
            pool = Pool()
            _, _, _, stats = batch(root, state, pool, floor=500)
            self.assertEqual(len(pool.calls), 5)
            self.assertTrue(all(sl['start'] == sl['end'] == '2026-12-28' for sl in pool.calls))
            self.assertTrue(all(daemon._search_star_bounds(sl)[0] >= 500 for sl in pool.calls))
            self.assertTrue(all(item in state['star_floor_deferred'] for item in old_parked))
            self.assertEqual(stats['star_floor_deferred_slices'], 2)
            self.assertFalse(stats['coverage_complete'])

    def test_raising_floor_does_not_rewrite_a_newly_saved_cursor(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            def worker(sl):
                return dict(completed(), completed=False,
                            next_slices=[dict(sl, cursor='next-page', fetched=50)])
            state = state_for([part()])
            batch(root, state, Pool(worker), floor=100, max_pages_per_batch=1)
            old = deepcopy(state['pending'][0])
            pool = Pool()
            _, _, _, stats = batch(root, state, pool, floor=500)
            self.assertEqual(pool.calls, [])
            self.assertIn(old, [item['slice'] for item in state['star_floor_deferred']])
            self.assertEqual(stats['star_floor_deferred_crossing_slices'], 1)

    def test_failed_checkpoint_write_preserves_the_callers_original_state(self):
        with TemporaryDirectory() as temp:
            state = state_for([part()])
            original = deepcopy(state)
            with patch.object(daemon, 'save_repo_search_state', side_effect=OSError('disk full')):
                with self.assertRaises(OSError):
                    batch(Path(temp), state, floor=500)
            self.assertEqual(state, original)

    def test_main_exits_when_only_deferred_work_remains_without_quota_or_search(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            state = state_for([part('stars:0..99')])
            with patch.dict(os.environ, {'DATACOLLECT_HTTP_PACE_DIR': str(root / 'pace')}), \
                    patch.object(daemon.signal, 'signal'), \
                    patch.object(daemon, 'load_registered', return_value=(set(), set(), 0, [])), \
                    patch.object(daemon, 'load_repo_search_state', return_value=state), \
                    patch.object(daemon, 'graphql_quota', side_effect=AssertionError('no quota probe')), \
                    patch.object(daemon, '_fetch_search_page', side_effect=AssertionError('no search')), \
                    patch.object(daemon, 'sleep_interruptible', side_effect=AssertionError('no idle loop')):
                self.assertEqual(daemon.main(['--work-dir', str(root), '--min-stars', '500']), 0)
            status = json.loads((root / 'daemon.status.json').read_text())
            self.assertEqual(status['stop_reason'], 'search_min_stars_reached')
            self.assertEqual(status['search_star_floor_deferred_slices'], 1)
            self.assertEqual(status['search_pending_slices'], 0)
            self.assertFalse(status['search_coverage_complete'])

    def test_negative_or_nonsearch_floor_is_rejected_before_database_access(self):
        for options in (['--min-stars', '-1'], ['--repo-source', 'gharchive', '--min-stars', '500']):
            with self.subTest(options=options), TemporaryDirectory() as temp:
                with patch.object(daemon, 'load_registered') as load, redirect_stderr(io.StringIO()):
                    with self.assertRaises(SystemExit) as raised:
                        daemon.main(['--work-dir', temp, *options])
                self.assertEqual(raised.exception.code, 2)
                load.assert_not_called()


if __name__ == '__main__':
    unittest.main()
