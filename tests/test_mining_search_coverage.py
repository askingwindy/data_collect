"""Offline search-cap coverage, screening recovery and status regressions."""
from datetime import date, datetime, timedelta
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from scripts import mining_daemon as daemon
from scripts.import_repo_volume import save_repo_volumes
from tests.test_repo_only_mining import FakeStore, repo_node


def leaf(**changes):
    return dict(tier=4, license=None, stars='stars:1..1', size='800..800',
                start='2026-12-27', end='2026-12-27', cursor=None, fetched=0, **changes)


def search_state(slices):
    return dict(tier_idx=4, end_day='2026-12-27', priority_end_day='2026-12-27',
                star_bands=[tier[0] for tier in daemon.SEARCH_TIERS], license_scope='source_policy',
                pending=slices, completed_slices=0, split_slices=0, exhausted=False)


class SearchCoverageTests(unittest.TestCase):
    def test_crowded_full_history_splits_at_observed_million_star_maximum(self):
        part = dict(leaf(), tier=0, stars='stars:>=100000',
                    start='2008-01-01', end='2026-12-27', size=None)
        node = dict(repo_node(), stargazerCount=1500000)
        with patch.object(daemon, '_fetch_search_page', return_value=(dict(
                repositoryCount=1200, nodes=[node],
                pageInfo=dict(hasNextPage=True, endCursor='page1')), 1, 0)) as fetch:
            turn = daemon._run_search_slice_turn(part, 50, 1, {'stop': False}, None)
        self.assertIn('stars:>=100000 ', fetch.call_args.args[0])
        self.assertIn('sort:stars-desc', fetch.call_args.args[0])
        self.assertEqual([sl['stars'] for sl in turn['next_slices']],
                         ['stars:>=1500000', 'stars:100000..1499999'])
        self.assertEqual(turn['nodes'], [(node, 1)])
        self.assertTrue(all(sl['start'] == part['start'] and sl['end'] == part['end']
                            and sl['cursor'] is None for sl in turn['next_slices']))
        # The high open tail terminates on date/size axes instead of doubling forever.
        high = turn['next_slices'][0]
        self.assertTrue(all(sl['stars'] == high['stars'] for sl in daemon.split_search_slice(high)))

    def test_previously_open_split_tail_can_use_newly_observed_higher_stars(self):
        part = dict(leaf(), tier=0, stars='stars:>=200000', start='2008-01-01',
                    open_splits=['stars'])
        children = daemon.split_search_slice(part, observed_stars=1500000)
        self.assertEqual([sl['stars'] for sl in children],
                         ['stars:>=1500000', 'stars:200000..1499999'])
        self.assertEqual(children[0]['open_splits'], ['stars'])
        equal = daemon.split_search_slice(children[0], observed_stars=1500000)
        self.assertTrue(all(sl['stars'] == 'stars:>=1500000' for sl in equal))
        self.assertEqual(date.fromisoformat(equal[0]['start']) - date.fromisoformat(equal[1]['end']),
                         timedelta(days=1))

    def test_finite_star_range_splits_before_dates_and_equal_stars_use_dates(self):
        part = dict(leaf(), stars='stars:100000..1499999', start='2008-01-01')
        children = daemon.split_search_slice(part)
        self.assertEqual([sl['stars'] for sl in children],
                         ['stars:800000..1499999', 'stars:100000..799999'])
        self.assertTrue(all(sl['start'] == part['start'] for sl in children))
        equal = daemon.split_search_slice(dict(part, stars='stars:1200000..1200000'))
        self.assertTrue(all(sl['stars'] == 'stars:1200000..1200000' for sl in equal))
        self.assertEqual(date.fromisoformat(equal[0]['start']) - date.fromisoformat(equal[1]['end']),
                         timedelta(days=1))

    def test_single_day_stars_precede_size_and_open_tails_terminate(self):
        current = dict(leaf(), stars='stars:0..999', size=None)
        halves = daemon.split_search_slice(current)
        self.assertEqual([part['stars'] for part in halves], ['stars:500..999', 'stars:0..499'])
        self.assertTrue(all(part['size'] is None for part in halves))
        current = dict(leaf(), stars='stars:>=100000', size='>=10000')
        # Always following a crowded open high tail must reach seconds, then stop.
        for steps in range(30):
            children = daemon.split_search_slice(current)
            if children is None:
                break
            current = children[0]
        else:
            self.fail('open numeric bounds split indefinitely')
        self.assertEqual(current['start'], current['end'])
        self.assertLess(steps, 25)
        self.assertIn('stars', current['open_splits'])
        self.assertIn('size', current['open_splits'])

    def test_time_children_cover_parent_to_the_second_without_overlap(self):
        parent = leaf()
        for _ in range(17):
            parts = daemon.split_search_slice(parent)
            if parts is None:
                break
            high, low = parts
            start = datetime.fromisoformat(low['start'])
            end = datetime.fromisoformat(high['end'])
            self.assertEqual(datetime.fromisoformat(high['start']) - datetime.fromisoformat(low['end']),
                             timedelta(seconds=1))
            self.assertEqual(start.date().isoformat(), '2026-12-27')
            self.assertEqual(end.date().isoformat(), '2026-12-27')
            self.assertIn('Z..2026-', daemon.build_search_query(high))
            parent = high
        self.assertEqual(parent['start'], parent['end'])

    def test_minimal_951_through_1000_are_fully_pageable_without_time_splitting(self):
        for count in (951, 1000):
            with self.subTest(count=count):
                calls = []
                def fetch(query, cursor, *_args):
                    calls.append((query, cursor))
                    offset = int(cursor or 0)
                    size = min(100, count - offset)
                    return dict(repositoryCount=count, nodes=[repo_node()] * size,
                                pageInfo=dict(hasNextPage=offset + size < count,
                                              endCursor=str(offset + size))), 1, 0
                with patch.object(daemon, '_fetch_search_page', side_effect=fetch):
                    turn = daemon._run_search_slice_turn(leaf(), 100, 20, {'stop': False}, None)
                self.assertTrue(turn['completed'])
                self.assertFalse(turn['was_split'])
                self.assertNotIn('uncovered', turn)
                self.assertEqual(len(turn['nodes']), count)
                self.assertEqual(len(calls), 10)
                self.assertTrue(all('created:2026-12-27..2026-12-27' in q for q, _ in calls))

    def test_repeated_or_missing_cursor_at_1000_is_uncovered_without_repeat_requests(self):
        for has_next, returned_cursor in ((True, 'same'), (False, 'same'), (True, None)):
            with self.subTest(has_next=has_next, cursor=returned_cursor):
                part = dict(leaf(), cursor='same', fetched=950)
                with patch.object(daemon, '_fetch_search_page', return_value=(dict(
                        repositoryCount=1000, nodes=[repo_node()] * 50,
                        pageInfo=dict(hasNextPage=has_next, endCursor=returned_cursor)), 1, 0)) as fetch:
                    turn = daemon._run_search_slice_turn(part, 50, 20, {'stop': False}, None)
                self.assertEqual(fetch.call_count, 1)
                self.assertEqual(len(turn['nodes']), 50)
                self.assertFalse(turn['completed'])
                self.assertEqual(turn['next_slices'], [])
                self.assertEqual(turn['uncovered']['reason'], 'search_cursor_stalled')
                self.assertEqual(turn['uncovered']['fetched'], 950)
                self.assertEqual(turn['uncovered']['cursor'], 'same')

    def test_cursor_cycle_is_detected_across_turn_checkpoint(self):
        part = dict(leaf(), cursor='first', fetched=900)
        with patch.object(daemon, '_fetch_search_page', side_effect=[
                (dict(repositoryCount=1000, nodes=[repo_node()] * 25,
                      pageInfo=dict(hasNextPage=True, endCursor='second')), 1, 0),
                (dict(repositoryCount=1000, nodes=[repo_node()] * 25,
                      pageInfo=dict(hasNextPage=True, endCursor='first')), 1, 0)]) as fetch:
            first = daemon._run_search_slice_turn(part, 25, 1, {'stop': False}, None)
            saved = json.loads(json.dumps(first['next_slices'][0]))
            second = daemon._run_search_slice_turn(saved, 25, 10, {'stop': False}, None)
        self.assertEqual(fetch.call_count, 2)
        self.assertFalse(second['completed'])
        self.assertEqual(second['next_slices'], [])
        self.assertEqual(second['uncovered']['reason'], 'search_cursor_stalled')
        self.assertEqual(second['uncovered']['fetched'], 925)

    def test_crowded_minute_splits_created_before_paging_cap(self):
        part = dict(leaf(), start='2026-12-27T12:00:00Z', end='2026-12-27T12:00:59Z')
        with patch.object(daemon, '_fetch_search_page', return_value=(dict(
                repositoryCount=1001, nodes=[repo_node()],
                pageInfo=dict(hasNextPage=True, endCursor='page1')), 1, 0)):
            turn = daemon._run_search_slice_turn(part, 50, 3, {'stop': False}, None)
        self.assertTrue(turn['was_split'])
        self.assertEqual([s['start'] for s in turn['next_slices']],
                         ['2026-12-27T12:00:30Z', '2026-12-27T12:00:00Z'])
        self.assertEqual([s['end'] for s in turn['next_slices']],
                         ['2026-12-27T12:00:59Z', '2026-12-27T12:00:29Z'])

    def test_uncovered_leaf_keeps_pages_and_continues_other_slices_for_both_worker_counts(self):
        for workers in (1, 2):
            with self.subTest(workers=workers), TemporaryDirectory() as temp:
                root = Path(temp)
                crowded = dict(leaf(), start='2026-12-27T12:00:00Z', end='2026-12-27T12:00:00Z')
                other = dict(leaf(), start='2026-12-26', end='2026-12-26')
                state = search_state([crowded, other])
                calls = []
                def fetch(query, cursor, *_args):
                    calls.append((query, cursor))
                    if 'T12:00:00Z' not in query:
                        node = repo_node(10)
                        node.update(id='R_other', nameWithOwner='org/other')
                        return dict(repositoryCount=1, nodes=[node], pageInfo=dict(hasNextPage=False)), 1, 0
                    offset = int(cursor or 0)
                    nodes = []
                    for number in range(offset, offset + 100):
                        node = repo_node(number + 1)
                        node.update(id=f'R_{number}', nameWithOwner=f'org/repo{number}')
                        nodes.append(node)
                    return dict(repositoryCount=1001, nodes=nodes,
                                pageInfo=dict(hasNextPage=True, endCursor=str(offset + 100))), 1, 0
                with patch.object(daemon, '_fetch_search_page', side_effect=fetch):
                    kept, _, _, stats = daemon.search_repos_batch(
                        state, root / 'state', root / 'screen', 2000, 100, workers,
                        set(), {'stop': False}, root / 'log')
                self.assertEqual(len(kept), 1001)
                self.assertEqual(len(calls), 11)
                self.assertEqual(stats['completed_slices'], 1)
                self.assertEqual(stats['uncovered_slices'], 1)
                self.assertTrue(stats['exhausted'])
                self.assertFalse(stats['coverage_complete'])
                saved = json.loads((root / 'state').read_text())
                gap = saved['uncovered_slices'][0]
                self.assertEqual(gap['fetched'], 1000)
                self.assertEqual(gap['cursor'], '1000')
                self.assertEqual(gap['start'], crowded['start'])
                self.assertEqual(gap['end'], crowded['end'])
                # New-day supplementation does not requeue the old uncovered range.
                resumed = daemon.load_repo_search_state(root / 'state', date(2026, 12, 28))
                self.assertEqual(resumed['uncovered_slices'], saved['uncovered_slices'])
                self.assertEqual(len(resumed['priority_pending']), 5)
                self.assertTrue(all(sl['start'] == sl['end'] == '2026-12-28'
                                    for sl in resumed['priority_pending']))

    def test_legacy_cursor_preserves_query_then_records_over_cap_boundary(self):
        part = dict(leaf(), legacy=True, min_size=500,
                    start='2026-12-27T12:00:00Z', end='2026-12-27T12:00:00Z',
                    cursor='legacy-position', fetched=950)
        query = daemon.build_search_query(part)
        with patch.object(daemon, '_fetch_search_page', return_value=(dict(
                repositoryCount=1200, nodes=[repo_node()] * 50,
                pageInfo=dict(hasNextPage=True, endCursor='last-accessible')), 1, 0)) as fetch:
            turn = daemon._run_search_slice_turn(part, 50, 3, {'stop': False}, None)
        self.assertEqual(fetch.call_args.args[:2], (query, 'legacy-position'))
        self.assertNotIn('sort:', query)
        self.assertFalse(turn['was_split'])
        self.assertFalse(turn['completed'])
        self.assertEqual(turn['uncovered']['query'], query)
        self.assertEqual(turn['uncovered']['cursor'], 'last-accessible')

    def test_legacy_splittable_slice_resumes_its_cursor_before_splitting_at_cap(self):
        part = dict(leaf(), stars='stars:5..9', legacy=True, min_size=500,
                    cursor='legacy-position', fetched=950)
        query = daemon.build_search_query(part)
        with patch.object(daemon, '_fetch_search_page', return_value=(dict(
                repositoryCount=1200, nodes=[repo_node()] * 50,
                pageInfo=dict(hasNextPage=True, endCursor='last-accessible')), 1, 0)) as fetch:
            turn = daemon._run_search_slice_turn(part, 50, 3, {'stop': False}, None)
        self.assertEqual(fetch.call_args.args[:2], (query, 'legacy-position'))
        self.assertTrue(turn['was_split'])
        self.assertNotIn('uncovered', turn)
        self.assertEqual([s['stars'] for s in turn['next_slices']], ['stars:8..9', 'stars:5..7'])
        self.assertTrue(all(sl['cursor'] is None and sl['legacy'] for sl in turn['next_slices']))
        self.assertTrue(all(sl['start'] == part['start'] and sl['end'] == part['end']
                            for sl in turn['next_slices']))


class SearchScreeningRecoveryTests(unittest.TestCase):
    def test_registered_identity_set_comes_from_existing_registry_read(self):
        class Registry:
            def query(self, sql):
                if 'data_source_registry' in sql:
                    return [dict(project='org/old', github_repo_id='R_known'),
                            dict(project='org/unverified', github_repo_id=None)]
                return []
            def close(self):
                pass
        ids = {'obsolete'}
        with patch.object(daemon, 'Store', return_value=Registry()):
            names, verified, count, _ = daemon.load_registered(registered_ids=ids)
        self.assertEqual(ids, {'R_known'})
        self.assertEqual(count, 2)
        self.assertEqual(names, {'org/old', 'org/unverified'})
        self.assertEqual(verified, {'org/old'})

    def test_only_actual_exclusions_become_screened_and_no_useless_known_fact_lookup(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            kept_node, excluded_node = repo_node(1), repo_node(2)
            excluded_node.update(id='R_bad', nameWithOwner='org/bad', isPrivate=True)
            seen = set()
            state = search_state([leaf()])
            with patch.object(daemon, '_fetch_search_page', return_value=(dict(
                    repositoryCount=2, nodes=[kept_node, excluded_node],
                    pageInfo=dict(hasNextPage=False)), 1, 0)):
                daemon.search_repos_batch(state, root / 'state', root / 'screen', 10, 50, 1,
                    set(), {'stop': False}, root / 'log', excluded_seen=seen)
                self.assertEqual(seen, {('repository', 'R_bad', 'not_original_public_or_empty')})
                self.assertEqual(state['pending_facts'], [])
                # A later natural encounter after the pending record was lost still registers a keep.
                state = search_state([leaf()])
                kept, _, scanned, stats = daemon.search_repos_batch(
                    state, root / 'state', root / 'screen', 1, 50, 1,
                    seen, {'stop': False}, root / 'log', excluded_seen=seen)
            self.assertEqual([r['project'] for r in kept], ['org/repo'])
            self.assertEqual(scanned, 1)
            self.assertEqual(stats['skipped_known'], 1)
            self.assertEqual(state['pending_facts'], [])
            lines = [json.loads(line) for line in (root / 'screen').read_text().splitlines()]
            self.assertEqual([r['verdict'] for r in lines], ['keep', 'exclude', 'keep'])

    def test_same_registered_id_logs_once_and_refreshes_renamed_source(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            node = repo_node(25000)
            node['nameWithOwner'] = 'org/renamed'
            duplicate = dict(node, nameWithOwner='org/other-alias')
            state = search_state([leaf()])
            with patch.object(daemon, '_fetch_search_page', return_value=(dict(
                    repositoryCount=2, nodes=[node, duplicate], pageInfo=dict(hasNextPage=False)), 1, 0)):
                kept, _, _, stats = daemon.search_repos_batch(
                    state, root / 'state', root / 'screen', 10, 50, 1, {'org/old'},
                    {'stop': False}, root / 'log', registered_projects={'org/old'}, registered_ids={'R_repo'})
            self.assertEqual(kept, [])
            self.assertEqual(stats['skipped_known'], 2)
            self.assertEqual(len(state['pending_facts']), 1)
            self.assertEqual(len((root / 'screen').read_text().splitlines()), 1)
            store = FakeStore([dict(source_id=1, project='org/old', github_repo_id='R_repo'),
                               dict(source_id=2, project='org/renamed', github_repo_id='R_conflict')])
            facts = state['pending_facts']
            save_repo_volumes(store, facts, daemon._registered_sources_for_rows(store, facts))
            self.assertEqual(store.counts, {1: 25000})
            self.assertEqual(store.sources[0]['project'], 'org/old')
            self.assertEqual(store.sources[1]['github_repo_id'], 'R_conflict')

    def test_withdrawn_low_volume_is_rechecked_but_compliance_exclusions_remain(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            path = root / 'screen'
            records = [dict(input='org/repo', verdict='exclude', reason='low_volume'),
                       dict(input='org/blocked', verdict='exclude', reason='blocked_license:BUSL-1.1')]
            path.write_text('\n'.join(map(json.dumps, records)) + '\n')
            seen = daemon.load_screened(path, verdicts={'exclude'}, ignore_low_volume=True)
            self.assertEqual(seen, {'org/blocked'})
            self.assertEqual(daemon.load_screened(path), {'org/repo', 'org/blocked'})
            self.assertEqual(daemon.load_screened(path, verdicts={'exclude'}),
                             {'org/repo', 'org/blocked'})
            (root / 'ecosystem-pool-raw.csv').write_text(
                'project,archive_prs\norg/repo,1\norg/blocked,2\norg/new,3\n')
            daemon.seed_initial_queue(root, root / 'queue', daemon.load_screened(path), set())
            self.assertEqual(daemon.load_queue(root / 'queue'), [{'project': 'org/new', 'archive_prs': 3}])
            blocked = dict(repo_node(), id='R_blocked', nameWithOwner='org/blocked')
            with patch.object(daemon, '_fetch_search_page', return_value=(dict(
                    repositoryCount=2, nodes=[repo_node(1), blocked], pageInfo=dict(hasNextPage=False)), 1, 0)):
                kept, _, _, _ = daemon.search_repos_batch(search_state([leaf()]), root / 'state', path,
                    1, 50, 1, seen, {'stop': False}, root / 'log', excluded_seen=seen)
            self.assertEqual([r['project'] for r in kept], ['org/repo'])
            self.assertEqual(len(path.read_text().splitlines()), 3)

    def test_search_and_quota_status_use_all_queues_and_report_gaps_after_stopping(self):
        for cooldown in (False, True):
            with self.subTest(cooldown=cooldown), TemporaryDirectory() as temp:
                root = Path(temp)
                state = search_state([leaf()])
                state.update(priority_pending=[dict(leaf(), priority=True)], remaining_pending=[leaf()],
                             uncovered_slices=[dict(leaf(), reason='search_result_cap')])
                writes = []
                real_write = daemon.atomic_write_json
                def write(path, payload):
                    if path.name == 'daemon.status.json':
                        writes.append(dict(payload))
                    real_write(path, payload)
                def sleep(_seconds, stop_flag):
                    stop_flag['stop'] = True
                stats = dict(pages=0, skipped_known=0, tier=4, pending_slices=3, completed_slices=0)
                quota = dict(remaining=0, reset=0) if cooldown else None
                with patch.dict(os.environ, {'DATACOLLECT_HTTP_PACE_DIR': str(root / 'pace')}), \
                        patch.object(daemon.signal, 'signal'), \
                        patch.object(daemon, 'load_registered', return_value=(set(), set(), 0, [])), \
                        patch.object(daemon, 'load_repo_search_state', return_value=state), \
                        patch.object(daemon, 'graphql_quota', return_value=quota), \
                        patch.object(daemon, 'search_repos_batch', return_value=([], {}, 0, stats)), \
                        patch.object(daemon, 'sleep_interruptible', side_effect=sleep), \
                        patch.object(daemon, 'atomic_write_json', side_effect=write):
                    daemon.main(['--work-dir', str(root), '--once'])
                phase = 'quota_cooldown' if cooldown else 'searching_repos'
                payload = next(item for item in writes if item['phase'] == phase)
                self.assertEqual(payload['search_pending_slices'], 3)
                self.assertEqual(payload['search_uncovered_slices'], 1)
                self.assertFalse(payload['search_coverage_complete'])
                self.assertEqual(writes[-1]['search_uncovered_slices'], 1)

    def test_exhausted_with_uncovered_ranges_is_not_reported_as_complete(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            state = search_state([])
            state.update(exhausted=True, uncovered_slices=[dict(leaf(), reason='search_result_cap')])
            with patch.dict(os.environ, {'DATACOLLECT_HTTP_PACE_DIR': str(root / 'pace')}), \
                    patch.object(daemon.signal, 'signal'), \
                    patch.object(daemon, 'load_registered', return_value=(set(), set(), 0, [])), \
                    patch.object(daemon, 'load_repo_search_state', return_value=state), \
                    patch.object(daemon, '_fetch_search_page', side_effect=AssertionError('no retry')):
                self.assertEqual(daemon.main(['--work-dir', str(root)]), 0)
            status = json.loads((root / 'daemon.status.json').read_text())
            self.assertEqual(status['stop_reason'], 'search_exhausted_with_uncovered_slices')
            self.assertEqual(status['search_pending_slices'], 0)
            self.assertEqual(status['search_uncovered_slices'], 1)
            self.assertFalse(status['search_coverage_complete'])


if __name__ == '__main__':
    unittest.main()
