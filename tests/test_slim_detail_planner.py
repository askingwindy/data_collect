"""Offline connection budgets and complete first-screen planning."""
import json
import os
import unittest
from unittest.mock import patch

from datacollect import github_native as gh
from tests.test_github_native import repo


class SlimDetailPlannerTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.dict(os.environ, dict(DATACOLLECT_PR_SLIM='1', DATACOLLECT_GROUPED='1'), clear=True))
        self.enterContext(patch.object(gh, 'Opener', side_effect=AssertionError('Unexpected network')))

    def row(self, number, **counts):
        hints = dict(commits=1, reviewThreads=0, closingIssuesReferences=0)
        hints.update(counts)
        return dict(gh.candidate('org/fixture', number=number),
                    boundary_note=json.dumps(dict(pull_counts=hints)))

    def test_automatic_prefix_leaves_remainder_for_next_claim(self):
        rows = [self.row(n, reviewThreads=1) for n in range(1, 21)]
        self.assertEqual(gh.pr_batch_size(rows), 20)
        self.assertEqual(gh.slim_detail_connections(rows), 141)
        self.assertEqual(gh.pr_batch_size([self.row(n) for n in range(1, 21)]), 20)
        with patch.dict(os.environ, DATACOLLECT_PR_BATCH='20'):
            self.assertEqual(gh.pr_batch_size(rows), 20)

    def test_leased_explicit_batch_is_split_with_budget_and_shared_metering(self):
        rows = [self.row(n, reviewThreads=2) for n in range(1, 21)]
        calls = []
        def request(project, numbers, group, **kwargs):
            calls.append(len(numbers))
            self.assertLessEqual(gh.slim_detail_connections(group), gh.SLIM_CONNECTION_BUDGET)
            return repo(**({f'p{n}': dict(number=n) for n in numbers} if len(numbers)>1
                          else dict(pullRequest=dict(number=numbers[0]))))
        with patch.dict(os.environ, DATACOLLECT_PR_BATCH='20'), patch.object(gh, '_repository', side_effect=request):
            gh.prefetch_details(rows)
        self.assertEqual(calls, [18, 2])
        self.assertEqual([row['_detail'][1]['number'] for row in rows], list(range(1, 21)))

    def test_known_large_discussion_fits_first_claim_without_extra_page(self):
        rows = [self.row(1, reviewThreads=40)] + [self.row(n) for n in range(2, 21)]
        take = gh.pr_batch_size(rows)
        self.assertEqual(take, 18)
        self.assertEqual(gh.first_pages(rows[:take], slim=True)[0]['reviewThreads'], 40)
        self.assertLessEqual(gh.slim_detail_connections(rows[:take]), gh.SLIM_CONNECTION_BUDGET)

    def test_explicit_unknown_batch_keeps_one_shared_request(self):
        rows = [dict(gh.candidate('org/fixture', number=n)) for n in range(1, 21)]
        with patch.dict(os.environ, DATACOLLECT_PR_BATCH='20'), patch.object(gh, '_repository', return_value=repo(**{
                f'p{n}': dict(number=n) for n in range(1, 21)})) as query:
            gh.prefetch_details(rows)
        query.assert_called_once()
        self.assertEqual(len(query.call_args.args[1]), 20)

    def test_generator_input_and_unknown_tail_preserve_current_prefix(self):
        rows = [self.row(n) for n in range(1, 100)] + [{}]
        self.assertEqual(gh.pr_batch_size(rows), 20)
        row = self.row(1, reviewThreads=40)
        self.assertEqual(gh.first_pages(iter([row]), slim=True), gh.first_pages([row], slim=True))

    def test_known_flat_connections_fill_to_hundred_unknowns_stay_small(self):
        row = self.row(1, comments=145, reviews=80, commits=118, changed_files=77)
        sizes = gh.first_pages([row], slim=True)[0]
        self.assertEqual({k:sizes[k] for k in ('comments','reviews','commits','files')},
                         dict(comments=100, reviews=80, commits=100, files=100))
        unknown = gh.first_pages([{}], slim=True)[0]
        self.assertEqual(unknown, dict(gh.SLIM_FIRST, commits=100, files=100))
        for key, count in sizes.items():
            self.assertIn(f'{key}(first:{max(1,count)})', gh._pull_fields(sizes, slim=True))

    def test_whole_page_savings_spend_only_spare_budget(self):
        large = self.row(1, reviewThreads=112, closingIssuesReferences=3)
        sizes = gh.first_pages([large], slim=True)[0]
        self.assertEqual(sizes['reviewThreads'], 12)
        self.assertEqual(sizes['closingIssuesReferences'], 3)
        self.assertEqual(gh.slim_detail_connections([large]), 25)
        rows = [self.row(n, reviewThreads=9, closingIssuesReferences=1) for n in range(1, 21)]
        take = gh.pr_batch_size(rows)
        self.assertEqual(take, 8)
        self.assertLessEqual(gh.slim_detail_connections(rows[:take]), gh.SLIM_CONNECTION_BUDGET)

    def test_zero_hints_query_current_ids_without_nested_discussion(self):
        sizes = gh.first_pages([self.row(1)], slim=True)[0]
        query = gh._pull_fields(sizes, slim=True)
        self.assertIn('reviewThreads(first:1){' + gh.PAGE + ' nodes{id}}', query)
        self.assertIn('closingIssuesReferences(first:1)', query)
        self.assertNotIn('timelineItems', query)
        self.assertEqual(gh.slim_detail_connections([self.row(1)]), 7)

    def test_invalid_counts_keep_unknown_page_sizes_and_five_item_claim(self):
        rows = [dict(boundary_note=note) for note in ('invalid', '[]', 'null')]
        self.assertEqual(gh.first_pages(rows, slim=True), [dict(gh.SLIM_FIRST, commits=100, files=100)]*3)
        self.assertEqual(gh.pr_batch_size(rows), 5)
