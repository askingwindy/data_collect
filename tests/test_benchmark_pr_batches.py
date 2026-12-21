"""The benchmark uses local inventory and mocked GraphQL results only."""
from contextlib import redirect_stdout
import io
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import threading
import unittest
from unittest.mock import patch
from urllib.error import HTTPError

from datacollect import github_native as gh, http_client as http
from scripts import benchmark_pr_batches as bench


def page(*nodes):
    return dict(nodes=nodes, totalCount=len(nodes), pageInfo=dict(hasNextPage=False, endCursor=None))


def pull(number):
    return dict(id=f'P{number}', number=number, state='MERGED', merged=True,
                title='original', body='sample private content', author=None, headRefOid='a'*40,
                createdAt='2025-01-01', closedAt='2025-01-02', mergedAt='2025-01-02',
                comments=page(), reviews=page(), reviewThreads=page(), closingIssuesReferences=page(),
                commits=page(dict(commit=dict(oid='a'*40))), changedFiles=1,
                files=page(dict(path='code.py', changeType='ADDED')))


class PrBenchmarkTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.object(gh, 'Opener', side_effect=AssertionError('Unexpected network call')))
        self.enterContext(patch.object(http, 'github_wait', return_value=0))
        self.enterContext(patch.object(http, '_thread', threading.local()))
        self.enterContext(patch.object(http, '_totals', {}))
        self.counts = dict(commits=1, reviewThreads=0, closingIssuesReferences=0)
        self.cohort = {'org/sample': {n: ('a'*40, self.counts) for n in range(1, 3)}}

    def test_offline_plans_same_cohort_across_repository_boundaries_without_cost_estimates(self):
        data = Path(self.enterContext(TemporaryDirectory())) / 'inventory.jsonl'
        rows = [dict(project='org/sample', number=n, headRefOid='a'*40, **self.counts) for n in range(1, 12)]
        rows.extend([dict(rows[0]), dict(project='org/second', number=1, changedFiles=201)])
        data.write_text(''.join(json.dumps(row) + '\n' for row in rows))
        with redirect_stdout(io.StringIO()) as out, patch.object(gh, 'graphql') as network:
            self.assertEqual(bench.main(['--inventory', str(data), '--fixed-baseline']), 0)
        network.assert_not_called()
        reports = [json.loads(line) for line in out.getvalue().splitlines()]
        self.assertEqual(len({r['cohort_digest'] for r in reports}), 1)
        self.assertEqual([r['first_requests_planned'] for r in reports], [4, 4, 3, 2, 2])
        self.assertEqual([r['first_nested_connections'] for r in reports], [264, 33, 33, 33, 33])
        self.assertTrue(all(r['extra_top_level_pages_estimate'] == 2 and 'graphql_cost' not in r for r in reports))

    def test_choices_share_only_within_a_batch_and_report_missing_measurements(self):
        directory = Path(self.enterContext(TemporaryDirectory()))
        paths = []
        for n, counts in enumerate((dict(commits=33, reviewThreads=9, closingIssuesReferences=2), self.counts), 1):
            path = directory / f'choices-{n}.json'
            path.write_text(json.dumps([dict(gh.candidate('org/sample', number=n), _pull_counts=counts)]))
            paths.append(str(path))
        with redirect_stdout(io.StringIO()) as out:
            self.assertEqual(bench.main(['--choices', *paths, '--batches', '1', '2']), 0)
        single, paired = (json.loads(line) for line in out.getvalue().splitlines())
        self.assertEqual(single['cohort_digest'], paired['cohort_digest'])
        self.assertEqual(paired['pinned_heads'], 0)
        self.assertEqual(paired['known_counts_by_field'], dict.fromkeys(gh.FIRST, 2))
        self.assertEqual(single['extra_top_level_pages_estimate'], 3)
        # The cheaper issue and thread expansions fit, but not 21 more parents.
        self.assertEqual(paired['avoided_top_level_pages_estimate'], 2)
        self.assertEqual(paired['extra_pages_by_field_estimate'], {'commits': 1})
        self.assertEqual(paired['first_nested_connections'], 26)

    def test_follow_ups_and_one_missing_alias_get_same_material_and_actual_metering(self):
        repo = dict(id='R', nameWithOwner='Org/Sample', isPrivate=False, isFork=False, isMirror=False,
                    defaultBranchRef=dict(target=dict(oid='a'*40)), description=None,
                    repositoryTopics=dict(nodes=[]))
        queries = []

        def graphql(query, **variables):
            queries.append(query)
            http._count('graphql_requests', 1)
            http._count('graphql_priced', 1)
            http._count('graphql_cost', 3)
            if 'node(id:' in query:
                return dict(node=dict(id='T', comments=page()))
            if 'p1:pullRequest' in query:
                # A new thread appeared after inventory. Only one alias is missing.
                return dict(repository=dict(repo, p1=dict(pull(1), reviewThreads=page(dict(id='T')))))
            number = 1 if 'number:1)' in query else 2
            return dict(repository=dict(repo, pullRequest=pull(number)))

        fixed, dynamic = dict(pr=2), dict(pr=2)
        with patch.object(gh, 'graphql', side_effect=graphql):
            expected = bench.measure(self.cohort, 1, True, fixed)
            actual = bench.measure(self.cohort, 5, False, dynamic)
        self.assertEqual(actual, expected)
        self.assertEqual(len(actual), 2)
        self.assertIn('commits(first:12)', queries[0])
        self.assertIn('commits(first:1)', queries[2])
        self.assertEqual((dynamic['fallbacks'], dynamic['page_requests'], dynamic['paged_pr']), (1, 1, 1))
        self.assertEqual((dynamic['graphql_requests'], dynamic['graphql_cost'], dynamic['graphql_unknown']), (3, 9, 0))
        self.assertNotIn('sample private content', json.dumps(dynamic))

    def test_drifted_head_is_excluded_from_detail_comparison(self):
        report = dict(pr=2)
        repo = dict(id='R', nameWithOwner='org/sample', isPrivate=False, isFork=False, isMirror=False,
                    defaultBranchRef=dict(target=dict(oid='a'*40)), description=None, repositoryTopics=dict(nodes=[]),
                    p1=dict(pull(1), headRefOid='b'*40), p2=pull(2))
        with patch.object(gh, 'graphql', return_value=dict(repository=repo)):
            result = bench.measure(self.cohort, 2, False, report)
        self.assertEqual(list(result), ['org/sample#2'])
        self.assertEqual(report['changed_heads'], ['org/sample#1'])
        self.assertEqual((report['failed'], report['unattempted']), (1, 0))

    def test_throttled_shared_query_is_unpriced_and_stops_before_next_batch(self):
        def throttled(*args, **kwargs):
            http._count('graphql_requests', 1)
            raise HTTPError('https://example.invalid', 429, 'limit', {}, None)

        self.cohort['other/sample'] = {3: (None, {})}
        report = dict(pr=3)
        with patch.object(gh, 'graphql', side_effect=throttled) as query:
            self.assertEqual(bench.measure(self.cohort, 2, False, report), {})
        query.assert_called_once()
        self.assertEqual((report['graphql_unknown'], report['graphql_cost'], report['stopped']), (1, 0, 'HTTP 429'))
        self.assertEqual((report['failed'], report['unattempted']), (2, 1))
