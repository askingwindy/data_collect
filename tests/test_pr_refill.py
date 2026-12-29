"""PR collector refill contracts. All network and persistence use offline fixtures."""
from contextlib import nullcontext, redirect_stdout
from io import StringIO
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
from threading import Event
from time import time, time_ns
import unittest
from unittest.mock import Mock, patch
from urllib.error import HTTPError

from datacollect import github_native as gh, pipeline, pr_refill
from datacollect import __main__ as cli
from scripts import single_machine
from datacollect.store import Store, TaskOwnershipError
from datacollect.git_material import GitObjects


def pull(number=1, **changes):
    return dict(number=number, mergedAt='2020-01-01T00:00:00Z', headRefOid='a' * 40,
                additions=1, deletions=0, changedFiles=1, commits=dict(totalCount=1),
                reviewThreads=dict(totalCount=0), closingIssuesReferences=dict(totalCount=0),
                comments=dict(totalCount=0), reviews=dict(totalCount=0), body='真实说明') | changes


def repository(*pulls, more=False, cursor=None, total=None, **changes):
    return dict(id='R_fixture', nameWithOwner='new/fixture', isPrivate=False, isFork=False,
                isMirror=False, pullRequests=dict(nodes=list(pulls),
                totalCount=len(pulls) if total is None else total,
                pageInfo=dict(hasNextPage=more, endCursor=cursor))) | changes


class MergedPageTests(unittest.TestCase):
    def test_light_query_uses_stable_id_and_keeps_small_changes(self):
        with patch.object(gh, 'graphql', return_value=dict(node=repository(pull()))) as request:
            result = gh.merged_pr_page('old/fixture', repository_id='R_fixture')
        query = request.call_args.args[0]
        self.assertIn('node(id:$id)', query)
        self.assertIn('first:100', query)
        self.assertIn('states:[MERGED]', query)
        self.assertIn('direction:DESC', query)
        self.assertIn(' body', query)
        self.assertIn('title author{login}', query)
        self.assertNotIn('files(', query)
        self.assertIn('comments{totalCount}', query)
        self.assertIn('reviews{totalCount}', query)
        self.assertEqual(request.call_args.kwargs, dict(id='R_fixture', after=None))
        row, = result['rows']
        self.assertEqual((row['project'], row['_repository_id'], row['_head_sha']),
                         ('new/fixture', 'R_fixture', 'a' * 40))
        self.assertEqual(row['_pull_counts']['reviewThreads'], 0)
        self.assertEqual(row['_pull_counts']['changedFiles'], 1)
        self.assertEqual(row['_pull_counts']['body_bytes'], len('真实说明'.encode()))
        self.assertEqual(row['_pull_counts']['source'], 'graphql')
        self.assertTrue(result['exhausted'])

    def test_bot_bump_rule_needs_both_author_and_existing_title_pattern(self):
        candidates = [pull(1, title='Bump requests from 1.0.0 to 2.0.0', author=dict(login='dependabot[bot]')),
                      pull(2, title='Bump requests from 1 to 2', author=dict(login='maintainer')),
                      pull(3, title='Bumping version for next v2.0 release', author=dict(login='custom-bot')),
                      pull(4, title='fix: guard parser input', author=dict(login='custom-bot')),
                      pull(5, title='Bump requests from 1 to 2', author=None)]
        with patch.object(gh, 'graphql', return_value=dict(node=repository(*candidates))):
            rows = gh.merged_pr_page('new/fixture', repository_id='R_fixture')['rows']
        self.assertEqual(rows[0]['_refill_rejection']['reason_code'], 'trivial_pr_change')
        for row in rows[1:]:
            self.assertNotIn('_refill_rejection', row)

    def test_first_identity_lookup_uses_name_and_retains_final_cursor(self):
        with patch.object(gh, 'graphql', return_value=dict(repository=repository(pull(), cursor='last'))) as request:
            result = gh.merged_pr_page('old/fixture')
        self.assertEqual(request.call_args.kwargs, dict(o='old', n='fixture', after=None))
        self.assertEqual(result['next_cursor'], 'last')
        self.assertTrue(result['exhausted'])

    def test_unknown_counts_are_not_a_filter(self):
        pr = pull()
        del pr['commits']
        pr['changedFiles'] = None
        with patch.object(gh, 'graphql', return_value=dict(node=repository(pr))):
            row, = gh.merged_pr_page('org/fixture', repository_id='R_fixture')['rows']
        self.assertNotIn('commits', row['_pull_counts'])
        self.assertNotIn('changedFiles', row['_pull_counts'])

    def test_retries_only_failed_page_with_same_cursor(self):
        error = HTTPError('https://api.github.com/graphql', 503, 'temporarily unavailable', {}, None)
        error.close()
        with (patch.object(gh, 'graphql', side_effect=[error, dict(node=repository(pull()))]) as request,
              patch.object(gh.http_client, '_wait') as wait):
            gh.merged_pr_page('org/fixture', 'saved', repository_id='R_fixture')
        self.assertEqual(request.call_args_list[0], request.call_args_list[1])
        wait.assert_called_once()

    def test_ordinary_denial_is_not_retried(self):
        error = HTTPError('https://api.github.com/graphql', 403, 'denied', {}, None)
        error.close()
        with patch.object(gh, 'graphql', side_effect=error) as request:
            with self.assertRaises(HTTPError):
                gh.merged_pr_page('org/fixture', repository_id='R_fixture')
        request.assert_called_once()

    def test_bad_page_cannot_be_published(self):
        cases = [repository(dict(pull(), headRefOid=None)), repository(dict(pull(), mergedAt=None)),
                 dict(repository(pull()), id='other'), repository(pull(), more=True, cursor='saved', total=2),
                 repository(more=True, cursor='next', total=2), repository(pull(), total=2),
                 repository(pull(), dict(pull(), additions=2))]
        for repo in cases:
            with self.subTest(repo=repo), patch.object(gh, 'graphql', return_value=dict(node=repo)):
                with self.assertRaises(ValueError):
                    gh.merged_pr_page('org/fixture', 'saved' if repo is cases[3] else None,
                                      repository_id='R_fixture')

    def test_empty_terminal_page_is_exhausted(self):
        with patch.object(gh, 'graphql', return_value=dict(node=repository(total=100))):
            result = gh.merged_pr_page('org/fixture', 'last', repository_id='R_fixture')
        self.assertEqual(result['rows'], [])
        self.assertTrue(result['exhausted'])

    def test_missing_body_remains_unknown_and_existing_limits_are_recorded(self):
        missing = pull()
        del missing['body']
        with patch.object(gh, 'graphql', return_value=dict(node=repository(
                missing, pull(2, commits=dict(totalCount=1001)), pull(3, changedFiles=3001)))):
            rows = gh.merged_pr_page('org/fixture', repository_id='R_fixture')['rows']
        self.assertNotIn('body_bytes', rows[0]['_pull_counts'])
        self.assertNotIn('_refill_rejection', rows[0])
        self.assertEqual(rows[1]['_refill_rejection']['reason_code'], 'over_limit')
        self.assertIn('files 3001 > 3000', rows[2]['_refill_rejection']['reason'])

    def test_invalid_direction_is_rejected_before_any_request(self):
        with patch.object(gh, 'graphql') as request, self.assertRaises(ValueError):
            gh.merged_pr_page('org/fixture', 'old-cursor', direction='SIDEWAYS')
        request.assert_not_called()

    def test_asc_direction_is_supported_and_returns_boundaries(self):
        p1 = pull(10, createdAt='2020-01-01T00:00:00Z', mergedAt='2020-01-02T00:00:00Z')
        p2 = pull(11, createdAt='2020-01-03T00:00:00Z', mergedAt='2020-01-04T00:00:00Z')
        with patch.object(gh, 'graphql', return_value=dict(node=repository(p1, p2, more=True, cursor='asc-next', total=50))) as request:
            result = gh.merged_pr_page('org/fixture', 'old-asc', repository_id='R_fixture', direction='ASC')
        self.assertIn('direction:ASC', request.call_args.args[0])
        self.assertEqual(result['direction'], 'ASC')
        self.assertEqual(result['boundary']['first_created_at'], '2020-01-01T00:00:00Z')
        self.assertEqual(result['boundary']['last_created_at'], '2020-01-03T00:00:00Z')
        self.assertEqual(result['boundary']['last_number'], 11)

    def test_missing_private_and_nonoriginal_repository_require_long_cooldown(self):
        for repo in (None, repository(isPrivate=True), repository(isFork=True), repository(isMirror=True)):
            with self.subTest(repo=repo), patch.object(gh, 'graphql', return_value=dict(node=repo)):
                with self.assertRaises(gh.RefillUnavailable):
                    gh.merged_pr_page('org/fixture', repository_id='R_fixture')

    def test_graphql_not_found_classification_uses_structured_error_type(self):
        response = Mock(headers={})
        response.read.return_value = json.dumps(dict(data=dict(node=None, rateLimit=dict(cost=1)),
            errors=[dict(type='NOT_FOUND', path=['node'], message='Node not found')])).encode()
        opener = Mock()
        opener.open.return_value = nullcontext(response)
        with patch.object(gh.github_auth, 'has_credentials', return_value=True), \
                patch.object(gh, 'Opener', return_value=opener):
            with self.assertRaises(gh.RefillUnavailable):
                gh.merged_pr_page('org/fixture', repository_id='R_fixture')


class RefillCallbackTests(unittest.TestCase):
    def setUp(self):
        self.store = Mock()
        self.store.claim_refill_source.return_value = dict(
            source_id=7, channel='GitHub', project='old/fixture', github_repo_id='R_fixture',
            cursor='saved', exhausted=False)
        self.page = dict(rows=[gh.candidate('new/fixture', number=1)], project='new/fixture',
                         repo_id='R_fixture', total=200, next_cursor='next', exhausted=False)
        self.wait = self.enterContext(patch.object(pr_refill.http_client, 'github_wait', return_value=0))

    def test_duplicate_only_registration_still_advances_and_reports_progress(self):
        self.store.commit_refill_page.return_value = [9]  # Existing terminal record, never revived.
        with patch.object(gh, 'merged_pr_page', return_value=self.page) as page:
            self.assertTrue(pr_refill.callback(self.store, 'worker')(7))
        page.assert_called_once_with('old/fixture', 'saved', repository_id='R_fixture',
                                     direction='DESC', request_info={})
        self.store.commit_refill_page.assert_called_once_with(
            7, 'worker', 'saved', self.page['rows'], 'next', False,
            repo_id='R_fixture', project='new/fixture', total=200, direction='DESC')
        self.store.release_refill_source.assert_called_once_with(7, 'worker', retry_after=0, error=None,
                                                               unavailable=False)

    def test_bot_and_limit_traffic_counts_are_separate(self):
        self.page['rows'] = [dict(_refill_rejection=dict(reason_code='over_limit')),
                             dict(_refill_rejection=dict(reason_code='trivial_pr_change')),
                             dict()]
        with patch.object(gh, 'merged_pr_page', return_value=self.page):
            self.assertTrue(pr_refill.callback(self.store, 'worker')(7))
        usage = self.store.record_traffic.call_args.kwargs['usage']
        self.assertEqual((usage['listed_prs'], usage['over_limit_prs'], usage['bot_prs']), (3, 1, 1))

    def test_lost_lock_in_commit_or_cleanup_is_logged_and_returns_false(self):
        for fail_at in ('commit_refill_page', 'release_refill_source'):
            with self.subTest(fail_at=fail_at), patch.object(gh, 'merged_pr_page', return_value=self.page), \
                    patch.object(self.store, fail_at, side_effect=TaskOwnershipError('lock disappeared')), \
                    redirect_stdout(StringIO()):
                self.assertFalse(pr_refill.callback(self.store, 'worker')(7))
                usage = self.store.record_traffic.call_args.kwargs['usage']
                self.assertEqual(usage['status'], 'ownership_lost')

    def test_cleanup_error_cannot_replace_operator_interrupt(self):
        self.store.release_refill_source.side_effect = TaskOwnershipError('lost during interruption')
        with patch.object(gh, 'merged_pr_page', side_effect=KeyboardInterrupt()), redirect_stdout(StringIO()):
            with self.assertRaises(KeyboardInterrupt):
                pr_refill.callback(self.store, 'worker')(7)
        self.store.record_traffic.assert_called_once()

    def test_permanent_failure_requests_at_least_six_hour_cooldown(self):
        with patch.object(gh, 'merged_pr_page', side_effect=gh.RefillUnavailable('deleted')), \
                redirect_stdout(StringIO()):
            self.assertFalse(pr_refill.callback(self.store, 'worker')(7))
        options = self.store.release_refill_source.call_args.kwargs
        self.assertTrue(options['unavailable'])
        self.assertGreaterEqual(options['retry_after'], 21600)

    def test_quota_defer_does_not_count_as_repository_failure(self):
        error = gh.http_client.HostDeferred('https://api.github.com/graphql', 120)
        with patch.object(gh, 'merged_pr_page', side_effect=error), redirect_stdout(StringIO()):
            self.assertFalse(pr_refill.callback(self.store, 'worker')(7))
        options = self.store.release_refill_source.call_args.kwargs
        self.assertIs(options['failure'], False)
        self.assertEqual(options['retry_after'], 120)
        self.assertEqual(self.store.record_traffic.call_args.kwargs['usage']['status'], 'deferred')

    def test_traffic_counts_retry_unknown_and_priced_request_on_one_page(self):
        def request(*args, **kwargs):
            for field, value in dict(requests=1, graphql_requests=1, bytes_in=123).items():
                gh.http_client._count(field, value)
            if network.call_count == 1:
                error = HTTPError('https://api.github.com/graphql', 503, 'temporary', {}, None)
                error.close()
                raise error
            gh.http_client.record_graphql(dict(cost=2))
            return dict(node=repository(pull(), more=True, cursor='next', total=2))
        with patch.object(gh, 'graphql', side_effect=request) as network, \
                patch.object(gh.http_client, '_wait'):
            self.assertTrue(pr_refill.callback(self.store, 'worker')(7))
        row, requests, received = self.store.record_traffic.call_args.args
        usage = self.store.record_traffic.call_args.kwargs['usage']
        self.assertEqual((row['stage'], row['source_id'], row['item_id']), ('pr_refill', 7, None))
        self.assertEqual((requests, received), (2, 246))
        self.assertEqual((usage['graphql_requests'], usage['graphql_cost'], usage['graphql_unknown']), (2, 2, 1))
        self.assertEqual((usage['page_attempts'], usage['retries'], usage['status']), (2, 1, 'published'))

    def test_failed_page_keeps_cursor_and_defers_only_this_repository(self):
        with patch.object(gh, 'merged_pr_page', side_effect=ValueError('partial page')), redirect_stdout(StringIO()):
            self.assertFalse(pr_refill.callback(self.store, 'worker')(7))
        self.store.commit_refill_page.assert_not_called()
        self.assertEqual(self.store.release_refill_source.call_args.kwargs['retry_after'], 60)

    def test_locked_or_exhausted_repository_does_no_network(self):
        for state in (None, dict(self.store.claim_refill_source.return_value, exhausted=True)):
            self.store.claim_refill_source.return_value = state
            with patch.object(gh, 'merged_pr_page') as page:
                self.assertFalse(pr_refill.callback(self.store, 'worker')(7))
            page.assert_not_called()

    def test_stop_or_cooldown_does_not_claim_inventory(self):
        stopped = Event()
        stopped.set()
        self.assertFalse(pr_refill.callback(self.store, 'worker', stop=stopped)(7))
        self.wait.return_value = 10
        self.assertFalse(pr_refill.callback(self.store, 'worker')(7))
        self.store.claim_refill_source.assert_not_called()

    def test_explicit_scope_custom_fetcher_and_other_lines_cannot_enable_refill(self):
        with patch.dict(os.environ, dict(DATACOLLECT_COLLECT_KIND='pr'), clear=True), \
                patch.object(pr_refill.github_auth, 'has_credentials', return_value=True) as auth:
            self.assertFalse(pr_refill.enabled([1]))
            self.assertFalse(pr_refill.enabled([], None))
            self.assertFalse(pr_refill.enabled(None, Mock()))
            self.assertFalse(pr_refill.enabled(None, allowed=False))
            auth.assert_not_called()
            self.assertTrue(pr_refill.enabled(None))
            with patch.dict(os.environ, DATACOLLECT_COLLECT_KIND='repo'):
                self.assertFalse(pr_refill.enabled(None))
            with patch.dict(os.environ, DATACOLLECT_COLLECT_KIND='both'):
                self.assertFalse(pr_refill.enabled(None))
            auth.return_value = False
            self.assertFalse(pr_refill.enabled(None))

    def test_once_yields_after_bounded_inventory_progress(self):
        self.store._refill_progress = True
        self.store.claim_batch.return_value = []
        with patch.object(pr_refill, 'enabled', return_value=True), \
                patch.object(pipeline, 'github_wait', return_value=0):
            self.assertEqual(pipeline.run(self.store, None, 'worker', Mock(), once=True), [])
        self.store.claim_batch.assert_called_once()
        self.assertTrue(callable(self.store.claim_batch.call_args.kwargs['refill']))

    def test_unbounded_run_rotates_after_duplicate_only_page(self):
        def claim(*args, **kwargs):
            self.store._refill_progress = self.store.claim_batch.call_count == 1
            return []
        self.store.claim_batch.side_effect = claim
        with patch.object(pr_refill, 'enabled', return_value=True), \
                patch.object(pipeline, 'github_wait', return_value=0):
            self.assertEqual(pipeline.run(self.store, None, 'worker', Mock()), [])
        self.assertEqual(self.store.claim_batch.call_count, 2)


class RefillEntryTests(unittest.TestCase):
    def test_cli_explicit_line_and_inventory_round_obey_max_batches(self):
        store = Mock()
        store._refill_progress = True
        with (patch.dict(os.environ, {'DATACOLLECT_MERGED_BEFORE': '2026-01-01T00:00:00Z'}, clear=True),
              patch('sys.argv', ['datacollect', 'run', '--line', 'pr', '--max-batches', '1']),
              patch.object(cli, 'Store', return_value=store), patch.object(cli, 'CounterTokens'),
              patch.object(cli, 'run', return_value=[]) as run):
            cli.main()
            self.assertNotIn('DATACOLLECT_COLLECT_KIND', os.environ)
        run.assert_called_once()
        self.assertTrue(run.call_args.kwargs['refill'])

    def test_cli_no_refill_is_forwarded(self):
        store = Mock()
        store._refill_progress = False
        with (patch.dict(os.environ, {'DATACOLLECT_MERGED_BEFORE': '2026-01-01T00:00:00Z'}, clear=True),
              patch('sys.argv', ['datacollect', 'run', '--line', 'pr', '--no-pr-refill']),
              patch.object(cli, 'Store', return_value=store), patch.object(cli, 'CounterTokens'),
              patch.object(cli, 'run', return_value=[]) as run):
            cli.main()
        self.assertFalse(run.call_args.kwargs['refill'])

    def test_single_machine_explicit_line_sets_collection_filter(self):
        args = single_machine.build_parser().parse_args(['--once', '--line', 'repo'])
        with patch.dict(os.environ, {}, clear=True):
            single_machine._apply_defaults(args)
            self.assertEqual(os.environ['DATACOLLECT_COLLECT_KIND'], 'repo')

    def test_single_machine_default_preserves_environment_line(self):
        with patch.dict(os.environ, DATACOLLECT_COLLECT_KIND='pr'):
            args = single_machine.build_parser().parse_args(['--once'])
            self.assertEqual(args.line, 'pr')

    def test_scoped_continuous_round_remains_scoped_after_lists_are_cleared(self):
        args = single_machine.build_parser().parse_args(['--continuous', '--project', 'org/fixture'])
        stop = Event()
        stop.set()
        single_machine.run_round(args, Mock(), Mock(), stop)
        self.assertTrue(args._collection_scoped)
        args.project = []
        single_machine.run_round(args, Mock(), Mock(), stop)
        self.assertTrue(args._collection_scoped)


class RefillGitPrescreenTests(unittest.TestCase):
    def test_real_list_body_and_discussion_counts_enable_git_screen_unknowns_do_not(self):
        with TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = root / 'source'
            source.mkdir()

            def git(*args, cwd=source):
                return subprocess.run(['git', *args], cwd=cwd, check=True, capture_output=True,
                                      text=True).stdout.strip()

            git('init', '-b', 'main')
            git('config', 'user.name', 'Fixture')
            git('config', 'user.email', 'fixture@example.com')
            (source / 'README.md').write_text('fixture\n')
            git('add', '.')
            git('commit', '-m', 'base')
            path = source / '.github/dependabot.yml'
            path.parent.mkdir(parents=True)
            path.write_text('name: check\n')
            git('add', '.')
            git('commit', '-m', 'CI only')
            head = git('rev-parse', 'HEAD')
            objects = GitObjects(root / 'cache', 'new/fixture')
            objects.root.parent.mkdir(parents=True, exist_ok=True)
            git('clone', '--bare', str(source), str(objects.root))
            from hashlib import sha256
            number = next(n for n in range(1, 100) if int(sha256(f'new/fixture#{n}'.encode()).hexdigest(), 16) % 100)
            git('update-ref', f'refs/cache/pull/{number}', head, cwd=objects.root)
            for body, discussion, expected in [('真实说明', 0, True), (None, 0, False), ('真实说明', 1, False)]:
                with self.subTest(body=body, discussion=discussion), patch.object(gh, 'graphql', return_value=dict(
                        node=repository(pull(number, headRefOid=head, body=body, comments=dict(totalCount=discussion))))):
                    row, = gh.merged_pr_page('new/fixture', repository_id='R_fixture')['rows']
                    row['boundary_note'] = json.dumps(dict(repository_id=row['_repository_id'],
                        head_sha=row['_head_sha'], pull_counts=row['_pull_counts']))
                    with patch.object(objects, 'prefetch', side_effect=AssertionError('network forbidden')):
                        verdict = objects.prescreen_pr_batch([row])
                    self.assertEqual(verdict.get(number, {}).get('reject') is True, expected)


@unittest.skipUnless(os.getenv('DATACOLLECT_MYSQL_TESTS') == '1' and
                     os.getenv('DATACOLLECT_DB_NAME') == 'datacollect_engine_test', 'Isolated MySQL only')
class RefillStoreIntegrationTests(unittest.TestCase):
    def setUp(self):
        admin = Store()
        self.addCleanup(admin.close)
        name = f'datacollect_refill_test_{time_ns()}'
        admin.execute(f'CREATE DATABASE {name} CHARACTER SET utf8mb4 COLLATE utf8mb4_bin')
        self.addCleanup(admin.execute, f'DROP DATABASE {name}')
        self.enterContext(patch.dict(os.environ, DATACOLLECT_DB_NAME=name,
                                     DATACOLLECT_COLLECT_KIND='pr', DATACOLLECT_SOURCE_CONTINUE='0'))
        self.db = Store()
        self.addCleanup(self.db.close)
        self.db.init()
        self.db.work = Path(self.enterContext(TemporaryDirectory()))

    def empty_source(self, project, repo_id, *, cursor='seed', exhausted=False):
        item = self.db.register(dict(gh.candidate(project, number=1), _repository_id=repo_id))
        source = self.db.items([item])[0]['source_id']
        self.db.execute("UPDATE data_candidate SET status='failed',attempts=2,reason='retained failure' "
                        'WHERE item_id=%s', (item,))
        self.db._meta_set(source, 'pr_inventory', dict(cursor=cursor, direction='DESC', exhausted=exhausted))
        self.db._refresh_source(source)
        return source, item

    def test_renamed_repository_keeps_source_id_and_new_rows_can_fetch_details(self):
        source, old = self.empty_source('old/fixture', 'R_fixture')
        response = dict(repository=repository(
            defaultBranchRef=dict(target=dict(oid='a' * 40)), description='fixture',
            repositoryTopics=dict(nodes=[]), p2=dict(number=2), p3=dict(number=3)))
        with (patch.object(gh, 'graphql', side_effect=[
                dict(node=repository(pull(2), pull(3), total=3, cursor='terminal')), response]) as network,
              patch.object(pr_refill.http_client, 'github_wait', return_value=0),
              patch.object(gh, '_read_repo_meta', return_value=None), patch.object(gh, '_write_repo_meta')):
            rows = self.db.claim_batch(None, 'rename-worker', pr_limit=2,
                                       refill=pr_refill.callback(self.db, 'rename-worker'))
            self.assertEqual(len(rows), 2)
            self.assertEqual({r['source_id'] for r in rows}, {source})
            self.assertEqual({gh.normalize(r)['project'] for r in rows}, {'new/fixture'})
            gh.prefetch_details(rows)
            self.assertTrue(all('_detail' in row for row in rows))
            self.assertEqual(network.call_args_list[0].kwargs['id'], 'R_fixture')
            self.assertEqual(network.call_args_list[1].kwargs['o'], 'new')
        retained, = self.db.items([old])
        self.assertEqual((retained['project'], retained['status'], retained['attempts'], retained['reason']),
                         ('old/fixture', 'failed', 2, 'retained failure'))
        self.assertEqual(self.db.query('SELECT COUNT(*) AS n FROM data_source_registry')[0]['n'], 1)

    def test_renamed_name_owned_by_different_id_cannot_rebind_or_advance_cursor(self):
        source, old = self.empty_source('old/fixture', 'R_fixture')
        other, other_item = self.empty_source('new/fixture', 'R_other', exhausted=True)
        with (patch.object(gh, 'graphql', return_value=dict(node=repository(pull(2), total=2, cursor='end'))),
              patch.object(pr_refill.http_client, 'github_wait', return_value=0), redirect_stdout(StringIO())):
            self.assertFalse(pr_refill.callback(self.db, 'conflict-worker')(source))
        self.assertEqual(self.db.query('SELECT COUNT(*) AS n FROM data_candidate')[0]['n'], 2)
        retained = self.db.items([old, other_item])
        self.assertEqual([r['source_id'] for r in retained], [source, other])
        state = json.loads(self.db.query('SELECT repo_meta FROM data_source_registry WHERE source_id=%s',
                                        (source,))[0]['repo_meta'])
        self.assertEqual(state['pr_inventory']['cursor'], 'seed')
        self.assertFalse(state['pr_inventory']['exhausted'])
        self.assertGreaterEqual(state['pr_inventory']['retry_at'] - time(), 21595)
        self.assertNotIn('new/fixture', state.get('aliases', []))

    def test_tail_then_duplicate_page_then_new_page_then_terminal_inventory(self):
        old = self.db.register_group([dict(gh.candidate('new/fixture', number=n),
                                           _repository_id='R_fixture') for n in (1, 2, 3)])
        source = self.db.items(old)[0]['source_id']
        self.db.execute("UPDATE data_candidate SET status='failed',reason='retained old failure',attempts=2 "
                        'WHERE item_id IN %s', (tuple(old[:2]),))
        self.db._meta_set(source, 'pr_inventory', dict(cursor='seed', direction='DESC', exhausted=False))
        self.db._refresh_source(source)
        callback = pr_refill.callback(self.db, 'fixture-worker')
        responses = [
            dict(node=repository(*(pull(n) for n in (1, 2, 3)), more=True, cursor='duplicate-page', total=4)),
            dict(node=repository(pull(4), cursor='terminal-page', total=4)),
        ]
        with patch.dict(os.environ, {'DATACOLLECT_PR_PREFETCH_THRESHOLD': '0'}), \
                patch.object(gh, 'graphql', side_effect=responses) as network, \
                patch.object(pr_refill.http_client, 'github_wait', return_value=0):
            tail = self.db.claim_batch(None, 'fixture-worker', pr_limit=10, refill=callback)
            self.assertEqual([r['item_id'] for r in tail], old[2:])
            # With low-watermark prefetch enabled (no longer blocked by working items),
            # claiming the last queued PR immediately triggers refill of the next page.
            self.assertEqual(network.call_count, 1)
            new = self.db.claim_batch(None, 'fixture-worker', refill=callback)
            self.assertEqual([r['native_key'] for r in new], ['pull/4'])
            self.assertEqual(network.call_count, 2)
            self.assertEqual([call.kwargs['after'] for call in network.call_args_list],
                             ['seed', 'duplicate-page'])
            self.db.finish(tail[0], 'rejected', 'finished existing tail')
            self.db.finish(new[0], 'rejected', 'finished newly discovered terminal PR')
            self.assertEqual(self.db.claim_batch(None, 'fixture-worker', refill=callback), [])
            self.assertEqual(network.call_count, 2)
        retained = self.db.items(old[:2])
        self.assertEqual([(r['status'], r['attempts'], r['reason']) for r in retained],
                         [('failed', 2, 'retained old failure')] * 2)
        progress = json.loads(self.db.query('SELECT repo_meta FROM data_source_registry WHERE source_id=%s',
                                            (source,))[0]['repo_meta'])['pr_inventory']
        self.assertEqual((progress['cursor'], progress['exhausted']), ('terminal-page', True))

    def test_old_asc_progress_restarts_desc_only_after_successful_publication(self):
        source, old = self.empty_source('new/fixture', 'R_fixture')
        self.db._meta_set(source, 'pr_inventory', dict(cursor='old-asc', recent_cursors=['older-asc'], exhausted=False))
        state = self.db.claim_refill_source(source, 'direction-worker')
        self.assertEqual((state['cursor'], state['direction'], state['recent_cursors']), (None, 'DESC', []))
        self.db.release_refill_source(source, 'direction-worker')
        before = json.loads(self.db.query('SELECT repo_meta FROM data_source_registry WHERE source_id=%s',
                                         (source,))[0]['repo_meta'])['pr_inventory']
        self.assertEqual(before['cursor'], 'old-asc')
        with patch.object(gh, 'graphql', return_value=dict(node=repository(pull(2), pull(1), cursor='desc-end'))) as network, \
                patch.object(pr_refill.http_client, 'github_wait', return_value=0):
            self.assertTrue(pr_refill.callback(self.db, 'direction-worker')(source))
        self.assertIsNone(network.call_args.kwargs['after'])
        after = json.loads(self.db.query('SELECT repo_meta FROM data_source_registry WHERE source_id=%s',
                                        (source,))[0]['repo_meta'])['pr_inventory']
        self.assertEqual((after['direction'], after['cursor']), ('DESC', 'desc-end'))
        self.assertEqual(self.db.items([old])[0]['status'], 'failed')

    def test_over_limit_numbers_are_retained_new_only_and_do_not_need_details(self):
        source, old = self.empty_source('new/fixture', 'R_fixture')
        listed = (pull(1, commits=dict(totalCount=1001)), pull(2, commits=dict(totalCount=1001)),
                  pull(3, changedFiles=3001), pull(4, changedFiles=3000, commits=dict(totalCount=1000)))
        with patch.object(gh, 'graphql', return_value=dict(node=repository(*listed, cursor='end'))), \
                patch.object(pr_refill.http_client, 'github_wait', return_value=0):
            self.assertTrue(pr_refill.callback(self.db, 'limits-worker')(source))
        rows = self.db.items()
        self.assertEqual(len(rows), 4)
        self.assertEqual((rows[0]['item_id'], rows[0]['status'], rows[0]['attempts'], rows[0]['reason']),
                         (old, 'failed', 2, 'retained failure'))
        self.assertEqual([(r['status'], r['reason_code'], r['attempts']) for r in rows[1:3]],
                         [('rejected', 'over_limit', 0)] * 2)
        self.assertEqual(rows[3]['status'], 'queued')

    def test_real_traffic_jsonl_separates_published_retry_from_failed_page(self):
        source, old = self.empty_source('new/fixture', 'R_fixture')
        calls = 0

        def request(*args, **kwargs):
            nonlocal calls
            calls += 1
            for key, value in dict(requests=1, graphql_requests=1, bytes_in=123).items():
                gh.http_client._count(key, value)
            if calls == 1:
                error = HTTPError('https://api.github.com/graphql', 503, 'temporary', {}, None)
                error.close()
                raise error
            gh.http_client.record_graphql(dict(cost=calls))
            return dict(node=repository(
                pull(1) if calls == 2 else pull(2, mergedAt=None), more=True, cursor='next', total=3))

        with patch.object(gh, 'graphql', side_effect=request), patch.object(gh.http_client, '_wait'), \
                patch.object(pr_refill.http_client, 'github_wait', return_value=0), redirect_stdout(StringIO()):
            callback = pr_refill.callback(self.db, 'meter-worker')
            self.assertTrue(callback(source))
            self.assertFalse(callback(source))
        records = [json.loads(line) for line in (self.db.work / 'logs/traffic.jsonl').read_text().splitlines()]
        self.assertEqual(len(records), 2)
        self.assertEqual([(r['stage'], r['source_id'], r['item_id']) for r in records],
                         [('pr_refill', source, None)] * 2)
        self.assertEqual([(r['usage']['status'], r['usage']['graphql_requests'], r['usage']['graphql_cost'],
                           r['usage']['graphql_unknown'], r['usage']['retries']) for r in records],
                         [('published', 2, 2, 1, 1), ('failed', 1, 3, 0, 0)])
        self.assertEqual(self.db.items([old])[0]['status'], 'failed')

    def test_quota_cooldown_preserves_repository_failure_count(self):
        source, _ = self.empty_source('new/fixture', 'R_fixture')
        self.db._meta_set(source, 'pr_inventory', dict(direction='DESC', cursor='seed', exhausted=False,
                                                      failures=4, retry_at=0))
        with patch.object(gh, 'merged_pr_page', side_effect=gh.http_client.HostDeferred(
                'https://api.github.com/graphql', 120)), \
                patch.object(pr_refill.http_client, 'github_wait', return_value=0), redirect_stdout(StringIO()):
            self.assertFalse(pr_refill.callback(self.db, 'quota-worker')(source))
        progress = json.loads(self.db.query('SELECT repo_meta FROM data_source_registry WHERE source_id=%s',
                                            (source,))[0]['repo_meta'])['pr_inventory']
        self.assertEqual(progress['failures'], 4)
        self.assertTrue(115 <= progress['retry_at'] - time() <= 120)
        record, = [json.loads(line) for line in (self.db.work / 'logs/traffic.jsonl').read_text().splitlines()]
        self.assertEqual((record['requests'], record['usage']['graphql_unknown'], record['usage']['status']),
                         (0, 0, 'deferred'))


if __name__ == '__main__':
    unittest.main()
