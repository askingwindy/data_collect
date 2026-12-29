"""Offline Git objects and GitHub pagination fixtures. No calls to public repositories."""
import json
import os
import re
from pathlib import Path
import ssl
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch
from urllib.error import HTTPError

import urllib3

from datacollect.assembly import build
from datacollect import github_native as gh, http_client
from datacollect.git_material import GitObjects
from datacollect.pipeline import manifest, process
from datacollect.store import runtime_work, WORK, Store
from scripts import discover_github


def page(*items, total=None, cursor=None):
    return dict(nodes=list(items), totalCount=len(items) if total is None else total,
                pageInfo=dict(endCursor=cursor, hasNextPage=bool(cursor)))


def repo(id='R_fixture', **kwargs):
    return dict(id=id, nameWithOwner='Org/Fixture', isPrivate=False, isFork=False, isMirror=False,
                defaultBranchRef={'target': {'oid': 'a' * 40}}, description='Source',
                repositoryTopics={'nodes': []}, **kwargs)


def comment(key, **kwargs):
    return dict(id=key, author={'login': 'member'}, body='Review ' + key, createdAt='2021-01-01',
                url='https://github.com/org/fixture', **kwargs)


class GitHubTests(unittest.TestCase):
    def test_adaptive_pr_batch_size(self):
        hints = json.dumps(dict(pull_counts=dict(commits=2, reviewThreads=0, closingIssuesReferences=0)))
        with patch.dict(os.environ, {}, clear=True):
            self.assertEqual(gh.pr_batch_size([dict(boundary_note=hints)] * 9 + [{}]), 5)
            for value in ('1', '5', '10'):
                with patch.dict(os.environ, DATACOLLECT_PR_BATCH=value):
                    self.assertEqual(gh.pr_batch_size([{}]), int(value))
            for value in ('0', '11', '20', 'bad'):
                with patch.dict(os.environ, DATACOLLECT_PR_BATCH=value), self.assertRaises(ValueError):
                    gh.pr_batch_size()
            with patch.dict(os.environ, DATACOLLECT_PR_SLIM='1'):
                for value in ('1', '10', '15', '20'):
                    with patch.dict(os.environ, DATACOLLECT_PR_BATCH=value):
                        self.assertEqual(gh.pr_batch_size([{}]), int(value))
                for value in ('0', '21', 'bad'):
                    with patch.dict(os.environ, DATACOLLECT_PR_BATCH=value), self.assertRaises(ValueError):
                        gh.pr_batch_size()

    def test_hinted_forty_prs_share_four_priced_detail_requests(self):
        def run(hinted, explicit=None):
            rows = [dict(gh.candidate('org/fixture', number=n),
                         boundary_note=json.dumps(dict(repository_id='R_fixture', pull_counts=(
                             dict(commits=2, reviewThreads=0, closingIssuesReferences=0) if hinted else {}))))
                    for n in range(1, 41)]
            responses = []
            env = dict(DATACOLLECT_GITHUB_TOKEN='fixture')
            if explicit is not None:
                env['DATACOLLECT_PR_BATCH'] = str(explicit)
            with (patch.dict(os.environ, env, clear=True),
                  patch.object(http_client, '_pool') as pool, patch.object(http_client, '_pace'),
                  patch.object(http_client, 'proxy_bypass', return_value=True)):
                def request(*args, **kwargs):
                    query = json.loads(kwargs['body'])['query']
                    numbers = [int(n) for n in re.findall(r'pullRequest\(number:(\d+)\)', query)]
                    raw = Mock(status=200, headers={})
                    raw.read.return_value = json.dumps(dict(data=dict(rateLimit=dict(cost=1), repository=repo(
                        **{f'p{n}': dict(number=n, headRefOid='a'*40) for n in numbers})))).encode()
                    responses.append(raw)
                    return raw
                pool.return_value.request.side_effect = request
                size = gh.pr_batch_size(rows[:10])
                for start in range(0, 40, size):
                    gh.prefetch_details(rows[start:start+size])
            self.assertEqual([r['_detail'][1]['number'] for r in rows], list(range(1, 41)))
            self.assertEqual({r['_detail'][1]['headRefOid'] for r in rows}, {'a'*40})
            self.assertEqual(sum(r.get('_traffic', {}).get('graphql_cost', 0) for r in rows), len(responses))
            self.assertEqual(sum(r.get('_traffic', {}).get('graphql_requests', 0) for r in rows), len(responses))
            self.assertEqual(sum(r.get('_traffic', {}).get('bytes_in', 0) for r in rows),
                             sum(len(r.read.return_value) for r in responses))
            return len(responses)
        self.assertEqual(run(True, 5), 8)
        self.assertEqual(run(True), 4)
        self.assertEqual(run(False), 8)

    def test_trial_pr_limit_caps_both_outputs_and_does_not_backfill_on_repeat(self):
        rows = [gh.candidate('org/fixture', number=n) for n in (9, 7, 5, 3)]
        def first_page(*args, page_info, **kwargs):
            page_info.update(project='org/fixture', repo_id='R_fixture', total=200,
                             decisions={9: {'reason': 'audit'}},
                             pull_counts={9: {'commits': 2}},
                             priorities={9: 'audit', 7: 'large_post', 5: 'other', 3: 'other'})
            return [dict(r) for r in rows], 'next'
        csv_path = self.work / 'trial.csv'
        args = ['--project', 'org/fixture', '--line', 'pr', '--pages', '1', '--prioritize',
                '--pr-per-project', '2', '--manifest', str(csv_path), '--register']
        db = Mock()
        with (patch.object(discover_github, 'inventory', side_effect=first_page) as scan,
              patch.object(discover_github, 'Store', return_value=db),
              patch.object(discover_github, 'register_rows', return_value=([1, 2], {})) as register,
              patch.object(discover_github, 'github_wait', return_value=0),
              patch('builtins.print') as output):
            self.assertEqual(discover_github.main(args), 0)
            self.assertEqual(discover_github.main(args), 0)
        self.assertEqual(scan.call_count, 2)
        for call in register.call_args_list:
            self.assertEqual([r['native_key'] for r in call.args[1]], ['pull/9', 'pull/7'])
            self.assertTrue(all(r['_repository_id'] == 'R_fixture' for r in call.args[1]))
            self.assertEqual(call.args[1][0]['_pull_counts'], {'commits': 2})
            self.assertNotIn('_pull_counts', call.args[1][1])
        self.assertEqual([r['native_key'] for r in manifest(csv_path)], ['pull/9', 'pull/7'])
        reports = [json.loads(c.args[0]) for c in output.call_args_list]
        self.assertEqual(reports[0]['omitted_page_rows'], 2)
        self.assertFalse(reports[0]['complete'])
        self.assertEqual(reports[0]['priorities']['9'], 'audit')
        self.assertFalse(reports[-1]['trial']['cursor_saved'])
        self.assertEqual(reports[-1]['discovered']['manifest_new'], 0)
        # A normal inventory still starts from page one and can publish omitted peers.
        state = self.work / 'normal.json'
        with (patch.object(discover_github, 'inventory', side_effect=first_page),
              patch.object(discover_github, 'github_wait', return_value=0)):
            self.assertEqual(discover_github.main([
                '--project', 'org/fixture', '--line', 'pr', '--pages', '1', '--prioritize',
                '--manifest', str(csv_path), '--state', str(state)]), 0)
        self.assertEqual(len(manifest(csv_path)), 4)
        self.assertEqual(json.loads(state.read_text())['cursors']['org/fixture'], 'next')

    def test_trial_second_page_only_fetches_cursors_for_the_skipped_prefix(self):
        path = self.work / 'deep.csv'
        args = ['--line', 'pr', '--project', 'org/fixture', '--project', 'org/short',
                '--pages', '1', '--prioritize', '--pr-per-project', '2', '--pr-trial-page', '2',
                '--newest-first', '--manifest', str(path)]
        def target(project, cursor, line, *, page_info, **kwargs):
            self.assertEqual((project, cursor, line), ('org/fixture', 'after-100', 'pr'))
            page_info.update(project=project, repo_id='R_fixture', total=103, decisions={})
            return [gh.candidate(project, number=n) for n in [11, 12, 13]], None
        response = dict(r0=repo(pullRequests=page({'number': 30}, cursor='after-100')),
                        r1=dict(repo(pullRequests=page()), nameWithOwner='org/short', id='R_short'))
        with (patch.object(discover_github, 'github_wait', return_value=0),
              patch.object(discover_github, 'graphql', return_value=response) as skip,
              patch.object(discover_github, 'inventory', side_effect=target) as read,
              patch('builtins.print') as output):
            self.assertEqual(discover_github.main(args), 0)
        self.assertEqual((skip.call_count, read.call_count), (1, 1))
        query = skip.call_args.args[0]
        self.assertEqual(query.count('direction:DESC'), 2)
        self.assertNotIn('files(', query)
        self.assertEqual([x['native_key'] for x in manifest(path)], ['pull/11', 'pull/12'])
        reports = [json.loads(c.args[0]) for c in output.call_args_list]
        self.assertTrue(reports[0]['page_unavailable'])
        self.assertEqual(reports[-1]['trial']['trial_page'], 2)
        self.assertFalse(reports[-1]['trial']['cursor_saved'])

    def test_trial_rejects_changed_repository_or_loop_without_publishing(self):
        path = self.work / 'identity.csv'
        args = ['--project', 'org/fixture', '--line', 'pr', '--pages', '1', '--prioritize',
                '--pr-per-project', '1', '--manifest', str(path)]
        def changed(project, cursor, line, *, page_info, **kwargs):
            page_info.update(project=project, repo_id='R_recreated', total=101)
            return [gh.candidate(project, number=101)], None
        response = dict(r0=repo(pullRequests=page({'number': 1}, cursor='after-100')))
        with (patch.object(discover_github, 'github_wait', return_value=0),
              patch.object(discover_github, 'graphql', return_value=response),
              patch.object(discover_github, 'inventory', side_effect=changed) as read,
              patch('builtins.print')):
            for n in (2, 3):
                self.assertEqual(discover_github.main(args + ['--pr-trial-page', str(n)]), 1)
            self.assertEqual(read.call_count, 1)
            self.assertFalse(path.exists())
            with self.assertRaises(SystemExit):
                discover_github.main(args + ['--pr-trial-page', '0'])

    def test_trial_excludes_skipped_page_numbers_before_the_cap(self):
        path = self.work / 'overlap.csv'
        prefix = [dict(r0=repo(pullRequests=page({'number': n}, cursor=f'after-{n}'))) for n in (1, 2)]

        def target(project, cursor, line, *, page_info, **kwargs):
            self.assertEqual(cursor, 'after-2')
            page_info.update(project=project, repo_id='R_fixture', total=5,
                             decisions={1: dict(reason='audit'), 2: dict(reason='likely_short'),
                                        5: dict(reason='over_limit')})
            return [gh.candidate(project, number=n) for n in (1, 3, 4)], None

        with (patch.object(discover_github, 'github_wait', return_value=0),
              patch.object(discover_github, 'graphql', side_effect=prefix),
              patch.object(discover_github, 'inventory', side_effect=target),
              patch('builtins.print') as output):
            self.assertEqual(discover_github.main([
                '--project', 'org/fixture', '--line', 'pr', '--pages', '1', '--prioritize',
                '--pr-per-project', '1', '--pr-trial-page', '3', '--manifest', str(path)]), 0)
        self.assertEqual([r['native_key'] for r in manifest(path)], ['pull/3'])
        row, report = [json.loads(call.args[0]) for call in output.call_args_list]
        self.assertEqual((row['prefix_duplicate_rows'], row['eligible_page_rows'], row['omitted_page_rows']),
                         (2, 2, 1))
        self.assertEqual(row['decisions'], {'5': {'reason': 'over_limit'}})
        totals = report['discovered']
        self.assertEqual((totals['prefix_duplicate_rows'], totals['audit'], totals['likely_short']), (2, 0, 0))

    def test_trial_target_cursor_loop_does_not_publish_or_block_peers(self):
        response = dict(r0=repo(pullRequests=page({'number': 1}, cursor='after-1')),
                        r1=dict(repo(pullRequests=page({'number': 1}, cursor='after-1')),
                                nameWithOwner='org/other', id='R_other'))

        def target(project, cursor, line, *, page_info, **kwargs):
            loop = project == 'org/fixture'
            page_info.update(project=project, repo_id='R_fixture' if loop else 'R_other', total=2)
            return [gh.candidate(project, number=2)], cursor if loop else None

        with (patch.object(discover_github, 'github_wait', return_value=0),
              patch.object(discover_github, 'graphql', return_value=response),
              patch.object(discover_github, 'inventory', side_effect=target),
              patch.object(discover_github, 'Store'),
              patch.object(discover_github, 'register_rows', return_value=([1], {})) as register):
            self.assertEqual(discover_github.main([
                '--project', 'org/fixture', '--project', 'org/other', '--line', 'pr', '--pages', '1',
                '--prioritize', '--pr-per-project', '1', '--pr-trial-page', '2', '--register']), 1)
        self.assertEqual(register.call_count, 1)
        self.assertEqual(register.call_args.args[1][0]['project'], 'org/other')

    def test_trial_reports_full_page_screening_and_only_selected_audits(self):
        def first_page(project, *args, page_info, **kwargs):
            decisions = {5: {'reason': 'likely_short'}, 6: {'reason': 'likely_short'},
                         7: {'reason': 'over_limit'}}
            numbers = [] if project == 'org/filtered' else [1, 2, 3, 4]
            decisions.update({n: {'reason': 'audit'} for n in numbers[:3]})
            page_info.update(project=project, repo_id='R_' + project, total=100,
                             decisions=decisions,
                             priorities={n: 'audit' if n < 4 else 'large_post' for n in numbers})
            return [gh.candidate(project, number=n) for n in numbers], 'next'
        path = self.work / 'trial.csv'
        with (patch.object(discover_github, 'inventory', side_effect=first_page),
              patch.object(discover_github, 'github_wait', return_value=0),
              patch('builtins.print') as output):
            self.assertEqual(discover_github.main([
                '--project', 'org/first', '--project', 'org/second', '--project', 'org/filtered',
                '--line', 'pr', '--pages', '1', '--prioritize', '--pr-per-project', '2',
                '--manifest', str(path)]), 0)
        reports = [json.loads(call.args[0]) for call in output.call_args_list]
        totals = reports[-1]['discovered']
        self.assertEqual((totals['likely_short'], totals['over_limit'], totals['audit']), (6, 3, 4))
        self.assertEqual((totals['pr'], totals['manifest_new'], totals['pages']), (4, 4, 3))
        # Omitted eligible PRs, including an unselected audit, are not screening losses.
        self.assertEqual([r['omitted_page_rows'] for r in reports[:-1]], [2, 2, 0])
        self.assertEqual([r['selected_keys'] for r in reports[:-1]],
                         [['pull/1', 'pull/2'], ['pull/1', 'pull/2'], []])
        eligible = sum(r['eligible_page_rows'] for r in reports[:-1])
        screened = sum(len(r['decisions']) - sum(d['reason'] == 'audit' for d in r['decisions'].values())
                       for r in reports[:-1])
        self.assertEqual(eligible + screened, 17)
        self.assertEqual(screened, totals['likely_short'] + totals['over_limit'])
        self.assertEqual(len(manifest(path)), 4)

    def test_trial_failed_registration_preserves_manifest_consistency(self):
        def first_page(*args, page_info, **kwargs):
            page_info.update(project='org/fixture', repo_id='R_fixture', total=2,
                             decisions={}, priorities={})
            return [gh.candidate('org/fixture', number=n) for n in (1, 2)], None
        csv_path = self.work / 'trial.csv'
        with (patch.object(discover_github, 'inventory', side_effect=first_page),
              patch.object(discover_github, 'Store', return_value=Mock()),
              patch.object(discover_github, 'register_rows', return_value=([1, None], {1: 'failed'})),
              patch.object(discover_github, 'github_wait', return_value=0)):
            self.assertEqual(discover_github.main([
                '--project', 'org/fixture', '--line', 'pr', '--pages', '1', '--prioritize',
                '--pr-per-project', '2', '--manifest', str(csv_path), '--register']), 1)
        self.assertEqual([r['native_key'] for r in manifest(csv_path)], ['pull/1'])

    def test_trial_rejects_resume_and_nonbounded_arguments_before_inventory(self):
        base = ['--project', 'org/fixture', '--line', 'pr', '--pages', '1', '--prioritize',
                '--pr-per-project', '2', '--manifest', str(self.work / 'trial.csv')]
        for extra in (['--state', str(self.work / 'state.json')], ['--refresh'],
                      ['--line', 'both'], ['--pages', '2'], ['--pr-per-project', '0']):
            with patch.object(discover_github, 'inventory') as scan, self.assertRaises(SystemExit):
                discover_github.main(base + extra)
            scan.assert_not_called()

    def test_projects_files_keep_valid_peers_and_stop_between_projects(self):
        path = self.work / 'projects.csv'
        path.write_text('project,domain\norg/fixture,\ninvalid row,\norg/other,\n')
        event = Mock()
        event.is_set.return_value = False
        def first_page(name, *args, page_info, **kwargs):
            event.is_set.return_value = True
            page_info.update(project=name, repo_id='R_fixture', total=0, decisions={}, priorities={})
            return [], None
        with (patch.object(discover_github, 'inventory', side_effect=first_page) as scan,
              patch.object(discover_github, 'github_wait', return_value=0)):
            self.assertEqual(discover_github.main([
                '--projects-file', str(path), '--projects-file', str(self.work / 'missing.csv'),
                '--line', 'pr', '--pages', '1', '--prioritize', '--pr-per-project', '2',
                '--manifest', str(self.work / 'trial.csv')], stop=event), 1)
        self.assertEqual([c.args[0] for c in scan.call_args_list], ['org/fixture'])
        # Without the stop signal, bad identities and missing files do not lose valid peers.
        with (patch.object(discover_github, 'inventory', side_effect=first_page) as scan,
              patch.object(discover_github, 'github_wait', return_value=0)):
            self.assertEqual(discover_github.main([
                '--projects-file', str(path), '--projects-file', str(self.work / 'missing.csv'),
                '--line', 'pr', '--pages', '1', '--prioritize', '--pr-per-project', '2',
                '--manifest', str(self.work / 'trial.csv')]), 1)
        self.assertEqual([c.args[0] for c in scan.call_args_list], ['org/fixture', 'org/other'])

    def test_page_cost_and_shared_path_only_affect_order(self):
        levels = {1:'large_post', 2:'audit', 3:'large_post', 4:'large_post', 5:'other', 6:'many_files'}
        signals = {1:dict(changedFiles=2109, post_bytes=500000, paths=['bulk']),
                   2:dict(changedFiles=1, paths=['audit']),
                   3:dict(changedFiles=1, post_bytes=240000, paths=['a']),
                   4:dict(changedFiles=1, post_bytes=300000, paths=['a']),
                   6:dict(changedFiles=100, paths=['b']),
                   7:dict(changedFiles=1, post_bytes=160000, paths=['c'])}
        levels[7] = 'large_post'
        self.assertEqual(gh.order_by_signals(list(levels), levels, signals), [2, 4, 7, 3, 6, 5, 1])

    def test_page_order_uses_new_bytes_and_keeps_duplicates_for_collection(self):
        sizes = {1: {'shared.py': 300000, 'meta.py': 500}, 2: {'shared.py': 280000},
                 3: {'branch.py': 190000, 'meta.py': 500}, 4: {'other.py': 150000},
                 5: {'branch.py': 180000, 'news.md': 100}, 6: {'test.py': 90000}}
        signals = {n: dict(paths=list(files), path_bytes=files, post_bytes=sum(files.values()),
                           changedFiles=len(files)) for n, files in sizes.items()}
        levels = {n: gh._priority(s) for n, s in signals.items()}
        # A new large file outranks an already-covered one, even with shared metadata.
        self.assertEqual(gh.order_by_signals(list(sizes), levels, signals), [1, 3, 4, 6, 5, 2])
        self.assertEqual(levels[2], 'large_post')
        self.assertEqual(gh.order_by_signals([2, 4], levels, signals), [2, 4])

    def test_batch_reads_each_alias_once_and_only_retries_partial_alias(self):
        rows = [dict(gh.candidate('org/fixture', number=n), item_id=n, source_id=8, _prefetch_ids=None)
                for n in (3, 4, 5)]
        sha = 'a' * 40
        pr = dict(id='target', number=3, title='Change', body='Description', author=None,
                  state='MERGED', merged=True, createdAt='2021-01-01', closedAt='2021-01-02', mergedAt='2021-01-02',
                  headRefOid=sha, changedFiles=1, comments=page(), reviews=page(), reviewThreads=page(),
                  closingIssuesReferences=page(), commits=page(dict(commit=dict(oid=sha))),
                  files=page(dict(path='a.py', changeType='MODIFIED')))
        broken = dict(pr, id='broken', number=4, title='partial')
        replies = [
            dict(data=dict(rateLimit=dict(cost=2), repository=repo(p3=pr, p4=broken, p5=dict(pr, id='last', number=5))),
                 errors=[dict(path=['repository', 'p4', 'body'], message='missing')]),
            dict(data=dict(rateLimit=dict(cost=1), repository=repo(pullRequest=dict(pr, id='fixed', number=4))))]
        responses = []
        for reply in replies:
            raw = Mock(status=200, headers={})
            raw.read.return_value = json.dumps(reply).encode()
            responses.append(raw)
        store = Mock(work=self.work)
        store.prefetch_prs.return_value = [dict(native_key='pull/9')]
        git = Mock(root=self.work, fetches=0)
        git.read.side_effect = lambda source, *_: source.update(licenses=[dict(path='LICENSE', text='fixture')], files=[])
        with (patch.dict(os.environ, DATACOLLECT_GITHUB_TOKEN='fixture'),
              patch.object(http_client, '_pool') as pool, patch.object(http_client, '_pace'),
              patch.object(http_client, 'proxy_bypass', return_value=True),
              patch('datacollect.git_material.GitObjects', return_value=git)):
            pool.return_value.request.side_effect = responses
            gh.prefetch_details(rows)
            results = [gh.collect(store, row) for row in rows]
            queries = [json.loads(c.kwargs['body'])['query'] for c in pool.return_value.request.call_args_list]
        self.assertEqual([q.count('pullRequest(number:') for q in queries], [3, 1])
        self.assertIn('pullRequest(number:4)', queries[1])
        self.assertIn('commits(first:100)', queries[0])
        self.assertNotIn('parents(', queries[0])
        self.assertIn('files(first:100)', queries[0])
        self.assertIn('reviewThreads(first:8)', queries[0])
        self.assertEqual([json.loads(raw)['pr_id'] for raw, _, _ in results], ['target', 'fixed', 'last'])
        self.assertEqual([proof['graphql_cost'] for _, _, proof in results], [2, 1, 0])
        self.assertEqual([proof.get('graphql_fallback') for _, _, proof in results], [None, True, None])
        self.assertEqual([c.args[1] for c in store.record_traffic.call_args_list], [1, 1, 0])
        self.assertEqual(sum(c.args[2] for c in store.record_traffic.call_args_list),
                         sum(len(r.read.return_value) for r in responses))
        self.assertEqual(git.prefetch.call_args_list[0].args[0], [3, 4, 5, 9])

    def test_pr_inventory_identity_checked_per_alias_and_on_fallback(self):
        def row(n, identity):
            return dict(gh.candidate('org/fixture', number=n), source_id=8, _prefetch_ids=None,
                        boundary_note=json.dumps(dict(repository_id=identity)) if identity else None)

        stale, current, csv, missing, fallback = rows = [
            row(1, 'old'), row(2, 'new'), row(3, None), row(4, 'old'), row(5, 'new')]
        shared = repo('new', p1=dict(number=1), p2=dict(number=2), p3=dict(number=3))
        replaced = repo('other', pullRequest=dict(number=5))
        store = Mock(work=self.work)
        store.prefetch_prs.return_value = []
        git = Mock(root=self.work, fetches=0)
        git.read.side_effect = lambda source, *_: source.update(licenses=[dict(path='LICENSE', text='fixture')], files=[])
        detail = dict(sha='a'*40, created_at='2021-01-01', merged_at='2021-01-02', closed_at='2021-01-02',
                      merge_sha='b'*40)
        with (patch.object(gh, 'graphql', side_effect=[dict(repository=shared), dict(repository=replaced)]) as api,
              patch.object(gh, 'pull_material', return_value=(detail, [], [])) as material,
              patch('datacollect.git_material.GitObjects', return_value=git)):
            gh.prefetch_details(rows)
            for item in (stale, missing):
                with self.assertRaisesRegex(ValueError, 'identity changed'):
                    gh.collect(store, item)
            api.assert_called_once()
            for item in (current, csv):
                self.assertEqual(gh.collect(store, item)[2]['repository_id'], 'new')
            with self.assertRaisesRegex(ValueError, 'identity changed'):
                gh.collect(store, fallback)
        self.assertEqual(api.call_count, 2)
        self.assertEqual([call.args[0]['number'] for call in material.call_args_list], [2, 3])
        self.assertEqual(git.read.call_count, 2)
        self.assertEqual(git.prefetch.call_args_list[0].args[0], [2, 3, 5])

    def test_only_spare_connections_expand_hinted_pages(self):
        def row(number, **hints):
            return dict(gh.candidate('org/fixture', number=number),
                        boundary_note=json.dumps(dict(pull_counts=hints)))

        large = row(1, commits=118, reviewThreads=12, closingIssuesReferences=2)
        small = row(2, commits=1, reviewThreads=0, closingIssuesReferences=0)
        missing = row(3, commits=None, reviewThreads=False, closingIssuesReferences=-1)
        self.assertEqual(gh.first_pages([large, missing, {}]), [gh.FIRST] * 3)
        sizes = gh.first_pages([large, small])
        self.assertEqual(sizes[0], dict(commits=100, reviewThreads=12, closingIssuesReferences=2))
        self.assertLessEqual(sum(map(gh.nested_connections, sizes)), 2 * gh.nested_connections(gh.FIRST))
        # Smaller commit counts release no child connections. With no spare
        # thread/issue budget, retain their initial sizes.
        tight = row(2, commits=10)
        self.assertEqual(gh.first_pages([large, tight])[0], dict(gh.FIRST))
        with patch.object(gh, 'graphql', return_value=dict(repository=repo())) as api:
            gh._repository('org/fixture', [1, 2], [large, small])
        first, second = api.call_args.args[0].split('p2:pullRequest')
        for field, size in sizes[0].items():
            self.assertIn(f'{field}(first:{size})', first)
        self.assertIn('timelineItems', first)
        self.assertNotIn('timelineItems', second)

    def test_new_threads_issues_and_commits_after_inventory_match_full_read(self):
        one, two = (dict(commit=dict(oid=s*40)) for s in ('a', 'b'))
        issue = dict(id='I', number=3, title='Bug', body='Details', author=None, url='fixture',
                     repository=dict(nameWithOwner='Org/Fixture', isPrivate=False))
        thread = dict(id='thread', comments=page(comment('inline', path='f.py',
                      originalCommit={'oid': 'b'*40}, diffHunk='+added')))
        closed = dict(issue, timelineItems=page(dict(id='event', closer={'id': 'P'})),
                      comments=page(comment('linked')))
        pr = dict(id='P', number=1, title='Change', body='Info', author=None, state='MERGED', merged=True,
                  createdAt='2026-01-01', closedAt='2026-01-02', mergedAt='2026-01-02', headRefOid='b'*40,
                  comments=page(), reviews=page(), changedFiles=1, files=page(dict(path='f.py', changeType='ADDED')),
                  reviewThreads=page(thread), closingIssuesReferences=page(closed), commits=page(one, two))
        expected = gh.pull_material(pr, {})
        slim = dict(pr, commits=page(one, total=2, cursor='more'), closingIssuesReferences=page(issue),
                    reviewThreads=page(dict(id='thread')))
        replies = [dict(node=dict(id='P', commits=page(two, total=2))), dict(node=closed),
                   dict(node=closed), dict(node=thread)]
        with patch.object(gh, 'graphql', side_effect=replies) as api:
            self.assertEqual(gh.pull_material(slim, {}), expected)
        self.assertIn('commits(first:1,after:$after)', api.call_args_list[0].args[0])
        self.assertEqual([(c.kwargs['id'], c.kwargs['after']) for c in api.call_args_list],
                         [('P', 'more'), ('I', None), ('I', None), ('thread', None)])
        for invalid in ({}, {'totalCount': 3}):
            following = dict(node=dict(id='P', commits=invalid))
            with patch.object(gh, 'graphql', return_value=following), self.assertRaisesRegex(ValueError, 'commits'):
                gh.pull_material(slim, {})

    def test_batch_throttling_never_fans_out_even_with_partial_data(self):
        rows = [gh.candidate('org/fixture', number=n) for n in (3, 4)]
        store = Mock(work=self.work)
        with (patch.dict(os.environ, DATACOLLECT_GITHUB_TOKEN='fixture', DATACOLLECT_HTTP_PACE_DIR=''),
              patch.object(http_client, '_next', {}), patch.object(gh, 'Opener') as opener):
            response = opener.return_value.open.return_value.__enter__.return_value
            response.headers = {}
            response.read.return_value = json.dumps(dict(data=dict(repository=repo(p3=dict(number=3))),
                errors=[dict(path=['repository', 'p4'], type='RATE_LIMITED')])).encode()
            gh.prefetch_details(rows)
            for row in rows:
                with self.assertRaises(HTTPError) as caught:
                    gh.collect(store, row)
                self.assertEqual(caught.exception.code, 429)
            self.assertGreater(http_client.github_wait('graphql'), 0)
            opener.return_value.open.assert_called_once()

    def test_slim_first_pages_use_existing_nested_budget_and_keep_unknowns(self):
        unknown = gh._pull_fields(gh.first_pages([{}], slim=True)[0], slim=True)
        self.assertIn('reviewThreads(first:6)', unknown)
        self.assertIn('closingIssuesReferences(first:1)', unknown)
        self.assertIn('comments(first:10)', unknown)
        self.assertIn('timelineItems(first:4,itemTypes:[CLOSED_EVENT])', unknown)
        self.assertIn('comments(first:32)', unknown)
        hints = dict(boundary_note=json.dumps(dict(pull_counts=dict(
            commits=1, reviewThreads=0, closingIssuesReferences=0, review_comments=99))))
        empty = gh._pull_fields(gh.first_pages([hints], slim=True)[0], slim=True)
        self.assertIn('reviewThreads(first:1){' + gh.PAGE + ' nodes{id}}', empty)
        self.assertIn('closingIssuesReferences(first:1)', empty)
        self.assertNotIn('timelineItems', empty)
        # REST review-comment counts provide no thread boundary evidence.
        rest_only = dict(boundary_note=json.dumps(dict(pull_counts=dict(review_comments=0))))
        self.assertEqual(gh._pull_fields(gh.first_pages([rest_only], slim=True)[0], slim=True), unknown)

    def test_slim_missing_inventory_children_and_later_pages_match_full_material(self):
        commit = dict(commit=dict(oid='b'*40, message='Change'))
        file = dict(path='f.py', changeType='ADDED')
        inline = comment('inline', path='f.py', originalCommit={'oid': 'b'*40}, diffHunk='+added')
        thread = dict(id='thread', comments=page(inline))
        issue = dict(id='I1', number=3, title='Bug', body='Details', author=None, url='fixture',
                     repository=dict(nameWithOwner='Org/Fixture', isPrivate=False),
                     timelineItems=page(dict(id='event1', closer={'id': 'P'})),
                     comments=page(comment('issue1'), comment('issue2')))
        issue2 = dict(issue, id='I2', number=4, comments=page())
        full = dict(id='P', number=1, title='Change', body='Info', author=None, state='MERGED', merged=True,
                    createdAt='2026-01-01', closedAt='2026-01-02', mergedAt='2026-01-02', headRefOid='b'*40,
                    comments=page(comment('c1'), comment('c2')), reviews=page(), changedFiles=1,
                    files=page(file), reviewThreads=page(thread), closingIssuesReferences=page(issue, issue2),
                    commits=page(commit))
        expected = gh.pull_material(full, {})
        missing_issue_children = {k: v for k, v in issue.items() if k not in ('timelineItems', 'comments')}
        slim = dict(full, commits={'totalCount': 1}, comments=page(comment('c1'), total=2, cursor='comments'),
                    reviewThreads=page(dict(id='thread')),
                    closingIssuesReferences=page(missing_issue_children, total=2, cursor='issues'))
        del slim['files']
        git = Mock()
        git.reconstruct_pr.return_value = ([commit['commit']], [file])
        replies = [dict(node=dict(id='P', comments=page(comment('c2'), total=2))),
                   dict(node=dict(id='P', closingIssuesReferences=page(issue2, total=2))),
                   dict(node=dict(id='I1', timelineItems=issue['timelineItems'])),
                   dict(node=dict(id='I1', comments=page(comment('issue1'), total=2, cursor='child-comments'))),
                   dict(node=dict(id='I1', comments=page(comment('issue2'), total=2))),
                   dict(node=thread)]
        counts = {}
        with patch.object(gh, 'graphql', side_effect=replies) as api:
            self.assertEqual(gh.pull_material(slim, counts, git=git, slim=True), expected)
        self.assertEqual(api.call_count, 6)
        self.assertEqual(counts['_git_reconstruct'], 'used')
        self.assertEqual(api.call_args_list[4].kwargs, dict(id='I1', after='child-comments'))

    def test_slim_combined_fallback_paginates_commits_and_files_independently(self):
        first, last = [dict(commit=dict(oid=c*40, message=c)) for c in ('a', 'b')]
        one, two = [dict(path=f'{c}.py', changeType='ADDED') for c in ('a', 'b')]
        full = dict(id='P', number=1, title='Change', body='Info', author=None, state='MERGED', merged=True,
                    createdAt='2026-01-01', closedAt='2026-01-02', mergedAt='2026-01-02', headRefOid='b'*40,
                    comments=page(), reviews=page(), changedFiles=2, files=page(one, two),
                    reviewThreads=page(), closingIssuesReferences=page(), commits=page(first, last))
        expected = gh.pull_material(full, {})
        slim = dict(full, commits={'totalCount': 2})
        del slim['files']
        replies = [dict(node=dict(id='P', headRefOid='b'*40, changedFiles=2,
                                 commits=page(first, total=2, cursor='commits'),
                                 files=page(one, total=2, cursor='files'))),
                   dict(node=dict(id='P', commits=page(last, total=2), files=page(two, total=2)))]
        counts = {}
        with patch.object(gh, 'graphql', side_effect=replies) as api:
            self.assertEqual(gh.pull_material(slim, counts, slim=True), expected)
        self.assertEqual(api.call_count, 2)
        self.assertIn('commits(first:100,after:$commitsAfter)', api.call_args_list[0].args[0])
        self.assertIn('files(first:100,after:$filesAfter)', api.call_args_list[0].args[0])
        self.assertEqual(api.call_args_list[1].kwargs, dict(id='P', commitsAfter='commits', filesAfter='files'))
        self.assertEqual((counts['commits'], counts['files']), (2, 2))

    def test_slim_combined_fallback_rejects_changed_identity_boundary_or_incomplete_pages(self):
        commit = dict(commit=dict(oid='b'*40, message='Change'))
        file = dict(path='f.py', changeType='ADDED')
        pr = dict(id='P', number=1, title='Change', body='Info', author=None, state='MERGED', merged=True,
                  createdAt='2026-01-01', closedAt='2026-01-02', mergedAt='2026-01-02', headRefOid='b'*40,
                  comments=page(), reviews=page(), changedFiles=1, reviewThreads=page(),
                  closingIssuesReferences=page(), commits={'totalCount': 1})
        node = dict(id='P', headRefOid='b'*40, changedFiles=1, commits=page(commit), files=page(file))
        for invalid, error in [(None, 'identity'), (dict(node, id='other'), 'identity'),
                               (dict(node, headRefOid='c'*40), 'changed'),
                               (dict(node, changedFiles=2), 'changed'),
                               (dict(node, commits=page(commit, total=2)), 'changed'),
                               (dict(node, commits=page()), 'changed'),
                               (dict(node, files=page(total=1)), 'Incomplete files'),
                               (dict(node, files=page(file, file)), 'Duplicate')]:
            with (self.subTest(invalid=invalid), patch.object(gh, 'graphql', return_value=dict(node=invalid)),
                  self.assertRaisesRegex(ValueError, error)):
                gh.pull_material(pr, {}, slim=True)
        # Type replacements may occupy two connection entries but one net path.
        deleted = dict(file, changeType='DELETED')
        with patch.object(gh, 'graphql', return_value=dict(node=dict(node, files=page(deleted, file)))):
            material, _, paths = gh.pull_material(pr, {}, slim=True)
        self.assertEqual(paths, [dict(file, changeType='MODIFIED')])
        self.assertEqual(material['replaced_paths'], ['f.py'])
        with patch.dict(os.environ, DATACOLLECT_GITHUB_TOKEN='fixture'), patch.object(gh, 'Opener') as opener:
            response = opener.return_value.open.return_value.__enter__.return_value
            response.headers = {}
            response.read.return_value = json.dumps(dict(
                data=dict(node=node), errors=[dict(message='file error', path=['node', 'files'])])).encode()
            with self.assertRaisesRegex(ValueError, 'partial'):
                gh.pull_material(pr, {}, slim=True)

    def test_nested_pages_verify_parent_identity_count_and_entries(self):
        first = dict(id='thread', comments=page(comment('one'), cursor='after', total=2))
        for parent, key, total, error in [('other', 'two', 2, 'identity'), ('thread', 'one', 2, 'Duplicate'),
                                           ('thread', 'two', 3, 'changed'), ('thread', 'two', 2, None)]:
            result = dict(node=dict(id=parent, comments=page(comment(key), total=total)))
            with self.subTest(result=result), patch.object(gh, 'graphql', return_value=result) as api:
                if error:
                    with self.assertRaisesRegex(ValueError, error):
                        gh.pages(first, 'PullRequestReviewThread', 'comments', gh.COMMENT, {})
                else:
                    entries = gh.pages(first, 'PullRequestReviewThread', 'comments', gh.COMMENT, {})
                    self.assertEqual([c['id'] for c in entries], ['one', 'two'])
                    self.assertEqual(api.call_args.kwargs, dict(id='thread', after='after'))
                    self.assertIn('comments(first:100,after:$after)', api.call_args.args[0])

    def test_file_replacement_requires_two_opposite_events_and_net_count(self):
        added = dict(path='icon.png', changeType='ADDED')
        deleted = dict(added, changeType='DELETED')
        for pair in ((added, deleted), (deleted, added)):
            events = gh.pages(dict(files=page(*pair)), 'PullRequest', 'files', 'path changeType', {})
            self.assertEqual(gh.changed_paths(events, 1), ([dict(added, changeType='MODIFIED')], ['icon.png']))
            with self.assertRaises(ValueError):
                gh.changed_paths(events, 2)
        with self.assertRaises(ValueError):
            gh.pages(dict(files=page(added, added)), 'PullRequest', 'files', 'path changeType', {})
        with self.assertRaises(ValueError):
            gh.changed_paths([added, dict(added, changeType='MODIFIED')], 1)

    def setUp(self):
        self.work = Path(self.enterContext(TemporaryDirectory()))
        self.enterContext(patch('builtins.print'))
        self.enterContext(patch.dict(os.environ, DATACOLLECT_HTTP_PACE_DIR=str(self.work / 'pace'),
                                     DATACOLLECT_GRAPHQL_INTERVAL='0'))

    def test_inventory_keeps_discussion_and_body_size_for_local_screen(self):
        info = {}
        counts = dict(commits=1, comments=0, reviews=0, reviewThreads=0, closingIssuesReferences=0)
        pr = dict(number=1, mergedAt='2021-01-01', headRefOid='a'*40, body='中文',
                  **{key: dict(totalCount=value) for key, value in counts.items()})
        with patch.object(gh, 'graphql', return_value=dict(repository=repo(pullRequests=page(pr)))):
            gh.inventory('org/fixture', None, 'pr', page_info=info)
        self.assertEqual(info['pull_counts'][1], dict(counts, body_bytes=6))

    def test_timeout_keeps_counts_without_using_them_to_skip_prs(self):
        pr = dict(number=1, mergedAt='2021-01-01', headRefOid='a'*40)
        hints = {k: i for i, k in enumerate(gh.FIRST, 1)}
        for failures in (1, 2):
            info = {}
            hit = dict(pr, **{k: dict(totalCount=v) for k, v in hints.items()}) if failures == 1 else pr
            errors = [HTTPError('url', 504, 'Gateway Timeout', {}, None) for _ in range(failures)]
            with (patch.object(http_client, '_wait'), patch.object(gh, 'graphql', side_effect=[
                    *errors, dict(repository=repo(pullRequests=page(hit, total=101)))]) as api):
                rows, cursor = gh.inventory('org/fixture', 'previous', 'pr', page_info=info,
                                            newest_first=True, prioritize=True, fill_sizes=True)
            self.assertEqual([r['native_key'] for r in rows], ['pull/1'])
            self.assertIsNone(cursor)
            self.assertTrue(info['lightweight_page'])
            self.assertEqual(info['decisions'], {})
            self.assertEqual(info['pull_counts'][1], hints if failures == 1 else {})
            for index, call in enumerate(api.call_args_list[1:], 1):
                query = call.args[0]
                self.assertEqual(call.kwargs['after'], 'previous')
                self.assertIn('direction:DESC', query)
                self.assertNotIn('files(first:', query)
                self.assertEqual('reviewThreads{totalCount}' in query, index == 1)
                self.assertEqual(query.count('{'), query.count('}'))

    def test_inventory_retries_only_the_failed_page(self):
        csv = self.work / 'manifest.csv'
        args = ['--project', 'org/fixture', '--line', 'pr', '--manifest', str(csv)]
        pr = dict(number=1, mergedAt='2021-01-01', headRefOid='a'*40)
        first = dict(repository=repo(pullRequests=page(pr, total=2, cursor='next')))
        last = dict(repository=repo(pullRequests=page(dict(pr, number=2), total=2)))
        gateway = HTTPError('url', 502, 'Bad Gateway', {}, None)
        busy = HTTPError('url', 503, 'Busy', {'Retry-After': '5'}, None)
        with (gateway, busy, patch.object(http_client, '_wait') as wait,
              patch.object(gh, 'graphql', side_effect=[first, gateway, busy, last]) as api):
            self.assertEqual(discover_github.main(args), 0)
        self.assertEqual([c.kwargs['after'] for c in api.call_args_list], [None, 'next', 'next', 'next'])
        for call in api.call_args_list[2:]:
            query = call.args[0]
            self.assertNotIn('changedFiles', query)
            self.assertNotIn('files(first:', query)
            self.assertEqual(query.count('{'), query.count('}'))
        self.assertEqual([c.args[0] for c in wait.call_args_list], [1, 5])
        self.assertEqual([r['native_key'] for r in manifest(csv)], ['pull/1', 'pull/2'])

    def test_inventory_preserves_last_error_and_long_cooldown(self):
        for statuses, headers, delays in (
                ([500, 502, 504], {}, [1, 2]),
                ([503], {'Retry-After': '120'}, []),
                ([429], {'Retry-After': '1'}, [])):
            errors = [HTTPError('url', status, 'failed', headers, None) for status in statuses]
            for error in errors:
                self.addCleanup(error.close)
            page_info = {}
            with (self.subTest(statuses=statuses), patch.object(http_client, '_wait') as wait,
                  patch.object(gh, 'graphql', side_effect=errors) as api):
                with self.assertRaises(HTTPError) as caught:
                    gh.inventory('org/fixture', line='pr', page_info=page_info)
                self.assertIs(caught.exception, errors[-1])
                self.assertEqual(api.call_count, len(errors))
                self.assertEqual([c.args[0] for c in wait.call_args_list], delays)
                self.assertEqual(page_info, {})

    def test_inventory_retries_tls_eof_but_never_certificate_failure(self):
        eof = urllib3.exceptions.SSLError(ssl.SSLEOFError(8, '[SSL: UNEXPECTED_EOF_WHILE_READING]'))
        result = dict(repository=repo(pullRequests=page()))
        with (patch.object(gh, 'graphql', side_effect=[eof, result]) as api,
              patch.object(http_client, '_wait') as wait):
            self.assertEqual(gh.inventory('org/fixture', line='pr'), ([], None))
            self.assertEqual(api.call_count, 2)
            wait.assert_called_once_with(1)
        invalid = urllib3.exceptions.SSLError(ssl.SSLCertVerificationError(1, 'CERTIFICATE_VERIFY_FAILED'))
        with (patch.object(gh, 'graphql', side_effect=invalid) as api,
              patch.object(http_client, '_wait') as wait):
            with self.assertRaises(urllib3.exceptions.SSLError) as caught:
                gh.inventory('org/fixture', line='pr')
            self.assertIs(caught.exception, invalid)
            api.assert_called_once()
            wait.assert_not_called()

    def test_inventory_preserves_real_403_but_defers_all_unattempted_projects(self):
        state = self.work / 'state.json'
        csv = self.work / 'manifest.csv'
        args = ['--project', 'org/attempted', '--project', 'org/waiting', '--project', 'org/last',
                '--line', 'both', '--manifest', str(csv), '--state', str(state)]
        with (patch.dict(os.environ, DATACOLLECT_GITHUB_TOKEN='fixture'),
              patch.object(http_client, '_pool') as pool, patch.object(http_client, 'proxy_bypass', return_value=True),
              patch('builtins.print') as output):
            pool.return_value.request.return_value = Mock(status=403, reason='Forbidden', headers={'Retry-After': '600'})
            self.assertEqual(discover_github.main(args), 1)
            report = json.loads(output.call_args.args[0])
            self.assertEqual(report['errors'], [dict(project='org/attempted', error='HTTP Error 403: Forbidden',
                                                     cursor=None)])
            self.assertEqual(report['deferred']['pending_projects'], 2)
            self.assertEqual(report['deferred']['first_project'], 'org/waiting')
            self.assertEqual(json.loads(state.read_text())['cursors'], {'org/attempted': ''})
            before = state.read_bytes()
            self.assertEqual(discover_github.main(args), 1)
            report = json.loads(output.call_args.args[0])
            self.assertEqual(report['errors'], [])
            self.assertEqual(report['deferred']['pending_projects'], 3)
            self.assertEqual(before, state.read_bytes())
            self.assertFalse(csv.exists())
            pool.return_value.request.assert_called_once()

    def test_deferred_inventory_keeps_current_cursor_and_completed_refresh_evidence(self):
        state = self.work / 'state.json'
        csv = self.work / 'manifest.csv'
        args = ['--project', 'org/fixture', '--project', 'org/last', '--line', 'both',
                '--manifest', str(csv), '--state', str(state)]
        pr = dict(number=1, mergedAt='2021-01-01', headRefOid='a'*40)
        first = dict(repository=repo(pullRequests=page(pr, total=2, cursor='next')))
        paused = http_client.HostDeferred('https://api.github.com/graphql', 600)
        with patch.object(gh, 'graphql', side_effect=[first, paused]) as api, patch('builtins.print') as output:
            self.assertEqual(discover_github.main(args), 1)
            self.assertEqual(api.call_count, 2)
            self.assertEqual(json.loads(state.read_text())['cursors'], {'org/fixture': 'next'})
            self.assertEqual([r['kind'] for r in manifest(csv)], ['repo', 'pr'])
            report = json.loads(output.call_args.args[0])
            self.assertEqual(report['errors'], [])
            self.assertEqual(report['deferred']['pending_projects'], 2)
        last = dict(repository=repo(pullRequests=page(dict(pr, number=2), total=2)))
        with patch.object(gh, 'graphql', side_effect=[last, paused]) as api:
            self.assertEqual(discover_github.main(args), 1)
            self.assertEqual(api.call_args_list[0].kwargs['after'], 'next')
            self.assertTrue(json.loads(state.read_text())['progress']['org/fixture']['complete'])
            before = state.read_bytes()
        with patch.object(gh, 'graphql', side_effect=paused):
            self.assertEqual(discover_github.main(args + ['--refresh']), 1)
            self.assertEqual(state.read_bytes(), before)

    def test_shared_cooldown_skips_search_queries_and_registration_without_writes(self):
        state = self.work / 'state.json'
        args = ['--project', 'org/fixture', '--search', 'one', '--search', 'two',
                '--register', '--state', str(state)]
        with (patch.object(discover_github, 'github_wait', return_value=120),
              patch.object(discover_github, 'Store') as db, patch.object(gh, 'graphql') as api,
              patch('builtins.print') as output):
            self.assertEqual(discover_github.main(args), 1)
            db.assert_not_called()
            api.assert_not_called()
            output.assert_called_once()
            report = json.loads(output.call_args.args[0])
            self.assertEqual(report['errors'], [])
            self.assertEqual(report['deferred']['pending_searches'], 2)
            self.assertEqual(report['deferred']['pending_projects'], 1)
            self.assertFalse(state.exists())

    @patch.dict(os.environ, DATACOLLECT_GROUPED='0')
    def test_inventory_skips_unverified_pr_resumes_and_keeps_completed_cursor(self):
        valid = dict(number=1, headRefOid='f' * 40, mergedAt='2021-01-02')
        first = repo(pullRequests=page(valid, dict(valid, mergedAt=None, number=2), total=3, cursor='next'))
        second = repo(pullRequests=page(dict(valid, number=3), total=3))
        repaired = repo(pullRequests=page(valid, dict(valid, number=2), dict(valid, number=3)))
        path = self.work / 'manifest.csv'
        seeds = self.work / 'projects.csv'
        seeds.write_text('project,domain\nORG/Fixture,Database\n')
        args = ['--projects-file', str(seeds), '--manifest', str(path),
                '--state', str(self.work / 'state.json'), '--pages', '1']
        with patch.object(gh, 'graphql', side_effect=[dict(repository=r) for r in [first, second, repaired, first]]) as api:
            self.assertEqual(discover_github.main(args), 1)
            self.assertEqual(discover_github.main(args), 1)
            self.assertEqual(api.call_args.kwargs['after'], 'next')
            self.assertEqual(discover_github.main(args), 0)
            self.assertIsNone(api.call_args.kwargs['after'])
            self.assertEqual(discover_github.main(args), 0)
            self.assertEqual(api.call_count, 3)
            self.assertEqual(discover_github.main(args + ['--refresh']), 1)
        rows = manifest(path)
        self.assertTrue(all(r['domain'] == 'Database' for r in rows))
        self.assertEqual([row['native_key'] for row in rows], ['repo', 'pull/1', 'pull/3', 'pull/2'])
        self.assertTrue(all(r['project'] == 'org/fixture' and r['expected_bytes'] is None for r in rows))

    def run_inventory(self, *pages, newest=False, register=False):
        path = self.work / 'inventory.json'
        args = ['--project', 'Org/Fixture', '--line', 'pr', '--pages', '1', '--state', str(path),
                '--manifest', str(self.work / 'inventory.csv')]
        if newest:
            args.append('--newest-first')
        if register:
            args.append('--register')
        updates = []
        with patch.object(gh, 'graphql', side_effect=[dict(repository=repo(pullRequests=p)) for p in pages]) as api:
            for _ in pages:
                code = discover_github.main(args)
                state = json.loads(path.read_text())
                updates.append((code, state['cursors']['org/fixture'], state['progress']['org/fixture']['distinct']))
        return updates, api.call_args_list

    def test_terminal_page_short_and_partial_registration_are_retried(self):
        one = dict(number=1, mergedAt='2021-01-01', headRefOid='b'*40, commits={'totalCount': 2})
        two = dict(one, number=2)
        three = dict(one, number=3)
        db = Mock()
        db.register_group.side_effect = [ValueError('split page'), [102], [103]]
        db.register.side_effect = [101, ValueError('registration failed')]
        with patch.object(discover_github, 'Store', return_value=db):
            updates, calls = self.run_inventory(page(one, two, total=3), page(one, two, total=3),
                                                page(one, two, three), register=True)
        self.assertEqual(updates, [(1, '', 1), (1, '', 2), (0, None, 3)])
        self.assertEqual([[r['native_key'] for r in c.args[0]] for c in db.register_group.call_args_list],
                         [['pull/1', 'pull/2'], ['pull/2'], ['pull/3']])
        for call in db.register_group.call_args_list:
            for row in call.args[0]:
                self.assertEqual(row['_repository_id'], 'R_fixture')
                self.assertEqual(row['_pull_counts'], {'commits': 2})
        self.assertEqual(len(manifest(self.work / 'inventory.csv')), 3)
        self.assertTrue(all('direction:ASC' in c.args[0] for c in calls))

    def test_duplicate_across_pages_cannot_mask_missing_number_and_total_growth(self):
        one = dict(number=1, mergedAt='2021-01-01', headRefOid='b'*40)
        two, three = dict(one, number=2), dict(one, number=3)
        updates, calls = self.run_inventory(page(one, total=2, cursor='after-1'), page(one, total=2),
                                            page(one, total=2, cursor='after-1'), page(two, three, total=3),
                                            newest=True)
        self.assertEqual(updates, [(0, 'after-1', 1), (1, '', 1), (0, 'after-1', 1), (0, None, 3)])
        self.assertEqual([c.kwargs['after'] for c in calls], [None, 'after-1', None, 'after-1'])
        self.assertTrue(all('direction:DESC' in c.args[0] for c in calls))
        self.assertEqual(len(manifest(self.work / 'inventory.csv')), 3)

    def test_shrinking_totals_require_a_fresh_pass_even_when_count_matches(self):
        one = dict(number=1, mergedAt='2021-01-01', headRefOid='b'*40)
        two, three = dict(one, number=2), dict(one, number=3)
        updates, _ = self.run_inventory(page(one, total=3, cursor='next'), page(two, total=2), page(two, three))
        self.assertEqual(updates, [(0, 'next', 1), (1, '', 2), (0, None, 2)])

    def test_cross_run_cursor_cycle_reconciles_without_republishing(self):
        one = dict(number=1, mergedAt='2021-01-01', headRefOid='b'*40)
        two, three = dict(one, number=2), dict(one, number=3)
        db = Mock()
        db.register_group.side_effect = [[11], [12], [13]]
        with patch.object(discover_github, 'Store', return_value=db):
            updates, calls = self.run_inventory(page(one, total=3, cursor='A'), page(two, total=3, cursor='B'),
                                                page(three, total=3, cursor='A'), page(one, total=3, cursor='A'),
                                                page(two, total=3, cursor='A'), page(one, two, three),
                                                register=True)
        self.assertEqual(updates, [(0, 'A', 1), (0, 'B', 2), (1, '', 3),
                                   (0, 'A', 1), (1, '', 2), (0, None, 3)])
        self.assertEqual([c.kwargs['after'] for c in calls], [None, 'A', 'B', None, 'A', None])
        self.assertEqual(db.register_group.call_count, 3)
        self.assertEqual(len(manifest(self.work / 'inventory.csv')), 3)

    def test_changed_repository_id_cannot_mix_pages_under_the_same_name(self):
        one = dict(number=1, mergedAt='2021-01-01', headRefOid='b'*40)
        first = repo(pullRequests=page(one, total=2, cursor='A'))
        replaced = repo(id='R_new', pullRequests=page(dict(one, number=99), total=2))
        second = repo(pullRequests=page(dict(one, number=2), total=2))
        path = self.work / 'state.json'
        csv = self.work / 'manifest.csv'
        args = ['--project', 'org/fixture', '--line', 'pr', '--pages', '1', '--state', str(path),
                '--manifest', str(csv)]
        with patch.object(gh, 'graphql', side_effect=[dict(repository=r) for r in
                          [first, replaced, replaced, second, replaced, replaced]]) as api:
            self.assertEqual(discover_github.main(args), 0)
            prior = path.read_bytes()
            for _ in range(2):
                self.assertEqual(discover_github.main(args), 1)
                self.assertEqual(prior, path.read_bytes())
            self.assertEqual(discover_github.main(args), 0)
            self.assertEqual(discover_github.main(args + ['--refresh']), 1)
            self.assertEqual(discover_github.main(args), 1)
            self.assertEqual([c.kwargs['after'] for c in api.call_args_list], [None, 'A', 'A', 'A', None, None])
        self.assertEqual([r['native_key'] for r in manifest(csv)], ['pull/1', 'pull/2'])

    def test_registration_scope_distinguishes_socket_host_and_port(self):
        for mode, socket, host, port, changed in [
                ('dev', '/tmp/a.sock', '', '3306', {'DATACOLLECT_DB_SOCKET': '/tmp/b.sock'}),
                ('prod', '', 'db1', '3306', {'DATACOLLECT_DB_HOST': 'db2'}),
                ('prod', '', 'db1', '3306', {'DATACOLLECT_DB_PORT': '3307'})]:
            path = self.work / 'state.json'
            path.unlink(missing_ok=True)
            args = ['--project', 'org/fixture', '--line', 'repo', '--register', '--state', str(path)]
            db = Mock()
            db.register_group.return_value = [11]
            with patch.dict(os.environ, DATACOLLECT_MODE=mode, DATACOLLECT_DB_NAME='same',
                            DATACOLLECT_DB_SOCKET=socket, DATACOLLECT_DB_HOST=host, DATACOLLECT_DB_PORT=port), \
                    patch.object(discover_github, 'Store', return_value=db) as store, \
                    patch.object(discover_github, 'check_graphql'), \
                    patch.object(gh, 'graphql', return_value=dict(repository=repo())):
                self.assertEqual(discover_github.main(args), 0)
                with patch.dict(os.environ, changed), patch('sys.stderr'), self.assertRaises(SystemExit):
                    discover_github.main(args)
                store.assert_called_once()

    def test_repo_pages_publish_once_per_batch_and_resume_only_unfinished_names(self):
        csv, state = self.work / 'repos.csv', self.work / 'state.json'
        names = [f'org/demo-{n}' for n in range(41)]
        args = ['--line', 'repo', '--register', '--manifest', str(csv), '--state', str(state)]
        for name in names:
            args.extend(['--project', name])
        db = Mock()
        db.register_group.side_effect = lambda rows, **kwargs: list(range(1, len(rows)+1))
        found = {n: dict(repo(id='r'+str(i)), nameWithOwner=n) for i,n in enumerate(names)}
        pause = http_client.HostDeferred('https://api.github.com/graphql', 600)
        with (patch.object(discover_github, 'repository_page', side_effect=[found, pause, found, found]) as pages,
              patch.object(discover_github, 'Store', return_value=db),
              patch.object(discover_github, 'save', wraps=discover_github.save) as save,
              patch('builtins.print') as output):
            self.assertEqual(discover_github.main(args), 1)
            self.assertEqual(json.loads(output.call_args.args[0])['deferred']['pending_projects'], 21)
            self.assertEqual(len(manifest(csv)), 20)
            self.assertEqual(discover_github.main(args), 0)
            self.assertEqual(discover_github.main(args), 0)
            self.assertEqual(save.call_count, 3)
            self.assertEqual([len(c.args[0]) for c in pages.call_args_list], [20, 20, 20, 1])
        self.assertEqual([len(c.args[0]) for c in db.register_group.call_args_list], [20, 20, 1])
        self.assertEqual([r['project'] for r in manifest(csv)], names)

    def test_conflicting_registration_ids_never_complete_the_page(self):
        one = dict(number=1, mergedAt='2021-01-01', headRefOid='b'*40)
        both = page(one, dict(one, number=2))
        db = Mock()
        db.register_group.side_effect = [[12, 12], [12, 13]]
        with patch.object(discover_github, 'Store', return_value=db):
            updates, _ = self.run_inventory(both, both, register=True)
        self.assertEqual(updates, [(1, '', 0), (0, None, 2)])

    def test_cursor_alone_does_not_verify_completion_or_previous_pages(self):
        one = dict(number=1, mergedAt='2021-01-01', headRefOid='b'*40)
        state = self.work / 'inventory.json'
        for cursor in (None, 'previous'):
            state.write_text(json.dumps(dict(cursors={'org/fixture': cursor})))
            updates, calls = self.run_inventory(page(one))
            self.assertEqual(updates, [(0, None, 1)])
            self.assertIsNone(calls[0].kwargs['after'])

    def test_worker_once_peeks_same_source_without_claiming_the_rest(self):
        from datacollect.pipeline import run
        row = dict(gh.candidate('org/fixture', number=5), source_id=8, item_id=1)
        store = Mock()
        store.claim_batch.return_value = [row]
        store.items.return_value = [dict(status='rejected', token_count=None)]
        store.prefetch_prs.return_value = [dict(native_key='pull/6')]
        git = Mock(root=self.work)
        git.prefetch.side_effect = ConnectionError('missing PR ref')

        def process_current(store, row, counter):
            gh._prefetch(store, row, git, 5, 'a'*40)

        with patch('datacollect.pipeline.process', side_effect=process_current):
            run(store, [1, 2], 'worker', None, once=True)
        store.claim_batch.assert_called_once()
        store.prefetch_prs.assert_called_once_with(row, [1, 2], limit=99)
        git.prefetch.assert_called_once_with([5, 6], head='a'*40)
        self.assertTrue(row['_prefetch_failed'])
        store.finish.assert_not_called()

    def test_priority_reuses_sizes_and_orders_each_page_without_dropping_other_rows(self):
        def entry(n, path, total=1):
            return dict(number=n, headRefOid='a'*40, mergedAt='2021-02-01', body='fix', additions=1,
                        deletions=1, changedFiles=total, files=page(dict(path=path, changeType='MODIFIED'), total=total),
                        commits=page(1), comments=page(), reviews=page(), reviewThreads=page(),
                        closingIssuesReferences=page())

        audit = next(n for n in range(100, 10000)
                     if int(gh.sha256(f'org/fixture#{n}'.encode()).hexdigest(), 16) % 100 == 0)
        records = [entry(1, 'Cargo.lock'), entry(2, 'several.py', 6), entry(3, 'big.py'), entry(4, 'huge.py'),
                   entry(5, 'unknown.py'), entry(audit, 'small.py')]
        answer = dict(repository=repo(pullRequests=page(*records)))
        sizes = {'a'*40 + ':' + r['files']['nodes'][0]['path']: n for r, n in
                 zip(records, (150000, 0, 120000, 1500001, None, 100)) if n is not None}
        args = ['--project', 'org/fixture', '--line', 'pr', '--pages', '1']
        first, second = self.work / 'normal.csv', self.work / 'ordered.csv'
        state = self.work / 'ordered.json'
        with (patch.object(gh, 'graphql', return_value=answer), patch.object(gh, '_blob_sizes', return_value=sizes) as blobs,
              patch.object(discover_github, 'github_wait', return_value=0)):
            self.assertEqual(discover_github.main(args + ['--manifest', str(first)]), 0)
            ordered = args + ['--manifest', str(second), '--state', str(state), '--prioritize']
            self.assertEqual(discover_github.main(ordered), 0)
            self.assertEqual(discover_github.main(ordered), 0)
            self.assertEqual(blobs.call_count, 2)
            self.assertEqual(*blobs.call_args_list)
        self.assertCountEqual(manifest(first), manifest(second))
        self.assertEqual([r['native_key'] for r in manifest(second)],
                         [f'pull/{n}' for n in (audit, 3, 2, 1, 4, 5)])
        self.assertEqual(json.loads(state.read_text())['progress']['org/fixture']['distinct'], 6)

    def test_small_change_requires_all_head_sizes_and_preserves_audit_sample(self):
        def tiny(number):
            return dict(number=number, headRefOid='a'*40, mergedAt='2021-02-01', body='fix', additions=1,
                        deletions=1, changedFiles=1, files=page(dict(path=f'{number}.py', changeType='MODIFIED')),
                        commits=page(1), comments=page(), reviews=page(), reviewThreads=page(),
                        closingIssuesReferences=page())

        records = [tiny(i) for i in range(1, 7)]
        records[3]['files']['totalCount'] = 2
        records[4]['comments']['totalCount'] = 17
        records[5]['commits']['totalCount'] = 1001
        removed = tiny(7)
        removed['files']['nodes'][0]['changeType'] = 'DELETED'
        self.assertEqual(gh.prefilter('org/fixture', [removed]), {})
        first = dict(repository=repo(pullRequests=page(*records)))
        sizes = dict(repository=dict(f0=dict(byteSize=100), f1=dict(byteSize=240000), f2=None))
        info = {}
        with patch.object(gh, 'graphql', side_effect=[first, sizes]) as api:
            rows, _ = gh.inventory('org/fixture', line='pr', page_info=info)
        self.assertEqual([r['native_key'] for r in rows], [f'pull/{i}' for i in range(2, 6)])
        self.assertIn('files(first:4)', api.call_args_list[0].args[0])
        self.assertIn('a'*40 + ':1.py', api.call_args_list[1].args[0])
        self.assertEqual(info['decisions'][1]['reason'], 'likely_short')
        self.assertEqual(info['decisions'][6]['reason'], 'over_limit')
        with patch.object(gh, 'graphql', side_effect=[first, TimeoutError()]):
            rows, _ = gh.inventory('org/fixture', line='pr', page_info=info)
        self.assertEqual([r['native_key'] for r in rows], [f'pull/{i}' for i in range(1, 6)])
        self.assertEqual(set(info['decisions']), {6})
        with patch.object(gh, '_blob_sizes', side_effect=lambda proj, group: dict.fromkeys(group, 1)):
            values = [tiny(i) for i in range(1, 1001)]
            decisions = gh.prefilter('org/fixture', values)
            self.assertEqual(gh.prefilter('org/fixture', reversed(values)), decisions)
            self.assertIn('audit', {d['reason'] for d in decisions.values()})

    def test_optional_sizing_isolates_failed_groups_and_respects_cooldown_and_stop(self):
        paths = [f'head:{i}' for i in range(201)]
        with patch.object(gh, 'graphql', side_effect=[ConnectionError(), dict(repository=dict(f0=dict(byteSize=8)))]):
            self.assertEqual(gh._blob_sizes('org/fixture', paths), {paths[200]: 8})
        for error in (InterruptedError(), HTTPError('url', 429, 'limit', {}, None),
                      HTTPError('url', 503, 'wait', {'Retry-After': '120'}, None)):
            if isinstance(error, HTTPError):
                self.addCleanup(error.close)
            with patch.object(gh, 'graphql', side_effect=error) as query, self.assertRaises(type(error)):
                gh._blob_sizes('org/fixture', paths)
            query.assert_called_once()

    def test_blob_alias_batches_reduce_requests_without_changing_sizes(self):
        paths = ['a'*40 + f':folder/{n}.py' for n in range(200)]
        sizes = {path: i for i, path in enumerate(paths)}

        def lookup(query, *, partial_aliases, **kwargs):
            for alias, expr in partial_aliases.items():
                self.assertIn(f'{alias}:object(expression:{json.dumps(expr)})', query)
            return dict(repository={alias: dict(byteSize=sizes[expr]) for alias, expr in partial_aliases.items()})

        for batch, requests in [(100, 2), (200, 1)]:
            with patch.object(gh, 'BLOB_BATCH', batch), patch.object(gh, 'graphql', side_effect=lookup) as api:
                self.assertEqual(gh._blob_sizes('org/fixture', paths), sizes)
                self.assertEqual(api.call_count, requests)
        long_paths = ['a'*40 + ':' + '目'*128 + f'/{n}' for n in range(80)]
        groups = list(gh._blob_queries(long_paths))
        self.assertGreater(len(groups), 1)
        self.assertEqual([p for group, _ in groups for p in group.values()], long_paths)
        self.assertTrue(all(len(fields) <= 32 * 1024 for _, fields in groups))

    def test_extra_sizes_use_only_last_batch_space_and_rotate_source_paths(self):
        def entry(n, *paths):
            return dict(number=n, headRefOid=f'{n:040x}', mergedAt='2021-02-01', body='fix', additions=1,
                        deletions=0, changedFiles=len(paths), files=page(*[
                            dict(path=path, changeType='MODIFIED') for path in paths]),
                        commits=page(1), comments=page(), reviews=page(), reviewThreads=page(),
                        closingIssuesReferences=page())

        audit = next(n for n in range(100, 10000)
                     if int(gh.sha256(f'org/fixture#{n}'.encode()).hexdigest(), 16) % 100 == 0)
        pulls = [entry(1, 'short.py'), entry(audit, 'sample.py'), entry(2, 'README.md', 'a.py', 'b.py'),
                 entry(3, 'Cargo.lock', 'c.rs', 'd.rs'), entry(4, 'guide.rst')]
        for pr in pulls[2:]:
            pr['additions'] = 300  # Outside the small-change screen.
        first = dict(repository=repo(pullRequests=page(*pulls)))

        def lookup(query, **kwargs):
            if 'pullRequests(' in query:
                return first
            return dict(repository={k: dict(byteSize=120000 if v.endswith(':c.rs') else 10)
                                    for k, v in kwargs['partial_aliases'].items()})

        before, after = {}, {}
        for info, enabled in ((before, False), (after, True)):
            with patch.object(gh, 'BLOB_BATCH', 5), patch.object(gh, 'graphql', side_effect=lookup) as api:
                gh.inventory('org/fixture', line='pr', page_info=info, prioritize=True, fill_sizes=enabled)
                self.assertEqual(api.call_count, 2)
                paths = [e.split(':', 1)[1] for e in api.call_args.kwargs['partial_aliases'].values()]
                self.assertEqual(paths, ['short.py', 'sample.py'] + (['a.py', 'c.rs', 'guide.rst'] if enabled else []))
        self.assertEqual(before['decisions'], after['decisions'])
        self.assertEqual(after['decisions'][audit]['reason'], 'audit')
        self.assertEqual(before['priorities'][3], 'other')
        self.assertEqual(after['priorities'][3], 'large_post')
        self.assertEqual(after['signals'][3]['sized_paths'], 1)
        self.assertEqual(before['priorities'].keys(), after['priorities'].keys())

    def test_extra_sizes_never_open_a_query_or_displace_required_paths(self):
        with patch.object(gh, 'BLOB_BATCH', 2):
            for paths in ([], ['a', 'b'], ['a', 'b', 'c'], ['a', 'b', 'c', 'd']):
                groups = list(gh._blob_queries(paths, ['长'*6000, 'extra', 'another']))
                self.assertEqual(len(groups), len(list(gh._blob_queries(paths))))
                expected = paths + (['extra'] if len(paths) % 2 else [])
                self.assertEqual([p for group, _ in groups for p in group.values()], expected)

    def test_inventory_signals_isolate_partial_size_without_extra_queries(self):
        paths = ['one.py', 'two.py', 'Cargo.lock', 'deleted.py']
        files = [dict(path=p, changeType='MODIFIED') for p in paths]
        files[-1]['changeType'] = 'DELETED'
        pr = dict(number=2, headRefOid='a'*40, mergedAt='2021-02-01', body='fix', additions=1,
                  deletions=1, changedFiles=4, files=page(*files), commits=page(1), comments=page(),
                  reviews=page(), reviewThreads=page(), closingIssuesReferences=page())
        result = dict(data=dict(repository=dict(f0=dict(byteSize=120000), f1=dict(byteSize=0),
                                                   f2=dict(byteSize=1500001))),
                      errors=[dict(path=['repository', 'f1', 'byteSize'], message='incomplete')])
        with patch.dict(os.environ, DATACOLLECT_GITHUB_TOKEN='fixture'), patch.object(gh, 'Opener') as opener:
            response = opener.return_value.open.return_value.__enter__.return_value
            response.headers = {}
            response.read.side_effect = [json.dumps(dict(data=dict(repository=repo(pullRequests=page(pr))))).encode(),
                                         json.dumps(result).encode()]
            info = {}
            rows, _ = gh.inventory('org/fixture', line='pr', page_info=info, prioritize=True)
            self.assertEqual(opener.return_value.open.call_count, 2)
        self.assertEqual(rows, [gh.candidate('org/fixture', number=2)])
        self.assertEqual(info['signals'][2], dict(paths=paths[:2], path_bytes={'one.py': 120000},
                                                post_bytes=120000, sized_paths=1, changedFiles=4))
        self.assertEqual(info['priorities'][2], 'large_post')
        self.assertEqual(info['decisions'], {})
        self.assertEqual(gh._signals(pr, {})['post_bytes'], None)
        self.assertEqual(gh._signals(pr, {'a'*40 + ':one.py': 1500001})['paths'], ['two.py'])

    def test_conflicting_duplicate_skip_evidence_queues_each_number_once(self):
        one = dict(number=1, mergedAt='2021-01-01', headRefOid='a'*40, changedFiles=3001)
        two = dict(one, number=2)
        updates, _ = self.run_inventory(page(one, dict(one, changedFiles=2), one, two, total=2, cursor='next'),
                                        page(dict(two, headRefOid='b'*40), total=2))
        self.assertEqual(updates, [(0, 'next', 2), (0, None, 2)])
        self.assertEqual([r['native_key'] for r in manifest(self.work / 'inventory.csv')], ['pull/1', 'pull/2'])
        state = json.loads((self.work / 'inventory.json').read_text())
        self.assertNotIn('decisions', state['progress']['org/fixture'])

    def test_skips_reconcile_without_registration_across_pages(self):
        one = dict(number=1, mergedAt='2021-01-01', headRefOid='b'*40, changedFiles=3001)
        two = dict(one, number=2, changedFiles=3)
        db = Mock()
        db.register_group.return_value = [101]
        with patch.object(discover_github, 'Store', return_value=db):
            updates, calls = self.run_inventory(page(one, total=2, cursor='a'), page(two, total=2), register=True)
        self.assertEqual(updates, [(0, 'a', 1), (0, None, 2)])
        db.register_group.assert_called_once()
        state = json.loads((self.work / 'inventory.json').read_text())
        self.assertEqual(state['progress']['org/fixture']['decisions']['1']['reason'], 'over_limit')
        self.assertEqual(db.register_group.call_args.args[0][0]['native_key'], 'pull/2')
        self.assertEqual([r['native_key'] for r in manifest(self.work / 'inventory.csv')], ['pull/2'])

    def test_failed_refresh_cannot_fill_a_missing_page_with_old_skips(self):
        one = dict(number=1, mergedAt='2021-01-01', headRefOid='b'*40, changedFiles=3001)
        two, three = dict(one, number=2), dict(one, number=3)
        state = self.work / 'inventory.json'
        args = ['--project', 'org/fixture', '--line', 'pr', '--state', str(state),
                '--manifest', str(self.work / 'inventory.csv')]
        responses = [dict(repository=repo(pullRequests=page(one, two))),
                     *(TimeoutError() for _ in range(http_client.MAX_ATTEMPTS)),
                     dict(repository=repo(pullRequests=page(one, three, total=3))),
                     dict(repository=repo(pullRequests=page(one, three, dict(one, number=4))))]
        with patch.object(gh, 'graphql', side_effect=responses) as api, patch.object(http_client, '_wait') as wait:
            self.assertEqual(discover_github.main(args), 0)
            self.assertEqual(discover_github.main(args + ['--refresh']), 1)
            self.assertEqual(api.call_count, 1 + http_client.MAX_ATTEMPTS)
            self.assertEqual(wait.call_count, http_client.MAX_ATTEMPTS - 1)
            failed = json.loads(state.read_text())['progress']['org/fixture']
            self.assertEqual(failed['repo_id'], 'R_fixture')
            self.assertNotIn('decisions', failed)
            self.assertEqual(discover_github.main(args), 1)
            partial = json.loads(state.read_text())['progress']['org/fixture']
            self.assertFalse(partial['complete'])
            self.assertEqual(partial['distinct'], 2)
            self.assertEqual(discover_github.main(args), 0)
        final = json.loads(state.read_text())['progress']['org/fixture']
        self.assertTrue(final['complete'])
        self.assertEqual(set(final['decisions']), {'1', '3', '4'})

    def test_overlapping_pages_promote_skip_once_and_keep_audit_receipt(self):
        one = dict(number=1, mergedAt='2021-01-01', headRefOid='a'*40)
        two = dict(one, number=2)
        skip = {1: dict(reason='likely_short', post_bytes=200)}
        audit = {1: dict(reason='audit', post_bytes=200)}
        db = Mock()
        db.register_group.side_effect = [[101], [102]]
        with patch.object(discover_github, 'Store', return_value=db), \
                patch.object(gh, 'prefilter', side_effect=[skip, audit, skip]):
            updates, _ = self.run_inventory(page(one, total=2, cursor='A'), page(one, total=2, cursor='B'),
                                            page(one, two), register=True)
        self.assertEqual(updates, [(0, 'A', 1), (0, 'B', 1), (0, None, 2)])
        self.assertEqual([[r['native_key'] for r in c.args[0]] for c in db.register_group.call_args_list],
                         [['pull/1'], ['pull/2']])
        entry = json.loads((self.work / 'inventory.json').read_text())['progress']['org/fixture']
        self.assertEqual(entry['decisions']['1']['reason'], 'audit')

    def test_skip_and_audit_numbers_kept_in_completed_state(self):
        one = dict(number=1, mergedAt='2021-01-01', headRefOid='a'*40)
        decisions = {1: dict(reason='likely_short', post_bytes=200), 2: dict(reason='audit', post_bytes=50)}
        with patch.object(gh, 'prefilter', return_value=decisions):
            updates, _ = self.run_inventory(page(one, dict(one, number=2)))
        self.assertEqual(updates, [(0, None, 2)])
        state = json.loads((self.work / 'inventory.json').read_text())['progress']['org/fixture']
        self.assertEqual(state['decisions']['1']['reason'], 'likely_short')
        self.assertEqual(state['decisions']['2']['reason'], 'audit')
        self.assertEqual(state['decisions']['2']['head'], 'a'*40)
        self.assertEqual([r['native_key'] for r in manifest(self.work / 'inventory.csv')], ['pull/2'])

    def test_large_file_lists_follow_every_cursor_and_reject_missing_tail(self):
        # Synthetic pages at the two observed inventory sizes. A replay does not measure quota.
        for size, extra in ((2109, 21), (537, 5)):
            paths = [dict(path=f'{i}.py', changeType='MODIFIED') for i in range(size)]
            chunks = [page(*paths[i:i+100], total=size, cursor=str(i+100) if i+100 < size else None)
                      for i in range(0, size, 100)]
            first = dict(id='pr', files=chunks[0])
            rest = [dict(node=dict(id='pr', files=c)) for c in chunks[1:]]
            counts = {}
            with patch.object(gh, 'graphql', side_effect=rest) as api:
                self.assertEqual(gh.pages(first, 'PullRequest', 'files', 'path changeType', counts), paths)
            self.assertEqual(counts['files'], extra + 1)
            self.assertEqual([c.kwargs['after'] for c in api.call_args_list],
                             [str(i*100) for i in range(1, extra+1)])
            chunks[-1]['nodes'].pop()
            with patch.object(gh, 'graphql', side_effect=rest), self.assertRaises(gh.PullLimit) as error:
                gh.pages(first, 'PullRequest', 'files', 'path changeType', {})
            self.assertEqual(error.exception.reason, 'platform_truncated')

    def test_local_pr_caps_and_terminal_platform_truncation_are_not_retryable(self):
        for count, files, reason in [(1001, 2, 'over_limit'), (1, 3001, 'over_limit'),
                                     (2, 1, 'platform_truncated')]:
            pr = dict(merged=True, mergedAt='2021-01-01', state='MERGED', changedFiles=files,
                      commits=page(total=count), comments=page(), reviews=page())
            store, row = Mock(), gh.candidate('org/fixture', number=1)
            with patch.object(gh, 'graphql') as api:
                process(store, row, None, lambda *args: gh.pull_material(pr, {}))
                api.assert_not_called()
            store.finish.assert_called_once()
            self.assertEqual(store.finish.call_args.args[1], 'rejected')
            self.assertTrue(json.loads(store.finish.call_args.kwargs['processing_note'])[reason])

    def test_collection_matches_real_git_tree_and_pr_head_without_network(self):
        local = self.work / 'origin'
        local.mkdir()

        def git(*args):
            return subprocess.check_output(['git', '-c', 'user.name=Fixture', '-c', 'user.email=test@example.invalid',
                                            '-c', 'commit.gpgsign=false', *args], cwd=local).decode().strip()

        git('init', '-q')
        (local / 'LICENSE').write_text('Fixture license')
        (local / 'README.md').write_text('Database engine\n')
        (local / 'old.py').write_text('old = 1\n')
        (local / 'icon.png').symlink_to('old.py')
        git('add', '.')
        git('commit', '-qm', 'initial')
        parent = git('rev-parse', 'HEAD')
        (local / 'old.py').unlink()
        (local / 'README.md').write_text('Compiler guide\n')
        (local / 'src').mkdir()
        (local / 'src' / 'a b.py').write_text('new = 2\n')
        (local / 'src' / 'COPYING').write_text('Additional conditions')
        (local / 'icon.png').unlink()
        (local / 'icon.png').write_bytes(b'\0\1')
        git('add', '-A')
        git('commit', '-qm', 'change')
        sha = git('rev-parse', 'HEAD')
        project = 'org/fixture'
        cache = GitObjects(self.work, project)
        cache.remote = local.as_uri()
        git('update-ref', 'refs/pull/4/head', sha)
        git('update-ref', 'refs/pull/5/head', parent)
        warm = GitObjects(self.work / 'batch', project)
        warm.remote = local.as_uri()
        self.assertEqual(warm.prefetch([4, 5]), 1)
        self.assertEqual(warm.prefetch([5, 4]), 0)
        self.assertEqual(warm.prefetch([4, 5], head=sha), 0)
        warm.ensure([sha, parent])
        self.assertEqual(warm.fetches, 1)
        witness = dict(id='I', number=9, title='Bug report', body='Issue text', author=None,
                       repository=dict(nameWithOwner='Org/Fixture', isPrivate=False), url='fixture',
                       timelineItems=page(dict(id='event', closer={'id': 'target'})), comments=page(comment('linked')))
        other = dict(witness, id='II', number=10, timelineItems=page(dict(id='event', closer={'id': 'other'})))
        pr = dict(id='target', number=4, title='Change', body='Description', author={'login': 'member'},
                  state='MERGED', merged=True, createdAt='2021-01-01', closedAt='2021-01-02', mergedAt='2021-01-02',
                  headRefOid=sha, mergeCommit={'oid': 'b' * 40}, changedFiles=5,
                  comments=page(comment('one'), total=2, cursor='more'),
                  reviews=page(comment('two', commit={'oid': sha}, state='APPROVED')),
                  reviewThreads=page(dict(id='thread', comments=page(comment('three', path='src/a b.py',
                                      originalCommit={'oid': sha}, diffHunk='+new')))),
                  closingIssuesReferences=page(witness, other),
                  commits=page(dict(commit=dict(oid=sha, parents=dict(nodes=[dict(oid=parent)]), message='change'))),
                  files=page(*[dict(path=p, changeType={'old.py': 'DELETED', 'README.md': 'MODIFIED'}.get(p, 'ADDED'))
                               for p in ('old.py', 'src/a b.py', 'icon.png', 'src/COPYING', 'README.md')],
                             dict(path='icon.png', changeType='DELETED')))
        store = Mock(work=self.work)
        api = [dict(repository=repo(pullRequest=pr)), dict(node=dict(id='target', comments=page(comment('four'), total=2))),
               dict(repository=repo())]
        with patch.object(gh, 'graphql', side_effect=api), patch('datacollect.git_material.GitObjects', return_value=cache):
            row = dict(gh.candidate(project, number=4), attempt_id=2)
            raw, rights, proof = gh.collect(store, row)
            self.assertEqual(proof['sha'], sha)
            self.assertEqual(json.loads(raw)['replaced_paths'], ['icon.png'])
            self.assertEqual(proof['license_paths'], ['LICENSE', 'src/COPYING'])
            self.assertEqual(rights, b'Fixture license')
            self.assertEqual([i['number'] for i in json.loads(raw)['issues']], [9])
            text, note = build(row, raw)
            self.assertEqual(note['domain'], 'Database')
            self.assertEqual(json.loads(raw)['repository_readme']['sha'], parent)
            self.assertIn('-old = 1', text)
            self.assertIn('new = 2', text)
            self.assertEqual(text.count('Review three'), 1)
            self.assertIn('Review four', text)
            self.assertTrue(note['is_truncated'])
            calls = cache.fetches
            row = dict(gh.candidate(project, sha), attempt_id=3)
            raw, rights, proof = gh.collect(store, row)
            self.assertEqual(calls, cache.fetches)
            self.assertEqual(proof['file_count'], 5)
            text, note = build(row, raw)
            self.assertIn('new = 2', text)
            self.assertEqual(note['domain'], 'Compiler / Language Toolchain')
            self.assertIsNone(note['public_date'])
            self.assertIn('shallow', proof['first_date_basis'])
            cache.root = local / '.git'
            complete = dict(sha=sha)
            cache.read(complete, [], None)
            entries = {r['path']: r for r in complete['files']}
            self.assertEqual(entries['LICENSE']['first_commit'], parent)
            self.assertEqual(entries['src/a b.py']['first_commit'], sha)

    def test_identity_missing_pages_and_partial_graphql_are_not_accepted(self):
        with self.assertRaises(ValueError):
            gh.normalize(dict(gh.candidate('org/fixture', number=1), native_key='pull/2'))
        with self.assertRaisesRegex(ValueError, 'not verified'):
            gh.pull_material(dict(merged=False), {})
        with self.assertRaisesRegex(ValueError, 'Incomplete'):
            gh.pages(dict(files=page(dict(path='x'), total=2)), 'PullRequest', 'files', 'path', {})
        with patch.dict(os.environ, DATACOLLECT_GITHUB_TOKEN='fixture'), patch.object(gh, 'Opener') as opener:
            response = opener.return_value.open.return_value.__enter__.return_value
            response.headers = {}
            response.read.return_value = b'{"errors":[{"message":"incomplete"}],"data":{}}'
            with self.assertRaisesRegex(ValueError, 'partial'):
                gh.graphql('query{viewer{login}}')
            self.assertEqual(opener.return_value.open.call_args.args[0].get_method(), 'POST')

    def test_dev_root_avoids_retired_signature_index(self):
        with patch.dict(os.environ, {}, clear=True):
            self.assertEqual(runtime_work(), WORK / 'dev/native')
            os.environ['DATACOLLECT_WORK_ROOT'] = str(WORK / 'dev')
            with self.assertRaisesRegex(ValueError, 'historical'):
                runtime_work()
