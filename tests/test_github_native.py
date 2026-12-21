"""Offline Git objects and GitHub pagination fixtures. No calls to public repositories."""
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch
from urllib.error import HTTPError

from datacollect.assembly import build
from datacollect import github_native as gh
from datacollect.git_material import GitObjects
from datacollect.pipeline import manifest, process
from datacollect.store import runtime_work, WORK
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
        one = dict(number=1, mergedAt='2021-01-01', headRefOid='b'*40)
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
                    patch.object(gh, 'graphql', return_value=dict(repository=repo())):
                self.assertEqual(discover_github.main(args), 0)
                with patch.dict(os.environ, changed), patch('sys.stderr'), self.assertRaises(SystemExit):
                    discover_github.main(args)
                store.assert_called_once()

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
        store.query.return_value = [dict(native_key='pull/6')]
        git = Mock(root=self.work)
        git.prefetch.side_effect = ConnectionError('missing PR ref')

        def process_current(store, row, counter):
            gh._prefetch(store, row, git, 5, 'a'*40)

        with patch('datacollect.pipeline.process', side_effect=process_current):
            run(store, [1, 2], 'worker', None, once=True)
        store.claim_batch.assert_called_once()
        self.assertEqual(store.query.call_args.args[1], (8, 1, 2))
        git.prefetch.assert_called_once_with([5, 6], head='a'*40)
        self.assertTrue(row['_prefetch_failed'])
        store.finish.assert_not_called()

    def test_small_change_requires_all_head_sizes_and_preserves_audit_sample(self):
        def tiny(number):
            return dict(number=number, headRefOid='a'*40, mergedAt='2021-02-01', body='fix', additions=1,
                        deletions=1, changedFiles=1, files=page(dict(path=f'{number}.py', changeType='MODIFIED')),
                        commits=page(1), comments=page(), reviews=page(), reviewThreads=page(),
                        closingIssuesReferences=page())

        records = [tiny(i) for i in range(1, 7)]
        records[3]['files']['totalCount'] = 2
        records[4]['comments']['totalCount'] = 17
        records[5]['commits']['totalCount'] = 251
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
        paths = [f'head:{i}' for i in range(101)]
        with patch.object(gh, 'graphql', side_effect=[ConnectionError(), dict(repository=dict(f0=dict(byteSize=8)))]):
            self.assertEqual(gh._blob_sizes('org/fixture', paths), {paths[100]: 8})
        for error in (InterruptedError(), HTTPError('url', 429, 'limit', {}, None),
                      HTTPError('url', 503, 'wait', {'Retry-After': '120'}, None)):
            with patch.object(gh, 'graphql', side_effect=error) as query, self.assertRaises(type(error)):
                gh._blob_sizes('org/fixture', paths)
            query.assert_called_once()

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
        responses = [dict(repository=repo(pullRequests=page(one, two))), TimeoutError(),
                     dict(repository=repo(pullRequests=page(one, three, total=3))),
                     dict(repository=repo(pullRequests=page(one, three, dict(one, number=4))))]
        with patch.object(gh, 'graphql', side_effect=responses):
            self.assertEqual(discover_github.main(args), 0)
            self.assertEqual(discover_github.main(args + ['--refresh']), 1)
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

    def test_local_pr_caps_and_terminal_platform_truncation_are_not_retryable(self):
        for count, files, reason in [(251, 2, 'over_limit'), (1, 3001, 'over_limit'),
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
        api = [dict(repository=repo(pullRequest=pr)), dict(node=dict(comments=page(comment('four'), total=2))),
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
