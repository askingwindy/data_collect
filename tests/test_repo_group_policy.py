"""Complete repository collection gates on an isolated disposable MySQL database."""
import json
import os
import time
import unittest
from hashlib import sha256
from unittest.mock import Mock, patch

from datacollect import github_native as gh
from datacollect.repo_policy import grouped, merged_before
from datacollect.store import Store
from tests.assembly_fixtures import independent_commit
from test_pr_refill import pull, repository


class RepoPolicyTests(unittest.TestCase):
    def test_production_cannot_disable_groups(self):
        with patch.dict(os.environ, DATACOLLECT_MODE='prod', DATACOLLECT_GROUPED='0'):
            self.assertTrue(grouped())
        with patch.dict(os.environ, DATACOLLECT_MODE='dev', DATACOLLECT_GROUPED='0'):
            self.assertFalse(grouped())
        with patch.dict(os.environ, {}, clear=True), self.assertRaisesRegex(ValueError, 'required'):
            merged_before()
        with self.assertRaises(ValueError):
            merged_before('2026-01-01T00:00:00')

    def test_merge_cutoff_uses_merge_time_and_preserves_paging(self):
        with patch.object(gh, 'graphql', return_value={'repository': repository(
                pull(1, mergedAt='2026-01-02T00:00:00Z'),
                pull(2, mergedAt='2025-01-01T00:00:00Z'))}):
            page = gh.merged_pr_page('new/fixture', merged_before='2026-01-01T00:00:00Z')
        self.assertTrue(page['exhausted'])
        self.assertEqual([row['native_key'] for row in page['rows']], ['pull/2'])
        self.assertNotIn('_refill_rejection', page['rows'][0])

    def test_low_yield_does_not_auto_close_normal_repository(self):
        for status in ('needs_review', 'failed', 'passed', 'pending_dedup', 'pending_review'):
            with self.subTest(status=status), patch.dict(os.environ, DATACOLLECT_GROUPED='1'):
                store = object.__new__(Store)
                meta = dict(stars=10000, pr_inventory=dict(merged_before='2026-01-01T00:00:00Z'),
                            pr_schedule=dict(pages=5))
                rows = [dict(item_id=n, schedule_page=1+n//100, status='rejected',
                             last_error=None, winner_item_id=None, dedup_state=None,
                             content_status=None, batch_status=None) for n in range(500)]
                rows[-1]['status'] = status
                store.query = Mock(side_effect=[[dict(repo_meta=meta)], [], rows])
                store.execute = Mock()
                store._meta_set = Mock()
                store._refresh_source = Mock()
                store._apply_pr_cooldown = Mock()
                store._refresh_repo_priority([7])
                closures = [call for call in store._meta_set.call_args_list if call.args[1] == 'pr_inventory']
                self.assertEqual(closures, [])

    def test_cli_init_register_default_groups_without_pr_cutoff(self):
        from datacollect import __main__ as cli
        for command in ('init', 'register'):
            with self.subTest(command=command), patch.dict(os.environ, {}, clear=True):
                def database():
                    self.assertEqual(os.environ['DATACOLLECT_GROUPED'], '1')
                    self.assertNotIn('DATACOLLECT_MERGED_BEFORE', os.environ)
                    raise RuntimeError('database fixture')
                argv = ['datacollect', command] + (['--manifest', 'fixture.csv'] if command == 'register' else [])
                with patch('sys.argv', argv), patch.object(cli, 'Store', side_effect=database):
                    with self.assertRaisesRegex(RuntimeError, 'database fixture'):
                        cli.main()
                self.assertEqual(dict(os.environ), {})

    def test_cli_pr_run_requires_cutoff_before_opening_store(self):
        from datacollect import __main__ as cli
        with patch.dict(os.environ, {}, clear=True), patch('sys.argv', ['datacollect', 'run', '--line', 'pr']), \
                patch.object(cli, 'Store') as store:
            with self.assertRaisesRegex(ValueError, 'MERGED_BEFORE is required'):
                cli.main()
            store.assert_not_called()

    def test_status_and_stop_do_not_require_cutoff(self):
        from scripts import single_machine as sm
        from tempfile import TemporaryDirectory
        with TemporaryDirectory() as work, patch.dict(os.environ, {'DATACOLLECT_WORK_ROOT': work}, clear=True):
            with patch.object(sm, 'show_status', return_value={}) as status:
                sm.main(['--status'])
                status.assert_called_once()
            with patch.object(sm, 'stop_runner', return_value={}) as stop:
                sm.main(['--stop'])
                stop.assert_called_once()

    def test_all_new_page_continues_without_candidate_rows(self):
        with patch.object(gh, 'graphql', return_value={'repository': repository(
                pull(1, mergedAt='2026-01-02T00:00:00Z'), more=True, cursor='newer', total=20)}):
            page = gh.merged_pr_page('new/fixture', merged_before='2026-01-01T00:00:00Z')
        self.assertEqual(page['rows'], [])
        self.assertEqual(page['next_cursor'], 'newer')
        self.assertEqual(page['after_cutoff'], 1)
        self.assertFalse(page['exhausted'])

    def test_cli_defaults_restore_caller_environment_on_success_and_error(self):
        from datacollect import __main__ as cli
        from scripts import single_machine
        from tempfile import TemporaryDirectory
        with patch.dict(os.environ, {'DATACOLLECT_MERGED_BEFORE': '2026-01-01T00:00:00Z'}, clear=True):
            def collect(*args, **kwargs):
                self.assertEqual(os.environ['DATACOLLECT_GROUPED'], '1')
                self.assertIn('DATACOLLECT_MERGED_BEFORE', os.environ)
                return []
            store = Mock()
            store._refill_progress = False
            with patch('sys.argv', ['datacollect', 'run', '--line', 'pr']), \
                    patch.object(cli, 'Store', return_value=store), \
                    patch.object(cli, 'CounterTokens'), patch.object(cli, 'run', side_effect=collect):
                cli.main()
            self.assertEqual(dict(os.environ), {'DATACOLLECT_MERGED_BEFORE': '2026-01-01T00:00:00Z'})
            with TemporaryDirectory() as work:
                os.environ['DATACOLLECT_WORK_ROOT'] = work
                before = dict(os.environ)
                def status(path):
                    self.assertEqual(os.environ['DATACOLLECT_GROUPED'], '1')
                    raise RuntimeError('status fixture')
                with patch.object(single_machine, 'show_status', side_effect=status):
                    with self.assertRaisesRegex(RuntimeError, 'status fixture'):
                        single_machine.main(['--status'])
                self.assertEqual(dict(os.environ), before)
        with patch.dict(os.environ, DATACOLLECT_GROUPED='0', DATACOLLECT_MERGED_BEFORE='2025-01-01T00:00:00Z'):
            before = dict(os.environ)
            with patch('sys.argv', ['datacollect', 'run', '--line', 'pr']), \
                    patch.object(cli, 'Store', side_effect=RuntimeError('database fixture')):
                with self.assertRaisesRegex(RuntimeError, 'database fixture'):
                    cli.main()
            self.assertEqual(dict(os.environ), before)

    def test_standard_script_cli_defaults_and_diagnostics_are_scoped(self):
        from importlib import import_module
        for name in ('reference_delivery', 'machine_review', 'merge_signatures', 'verify_pairs', 'discover_github', 'mining_daemon'):
            module = import_module('scripts.' + name)
            for explicit in (None, '0'):
                with self.subTest(command=name, diagnostic=explicit), patch.dict(os.environ, {}, clear=True):
                    if explicit is not None:
                        os.environ['DATACOLLECT_GROUPED'] = explicit
                    before = dict(os.environ)
                    def parsed(*args, **kwargs):
                        self.assertEqual(os.environ['DATACOLLECT_GROUPED'], explicit or '1')
                        self.assertNotIn('DATACOLLECT_MERGED_BEFORE', os.environ)
                        raise RuntimeError('parsed fixture')
                    with patch.object(module.argparse.ArgumentParser, 'parse_args', side_effect=parsed):
                        with self.assertRaisesRegex(RuntimeError, 'parsed fixture'):
                            module.main()
                    self.assertEqual(dict(os.environ), before)
        from datacollect import __main__ as cli
        with patch.dict(os.environ, {}, clear=True):
            def database():
                self.assertEqual(os.environ['DATACOLLECT_GROUPED'], '1')
                raise RuntimeError('database fixture')
            with patch('sys.argv', ['datacollect', 'delivery-verify', '--batch', 'complete']), \
                    patch.object(cli, 'Store', side_effect=database):
                with self.assertRaisesRegex(RuntimeError, 'database fixture'):
                    cli.main()
            self.assertEqual(dict(os.environ), {})

    def test_single_machine_grouped_round_resumes_after_repo_review_with_one_budget(self):
        from scripts import single_machine as sm
        from threading import Event
        from tempfile import TemporaryDirectory
        for maximum, no_refill, scoped, interrupted in ((None, False, False, False), (1, False, False, False),
                (None, True, True, False), (None, False, True, True)):
            with self.subTest(maximum=maximum, no_refill=no_refill, scoped=scoped, interrupted=interrupted):
                argv = ['--once', '--line', 'both']
                if maximum is not None: argv += ['--max-batches', str(maximum)]
                if no_refill: argv += ['--no-pr-refill']
                if scoped: argv += ['--project', 'org/a']
                args = sm.build_parser().parse_args(argv)
                store = Mock(); store._refill_progress = False
                store.query.return_value = [dict(source_id=7, winner_item_id=1)]
                stop = Event(); events = []
                results = iter([[dict(item_id=1, status='passed')], [], [dict(item_id=2, status='passed')], []])
                def collect(*a, **kw):
                    events.append('collect')
                    if no_refill: self.assertFalse(kw['refill'])
                    return next(results)
                def review(*a, **kw):
                    events.append('review')
                    self.assertTrue(kw['finalize_only'])
                    if scoped: self.assertEqual(kw['items'], [1])
                    if interrupted: stop.set()
                    return dict(counts={})
                with TemporaryDirectory() as temporary, patch.dict(os.environ, DATACOLLECT_GROUPED='1'), \
                        patch.object(sm, 'Store', return_value=store), \
                        patch.object(sm, '_run_discovery', return_value=dict(rc=0)), \
                        patch.object(sm.pipeline, 'run', side_effect=collect) as run, \
                        patch.object(sm.dedup, 'merge_pending', return_value={}), \
                        patch.object(sm, '_drain_pairs', return_value={}), \
                        patch.object(sm.machine_review, 'run_batch', side_effect=review), \
                        patch.object(sm, '_db_summary', return_value={}):
                    result = sm.run_round(args, __import__('pathlib').Path(temporary), Mock(), stop)
                self.assertEqual(result['collect']['batches'], 1 if maximum == 1 or interrupted else 2)
                self.assertEqual(events.count('review'), 1 if maximum == 1 or interrupted else 2)
                if maximum != 1 and not interrupted:
                    self.assertEqual(events, ['collect', 'collect', 'review', 'collect', 'collect', 'review'])
                if scoped: self.assertEqual(store._collection_source_ids, {7})

    def test_single_machine_continues_after_cpu_progress_without_busy_polling(self):
        from scripts import single_machine as sm
        from pathlib import Path
        from threading import Event
        for maximum in (None, 2):
            with self.subTest(maximum=maximum), patch.dict(os.environ, DATACOLLECT_GROUPED='1'):
                args = sm.build_parser().parse_args(['--once', '--line', 'both'] +
                                                     (['--max-batches', str(maximum)] if maximum else []))
                store = Mock()
                store._refill_progress = False
                collected = iter([[dict(item_id=1, status='passed')], [],
                                  [dict(item_id=2, status='passed')], [],
                                  [dict(item_id=3, status='passed')], [], []])
                reviews = iter([dict(counts={'selected': 1}), dict(counts={'selected': 1}),
                                dict(counts={'selected': 1}), dict(counts={'blocked': 1})])
                with patch.object(sm, 'Store', return_value=store), \
                        patch.object(sm, '_run_discovery', return_value=dict(rc=0)), \
                        patch.object(sm.pipeline, 'run', side_effect=lambda *a, **kw: next(collected)) as collect, \
                        patch.object(sm.dedup, 'merge_pending', return_value={}), \
                        patch.object(sm, '_drain_pairs', return_value={}), \
                        patch.object(sm.machine_review, 'run_batch', side_effect=lambda *a, **kw: next(reviews)) as review, \
                        patch.object(sm, '_db_summary', return_value={}):
                    result = sm.run_round(args, Path('/tmp/unused'), Mock(), Event())
                self.assertEqual(result['collect']['batches'], maximum or 3)
                self.assertEqual(collect.call_count, 3 if maximum else 7)
                self.assertEqual(review.call_count, 2 if maximum else 4)

    def test_single_machine_refill_only_round_uses_shared_batch_budget(self):
        from scripts import single_machine as sm
        from pathlib import Path
        from threading import Event
        args = sm.build_parser().parse_args(['--once', '--line', 'both', '--max-batches', '1'])
        store = Mock(); store._refill_progress = True
        with patch.dict(os.environ, DATACOLLECT_GROUPED='1'), \
                patch.object(sm, 'Store', return_value=store), \
                patch.object(sm.pipeline, 'run', return_value=[]) as run, \
                patch.object(sm.dedup, 'merge_pending', return_value={}), \
                patch.object(sm, '_drain_pairs', return_value={}), \
                patch.object(sm.machine_review, 'run_batch', return_value=dict(counts={})), \
                patch.object(sm, '_db_summary', return_value={}):
            result = sm.run_round(args, Path('/tmp/unused'), Mock(), Event())
        self.assertEqual(result['collect']['batches'], 1)
        self.assertEqual(result['collect']['items'], 0)
        run.assert_called_once()

    def test_project_manifest_is_output_and_old_rows_never_expand_scope(self):
        from scripts import single_machine as sm
        from pathlib import Path
        from tempfile import TemporaryDirectory
        from threading import Event
        for existing in (False, True):
            with self.subTest(existing=existing), TemporaryDirectory() as temporary:
                output = Path(temporary) / 'out.csv'
                state = Path(temporary) / 'state.json'
                if existing:
                    output.write_text('old output should never be read as input')
                args = sm.build_parser().parse_args(['--once', '--line', 'both', '--project', 'org/current',
                                                     '--manifest', str(output), '--state', str(state)])
                store = Mock(); store._refill_progress = False
                store.query.return_value = [dict(source_id=7, winner_item_id=1)]
                with patch.dict(os.environ, DATACOLLECT_GROUPED='1'), \
                        patch.object(sm, 'Store', return_value=store), \
                        patch.object(sm, '_run_discovery', return_value=dict(rc=0)), \
                        patch.object(sm.pipeline, 'run', return_value=[]), \
                        patch.object(sm.pipeline, 'manifest', side_effect=AssertionError('output read')), \
                        patch.object(sm.dedup, 'merge_pending', return_value={}), \
                        patch.object(sm, '_drain_pairs', return_value={}), \
                        patch.object(sm.machine_review, 'run_batch', return_value=dict(counts={})), \
                        patch.object(sm, '_db_summary', return_value={}):
                    sm.run_round(args, Path(temporary), Mock(), Event())
                self.assertEqual(args._collection_projects, ['org/current'])
                self.assertEqual(store._collection_source_ids, {7})
                state.write_text(json.dumps(dict(progress={'org/current': dict(project='org/renamed'),
                                                         'org/old': dict(project='org/old')})))
                with patch.dict(os.environ, DATACOLLECT_GROUPED='1'), \
                        patch.object(sm.discover_github, 'main', return_value=0):
                    result = sm._discover_one(args, Path(temporary))
                self.assertEqual(result['projects'], ['org/renamed'])

    def test_grouped_scoped_discovery_only_registers_repo_inventory(self):
        from scripts import single_machine as sm
        from tempfile import TemporaryDirectory
        from pathlib import Path
        args = sm.build_parser().parse_args(['--once', '--project', 'org/a', '--line', 'both', '--prioritize'])
        with TemporaryDirectory() as temporary, patch.dict(os.environ, DATACOLLECT_GROUPED='1'), \
                patch.object(sm.discover_github, 'main', return_value=0) as main:
            sm._discover_one(args, Path(temporary))
        argv = main.call_args.args[0]
        self.assertEqual(argv[argv.index('--line') + 1], 'repo')
        self.assertNotIn('--prioritize', argv)

    def test_discovery_missing_optional_facts_keeps_registration(self):
        from scripts import discover_github
        row = gh.candidate('org/engine', sha='a'*40)
        row['_repo_inventory'] = dict(repository=dict(id='R_missing'))
        store = Mock()
        with patch.dict(os.environ, DATACOLLECT_MODE='prod', DATACOLLECT_GROUPED='0'), \
                patch.object(discover_github, 'register_rows', return_value=([9], {})):
            self.assertEqual(discover_github.register_page(store, [row], []), [row])
        store.query.assert_not_called()
        store.set_repo_facts_batch.assert_not_called()

    def test_single_machine_exports_only_complete_groups(self):
        from scripts import single_machine as sm
        from pathlib import Path
        args = sm.build_parser().parse_args(['--once', '--batch', 'grouped'])
        store = Mock()
        store.query.side_effect = [[], [dict(item_id=1), dict(item_id=2)], [dict(source_id=7), dict(source_id=8)]]
        store.repo_group_state.side_effect = [dict(ready=False, item_ids=[1]), dict(ready=True, item_ids=[2,3,4])]
        with patch.dict(os.environ, DATACOLLECT_GROUPED='1'), \
                patch.object(sm.delivery, 'export_delivery', return_value={}) as export, \
                patch.object(sm.delivery, 'verify_delivery', return_value={}):
            sm._export_and_verify(store, args, Mock(), Path('/tmp/unused'))
        self.assertEqual(export.call_args.args[2], [2,3,4])

    def test_formal_discovery_requests_and_saves_real_facts(self):
        from scripts import discover_github
        repo = dict(stargazerCount=1234, diskUsage=4567, mergedInventory=dict(totalCount=89))
        row = gh.candidate('org/engine', sha='a'*40)
        row['_repo_inventory'] = dict(repository=repo)
        store = Mock()
        with patch.dict(os.environ, DATACOLLECT_GROUPED='1'), \
                patch.object(discover_github, 'register_rows', return_value=([9], {})) as register, \
                patch.object(gh, 'graphql', return_value=dict(repository=repo)) as request:
            discover_github.register_page(store, [row], [])
            gh.repository_page(['org/engine'])
        query = request.call_args.args[0]
        self.assertIn('stargazerCount', query)
        self.assertIn('mergedInventory:pullRequests', query)
        self.assertEqual(register.call_args.args[1],
                         [dict(row, _mining_facts=dict(stars=1234, disk_kb=4567, merged_prs=89))])
        store.set_repo_facts_batch.assert_not_called()
        self.assertNotIn('_mining_facts', row)


@unittest.skipUnless(os.getenv('DATACOLLECT_ENGINE_TESTS') == '1', 'isolated MySQL required')
class GroupCollectionTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if os.getenv('DATACOLLECT_DB_NAME') != 'datacollect_engine_test':
            raise RuntimeError('isolated engine database required')
        cls.admin = Store()
        cls.database = f'datacollect_group_policy_{os.getpid()}_{time.time_ns()%1000000}'
        cls.admin.execute(f'CREATE DATABASE `{cls.database}` CHARACTER SET utf8mb4')
        cls.env = patch.dict(os.environ, DATACOLLECT_DB_NAME=cls.database, DATACOLLECT_GROUPED='1',
                             DATACOLLECT_COLLECT_KIND='both', DATACOLLECT_MERGED_BEFORE='2026-01-01T00:00:00Z')
        cls.env.start()
        cls.db = Store()
        cls.db.init()

    @classmethod
    def tearDownClass(cls):
        cls.db.close(); cls.env.stop()
        cls.admin.execute(f'DROP DATABASE `{cls.database}`'); cls.admin.close()

    def setUp(self):
        for table in ('data_candidate', 'data_text', 'data_source_registry', 'output_delivery_batch'):
            self.db.execute('DELETE FROM ' + table)

    def register(self, project='org/engine'):
        repo, pr = self.db.register_group([gh.candidate(project, sha=independent_commit(project)), gh.candidate(project, number=1)])
        source = self.db.query('SELECT source_id FROM data_candidate WHERE item_id=%s', (repo,))[0]['source_id']
        return repo, pr, source

    def select(self, item):
        row = self.db.query('SELECT source_id,kind FROM data_candidate WHERE item_id=%s', (item,))[0]
        text = self.db.execute("INSERT INTO data_text(text_sha256,winner_item_id,source_id,kind,primary_language,domain,text_bytes,line_breaks,token_count,text_location,dedup_state,content_status) VALUES(%s,%s,%s,%s,'Python','Software',100,1,32000,'objects/test','checked','selected')", (sha256(str(item).encode()).digest(), item, row['source_id'], row['kind']))
        self.db.execute("UPDATE data_candidate SET status='selected',text_id=%s WHERE item_id=%s", (text, item))
        self.db._refresh_source(row['source_id'])

    def test_repo_first_then_pages_to_tail_and_group_ready(self):
        repo, pr, source = self.register()
        self.assertIsNone(self.db.claim_refill_source(source, 'w'))
        with patch.dict(os.environ, DATACOLLECT_COLLECT_KIND='pr'):
            self.assertEqual(self.db.claim_batch([pr], 'w'), [])
        claimed = self.db.claim_batch(None, 'w')
        self.assertEqual([r['item_id'] for r in claimed], [repo])
        self.select(repo)
        self.select(pr)
        state = self.db.claim_refill_source(source, 'w')
        self.assertEqual(state['merged_before'], '2026-01-01T00:00:00Z')
        self.db.commit_refill_page(source, 'w', None, [gh.candidate('org/engine', number=1)], None, True, total=1)
        self.db.release_refill_source(source, 'w')
        result = self.db.repo_group_state(source)
        self.assertTrue(result['ready'], result)
        self.assertEqual(result['item_ids'], [repo, pr])
        self.db.conn.begin()
        try:
            self.assertTrue(self.db.repo_group_state(source, lock=True)['ready'])
        finally:
            self.db.conn.rollback()
        extra = self.db.register(gh.candidate('org/engine', number=2))
        self.assertTrue(self.db.repo_group_state(source)['ready'])
        self.db.execute("UPDATE data_candidate SET status='working' WHERE item_id=%s", (extra,))
        self.assertFalse(self.db.repo_group_state(source)['ready'])
        self.db.execute("UPDATE data_candidate SET status='failed' WHERE item_id=%s", (extra,))
        self.assertTrue(self.db.repo_group_state(source)['ready'])

    def test_closed_group_excludes_old_selected_and_keeps_fault_evidence(self):
        repo, pr, source = self.register()
        self.select(repo)
        self.select(pr)
        cutoff = '2026-01-01T00:00:00Z'
        self.db.execute("UPDATE data_candidate SET boundary_note=%s WHERE item_id=%s",
                        (json.dumps(dict(inventory_merged_before=cutoff)), pr))
        old = self.db.register(gh.candidate('org/engine', number=2))
        self.select(old)
        failed = self.db.register(gh.candidate('org/engine', number=3))
        self.db.execute("UPDATE data_candidate SET status='failed',reason_code='network' WHERE item_id=%s", (failed,))
        self.db._meta_set(source, 'pr_inventory', dict(merged_before=cutoff, exhausted=False,
                          closed_reason='low_yield', coverage_complete=False))
        state = self.db.repo_group_state(source)
        self.assertTrue(state['ready'], state)
        self.assertEqual(state['item_ids'], [repo, pr])
        self.assertIn(old, state['uncovered_ids'])
        self.assertIn(failed, state['failed_ids'])
        self.assertNotIn(failed, state['pending_ids'])
        self.assertEqual(self.db.items([failed])[0]['reason_code'], 'network')

    def test_exhausted_inventory_waits_for_current_cutoff_queued_candidates(self):
        repo, pr, source = self.register()
        self.select(repo)
        self.select(pr)
        cutoff = '2026-01-01T00:00:00Z'
        pending = self.db.register(gh.candidate('org/engine', number=2))
        self.db.execute("UPDATE data_candidate SET boundary_note=%s WHERE item_id IN %s",
                        (json.dumps(dict(inventory_merged_before=cutoff)), (pr, pending)))
        self.db._meta_set(source, 'pr_inventory', dict(merged_before=cutoff, exhausted=True))
        state = self.db.repo_group_state(source)
        self.assertFalse(state['ready'])
        self.assertEqual(state['reason'], 'processing_candidates')
        self.assertEqual(state['processing_ids'], [pending])
        self.db.execute("UPDATE data_candidate SET status='needs_review' WHERE item_id=%s", (pending,))
        self.assertTrue(self.db.repo_group_state(source)['ready'])

    def test_nonterminal_page_reopens_after_finalization_and_manual_quality(self):
        from datacollect import selection
        for manual in (False, True):
            with self.subTest(manual=manual):
                project = 'org/manual' if manual else 'org/finalize'
                repo, pr, source = self.register(project)
                self.select(repo)
                self.select(pr)
                state = self.db.claim_refill_source(source, 'w')
                self.assertIsNotNone(state)
                self.db.commit_refill_page(source, 'w', None, [gh.candidate(project, number=1)], 'next', False, total=50)
                self.db.release_refill_source(source, 'w')
                text_id = self.db.items([pr])[0]['text_id']
                self.db.execute("UPDATE data_candidate SET status=%s WHERE item_id=%s",
                                ('needs_review' if manual else 'passed', pr))
                self.db.execute("UPDATE data_text SET content_status=%s,proof_location='proof/fixture' WHERE text_id=%s",
                                ('held' if manual else 'pending_dedup', text_id))
                self.db._refresh_source(source, refresh_priority=False)
                # Under low-watermark prefetch, pending_dedup no longer blocks refill.
                self.assertIsNotNone(self.db.query('SELECT pr_refill_at FROM data_source_registry WHERE source_id=%s',
                                                   (source,))[0]['pr_refill_at'])
                with patch.object(selection, 'checked_source', return_value=Mock(text='fixture')), \
                        patch.object(selection, 'sample', return_value={}), patch.object(selection, 'validate_sample'):
                    if manual:
                        outcome = selection.record_quality(self.db, pr, 'passed', 'reviewer', 'fixture')
                        self.assertEqual(outcome['selected_item_id'], pr)
                    else:
                        self.assertEqual(selection.finalize_text(self.db, text_id)['status'], 'selected')
                self.assertIsNotNone(self.db.query('SELECT pr_refill_at FROM data_source_registry WHERE source_id=%s',
                                                  (source,))[0]['pr_refill_at'])
                following = self.db.claim_refill_source(source, 'w', direction='DESC')
                self.assertIsNotNone(following)
                self.assertEqual(following['cursor'], 'next')
                self.db.release_refill_source(source, 'w')

    def test_saved_cutoff_cannot_change_on_resume(self):
        repo, pr, source = self.register()
        self.select(repo)
        state = self.db.claim_refill_source(source, 'w')
        self.assertIsNotNone(state)
        self.db.release_refill_source(source, 'w')
        with patch.dict(os.environ, DATACOLLECT_MERGED_BEFORE='2026-02-01T00:00:00Z'):
            with self.assertRaisesRegex(ValueError, 'saved repository cutoff'):
                self.db.claim_refill_source(source, 'w')

    def test_zero_yield_pages_do_not_auto_close_but_manual_close_works(self):
        repo, pr, source = self.register()
        self.select(repo)
        self.db.execute("UPDATE data_candidate SET status='rejected' WHERE item_id=%s", (pr,))
        self.db._refresh_source(source)
        cursor = None
        with patch.dict(os.environ, DATACOLLECT_PR_PAGE_SIZE='1'):
            for number in range(1, 6):
                state = self.db.claim_refill_source(source, 'w', direction='DESC')
                self.assertIsNotNone(state, number)
                self.assertEqual(state.get('cursor'), cursor)
                row = gh.candidate('org/engine', number=number)
                row['_refill_rejection'] = dict(reason_code='trivial_pr_change', reason='fixture valid negative')
                following = str(number)
                self.db.commit_refill_page(source, 'w', cursor, [row], following, False, total=12, direction='DESC')
                self.db.release_refill_source(source, 'w')
                self.db._refresh_source(source)
                cursor = following
        meta = json.loads(self.db.query('SELECT repo_meta FROM data_source_registry WHERE source_id=%s', (source,))[0]['repo_meta'])
        self.assertFalse(meta['pr_inventory']['exhausted'])
        self.assertNotIn('closed_reason', meta['pr_inventory'])
        self.assertEqual(meta['pr_schedule']['state'], 'later')
        self.assertEqual(meta['pr_schedule']['retry_at'], 0)
        # Still claimable until exhausted or explicitly closed by operator.
        next_state = self.db.claim_refill_source(source, 'w', direction='DESC')
        self.assertIsNotNone(next_state)
        self.db.release_refill_source(source, 'w')
        # Explicit manual close seals inventory discovery cleanly.
        self.db.close_repo_inventory(source, reason='manual_blackhole')
        meta = json.loads(self.db.query('SELECT repo_meta FROM data_source_registry WHERE source_id=%s', (source,))[0]['repo_meta'])
        self.assertEqual(meta['pr_inventory']['closed_reason'], 'manual_blackhole')
        self.assertIsNone(self.db.claim_refill_source(source, 'w'))
        self.assertEqual(self.db.repo_group_state(source)['reason'], 'no_qualified_pr')

    def test_explicit_source_scope_blocks_other_repo_and_refill(self):
        repo, pr, source = self.register('org/inside')
        outside_repo, outside_pr, outside = self.register('org/outside')
        self.select(outside_repo)
        self.select(outside_pr)
        self.db._collection_source_ids = {source}
        try:
            self.assertEqual(self.db.claim_batch([outside_repo, outside_pr], 'w'), [])
            self.assertIsNone(self.db.claim_refill_source(outside, 'w'))
            self.assertEqual([row['item_id'] for row in self.db.claim_batch(None, 'w')], [repo])
        finally:
            del self.db._collection_source_ids

    def test_identity_hints_initialize_existing_five_table_ledger(self):
        repo, pr, source = self.register()
        identity = dict(commit_sha='a'*40, tree_sha='b'*40, root_commit_sha='c'*40)
        self.db.set_source_identity(source, source_identity=identity)
        self.db.execute('ALTER TABLE data_source_registry DROP INDEX origin_commit, DROP INDEX origin_tree_root, '
                        'DROP COLUMN origin_commit_sha, DROP COLUMN origin_tree_sha, DROP COLUMN origin_root_sha')
        statements = self.db._queue_ddl()
        self.assertEqual(len(statements), 1)
        self.db.init()
        row = self.db.query('SELECT origin_commit_sha,origin_tree_sha,origin_root_sha FROM data_source_registry WHERE source_id=%s', (source,))[0]
        self.assertEqual(row, dict(origin_commit_sha='a'*40, origin_tree_sha='b'*40, origin_root_sha='c'*40))
        self.assertEqual([row['item_id'] for row in self.db.items([repo, pr])], [repo, pr])
        self.assertEqual(self.db._queue_ddl(), [])

    def test_origin_lookup_indexes_and_no_election_per_pr_refresh(self):
        repo, pr, source = self.register()
        self.select(repo)
        identity = dict(commit_sha='a'*40, tree_sha='b'*40, root_commit_sha='c'*40)
        self.db.set_source_identity(source, source_identity=identity)
        for name, columns, args in (
                ('origin_commit', 'origin_commit_sha=%s', ('a'*40,)),
                ('origin_tree_root', 'origin_tree_sha=%s AND origin_root_sha=%s', ('b'*40, 'c'*40))):
            plan = self.db.query('EXPLAIN SELECT source_id FROM data_source_registry FORCE INDEX ('+name+
                                  ") WHERE channel='GitHub' AND " + columns, args)[0]
            self.assertEqual(plan['key'], name)
            self.assertIn(plan['type'], ('ref', 'const'))
        with patch.object(self.db, 'elect_source_origin', wraps=self.db.elect_source_origin) as election:
            for _ in range(10):
                self.db._refresh_source(source, refresh_priority=False)
            self.db.set_repo_volume(source, 123)
            self.db.set_source_identity(source, source_identity=identity)
            election.assert_not_called()
        self.assertEqual(self.db._queue_ddl(), [])

    def test_origin_shared_root_does_not_merge_highest_star_clone_wins(self):
        r1, p1, s1 = self.register('org/a')
        r2, p2, s2 = self.register('org/b')
        self.select(r1); self.select(r2)
        self.db.set_repo_facts(s1, stars=100); self.db.set_repo_facts(s2, stars=200)
        first = dict(commit_sha='a'*40, tree_sha='b'*40, root_commit_sha='c'*40)
        second = dict(commit_sha='d'*40, tree_sha='e'*40, root_commit_sha='c'*40)
        self.db.set_source_identity(s1, source_identity=first)
        self.db.set_source_identity(s2, source_identity=second)
        self.assertEqual(self.db.elect_source_origin(s1), s1)
        self.db.set_source_identity(s2, source_identity=first)
        self.assertEqual(self.db.elect_source_origin(s1), s2)
        self.assertEqual(self.db.claim_batch([p1], 'w'), [])
        self.assertEqual(self.db.repo_group_state(s1)['reason'], 'same_origin_superseded')
        self.db.execute('UPDATE data_text SET batch_id=123 WHERE winner_item_id=%s', (r2,))
        self.db.set_repo_facts(s1, stars=10000)
        self.assertEqual(self.db.elect_source_origin(s1), s2)
        self.assertIsNone(json.loads(self.db.query('SELECT repo_meta FROM data_source_registry WHERE source_id=%s', (s2,))[0]['repo_meta'])['source_identity']['superseded_by'])
        from concurrent.futures import ThreadPoolExecutor
        def elect(source):
            db = Store()
            try:
                return [db.elect_source_origin(source) for _ in range(5)]
            finally:
                db.close()
        with ThreadPoolExecutor(max_workers=2) as pool:
            self.assertEqual(list(pool.map(elect, (s1, s2))), [[s2]*5, [s2]*5])
        state = self.db.query('SELECT queue_state,pr_queue_at,repo_queue_at,pr_refill_at FROM data_source_registry WHERE source_id=%s', (s1,))[0]
        self.assertEqual(state, dict(queue_state='idle', pr_queue_at=None, repo_queue_at=None, pr_refill_at=None))
        self.db.execute("UPDATE data_candidate SET status='rejected' WHERE item_id=%s", (p2,))
        self.db._refresh_source(s2, refresh_priority=False)
        other, _, third = self.register('org/independent')
        self.assertEqual([row['item_id'] for row in self.db.claim_batch(None, 'w')], [other])
