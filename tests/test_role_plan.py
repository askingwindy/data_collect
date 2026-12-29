"""Role plans and start checks use fake configuration and mocked services only."""
from contextlib import redirect_stdout
import io
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from datacollect.store import TABLES
from scripts import role, role_plan


class RolePlanTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.dict(os.environ, {}, clear=True))

    def test_unconfigured_preview_does_not_connect_or_load_credentials(self):
        with patch.object(role_plan, 'Store') as store, patch.object(role_plan.github_auth, 'has_credentials') as auth:
            for role in ('hub', 'collector'):
                plan = role_plan.build_plan(role)
                self.assertEqual(plan.env['DATACOLLECT_MODE'], 'prod')
                self.assertEqual(plan.env['DATACOLLECT_OBJECT_STORAGE'], 'oss')
                self.assertIn('<QWEN_TOKENIZER>', str(plan.jobs))
                self.assertIn('<DATACOLLECT_WORK_ROOT>', str(plan.env))
            store.assert_not_called()
            auth.assert_not_called()
        self.assertEqual(dict(os.environ), {})

    def test_default_collector_has_two_independent_lines_and_shared_scanner(self):
        os.environ.update(DATACOLLECT_WORK_ROOT='/opt/datacollect', QWEN_TOKENIZER='/models/qwen.json',
                          DATACOLLECT_NODE_ID='collector-a', DATACOLLECT_SHARD_ID='7',
                          DATACOLLECT_GITHUB_TOKEN='secret-never-print')
        plan = role_plan.build_plan('collector')
        self.assertEqual([name for name, _ in plan.jobs], ['scancode', 'repo-0', 'pr-1'])
        self.assertEqual(plan.env['DATACOLLECT_SCANCODE_SOCKET'], '/opt/datacollect/scancode.sock')
        self.assertEqual(plan.env['DATACOLLECT_HTTP_PACE_DIR'], '/opt/datacollect/pace')
        self.assertNotIn('secret-never-print', repr(plan))
        self.assertNotIn('DATACOLLECT_PR_BATCH', plan.env)
        self.assertEqual(plan.env['DATACOLLECT_PRE_SCREEN'], '1')
        self.assertEqual(plan.env['DATACOLLECT_GRAPHQL_MAX_INFLIGHT'], '1')
        self.assertEqual(plan.env['DATACOLLECT_PR_OVERLAP'], '0')
        self.assertEqual(plan.env['DATACOLLECT_PR_BIDIRECTIONAL'], '1')
        self.assertEqual(plan.env['DATACOLLECT_PR_PREFETCH_THRESHOLD'], '300')
        self.assertEqual(plan.env['DATACOLLECT_REPO_BODY_MAX_BYTES'], '1073741824')
        self.assertEqual(plan.env['DATACOLLECT_LOCAL_GIT_PRESCREEN'], '0')
        self.assertEqual(plan.env['TOKENIZERS_PARALLELISM'], 'false')
        for _, command in plan.jobs[1:]:
            self.assertEqual(command[command.index('--shard-id') + 1], '7')
            self.assertEqual(command[command.index('--tokenizer') + 1], '/models/qwen.json')
            self.assertNotIn('--init', command)
            self.assertNotIn('--no-pr-refill', command)
        self.assertEqual([cmd[cmd.index('--worker-index') + 1] for _, cmd in plan.jobs[1:]], ['0', '1'])

    def test_collector_process_counts_and_tuning(self):
        os.environ.update(DATACOLLECT_REPO_PROCESSES='0', DATACOLLECT_PR_PROCESSES='3',
                          DATACOLLECT_SCANCODE_WORKERS='2', DATACOLLECT_PR_BATCH='20',
                          DATACOLLECT_PR_OVERLAP='1', DATACOLLECT_GRAPHQL_MAX_INFLIGHT='2',
                          TOKENIZERS_PARALLELISM='true', DATACOLLECT_REPO_TRANSPORT='selective',
                          DATACOLLECT_PRE_SCREEN='0')
        plan = role_plan.build_plan('collector')
        self.assertEqual([name for name, _ in plan.jobs], ['scancode', 'pr-0', 'pr-1', 'pr-2'])
        self.assertEqual(plan.jobs[0][1][-1], '2')
        self.assertEqual(plan.env['DATACOLLECT_PR_BATCH'], '20')
        self.assertEqual(plan.env['DATACOLLECT_PR_OVERLAP'], '1')
        self.assertEqual(plan.env['DATACOLLECT_GRAPHQL_MAX_INFLIGHT'], '2')
        self.assertEqual(plan.env['TOKENIZERS_PARALLELISM'], 'true')
        self.assertEqual(plan.env['DATACOLLECT_REPO_TRANSPORT'], 'selective')
        self.assertEqual(plan.env['DATACOLLECT_PRE_SCREEN'], '1')

    def test_node_tuning_is_public_and_preserved(self):
        values = dict(DATACOLLECT_REPO_PROCESSES='2', DATACOLLECT_PR_PROCESSES='4',
                      DATACOLLECT_SCANCODE_WORKERS='2', DATACOLLECT_PR_OVERLAP='1',
                      DATACOLLECT_GRAPHQL_MAX_INFLIGHT='4', DATACOLLECT_PR_BIDIRECTIONAL='0',
                      DATACOLLECT_PR_PREFETCH_THRESHOLD='2000', DATACOLLECT_LOCAL_GIT_PRESCREEN='1',
                      DATACOLLECT_REPO_BODY_MAX_BYTES='67108864')
        os.environ.update(values)
        plan = role_plan.build_plan('collector')
        self.assertEqual([name for name, _ in plan.jobs],
                         ['scancode', 'repo-0', 'repo-1', 'pr-2', 'pr-3', 'pr-4', 'pr-5'])
        for key, value in values.items():
            self.assertIn(key, role_plan.PUBLIC_ENV_KEYS)
            self.assertEqual(plan.env[key], value)

    def test_invalid_counts_flags_and_batch_rejected(self):
        cases = [dict(DATACOLLECT_REPO_PROCESSES='0', DATACOLLECT_PR_PROCESSES='0'),
                 dict(DATACOLLECT_PR_PROCESSES='-1'), dict(DATACOLLECT_SCANCODE_WORKERS='0'),
                 dict(DATACOLLECT_SHARD_ID='65536'), dict(DATACOLLECT_PR_BATCH='21'),
                 dict(DATACOLLECT_PR_BIDIRECTIONAL='2'), dict(DATACOLLECT_PR_PREFETCH_THRESHOLD='2001'),
                 dict(DATACOLLECT_LOCAL_GIT_PRESCREEN='no'), dict(DATACOLLECT_REPO_BODY_MAX_BYTES='-1'),
                 dict(DATACOLLECT_PR_SLIM='0', DATACOLLECT_PR_BATCH='11'),
                 dict(DATACOLLECT_GIT_BATCH='yes'), dict(DATACOLLECT_GRAPHQL_INTERVAL='nan'),
                 dict(DATACOLLECT_GRAPHQL_INTERVAL='61')]
        for values in cases:
            with self.subTest(values=values), patch.dict(os.environ, values, clear=True):
                with self.assertRaises(ValueError):
                    role_plan.build_plan('collector')

    def test_zero_throttle_controls_keep_existing_semantics(self):
        os.environ.update(DATACOLLECT_GRAPHQL_MAX_INFLIGHT='0', DATACOLLECT_GRAPHQL_CPU_BUDGET_S='0',
                          DATACOLLECT_GRAPHQL_INTERVAL='0')
        plan = role_plan.build_plan('collector')
        self.assertEqual(plan.env['DATACOLLECT_GRAPHQL_MAX_INFLIGHT'], '0')
        self.assertEqual(plan.env['DATACOLLECT_GRAPHQL_CPU_BUDGET_S'], '0.0')
        self.assertEqual(plan.env['DATACOLLECT_GRAPHQL_INTERVAL'], '0.0')

    def test_worker_names_must_fit_existing_database_column(self):
        with patch.dict(os.environ, DATACOLLECT_NODE_ID='n' * 125):
            for role in ('hub', 'collector'):
                with self.subTest(role=role), self.assertRaises(role_plan.PlanError):
                    role_plan.build_plan(role)

    def test_hub_fixed_single_writer_ignores_legacy_mining(self):
        plan = role_plan.build_plan('hub')
        self.assertEqual([name for name, _ in plan.jobs], ['merge', 'pairs', 'finalize'])
        self.assertEqual(plan.jobs[0][1][-4:], ['--workers', '1', '--interval', '2'])
        final = plan.jobs[2][1]
        for option in ('--finalize-only', '--apply', '--continuous'):
            self.assertIn(option, final)
        self.assertEqual(final[final.index('--shards') + 1], '1')
        self.assertEqual(final[final.index('--shard') + 1], '0')
        self.assertNotIn('delivery', repr(plan.jobs))
        for mining in ('1', 'invalid-legacy-value'):
            with self.subTest(mining=mining), patch.dict(os.environ, DATACOLLECT_MINING=mining,
                                                        DATACOLLECT_SHARD_IDS='invalid-legacy-shards'):
                self.assertEqual(role_plan.build_plan('hub').jobs, plan.jobs)

    def test_configured_hub_parallelism_keeps_one_merge_writer_and_disjoint_finalizers(self):
        os.environ.update(DATACOLLECT_MERGE_WORKERS='3', DATACOLLECT_PAIRS_PROCESSES='2',
                          DATACOLLECT_FINALIZE_SHARDS='3')
        plan = role_plan.build_plan('hub')
        self.assertEqual([name for name, _ in plan.jobs],
                         ['merge', 'pairs-0', 'pairs-1', 'finalize-0', 'finalize-1', 'finalize-2'])
        self.assertEqual(plan.jobs[0][1][-4:], ['--workers', '3', '--interval', '2'])
        finals = [cmd for name, cmd in plan.jobs if name.startswith('finalize-')]
        self.assertEqual([cmd[cmd.index('--shard') + 1] for cmd in finals], ['0', '1', '2'])
        self.assertTrue(all(cmd[cmd.index('--shards') + 1] == '3' for cmd in finals))
        for name in ('DATACOLLECT_MERGE_WORKERS', 'DATACOLLECT_PAIRS_PROCESSES', 'DATACOLLECT_FINALIZE_SHARDS'):
            self.assertIn(name, role_plan.PUBLIC_ENV_KEYS)
            with patch.dict(os.environ, {name: '257'}), self.assertRaises(role_plan.PlanError):
                role_plan.build_plan('hub')

    def test_collector_plan_pins_cutoff_and_explicit_scanner_path(self):
        os.environ.update(DATACOLLECT_MERGED_BEFORE='2025-07-01T00:00:00Z',
                          DATACOLLECT_SCANCODE_BIN='/opt/scanner/bin/scancode')
        plan = role_plan.build_plan('collector')
        for name in ('DATACOLLECT_MERGED_BEFORE', 'DATACOLLECT_SCANCODE_BIN'):
            self.assertEqual(plan.env[name], os.environ[name])
            self.assertIn(name, role_plan.PUBLIC_ENV_KEYS)

    def test_local_storage_moves_global_body_consumers_to_collector(self):
        os.environ.update(DATACOLLECT_OBJECT_STORAGE='local', DATACOLLECT_NODE_ID='collector-a',
                          DATACOLLECT_SHARD_ID='7', QWEN_TOKENIZER='/models/qwen.json')
        hub = role_plan.build_plan('hub')
        collector = role_plan.build_plan('collector')
        self.assertEqual([name for name, _ in hub.jobs], ['merge'])
        self.assertEqual([name for name, _ in collector.jobs],
                         ['scancode', 'repo-0', 'pr-1', 'pairs', 'finalize'])
        self.assertNotIn('--tokenizer', repr(hub.jobs))
        self.assertEqual(collector.env['DATACOLLECT_SHARD_ID'], '7')
        self.assertEqual(hub.env['DATACOLLECT_OBJECT_STORAGE'], 'local')
        self.assertEqual(collector.env['DATACOLLECT_OBJECT_STORAGE'], 'local')
        with patch.dict(os.environ, DATACOLLECT_OBJECT_STORAGE='oss'):
            original_review = role_plan.build_plan('hub').jobs[1:]
        self.assertEqual(collector.jobs[-2:], original_review)
        final = collector.jobs[-1][1]
        self.assertEqual(final[final.index('--shards') + 1], '1')
        self.assertEqual(final[final.index('--shard') + 1], '0')
        self.assertNotIn('mining', repr(hub.jobs + collector.jobs))

    def test_invalid_storage_mode_is_rejected_without_reading_services(self):
        for value in ('', 'LOCAL', 'other-private-value'):
            with self.subTest(value=value), patch.dict(os.environ, DATACOLLECT_OBJECT_STORAGE=value):
                with self.assertRaisesRegex(role_plan.PlanError, '^DATACOLLECT_OBJECT_STORAGE must be local or oss$'):
                    role_plan.build_plan('hub')

    def test_local_dry_run_reports_storage_and_jobs_without_file_reads(self):
        os.environ['DATACOLLECT_OBJECT_STORAGE'] = 'local'
        with patch.object(Path, 'read_text', side_effect=AssertionError('preview must not read files')), \
                patch.object(role, 'preflight') as preflight:
            for selected, names in [('hub', ['merge']),
                                    ('collector', ['scancode', 'repo-0', 'pr-1', 'pairs', 'finalize'])]:
                output = io.StringIO()
                with redirect_stdout(output):
                    self.assertEqual(role.main(['start', selected, '--dry-run']), 0)
                report = json.loads(output.getvalue())
                self.assertEqual(report['settings']['DATACOLLECT_OBJECT_STORAGE'], 'local')
                self.assertEqual([job['name'] for job in report['jobs']], names)
            preflight.assert_not_called()

    def test_real_dry_run_does_not_read_credentials_or_print_secrets(self):
        with TemporaryDirectory() as directory:
            tokens = Path(directory) / 'github.json'
            tokens.write_text(json.dumps([dict(node='s2', id='acct-a', token='fixture-token-never-print')]))
            os.environ.update(DATACOLLECT_NODE_ID='s2', DATACOLLECT_GITHUB_TOKENS_FILE=str(tokens),
                              DATACOLLECT_GITHUB_TOKEN='fixture-single-never-print', DATACOLLECT_MINING='1')
            with patch.object(role, 'preflight') as preflight, patch.object(role_plan, 'Store') as store, \
                    patch.object(role_plan.github_auth, 'has_credentials') as auth, \
                    patch.object(Path, 'read_text', side_effect=AssertionError('dry-run read a file')):
                for selected in ('hub', 'collector'):
                    output = io.StringIO()
                    with redirect_stdout(output):
                        self.assertEqual(role.main(['start', selected, '--dry-run']), 0)
                    report = json.loads(output.getvalue())
                    self.assertEqual(report['state'], 'preview')
                    self.assertNotIn('fixture-', output.getvalue())
                    if selected == 'hub':
                        self.assertEqual([job['name'] for job in report['jobs']], ['merge', 'pairs', 'finalize'])
                preflight.assert_not_called()
                store.assert_not_called()
                auth.assert_not_called()


class RolePreflightTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.dict(os.environ, dict(
            DATACOLLECT_MODE='prod', DATACOLLECT_DB_HOST='mysql.example.invalid',
            DATACOLLECT_DB_USER='private-user', DATACOLLECT_DB_NAME='private-db',
            DATACOLLECT_DB_PASSWORD='private-password', DATACOLLECT_WORK_ROOT='/opt/datacollect',
            DATACOLLECT_OSS_ENDPOINT='https://oss.example.invalid', DATACOLLECT_OSS_BUCKET='private-bucket',
            DATACOLLECT_OSS_PREFIX='corpus', OSS_ACCESS_KEY_ID='private-id', OSS_ACCESS_KEY_SECRET='private-secret',
            QWEN_TOKENIZER='/models/qwen.json', DATACOLLECT_GITHUB_TOKEN='private-token',
            DATACOLLECT_MERGED_BEFORE='2025-07-01T00:00:00Z',
        ), clear=True))
        self.connect = self.enterContext(patch.object(role_plan, 'Store'))
        self.store = self.connect.return_value
        self.store.schema_report.return_value = dict(tables=list(TABLES), views=[], foreign_keys=0,
                                                     engines={table: 'InnoDB' for table in TABLES},
                                                     github_repo_id_collation='utf8mb4_bin', scheduling_ready=True, source_item_index_ready=True)
        self.real_auth = role_plan.github_auth.has_credentials
        self.auth = self.enterContext(patch.object(role_plan.github_auth, 'has_credentials', return_value=True))
        self.tokenizer = self.enterContext(patch.object(role_plan.check_prod, 'check_tokenizer', return_value={'ready': True}))
        self.scanner = self.enterContext(patch.object(role_plan.check_prod, 'check_scancode', return_value={'ready': True}))
        self.which = self.enterContext(patch.object(role_plan.shutil, 'which', return_value='/scanner/bin/scancode'))

    def test_success_only_reads_services_and_checks_configured_tokenizer(self):
        role_plan.preflight('collector', role_plan.build_plan('collector'))
        self.tokenizer.assert_called_once_with(Path('/models/qwen.json'))
        self.store.schema_report.assert_called_once_with()
        self.store.objects.bucket.get_bucket_info.assert_not_called()
        self.store.init.assert_not_called()
        self.store.execute.assert_not_called()
        self.store.objects.put.assert_not_called()
        self.store.close.assert_called_once_with()
        self.assertNotIn('DATACOLLECT_SCANCODE_SOCKET', os.environ)

    def test_hub_needs_no_github_or_scanner(self):
        role_plan.preflight('hub', role_plan.build_plan('hub'))
        self.auth.assert_not_called()
        self.scanner.assert_not_called()

    def test_local_hub_needs_only_shared_mysql_and_local_index_settings(self):
        os.environ['DATACOLLECT_OBJECT_STORAGE'] = 'local'
        for name in list(os.environ):
            if name.startswith('DATACOLLECT_OSS_') or name.startswith('OSS_ACCESS_'):
                os.environ.pop(name)
        os.environ.pop('QWEN_TOKENIZER')
        os.environ.pop('DATACOLLECT_GITHUB_TOKEN')
        role_plan.preflight('hub', role_plan.build_plan('hub'))
        self.auth.assert_not_called()
        self.tokenizer.assert_not_called()
        self.scanner.assert_not_called()
        self.store.schema_report.assert_called_once_with()

    def test_local_collector_without_oss_still_requires_body_processing_tools(self):
        os.environ['DATACOLLECT_OBJECT_STORAGE'] = 'local'
        for name in list(os.environ):
            if name.startswith('DATACOLLECT_OSS_') or name.startswith('OSS_ACCESS_'):
                os.environ.pop(name)
        role_plan.preflight('collector', role_plan.build_plan('collector'))
        self.auth.assert_called_once_with()
        self.tokenizer.assert_called_once_with(Path('/models/qwen.json'))
        self.scanner.assert_called_once_with()

    def test_storage_change_after_planning_fails_before_services(self):
        plan = role_plan.build_plan('hub')
        os.environ['DATACOLLECT_OBJECT_STORAGE'] = 'local'
        with self.assertRaisesRegex(role_plan.PlanError, 'DATACOLLECT_OBJECT_STORAGE changed after planning'):
            role_plan.preflight('hub', plan)
        self.auth.assert_not_called()
        self.tokenizer.assert_not_called()
        self.connect.assert_not_called()

    def test_repo_only_requires_credentials_but_no_pr_cutoff(self):
        os.environ['DATACOLLECT_PR_PROCESSES'] = '0'
        os.environ.pop('DATACOLLECT_MERGED_BEFORE')
        role_plan.preflight('collector', role_plan.build_plan('collector'))
        self.auth.assert_called_once_with()

    def test_hub_legacy_mining_needs_no_credentials_or_pr_cutoff(self):
        os.environ['DATACOLLECT_MINING'] = '1'
        os.environ.pop('DATACOLLECT_MERGED_BEFORE')
        role_plan.preflight('hub', role_plan.build_plan('hub'))
        self.auth.assert_not_called()
        self.scanner.assert_not_called()

    def _node_credentials(self, entries):
        directory = self.enterContext(TemporaryDirectory())
        tokens = Path(directory) / 'github.json'
        tokens.write_text(json.dumps(entries))
        os.environ['DATACOLLECT_GITHUB_TOKENS_FILE'] = str(tokens)
        role_plan.github_auth.reset_pool_cache()
        self.addCleanup(role_plan.github_auth.reset_pool_cache)
        self.auth.side_effect = self.real_auth

    def test_node_assignment_uses_plan_node_and_requires_no_other_node_secret(self):
        self._node_credentials([dict(node='s2', id='acct-a', token_env='GH_ACCT_A'),
                                dict(node='s3', id='acct-b', token_env='GH_ACCT_B')])
        os.environ.update(DATACOLLECT_NODE_ID='s2', GH_ACCT_A='fixture-node-a-secret')
        plan = role_plan.build_plan('collector')
        os.environ['DATACOLLECT_NODE_ID'] = 's3'
        role_plan.preflight('collector', plan)
        self.auth.assert_called_once_with()
        self.store.schema_report.assert_called_once_with()
        self.assertEqual(os.environ['DATACOLLECT_NODE_ID'], 's3')
        self.assertNotIn('GH_ACCT_B', os.environ)

    def test_unassigned_node_rejected_before_services_without_single_token_fallback(self):
        self._node_credentials([dict(node='s3', id='acct-b', token='fixture-other-node-secret')])
        os.environ['DATACOLLECT_NODE_ID'] = 's2'
        with self.assertRaises(role_plan.PlanError) as raised:
            role_plan.preflight('collector', role_plan.build_plan('collector'))
        message = str(raised.exception)
        self.assertIn('DATACOLLECT_GITHUB_TOKENS_FILE', message)
        self.assertIn('DATACOLLECT_NODE_ID', message)
        self.assertNotIn('fixture-', message)
        self.assertNotIn('private-', message)
        self.tokenizer.assert_not_called()
        self.scanner.assert_not_called()
        self.connect.assert_not_called()

    def test_runtime_tool_failures_stop_before_database_connection(self):
        self.tokenizer.return_value = {'ready': False}
        with self.assertRaisesRegex(role_plan.PlanError, 'QWEN_TOKENIZER'):
            role_plan.preflight('collector', role_plan.build_plan('collector'))
        self.tokenizer.return_value = {'ready': True}
        self.which.return_value = None
        with self.assertRaisesRegex(role_plan.PlanError, 'DATACOLLECT_SCANCODE_BIN'):
            role_plan.preflight('collector', role_plan.build_plan('collector'))
        self.which.return_value = '/scanner/bin/scancode'
        self.scanner.return_value = {'ready': False}
        with self.assertRaisesRegex(role_plan.PlanError, 'ScanCode'):
            role_plan.preflight('collector', role_plan.build_plan('collector'))
        self.connect.assert_not_called()

    def test_dev_and_missing_config_fail_before_connection(self):
        plan = role_plan.build_plan('collector')
        with patch.dict(os.environ, DATACOLLECT_MODE='dev'):
            with self.assertRaisesRegex(ValueError, 'DATACOLLECT_MODE'):
                role_plan.preflight('collector', plan)
        with patch.dict(os.environ, {}, clear=True):
            with self.assertRaisesRegex(ValueError, 'DATACOLLECT_WORK_ROOT'):
                role_plan.preflight('collector', plan)
        self.connect.assert_not_called()

    def test_non_loopback_and_absolute_paths_required(self):
        for key, value in [('DATACOLLECT_DB_HOST', '127.0.2.5'), ('DATACOLLECT_DB_HOST', 'localhost.'),
                           ('DATACOLLECT_DB_HOST', '0.0.0.0'), ('DATACOLLECT_WORK_ROOT', 'relative'),
                           ('QWEN_TOKENIZER', '')]:
            with self.subTest(key=key, value=value), patch.dict(os.environ, {key: value}):
                with self.assertRaises(ValueError):
                    role_plan.preflight('collector', role_plan.build_plan('collector'))
        self.connect.assert_not_called()

    def test_utc_cutoff_credentials_and_scanner_before_connection(self):
        for cutoff in ('', '2025-07-01', '2025-07-01T00:00:00+08:00'):
            with patch.dict(os.environ, DATACOLLECT_MERGED_BEFORE=cutoff):
                with self.assertRaisesRegex(ValueError, 'DATACOLLECT_MERGED_BEFORE'):
                    role_plan.preflight('collector', role_plan.build_plan('collector'))
        self.auth.side_effect = ValueError('private-token private-password')
        with self.assertRaisesRegex(ValueError, '^DATACOLLECT_GITHUB_TOKENS_FILE .* DATACOLLECT_NODE_ID$'):
            role_plan.preflight('collector', role_plan.build_plan('collector'))
        self.connect.assert_not_called()

    def test_schema_failures_and_service_errors_hide_secrets(self):
        valid = self.store.schema_report.return_value
        cases = [dict(valid, tables=list(TABLES)[:-1]), dict(valid, foreign_keys=1),
                 dict(valid, views=['legacy']), dict(valid, engines={table: 'MyISAM' for table in TABLES})]
        for report in cases:
            self.store.schema_report.return_value = report
            with self.subTest(report=report), self.assertRaisesRegex(ValueError, 'exactly five InnoDB'):
                role_plan.preflight('hub', role_plan.build_plan('hub'))
        self.connect.side_effect = RuntimeError('private-password private-secret')
        with self.assertRaises(ValueError) as raised:
            role_plan.preflight('hub', role_plan.build_plan('hub'))
        self.assertNotIn('private-', str(raised.exception))

    def test_scancode_probe_does_not_use_not_yet_started_socket(self):
        def probe():
            self.assertFalse(os.getenv('DATACOLLECT_SCANCODE_SOCKET'))
            return {'ready': True}
        self.scanner.side_effect = probe
        role_plan.preflight('collector', role_plan.build_plan('collector'))

    def test_old_identity_or_scheduling_schema_stops_both_roles_without_writes(self):
        valid = self.store.schema_report.return_value
        for updates, message in ((dict(github_repo_id_collation=None), 'github_repo_id'),
                                 (dict(github_repo_id_collation='utf8mb4_0900_ai_ci'), 'github_repo_id'),
                                 (dict(source_item_index_ready=False), 'by_source_item'),
                                 (dict(scheduling_ready=False), 'scheduling columns and visible indexes')):
            for name in ('hub', 'collector'):
                with self.subTest(role=name, updates=updates):
                    self.store.schema_report.return_value = dict(valid, **updates)
                    with self.assertRaisesRegex(role_plan.PlanError, message):
                        role_plan.preflight(name, role_plan.build_plan(name))
        self.store.init.assert_not_called()
        self.store.execute.assert_not_called()


if __name__ == '__main__':
    unittest.main()
