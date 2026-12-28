"""Offline checks for per-machine GitHub credential assignments."""
from contextlib import redirect_stderr, redirect_stdout
import io
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import time
import unittest
from unittest.mock import Mock, patch
from urllib.request import Request

from datacollect import github_auth as auth, http_client


class NodeCredentials(unittest.TestCase):
    def setUp(self):
        self.work = Path(self.enterContext(TemporaryDirectory()))
        self.config = self.work / 'accounts.json'
        self.enterContext(patch.dict(os.environ, {
            'DATACOLLECT_MODE': 'prod',
            'DATACOLLECT_NODE_ID': 'worker-a',
            'DATACOLLECT_HTTP_PACE_DIR': str(self.work / 'pace'),
            'DATACOLLECT_GRAPHQL_INTERVAL': '0',
            'DATACOLLECT_HTTP_INTERVAL': '0',
        }, clear=True))
        self.enterContext(patch.object(http_client, '_next', {}))
        self.enterContext(patch.object(http_client, '_host_secondary_strikes', {}))
        # Any unexpected transport creation fails before a real request is possible.
        self.enterContext(patch('urllib3.PoolManager', side_effect=AssertionError('unexpected network')))
        auth.reset_pool_cache()
        self.addCleanup(auth.reset_pool_cache)

    def configure(self, entries):
        self.config.write_text(json.dumps(entries), encoding='utf-8')
        os.environ['DATACOLLECT_GITHUB_TOKENS_FILE'] = str(self.config)

    def assigned(self):
        return [dict(node='worker-a', id='account-a', token='fixture-secret-a'),
                dict(node='worker-b', id='account-b', token='fixture-secret-b')]

    def assert_unavailable(self):
        try:
            self.assertFalse(auth.has_credentials())
        except ValueError:
            pass

    def test_nodes_and_resources_use_only_local_assignment_without_cache_reset(self):
        self.configure(self.assigned())
        for node, account, secret in [('worker-a', 'account-a', 'fixture-secret-a'),
                                      ('worker-b', 'account-b', 'fixture-secret-b'),
                                      ('worker-a', 'account-a', 'fixture-secret-a')]:
            os.environ['DATACOLLECT_NODE_ID'] = node
            self.assertTrue(auth.has_credentials())
            self.assertEqual(auth.pool_size(), 1)
            for resource in ('graphql', 'core', 'search'):
                self.assertEqual(auth.select_token(resource=resource), (account, secret, 0.0))

    def test_hostname_default_and_explicit_node_match_are_exact(self):
        self.configure(self.assigned())
        os.environ.pop('DATACOLLECT_NODE_ID')
        with patch('socket.gethostname', return_value='worker-b'):
            self.assertEqual(auth.select_token()[0], 'account-b')
        for node in ('Worker-a', 'worker', 'worker-a.invalid'):
            os.environ['DATACOLLECT_NODE_ID'] = node
            self.assert_unavailable()

    def test_only_local_environment_secret_is_required_and_changes_refresh_cache(self):
        self.configure([dict(node='worker-a', id='account-a', token_env='FIXTURE_TOKEN_A'),
                        dict(node='worker-b', id='account-b', token_env='FIXTURE_TOKEN_B')])
        os.environ['FIXTURE_TOKEN_A'] = 'fixture-local-one'
        self.assertEqual(auth.select_token()[1], 'fixture-local-one')
        self.assertNotIn('FIXTURE_TOKEN_B', os.environ)
        os.environ['FIXTURE_TOKEN_A'] = 'fixture-local-two'
        self.assertEqual(auth.select_token()[1], 'fixture-local-two')
        os.environ.pop('FIXTURE_TOKEN_A')
        with self.assertRaises(ValueError):
            auth.has_credentials()

    def test_node_switch_does_not_read_previous_nodes_cached_environment(self):
        self.configure([dict(node='worker-a', id='account-a', token_env='FIXTURE_TOKEN_A'),
                        dict(node='worker-b', id='account-b', token_env='FIXTURE_TOKEN_B')])
        os.environ.update(FIXTURE_TOKEN_A='fixture-secret-a', FIXTURE_TOKEN_B='fixture-secret-b')
        self.assertEqual(auth.select_token()[0], 'account-a')
        os.environ['DATACOLLECT_NODE_ID'] = 'worker-b'
        with patch.object(os, 'getenv', wraps=os.getenv) as getenv:
            self.assertEqual(auth.select_token()[0], 'account-b')
        names = [call.args[0] for call in getenv.call_args_list]
        self.assertIn('FIXTURE_TOKEN_B', names)
        self.assertNotIn('FIXTURE_TOKEN_A', names)

    def test_remote_app_key_is_not_read_or_exchanged(self):
        self.configure([self.assigned()[0],
                        dict(node='worker-b', id='remote-app', type='github_app',
                             app_id='123', installation_id='456', private_key_path='/missing/remote.pem')])
        with patch.object(auth, '_sign_app_jwt') as sign:
            self.assertEqual(auth.select_token()[0], 'account-a')
        sign.assert_not_called()

    def test_prod_requires_assigned_file_and_never_falls_back_to_single_token(self):
        os.environ['DATACOLLECT_GITHUB_TOKEN'] = 'fixture-fallback-secret'
        with self.assertRaises(ValueError):
            auth.has_credentials()
        with patch.object(http_client, '_pool') as pool:
            with self.assertRaises(ValueError):
                http_client.Opener(None).open(Request('https://api.github.com/search/repositories?q=x'), timeout=1)
        pool.assert_not_called()
        self.configure([dict(id='legacy-account', token='fixture-legacy-secret')])
        with self.assertRaises(ValueError):
            auth.has_credentials()
        self.configure([self.assigned()[1]])
        self.assert_unavailable()
        with patch.object(http_client, '_pool') as pool:
            for url in ('https://api.github.com/graphql', 'https://api.github.com/search/repositories?q=x'):
                with self.assertRaises((ValueError, http_client.HostDeferred)):
                    http_client.Opener(None).open(Request(url), timeout=1)
        pool.assert_not_called()

    def test_local_cooldown_never_borrows_remote_or_single_token(self):
        self.configure(self.assigned())
        os.environ['DATACOLLECT_GITHUB_TOKEN'] = 'fixture-fallback-secret'
        deadline = time.time() + 600
        for resource in ('graphql', 'core', 'search'):
            auth.update_token_state('account-a', resource=resource, cooldown_until=deadline)
            tid, secret, wait = auth.select_token(resource=resource)
            self.assertEqual((tid, secret), (None, None))
            self.assertGreater(wait, 500)
        with patch.object(http_client, '_pool') as pool:
            for url in ('https://api.github.com/graphql', 'https://api.github.com/repos/o/r/git/trees/x'):
                with self.assertRaises(http_client.HostDeferred):
                    http_client.Opener(None).open(Request(url), timeout=1)
        pool.assert_not_called()

    def test_actual_opener_uses_assigned_credentials_for_graphql_and_rest(self):
        self.configure(self.assigned())
        pool = Mock()
        for node, secret in [('worker-a', 'fixture-secret-a'), ('worker-b', 'fixture-secret-b')]:
            os.environ['DATACOLLECT_NODE_ID'] = node
            for url in ('https://api.github.com/graphql', 'https://api.github.com/search/repositories?q=x',
                        'https://api.github.com/repos/o/r/git/trees/x'):
                raw = Mock(status=200, headers={}, reason='OK')
                raw.read.side_effect = [b'{}', b'']
                pool.request.return_value = raw
                with (patch.object(http_client, '_pool', return_value=pool),
                      patch.object(http_client, 'proxy_bypass', return_value=True)):
                    with http_client.Opener(None).open(Request(url), timeout=1):
                        pass
                self.assertEqual(pool.request.call_args.kwargs['headers']['Authorization'], 'Bearer ' + secret)
        self.assertEqual(pool.request.call_count, 6)

    def test_primary_exhaustion_rotates_only_between_local_accounts(self):
        self.configure([dict(node='worker-b', id='00-remote', token='fixture-remote'),
                        dict(node='worker-a', id='local-a', token='fixture-local-a'),
                        dict(node='worker-a', id='local-b', token='fixture-local-b')])
        auth.update_token_state('local-a', resource='search', remaining=100)
        auth.update_token_state('local-b', resource='search', remaining=90)
        exhausted = Mock(status=403, reason='Forbidden', headers={
            'X-RateLimit-Resource': 'search', 'X-RateLimit-Remaining': '0',
            'X-RateLimit-Reset': str(int(time.time()) + 600)})
        success = Mock(status=200, headers={}, reason='OK')
        pool = Mock()
        responses = iter([exhausted, success])
        sent = []

        def request(*args, **kwargs):
            sent.append(kwargs['headers']['Authorization'])
            return next(responses)

        pool.request.side_effect = request
        with (patch.object(http_client, '_pool', return_value=pool),
              patch.object(http_client, 'proxy_bypass', return_value=True)):
            with http_client.Opener(None).open(
                    Request('https://api.github.com/search/repositories?q=x'), timeout=1):
                pass
        self.assertEqual(sent, ['Bearer fixture-local-a', 'Bearer fixture-local-b'])

    def test_dev_legacy_single_and_array_remain_supported_mode_cache_is_scoped(self):
        os.environ.update(DATACOLLECT_MODE='dev', DATACOLLECT_GITHUB_TOKEN='fixture-single')
        self.assertEqual(auth.select_token(), ('default', 'fixture-single', 0.0))
        os.environ['DATACOLLECT_MODE'] = 'prod'
        with self.assertRaises(ValueError):
            auth.has_credentials()
        os.environ['DATACOLLECT_MODE'] = 'dev'
        self.configure([dict(id='legacy-account', token='fixture-legacy')])
        self.assertEqual(auth.select_token(), ('legacy-account', 'fixture-legacy', 0.0))
        os.environ['DATACOLLECT_MODE'] = 'prod'
        with self.assertRaises(ValueError):
            auth.has_credentials()
        os.environ['DATACOLLECT_MODE'] = 'dev'
        self.assertEqual(auth.select_token()[0], 'legacy-account')
        self.configure([dict(id='legacy-a', token='fixture-shared'),
                        dict(id='legacy-b', token='fixture-shared')])
        self.assertEqual(auth.pool_size(), 2)
        self.assertEqual(auth.select_token()[1], 'fixture-shared')
        self.assertEqual(auth.select_token(exclude={'legacy-a'})[0], 'legacy-b')

    def test_duplicate_assignments_are_rejected_without_secret_in_errors(self):
        app = dict(type='github_app', app_id='12', installation_id='34', private_key_path='/missing/key.pem')
        cases = [
            [dict(node='worker-a', id='Same-Login', token='fixture-one'),
             dict(node='worker-b', id='same-login', token='fixture-two')],
            [dict(node='worker-a', id='one', token_env='FIXTURE_SHARED_TOKEN'),
             dict(node='worker-b', id='two', token_env='FIXTURE_SHARED_TOKEN')],
            [dict(node='worker-a', id='one', token='fixture-duplicate-secret'),
             dict(node='worker-b', id='two', token='fixture-duplicate-secret')],
            [dict(node='worker-a', id='one', **app), dict(node='worker-b', id='two', **app)],
            [dict(node='worker-a', id='one', token_env='FIXTURE_A'),
             dict(node='worker-a', id='two', token_env='FIXTURE_B')],
            [dict(node='worker-a', id='one', token='fixture-duplicate-secret'),
             dict(node='worker-a', id='two', token_env='FIXTURE_A')],
        ]
        os.environ.update(FIXTURE_A='fixture-duplicate-secret', FIXTURE_B='fixture-duplicate-secret')
        for entries in cases:
            with self.subTest(entries=[entry['id'] for entry in entries]):
                self.configure(entries)
                with self.assertRaises(ValueError) as caught:
                    auth.has_credentials()
                for secret in ('fixture-one', 'fixture-two', 'fixture-duplicate-secret'):
                    self.assertNotIn(secret, str(caught.exception))

    def test_mixed_assignments_and_ambiguous_or_invalid_secret_sources_are_rejected(self):
        cases = [
            [self.assigned()[0], dict(id='legacy', token='fixture-legacy')],
            [dict(node='', id='one', token='fixture-one')],
            [dict(node=1, id='one', token='fixture-one')],
            [dict(node='worker-a', id='one', token='fixture-one', token_env='FIXTURE_A')],
            [dict(node='worker-a', id='one', token_env='')],
            [dict(node='worker-a', id='one', token_env='NOT A VARIABLE')],
        ]
        for entries in cases:
            with self.subTest(entries=entries):
                self.configure(entries)
                with self.assertRaises(ValueError):
                    auth.has_credentials()

    def test_assigned_inline_and_environment_tokens_reject_whitespace(self):
        for secret in (' ', 'fixture-trailing ', ' fixture-leading', 'fixture embedded'):
            for source in ('token', 'token_env'):
                with self.subTest(source=source, secret=repr(secret)):
                    os.environ['FIXTURE_TOKEN'] = secret
                    self.configure([dict(node='worker-a', id='one',
                                         **{source: secret if source == 'token' else 'FIXTURE_TOKEN'})])
                    with self.assertRaises(ValueError):
                        auth.has_credentials()

    def test_app_exchange_cache_refresh_and_reassignment_use_current_installation(self):
        key_path = self.work / 'app.pem'
        key_path.write_text('fixture-private-key', encoding='utf-8')

        def app(installation):
            return dict(node='worker-a', id='app-login', type='github_app', app_id='12',
                        installation_id=installation, private_key_path=str(self.work / 'app.pem'))

        self.configure([app('34')])
        exchange = Mock(side_effect=[dict(token='fixture-app-one'), dict(token='fixture-app-refreshed'),
                                     dict(token='fixture-app-reassigned'), dict(token='fixture-app-new-key')])
        with patch.object(auth, '_sign_app_jwt', return_value='fixture.jwt.signature'):
            first = auth.select_token(opener=exchange, now=1000)
            self.assertEqual(first[1], 'fixture-app-one')
            self.assertEqual(auth.select_token(opener=exchange, now=1001)[1], first[1])
            self.assertEqual(exchange.call_count, 1)
            self.assertEqual(auth.select_token(opener=exchange, now=4400)[1], 'fixture-app-refreshed')
            self.configure([app('567')])
            self.assertEqual(auth.select_token(opener=exchange, now=4401)[1], 'fixture-app-reassigned')
            key_path.write_text('fixture-replacement-private-key', encoding='utf-8')
            self.assertEqual(auth.select_token(opener=exchange, now=4402)[1], 'fixture-app-new-key')
        self.assertEqual(exchange.call_count, 4)
        self.assertIn('/installations/567/', exchange.call_args.args[0])

    def test_secret_material_is_absent_from_stats_state_and_output(self):
        self.configure(self.assigned())
        output = io.StringIO()
        with redirect_stdout(output), redirect_stderr(output):
            self.assertEqual(auth.select_token()[0], 'account-a')
            auth.record_usage('account-a', requests=1)
            auth.update_token_state('account-a', remaining=4999)
        public = output.getvalue() + json.dumps(auth.token_stats())
        for path in (self.work / 'pace').iterdir():
            public += path.name + path.read_text()
        for secret in ('fixture-secret-a', 'fixture-secret-b'):
            self.assertNotIn(secret, public)


if __name__ == '__main__':
    unittest.main()
