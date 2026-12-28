"""Offline Stage 2 tests: token pool, ecosystem catalogs, codeload, Git PR reconstruction, slim PR, zero-API repo."""
import gzip
import io
import json
import os
from pathlib import Path
import subprocess
import tarfile
from tempfile import TemporaryDirectory
import time
import unittest
from unittest.mock import Mock, patch
from urllib.error import HTTPError
from urllib.request import Request

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa

from datacollect import github_auth, github_native as gh, http_client
from datacollect.git_material import (
    RepoCostDeferred, GitObjects, MissingRootLicense, ReconstructionMismatch, fetch_codeload_repo, resolve_default_head,
)
from scripts import catalog_projects, discover_github
from tests.test_repo_stream import fixed_git


def _tar_gz(entries):
    raw = io.BytesIO()
    with tarfile.open(fileobj=raw, mode='w|gz') as tar:
        for name, content, kind in entries:
            info = tarfile.TarInfo(name=name)
            if kind == 'sym':
                info.type = tarfile.SYMTYPE
                info.linkname = content
                tar.addfile(info)
            else:
                data = content.encode('utf-8') if isinstance(content, str) else content
                info.size = len(data)
                tar.addfile(info, io.BytesIO(data))
    return raw.getvalue()


def _fake_response(data, status=200, headers=None):
    r = Mock(status=status, headers=headers or {}, reason='fixture')
    r.read.side_effect = [data, b'']
    r.__enter__ = Mock(return_value=r)
    r.__exit__ = Mock(return_value=False)
    return r


class Stage2Tests(unittest.TestCase):
    def setUp(self):
        self.work = Path(self.enterContext(TemporaryDirectory()))
        github_auth.reset_pool_cache()
        gh.clear_repo_meta_cache()
        self.addCleanup(github_auth.reset_pool_cache)
        self.addCleanup(gh.clear_repo_meta_cache)
        self.enterContext(patch.dict(os.environ, DATACOLLECT_HTTP_PACE_DIR=str(self.work / 'pace'),
                                     DATACOLLECT_GRAPHQL_INTERVAL='0', DATACOLLECT_HTTP_INTERVAL='0'))

    def test_token_pool_rotation_no_plaintext_and_no_rotate_on_permission_403(self):
        tokens_file = self.work / 'tokens.json'
        tokens_file.write_text(json.dumps([
            {'id': 'app-a', 'type': 'token', 'token': 'SECRET_TOKEN_ALPHA'},
            {'id': 'app-b', 'type': 'token', 'token': 'SECRET_TOKEN_BETA'},
        ]), encoding='utf-8')
        raw_pool = Mock()
        raw_pool.request.side_effect = [
            _fake_response(b'{"message":"rate limit exceeded"}', 429,
                           {'X-RateLimit-Resource': 'graphql', 'X-RateLimit-Remaining': '0',
                            'X-RateLimit-Reset': str(int(time.time()) + 3600)}),
            _fake_response(json.dumps({'data': {'rateLimit': {'cost': 2, 'remaining': 4998, 'resetAt': ''},
                                                'viewer': {'login': 'ok'}}}).encode(), 200,
                           {'X-RateLimit-Remaining': '4998'}),
        ]
        with (patch.dict(os.environ, DATACOLLECT_GITHUB_TOKENS_FILE=str(tokens_file), DATACOLLECT_GITHUB_TOKEN=''),
              patch.object(http_client, '_pool', return_value=raw_pool),
              patch.object(http_client, 'proxy_bypass', return_value=True)):
            result = gh.graphql('query{viewer{login}}')
            self.assertEqual(result['viewer']['login'], 'ok')
            st = http_client.token_stats()
            self.assertEqual(st['app-a']['switches'], 1)
            self.assertEqual(st['app-a']['throttles'], 1)
            self.assertEqual(st['app-b']['graphql_cost'], 2)
            # State files must never contain raw token secrets.
            for p in (self.work / 'pace').glob('*.json'):
                body = p.read_text(encoding='utf-8')
                self.assertNotIn('SECRET_TOKEN_ALPHA', body)
                self.assertNotIn('SECRET_TOKEN_BETA', body)
            # Ordinary 403 permission denial must NOT rotate blindly.
            raw_pool.request.side_effect = [
                _fake_response(b'{"message":"Resource not accessible by integration"}', 403, {}),
            ]
            with self.assertRaises(HTTPError) as caught:
                http_client.Opener(None).open(Request('https://api.github.com/graphql'), timeout=5)
            self.assertEqual(caught.exception.code, 403)
            self.assertEqual(raw_pool.request.call_count, 3)

    def test_token_pool_all_cooling_raises_host_deferred(self):
        tokens_file = self.work / 'tokens.json'
        tokens_file.write_text(json.dumps([
            {'id': 'only-a', 'type': 'token', 'token': 'TOK_A'},
        ]), encoding='utf-8')
        github_auth.update_token_state('only-a', remaining=0, cooldown_until=time.time() + 120)
        with patch.dict(os.environ, DATACOLLECT_GITHUB_TOKENS_FILE=str(tokens_file), DATACOLLECT_GITHUB_TOKEN=''):
            self.assertGreater(http_client.github_wait('graphql'), 60)
            with self.assertRaises(http_client.HostDeferred):
                http_client.Opener(None).open(Request('https://api.github.com/graphql'), timeout=5)

    def test_github_app_jwt_and_installation_cache(self):
        key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        pem = key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
        key_path = self.work / 'app.pem'
        key_path.write_bytes(pem)
        tokens_file = self.work / 'app-tokens.json'
        tokens_file.write_text(json.dumps([
            {'id': 'inst-1', 'type': 'github_app', 'app_id': '12345',
             'installation_id': '67890', 'private_key_path': str(key_path)},
        ]), encoding='utf-8')
        calls = []
        def fake_exchange(url, jwt_tok):
            calls.append((url, jwt_tok))
            return {'token': 'ghs_ephemeral_token', 'expires_at': '2099-01-01T00:00:00Z'}
        with patch.dict(os.environ, DATACOLLECT_GITHUB_TOKENS_FILE=str(tokens_file), DATACOLLECT_GITHUB_TOKEN=''):
            tid1, tok1, wait1 = github_auth.select_token(opener=fake_exchange)
            tid2, tok2, wait2 = github_auth.select_token(opener=fake_exchange)
        self.assertEqual((tid1, tok1, wait1), ('inst-1', 'ghs_ephemeral_token', 0.0))
        self.assertEqual((tid2, tok2, wait2), ('inst-1', 'ghs_ephemeral_token', 0.0))
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0][1].count('.'), 2)

    def test_ecosystem_catalog_loaders(self):
        crates = self.work / 'crates-dump.jsonl'
        crates.write_text('\n'.join([
            json.dumps({'repository': 'https://github.com/org/fastdb.git', 'description': 'SQL database engine', 'license': 'MIT'}),
            json.dumps({'repository': 'https://github.com/org/malware-kit', 'description': 'database', 'license': 'MIT'}),
        ]), encoding='utf-8')
        pypi = self.work / 'pypi-index.json'
        pypi.write_text(json.dumps([
            {'project_urls': {'Source': 'https://github.com/org/pynet'}, 'summary': 'HTTP networking library', 'license': 'Apache-2.0'},
        ]), encoding='utf-8')
        go_mod = self.work / 'go-modules.jsonl'
        go_mod.write_text(json.dumps({'Path': 'github.com/org/gomod/v2'}) + '\n', encoding='utf-8')
        npm = self.work / 'npm-registry.json'
        npm.write_text(json.dumps([
            {'repository': {'url': 'git+https://github.com/org/jscli.git'}, 'description': 'CLI test runner'},
        ]), encoding='utf-8')
        rows, errors = catalog_projects.load_catalogs([crates, pypi, go_mod, npm])
        self.assertEqual(errors, [])
        found = {r['project']: (r['catalog_source'], r['domain']) for r in rows}
        self.assertEqual(found['org/fastdb'], ('crates', 'Storage'))
        self.assertEqual(found['org/pynet'], ('pypi', 'Networking'))
        self.assertEqual(found['org/gomod'], ('go', 'Software Engineering'))
        self.assertEqual(found['org/jscli'], ('npm', 'Developer Tools'))
        self.assertNotIn('org/malware-kit', found)

    def test_resolve_default_head_and_codeload_archive_checks(self):
        sha = 'a' * 40
        proc = Mock(returncode=0, stdout=f'ref: refs/heads/main\tHEAD\n{sha}\tHEAD\n'.encode(), stderr=b'')
        with patch('datacollect.git_material.subprocess.run', return_value=proc):
            info = resolve_default_head('Org/Demo')
        self.assertEqual(info, {'project': 'org/demo', 'default_branch': 'main', 'sha': sha})

        valid_tgz = _tar_gz([
            ('demo-aaa/LICENSE', 'MIT License\nPermission is hereby granted...', 'file'),
            ('demo-aaa/src/main.py', 'def main():\n    return 1\n', 'file'),
            ('demo-aaa/bin/link', '../src/main.py', 'sym'),
        ])
        opener = Mock()
        opener.open.return_value = io.BytesIO(valid_tgz)
        fixed = fixed_git(self.work, [('LICENSE', 'MIT License\nPermission is hereby granted...', '100644'),
                                      ('src/main.py', 'def main():\n    return 1\n', '100644'),
                                      ('bin/link', '../src/main.py', '120000')])
        loaded = fetch_codeload_repo(self.work, 'org/demo', sha, opener=opener, git=fixed)
        self.assertEqual(len(loaded['licenses']), 1)
        by_path = {f['path']: f for f in loaded['files']}
        self.assertEqual(by_path['src/main.py']['text'], 'def main():\n    return 1\n')
        self.assertEqual(by_path['bin/link']['why'], 'symlink')

        no_lic_tgz = _tar_gz([('demo-aaa/src/main.py', 'def main():\n    return 1\n', 'file')])
        opener.open.return_value = io.BytesIO(no_lic_tgz)
        with self.assertRaisesRegex(ValueError, 'omits files'):
            fetch_codeload_repo(self.work, 'org/demo', sha, opener=opener, git=fixed)

        opener.open.return_value = io.BytesIO(valid_tgz)
        with self.assertRaisesRegex(RepoCostDeferred, 'compressed'):
            fetch_codeload_repo(self.work, 'org/demo', sha, max_compressed_bytes=10, opener=opener, git=fixed)

        opener.open.return_value = io.BytesIO(valid_tgz[:len(valid_tgz) // 2])
        with self.assertRaisesRegex(ValueError, 'Incomplete'):
            fetch_codeload_repo(self.work, 'org/demo', sha, opener=opener, git=fixed)

    def test_reconstruct_pr_real_local_git_match_and_mismatch(self):
        repo_dir = self.work / 'src-repo'
        repo_dir.mkdir()
        env = dict(os.environ, GIT_AUTHOR_NAME='Bot', GIT_AUTHOR_EMAIL='bot@example.invalid',
                   GIT_COMMITTER_NAME='Bot', GIT_COMMITTER_EMAIL='bot@example.invalid')
        def git(*args):
            return subprocess.run(['git', *args], cwd=repo_dir, env=env, check=True,
                                  capture_output=True, text=True).stdout.strip()
        git('init', '-b', 'main')
        (repo_dir / 'LICENSE').write_text('MIT License\n', encoding='utf-8')
        (repo_dir / 'a.py').write_text('v = 1\n', encoding='utf-8')
        git('add', '.')
        git('commit', '-m', 'base')
        base = git('rev-parse', 'HEAD')
        (repo_dir / 'a.py').write_text('v = 2\n', encoding='utf-8')
        (repo_dir / 'b.py').write_text('w = 3\n', encoding='utf-8')
        git('add', '.')
        git('commit', '-m', 'feature commit')
        head = git('rev-parse', 'HEAD')

        reader = GitObjects(self.work, 'org/local')
        reader.root = repo_dir
        reader.remote = str(repo_dir)
        commits, files = reader.reconstruct_pr(base, head, None, 1, 2)
        self.assertEqual([c['oid'] for c in commits], [head])
        self.assertEqual({f['path']: f['changeType'] for f in files}, {'a.py': 'MODIFIED', 'b.py': 'ADDED'})
        # A cold cache must fetch the actual base/head from this local remote,
        # even when the platform merge commit no longer exists there.
        cold = GitObjects(self.work, 'org/cold')
        cold.remote = str(repo_dir)
        rebuilt, changed = cold.reconstruct_pr(base, head, 'f' * 40, 1, 2)
        self.assertEqual((rebuilt, changed), (commits, files))
        self.assertEqual(cold.fetches, 1)
        with self.assertRaises(ReconstructionMismatch):
            reader.reconstruct_pr(base, head, None, 2, 2)
        with self.assertRaises(ReconstructionMismatch):
            reader.reconstruct_pr(base, head, None, 1, 3)

    def test_repo_metadata_cache_never_restores_pr_details_or_extends_ttl(self):
        sha = 'c' * 40
        metadata = dict(id='R_99', nameWithOwner='Org/Cached', isPrivate=False, isFork=False,
                        isMirror=False, description='Current repo metadata',
                        defaultBranchRef={'target': {'oid': sha}}, repositoryTopics={'nodes': []})
        rows = [dict(gh.candidate('org/cached', number=n),
                     boundary_note=json.dumps({'repository_id': 'R_99'})) for n in (1, 2)]
        full = dict(metadata, p1={'number': 1, 'body': 'old'}, p2={'number': 2, 'body': 'old'},
                    pullRequest={'number': 3})
        cache_dir = self.work / 'meta'
        with patch.object(gh.time, 'time', return_value=100):
            gh._write_repo_meta('org/cached', full, cache_dir)
        path = gh._repo_meta_file('org/cached', cache_dir)
        self.assertEqual(json.loads(path.read_text())['repo'], metadata)
        # Also sanitize older disk files that already contain aliases.
        path.write_text(json.dumps({'checked_at': 100, 'repo': full}))
        gh.clear_repo_meta_cache()
        light = {k: metadata[k] for k in ('id', 'nameWithOwner', 'isPrivate', 'isFork', 'isMirror')}
        with (patch.object(gh.time, 'time', return_value=110),
              patch.object(gh, 'graphql', return_value={'repository': dict(light, p1={'number': 1})}) as api):
            result = gh._repository('org/cached', [1, 2], rows, cache_dir=cache_dir)
        self.assertNotIn('p2', result)
        self.assertNotIn('pullRequest', result)
        self.assertEqual(result['p1'], {'number': 1})
        self.assertNotIn('repositoryTopics', api.call_args.args[0])
        self.assertEqual(gh._REPO_META_CACHE['org/cached']['checked_at'], 100)
        self.assertEqual(json.loads(path.read_text())['checked_at'], 100)
        with patch.dict(os.environ, DATACOLLECT_REPO_META_TTL='20'), patch.object(gh.time, 'time', return_value=121):
            self.assertIsNone(gh._read_repo_meta('org/cached', 'R_99', cache_dir))

    def test_inventory_codeload_proof_records_actual_transport(self):
        sha = 'c' * 40
        repo = dict(id='R_99', description='Repo', repositoryTopics={'nodes': []})
        row = gh.candidate('org/cached', sha=sha)
        store = Mock(work=self.work)
        loaded = dict(compressed_bytes=123, files=[], licenses=[{'path': 'LICENSE', 'text': 'MIT'}],
                      first_date_basis='unverified')
        with (patch.object(gh, '_repo_source', return_value=(repo, 100)),
              patch('datacollect.git_material.GitObjects', return_value=Mock(fetches=0)),
              patch('datacollect.git_material.fetch_codeload_repo', return_value=loaded),
              patch.dict(os.environ, DATACOLLECT_REPO_TRANSPORT='codeload')):
            _, _, proof = gh.collect(store, row)
        self.assertEqual(proof['retrieval'], 'GitHub inventory and codeload archive')
        self.assertEqual(proof['codeload_compressed_bytes'], 123)
        self.assertEqual(proof['inventory_checked_at'], 100)

    def test_slim_pr_fallback_repo_meta_cache_and_zero_api_repo(self):
        sha = 'c' * 40
        pr = dict(
            id='P_1', number=7, title='Slim PR', body='Body', author=None,
            state='MERGED', merged=True, createdAt='2026-01-01', closedAt='2026-01-02', mergedAt='2026-01-02',
            baseRefOid='b' * 40, mergeCommit=None, headRefOid=sha, changedFiles=1,
            commits={'totalCount': 1},
            comments={'totalCount': 0, 'pageInfo': {'hasNextPage': False, 'endCursor': None}, 'nodes': []},
            reviews={'totalCount': 0, 'pageInfo': {'hasNextPage': False, 'endCursor': None}, 'nodes': []},
            reviewThreads={'totalCount': 0, 'pageInfo': {'hasNextPage': False, 'endCursor': None}, 'nodes': []},
            closingIssuesReferences={'totalCount': 0, 'pageInfo': {'hasNextPage': False, 'endCursor': None}, 'nodes': []},
        )
        # Fallback GraphQL responses when reconstruct_pr raises ReconstructionMismatch.
        git = Mock()
        git.reconstruct_pr.side_effect = ReconstructionMismatch('count mismatch')
        replies = [{'node': {
            'id': 'P_1', 'headRefOid': sha, 'changedFiles': 1,
            'commits': {'totalCount': 1, 'pageInfo': {'hasNextPage': False, 'endCursor': None},
                        'nodes': [{'commit': {'oid': sha, 'message': 'msg'}}]},
            'files': {'totalCount': 1, 'pageInfo': {'hasNextPage': False, 'endCursor': None},
                      'nodes': [{'path': 'a.py', 'changeType': 'MODIFIED'}]},
        }}]
        counts = {}
        with patch.object(gh, 'graphql', side_effect=replies) as api:
            detail, commits, files = gh.pull_material(pr, counts, git=git, slim=True)
        api.assert_called_once()
        self.assertEqual(counts.get('_git_reconstruct'), 'fallback')
        self.assertEqual([c['oid'] for c in commits], [sha])
        self.assertEqual([f['path'] for f in files], ['a.py'])
        self.assertEqual(detail['number'], 7)

        # Same-repo REPO metadata cache switches to REPO_LIGHT when repository_id matches.
        full_repo = dict(id='R_99', nameWithOwner='Org/Cached', isPrivate=False, isFork=False, isMirror=False,
                         isArchived=False, description='Cached desc', licenseInfo={'spdxId': 'MIT'},
                         defaultBranchRef={'target': {'oid': sha}},
                         repositoryTopics={'nodes': [{'topic': {'name': 'db'}}]})
        light_repo = dict(id='R_99', nameWithOwner='Org/Cached', isPrivate=False, isFork=False, isMirror=False)
        row = dict(gh.candidate('org/cached', number=1), boundary_note=json.dumps({'repository_id': 'R_99'}))
        with (patch.dict(os.environ, DATACOLLECT_PR_SLIM='1'),
              patch.object(gh, 'graphql', side_effect=[{'repository': full_repo}, {'repository': light_repo}]) as api):
            gh._repository('org/cached', [1], [row], cache_dir=self.work / 'meta', slim=True)
            merged = gh._repository('org/cached', [1], [row], cache_dir=self.work / 'meta', slim=True)
        self.assertIn('repositoryTopics', api.call_args_list[0].args[0])
        self.assertNotIn('repositoryTopics', api.call_args_list[1].args[0])
        # REPO_LIGHT only trims repository metadata. Both metadata paths keep
        # bounded flat PR evidence for complete short PRs without a fallback.
        for call in api.call_args_list:
            query = call.args[0]
            self.assertIn('commits(first:100){' + gh.PAGE + ' nodes{commit{oid message}}}', query)
            self.assertIn('files(first:100){' + gh.PAGE + ' nodes{path changeType}}', query)
            self.assertIn('baseRefOid', query)
        self.assertEqual(merged['description'], 'Cached desc')

        # Zero-API repo discovery + collect makes zero GraphQL calls.
        manifest_path = self.work / 'repo.csv'
        state_path = self.work / 'repo.json'
        with (patch('datacollect.git_material.resolve_default_head',
                    return_value={'project': 'org/zero', 'default_branch': 'main', 'sha': sha}),
              patch.object(gh, 'graphql', side_effect=AssertionError('No GraphQL expected'))):
            rc = discover_github.main(['--project', 'org/zero', '--line', 'repo', '--zero-api',
                                       '--manifest', str(manifest_path), '--state', str(state_path)])
        self.assertEqual(rc, 0)
        self.assertEqual(json.loads(state_path.read_text())['progress']['org/zero']['mode'], 'ls-remote')

        repo_row = dict(
            gh.candidate('org/zero', sha=sha),
            boundary_note=json.dumps({'inventory': {'mode': 'ls-remote', 'project': 'org/zero',
                                                    'sha': sha, 'checked_at': time.time()}}),
        )
        store = Mock(work=self.work)
        fake_git = Mock(root=self.work, fetches=1)
        def read_repo(git, src):
            src.update(licenses=[{'path': 'LICENSE', 'text': 'MIT'}], files=[], first_date_basis='unverified')
            return Mock()
        with (patch('datacollect.git_material.GitObjects', return_value=fake_git),
              patch('datacollect.repo_stream.read_git_repo', side_effect=read_repo),
              patch.object(gh, 'graphql', side_effect=AssertionError('No GraphQL expected'))):
            raw, rights, proof = gh.collect(store, repo_row)
        self.assertFalse(json.loads(raw)['github_api_metadata'])
        self.assertIsNone(proof['repository_id'])
        self.assertEqual(proof['graphql_cost'], 0)
        self.assertEqual(proof['retrieval'], 'git ls-remote and fixed Git objects')


if __name__ == '__main__':
    unittest.main()
