"""Local Git objects only. Check PR material across multiple commits and directories."""
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from datacollect.git_material import GitObjects


class GitBatchTests(unittest.TestCase):
    def test_pr_reads_unchanged_nested_license_catalog_only_once(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)

            def git(*args):
                return subprocess.check_output(
                    ['git', '-c', 'user.name=Fixture', '-c', 'user.email=test@example.invalid',
                     '-c', 'commit.gpgsign=false', *args], cwd=root, text=True).strip()

            git('init', '-q')
            terms = 'LiCenSes/vendor/fixtures/terms.txt'
            for name in ('LICENSE', terms, 'assets/private.txt', 'src/main.py'):
                path = root / name
                path.parent.mkdir(exist_ok=True, parents=True)
                path.write_text('No AI training.' if name == terms else 'test')
            git('add', '-A')
            git('commit', '-qm', 'base')
            base = git('rev-parse', 'HEAD')
            (root / 'src/main.py').write_text('print(1)\n')
            git('commit', '-qam', 'source')
            head = git('rev-parse', 'HEAD')
            cache = GitObjects(root, 'test/fixture')
            cache.root = root / '.git'
            source = dict(sha=head, review_comments=[])
            cache.read(source, [dict(oid=head, parents=dict(nodes=[dict(oid=base)]), message='source')],
                       [dict(path='src/main.py', changeType='MODIFIED')])
            self.assertCountEqual([f['path'] for f in source['licenses']], ['LICENSE', terms])
            self.assertEqual([f['path'] for f in source['files']], ['src/main.py'])
            entries = list(cache.tree_entries(head, {'.', 'LiCenSes', 'LiCenSes/vendor'}))
            self.assertEqual(sum(e.endswith(terms.encode()) for e in entries), 1)

    def test_nested_licenses_and_file_order_with_one_directory_query(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)

            def git(*args):
                return subprocess.check_output(
                    ['git', '-c', 'user.name=Fixture', '-c', 'user.email=test@example.invalid',
                     '-c', 'commit.gpgsign=false', *args], cwd=root, text=True).strip()

            def save(name, files, submodule=None):
                for path, text in files.items():
                    dest = root / path
                    dest.parent.mkdir(parents=True, exist_ok=True)
                    if text is None:
                        dest.unlink()
                    else:
                        dest.write_text(text)
                git('add', '-A')
                if submodule:
                    git('update-index', '--add', '--cacheinfo', '160000,' + submodule + ',z/link')
                git('commit', '-qm', name)
                return git('rev-parse', 'HEAD')

            git('init', '-q')
            base = save('base', {
                'LICENSE': 'root', 'README.md': 'original', 'gone/old.py': 'old',
                'gone/COPYING': 'gone', 'src/LICENSE': 'src', 'src/a [b]/NOTICE': 'deep',
                'tmp/LICENSE': 'temp', 'review/NOTICE': 'review', 'outside/LICENSE': 'unrelated',
            })
            one = save('first', {'tmp/only.py': 'temporary', 'gone/old.py': None})
            head = save('second', {'tmp/only.py': None, 'src/a [b]/f.py': 'new', 'root.py': 'top'}, base)
            # Local display preferences must not swallow a patch or shift path alignment.
            git('config', 'diff.submodule', 'log')
            cache = GitObjects(root, 'test/fixture')
            cache.root = root / '.git'
            cache.remote = root.as_uri()
            commits = [dict(oid=oid, parents=dict(nodes=[dict(oid=parent)]), message=oid)
                       for oid, parent in ((one, base), (head, one))]
            changed = [dict(path=p, changeType='ADDED') for p in ('src/a [b]/f.py', 'z/link', 'root.py')]
            changed.append(dict(path='gone/old.py', changeType='DELETED'))
            source = dict(sha=head, review_comments=[dict(path='review/code.py', diff_hunk='+1')])
            with patch.object(cache, 'git', wraps=cache.git) as calls:
                cache.read(source, commits, changed)
            self.assertEqual(sum(c.args[0] == 'ls-tree' and head in c.args for c in calls.call_args_list), 1)
            self.assertIn((one + '\n' + head + '\n').encode(),
                          [c.kwargs.get('data') for c in calls.call_args_list if '--batch' in c.args])
            self.assertEqual(source['repository_readme']['excerpt'], 'original')
            self.assertEqual([f['path'] for f in source['files']],
                             ['root.py', 'z/link', 'src/a [b]/f.py', 'gone/old.py'])
            self.assertEqual(source['files'][1]['why'], 'submodule')
            changes = {p['path']: p for p in source['commits'][-1]['patches']}
            self.assertEqual(changes['z/link']['why'], 'submodule')
            self.assertIn('+new', changes['src/a [b]/f.py']['diff'])
            self.assertEqual(source['files'][-1]['status'], 'removed')
            self.assertEqual({f['path'] for f in source['licenses']},
                             {'LICENSE', 'gone/COPYING', 'src/LICENSE', 'src/a [b]/NOTICE',
                              'tmp/LICENSE', 'review/NOTICE'})
            local_parents = [{k: v for k, v in c.items() if k != 'parents'} for c in commits]
            derived = dict(source)
            cache.read(derived, local_parents, changed)
            self.assertEqual(derived, source)
            # A long path list can split a directory from its ancestors.
            dirs = {'.', 'src', 'src/a [b]'}
            entries = list(cache.tree_entries(head, dirs))
            groups = [{'.': '.'}, {'src': 'src/'}, {'src/a [b]': 'src/a [b]/'}]
            with patch('datacollect.git_material._directory_groups', return_value=groups):
                self.assertEqual(list(cache.tree_entries(head, dirs)), entries)
            commits[-1]['parents']['nodes'][0]['oid'] = base
            with self.assertRaisesRegex(ValueError, 'parent evidence'):
                cache.read(source, commits, changed)

    def test_missing_pull_ref_does_not_cancel_peer_cache_warmup(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            local = root / 'upstream'
            subprocess.run(['git', 'init', '-q', str(local)], check=True)

            def git(*args):
                return subprocess.check_output(
                    ['git', '-c', 'user.name=Fixture', '-c', 'user.email=test@example.invalid',
                     '-c', 'commit.gpgsign=false', *args], cwd=local, text=True).strip()

            for number in (1, 3):
                git('commit', '--allow-empty', '-qm', str(number))
                git('update-ref', f'refs/pull/{number}/head', 'HEAD')
            cache = GitObjects(root, 'test/cache')
            cache.remote = local.as_uri()
            with self.assertRaisesRegex(ConnectionError, 'refs/pull/2/head'):
                cache.prefetch([1, 2, 3])
            self.assertEqual(cache.fetches, 2)
            self.assertEqual(cache.prefetch([1, 3]), 0)
            for number in (1, 3):
                self.assertEqual(cache.git('rev-parse', f'refs/cache/pull/{number}').decode().strip(),
                                 git('rev-parse', f'refs/pull/{number}/head'))

    def test_incomplete_or_swapped_object_cannot_supply_a_commit(self):
        cache = GitObjects(Path('.'), 'test/fixture')
        oid = 'a' * 40
        for response in [f'{oid} commit 12\nshort\n', f'{"b" * 40} commit 3\nabc\n']:
            with patch.object(cache, 'git', return_value=response.encode()), self.assertRaises(ValueError):
                list(cache._contents([oid], 'commit'))
