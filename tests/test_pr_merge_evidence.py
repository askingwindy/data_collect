"""Real Git merges in a temporary repository; no network or database."""
import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from datacollect.assembly import build
from datacollect.git_material import GitObjects
from tests.assembly_fixtures import material, row_for


class MergeEvidenceTests(unittest.TestCase):
    def test_second_parent_change_discarded_only_for_verified_full_merge_diff(self):
        data = material('pr')
        data['merge_sha'] = data['sha']
        last = data['commits'][0]
        last.update(parent='c' * 40, second_parent='b' * 40)
        earlier = dict(last['patches'][0], path='discarded.py', before='d' * 40, after='e' * 40)
        data['commits'].insert(0, dict(sha='b' * 40, message='Earlier work', patches=[earlier]))

        def render():
            return build(row_for(data), json.dumps(data).encode())

        self.assertIn(['b' * 40, 'discarded.py'], render()[1]['retained_patches'])
        last['second_parent'] = 'd' * 40
        with self.assertRaisesRegex(ValueError, 'Missing PR file'):
            render()
        last['second_parent'] = 'b' * 40
        last['patches'].append(dict(earlier))
        with self.assertRaisesRegex(ValueError, 'Missing PR file'):
            render()

    def test_parent_import_is_not_pr_change_but_conflict_resolution_is(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            local = root / 'fixture'
            local.mkdir()

            def git(*args, allow_conflict=False):
                r = subprocess.run(
                    ['git', '-c', 'user.name=Fixture', '-c', 'user.email=test@example.invalid',
                     '-c', 'commit.gpgsign=false', *args], cwd=local, capture_output=True, text=True,
                    check=not allow_conflict,
                )
                if allow_conflict:
                    self.assertEqual(r.returncode, 1)
                return r.stdout.strip()

            def record(message, files):
                for path, content in files.items():
                    (local / path).write_text(content)
                git('add', '.')
                git('commit', '-qm', message)
                return git('rev-parse', 'HEAD')

            git('init', '-qb', 'main')
            base = record('base', {'LICENSE': 'fixture terms\n', 'a.py': 'a = 0\n'})
            git('switch', '-qc', 'feature')
            feature = record('feature', {'a.py': 'a = 1\n'})
            git('switch', '-q', 'main')
            upstream = record('upstream', {'a.py': 'a = 2\n', 'only_main.py': 'sync = 1\n'})
            git('switch', '-q', 'feature')
            git('merge', '--no-ff', 'main', allow_conflict=True)
            head = record('resolve', {'a.py': 'a = 3\n'})
            cache = GitObjects(root, 'demo/cache')
            cache.remote = local.as_uri()

            data = material('pr', sha=head)
            commits = [
                dict(oid=feature, parents=dict(nodes=[dict(oid=base)]), message='feature'),
                dict(oid=head, parents=dict(nodes=[dict(oid=feature)]), message='resolve'),
            ]
            changed = [dict(path='a.py', changeType='MODIFIED')]
            self.assertEqual(git('diff', '--name-only', upstream, head), 'a.py')
            with patch.object(cache, 'tree_entries', wraps=cache.tree_entries) as inventory:
                cache.read(data, commits, changed)
            inventory.assert_called_once_with(head, {'.'})
            self.assertEqual([e['path'] for e in data['licenses']], ['LICENSE'])
            self.assertEqual(data['commits'][-1]['second_parent'], upstream)
            merge = {p['path']: p for p in data['commits'][-1]['patches']}
            self.assertEqual(merge['only_main.py']['merge_parent_sync'], upstream)
            self.assertEqual(merge['only_main.py']['diff'], '')
            self.assertNotIn('merge_parent_sync', merge['a.py'])
            data['review_comments'] = [dict(body='Context still retained.', author='member',
                                            created_at='2020-01-01', path='only_main.py',
                                            originalCommit=dict(oid=head), diff_hunk='+sync = 1')]
            body, note = build(row_for(data), json.dumps(data).encode())
            self.assertIn('+a = 3', body)
            self.assertIn('Context still retained.', body)
            self.assertNotIn('+sync = 1', body)
            self.assertEqual(note['assembly']['change_kinds'], {'tiny': 2})

            # Real retained paths still need valid HEAD evidence.
            data['files'][0]['blob'] = 'f' * 40
            with self.assertRaisesRegex(ValueError, 'Patch and HEAD inventory disagree'):
                build(row_for(data), json.dumps(data).encode())
            commits[1]['parents']['nodes'][0]['oid'] = base
            with self.assertRaisesRegex(ValueError, 'parent evidence disagrees'):
                cache.read(data, commits, changed)
