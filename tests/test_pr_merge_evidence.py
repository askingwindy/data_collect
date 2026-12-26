"""Real Git merges in a temporary repository; no network or database."""
import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from datacollect.assembly import MissingPRFile, build
from datacollect.git_material import GitObjects
from tests.assembly_fixtures import material, row_for


class MergeEvidenceTests(unittest.TestCase):
    def test_internal_merge_import_paths_do_not_reach_public_body_or_metadata(self):
        data = material('pr')
        commit = data['commits'][0]
        commit['second_parent'] = 'b' * 40
        expected, _ = build(row_for(data), json.dumps(data).encode())
        sync = dict(path='assets/icon@1x.png', diff='', status='added', merge_parent_sync=commit['second_parent'])
        commit['patches'].append(sync)
        for path in ('assets/icon@1x.png', 'assets/icon@2x-1.png', 'assets/user@example.invalid'):
            sync['path'] = path
            body, note = build(row_for(data), json.dumps(data).encode())
            self.assertEqual(body, expected)
            self.assertNotIn(path, json.dumps(note))
        data['review_comments'] = [dict(body='Review this file', author='member', created_at='2020-01-01',
                                        path=sync['path'], originalCommit=dict(oid=data['sha']), diff_hunk='')]
        with self.assertRaisesRegex(ValueError, 'Private file path'):
            build(row_for(data), json.dumps(data).encode())
        data['review_comments'] = []
        for invalid in ('../bad', '/absolute', 'assets/./bad', 'assets/bad\nname'):
            sync['path'] = invalid
            with self.assertRaisesRegex(ValueError, 'invalid relative file path'):
                build(row_for(data), json.dumps(data).encode())
        sync['path'] = 'assets/icon@1x.png'
        sync['diff'] = '+not a sync'
        with self.assertRaisesRegex(ValueError, 'Invalid imported merge path evidence'):
            build(row_for(data), json.dumps(data).encode())
        sync['diff'] = ''
        sync['path'] = data['files'][0]['path']
        with self.assertRaisesRegex(ValueError, 'Duplicate file patch within a commit'):
            build(row_for(data), json.dumps(data).encode())
        sync['path'] = 'assets/plain.png'
        # Existing non-second-parent evidence (e.g., an octopus merge) keeps
        # its old handling, including its ordinary privacy path check.
        sync['merge_parent_sync'] = 'c' * 40
        self.assertEqual(build(row_for(data), json.dumps(data).encode())[0], expected)
        sync['path'] = 'assets/icon@1x.png'
        with self.assertRaisesRegex(ValueError, 'Private file path'):
            build(row_for(data), json.dumps(data).encode())
        sync['path'] = 'assets/plain.png'
        del commit['second_parent']
        self.assertEqual(build(row_for(data), json.dumps(data).encode())[0], expected)
        sync['path'] = 'assets/icon@1x.png'
        with self.assertRaisesRegex(ValueError, 'Private file path'):
            build(row_for(data), json.dumps(data).encode())
        del sync['merge_parent_sync']
        with self.assertRaisesRegex(ValueError, 'Private file path'):
            build(row_for(data), json.dumps(data).encode())

    @patch.dict('os.environ', GIT_ALLOW_PROTOCOL='file')
    def test_pre_merge_change_already_present_on_both_parents_keeps_its_patch(self):
        with TemporaryDirectory() as temp:
            local = Path(temp)

            def git(*args):
                return subprocess.check_output(
                    ['git', '-c', 'user.name=Fixture', '-c', 'user.email=test@example.invalid',
                     '-c', 'commit.gpgsign=false', *args], cwd=local, text=True).strip()

            def commit(message, files):
                for path, value in files.items():
                    (local / path).write_text(value)
                git('add', '.')
                git('commit', '-qm', message)
                return git('rev-parse', 'HEAD')

            git('init', '-qb', 'main')
            base = commit('base', {'LICENSE': 'fixture terms\n', 'a.py': 'a = 0\n', 'b.py': 'b = 0\n'})
            git('switch', '-qc', 'feature')
            first = commit('local change', {'a.py': 'a = 1\n'})
            feature = commit('independent change', {'b.py': 'b = 2\n'})
            git('switch', '-q', 'main')
            earlier = commit('unrelated upstream work', {'c.py': 'c = 3\n'})
            git('switch', '-q', 'feature')
            git('merge', '-q', '--no-ff', '-m', 'first merge', 'main')
            merge = git('rev-parse', 'HEAD')
            git('switch', '-q', 'main')
            upstream = commit('same change upstream', {'a.py': 'a = 1\n'})
            git('switch', '-q', 'feature')
            git('merge', '-q', '--no-ff', '-m', 'merge upstream', 'main')
            head = git('rev-parse', 'HEAD')
            self.assertEqual(git('diff', '--name-only', upstream, head), 'b.py')
            cache = GitObjects(local, 'demo/cache')
            cache.root = local / '.git'
            data = material('pr', sha=head)
            commits = [dict(oid=oid, parents=dict(nodes=[dict(oid=parent)]), message='change')
                       for oid, parent in ((first, base), (feature, first), (merge, feature), (head, merge))]
            cache.read(data, commits, [dict(path='b.py', changeType='MODIFIED')])
            row, raw = row_for(data), json.dumps(data).encode()
            with self.assertRaises(MissingPRFile):
                build(row, raw)
            proof = cache.restore_evidence(data)
            self.assertEqual(proof['base'], upstream)
            self.assertEqual(data['commits'][2]['second_parent'], earlier)
            self.assertEqual(proof['restored'], {'a.py': dict(mode='100644', blob=git('rev-parse', 'HEAD:a.py'))})
            row['boundary_note'] = json.dumps({'upstream_restore': proof})
            text, note = build(row, raw)
            self.assertEqual(note['retained_patches'], [[first, 'a.py'], [feature, 'b.py']])
            self.assertIn('+a = 1', text)
            self.assertNotIn('+c = 3', text)
            self.assertEqual([p['path'] for p in note['assembly']['parts'] if p['role'] == 'post-file'], ['b.py'])
            with self.assertRaisesRegex(ValueError, 'ancestry'):
                cache.restore_evidence(dict(data, commits=[data['commits'][0], *data['commits'][2:]]))
            with patch.dict(data['commits'][2], second_parent=upstream):
                with self.assertRaisesRegex(ValueError, 'ancestry'):
                    cache.restore_evidence(data)
            data['commits'][0]['patches'][0]['after'] = 'f' * 40
            with self.assertRaisesRegex(ValueError, 'final patch'):
                cache.restore_evidence(data)

    @patch.dict('os.environ', GIT_ALLOW_PROTOCOL='file')
    def test_later_commit_restores_upstream_after_conflict_without_losing_rounds(self):
        with TemporaryDirectory() as temp:
            local = Path(temp)

            def git(*args, expected=0):
                result = subprocess.run(
                    ['git', '-c', 'user.name=Fixture', '-c', 'user.email=test@example.invalid',
                     '-c', 'commit.gpgsign=false', *args], cwd=local, capture_output=True, text=True)
                self.assertEqual(result.returncode, expected, result.stderr)
                return result.stdout.strip()

            def commit(message, value):
                (local / 'a.py').write_text(f'a = {value}\n')
                git('add', '.')
                git('commit', '-qm', message)
                return git('rev-parse', 'HEAD')

            git('init', '-qb', 'main')
            (local / 'LICENSE').write_text('fixture terms\n')
            (local / 'b.py').write_text('b = 0\n')
            base = commit('base', 0)
            git('switch', '-qc', 'feature')
            (local / 'b.py').write_text('b = 1\n')
            feature = commit('feature', 1)
            git('switch', '-q', 'main')
            upstream = commit('upstream', 2)
            git('switch', '-q', 'feature')
            git('merge', '--no-ff', 'main', expected=1)
            merge = commit('resolve', 3)
            (local / 'b.py').write_text('b = 2\n')
            head = commit('restore upstream', 2)
            self.assertEqual(git('diff', '--name-only', upstream, head), 'b.py')
            cache = GitObjects(local, 'demo/cache')
            cache.root = local / '.git'
            cache.remote = local.as_uri()
            data = material('pr', sha=head)
            commits = [dict(oid=oid, parents=dict(nodes=[dict(oid=parent)]), message=message)
                       for oid, parent, message in [(feature, base, 'feature'), (merge, feature, 'resolve'),
                                                    (head, merge, 'restore upstream')]]
            data['review_comments'] = [dict(body='Keep upstream behavior.', author='member',
                                            created_at='2020-01-01', path='a.py',
                                            originalCommit=dict(oid=merge), diff_hunk='+a = 3')]
            cache.read(data, commits, [dict(path='b.py', changeType='MODIFIED')])
            raw = json.dumps(data).encode()
            row = row_for(data)
            with self.assertRaises(MissingPRFile):
                build(row, raw)
            proof = cache.restore_evidence(data)
            self.assertEqual((proof['head'], proof['base']), (head, upstream))
            self.assertEqual(proof['changes'], {'b.py': 'modified'})
            self.assertEqual(proof['restored']['a.py']['blob'], git('rev-parse', 'HEAD:a.py'))
            row['boundary_note'] = json.dumps({'upstream_restore': proof})
            text, note = build(row, raw)
            for oid in (feature, merge, head):
                self.assertIn([oid, 'a.py'], note['retained_patches'])
            self.assertIn('+a = 3', text)
            self.assertIn('+a = 2', text)
            self.assertEqual(text.count('Keep upstream behavior.'), 1)
            self.assertLess(text.index('Keep upstream behavior.'), text.index('restore upstream'))
            self.assertEqual([p['path'] for p in note['assembly']['parts'] if p['role'] == 'post-file'], ['b.py'])
            proof['restored']['a.py']['blob'] = 'f' * 40
            row['boundary_note'] = json.dumps({'upstream_restore': proof})
            with self.assertRaises(ValueError):
                build(row, raw)
            # Equal path counts cannot authenticate a different net change.
            data['files'][0]['path'] = 'a.py'
            with self.assertRaisesRegex(ValueError, 'net change inventory'):
                cache.restore_evidence(data)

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
