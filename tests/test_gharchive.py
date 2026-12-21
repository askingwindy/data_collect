"""Offline fixtures for hourly discovery, with no external services or credentials."""
from contextlib import redirect_stderr, redirect_stdout
import gzip
import io
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from pymysql import err

from datacollect.github_native import candidate
from datacollect.pipeline import manifest
from scripts import discover_gharchive as discovery
from scripts.discover_github import projects


def event(number, project='Org/Repo', action='merged', **pr):
    return dict(type='PullRequestEvent', public=True, repo=dict(name=project),
                payload=dict(action=action, number=number, pull_request=pr))


def archive(*items):
    return gzip.compress(b''.join((item if isinstance(item, bytes) else json.dumps(item).encode()) + b'\n'
                                  for item in items))


class ArchiveTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.out = self.root / 'lists'
        self.args = ['--local-dir', str(self.root), '--output-dir', str(self.out),
                     '--state', str(self.root / 'cursor.json')]
        self.db = self.enterContext(patch.object(discovery, 'Store')).return_value
        self.opener = self.enterContext(patch('datacollect.http_client.Opener'))
        self.opener.return_value.open.side_effect = AssertionError('Unexpected network call')

    def invoke(self, args, result=0):
        with redirect_stderr(io.StringIO()) as errors, redirect_stdout(io.StringIO()) as output:
            self.assertEqual(discovery.main(args), result, errors.getvalue())
        self.errors = errors.getvalue()
        return json.loads(output.getvalue().splitlines()[-1])['hourly_totals']

    def test_both_merge_signals_keep_small_and_unknown_changes_as_native_leads(self):
        recent = event(7, 'Z/Repo')
        recent['payload'] = dict(action='merged', pull_request=dict(number=7))
        push = dict(type='PushEvent', public=True, repo=dict(name='Fresh/Repo'))
        (self.root / '2025-10-06-0.json.gz').write_bytes(archive(
            recent, event(2), event(1, 'org/REPO', 'closed', merged=True, additions=1, deletions=1,
                                    changed_files=1, body='private archive text'),
            event(2, 'org/repo'), event(3, action='closed', merged=False), event(4, action='closed'),
            event(5, action='opened'), event(6, merged=False), dict(event(8), public=False),
            event(9, base=dict(repo=dict(fork=True))), event(10, 'org/tutorials'), event(11, 'org/malware'),
            push, dict(push, type='CreateEvent'), dict(push, type='ReleaseEvent')))
        counts = self.invoke(self.args)
        self.assertEqual((counts['pr'], counts['projects'], counts['duplicates']), (3, 3, 1))
        self.assertEqual(counts['unverified_closed'], 1)
        self.assertEqual(manifest(self.out / '2025-10-06-0.pr.csv'), [
            candidate('org/repo', number=1), candidate('org/repo', number=2), candidate('z/repo', number=7)])
        self.assertEqual(list(projects(self.out / '2025-10-06-0.projects.csv', {})),
                         ['fresh/repo', 'org/repo', 'z/repo'])
        self.db.register_group.assert_not_called()
        self.opener.assert_not_called()

    def test_incomplete_gzip_never_publishes_valid_peers_survive_bad_records_and_retry_only_holes(self):
        first = self.root / '2026-01-01-23.json.gz'
        middle = self.root / '2026-01-02-0.json.gz'
        last = self.root / '2026-01-02-1.json.gz'
        first.write_bytes(archive(event(1))[:-4])
        middle.write_bytes(archive(b'{', event(2), event(False), event(3)))
        last.write_bytes(archive(event(4)))
        args = self.args + ['--from', '2026-01-01-23', '--to', '2026-01-02-1']
        counts = self.invoke(args, 1)
        self.assertEqual((counts['failed_hours'], counts['invalid'], counts['completed_hours']), (2, 2, 1))
        self.assertIn('"line": 1', self.errors)
        self.assertFalse((self.out / '2026-01-01-23.pr.csv').exists())
        self.assertEqual(len(manifest(self.out / '2026-01-02-0.pr.csv')), 2)
        first.write_bytes(archive(event(1)))
        middle.write_bytes(archive(event(2), event(3)))
        counts = self.invoke(args)
        self.assertEqual((counts['completed_hours'], counts['skipped_hours']), (2, 1))
        self.assertEqual(self.invoke(args), {'skipped_hours': 3})
        (self.out / '2026-01-02-0.pr.csv').unlink()
        self.assertEqual(self.invoke(args)['completed_hours'], 1)
        (self.out / '2026-01-02-0.pr.csv').write_bytes(b'')
        (self.out / '2026-01-02-1.projects.csv').write_bytes(b'broken header\n')
        self.assertEqual(self.invoke(args)['completed_hours'], 2)
        with self.assertRaises(SystemExit), redirect_stderr(io.StringIO()):
            discovery.main(args + ['--register'])

    def test_failed_registration_retries_same_keys_without_blocking_other_groups(self):
        (self.root / '2026-01-02-0.json.gz').write_bytes(archive(
            event(2, 'z/repo'), event(1), *(event(n) for n in range(100, 0, -1))))
        args = self.args + ['--register']
        self.db.register_group.side_effect = [err.OperationalError(1205, 'lock wait'), [101], list(range(1, 101)), [101]]
        self.db.register.side_effect = [1, ValueError('row failed'), *range(3, 101)]
        counts = self.invoke(args, 1)
        self.assertEqual((counts['acknowledged'], counts['registration_errors']), (100, 1))
        self.assertIn('"native_key": "pull/2"', self.errors)
        self.assertEqual(self.invoke(args)['acknowledged'], 101)
        calls = [c.args[0] for c in self.db.register_group.call_args_list]
        self.assertEqual([len(rows) for rows in calls], [100, 1, 100, 1])
        self.assertEqual(calls[:2], calls[2:])
        self.assertEqual(calls[1], [candidate('z/repo', number=2)])
        self.assertEqual(self.invoke(args), {'skipped_hours': 1})

    def test_download_uses_public_utc_hour_and_streams_through_http_client(self):
        data = archive(event(42))
        stream = io.BytesIO(data)
        stream.headers = {'Content-Length': str(len(data))}
        stream.size = len(data)
        self.opener.return_value.open.side_effect = [stream]
        counts = self.invoke(['--from', '2026-01-02-5', '--to', '2026-01-02-5',
                              '--output-dir', str(self.out)])
        self.assertEqual(counts['pr'], 1)
        self.assertEqual(self.opener.return_value.open.call_args.args[0].full_url,
                         'https://data.gharchive.org/2026-01-02-5.json.gz')

    def test_remote_bad_line_is_reported_without_downloading_good_peers_again(self):
        data = archive(b'{', event(42))
        stream = io.BytesIO(data)
        stream.headers = {'Content-Length': str(len(data))}
        stream.size = len(data)
        self.opener.return_value.open.side_effect = [stream]
        args = ['--from', '2026-01-02-5', '--to', '2026-01-02-5', *self.args[2:]]
        counts = self.invoke(args)
        self.assertEqual((counts['pr'], counts['invalid'], counts['completed_hours']), (1, 1, 1))
        self.assertIn('"line": 1', self.errors)
        self.assertEqual(self.invoke(args), {'skipped_hours': 1, 'previously_excluded_lines': 1})
        self.opener.return_value.open.assert_called_once()
