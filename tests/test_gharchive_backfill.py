"""Offline unit tests for two-stage GH Archive reverse whitelist backfill."""
from contextlib import redirect_stderr, redirect_stdout
from datetime import date
import gzip
import io
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from datacollect.gharchive import scan_hour
from datacollect.github_native import candidate
from datacollect.pipeline import manifest
from scripts import discover_gharchive as discovery
from scripts import mining_daemon as daemon


def _archive(*items):
    return gzip.compress(b''.join(
        (item if isinstance(item, bytes) else json.dumps(item).encode()) + b'\n'
        for item in items
    ))


def _pr_event(number, project='Org/Repo', action='merged', actor='human', **pr):
    return dict(
        type='PullRequestEvent',
        public=True,
        actor=dict(login=actor),
        repo=dict(name=project),
        payload=dict(action=action, number=number, pull_request=pr),
    )


class WhitelistAndFilterTests(unittest.TestCase):
    def test_whitelist_filters_non_whitelisted_and_counts(self):
        data = _archive(
            _pr_event(1, 'Allowed/Repo', action='merged'),
            _pr_event(2, 'Other/Repo', action='merged'),
            dict(type='PushEvent', public=True, repo=dict(name='Other/Repo')),
            dict(type='PushEvent', public=True, repo=dict(name='Allowed/Repo')),
        )
        errors = []
        projects, pulls, counts = scan_hour(
            io.BytesIO(data),
            lambda line, msg: errors.append((line, msg)),
            whitelist=frozenset({'allowed/repo'}),
        )
        self.assertEqual(errors, [])
        self.assertEqual(projects, {'allowed/repo'})
        self.assertEqual(dict(pulls), {'allowed/repo': {1}})
        self.assertEqual(counts['not_in_whitelist'], 2)
        self.assertEqual(counts['pr'], 1)

    def test_full_2024_payload_filters_over_limit_and_bots_but_keeps_human_and_one_line(self):
        data = _archive(
            # Over-limit commits (> 250) -> dropped
            _pr_event(1, commits=251, changed_files=5, user=dict(login='alice'), title='big'),
            # Over-limit changed_files (> 3000) -> dropped
            _pr_event(2, commits=3, changed_files=3001, user=dict(login='alice'), title='huge'),
            # Boundary values (250 commits, 3000 changed_files) -> KEPT
            _pr_event(3, commits=250, changed_files=3000, user=dict(login='alice'), title='at limit'),
            # Dependency bot author -> dropped
            _pr_event(4, commits=1, changed_files=2, user=dict(login='dependabot[bot]'), title='Bump foo'),
            # Renovate bot author -> dropped
            _pr_event(5, commits=1, changed_files=2, user=dict(login='renovate[bot]'), title='Update dep'),
            # Generic bot author with bump title -> dropped
            _pr_event(6, commits=1, changed_files=2, user=dict(login='my-org-bot'),
                      title='chore(deps): bump lodash from 4.17.20 to 4.17.21'),
            # Merge-bot actor merging human PR -> KEPT (NEVER inspect event.actor)
            _pr_event(7, actor='bors[bot]', commits=2, changed_files=3,
                      user=dict(login='real-human'), title='fix parser edge case'),
            # 1-line edit PR -> KEPT (NEVER filter on small additions + deletions)
            _pr_event(8, commits=1, changed_files=1, additions=1, deletions=0,
                      user=dict(login='bob'), title='fix boundary check in big file'),
        )
        errors = []
        _, pulls, counts = scan_hour(
            io.BytesIO(data),
            lambda line, msg: errors.append((line, msg)),
            filter_invalid=True,
        )
        self.assertEqual(errors, [])
        self.assertEqual(counts['over_limit'], 2)
        self.assertEqual(counts['bot_pr'], 3)
        self.assertEqual(sorted(pulls['org/repo']), [3, 7, 8])

    def test_2026_slim_payload_kept_with_filter_invalid(self):
        slim = dict(
            type='PullRequestEvent',
            public=True,
            actor=dict(login='mergify[bot]'),
            repo=dict(name='Org/Repo'),
            payload=dict(
                action='merged',
                number=42,
                pull_request=dict(
                    base=dict(ref='main', sha='a' * 40),
                    head=dict(ref='feat', sha='b' * 40),
                    id=1,
                    number=42,
                    url='https://api.github.com/repos/Org/Repo/pulls/42',
                ),
            ),
        )
        errors = []
        _, pulls, counts = scan_hour(
            io.BytesIO(_archive(slim)),
            lambda line, msg: errors.append((line, msg)),
            filter_invalid=True,
        )
        self.assertEqual(errors, [])
        self.assertEqual(dict(pulls), {'org/repo': {42}})
        self.assertEqual(counts['over_limit'], 0)
        self.assertEqual(counts['bot_pr'], 0)


class DiscoverReverseWorkersTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.out = self.root / 'out'
        self.state = self.root / 'cursor.json'
        self.opener = self.enterContext(patch('datacollect.http_client.Opener'))
        self.opener.return_value.open.side_effect = AssertionError('Unexpected network call')

    def test_reverse_multiprocess_filter_invalid_and_checkpoint_resume(self):
        (self.root / '2026-01-01-0.json.gz').write_bytes(_archive(
            _pr_event(10, commits=300, user=dict(login='alice'), title='too many commits'),
            _pr_event(11, commits=1, user=dict(login='alice'), title='keep me'),
        ))
        (self.root / '2026-01-01-1.json.gz').write_bytes(_archive(
            _pr_event(20, commits=1, user=dict(login='dependabot[bot]'), title='bump x'),
            _pr_event(21, commits=1, user=dict(login='bob'), title='keep me too'),
        ))
        (self.root / '2026-01-01-2.json.gz').write_bytes(_archive(
            _pr_event(30, commits=1, user=dict(login='carol'), title='newest'),
        ))

        order = [stamp.hour for stamp, _ in discovery.hours(type('A', (), dict(
            local_dir=self.root, start='2026-01-01-0', end='2026-01-01-2', reverse=True,
        ))())]
        self.assertEqual(order, [2, 1, 0])

        args = [
            '--local-dir', str(self.root),
            '--from', '2026-01-01-0', '--to', '2026-01-01-2',
            '--reverse', '--workers', '2', '--filter-invalid',
            '--output-dir', str(self.out),
            '--state', str(self.state),
        ]
        with redirect_stdout(io.StringIO()) as out, redirect_stderr(io.StringIO()) as err:
            rc = discovery.main(args)
        self.assertEqual(rc, 0, err.getvalue())
        summary = json.loads(out.getvalue().splitlines()[-1])['hourly_totals']
        self.assertEqual(summary['completed_hours'], 3)
        self.assertEqual(summary['over_limit'], 1)
        self.assertEqual(summary['bot_pr'], 1)
        self.assertEqual(manifest(self.out / '2026-01-01-0.pr.csv'), [candidate('org/repo', number=11)])
        self.assertEqual(manifest(self.out / '2026-01-01-1.pr.csv'), [candidate('org/repo', number=21)])
        self.assertEqual(manifest(self.out / '2026-01-01-2.pr.csv'), [candidate('org/repo', number=30)])

        # Second run resumes cleanly from checkpoint and skips all completed hours.
        with redirect_stdout(io.StringIO()) as out2, redirect_stderr(io.StringIO()) as err2:
            rc2 = discovery.main(args)
        self.assertEqual(rc2, 0, err2.getvalue())
        summary2 = json.loads(out2.getvalue().splitlines()[-1])['hourly_totals']
        self.assertEqual(summary2, {'skipped_hours': 3})


class MiningDaemonPhaseTests(unittest.TestCase):
    def test_select_mining_phase(self):
        self.assertEqual(daemon.select_mining_phase(100, 0), 'dual_track')
        self.assertEqual(daemon.select_mining_phase(99, 100), 'track2a_repo_expand')
        self.assertEqual(daemon.select_mining_phase(100, 100), 'track1_gharchive_backfill')
        self.assertEqual(daemon.select_mining_phase(250, 100), 'track1_gharchive_backfill')

    def test_next_backfill_chunk_walks_backward_and_stops(self):
        backfill_from = date(2026, 1, 1)
        c1 = daemon.next_backfill_chunk(date(2026, 1, 10), backfill_from, 7)
        self.assertEqual(c1, (date(2026, 1, 4), date(2026, 1, 10)))

        c2 = daemon.next_backfill_chunk(date(2026, 1, 3), backfill_from, 7)
        self.assertEqual(c2, (date(2026, 1, 1), date(2026, 1, 3)))

        c3 = daemon.next_backfill_chunk(date(2025, 12, 31), backfill_from, 7)
        self.assertIsNone(c3)


if __name__ == '__main__':
    unittest.main()
