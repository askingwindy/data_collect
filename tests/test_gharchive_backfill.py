"""Offline unit tests for two-stage GH Archive reverse whitelist backfill."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import redirect_stderr, redirect_stdout
from datetime import date, timedelta
import gzip
import io
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import threading
import unittest
from unittest.mock import MagicMock, patch
import urllib.error

from datacollect import github_auth
from datacollect.gharchive import scan_hour
from datacollect.github_native import REPO_BATCH, candidate
from datacollect.http_client import HostDeferred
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
            # Over-limit commits (> 1000) -> dropped
            _pr_event(1, commits=1001, changed_files=5, user=dict(login='alice'), title='big'),
            # Over-limit changed_files (> 3000) -> dropped
            _pr_event(2, commits=3, changed_files=3001, user=dict(login='alice'), title='huge'),
            # Boundary values (1000 commits, 3000 changed_files) -> KEPT
            _pr_event(3, commits=1000, changed_files=3000, user=dict(login='alice'), title='at limit'),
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
            _pr_event(10, commits=300, user=dict(login='alice'), title='keep expanded commit range'),
            _pr_event(11, commits=1, user=dict(login='alice'), title='keep me'),
            _pr_event(12, commits=1001, user=dict(login='alice'), title='too many commits'),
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
        self.assertEqual(manifest(self.out / '2026-01-01-0.pr.csv'),
                         [candidate('org/repo', number=n) for n in (10, 11)])
        self.assertEqual(manifest(self.out / '2026-01-01-1.pr.csv'), [candidate('org/repo', number=21)])
        self.assertEqual(manifest(self.out / '2026-01-01-2.pr.csv'), [candidate('org/repo', number=30)])

        # Second run resumes cleanly from checkpoint and skips all completed hours.
        with redirect_stdout(io.StringIO()) as out2, redirect_stderr(io.StringIO()) as err2:
            rc2 = discovery.main(args)
        self.assertEqual(rc2, 0, err2.getvalue())
        summary2 = json.loads(out2.getvalue().splitlines()[-1])['hourly_totals']
        self.assertEqual(summary2, {'skipped_hours': 3})


class Track1RecoveryTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.path = self.root / 'track1-gharchive.state.json'
        self.log = self.root / 'daemon.jsonl'
        self.day = date(2025, 5, 28)
        self.cursor = daemon.load_track1_cursor(self.root / 'cursor.json', self.day, self.day)
        self.projects = {'org/repo'}
        self.db = self.enterContext(patch.object(discovery, 'Store')).return_value
        self.enterContext(patch.object(discovery, 'load_db_whitelist', side_effect=lambda _: self.projects))
        self.read = self.enterContext(patch.object(discovery, 'read_hour', side_effect=self.read_hour))
        self.register = self.enterContext(patch.object(discovery, 'register_page',
                                                       side_effect=lambda db, rows, errors: rows))

    def read_hour(self, hour, path, on_error, **kwargs):
        return scan_hour(io.BytesIO(_archive(_pr_event(int(hour[-2:].strip('-')) + 1),
                                             _pr_event(88, project='added/repo'))), on_error, **kwargs)

    def run_scan(self, expand=False, workers=1, expected=0, *, first=None, rolling_days=None):
        args = ['--from', str(first or self.day), '--to', str(self.day), '--register', '--filter-invalid',
                '--whitelist-db', '--state', str(self.path), '--workers', str(workers),
                '--coverage-projects', str(self.root / 'track1-projects.json')]
        if rolling_days is not None:
            args.extend(['--reverse', '--rolling-days', str(rolling_days)])
        if expand:
            args.append('--expand-history')
        with patch.object(discovery, 'ProcessPoolExecutor', ThreadPoolExecutor), \
                redirect_stdout(io.StringIO()) as out, redirect_stderr(io.StringIO()) as err:
            self.assertEqual(discovery.main(args), expected, err.getvalue())
        return json.loads(out.getvalue().splitlines()[-1])['hourly_totals']

    def plan_chunk(self, size, expand=False):
        return daemon.track1_chunk(self.cursor, json.loads(self.path.read_text()), size,
                                   self.day, self.day, 7, expand)

    def test_rolling_pool_starts_older_week_while_newest_hour_is_still_running(self):
        first = self.day - timedelta(days=7)
        state, _ = daemon.prepare_track1(self.root, self.cursor, self.projects)
        full = (1 << 24) - 1
        state['days'] = {str(self.day - timedelta(days=i)): full for i in range(7)}
        state['days'][str(self.day)] = (1 << 18) - 1
        state['track1'].update(completed_hours=162, legacy_hours=162)
        self.path.write_text(json.dumps(state))
        older_started = threading.Event()
        newest = f'{self.day}-23'

        def delayed(hour, *args, **kwargs):
            if hour == newest:
                self.assertTrue(older_started.wait(5), 'pool drained at week boundary')
            if hour == f'{first}-23':
                older_started.set()
            return self.read_hour(hour, *args, **kwargs)

        self.read.side_effect = delayed
        wait_for_futures = discovery.wait

        def bounded_wait(futures, **kwargs):
            self.assertLessEqual(len(futures), 4)  # At most twice the worker count.
            return wait_for_futures(futures, **kwargs)

        with patch.object(discovery, 'wait', bounded_wait):
            totals = self.run_scan(first=first, rolling_days=7, workers=2)
        expected = [f'{self.day}-{h}' for h in range(18, 24)] + [f'{first}-{h}' for h in range(24)]
        self.assertCountEqual([c.args[0] for c in self.read.call_args_list], expected)
        self.assertEqual((totals['completed_hours'], totals['skipped_hours']), (30, 162))
        state = json.loads(self.path.read_text())
        self.assertEqual(state['track1']['completed_hours'], 192)
        self.assertEqual(state['track1']['rescanned_hours'], 0)
        self.assertEqual(state['coverage'], {'1': {str(first): full, str(self.day): full ^ ((1 << 18) - 1)}})

    def test_rolling_restart_skips_failures_and_completed_hours_across_days(self):
        first = self.day - timedelta(days=1)
        state, size = daemon.prepare_track1(self.root, self.cursor, self.projects)
        failures = {f'{self.day}-22': dict(error='DNS', attempts=1, acknowledged=2, pr=3),
                    f'{self.day}-21': dict(error='EOF', deferred=True, attempts=2)}
        state['failed'] = failures
        state['days'] = {str(self.day): (1 << 21) - 1}
        state['track1'].update(completed_hours=21, legacy_hours=21)
        self.path.write_text(json.dumps(state))
        self.cursor['chunk_retries'] = {f'{first}..{self.day}': 1}
        bounds = (size, first, self.day, 1, False)
        self.assertIsNotNone(daemon.track1_chunk(self.cursor, state, *bounds, rolling=True))
        self.assertEqual(self.cursor['next_end_date'], str(self.day))

        def interrupt(hour, *args, **kwargs):
            if hour == f'{first}-22':
                raise KeyboardInterrupt
            return self.read_hour(hour, *args, **kwargs)

        self.read.side_effect = interrupt
        with self.assertRaises(KeyboardInterrupt):
            self.run_scan(first=first, rolling_days=1)
        self.assertEqual([c.args[0] for c in self.read.call_args_list],
                         [f'{self.day}-23', f'{first}-23', f'{first}-22'])
        state = json.loads(self.path.read_text())
        self.assertIsNotNone(daemon.track1_chunk(self.cursor, state, *bounds, rolling=True))
        self.assertEqual(self.cursor['next_end_date'], str(first))
        self.assertEqual((self.cursor['deferred_hours'], self.cursor['pending_acknowledged']), (2, 2))
        self.read.reset_mock()
        self.read.side_effect = self.read_hour
        totals = self.run_scan(first=first, rolling_days=1)
        self.assertEqual([c.args[0] for c in self.read.call_args_list], [f'{first}-{h}' for h in reversed(range(23))])
        self.assertEqual((totals['deferred_hours'], totals['skipped_hours'], totals['completed_hours']), (2, 23, 23))
        state = json.loads(self.path.read_text())
        self.assertEqual(state['failed'], failures)
        self.assertIsNone(daemon.track1_chunk(self.cursor, state, *bounds, rolling=True))
        self.assertFalse(self.cursor['exhausted'])
        self.assertEqual((self.cursor['completed_hours'], self.cursor['total_acknowledged']), (46, 25))
        self.assertEqual((self.cursor['unconfirmed_hours'], self.cursor['rescanned_hours']), (21, 0))

    def test_rolling_pauses_sustained_outage_and_preserves_evidence_on_resume(self):
        first = self.day - timedelta(days=1)
        daemon.prepare_track1(self.root, self.cursor, self.projects)
        self.read.side_effect = OSError('offline')
        totals = self.run_scan(first=first, rolling_days=1, expected=1)
        self.assertEqual((totals['outage'], totals['failed_hours'], self.read.call_count), (1, 24, 24))
        failures = json.loads(self.path.read_text())['failed']
        self.read.reset_mock()
        self.read.side_effect = self.read_hour
        totals = self.run_scan(first=first, rolling_days=1)
        self.assertEqual((totals['deferred_hours'], totals['completed_hours']), (24, 24))
        self.assertEqual(json.loads(self.path.read_text())['failed'], failures)
        self.assertTrue(all(c.args[0].startswith(str(first)) for c in self.read.call_args_list))

    def test_rolling_progress_closes_out_of_order_windows_only_once(self):
        middle = self.day - timedelta(days=1)
        first = middle - timedelta(days=1)
        full = (1 << 24) - 1
        state, size = daemon.prepare_track1(self.root, self.cursor, self.projects)
        state['days'] = {str(first): full, str(middle): full ^ 3, str(self.day): full}
        state['coverage'] = {'1': state['days'].copy()}
        state['track1']['completed_hours'] = 70
        state['failed'] = {f'{middle}-0': dict(error='EOF', attempts=1)}
        bounds = (state, size, first, self.day, 2)
        self.assertEqual(daemon.rolling_progress(self.cursor, *bounds), (middle, self.day))
        self.assertEqual((self.cursor['next_end_date'], self.cursor['completed_chunks']), (str(middle), 0))
        state['days'][str(middle)] = state['coverage']['1'][str(middle)] = full ^ 1
        state['track1']['completed_hours'] += 1
        for _ in range(2):
            self.cursor = json.loads(json.dumps(self.cursor))
            self.assertIsNone(daemon.rolling_progress(self.cursor, *bounds))
            self.assertEqual(self.cursor['completed_chunks'], 1)
            self.assertEqual(self.cursor['partial_chunks'], [dict(chunk=f'{middle}..{self.day}', failed_hours=1)])
            self.assertEqual(self.cursor['next_end_date'], str(first - timedelta(days=1)))
            self.assertEqual(self.cursor['deferred_hours'], 1)
            self.assertFalse(self.cursor['exhausted'])

    def test_rolling_summary_requires_complete_accounting_unless_stopped(self):
        report = dict(from_date=str(self.day), to_date=str(self.day), rc=1, completed_hours=15,
                      skipped_hours=5, deferred_hours=3, failed_hours=1, outage=False)
        self.assertFalse(daemon.finish_rolling_scan(report, False))
        report['completed_hours'] -= 1
        self.assertFalse(daemon.finish_rolling_scan(report, True))
        self.assertTrue(daemon.finish_rolling_scan(report, False))
        self.assertEqual(report['pause_reason'], 'incomplete_child_report')

    def test_rolling_rejects_expansion_before_fetch(self):
        daemon.prepare_track1(self.root, self.cursor, self.projects)
        with self.assertRaises(SystemExit) as raised:
            self.run_scan(expand=True, rolling_days=7)
        self.assertEqual(raised.exception.code, 2)
        self.read.assert_not_called()

    def test_rolling_reconnects_before_new_hour_without_replaying_failed_write(self):
        daemon.prepare_track1(self.root, self.cursor, self.projects)
        self.db.conn.ping.side_effect = [None, discovery.MySQLError('stale')] + [None] * 22
        seen = []

        def publish(store, rows, errors):
            seen.append(rows[0]['native_key'])
            if len(seen) == 1:
                raise discovery.MySQLError('write interrupted')
            return rows

        self.register.side_effect = publish
        totals = self.run_scan(rolling_days=7, expected=1)
        self.db.conn.connect.assert_called_once_with()
        self.assertEqual((len(seen), len(set(seen))), (24, 24))
        self.assertEqual((totals['failed_hours'], totals['completed_hours']), (1, 23))
        failures = json.loads(self.path.read_text())['failed']
        self.assertEqual(failures[f'{self.day}-23']['attempts'], 1)

    def test_rolling_parent_streams_window_and_hour_reports(self):
        hour = f'{self.day}-1'
        entries = [dict(rolling_window=str(self.day), first_pending=hour),
                   dict(hour=hour, error='bad line', line=2),
                   dict(hour=hour, complete=True),
                   dict(hour=f'{self.day}-0', error='connection lost'),
                   dict(hourly_totals=dict(failed_hours=1, completed_hours=1, skipped_hours=22))]
        recorded = []
        with patch.object(daemon.subprocess, 'Popen') as start:
            child = start.return_value
            child.returncode = 1
            child.stdout = io.StringIO(''.join(json.dumps(r) + '\n' for r in entries))
            report = daemon.run_track1_backfill_chunk(
                self.root, (1,), self.day, self.day, 40, {}, self.log,
                rolling_days=7, progress=recorded.append)
            child.communicate.assert_not_called()
            self.assertIn('--rolling-days', start.call_args.args[0])
        self.assertEqual(recorded, [hour, f'{self.day}-0'])
        self.assertFalse(daemon.finish_rolling_scan(report, False))
        self.assertEqual([json.loads(s)['event'] for s in self.log.read_text().splitlines()],
                         ['track1_window_opened', 'track1_hour_error', 'track1_hour_error'])

    def test_stop_between_start_and_child_registration_terminates_process_group(self):
        with patch.object(daemon.subprocess, 'Popen') as start, patch.object(daemon.os, 'killpg') as stop:
            child = start.return_value
            child.poll.return_value = None
            child.returncode = -15
            child.stdout = io.StringIO()
            report = daemon.run_track1_backfill_chunk(
                self.root, (1,), self.day, self.day, 40, {'stop': True}, self.log,
                rolling_days=7, progress=self.fail)
            stop.assert_called_once_with(child.pid, daemon.signal.SIGTERM)
            child.wait.assert_called_once()
            self.assertFalse(daemon.finish_rolling_scan(report, True))

    def test_expansion_after_exhaustion_replays_only_missing_projects(self):
        daemon.prepare_track1(self.root, self.cursor, self.projects)
        self.assertEqual(self.run_scan(workers=2)['acknowledged'], 24)
        self.assertIsNone(self.plan_chunk(1))
        self.assertTrue(self.cursor['exhausted'])
        self.projects.add('added/repo')
        _, size = daemon.prepare_track1(self.root, self.cursor, self.projects)
        self.assertIsNone(self.plan_chunk(size))
        self.assertFalse(self.cursor['exhausted'])
        self.assertEqual(self.cursor['unconfirmed_hours'], 24)
        self.assertEqual(self.plan_chunk(size, True), (self.day, self.day))
        self.register.reset_mock()
        self.assertEqual(self.run_scan(True)['acknowledged'], 24)
        self.assertTrue(all(c.args[1] == [candidate('added/repo', number=88)]
                            for c in self.register.call_args_list))
        self.assertIsNone(self.plan_chunk(size, True))
        self.assertEqual(self.cursor['completed_hours'], 24)
        self.assertEqual(self.cursor['total_acknowledged'], 48)
        self.assertEqual(self.run_scan(True), {'skipped_hours': 24})
        self.projects.remove('org/repo')
        self.projects.add('other/repo')
        _, new_size = daemon.prepare_track1(self.root, self.cursor, self.projects)
        self.assertEqual(self.plan_chunk(new_size, True), (self.day, self.day))

    def test_legacy_unknown_coverage_never_recounts_baseline(self):
        self.path.write_text(json.dumps(dict(scope=daemon.archive_scope(), days={str(self.day): (1 << 24) - 1})))
        self.cursor.update(total_acknowledged=8, total_prs=9, completed_hours=18)
        daemon.prepare_track1(self.root, self.cursor, self.projects)
        self.assertEqual(self.run_scan(), {'skipped_hours': 24})
        self.read.assert_not_called()
        self.run_scan(True)
        self.assertIsNone(self.plan_chunk(1, True))
        self.assertEqual((self.cursor['total_acknowledged'], self.cursor['total_prs']), (8, 9))
        self.assertEqual((self.cursor['legacy_recheck_ack'], self.cursor['completed_hours']), (24, 24))
        self.assertEqual(self.cursor['legacy_cursor_hours'], 18)

    def test_interrupt_and_retry_do_not_lose_completed_hours_or_recount_partial_registration(self):
        daemon.prepare_track1(self.root, self.cursor, self.projects)

        def flaky(db, rows, errors):
            if rows[0]['native_key'] == 'pull/3':
                errors.append(dict(error='write failed'))
                return []
            if rows[0]['native_key'] == 'pull/6':
                raise KeyboardInterrupt
            return rows

        self.register.side_effect = flaky
        with self.assertRaises(KeyboardInterrupt):
            self.run_scan()
        self.assertIsNotNone(self.plan_chunk(1))
        self.assertEqual((self.cursor['completed_hours'], self.cursor['total_acknowledged']), (4, 4))
        self.assertEqual(self.cursor['pending_prs'], 1)
        self.register.side_effect = lambda db, rows, errors: rows
        self.assertEqual(self.run_scan()['skipped_hours'], 4)
        self.assertIsNone(self.plan_chunk(1))
        self.assertIsNone(self.plan_chunk(1))
        self.assertEqual((self.cursor['total_prs'], self.cursor['total_acknowledged']), (24, 24))
        self.assertEqual(self.cursor['pending_prs'], 0)

    def test_large_partial_week_advances_with_recorded_gaps_but_total_outage_pauses(self):
        first = self.day - timedelta(days=6)
        state, _ = daemon.prepare_track1(self.root, self.cursor, self.projects)
        failed = {}
        for n in range(168):
            day = str(first + timedelta(days=n // 24))
            if n < 86:
                failed[f'{day}-{n % 24}'] = dict(error='HTTP 404')
            else:
                state['days'][day] = state['days'].get(day, 0) | (1 << (n % 24))
        state['failed'] = failed
        state['coverage'] = {'1': state['days'].copy()}
        report = dict(from_date=str(first), to_date=str(self.day), rc=1,
                      completed_hours=82, skipped_hours=0, failed_hours=86)
        finish = lambda: daemon.finish_track1_chunk(self.path, self.cursor, state, report, False)
        self.assertFalse(finish())
        args = (1, first - timedelta(days=7), self.day, 7, False)
        self.assertEqual(daemon.track1_chunk(self.cursor, state, *args), (first, self.day))
        report.update(completed_hours=0, skipped_hours=82)
        self.assertFalse(finish())
        self.assertEqual(daemon.track1_chunk(self.cursor, state, *args)[1], first - timedelta(days=1))
        self.assertEqual(self.cursor['deferred_hours'], 86)
        self.assertEqual(self.cursor['completed_chunks'], 0)
        state, _ = daemon.prepare_track1(self.root, self.cursor, self.projects, retry_failed=True)
        self.assertTrue(all(f == {'error': 'HTTP 404'} for f in state['failed'].values()))
        report.update(skipped_hours=0, failed_hours=168)
        self.assertFalse(finish())
        self.assertTrue(finish())
        self.assertEqual(report['pause_reason'], 'all_hours_failed')

    def test_reopen_only_failed_expansion_hour_within_bounds(self):
        daemon.prepare_track1(self.root, self.cursor, self.projects)
        self.run_scan()
        self.projects.add('added/repo')
        state, size = daemon.prepare_track1(self.root, self.cursor, self.projects)
        state['failed'] = {f'{day}-0': dict(deferred=True, error='EOFError')
                           for day in (self.day, self.day - timedelta(days=1))}
        self.path.write_text(json.dumps(state))
        state, size = daemon.prepare_track1(self.root, self.cursor, self.projects, retry_failed=True,
                                            bounds=(self.day, self.day))
        self.assertTrue(state['failed']['2025-05-27-0']['deferred'])
        self.assertEqual(self.plan_chunk(size), (self.day, self.day))
        self.read.reset_mock()
        totals = self.run_scan()
        self.assertEqual((totals['skipped_hours'], totals['acknowledged']), (23, 1))
        self.assertEqual(self.read.call_count, 1)
        self.assertIsNone(self.plan_chunk(size))
        self.assertEqual(self.cursor['unconfirmed_hours'], 23)

    def test_child_stderr_kept_even_with_totals(self):
        issue = dict(hour='2025-05-28-2', error='HTTP 503')
        with patch.object(daemon.subprocess, 'Popen') as start:
            start.return_value.returncode = 1
            start.return_value.communicate.return_value = (
                json.dumps(dict(hourly_totals=dict(failed_hours=1, completed_hours=23))), json.dumps(issue))
            res = daemon.run_track1_backfill_chunk(self.root, (1,), self.day, self.day, 1, {}, self.log)
        self.assertIn('HTTP 503', res['stderr_tail'])
        self.assertEqual(json.loads(self.log.read_text())['issue'], issue)


class MiningDaemonPhaseTests(unittest.TestCase):
    def test_select_mining_phase(self):
        for verified, target in ((100, 0), (99, 100)):
            self.assertEqual(daemon.select_mining_phase(verified, target), 'repo_expand')
        for verified in (100, 250):
            self.assertEqual(daemon.select_mining_phase(verified, 100), 'repo_target_reached')

    def test_next_backfill_chunk_walks_backward_and_stops(self):
        backfill_from = date(2026, 1, 1)
        c1 = daemon.next_backfill_chunk(date(2026, 1, 10), backfill_from, 7)
        self.assertEqual(c1, (date(2026, 1, 4), date(2026, 1, 10)))

        c2 = daemon.next_backfill_chunk(date(2026, 1, 3), backfill_from, 7)
        self.assertEqual(c2, (date(2026, 1, 1), date(2026, 1, 3)))

        c3 = daemon.next_backfill_chunk(date(2025, 12, 31), backfill_from, 7)
        self.assertIsNone(c3)


class MiningDaemonTrack2aUpgradeTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.screen_path = self.root / 'ecosystem-screen.jsonl'
        self.log_path = self.root / 'daemon.jsonl'
        self.state_path = self.root / 'daemon-gharchive.state.json'

    def _repo_payload(self, owner, name, *, rid, spdx='MIT', merged=120, stars=600, archived=False):
        return {
            'id': rid,
            'nameWithOwner': f'{owner}/{name}',
            'owner': {'__typename': 'Organization'},
            'isPrivate': False,
            'isFork': False,
            'isMirror': False,
            'isArchived': archived,
            'isDisabled': False,
            'description': f'{name} description',
            'licenseInfo': {'spdxId': spdx, 'name': f'{spdx} License'},
            'defaultBranchRef': {'target': {'oid': 'a' * 40}},
            'repositoryTopics': {'nodes': [{'topic': {'name': 'python'}}]},
            'stargazerCount': stars,
            'diskUsage': 1200,
            'primaryLanguage': {'name': 'Python'},
            'pullRequests': {'totalCount': merged},
        }

    def test_single_pass_screen_batch_concurrent_and_host_deferred(self):
        # 2 full chunks of REPO_BATCH + 1 extra chunk to verify HostDeferred stops new submissions.
        cands = [dict(project=f'org/repo-{i}', archive_prs=5) for i in range(REPO_BATCH * 3)]
        calls = {'n': 0}

        def fake_graphql(query, repo_aliases=()):
            calls['n'] += 1
            if 'org/repo-' + str(REPO_BATCH) in list(repo_aliases.values()):
                raise HostDeferred('https://api.github.com/graphql', 120.0)
            resp = {}
            for alias, proj in repo_aliases.items():
                idx = int(proj.rsplit('-', 1)[1])
                resp[alias] = self._repo_payload(
                    'org', f'repo-{idx}', rid=f'R_{idx}',
                    spdx='MIT' if idx % 2 == 0 else 'NOASSERTION',
                    merged=150,
                )
            return resp

        screened_inputs = set()
        deferred_out = {}
        with patch('scripts.mining_daemon.graphql', side_effect=fake_graphql):
            kept, excluded, screened_n = daemon.screen_batch(
                cands, self.screen_path, 0.0, 50, 500, {'stop': False}, self.log_path,
                screen_workers=2, screened_inputs=screened_inputs, deferred_out=deferred_out,
            )

        self.assertIsInstance(deferred_out.get('exc'), HostDeferred)
        # First chunk completed; second chunk raised HostDeferred; third chunk should not drop completed work.
        self.assertGreaterEqual(screened_n, REPO_BATCH)
        self.assertIn('org/repo-0', screened_inputs)
        self.assertTrue(len(kept) >= REPO_BATCH // 2)
        for item in kept:
            self.assertEqual(item['_repository_id'], item['repo_id'])
            self.assertEqual(item['github_repo_id'], item['repo_id'])
            inv = item['_repo_inventory']
            self.assertEqual(inv['github_repo_id'], item['repo_id'])
            self.assertIn('checked_at', inv)
            repo_ev = inv['repository']
            for field in ('id', 'nameWithOwner', 'owner', 'isPrivate', 'isFork', 'isMirror',
                          'isArchived', 'description', 'licenseInfo', 'defaultBranchRef', 'repositoryTopics'):
                self.assertIn(field, repo_ev)

        lines = [json.loads(line) for line in self.screen_path.read_text(encoding='utf-8').splitlines() if line.strip()]
        self.assertEqual(len(lines), screened_n)
        for rec in lines:
            self.assertNotIn('_repo_inventory', rec)
            self.assertNotIn('_repository_id', rec)
        self.assertEqual(excluded['unverified_license'], 0)
        self.assertGreaterEqual(sum(item['spdx'] == 'NOASSERTION' for item in kept), REPO_BATCH // 2)

    def test_graphql_quota_supports_token_pool_without_single_token(self):
        tokens_file = self.root / 'tokens.json'
        pace_dir = self.root / 'pace'
        tokens_file.write_text(json.dumps([
            {'id': 't1', 'type': 'token', 'token': 'tok-one-secret'},
            {'id': 't2', 'type': 'token', 'token': 'tok-two-secret'},
            {'id': 't3', 'type': 'token', 'token': 'tok-three-secret'},
        ]), encoding='utf-8')
        env = {
            'DATACOLLECT_GITHUB_TOKENS_FILE': str(tokens_file),
            'DATACOLLECT_HTTP_PACE_DIR': str(pace_dir),
        }
        github_auth.reset_pool_cache()
        try:
            with patch.dict(os.environ, env, clear=False):
                os.environ.pop('DATACOLLECT_GITHUB_TOKEN', None)
                github_auth.update_token_state('t1', resource='graphql', remaining=1200, reset_at=9999999999.0)
                github_auth.update_token_state('t2', resource='graphql', remaining=3500, reset_at=9999999999.0)
                github_auth.update_token_state('t3', resource='graphql', remaining=50,
                                               cooldown_until=9999999999.0)
                quota = daemon.graphql_quota({'stop': False}, self.log_path)
                self.assertIsNotNone(quota)
                self.assertEqual(quota['pool_size'], 3)
                self.assertEqual(quota['ready_tokens'], 2)
                self.assertEqual(quota['remaining'], 3500)

                # All tokens cooling down -> remaining 0
                github_auth.update_token_state('t1', resource='graphql', cooldown_until=9999999999.0)
                github_auth.update_token_state('t2', resource='graphql', secondary_until=9999999999.0)
                quota_cool = daemon.graphql_quota({'stop': False}, self.log_path)
                self.assertEqual(quota_cool['ready_tokens'], 0)
                self.assertEqual(quota_cool['remaining'], 0)
        finally:
            github_auth.reset_pool_cache()

    def test_backfill_gharchive_concurrent_only_discovers_new_repos(self):
        self.state_path.write_text(json.dumps({'next_end_date': '2026-12-10',
                                               'old_failed_hours': ['2026-12-11-1']}), encoding='utf-8')
        registered_batches = []

        def fake_read_hour(hour_key, _wh, _on_err):
            hr = int(hour_key.rsplit('-', 1)[1])
            if hr == 23:
                return set(), {'Known/Repo': {101, 102}, 'New/Proj': {5}}, {'events': 10, 'pr': 3}
            if hr == 22:
                return set(), {'Known/Repo': {102, 103}, 'New/Proj': {6}}, {'events': 12, 'pr': 3}
            return set(), {}, {'events': 1, 'pr': 0}

        def fake_register_rows(_store, rows, shard_ids=None):
            registered_batches.extend(rows)
            return list(range(1, len(rows) + 1)), {}

        fake_store = MagicMock()
        fake_store.close = MagicMock()

        with patch('scripts.mining_daemon.read_hour', side_effect=fake_read_hour), \
                patch('scripts.mining_daemon.ProcessPoolExecutor', ThreadPoolExecutor), \
                patch('scripts.mining_daemon.Store', return_value=fake_store) as open_store, \
                patch('scripts.mining_daemon.register_rows', side_effect=fake_register_rows):
            new_repos, pr_ack, new_pr_numbers, summary = daemon.backfill_gharchive(
                self.root, self.state_path, 1,
                {'known/repo'}, set(), (1,), {'stop': False}, self.log_path,
                gharchive_workers=4,
            )

        self.assertEqual(summary['hours_ok'], 24)
        self.assertEqual(summary['hours_err'], 0)
        self.assertEqual(pr_ack, 0)
        self.assertEqual(registered_batches, [])
        open_store.assert_not_called()
        self.assertEqual(new_repos, [{'project': 'New/Proj', 'archive_prs': 2}])
        self.assertEqual(new_pr_numbers, {})
        saved = json.loads(self.state_path.read_text(encoding='utf-8'))
        self.assertEqual(saved['next_end_date'], '2026-12-09')
        self.assertEqual(saved['completed_windows'], 1)
        self.assertEqual(saved['old_failed_hours'], ['2026-12-11-1'])


class MiningDaemonPlanBTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.state_path = self.root / 'daemon-gharchive.state.json'
        self.log_path = self.root / 'daemon.jsonl'
        self.queue_path = self.root / 'daemon-queue.csv'

    def test_resolve_backfill_window_skips_gap_range(self):
        # end_day inside [2025-10-08, 2025-11-30] jumps directly to 2025-10-07
        self.assertEqual(
            daemon._resolve_backfill_window(date(2025, 11, 15), 7),
            (date(2025, 10, 1), date(2025, 10, 7)),
        )
        # Boundary days inside gap
        self.assertEqual(
            daemon._resolve_backfill_window(date(2025, 11, 30), 3),
            (date(2025, 10, 5), date(2025, 10, 7)),
        )
        self.assertEqual(
            daemon._resolve_backfill_window(date(2025, 10, 8), 3),
            (date(2025, 10, 5), date(2025, 10, 7)),
        )
        # Window straddling 2025-11-30 clamps start_day to 2025-12-01
        self.assertEqual(
            daemon._resolve_backfill_window(date(2025, 12, 3), 7),
            (date(2025, 12, 1), date(2025, 12, 3)),
        )
        # Normal window untouched
        self.assertEqual(
            daemon._resolve_backfill_window(date(2025, 12, 10), 5),
            (date(2025, 12, 6), date(2025, 12, 10)),
        )

    def test_select_backfill_repos_orders_multi_pr_first_and_removes_3k_cap(self):
        counts = Counter()
        for i in range(500):
            counts[f'org/multi-{i}'] = 2 + (i % 5)
        for i in range(5000):
            counts[f'org/single-{i}'] = 1

        selected = daemon._select_backfill_repos(counts, target_repos=4500)
        self.assertEqual(len(selected), 4500)
        self.assertTrue(all(r['archive_prs'] >= 2 for r in selected[:500]))
        prs = [r['archive_prs'] for r in selected[:500]]
        self.assertEqual(prs, sorted(prs, reverse=True))
        self.assertTrue(all(r['archive_prs'] == 1 for r in selected[500:]))

        # Default target_repos retains >3000 c==1 repos
        selected_default = daemon._select_backfill_repos(counts)
        self.assertEqual(len(selected_default), 5500)

        # If c>=2 alone exceeds target_repos, all c>=2 are still kept
        small_target = daemon._select_backfill_repos(counts, target_repos=100)
        self.assertEqual(len(small_target), 500)

    def test_backfill_gharchive_adaptive_sparse_jump_and_normal_advance(self):
        # Sparse 3-day window straddling right after skip range -> sparse_jump=True and skips gap
        self.state_path.write_text(json.dumps({'next_end_date': '2025-12-03'}), encoding='utf-8')
        with patch('scripts.mining_daemon.read_hour',
                   return_value=(set(), {'org/a': {1}}, {'events': 10, 'pr': 10})), \
                patch('scripts.mining_daemon.ProcessPoolExecutor', ThreadPoolExecutor):
            _, _, _, summary = daemon.backfill_gharchive(
                self.root, self.state_path, 3,
                set(), set(), (1,), {'stop': False}, self.log_path,
                gharchive_workers=2,
            )
        self.assertEqual(summary['window'], '2025-12-01..2025-12-03')
        self.assertTrue(summary['sparse_jump'])
        saved = json.loads(self.state_path.read_text(encoding='utf-8'))
        # 2025-12-01 - (1 + 28) = 2025-11-02 (inside skip range) -> jumped to 2025-10-07
        self.assertEqual(saved['next_end_date'], '2025-10-07')

        # Normal high-PR 3-day window -> sparse_jump=False, advances by 1 day before start_day
        self.state_path.write_text(json.dumps({'next_end_date': '2026-01-10'}), encoding='utf-8')
        # 72 hours * 2000 prs/hr = 144,000 >= GHARCHIVE_SPARSE_PR_THRESHOLD
        with patch('scripts.mining_daemon.read_hour',
                   return_value=(set(), {'org/b': {1}}, {'events': 5000, 'pr': 2000})), \
                patch('scripts.mining_daemon.ProcessPoolExecutor', ThreadPoolExecutor):
            _, _, _, summary_dense = daemon.backfill_gharchive(
                self.root, self.state_path, 3,
                set(), set(), (1,), {'stop': False}, self.log_path,
                gharchive_workers=2,
            )
        self.assertEqual(summary_dense['window'], '2026-01-08..2026-01-10')
        self.assertFalse(summary_dense['sparse_jump'])
        saved_dense = json.loads(self.state_path.read_text(encoding='utf-8'))
        self.assertEqual(saved_dense['next_end_date'], '2026-01-07')

    def test_async_prefetcher_single_flight_result_error_wait_and_harvest(self):
        pf = daemon.AsyncGhArchivePrefetcher()
        gate = threading.Event()
        entered = threading.Event()

        def slow_backfill(*_args, **_kwargs):
            entered.set()
            gate.wait(timeout=5.0)
            return (
                [
                    {'project': 'org/new-1', 'archive_prs': 5},
                    {'project': 'org/screened', 'archive_prs': 4},
                    {'project': 'org/registered', 'archive_prs': 3},
                    {'project': 'org/in-queue', 'archive_prs': 2},
                ],
                7,
                {'org/new-1': {11, 12}},
                {'window': '2025-12-01..2025-12-03', 'hours_ok': 72, 'sparse_jump': False},
            )

        with patch('scripts.mining_daemon.backfill_gharchive', side_effect=slow_backfill):
            started1 = pf.start(
                work_dir=self.root, state_path=self.state_path, days=3,
                verified_with_gid={'org/v'}, screened={'org/screened'},
                shard_ids=(1,), stop_flag={'stop': False}, log_path=self.log_path,
            )
            self.assertTrue(started1)
            self.assertTrue(entered.wait(timeout=2.0))
            self.assertTrue(pf.is_running())
            # Single-flight guard rejects concurrent start
            started2 = pf.start(
                work_dir=self.root, state_path=self.state_path, days=3,
                verified_with_gid=set(), screened=set(),
                shard_ids=(1,), stop_flag={'stop': False}, log_path=self.log_path,
            )
            self.assertFalse(started2)
            # wait() respects stop_flag['stop']
            self.assertFalse(pf.wait({'stop': True}, poll_s=0.05))
            # Release worker and wait normally
            gate.set()
            self.assertTrue(pf.wait({'stop': False}, poll_s=0.05))
            pf.join(timeout=2.0)

        self.assertTrue(pf.has_result())
        queue = [{'project': 'org/in-queue', 'archive_prs': 1}]
        pr_map_cache = {}
        totals = Counter()
        harvested = daemon._harvest_prefetch(
            pf, queue, self.queue_path, pr_map_cache, totals,
            self.log_path, cycle=3,
            screened={'org/screened'}, all_reg={'org/registered'},
        )
        self.assertTrue(harvested)
        self.assertFalse(pf.has_result())
        self.assertEqual([r['project'] for r in queue], ['org/in-queue', 'org/new-1'])
        self.assertEqual(pr_map_cache, {'org/new-1': {11, 12}})
        self.assertEqual(totals['gharchive_windows'], 1)
        self.assertEqual(totals['gharchive_matched_prs_ack'], 7)
        saved_q = daemon.load_queue(self.queue_path)
        self.assertEqual([r['project'] for r in saved_q], ['org/in-queue', 'org/new-1'])

        # Exception path is captured cleanly and logged without crashing
        def boom(*_args, **_kwargs):
            raise RuntimeError('network boom')

        with patch('scripts.mining_daemon.backfill_gharchive', side_effect=boom):
            self.assertTrue(pf.start(
                work_dir=self.root, state_path=self.state_path, days=3,
                verified_with_gid=set(), screened=set(),
                shard_ids=(1,), stop_flag={'stop': False}, log_path=self.log_path,
            ))
            self.assertTrue(pf.wait({'stop': False}, poll_s=0.05))
            pf.join(timeout=2.0)
        harvested_err = daemon._harvest_prefetch(
            pf, queue, self.queue_path, pr_map_cache, totals,
            self.log_path, cycle=4, screened=set(), all_reg=set(),
        )
        self.assertFalse(harvested_err)
        log_lines = [json.loads(line) for line in self.log_path.read_text(encoding='utf-8').splitlines()]
        self.assertEqual(log_lines[-1]['event'], 'gharchive_prefetch_error')
        self.assertIn('RuntimeError', log_lines[-1]['error'])


class MiningDaemonRepoSearchTests(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.state_path = self.root / 'daemon-repo-search.state.json'
        self.screen_path = self.root / 'ecosystem-screen.jsonl'
        self.log_path = self.root / 'daemon.jsonl'

    def tearDown(self):
        self.tmp.cleanup()

    def _repo_node(self, name, *, spdx='MIT', stars=25, disk_kb=800,
                   is_fork=False, is_mirror=False, is_archived=False, oid='a' * 40):
        return {
            'id': f'R_{name}',
            'nameWithOwner': name,
            'owner': {'__typename': 'Organization'},
            'isPrivate': False,
            'isFork': is_fork,
            'isMirror': is_mirror,
            'isArchived': is_archived,
            'isDisabled': False,
            'description': 'library',
            'licenseInfo': {'spdxId': spdx, 'name': spdx},
            'defaultBranchRef': {'target': {'oid': oid}} if oid else None,
            'repositoryTopics': {'nodes': [{'topic': {'name': 'python'}}]},
            'stargazerCount': stars,
            'diskUsage': disk_kb,
            'primaryLanguage': {'name': 'Python'},
        }

    def test_build_query_seed_and_split_slices(self):
        sl = dict(tier=0, license='mit', start='2025-10-01', end='2025-10-14', size=None, cursor=None, fetched=0)
        q = daemon.build_search_query(sl)
        self.assertIn('license:mit', q)
        self.assertIn('stars:>=100000', q)
        self.assertNotIn('size:', q)
        self.assertIn('sort:stars-desc', q)
        self.assertIn('created:2025-10-01..2025-10-14', q)

        # Broad high-star search covers all licenses; source policy evaluates each node
        seeded = daemon.seed_tier_slices(0, end_day=date(2025, 10, 14))
        self.assertEqual([row['license'] for row in seeded], [None])
        self.assertEqual(seeded[0]['end'], '2025-10-14')

        # Even across dates, high stars precede date partitioning.
        stars = daemon.split_search_slice(sl, observed_stars=1500000)
        self.assertEqual([part['stars'] for part in stars],
                         ['stars:>=1500000', 'stars:100000..1499999'])
        self.assertTrue(all(part['start'] == sl['start'] and part['end'] == sl['end'] for part in stars))
        # Once stars are equal, split disjoint dates covering the full range.
        halves = daemon.split_search_slice(dict(sl, stars='stars:10..10'))
        self.assertEqual(len(halves), 2)
        self.assertEqual(halves[0]['end'], '2025-10-14')
        self.assertEqual(halves[1]['start'], '2025-10-01')
        self.assertEqual(
            date.fromisoformat(halves[0]['start']) - date.fromisoformat(halves[1]['end']),
            timedelta(days=1),
        )

        # Single-day splitting preserves high-star priority before size sorting.
        one_day = dict(sl, start='2025-10-14', end='2025-10-14')
        stars = daemon.split_search_slice(one_day)
        self.assertEqual([b['stars'] for b in stars], ['stars:>=200000', 'stars:100000..199999'])
        bands = daemon.split_search_slice(dict(one_day, stars='stars:10..10'))
        self.assertEqual([b['size'] for b in bands], list(reversed(daemon.SEARCH_SIZE_SUBBANDS)))
        self.assertIn('size:0..499', daemon.build_search_query(bands[-1]))
        self.assertEqual([sl['size'] for sl in daemon.split_search_slice(bands[-1])], ['250..499', '0..249'])

    def test_fetch_search_page_halves_on_502(self):
        seen_sizes = []

        def fake_graphql(_q, **kwargs):
            seen_sizes.append(kwargs['first'])
            if kwargs['first'] >= 50:
                raise urllib.error.HTTPError('https://api.github.com/graphql', 502, 'Bad Gateway', {}, None)
            return {'search': {'repositoryCount': 2, 'pageInfo': {'hasNextPage': False, 'endCursor': None}, 'nodes': []}}

        with patch('scripts.mining_daemon.graphql', side_effect=fake_graphql):
            payload, _ts, _dt = daemon._fetch_search_page(
                'license:mit', None, 50, {'stop': False}, self.log_path,
            )
        self.assertEqual(seen_sizes, [50, 25])
        self.assertEqual(payload['repositoryCount'], 2)

    def test_search_repos_batch_split_dedup_compliance_and_host_deferred(self):
        state = {
            'tier_idx': 0,
            'end_day': '2025-10-14',
            'pending': [
                dict(tier=0, license='mit', start='2025-10-01', end='2025-10-14', size=None, cursor=None, fetched=0),
                dict(tier=0, license='apache-2.0', start='2025-10-01', end='2025-10-14', size=None, cursor=None, fetched=0),
            ],
            'completed_slices': 0,
            'split_slices': 0,
            'exhausted': False,
        }
        calls = []

        def fake_fetch(query_str, cursor, page_size, stop_flag, log_path):
            calls.append(query_str)
            if ('license:mit' in query_str and '2025-10-01..2025-10-14' in query_str
                    and 'stars:>=100000 ' in query_str):
                # >950 triggers split while retaining page 1 nodes
                return ({
                    'repositoryCount': 1200,
                    'pageInfo': {'hasNextPage': True, 'endCursor': 'c1'},
                    'nodes': [
                        self._repo_node('org/good-1', spdx='MIT'),
                        self._repo_node('org/already-known', spdx='MIT'),
                        self._repo_node('org/forked', spdx='MIT', is_fork=True),
                        self._repo_node('org/no-oid', spdx='MIT', oid=None),
                        self._repo_node('org/busl-blocked', spdx='BUSL-1.1'),
                    ],
                }, 1000.0, 0.5)
            # Second slice raises HostDeferred so slice must be preserved in pending
            raise daemon.HostDeferred('api.github.com', 60.0)

        known = {'org/already-known'}
        deferred_out = {}
        with patch('scripts.mining_daemon._fetch_search_page', side_effect=fake_fetch):
            kept, excluded, scanned_n, stats = daemon.search_repos_batch(
                state, self.state_path, self.screen_path,
                target_kept=10, page_size=50, screen_workers=1,
                known_seen=known, stop_flag={'stop': False}, log_path=self.log_path,
                deferred_out=deferred_out,
            )

        self.assertIsInstance(deferred_out.get('exc'), daemon.HostDeferred)
        self.assertEqual([r['project'] for r in kept], ['org/good-1'])
        self.assertEqual(kept[0]['github_repo_id'], 'R_org/good-1')
        self.assertEqual(kept[0]['_head_oid'], 'a' * 40)
        self.assertIn('repository', kept[0]['_repo_inventory'])
        self.assertEqual(stats['skipped_known'], 1)
        self.assertEqual(scanned_n, 4)
        self.assertEqual(excluded['not_original_public'], 2)
        self.assertEqual(excluded['blocked_license'], 1)
        # Split halves + deferred apache slice must all be saved in pending
        saved = json.loads(self.state_path.read_text(encoding='utf-8'))
        self.assertEqual(saved['split_slices'], 1)
        self.assertEqual(len(saved['pending']), 3)


if __name__ == '__main__':
    unittest.main()
