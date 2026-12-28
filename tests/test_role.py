"""Role control uses only temporary files and inert child processes in this suite."""
from contextlib import redirect_stderr, redirect_stdout
import fcntl
import io
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
import unittest
from unittest.mock import Mock, patch

from scripts import role
from scripts.role_plan import Plan, PlanError


_WORKER = r'''
import os, signal, socket, sys, time
from pathlib import Path
name, root, behavior = sys.argv[1:]
root = Path(root)
def event(value):
    with (root / 'events').open('a') as output:
        output.write(value + ':' + name + '\n')
def stop(signum, frame):
    event('term')
    if behavior != 'stubborn':
        raise SystemExit(0)
signal.signal(signal.SIGTERM, stop)
if behavior == 'exit':
    raise SystemExit(7)
if name == 'scancode':
    server = socket.socket(socket.AF_UNIX)
    server.bind(os.environ['DATACOLLECT_SCANCODE_SOCKET'])
    server.listen()
(root / (name + '.ready')).write_text('ready')
event('ready')
while True:
    time.sleep(.02)
'''


class RoleControlTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.work = self.root / 'work'
        self.worker = self.root / 'worker.py'
        self.worker.write_text(_WORKER)
        self.children = []
        self.addCleanup(self.reap_children)
        self.enterContext(patch.dict(os.environ, {
            'DATACOLLECT_MODE': 'prod',
            'DATACOLLECT_WORK_ROOT': str(self.work),
            'DATACOLLECT_DB_PASSWORD': 'fixture-secret-password',
            'OSS_ACCESS_KEY_SECRET': 'fixture-secret-oss',
            'GITHUB_TOKEN': 'fixture-secret-github',
        }, clear=True))
        self.plan = Plan(jobs=[
            ('scancode', self.command('scancode')),
            ('pr-1', self.command('pr-1')),
            ('repo-1', self.command('repo-1')),
        ], env={'DATACOLLECT_SCANCODE_SOCKET': str(self.root / 'scanner.sock')})
        self.build = self.enterContext(patch.object(role, 'build_plan', return_value=self.plan))
        self.preflight = self.enterContext(patch.object(role, 'preflight'))
        # Keep ownership of every process created by this suite, even on assertion failure.
        popen = subprocess.Popen
        def launch(*args, **kwargs):
            child = popen(*args, **kwargs)
            self.children.append(child)
            return child
        self.launch = self.enterContext(patch.object(role.subprocess, 'Popen', side_effect=launch))

    def command(self, name, behavior='normal'):
        return [sys.executable, '-u', str(self.worker), name, str(self.root), behavior]

    def reap_children(self):
        for child in self.children:
            if child.poll() is None:
                child.kill()
            child.wait(timeout=5)

    def run_cli(self, *args, code=0):
        output, errors = io.StringIO(), io.StringIO()
        with redirect_stdout(output), redirect_stderr(errors):
            result = role.main(list(args))
        self.assertEqual(result, code, output.getvalue() + errors.getvalue())
        self.assertNotIn('fixture-secret', output.getvalue() + errors.getvalue())
        return json.loads(output.getvalue())

    def state(self):
        return json.loads((self.work / 'role.json').read_text())

    def wait_ready(self, *names):
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            if all((self.root / (name + '.ready')).exists() for name in names):
                return
            time.sleep(.01)
        self.fail('inert test processes did not become ready')

    def test_real_actions_require_prod_and_absolute_work_root(self):
        for overrides in ({'DATACOLLECT_MODE': 'dev'}, {'DATACOLLECT_WORK_ROOT': 'relative'}):
            with patch.dict(os.environ, overrides):
                for args in (('start', 'collector'), ('stop',), ('status',)):
                    self.run_cli(*args, code=1)
        self.build.assert_not_called()
        self.preflight.assert_not_called()
        self.launch.assert_not_called()
        self.assertFalse(self.work.exists())

    def test_empty_status_and_stop_do_not_create_runtime_files(self):
        for storage in ('oss', 'local'):
            with patch.dict(os.environ, DATACOLLECT_OBJECT_STORAGE=storage):
                for command in ('status', 'stop'):
                    report = self.run_cli(command)
                    self.assertEqual(report['state'], 'stopped')
                    self.assertEqual(report['settings']['DATACOLLECT_OBJECT_STORAGE'], storage)
        self.assertFalse(self.work.exists())
        self.build.assert_not_called()
        self.preflight.assert_not_called()
        self.launch.assert_not_called()

    def test_dry_run_is_local_preview_without_processes_or_preflight(self):
        with patch.dict(os.environ, DATACOLLECT_MODE='dev', DATACOLLECT_WORK_ROOT='relative'):
            report = self.run_cli('start', 'collector', '--dry-run')
        self.assertIn('collector', json.dumps(report))
        self.preflight.assert_not_called()
        self.launch.assert_not_called()
        self.assertFalse(self.work.exists())

    def test_start_status_stop_are_idempotent_and_role_is_exclusive(self):
        self.run_cli('start', 'collector')
        self.wait_ready('scancode', 'pr-1', 'repo-1')
        self.preflight.assert_called_once_with('collector', self.plan)
        first = self.state()
        self.assertEqual(first['role'], 'collector')
        self.assertEqual(len(first['members']), 3)
        for member in first['members']:
            self.assertGreater(member['pid'], 0)
            self.assertGreater(member['create_time'], 0)
            planned = dict(self.plan.jobs)[member['name']]
            self.assertEqual(member['planned_argv'], planned)
            self.assertEqual(member['argv'][1:], planned[1:])
            self.assertTrue((self.work / 'logs' / (member['name'] + '.log')).is_file())
        self.run_cli('start', 'collector')
        self.assertEqual(self.launch.call_count, 3)
        with patch.object(self.plan, 'env', {**self.plan.env, 'DATACOLLECT_PRE_SCREEN': '0'}):
            self.run_cli('start', 'collector', code=1)
        with patch.object(self.plan, 'jobs', self.plan.jobs[:-1]):
            self.run_cli('start', 'collector', code=1)
        self.assertEqual(self.launch.call_count, 3)
        self.run_cli('start', 'hub', code=1)
        status = self.run_cli('status', 'collector')
        self.assertEqual(status['role'], 'collector')
        self.assertTrue(all(member['alive'] for member in status['members']))
        self.run_cli('stop', 'hub', code=1)
        self.run_cli('stop', 'collector', '--timeout', '3')
        self.assertTrue(all(child.poll() is not None for child in self.children))
        self.run_cli('stop')
        self.run_cli('status')
        saved = (self.work / 'role.json').read_text() if (self.work / 'role.json').exists() else ''
        logs = ''.join(path.read_text() for path in (self.work / 'logs').glob('*.log'))
        self.assertNotIn('fixture-secret', saved + logs)

    def test_hub_status_and_stop_need_no_credentials_or_new_plan(self):
        self.plan.jobs = [('merge', self.command('merge')), ('pairs', self.command('pairs'))]
        self.plan.env = {}
        self.run_cli('start', 'hub')
        self.wait_ready('merge', 'pairs')
        self.build.side_effect = AssertionError('status/stop must use the recorded processes')
        self.preflight.side_effect = AssertionError('status/stop must not connect')
        with patch.dict(os.environ, {'DATACOLLECT_MODE': 'prod',
                                    'DATACOLLECT_WORK_ROOT': str(self.work)}, clear=True):
            report = self.run_cli('status', 'hub')
            self.assertEqual(report['state'], 'running')
            self.run_cli('stop', 'hub', '--timeout', '3')
        self.assertTrue(all(child.poll() is not None for child in self.children))

    def test_running_storage_mode_is_recorded_and_cannot_change_on_repeat_start(self):
        self.plan.env['DATACOLLECT_OBJECT_STORAGE'] = 'local'
        started = self.run_cli('start', 'collector')
        self.assertEqual(started['settings']['DATACOLLECT_OBJECT_STORAGE'], 'local')
        self.plan.env = {**self.plan.env, 'DATACOLLECT_OBJECT_STORAGE': 'oss'}
        result = self.run_cli('start', 'collector', code=1)
        self.assertIn('different plan', result['error'])
        self.assertEqual(self.launch.call_count, 3)
        with patch.dict(os.environ, DATACOLLECT_OBJECT_STORAGE='oss'):
            status = self.run_cli('status', 'collector')
            self.assertEqual(status['settings']['DATACOLLECT_OBJECT_STORAGE'], 'local')
            stopped = self.run_cli('stop', 'collector', '--timeout', '3')
            self.assertEqual(stopped['settings']['DATACOLLECT_OBJECT_STORAGE'], 'local')

    def test_local_collector_stops_body_consumers_after_collection_and_before_scanner(self):
        self.plan.env['DATACOLLECT_OBJECT_STORAGE'] = 'local'
        self.plan.jobs.extend([('pairs', self.command('pairs')), ('finalize', self.command('finalize'))])
        self.run_cli('start', 'collector')
        self.wait_ready('repo-1', 'pr-1', 'pairs', 'finalize')
        self.run_cli('stop', '--timeout', '3')
        events = (self.root / 'events').read_text()
        for name in ('repo-1', 'pr-1'):
            self.assertLess(events.index('term:' + name), events.index('term:pairs'))
        self.assertLess(events.index('term:pairs'), events.index('term:finalize'))
        self.assertLess(events.index('term:finalize'), events.index('term:scancode'))

    def test_local_pair_timeout_preserves_finalizer_and_scanner_for_retry(self):
        self.plan.env['DATACOLLECT_OBJECT_STORAGE'] = 'local'
        self.plan.jobs.extend([('pairs', self.command('pairs', 'stubborn')),
                               ('finalize', self.command('finalize'))])
        self.run_cli('start', 'collector')
        self.wait_ready('pairs', 'finalize')
        self.run_cli('stop', '--timeout', '.2', code=1)
        events = (self.root / 'events').read_text()
        self.assertIn('term:pairs', events)
        self.assertNotIn('term:finalize', events)
        self.assertNotIn('term:scancode', events)
        self.children[3].kill()
        self.children[3].wait(timeout=3)
        self.run_cli('stop', '--timeout', '3')
        self.assertTrue(all(child.poll() is not None for child in self.children))

    def test_lock_prevents_concurrent_role_mutation(self):
        self.work.mkdir()
        with (self.work / 'role.lock').open('w') as lock:
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            self.run_cli('start', 'collector', code=1)
        self.preflight.assert_not_called()
        self.launch.assert_not_called()

    def test_preflight_error_does_not_spawn_or_reveal_exception_values(self):
        self.preflight.side_effect = OSError('fixture-secret-password')
        self.run_cli('start', 'collector', code=1)
        self.launch.assert_not_called()

    def test_preflight_configuration_error_is_actionable(self):
        message = 'QWEN_TOKENIZER must identify a readable local tokenizer'
        self.preflight.side_effect = PlanError(message)
        self.assertEqual(self.run_cli('start', 'collector', code=1)['error'], message)
        self.launch.assert_not_called()

    def test_failed_start_recovers_processes_started_in_this_attempt(self):
        self.plan.jobs = [('scancode', self.command('scancode')),
                          ('pr-1', self.command('pr-1', 'exit'))]
        self.run_cli('start', 'collector', code=1)
        self.assertTrue(self.children)
        self.assertTrue(all(child.poll() is not None for child in self.children))
        self.run_cli('stop')

    def test_partial_exit_is_visible_and_healthy_peers_can_stop(self):
        self.run_cli('start', 'collector')
        self.wait_ready('pr-1', 'repo-1')
        self.children[1].terminate()
        self.children[1].wait(timeout=3)
        report = self.run_cli('status', code=1)
        states = {member['name']: member['alive'] for member in report['members']}
        self.assertFalse(states['pr-1'])
        self.assertTrue(states['repo-1'])
        self.run_cli('stop', '--timeout', '3')
        self.assertTrue(all(child.poll() is not None for child in self.children))

    def test_create_time_mismatch_never_signals_that_pid(self):
        self.assert_identity_mismatch('create_time')

    def test_argv_mismatch_never_signals_that_pid(self):
        self.assert_identity_mismatch('argv')

    def assert_identity_mismatch(self, field):
        self.run_cli('start', 'collector')
        self.wait_ready('pr-1', 'repo-1')
        state = self.state()
        member = next(row for row in state['members'] if row['name'] == 'pr-1')
        if field == 'create_time':
            member[field] += 100
        else:
            member[field] = member[field] + ['different-command']
        (self.work / 'role.json').write_text(json.dumps(state))
        self.run_cli('status', code=1)
        self.run_cli('stop', '--timeout', '1', code=1)
        self.assertIsNone(self.children[1].poll())
        events = (self.root / 'events').read_text()
        self.assertNotIn('term:pr-1', events)

    def test_empty_command_line_during_exit_is_waited_for(self):
        process = Mock()
        process.create_time.return_value = 123.0
        process.status.return_value = role.psutil.STATUS_SLEEPING
        process.cmdline.return_value = []
        member = dict(pid=12345, create_time=123.0, argv=['fixture-worker'])
        with patch.object(role.psutil, 'Process', return_value=process):
            self.assertEqual(role._identity(member), (None, 'exiting'))
        process.send_signal.assert_not_called()

    def test_stop_settles_transient_identity_mismatch_without_signalling(self):
        self.work.mkdir()
        member = dict(name='pr-1', pid=12345, create_time=123.0,
                      argv=['fixture-worker'], log=str(self.work / 'pr-1.log'), children=[])
        (self.work / 'role.json').write_text(json.dumps(dict(
            role='collector', state='running', members=[member])))
        identity_state = ['identity_mismatch']
        def settle(_seconds):
            identity_state[0] = 'exited'
        with (patch.object(role, '_identity', side_effect=lambda _entry: (None, identity_state[0])),
              patch.object(role, '_remember_children', return_value=False),
              patch.object(role.time, 'sleep', side_effect=settle) as sleep,
              patch.object(role.psutil, 'Process') as process):
            self.assertEqual(self.run_cli('stop', '--timeout', '1')['state'], 'stopped')
        sleep.assert_called()
        process.assert_not_called()
        self.assertEqual(self.state()['state'], 'stopped')

    def test_stopped_record_with_reused_pid_never_signals_its_new_owner(self):
        child = role.subprocess.Popen(self.command('outside'), stdin=subprocess.DEVNULL,
                                      stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self.wait_ready('outside')
        process = role.psutil.Process(child.pid)
        member = dict(name='pr-1', pid=child.pid, create_time=process.create_time() - 100,
                      argv=process.cmdline(), log=str(self.work / 'pr-1.log'), children=[])
        self.work.mkdir()
        (self.work / 'role.json').write_text(json.dumps(dict(
            role='collector', state='stopped', members=[member])))
        for args in (('status',), ('stop', '--timeout', '.1')):
            report = self.run_cli(*args)
            self.assertEqual(report['state'], 'stopped')
            self.assertEqual(report['members'][0]['status'], 'pid_reused')
            self.assertIsNone(child.poll())
        self.assertNotIn('term:outside', (self.root / 'events').read_text())

    def test_occupied_scanner_socket_is_preserved_without_preflight_or_spawn(self):
        path = Path(self.plan.env['DATACOLLECT_SCANCODE_SOCKET'])
        with socket.socket(socket.AF_UNIX) as server:
            server.bind(str(path))
            server.listen()
            inode = path.stat().st_ino
            self.run_cli('start', 'collector', code=1)
            self.assertEqual(path.stat().st_ino, inode)
            with socket.socket(socket.AF_UNIX) as client:
                client.connect(str(path))
                connection, _address = server.accept()
                connection.close()
        self.preflight.assert_not_called()
        self.launch.assert_not_called()
        self.assertFalse((self.work / 'role.json').exists())

    def test_stop_timeout_keeps_scanner_until_consumers_have_exited(self):
        self.plan.jobs = [('scancode', self.command('scancode')),
                          ('pr-1', self.command('pr-1', 'stubborn')),
                          ('repo-1', self.command('repo-1'))]
        self.run_cli('start', 'collector')
        self.wait_ready('pr-1', 'repo-1')
        self.run_cli('stop', '--timeout', '.2', code=1)
        self.assertIsNone(self.children[0].poll())
        self.assertIsNone(self.children[1].poll())
        events = (self.root / 'events').read_text()
        self.assertIn('term:pr-1', events)
        self.assertIn('term:repo-1', events)
        self.assertNotIn('term:scancode', events)
        self.assertTrue((self.work / 'role.json').exists())
        self.children[1].kill()
        self.children[1].wait(timeout=3)
        self.run_cli('stop', '--timeout', '3')
        events = (self.root / 'events').read_text()
        self.assertLess(events.index('term:pr-1'), events.index('term:scancode'))
