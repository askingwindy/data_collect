"""Start, inspect, or gracefully stop the processes owned by one production node."""
import argparse
from contextlib import contextmanager
from datetime import datetime, timezone
import fcntl
import json
import math
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import tempfile
import time
import warnings

import psutil

from datacollect.objects import production_storage
from scripts.role_plan import PUBLIC_ENV_KEYS, PlanError, build_plan, preflight

ROOT = Path(__file__).resolve().parents[1]
STATE_FILE = 'role.json'
LOCK_FILE = 'role.lock'
STARTUP_GRACE = 0.4
SOCKET_TIMEOUT = 30.0


class RoleError(Exception):
    pass


def _work_root():
    if os.getenv('DATACOLLECT_MODE') != 'prod':
        raise RoleError('Explicit DATACOLLECT_MODE=prod is required')
    raw = os.getenv('DATACOLLECT_WORK_ROOT', '')
    if not raw or not Path(raw).is_absolute():
        raise RoleError('An independent absolute DATACOLLECT_WORK_ROOT is required')
    root = Path(raw).resolve()
    if root == Path(root.anchor) or root == ROOT or ROOT in root.parents or root in ROOT.parents:
        raise RoleError('DATACOLLECT_WORK_ROOT must be separate from the code checkout')
    return root


@contextmanager
def _locked(root):
    root.mkdir(parents=True, exist_ok=True)
    with (root / LOCK_FILE).open('a') as stream:
        try:
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise RoleError('Another role command is running') from None
        try:
            yield
        finally:
            fcntl.flock(stream, fcntl.LOCK_UN)


def _read(root):
    path = root / STATE_FILE
    if not path.exists():
        return None
    try:
        record = json.loads(path.read_text(encoding='utf-8'))
        if record['role'] not in ('hub', 'collector') or not isinstance(record['members'], list):
            raise ValueError
        for member in record['members']:
            if (not isinstance(member['pid'], int) or member['pid'] < 2
                    or not isinstance(member['create_time'], (int, float))
                    or not isinstance(member['argv'], list)
                    or not isinstance(member.get('children', []), list)):
                raise ValueError
        return record
    except (OSError, ValueError, KeyError, TypeError):
        raise RoleError('Role state is unreadable; preserve it and inspect it manually') from None


def _write(root, record):
    # Replace one fixed state file; interrupted writes cannot leave half a JSON record.
    fd, name = tempfile.mkstemp(prefix='.role-', dir=root)
    try:
        with os.fdopen(fd, 'w', encoding='utf-8') as stream:
            json.dump(record, stream, ensure_ascii=False, indent=2)
            stream.write('\n')
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(name, root / STATE_FILE)
    finally:
        Path(name).unlink(missing_ok=True)


def _identity(member):
    """Return an owned process only when its recorded birth time still matches."""
    try:
        process = psutil.Process(member['pid'])
        if abs(process.create_time() - member['create_time']) > 0.001:
            return None, 'pid_reused'
        if process.status() == psutil.STATUS_ZOMBIE:
            return None, 'zombie'
        if member.get('argv') is not None:
            actual = process.cmdline()
            if actual != member['argv']:
                # macOS virtualenv Python rewrites argv[0] while launching its framework.
                # This exception is limited to a child we just spawned, with identical args.
                if member.get('launching') and actual[1:] == member['planned_argv'][1:]:
                    member['argv'] = actual
                else:
                    # cmdline can disappear between the status and cmdline syscalls at exit.
                    if process.status() == psutil.STATUS_ZOMBIE:
                        return None, 'zombie'
                    if not actual:
                        return None, 'exiting'
                    return None, 'identity_mismatch'
        return process, 'running'
    except psutil.NoSuchProcess:
        return None, 'exited'
    except (psutil.AccessDenied, OSError):
        return None, 'unverifiable'


def _remember_children(member):
    process, _ = _identity(member)
    if process is None:
        return False
    known = {(entry['pid'], entry['create_time']) for entry in member.get('children', [])}
    before = len(known)
    try:
        for child in process.children(recursive=True):
            try:
                entry = {'pid': child.pid, 'create_time': child.create_time()}
                key = (entry['pid'], entry['create_time'])
                if key not in known:
                    member.setdefault('children', []).append(entry)
                    known.add(key)
            except psutil.NoSuchProcess:
                continue
    except (psutil.NoSuchProcess, psutil.AccessDenied):
        pass
    return len(member.get('children', [])) != before


def _member_status(member):
    _, state = _identity(member)
    children = []
    for entry in member.get('children', []):
        _, child_state = _identity(entry)
        children.append({'pid': entry['pid'], 'alive': child_state == 'running', 'status': child_state})
    return {'name': member['name'], 'pid': member['pid'], 'alive': state == 'running',
            'status': state, 'log': member['log'], 'children': children}


def _has_live(member):
    return any(_identity(entry)[1] in ('running', 'exiting', 'unverifiable', 'identity_mismatch')
               for entry in [member, *member.get('children', [])])


def _uncertain(record):
    if record.get('state') == 'stopped':
        return False
    return any(_identity(entry)[1] in ('pid_reused', 'identity_mismatch', 'unverifiable')
               for member in record['members'] for entry in [member, *member.get('children', [])])


def _settings(role, env):
    result = {name: env[name] for name in PUBLIC_ENV_KEYS if name in env}
    result.setdefault('DATACOLLECT_OBJECT_STORAGE', 'oss')
    if role == 'collector':
        result.setdefault('DATACOLLECT_PR_BATCH', 'auto')
    return result


def _report(record, role=None):
    if record is None:
        try:
            storage = production_storage()
        except ValueError:
            raise PlanError('DATACOLLECT_OBJECT_STORAGE must be local or oss') from None
        return {'role': role, 'state': 'stopped', 'members': [],
                'settings': {'DATACOLLECT_OBJECT_STORAGE': storage}, 'business_health': 'not_checked'}
    members = [_member_status(member) for member in record['members']]
    live = any(_has_live(member) for member in record['members'])
    state = record.get('state', 'unknown')
    if state == 'stopped':
        pass
    elif _uncertain(record):
        state = 'degraded'
    elif not live:
        if state != 'start_failed':
            state = 'stopped' if state == 'stopping' else 'exited'
    elif state == 'running' and not all(member['alive'] for member in members):
        state = 'degraded'
    return {'role': record['role'], 'state': state, 'members': members,
            'started_at': record.get('started_at'),
            'settings': _settings(record['role'], record.get('env', {})),
            'business_health': 'not_checked'}


def _check_role(record, role):
    if role and record and role != record['role']:
        raise RoleError('Requested role does not match the recorded node role')


def _wait_socket(path, member, timeout=SOCKET_TIMEOUT):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if _identity(member)[1] != 'running':
            raise RoleError('ScanCode exited before its socket was ready')
        try:
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
                client.settimeout(0.2)
                client.connect(str(path))
            return
        except OSError:
            time.sleep(0.05)
    raise RoleError('ScanCode socket readiness timed out')


def _signal(entry):
    process, _ = _identity(entry)
    if process is not None:
        try:
            process.send_signal(signal.SIGTERM)
        except psutil.NoSuchProcess:
            pass
        except psutil.AccessDenied:
            raise RoleError('An owned process could not be signalled') from None


def _stop_members(root, record, timeout):
    """Finish collection, pair review, and finalization before ScanCode. Never SIGKILL."""
    deadline = time.monotonic() + timeout
    record['state'] = 'stopping'
    for member in record['members']:
        _remember_children(member)
    _write(root, record)
    downstream = ('merge', 'pairs', 'finalize', 'scancode')
    def stage(member):
        name = member['name']
        return name.split('-', 1)[0] if name.startswith(('pairs-', 'finalize-')) else name

    groups = [[member for member in record['members'] if stage(member) not in downstream]]
    groups.extend([member for member in record['members'] if stage(member) == name] for name in downstream)
    for group in groups:
        signalled = set()
        for member in group:
            _signal(member)
            signalled.add((member['pid'], member['create_time']))
        while any(_identity(entry)[1] in ('running', 'exiting')
                  for member in group for entry in [member, *member.get('children', [])]):
            changed = False
            for member in group:
                changed = _remember_children(member) or changed
                # Once the parent exits, gracefully stop only its recorded descendants.
                if _identity(member)[1] not in ('running', 'exiting', 'unverifiable', 'identity_mismatch'):
                    for child in member.get('children', []):
                        key = (child['pid'], child['create_time'])
                        if key not in signalled:
                            _signal(child)
                            signalled.add(key)
            if changed:
                _write(root, record)
            if time.monotonic() >= deadline:
                record['state'] = 'stop_timeout'
                _write(root, record)
                return False
            time.sleep(0.05)
        # Recheck a disappearing command line briefly before declaring an identity conflict.
        # No signal is sent to a mismatched process during these checks.
        settle_until = min(deadline, time.monotonic() + 0.15)
        def uncertain():
            return any(_identity(entry)[1] in ('pid_reused', 'identity_mismatch', 'unverifiable')
                       for member in group for entry in [member, *member.get('children', [])])
        while uncertain() and time.monotonic() < settle_until:
            time.sleep(0.025)
        if uncertain():
            record['state'] = 'stop_incomplete'
            _write(root, record)
            return False
    record['state'] = 'stopped'
    _write(root, record)
    return True


def _start(root, role, plan):
    record = _read(root)
    if record and any(_has_live(member) for member in record['members']):
        _check_role(record, role)
        if record.get('state') == 'running' and all(
                _identity(member)[1] == 'running' for member in record['members']):
            expected = [(member['name'], member.get('planned_argv', member['argv']))
                        for member in record['members']]
            if expected != plan.jobs or record.get('env') != plan.env:
                raise RoleError('Role is already running with a different plan; stop it before changing settings')
            return _report(record), 0
        raise RoleError('Recorded processes remain; stop them before starting again')
    scanner_socket = plan.env.get('DATACOLLECT_SCANCODE_SOCKET') if role == 'collector' else None
    if scanner_socket and os.path.lexists(scanner_socket):
        # The scanner itself unlinks its socket on startup, so never hand it another owner's path.
        raise RoleError('ScanCode socket path already exists; inspect its owner before starting')
    try:
        preflight(role, plan)
    except PlanError:
        raise
    except Exception as exc:
        raise RoleError('Read-only production preflight failed (' + type(exc).__name__ + ')') from None
    logs = root / 'logs'
    logs.mkdir(parents=True, exist_ok=True)
    record = {'role': role, 'state': 'starting', 'started_at': datetime.now(timezone.utc).isoformat(),
              'members': [], 'env': plan.env}
    _write(root, record)
    children = []
    try:
        for name, argv in plan.jobs:
            log = logs / (name + '.log')
            with log.open('ab', buffering=0) as stream:
                process = subprocess.Popen(argv, cwd=ROOT, env={**os.environ, **plan.env},
                                           stdin=subprocess.DEVNULL, stdout=stream, stderr=stream,
                                           start_new_session=True)
            children.append(process)
            member = {'name': name, 'pid': process.pid,
                      'create_time': psutil.Process(process.pid).create_time(),
                      'argv': list(argv), 'planned_argv': list(argv), 'launching': True,
                      'log': str(log), 'children': []}
            record['members'].append(member)
            _write(root, record)
            if name == 'scancode':
                if not scanner_socket:
                    raise RoleError('Collector plan is missing its ScanCode socket')
                _wait_socket(scanner_socket, member)
        time.sleep(STARTUP_GRACE)
        for member in record['members']:
            _remember_children(member)
            if _identity(member)[1] != 'running':
                raise RoleError('A role process exited during startup; inspect its log')
            member.pop('launching', None)
        record['state'] = 'running'
        _write(root, record)
        return _report(record), 0
    except BaseException:
        _stop_members(root, record, 5.0)
        record['state'] = 'start_failed' if not any(_has_live(m) for m in record['members']) else 'stop_timeout'
        _write(root, record)
        raise
    finally:
        # These registered jobs intentionally outlive this command. Reap exited children,
        # then release Popen handles without its warning about an un-waited daemon.
        with warnings.catch_warnings():
            warnings.simplefilter('ignore', ResourceWarning)
            for process in children:
                process.poll()
            process = None
            children.clear()


def _timeout(value):
    result = float(value)
    if not math.isfinite(result) or result < 0:
        raise argparse.ArgumentTypeError('timeout must be finite and nonnegative')
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    commands = parser.add_subparsers(dest='command', required=True)
    start = commands.add_parser('start', allow_abbrev=False)
    start.add_argument('role', choices=('hub', 'collector'))
    start.add_argument('--dry-run', action='store_true', help='Preview commands without touching production')
    stop = commands.add_parser('stop', allow_abbrev=False)
    stop.add_argument('role', nargs='?', choices=('hub', 'collector'))
    stop.add_argument('--timeout', type=_timeout, default=60.0)
    status = commands.add_parser('status', allow_abbrev=False)
    status.add_argument('role', nargs='?', choices=('hub', 'collector'))
    args = parser.parse_args(argv)
    try:
        if args.command == 'start' and args.dry_run:
            plan = build_plan(args.role)
            report = {'role': args.role, 'state': 'preview',
                      'jobs': [{'name': name, 'argv': argv} for name, argv in plan.jobs],
                      'settings': _settings(args.role, plan.env)}
            result = 0
        else:
            root = _work_root()
            if args.command == 'status':
                record = _read(root)
                _check_role(record, args.role)
                report = _report(record, args.role)
                result = 0 if report['state'] in ('running', 'stopped') else 1
            elif args.command == 'stop' and not root.exists():
                report, result = _report(None, args.role), 0
            else:
                with _locked(root):
                    if args.command == 'start':
                        report, result = _start(root, args.role, build_plan(args.role))
                    else:
                        record = _read(root)
                        _check_role(record, args.role)
                        result = 0
                        if record and record.get('state') != 'stopped':
                            result = 0 if _stop_members(root, record, args.timeout) else 1
                        report = _report(record, args.role)
                        if record and _uncertain(record):
                            result = 1
    except (RoleError, PlanError) as exc:
        report, result = {'state': 'error', 'error': str(exc)}, 1
    except (Exception, KeyboardInterrupt) as exc:
        report, result = {'state': 'error', 'error_type': type(exc).__name__}, 1
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return result


if __name__ == '__main__':
    sys.exit(main())
