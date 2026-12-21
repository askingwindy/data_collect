"""Run one local role, or inspect and gracefully stop the registered dev workers."""
import argparse
import fcntl
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
DIRECTORY = ROOT / 'work/dev/native/continuous'
GITHUB_TOKEN = 'DATACOLLECT_GITHUB_TOKEN'
ORDER = ('feeder', 'collect', 'merge', 'cpu', 'low', 'quality', 'metrics')
PARALLEL = {'collect': ['-m', 'datacollect', 'run'], 'cpu': ['scripts/verify_pairs.py']}


def role(name):
    if name in ORDER:
        return name
    match = re.fullmatch(r'(collect|cpu)-([1-9][0-9]*)', name)
    if not match or int(match[2]) < 2:
        raise ValueError(f'Invalid dev worker name: {name}')
    return match[1]


def command(name, directory=DIRECTORY):
    kind = role(name)
    if kind in PARALLEL:
        return [*PARALLEL[kind], '--continuous', '--worker', 'dev-' + name]
    path = directory / 'commands.json'
    commands = json.loads(path.read_text()) if path.exists() else {}
    if kind == 'feeder':
        argv = commands.get(kind, ['scripts/discover_github.py', '--projects-file', 'examples/priority_projects.csv',
                                   '--register', '--state', str(directory / 'inventory.json')])
        if argv[0] != 'scripts/discover_github.py' or '--register' not in argv:
            raise ValueError('feeder requires scripts/discover_github.py --register')
        return argv
    if kind == 'merge':
        return commands.get(kind, ['scripts/merge_signatures.py', '--interval', '30'])
    if kind not in commands:
        raise ValueError(f'Configure {kind} in {path}')
    return commands[kind]


def members(directory=DIRECTORY):
    names = []
    for path in directory.glob('*.pid'):
        try:
            kind = role(path.stem)
        except ValueError:
            continue
        names.append((ORDER.index(kind), path.stem))
    return [name for _, name in sorted(names)]


def active(name, directory=DIRECTORY):
    path = directory / (name + '.pid')
    if not path.is_file():
        return None
    pid = int(path.read_text())
    if pid < 2:
        raise ValueError(f'Invalid PID for {name}')
    check = subprocess.run(['ps', '-ww', '-p', str(pid), '-o', 'command='],
                           capture_output=True, text=True)
    line = check.stdout.strip()
    if not line and check.returncode == 1:
        return None
    if check.returncode or not line.endswith(' -u ' + ' '.join(command(name, directory))):
        raise RuntimeError(f'{name} PID {pid} no longer matches its command')
    return pid


def configure_github_token(name):
    """Load one literal assignment for GitHub roles only, without sourcing a shell file."""
    if role(name) not in ('feeder', 'collect'):
        os.environ.pop(GITHUB_TOKEN, None)
        return
    if os.environ.get(GITHUB_TOKEN, '').strip():
        return
    os.environ.pop(GITHUB_TOKEN, None)
    path = ROOT / '.env.txt'
    if not path.is_file():
        return
    for line in path.read_text(encoding='utf-8-sig').splitlines():
        key, sep, value = line.partition('=')
        if not sep or key.strip().removeprefix('export ').strip() != GITHUB_TOKEN:
            continue
        match = re.fullmatch(r"""(['"]?)([A-Za-z0-9._~+/=-]+)\1(?:\s+#.*)?""", value.strip())
        if not match:
            raise ValueError(f'Invalid {GITHUB_TOKEN} assignment in .env.txt')
        os.environ[GITHUB_TOKEN] = match[2]
        return


def run(name, directory=DIRECTORY):
    directory = directory.resolve()
    argv = command(name, directory)
    configure_github_token(name)
    directory.mkdir(exist_ok=True, parents=True)
    os.chdir(ROOT)
    os.environ.update(DATACOLLECT_MODE='dev', PYTHONPATH=str(ROOT), DATACOLLECT_WORK_ROOT=str(directory.parent),
                      DATACOLLECT_HTTP_PACE_DIR=str(directory.parent / 'http-pace'))
    # Serialize duplicate screen launches. Keep this lock through exec and until exit.
    with (directory / (name + '.lock')).open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if active(name, directory):
            raise RuntimeError(f'{name} already running')
        os.set_inheritable(lock.fileno(), True)
        with (directory / (name + '.log')).open('a') as log:
            print(time.ctime(), name, os.getpid(), file=log, flush=True)
            os.dup2(log.fileno(), 1)
            os.dup2(log.fileno(), 2)
        marker = directory / (name + '.pid')
        pending = marker.with_suffix('.starting')
        pending.write_text(str(os.getpid()) + '\n')
        pending.replace(marker)
        if role(name) == 'collect' and sys.platform == 'darwin':
            subprocess.Popen(['/usr/bin/caffeinate', '-i', '-w', str(os.getpid())], stdin=subprocess.DEVNULL)
        os.execv(sys.executable, [sys.executable, '-u', *argv])


def inspect_workers(names, *, stop=False, directory=DIRECTORY):
    errors = []
    for kind in ORDER:
        waiting = {}
        for name in names:
            if role(name) != kind:
                continue
            try:
                pid = active(name, directory)
            except (RuntimeError, OSError, ValueError) as exc:
                errors.append(f'{name}: {exc}')
                continue
            print(name, f'{pid} running' if pid else 'exited', flush=True)
            if pid and stop:
                try:
                    os.kill(pid, signal.SIGTERM)
                except ProcessLookupError:
                    continue
                waiting[name] = pid
        # Let all peers finish at once, then close the next stage in pipeline order.
        for name, pid in waiting.items():
            while active(name, directory) == pid:
                time.sleep(.25)
            print(name, pid, 'exited after TERM', flush=True)
    if errors:
        raise RuntimeError('Unverified worker identities: ' + ', '.join(errors))


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument('action', choices=['status', 'run', 'stop'], nargs='?', default='status')
    parser.add_argument('names', nargs='*')
    args = parser.parse_args()
    if args.action == 'run':
        if len(args.names) != 1:
            parser.error('run needs exactly one worker name')
        run(args.names[0])
    else:
        names = list(dict.fromkeys(args.names)) or members()
        for name in names:
            role(name)
        inspect_workers(names, stop=args.action == 'stop')


if __name__ == '__main__':
    main()
