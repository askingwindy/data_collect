"""Exercise local worker discovery and orderly shutdown without touching live workers."""
import signal
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch, call, Mock

from scripts import dev_workers as workers


class DevWorkers(unittest.TestCase):
    def test_only_github_roles_load_local_credential_and_keeps_it_out_of_commands(self):
        key = workers.GITHUB_TOKEN
        with (TemporaryDirectory() as temp, patch.dict(workers.os.environ, {}, clear=True),
              patch.object(workers, 'ROOT', Path(temp)), patch.object(workers, 'active', return_value=None),
              patch.object(workers.os, 'chdir'),
              patch.object(workers.os, 'dup2'), patch.object(workers.os, 'execv') as launch):
            root = Path(temp)
            (root/'commands.json').write_text('{"feeder": ["scripts/discover_github.py", "--register"]}')
            for quote in ('', '"', "'"):
                workers.os.environ.pop(key, None)
                (root/'.env.txt').write_bytes(
                    f'OTHER=$(false)\r\nexport {key} = {quote}fixture_only{quote} # dev\r\n'.encode())
                workers.run('feeder', root)
                self.assertEqual(workers.os.environ[key], 'fixture_only')
                self.assertNotIn('OTHER', workers.os.environ)
                self.assertNotIn('fixture_only', ' '.join(launch.call_args.args[1]))
                self.assertNotIn('fixture_only', (root/'feeder.log').read_text())
            for name in ('collect', 'collect-2'):
                workers.configure_github_token(name)
                self.assertEqual(workers.os.environ[key], 'fixture_only')
            for name in ('merge', 'metrics', 'low', 'cpu', 'quality'):
                workers.os.environ[key] = 'inherited'
                workers.configure_github_token(name)
                self.assertNotIn(key, workers.os.environ)

    def test_local_credential_fallback_rejects_expressions_without_echoing_values(self):
        key = workers.GITHUB_TOKEN
        with (TemporaryDirectory() as temp, patch.dict(workers.os.environ, {}, clear=True),
              patch.object(workers, 'ROOT', Path(temp))):
            workers.configure_github_token('feeder')
            self.assertNotIn(key, workers.os.environ)
            path = Path(temp)/'.env.txt'
            path.write_text(f'{key}=local_fixture\n')
            workers.os.environ[key] = ''
            workers.configure_github_token('feeder')
            self.assertEqual(workers.os.environ[key], 'local_fixture')
            path.write_text(f'{key}=$(echo secret-expression)\n')
            workers.os.environ[key] = 'parent'
            workers.configure_github_token('feeder')
            self.assertEqual(workers.os.environ.pop(key), 'parent')
            with self.assertRaises(ValueError) as error:
                workers.configure_github_token('feeder')
            self.assertNotIn('secret-expression', str(error.exception))
            self.assertNotIn(key, workers.os.environ)

    def test_names_and_pid_check(self):
        with TemporaryDirectory() as temp:
            folder = Path(temp)
            for name in ['cpu-2', 'collect', 'cpu', 'collect-2', 'other', 'low-2']:
                (folder / (name + '.pid')).write_text('103')
            self.assertEqual(workers.members(folder), ['collect', 'collect-2', 'cpu', 'cpu-2'])
            for name in ('collect-1', 'collect-02', 'quality-2', 'cpu-0', '../cpu'):
                with self.assertRaises(ValueError):
                    workers.command(name, folder)
            cmd = workers.command('collect-2', folder)
            self.assertEqual(cmd, ['-m', 'datacollect', 'run', '--continuous', '--worker', 'dev-collect-2'])
            process = Mock(stdout='/python -u ' + ' '.join(cmd), returncode=0)
            with patch.object(workers.subprocess, 'run', return_value=process):
                self.assertEqual(workers.active('collect-2', folder), 103)
                with self.assertRaises(RuntimeError):
                    workers.active('collect', folder)

    def test_peers_signaled_before_wait_and_status_read_only(self):
        seen = []
        def active(name, directory):
            seen.append(name)
            return None if name in seen[:-1] else {'collect': 12, 'collect-2': 13, 'cpu': 14}[name]
        with patch.object(workers, 'active', side_effect=active), patch.object(workers.os, 'kill') as kill:
            names = ['cpu', 'collect', 'collect-2']
            workers.inspect_workers(names)
            kill.assert_not_called()
            seen.clear()
            workers.inspect_workers(names, stop=True)
            self.assertEqual(seen, ['collect', 'collect-2', 'collect', 'collect-2', 'cpu', 'cpu'])
            self.assertEqual(kill.call_args_list, [call(i, signal.SIGTERM) for i in (12, 13, 14)])

    def test_unrelated_stale_pid_does_not_interrupt_healthy_peers(self):
        with (patch.object(workers, 'active', side_effect=[RuntimeError('stale'), 15, None]),
              patch.object(workers.os, 'kill') as kill):
            with self.assertRaisesRegex(RuntimeError, 'stale'):
                workers.inspect_workers(['collect', 'collect-2'], stop=True)
            kill.assert_called_once_with(15, signal.SIGTERM)
