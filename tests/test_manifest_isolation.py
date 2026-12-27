"""No network or database: exercise the real CLI up to the worker boundary."""
import csv
import io
import json
import os
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import Mock, patch

from pymysql import err

from datacollect.__main__ import main
from datacollect.pipeline import FIELDS, manifest


def native(key, size='12'):
    return ['GitHub', 'example/' + key, 'repo', 'repo',
            'https://github.com/example/' + key + '/tree/' + 'a'*40,
            '', 'Test', 'Python', 'fixture', size]


class ManifestIsolationTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / 'input.csv'
        self.store = Mock()
        self.store.register.side_effect = lambda row: {'a.py': 11, 'c.py': 33}[row['project'].split('/')[1]]
        self.store.register_group.side_effect = lambda rows: [self.store.register(row) for row in rows]
        self.run_worker = Mock(return_value=[])

    def write(self, *rows):
        with self.path.open('w', encoding='utf-8', newline='') as stream:
            csv.writer(stream).writerows([FIELDS, native('a.py'), *rows, native('c.py')])

    def test_recovery_identifies_exact_attempt_and_retry_takes_no_worker(self):
        def command(cmd, *extra):
            argv = ['datacollect', cmd, '--item', '7', '--reason', 'fixture', *extra]
            with (patch('sys.argv', argv), patch('datacollect.__main__.Store', return_value=self.store),
                  patch('sys.stderr', io.StringIO()), redirect_stdout(io.StringIO())):
                main()

        for args in [('recover', '--worker', 'A'), ('recover', '--attempt', '13'),
                     ('recover', '--worker', 'A', '--attempt', '0'),
                     ('retry', '--worker', 'A'), ('retry', '--attempt', '13')]:
            with self.subTest(args=args), self.assertRaises(SystemExit):
                command(*args)
        self.store.retry.assert_not_called()
        command('recover', '--worker', 'A', '--attempt', '13')
        self.store.retry.assert_called_once_with(7, 'fixture', 'A', attempt=13)
        self.store.retry.reset_mock()
        command('retry')
        self.store.retry.assert_called_once_with(7, 'fixture')

    def invoke(self, command):
        output = io.StringIO()
        argv = ['datacollect', command, '--manifest', str(self.path)]
        if command == 'delivery':
            argv.extend(['--batch', 'fixture', '--directory', str(self.path.parent / 'delivery')])
        with (patch.dict(os.environ, DATACOLLECT_MERGED_BEFORE='2026-01-01T00:00:00Z'),
              patch('sys.argv', argv),
              patch('datacollect.__main__.Store', return_value=self.store),
              patch('datacollect.__main__.CounterTokens'),
              patch('datacollect.__main__.run', self.run_worker), redirect_stdout(output)):
            main()
        return json.loads(output.getvalue())

    def test_run_reports_only_last_status_per_processed_identity(self):
        self.write(native('a.py'))
        self.run_worker.return_value = [
            dict(item_id=11, status='queued'), dict(item_id=33, status='failed'),
            dict(item_id=11, status='pending_review')]
        report = self.invoke('run')
        self.assertEqual(report['processed_this_run'], 2)
        self.assertEqual(report['last_status_this_run'], {'failed': 1, 'pending_review': 1})

    def test_run_skips_bad_values_missing_extra_columns_and_bad_origin(self):
        foreign = native('foreign.py')
        foreign[4] = 'https://example.invalid/private-source'
        self.write(native('zero.py', '0'), native('bad.py', 'invalid'), foreign,
                   native('short.py')[:-1], native('extra.py') + ['extra'])
        report = self.invoke('run')
        self.assertEqual(report['registered_unique'], 2)
        self.assertEqual(self.run_worker.call_args.args[1], [11, 33])
        errors = report['manifest_errors']
        self.assertEqual([e['line'] for e in errors], [3, 4, 5, 6, 7])
        self.assertTrue(all(e['stage'] == 'validate' and e['reason'] for e in errors))
        self.assertEqual(errors[2]['project'], 'example/foreign.py')
        self.assertNotIn('private-source', str(errors))

    def test_register_conflict_and_mysql_row_errors_exclude_only_failed_ids(self):
        self.write(native('a.py', '99'), native('long.py'), native('locked.py'),
                   native('deadlock.py'), native('clash.py'))
        self.store.register_group.side_effect = err.DataError(1406, 'Page rolled back')
        self.store.register.side_effect = [
            11, ValueError('Existing object 11 has different registration'),
            err.DataError(1406, 'Data too long'), err.OperationalError(1205, 'Lock wait timeout'),
            err.OperationalError(1213, 'Deadlock'), err.IntegrityError(1062, 'Duplicate key'), 33]
        report = self.invoke('register')
        self.assertEqual(report['item_ids'], [11, 33])
        self.assertEqual([e['stage'] for e in report['manifest_errors']], ['register'] * 5)
        self.assertIn('object 11', report['manifest_errors'][0]['reason'])
        self.run_worker.assert_not_called()

    def test_parse_errors_do_not_consume_the_next_independent_row(self):
        for damaged in (b'"unterminated', b'x' * (csv.field_size_limit() + 1), b'\xff' + b',f' * 9):
            with self.subTest(prefix=damaged[:8]):
                self.write(['replace-me'])
                self.path.write_bytes(self.path.read_bytes().replace(b'replace-me', damaged))
                report = self.invoke('register')
                self.assertEqual(report['item_ids'], [11, 33])
                self.assertEqual([e['line'] for e in report['manifest_errors']], [3])

    def test_bad_header_and_connection_failure_remain_fatal(self):
        self.path.write_text('unexpected,header\n', encoding='utf-8')
        with self.assertRaisesRegex(ValueError, 'header'):
            self.invoke('run')
        self.store.register.assert_not_called()
        self.write()
        self.store.register.side_effect = err.OperationalError(2013, 'Lost connection')
        with self.assertRaises(err.OperationalError):
            self.invoke('run')
        self.run_worker.assert_not_called()

    def test_no_valid_rows_no_worker_and_read_paths_still_strict(self):
        self.write()
        self.path.write_bytes(self.path.read_bytes().replace(b',12\r\n', b',0\r\n'))
        report = self.invoke('run')
        self.assertEqual(report['processed_this_run'], 0)
        self.assertEqual(len(report['manifest_errors']), 2)
        self.run_worker.assert_not_called()
        for command in ('status', 'export', 'delivery'):
            with self.assertRaises(ValueError):
                self.invoke(command)
        self.store.lookup.assert_not_called()

    def test_clean_manifest_keeps_original_contract_and_quoted_fields(self):
        quoted = native('a.py')
        quoted[6] = 'example,\nsecond line'
        self.write(quoted)
        self.assertEqual(manifest(self.path)[1]['domain'], quoted[6])
        self.assertEqual(self.invoke('register'), {'item_ids': [11, 11, 33], 'registered_unique': 2})
        self.assertEqual(self.invoke('run'), {'processed_this_run': 0, 'registered_unique': 2})
        self.path.write_bytes(self.path.read_bytes().replace(b'\r\n', b'\r'))
        self.assertEqual(manifest(self.path)[1]['domain'], quoted[6])
