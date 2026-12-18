"""Origin-size correction tests use retained synthetic bytes and a transactional fake.

No trial database records are changed and no network requests are made.
"""
import copy
import csv
import io
import json
import tarfile
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from datacollect.pipeline import FIELDS, manifest
from scripts.reconcile_origin import CHECK, reconcile


class FakeConnection:
    def __init__(self, store):
        self.store = store
        self.saved = None
        self.commits = 0
        self.fail_commit = False

    def begin(self):
        self.saved = copy.deepcopy((self.store.records, self.store.reviews))

    def commit(self):
        if self.fail_commit:
            raise RuntimeError('simulated commit failure')
        self.commits += 1
        self.saved = None

    def rollback(self):
        if self.saved:
            self.store.records, self.store.reviews = self.saved
            self.saved = None


class FakeStore:
    def __init__(self, work, records, attempts):
        self.work = work
        self.records = records
        self.attempts = attempts
        self.reviews = []
        self.conn = FakeConnection(self)

    def items(self, ids):
        return [dict(self.records[i]) for i in ids if i in self.records]

    def query(self, sql, args):
        if sql.startswith('SELECT item_id FROM data_candidate'):
            return [{'item_id': args[0]}] if args[0] in self.records else []
        if sql.startswith('SELECT * FROM data_collection_attempt'):
            return copy.deepcopy(self.attempts.get(args[0], []))
        if sql.startswith('SELECT reason FROM data_review'):
            return [r for r in reversed(self.reviews) if r['item_id'] == args[0] and r['check_name'] == args[1]]
        raise AssertionError(sql)

    def execute(self, sql, args):
        if sql == 'UPDATE data_candidate SET expected_bytes=%s WHERE item_id=%s':
            self.records[args[1]]['expected_bytes'] = args[0]
            return
        raise AssertionError(sql)

    def event(self, item_id, check, result, reason):
        self.reviews.append(dict(item_id=item_id, check_name=check, result=result, reason=reason))


class ReconcileOriginTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.input = self.root / 'source.csv'
        self.output = self.root / 'corrected.csv'
        self.archive = self.root / 'project.tar.gz'
        (self.root / 'raw').mkdir()
        self.bodies = {'a.py': b'complete first original\n', 'b.py': b'complete second original\n'}
        self.rows = [dict(channel='GitHub', project='example/project', kind='code', native_key=path,
                          url=f'https://raw.githubusercontent.com/example/project/main/{path}',
                          rights_url='https://github.com/example/project/blob/main/LICENSE',
                          domain='Test', primary_language='Python', type='source', expected_bytes='5')
                     for path in self.bodies]
        self.write_manifest()
        self.write_archive()
        records, attempts = {}, {}
        for item_id, row in enumerate(self.rows, 1):
            size = len(self.bodies[row['native_key']])
            reason = f'ValueError: Incomplete/changed original: received {size}, expected 5'
            records[item_id] = dict(row, item_id=item_id, expected_bytes=5, status='failed', attempts=1,
                                    reason=reason, raw_location=None, text_location=None, text_bytes=None,
                                    token_count=None, duplicate_of=None)
            attempts[item_id] = [dict(attempt_id=item_id + 10, outcome='failed', ended_at='finished',
                                      bytes_in=size, reason=reason)]
            (self.root / 'raw' / f'{item_id}.{item_id + 10}.partial').write_bytes(self.bodies[row['native_key']])
        self.store = FakeStore(self.root, records, attempts)

    def write_manifest(self):
        with self.input.open('w', newline='', encoding='utf-8') as stream:
            writer = csv.DictWriter(stream, fieldnames=FIELDS)
            writer.writeheader()
            writer.writerows(self.rows)

    def write_archive(self, extras=()):
        with tarfile.open(self.archive, 'w:gz') as archive:
            for name, body in self.bodies.items():
                member = tarfile.TarInfo('project-main/' + name)
                member.size = len(body)
                archive.addfile(member, io.BytesIO(body))
            for member, body in extras:
                archive.addfile(member, io.BytesIO(body) if body is not None else None)

    def run_reconcile(self, ids=(1, 2), apply=False, output=None):
        return reconcile(self.store, self.input, 'example/project', self.archive, ids,
                         self.output if output is None else output, apply)

    def test_dry_run_is_read_only_and_explicit_selection(self):
        before = copy.deepcopy((self.store.records, self.store.attempts, self.store.reviews))
        result = self.run_reconcile(ids=[2])
        self.assertEqual(result['mode'], 'dry-run')
        self.assertEqual(result['eligible'], 1)
        self.assertEqual([r['item_id'] for r in result['objects']], [2])
        self.assertEqual(before, (self.store.records, self.store.attempts, self.store.reviews))
        self.assertEqual(self.store.conn.commits, 0)
        self.assertFalse(self.output.exists())

    def test_apply_retains_attempts_status_reason_original_manifest_and_is_idempotent(self):
        before_manifest = self.input.read_bytes()
        before_attempts = copy.deepcopy(self.store.attempts)
        before = copy.deepcopy(self.store.records)
        result = self.run_reconcile(ids=[1], apply=True)
        self.assertEqual(result['applied'], 1)
        self.assertEqual(self.store.conn.commits, 1)
        self.assertEqual(self.store.records[1], dict(before[1], expected_bytes=len(self.bodies['a.py'])))
        self.assertEqual(self.store.records[2], before[2])
        self.assertEqual(self.store.attempts, before_attempts)
        self.assertEqual(self.input.read_bytes(), before_manifest)
        self.assertNotIn(b'\r\n', self.output.read_bytes())
        self.assertEqual([int(r['expected_bytes']) for r in manifest(self.output)], [len(self.bodies['a.py']), 5])
        review = self.store.reviews[0]
        self.assertEqual(review['check_name'], CHECK)
        self.assertEqual(json.loads(review['reason'])['before_bytes'], 5)
        self.assertEqual(json.loads(review['reason'])['after_bytes'], len(self.bodies['a.py']))
        rerun = self.run_reconcile(ids=[1], apply=True)
        self.assertEqual(rerun['applied'], 0)
        self.assertEqual(rerun['objects'][0]['result'], 'already_reconciled')
        self.assertEqual(len(self.store.reviews), 1)

    def test_rejects_same_length_different_bytes_and_continues_independent_item(self):
        (self.root / 'raw/1.11.partial').write_bytes(b'X' * len(self.bodies['a.py']))
        result = self.run_reconcile(apply=True)
        self.assertEqual([r['result'] for r in result['objects']], ['ineligible', 'eligible'])
        self.assertEqual(result['applied'], 1)
        self.assertEqual(self.store.records[1]['expected_bytes'], 5)
        self.assertEqual(self.store.records[2]['expected_bytes'], len(self.bodies['b.py']))

    def test_rejects_ineligible_registration_and_history(self):
        initial = copy.deepcopy((self.store.records, self.store.attempts))
        cases = [
            ('status', lambda: self.store.records[1].update(status='pending_review')),
            ('wrong project', lambda: self.store.records[1].update(project='other/project')),
            ('registration changed', lambda: self.store.records[1].update(expected_bytes=6)),
            ('url changed', lambda: self.store.records[1].update(url='https://example.invalid/changed')),
            ('raw done', lambda: self.store.records[1].update(raw_location='saved.txt')),
            ('text done', lambda: self.store.records[1].update(token_count=33000)),
            ('history done', lambda: self.store.attempts[1][0].update(outcome='rejected')),
            ('attempt active', lambda: self.store.attempts[1][0].update(ended_at=None)),
            ('byte counter wrong', lambda: self.store.attempts[1][0].update(bytes_in=3)),
            ('history incomplete', lambda: self.store.records[1].update(attempts=2)),
            ('reason changed', lambda: self.store.records[1].update(reason='download interrupted')),
        ]
        for label, change in cases:
            with self.subTest(label=label):
                self.store.records, self.store.attempts = copy.deepcopy(initial)
                change()
                result = self.run_reconcile(ids=[1])
                self.assertEqual(result['eligible'], 0)
                self.assertEqual(result['objects'][0]['result'], 'ineligible')

    def test_old_registration_must_match_manifest(self):
        self.rows[0]['expected_bytes'] = '6'
        self.write_manifest()
        self.assertEqual(self.run_reconcile(ids=[1])['eligible'], 0)

    def test_duplicate_manifest_object_rejected(self):
        self.rows.append(dict(self.rows[0]))
        self.write_manifest()
        self.assertEqual(self.run_reconcile(ids=[1])['eligible'], 0)

    def test_duplicate_archive_member_rejected(self):
        member = tarfile.TarInfo('project-main/a.py')
        member.size = len(self.bodies['a.py'])
        self.write_archive([(member, self.bodies['a.py'])])
        self.assertEqual(self.run_reconcile(ids=[1])['eligible'], 0)

    def test_missing_archive_member_rejected(self):
        del self.bodies['a.py']
        self.write_archive()
        self.assertEqual(self.run_reconcile(ids=[1])['eligible'], 0)

    def test_nonregular_archive_member_rejected(self):
        del self.bodies['a.py']
        member = tarfile.TarInfo('project-main/a.py')
        member.type = tarfile.SYMTYPE
        member.linkname = 'b.py'
        self.write_archive([(member, None)])
        self.assertEqual(self.run_reconcile(ids=[1])['eligible'], 0)

    def test_missing_partial_and_completed_file_rejected(self):
        partial = self.root / 'raw/1.11.partial'
        partial.unlink()
        self.assertEqual(self.run_reconcile(ids=[1])['eligible'], 0)
        partial.write_bytes(self.bodies['a.py'])
        (self.root / 'raw/1.txt').write_bytes(self.bodies['a.py'])
        self.assertEqual(self.run_reconcile(ids=[1])['eligible'], 0)

    def test_transaction_rolls_back_on_commit_failure(self):
        before = copy.deepcopy(self.store.records)
        self.store.conn.fail_commit = True
        with self.assertRaisesRegex(RuntimeError, 'commit failure'):
            self.run_reconcile(apply=True)
        self.assertEqual(self.store.records, before)
        self.assertEqual(self.store.reviews, [])
        self.assertFalse(self.output.exists())
        self.assertEqual(list(self.root.glob('.reconcile-*')), [])

    def test_csv_staging_failure_makes_no_database_changes(self):
        before = copy.deepcopy(self.store.records)
        with patch('scripts.reconcile_origin.os.fsync', side_effect=OSError('disk full')):
            with self.assertRaisesRegex(OSError, 'disk full'):
                self.run_reconcile(apply=True)
        self.assertEqual(self.store.records, before)
        self.assertEqual(self.store.reviews, [])
        self.assertEqual(self.store.conn.commits, 0)
        self.assertFalse(self.output.exists())
        self.assertEqual(list(self.root.glob('.reconcile-*')), [])

    def test_csv_publish_failure_recovers_from_retained_review(self):
        with patch('scripts.reconcile_origin.os.link', side_effect=OSError('publish interrupted')):
            with self.assertRaisesRegex(OSError, 'Database correction committed'):
                self.run_reconcile(apply=True)
        self.assertEqual(self.store.conn.commits, 1)
        self.assertEqual(len(self.store.reviews), 2)
        self.assertFalse(self.output.exists())
        result = self.run_reconcile(apply=True)
        self.assertEqual(result['applied'], 0)
        self.assertEqual(len(self.store.reviews), 2)
        self.assertTrue(self.output.exists())

    def test_conflicting_output_and_input_overwrite_rejected(self):
        self.output.write_text('existing unrelated CSV')
        with self.assertRaisesRegex(ValueError, 'different contents'):
            self.run_reconcile(apply=True)
        self.assertEqual(self.store.conn.commits, 0)
        self.assertEqual(self.store.reviews, [])
        self.assertEqual(self.output.read_text(), 'existing unrelated CSV')
        with self.assertRaisesRegex(ValueError, 'overwrite'):
            self.run_reconcile(output=self.input, apply=True)


if __name__ == '__main__':
    unittest.main()
