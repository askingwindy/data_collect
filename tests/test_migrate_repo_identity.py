"""The one-off migration is exercised with an in-memory connection, never MySQL."""
from contextlib import redirect_stderr, redirect_stdout
from copy import deepcopy
import csv
import io
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from scripts import migrate_repo_identity as migration


def reviewed_rows():
    rows = []
    for source in [*range(1, 353), *migration.CONFLICTS, *range(900001, 900007)]:
        good = source >= 900001
        repo = f'R_Case{source}'
        historical = repo if good else f'R_case{source}'
        conflict = source in migration.CONFLICTS
        alias = f'other/project{source}'
        rows.append(dict(zip(migration.FIELDS, (
            str(source), f'org/project{source}', repo, alias, historical,
            '同 ID' if good else 'ID 仅大小写不同',
            str(migration.CONFLICTS.get(source, source + 3000000)),
            historical if conflict else repo, alias if conflict else f'Org/project{source}',
            '候选与来源 ID 不符' if conflict else '候选与来源 ID 一致'))))
    rows.append(dict(rows[0], 别名='other/second', 别名对应的历史平台ID='R_cAse1'))
    return rows


class MemoryConnection:
    def __init__(self, plan, collation='utf8mb4_0900_ai_ci'):
        self.collation = collation
        self.calls, self.sources, self.candidates = [], {}, {}
        self.transaction = None
        self.before_locked_read = None
        self.fail_update = False
        for source, group in plan.items():
            row = group[0]
            meta = dict(aliases=[r['别名'] for r in group],
                        pr_inventory=dict(cursor='keep', exhausted=True),
                        source_identity=dict(excluded=source in migration.CONFLICTS,
                                             exclusion_reason='repository_identity_mismatch',
                                             reason='keep', superseded_by=123456))
            self.sources[source] = dict(source_id=source, channel=b'GitHub',
                                       project=row['登记仓名'].encode(), github_repo_id=row['登记平台ID'],
                                       repo_meta=json.dumps(meta), updated_at='unchanged',
                                       queue_ready_at='keep', pr_refill_at='keep')
            item = int(row['整仓候选号'])
            inventory = dict(github_repo_id=row['候选平台ID'],
                             repository=dict(id=row['候选平台ID'], nameWithOwner=row['候选仓名']))
            self.candidates[item] = dict(item_id=item, source_id=source, kind=b'repo',
                                         boundary_note=json.dumps(dict(inventory=inventory)),
                                         status='failed', attempts=7, next_run_at='keep', native_key=b'repo')
        self.indexes = [dict(INDEX_NAME='uq_channel_repo_id', NON_UNIQUE=0, SEQ_IN_INDEX=n,
                             COLUMN_NAME=column, SUB_PART=None, COLLATION='A', INDEX_TYPE='BTREE')
                        for n, column in enumerate(('channel', 'github_repo_id'), 1)]

    def cursor(self):
        return MemoryCursor(self)

    def begin(self):
        self.calls.append(('BEGIN', ()))
        self.transaction = deepcopy(self.sources)

    def commit(self):
        self.calls.append(('COMMIT', ()))
        self.transaction = None

    def rollback(self):
        self.calls.append(('ROLLBACK', ()))
        self.sources = self.transaction
        self.transaction = None


class MemoryCursor:
    def __init__(self, connection):
        self.connection = connection
        self.rows, self.rowcount = [], 0

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def execute(self, sql, args=()):
        db = self.connection
        db.calls.append((sql, tuple(args)))
        if 'information_schema.COLUMNS' in sql:
            self.rows = [dict(COLUMN_TYPE='varchar(64)', CHARACTER_SET_NAME='utf8mb4',
                              COLLATION_NAME=db.collation, IS_NULLABLE='YES', COLUMN_DEFAULT=None,
                              EXTRA='', COLUMN_COMMENT='')]
        elif 'information_schema.STATISTICS' in sql:
            self.rows = deepcopy(db.indexes)
        elif sql == migration.ALTER:
            if db.transaction is not None:
                raise AssertionError('DDL must run outside the cleanup transaction')
            db.collation = 'utf8mb4_bin'
        elif sql.startswith('SELECT source_id,channel'):
            if sql.endswith('FOR UPDATE') and db.before_locked_read:
                db.before_locked_read(db)
            self.rows = [deepcopy(db.sources[sid]) for sid in args if sid in db.sources]
        elif sql.startswith('SELECT item_id,source_id'):
            self.rows = [deepcopy(db.candidates[item]) for item in args if item in db.candidates]
        elif sql.startswith('UPDATE data_source_registry'):
            if db.fail_update:
                raise RuntimeError('injected update failure')
            if db.transaction is None:
                raise AssertionError('Cleanup must run in a transaction')
            if "JSON_REMOVE(repo_meta,'$.aliases')" not in sql or 'updated_at=updated_at' not in sql:
                raise AssertionError('Only alias removal with timestamp preservation is allowed')
            for sid in args:
                meta = json.loads(db.sources[sid]['repo_meta'])
                del meta['aliases']
                db.sources[sid]['repo_meta'] = json.dumps(meta)
            self.rowcount = len(args)
        else:
            raise AssertionError(f'Unexpected SQL: {sql}')

    def fetchall(self):
        return self.rows


class RepoIdentityMigrationTests(unittest.TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / 'aliases.csv'
        self.rows = reviewed_rows()
        self.write_rows()
        self.plan = migration.read_plan(self.path)
        self.db = MemoryConnection(self.plan)

    def write_rows(self):
        with self.path.open('w', encoding='utf-8-sig', newline='') as handle:
            writer = csv.DictWriter(handle, migration.FIELDS)
            writer.writeheader()
            writer.writerows(self.rows)

    def run_migration(self, **kwargs):
        return migration.migrate(self.db, 'datacollect_rehearsal', self.plan, **kwargs)

    def test_default_mode_only_selects_and_reports_reviewed_scope(self):
        before = deepcopy(self.db.sources)
        result = self.run_migration()
        self.assertEqual(result['sources_to_clean'], 355)
        self.assertEqual(result['erroneous_relations'], 356)
        self.assertTrue(result['ddl_needed'])
        self.assertEqual(self.db.sources, before)
        self.assertTrue(all(sql.startswith('SELECT ') for sql, _ in self.db.calls))

    def test_apply_preserves_candidates_metadata_physical_fields_and_normal_aliases(self):
        sources, candidates, indexes = deepcopy(self.db.sources), deepcopy(self.db.candidates), deepcopy(self.db.indexes)
        result = self.run_migration(apply=True)
        self.assertEqual(result['sources_changed'], 355)
        self.assertTrue(result['ddl_applied'])
        for sid, previous in sources.items():
            expected = deepcopy(previous)
            if sid < 900001:
                meta = json.loads(expected['repo_meta'])
                del meta['aliases']
                expected['repo_meta'] = json.dumps(meta)
            self.assertEqual(self.db.sources[sid], expected)
        self.assertEqual(self.db.candidates, candidates)
        self.assertEqual(self.db.indexes, indexes)
        sql = [call[0] for call in self.db.calls]
        self.assertLess(sql.index(migration.ALTER), sql.index('BEGIN'))
        self.assertTrue(any(call.endswith('FOR UPDATE') for call in sql))
        self.assertEqual(sql[-1], 'COMMIT')

    def test_already_altered_column_resumes_and_completed_rerun_changes_nothing(self):
        self.db.collation = 'utf8mb4_bin'
        first = self.run_migration(apply=True)
        self.assertFalse(first['ddl_applied'])
        self.assertEqual(first['sources_changed'], 355)
        self.db.calls.clear()
        second = self.run_migration(apply=True)
        self.assertEqual(second['sources_changed'], 0)
        self.assertFalse(any(sql.startswith(('ALTER ', 'UPDATE ')) for sql, _ in self.db.calls))

    def test_invalid_csv_is_rejected_before_connection(self):
        self.rows[0]['别名对应的历史平台ID'] = 'R_unrelated'
        self.write_rows()
        with patch('pymysql.connect') as connect, self.assertRaises(ValueError):
            migration.main(['--socket', '/tmp/mysql.sock', '--database', 'datacollect_dev',
                            '--aliases', str(self.path), '--apply'])
        connect.assert_not_called()

    def test_incomplete_or_duplicate_report_is_rejected(self):
        for rows in (self.rows[:-1], [*self.rows[:-1], self.rows[0]]):
            self.rows = rows
            self.write_rows()
            with self.assertRaises(ValueError):
                migration.read_plan(self.path)

    def test_unreviewed_alias_prevents_ddl(self):
        source = self.db.sources[1]
        meta = json.loads(source['repo_meta'])
        meta['aliases'].append('unexpected/new')
        source['repo_meta'] = json.dumps(meta)
        with self.assertRaisesRegex(ValueError, 'Current aliases differ'):
            self.run_migration(apply=True)
        self.assertFalse(any(sql.startswith('ALTER ') for sql, _ in self.db.calls))

    def test_partly_cleaned_or_empty_alias_array_is_rejected(self):
        for empty_array in (True, False):
            self.db = MemoryConnection(self.plan)
            meta = json.loads(self.db.sources[1]['repo_meta'])
            if empty_array:
                meta['aliases'] = []
            else:
                del meta['aliases']
            self.db.sources[1]['repo_meta'] = json.dumps(meta)
            with self.assertRaises(ValueError):
                self.run_migration(apply=True)

    def test_source_id_case_candidate_binding_and_both_inventory_ids_are_checked(self):
        changes = [('source', 'github_repo_id', 'R_case1'), ('candidate', 'source_id', 99999),
                   ('candidate', 'kind', b'pr'), ('candidate', 'native_key', b'wrong'),
                   ('inventory', 'github_repo_id', 'R_case1'),
                   ('repository', 'id', 'R_case1'), ('repository', 'nameWithOwner', 'wrong/name')]
        for target, key, value in changes:
            with self.subTest(target=target, key=key):
                self.db = MemoryConnection(self.plan)
                candidate = self.db.candidates[int(self.plan[1][0]['整仓候选号'])]
                if target in ('source', 'candidate'):
                    (self.db.sources[1] if target == 'source' else candidate)[key] = value
                else:
                    boundary = json.loads(candidate['boundary_note'])
                    obj = boundary['inventory'] if target == 'inventory' else boundary['inventory']['repository']
                    obj[key] = value
                    candidate['boundary_note'] = json.dumps(boundary)
                with self.assertRaises(ValueError):
                    self.run_migration(apply=True)
                self.assertFalse(any(sql.startswith('ALTER ') for sql, _ in self.db.calls))

    def test_each_conflict_must_remain_excluded(self):
        for sid in migration.CONFLICTS:
            self.db = MemoryConnection(self.plan)
            meta = json.loads(self.db.sources[sid]['repo_meta'])
            meta['source_identity']['excluded'] = False
            self.db.sources[sid]['repo_meta'] = json.dumps(meta)
            with self.assertRaisesRegex(ValueError, 'explicitly excluded'):
                self.run_migration(apply=True)

    def test_locked_preflight_rejects_drift_and_rolls_back(self):
        def drift(db):
            db.sources[1]['github_repo_id'] = 'R_changed'
        self.db.before_locked_read = drift
        before = deepcopy(self.db.sources)
        with self.assertRaises(ValueError):
            self.run_migration(apply=True)
        self.assertEqual(self.db.sources, before)
        self.assertEqual(self.db.collation, 'utf8mb4_bin')
        self.assertEqual(self.db.calls[-1][0], 'ROLLBACK')

    def test_cleanup_failure_keeps_ddl_and_rolls_back_transaction(self):
        before = deepcopy(self.db.sources)
        self.db.fail_update = True
        with self.assertRaisesRegex(RuntimeError, 'injected'):
            self.run_migration(apply=True)
        self.assertEqual(self.db.sources, before)
        self.assertEqual(self.db.collation, 'utf8mb4_bin')
        self.assertEqual(self.db.calls[-1][0], 'ROLLBACK')

    def test_unique_index_is_required(self):
        self.db.indexes[0]['NON_UNIQUE'] = 1
        with self.assertRaisesRegex(ValueError, 'unique key'):
            self.run_migration(apply=True)

    def test_unreviewed_collation_and_changed_exclusion_reason_are_rejected(self):
        self.db.collation = 'utf8mb4_unicode_ci'
        with self.assertRaisesRegex(ValueError, 'Column attributes'):
            self.run_migration(apply=True)
        self.db = MemoryConnection(self.plan)
        sid = next(iter(migration.CONFLICTS))
        meta = json.loads(self.db.sources[sid]['repo_meta'])
        meta['source_identity']['exclusion_reason'] = 'different'
        self.db.sources[sid]['repo_meta'] = json.dumps(meta)
        with self.assertRaisesRegex(ValueError, 'explicitly excluded'):
            self.run_migration(apply=True)

    def test_cli_rejects_other_database_or_relative_socket_without_connecting(self):
        with patch('pymysql.connect') as connect, redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
            for socket, database in (('/tmp/mysql.sock', 'production'), ('mysql.sock', 'datacollect_dev')):
                with self.subTest(socket=socket, database=database), self.assertRaises(SystemExit):
                    migration.main(['--socket', socket, '--database', database, '--aliases', str(self.path)])
        connect.assert_not_called()


if __name__ == '__main__':
    unittest.main()
