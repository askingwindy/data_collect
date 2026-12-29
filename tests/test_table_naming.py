import unittest
from pathlib import Path
import re

from datacollect.store import Store, TABLES


class SchemaStore(Store):
    """Record DDL without requiring a database for schema preflight tests."""
    def __init__(self, names, *, table_type='BASE TABLE', engine='InnoDB'):
        self.names = set(names)
        self.table_type = table_type
        self.engine = engine
        self.ddl = []

    def query(self, sql, args=()):
        schema = Path(__file__).resolve().parent.parent.joinpath('datacollect/schema.sql').read_text()
        if sql.startswith('SELECT COLUMN_NAME,COLUMN_TYPE FROM information_schema.COLUMNS'):
            block = next(part for part in schema.split(';') if 'CREATE TABLE IF NOT EXISTS ' + args[0] + ' ' in part)
            return [dict(COLUMN_NAME=name,COLUMN_TYPE='bigint unsigned' if name=='pr_rotation' else '') for name in re.findall(r'^  (\w+)\s+', block, re.M)
                    if name not in ('KEY','UNIQUE','CHECK')]
        if 'information_schema.STATISTICS' in sql and "INDEX_NAME='by_source_item'" in sql:
            return [dict(INDEX_NAME='by_source_item', COLUMN_NAME=name, COLLATION='A',
                         SUB_PART=None, IS_VISIBLE='YES') for name in ('source_id', 'item_id')]
        if 'information_schema.STATISTICS' in sql:
            block = next(part for part in schema.split(';') if 'CREATE TABLE IF NOT EXISTS ' + args[0] + ' ' in part)
            return [dict(INDEX_NAME=name, COLUMN_NAME=column.strip().split()[0], COLLATION='D' if column.strip().endswith(' DESC') else 'A')
                    for name,columns in re.findall(r'KEY (\w+) \(([^)]*)\)',block)
                    for column in columns.split(',')]
        if sql.startswith('SELECT COLLATION_NAME FROM information_schema.COLUMNS'):
            return [dict(COLLATION_NAME='utf8mb4_bin')]
        if 'information_schema.TABLE_CONSTRAINTS' in sql:
            return [dict(n=0)]
        if sql.startswith('SELECT source_id FROM data_source_registry WHERE '):
            return []
        if 'information_schema.TABLES' not in sql:
            raise AssertionError(sql)
        return [dict(TABLE_NAME=name, TABLE_TYPE=self.table_type, ENGINE=self.engine)
                for name in self.names if not args or name in args]

    def execute(self, sql, args=()):
        self.ddl.append(sql)


class TableNamingTest(unittest.TestCase):
    def test_schema_report_reuses_read_only_schedule_contract(self):
        db = SchemaStore(TABLES)
        report = db.schema_report()
        self.assertEqual(set(report['tables']), TABLES)
        self.assertEqual(report['github_repo_id_collation'], 'utf8mb4_bin')
        self.assertTrue(report['scheduling_ready'])
        self.assertFalse(db.ddl)

    def test_schema_report_detects_missing_column_and_real_index_definitions(self):
        class ChangedSchemaStore(SchemaStore):
            def __init__(self, fault):
                super().__init__(TABLES)
                self.fault = fault

            def query(self, sql, args=()):
                rows = super().query(sql, args)
                if 'information_schema.COLUMNS' in sql and self.fault == 'missing_column':
                    rows = [row for row in rows if row.get('COLUMN_NAME') != 'repo_pr_sort']
                if 'information_schema.STATISTICS' in sql:
                    for row in rows:
                        if row['INDEX_NAME'] == 'pr_star_queue':
                            if self.fault == 'old_index' and row['COLUMN_NAME'] == 'repo_pr_sort':
                                row['COLUMN_NAME'] = 'repo_pr_band'
                            if self.fault in ('ascending', 'ascending_invisible') and row['COLUMN_NAME'] == 'repo_pr_sort':
                                row['COLLATION'] = 'A'
                            if self.fault in ('invisible', 'ascending_invisible'):
                                row['IS_VISIBLE'] = 'NO'
                    if self.fault == 'reordered' and args[0] == 'data_source_registry':
                        positions = [i for i, row in enumerate(rows) if row['INDEX_NAME'] == 'pr_star_queue'
                                     and row['COLUMN_NAME'] in ('repo_pr_sort', 'repo_star_sort')]
                        a, b = positions
                        rows[a], rows[b] = rows[b], rows[a]
                    if self.fault == 'missing_index':
                        rows = [row for row in rows if row['INDEX_NAME'] != 'source_lane']
                return rows

        for fault in ('missing_column', 'old_index', 'ascending', 'reordered', 'invisible', 'ascending_invisible', 'missing_index'):
            with self.subTest(fault=fault):
                db = ChangedSchemaStore(fault)
                self.assertFalse(db.schema_report()['scheduling_ready'])
                if fault == 'invisible':
                    self.assertEqual(db._queue_ddl(), [
                        'ALTER TABLE data_source_registry ALTER INDEX pr_star_queue VISIBLE'])
                elif fault == 'ascending_invisible':
                    changes = db._queue_ddl()
                    self.assertEqual(len(changes), 1)
                    self.assertIn('DROP INDEX pr_star_queue, ADD INDEX pr_star_queue ', changes[0])
                    self.assertNotIn('ALTER INDEX', changes[0])
                self.assertFalse(db.ddl)

    def test_schema_report_reads_actual_identity_collation(self):
        class IdentitySchemaStore(SchemaStore):
            def query(self, sql, args=()):
                if sql.startswith('SELECT COLLATION_NAME FROM information_schema.COLUMNS'):
                    return [] if self.collation is None else [dict(COLLATION_NAME=self.collation)]
                return super().query(sql, args)

        for collation in (None, 'utf8mb4_0900_ai_ci', 'utf8mb4_bin'):
            with self.subTest(collation=collation):
                db = IdentitySchemaStore(TABLES)
                db.collation = collation
                self.assertEqual(db.schema_report()['github_repo_id_collation'], collation)
                self.assertFalse(db.ddl)

    def test_schema_defines_exact_five_zero_fk_tables(self):
        sql = (Path(__file__).resolve().parent.parent / 'datacollect/schema.sql').read_text()
        names = set(re.findall(r'CREATE TABLE IF NOT EXISTS (\w+) ', sql))
        self.assertEqual(names, set(TABLES))
        self.assertEqual(len(names), 5)
        self.assertNotRegex(sql, r'(?i)foreign\s+key|sample_group|dedup_scope')

    def test_init_accepts_empty_or_complete_set_and_refuses_partial(self):
        empty = SchemaStore(set())
        empty.init()
        self.assertEqual(len(empty.ddl), 5)

        complete = SchemaStore(TABLES)
        complete.init()
        self.assertEqual(len(complete.ddl), 5)

        partial = SchemaStore({'data_candidate'})
        with self.assertRaisesRegex(ValueError, 'Incomplete'):
            partial.init()
        self.assertFalse(partial.ddl)

    def test_merged_band_indexes_upgrade_in_one_alter_without_business_updates(self):
        class BandFirstSchemaStore(SchemaStore):
            band_first = True

            def query(self, sql, args=()):
                rows = super().query(sql, args)
                if self.band_first and 'information_schema.COLUMNS' in sql and args[0] == 'data_source_registry':
                    rows = [row for row in rows if row['COLUMN_NAME'] != 'repo_pr_sort']
                if self.band_first and 'information_schema.STATISTICS' in sql and args[0] == 'data_source_registry':
                    names = {'repo_star_queue': ('repo_scheduled','repo_queue_at'),
                             'pr_star_queue': ('pr_scheduled','pr_queue_at'),
                             'pr_star_refill': ('refill_scheduled','pr_refill_at')}
                    rows = [row for row in rows if row['INDEX_NAME'] not in names]
                    for name, (ready, due) in names.items():
                        columns = ['shard_id',ready]
                        if name != 'repo_star_queue':
                            columns += ['pr_reprobe_at']
                        columns += ['repo_star_band','repo_pr_band','repo_star_sort DESC']
                        if name != 'repo_star_queue':
                            columns += ['pr_rotation','pr_priority']
                        columns += [due,'source_id']
                        rows.extend(dict(INDEX_NAME=name,COLUMN_NAME=part.split()[0],
                                         COLLATION='D' if part.endswith(' DESC') else 'A')
                                    for part in columns)
                return rows

            def execute(self, sql, args=()):
                super().execute(sql, args)
                if sql.startswith('ALTER TABLE data_source_registry '):
                    self.band_first = False

        db = BandFirstSchemaStore(TABLES)
        db.init()
        changes = [sql for sql in db.ddl if sql.startswith('ALTER TABLE')]
        self.assertEqual(len(changes),1)
        self.assertEqual(changes[0].count('DROP INDEX'),3)
        self.assertIn('ADD COLUMN repo_pr_sort BIGINT GENERATED ALWAYS AS',changes[0])
        self.assertEqual(changes[0].count('repo_star_band,repo_pr_sort DESC,repo_star_sort DESC'),3)
        self.assertFalse(any(sql.startswith('UPDATE') for sql in db.ddl))
        self.assertEqual(db._queue_ddl(),[])
        db.ddl.clear()
        db.init()
        self.assertFalse(any(sql.startswith('ALTER TABLE') for sql in db.ddl))
        self.assertFalse(any(sql.startswith('UPDATE') for sql in db.ddl))

    def test_init_requires_innodb_base_tables(self):
        for kind, engine in (('VIEW', None), ('BASE TABLE', 'MyISAM')):
            db = SchemaStore(TABLES, table_type=kind, engine=engine)
            with self.assertRaisesRegex(ValueError, 'InnoDB base table'):
                db.init()
            self.assertFalse(db.ddl)
