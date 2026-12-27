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
        if 'information_schema.STATISTICS' in sql:
            block = next(part for part in schema.split(';') if 'CREATE TABLE IF NOT EXISTS ' + args[0] + ' ' in part)
            return [dict(INDEX_NAME=name, COLUMN_NAME=column.strip().split()[0], COLLATION='D' if column.strip().endswith(' DESC') else 'A')
                    for name,columns in re.findall(r'KEY (\w+) \(([^)]*)\)',block)
                    for column in columns.split(',')]
        if sql.startswith('SELECT source_id FROM data_source_registry WHERE '):
            return []
        if 'information_schema.TABLES' not in sql:
            raise AssertionError(sql)
        return [dict(TABLE_NAME=name, TABLE_TYPE=self.table_type, ENGINE=self.engine)
                for name in self.names if name in args]

    def execute(self, sql, args=()):
        self.ddl.append(sql)


class TableNamingTest(unittest.TestCase):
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

    def test_band_first_star_indexes_upgrade_in_one_alter_without_business_updates(self):
        class BandFirstSchemaStore(SchemaStore):
            band_first = True

            def query(self, sql, args=()):
                rows = super().query(sql, args)
                if self.band_first and 'information_schema.STATISTICS' in sql and args[0] == 'data_source_registry':
                    names = {'pr_star_queue': ('pr_scheduled','pr_queue_at'),
                             'pr_star_refill': ('refill_scheduled','pr_refill_at')}
                    rows = [row for row in rows if row['INDEX_NAME'] not in names]
                    for name, (ready, due) in names.items():
                        columns = ['shard_id',ready,'pr_reprobe_at','repo_star_band','pr_rotation',
                                   'pr_priority','repo_star_sort DESC','repo_pr_band',due,'source_id']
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
        self.assertEqual(changes[0].count('DROP INDEX'),2)
        self.assertEqual(changes[0].count('repo_star_band,repo_pr_band,repo_star_sort DESC,pr_rotation,pr_priority'),2)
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
