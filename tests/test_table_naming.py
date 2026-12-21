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
        if sql.startswith('SELECT COLUMN_NAME FROM information_schema.COLUMNS'):
            return [dict(COLUMN_NAME=column) for column in ('owner_node', 'owner_until')]
        if 'information_schema.STATISTICS' in sql:
            if 'SELECT COLUMN_NAME' in sql:
                return [dict(COLUMN_NAME=c) for c in ('item_id', 'text_id', 'check_name')]
            return [{'1': 1}]
        if 'information_schema.TABLES' not in sql:
            raise AssertionError(sql)
        return [dict(TABLE_NAME=name, TABLE_TYPE=self.table_type, ENGINE=self.engine)
                for name in self.names if name in args]

    def execute(self, sql, args=()):
        self.ddl.append(sql)


class TableNamingTest(unittest.TestCase):
    def test_schema_defines_exact_eleven_zero_fk_tables(self):
        sql = (Path(__file__).resolve().parent.parent / 'datacollect/schema.sql').read_text()
        names = set(re.findall(r'CREATE TABLE IF NOT EXISTS (\w+) ', sql))
        self.assertEqual(names, set(TABLES))
        self.assertEqual(len(names), 11)
        self.assertNotRegex(sql, r'(?i)foreign\s+key|sample_group|dedup_scope')

    def test_init_accepts_empty_or_complete_set_and_refuses_partial(self):
        empty = SchemaStore(set())
        empty.init()
        self.assertEqual(len(empty.ddl), 11)

        complete = SchemaStore(TABLES)
        complete.init()
        self.assertEqual(len(complete.ddl), 11)

        partial = SchemaStore({'data_candidate'})
        with self.assertRaisesRegex(ValueError, 'Incomplete'):
            partial.init()
        self.assertFalse(partial.ddl)

    def test_init_requires_innodb_base_tables(self):
        for kind, engine in (('VIEW', None), ('BASE TABLE', 'MyISAM')):
            db = SchemaStore(TABLES, table_type=kind, engine=engine)
            with self.assertRaisesRegex(ValueError, 'InnoDB base table'):
                db.init()
            self.assertFalse(db.ddl)
