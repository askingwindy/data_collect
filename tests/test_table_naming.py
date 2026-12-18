import unittest
from pathlib import Path
import re

from datacollect.store import Store, TABLE_NAMES


class NamingStore(Store):
    """Record DDL without requiring a database for migration preflight tests."""
    def __init__(self, names, *, table_type='BASE TABLE', engine='InnoDB'):
        self.names = names
        self.table_type = table_type
        self.engine = engine
        self.ddl = []

    def query(self, sql, args=()):
        if 'information_schema.TABLES' not in sql:
            raise AssertionError(sql)
        return [dict(TABLE_NAME=name, TABLE_TYPE=self.table_type, ENGINE=self.engine) for name in self.names
                if name in args]

    def execute(self, sql, args=()):
        self.ddl.append(sql)
        if sql.startswith('RENAME TABLE '):
            self.names = set(TABLE_NAMES.values())


class TableNamingTest(unittest.TestCase):
    def test_schema_and_transition_have_same_business_tables(self):
        names = set(re.findall(r'CREATE TABLE IF NOT EXISTS (\w+) ',
                              (Path(__file__).resolve().parent.parent / 'datacollect/schema.sql').read_text()))
        self.assertEqual(names, set(TABLE_NAMES.values()))
        self.assertEqual(TABLE_NAMES['item'], 'data_candidate')
        self.assertEqual(len(names), 8)

    def test_preview_then_one_atomic_statement_and_repeat_noop(self):
        db = NamingStore(set(TABLE_NAMES))
        self.assertEqual(db.migrate_table_names()['status'], 'pending')
        self.assertFalse(db.ddl)
        self.assertEqual(db.migrate_table_names(apply=True)['status'], 'renamed')
        self.assertEqual(db.ddl, ['RENAME TABLE ' + ', '.join(
            f'`{before}` TO `{after}`' for before, after in TABLE_NAMES.items())])
        self.assertEqual(db.migrate_table_names(apply=True)['status'], 'already_renamed')
        self.assertEqual(len(db.ddl), 1)

    def test_wrong_table_sets_refuse_existing_data_changes(self):
        old, new = set(TABLE_NAMES), set(TABLE_NAMES.values())
        for names in (set(), old - {'source'}, new - {'data_candidate'}, old | {'data_candidate'},
                      (old - {'item'}) | {'data_candidate'}):
            with self.subTest(names=names):
                db = NamingStore(names)
                with self.assertRaises(ValueError):
                    db.migrate_table_names(apply=True)
                self.assertFalse(db.ddl)

    def test_init_refuses_legacy_before_create_and_rename_requires_innodb(self):
        db = NamingStore({'item'})
        with self.assertRaisesRegex(ValueError, 'Legacy'):
            db.init()
        self.assertFalse(db.ddl)
        db = NamingStore({'data_candidate'})
        with self.assertRaisesRegex(ValueError, 'Incomplete'):
            db.init()
        self.assertFalse(db.ddl)
        for kind, engine in (('VIEW', None), ('BASE TABLE', 'MyISAM')):
            db = NamingStore(set(TABLE_NAMES), table_type=kind, engine=engine)
            with self.assertRaisesRegex(ValueError, 'InnoDB base table'):
                db.migrate_table_names(apply=True)
            self.assertFalse(db.ddl)
