import unittest
from scripts.balance_repo_shards import plan, remaining, main, read_rows, SELECT
from unittest.mock import Mock


def row(sid, prs=100, stars=10000, shard=1, **extra):
    return dict(source_id=sid, shard_id=shard, repo_star_band=next(i for i,t in enumerate((100000,50000,10000,1000,0,-1)) if stars>=t),
                repo_meta=dict(merged_prs=prs), **extra)


class BalanceRepoShardsTests(unittest.TestCase):
    def test_read_rows_sorts_source_ids_without_sorting_json_in_mysql(self):
        store = Mock()
        store.query.return_value = [row(20), row(3), row(11)]
        self.assertNotIn('ORDER BY s.source_id', SELECT)
        self.assertEqual([r['source_id'] for r in read_rows(store)], [3, 11, 20])
        store.query.assert_called_once_with(SELECT)

    def test_balances_and_is_stable_after_apply(self):
        rows = [row(i, prs=1000-i*7) for i in range(1, 101)]
        assignments, loads, _ = plan(rows, (1, 2, 3, 4))
        self.assertLess(max(loads.values()) / (sum(loads.values()) / 4), 1.02)
        updated = {a['source_id']: a['shard_id'] for a in assignments}
        for r in rows:
            r['shard_id'] = updated[r['source_id']]
        again, _, _ = plan(list(reversed(rows)), (4, 2, 1, 3))
        self.assertTrue(all(a['old_shard'] == a['shard_id'] for a in again))

    def test_remaining_subtracts_finished_and_preserves_unknown(self):
        self.assertEqual(remaining(row(1, finished_prs=75, queued_prs=10)), 25)
        unknown = row(2)
        unknown['repo_meta'] = {}
        self.assertEqual(remaining(unknown), 1)
        unknown['repo_meta'] = {'merged_prs': True}
        self.assertEqual(remaining(unknown), 1)
        unknown['repo_meta']['pr_inventory'] = {'exhausted': True}
        self.assertEqual(remaining(unknown), 0)

    def test_protects_groups_and_ownership(self):
        rows = [row(i) for i in range(1, 7)]
        rows[0]['repo_meta']['pr_inventory'] = {'sealed': 4}
        rows[1]['repo_meta']['pr_inventory'] = {'closed_reason': 'low_yield'}
        rows[2]['working'] = 1
        rows[3]['refill_owner'] = 83
        rows[4]['repo_meta']['source_identity'] = {'excluded': True}
        assignments, loads, skipped = plan(rows, (1, 2))
        self.assertEqual([a['source_id'] for a in assignments], [6])
        self.assertEqual(len(skipped), 5)
        self.assertEqual(sum(loads.values()), 300)

    def test_star_band_precedes_volume(self):
        assignments, _, _ = plan([row(1, prs=2, stars=100000), row(2, prs=900)], (1, 2))
        self.assertEqual([a['source_id'] for a in assignments], [1, 2])

    def test_invalid_shards(self):
        for shards in ((), (0,), (65536,)):
            with self.assertRaises(ValueError):
                plan([], shards)

    def test_wrong_database_rejected_before_connect(self):
        with self.assertRaises(SystemExit):
            main(['--database', 'not_the_configured_database', '--shards', '1,2'])


class FakeStore:
    def __init__(self, *, working=0, sealed=False, lock=True, finished=0):
        self.conn = self
        self.events = []
        self.working, self.sealed, self.lock, self.finished = working, sealed, lock, finished

    def _refill_lock_name(self, sid):
        return f'dc:pr:isolated:{sid}'

    def query(self, sql, args=()):
        self.events.append(sql)
        if 'GET_LOCK' in sql:
            return [{'acquired': int(self.lock)}]
        if 'RELEASE_LOCK' in sql:
            return [{}]
        if 'FOR UPDATE' in sql:
            r = row(1)
            if self.sealed:
                r['repo_meta']['pr_inventory'] = {'sealed': 'batch'}
            return [r]
        return [dict(working=self.working, queued_prs=0, queued_repos=0,
                     finished_prs=self.finished)]

    def execute(self, sql, args=()):
        self.events.append(sql)

    def begin(self):
        self.events.append('begin')

    def commit(self):
        self.events.append('commit')

    def rollback(self):
        self.events.append('rollback')


class ApplyBalanceTests(unittest.TestCase):
    def test_updates_only_shard_and_commits(self):
        from scripts.balance_repo_shards import apply_plan
        store = FakeStore()
        result = apply_plan(store, [dict(source_id=1, old_shard=1, shard_id=2)])
        self.assertEqual(result['changed'], 1)
        updates = [s for s in store.events if s.startswith('UPDATE')]
        self.assertEqual(updates, ['UPDATE data_source_registry SET shard_id=%s WHERE source_id=%s'])
        self.assertIn('commit', store.events)
        self.assertIn('RELEASE_LOCK', store.events[-1])

    def test_rechecks_busy_closed_and_completed(self):
        from scripts.balance_repo_shards import apply_plan
        for kwargs in (dict(working=1), dict(sealed=True), dict(lock=False), dict(finished=100)):
            with self.subTest(kwargs=kwargs):
                store = FakeStore(**kwargs)
                result = apply_plan(store, [dict(source_id=1, old_shard=1, shard_id=2)])
                self.assertEqual(result['changed'], 0)
                self.assertEqual(result['skipped_changed_or_busy'], [1])
                self.assertFalse(any(s.startswith('UPDATE') for s in store.events))

    def test_apply_requires_stop_declaration_before_connect(self):
        import os
        from unittest.mock import patch
        with patch.dict(os.environ, {'DATACOLLECT_DB_NAME': 'isolated'}):
            with self.assertRaises(SystemExit):
                main(['--database', 'isolated', '--shards', '1,2', '--apply'])


import os
import time
from unittest.mock import patch


@unittest.skipUnless(os.environ.get('DATACOLLECT_ENGINE_TESTS') == '1', 'Requires isolated MySQL')
class BalanceMySQLTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from datacollect.store import Store
        if os.environ.get('DATACOLLECT_DB_NAME') != 'datacollect_engine_test':
            raise RuntimeError('Launch through the isolated engine test environment')
        cls.admin = Store()
        cls.database = f'datacollect_balance_test_{os.getpid()}_{time.time_ns() % 1000000}'
        cls.admin.execute(f'CREATE DATABASE `{cls.database}` CHARACTER SET utf8mb4')
        cls.environment = patch.dict(os.environ, DATACOLLECT_DB_NAME=cls.database)
        cls.environment.start()
        cls.db = Store()
        cls.db.init()

    @classmethod
    def tearDownClass(cls):
        cls.db.close()
        cls.environment.stop()
        cls.admin.execute(f'DROP DATABASE `{cls.database}`')
        cls.admin.close()

    def setUp(self):
        self.db.execute('DELETE FROM data_candidate')
        self.db.execute('DELETE FROM data_source_registry')

    def source(self, name, *, total=100):
        return self.db.execute('INSERT INTO data_source_registry(channel,project,repo_meta) VALUES(%s,%s,%s)',
            ('GitHub', name, __import__('json').dumps(dict(stars=10000, merged_prs=total))))

    def candidate(self, sid, kind='pr', status='queued', worker=None):
        return self.db.execute('INSERT INTO data_candidate(source_id,kind,native_key,native_key_sha256,url,status,worker) '
            'VALUES(%s,%s,%s,%s,%s,%s,%s)', (sid, kind, '1', b'a'*32, 'https://example.invalid', status, worker))

    def test_preview_preserves_rows_then_apply_is_stable(self):
        from scripts.balance_repo_shards import read_rows, apply_plan
        for i in range(6):
            sid = self.source(f'fixture/repo-{i}')
            self.candidate(sid, status='rejected', worker='historical-worker')
        before = self.db.query('SELECT * FROM data_source_registry ORDER BY source_id')
        assignments, _, skipped = plan(read_rows(self.db), (1, 2))
        self.assertFalse(skipped)
        self.assertEqual(before, self.db.query('SELECT * FROM data_source_registry ORDER BY source_id'))
        self.assertEqual(apply_plan(self.db, assignments)['changed'], 3)
        again, _, _ = plan(read_rows(self.db), (1, 2))
        self.assertTrue(all(a['old_shard'] == a['shard_id'] for a in again))
        self.assertEqual(self.db.query("SELECT COUNT(*) n FROM data_candidate WHERE worker='historical-worker'")[0]['n'], 6)

    def test_real_refill_lock_working_and_terminal_repo_are_protected(self):
        from datacollect.store import Store
        from scripts.balance_repo_shards import read_rows, apply_plan
        busy = self.source('fixture/busy')
        self.candidate(busy, status='working')
        rejected = self.source('fixture/rejected')
        self.candidate(rejected, kind='repo', status='quality_rejected')
        zero = self.source('fixture/zero', total=0)
        locked = self.source('fixture/locked')
        other = Store()
        lock = other._refill_lock_name(locked)
        other.query('SELECT GET_LOCK(%s,0)', (lock,))
        try:
            assignments, _, skipped = plan(read_rows(self.db), (1, 2))
            self.assertEqual(set(skipped), {busy, rejected, zero, locked})
            self.assertEqual(assignments, [])
            result = apply_plan(self.db, [dict(source_id=locked, old_shard=1, shard_id=2)])
            self.assertEqual(result['changed'], 0)
        finally:
            other.close()
