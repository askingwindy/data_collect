"""Explicit, project-bounded cleanup; all tests use disposable local directories."""
import fcntl
import os
import time
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from datacollect.git_cache import grouped_cache_path, reclaim_grouped_cache


class GitCacheReclaimTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.work = Path(self.tmp.name)
        self.target = self.work / 'git-grouped/org/engine.git'
        self.target.mkdir(parents=True)
        (self.target / 'fetch.lock').touch()
        (self.target / 'object').write_text('new grouped object')
        self.old = self.work / 'git/org/engine.git'
        self.old.mkdir(parents=True)
        (self.old / 'evidence').write_text('historical')
        self.other = self.work / 'git-grouped/org/other.git'
        self.other.mkdir()
        self.store = Mock(work=self.work)
        self.source = dict(source_id=7, queue_state='idle', repo_meta={})
        self.batch = dict(batch_id=8, status='internal_verified')
        self.workers, self.pairs = [], []
        self.store.repo_group_state.return_value = dict(ready=True, reason='complete', item_ids=[1, 2])
        self.store.query.side_effect = self.query

    def query(self, sql, args):
        if 'FROM data_source_registry' in sql:
            return [self.source]
        if 'FROM output_delivery_batch' in sql:
            return [self.batch]
        if 'FROM data_candidate' in sql:
            return self.workers
        if 'FROM data_pair_review_task' in sql:
            return self.pairs
        raise AssertionError(sql)

    def reclaim(self, **kwargs):
        return reclaim_grouped_cache(self.store, 'org/engine', 'verified-batch', **kwargs)

    def test_preview_is_default_and_apply_only_removes_the_exact_new_cache(self):
        preview = self.reclaim()
        self.assertTrue(preview['eligible'])
        self.assertFalse(preview['removed'])
        self.assertTrue(self.target.exists())
        applied = self.reclaim(apply=True)
        self.assertTrue(applied['removed'])
        self.assertFalse(self.target.exists())
        self.assertEqual((self.old / 'evidence').read_text(), 'historical')
        self.assertTrue(self.other.exists())
        self.store.execute.assert_not_called()
        self.store.repo_group_state.assert_called_with(7, batch_id=8, lock=True)
        self.store.conn.rollback.assert_called()

    def test_unverified_incomplete_and_unresolved_are_never_removed(self):
        self.batch['status'] = 'writing'
        self.assertIn('batch_not_internally_verified', self.reclaim(apply=True)['reasons'])
        self.batch['status'] = 'internal_verified'
        self.store.repo_group_state.return_value = dict(ready=False, reason='inventory_count_mismatch')
        self.assertIn('inventory_count_mismatch', self.reclaim(apply=True)['reasons'])
        self.store.repo_group_state.return_value = dict(ready=True, reason='complete')
        self.workers = [dict(item_id=2)]
        self.assertIn('active_candidate_task', self.reclaim(apply=True)['reasons'])
        self.workers = []
        self.pairs = [dict(task_id=3)]
        self.assertIn('unresolved_pair_task', self.reclaim(apply=True)['reasons'])
        self.assertTrue(self.target.exists())

    def test_active_source_and_fetch_are_reported_in_preview_and_apply(self):
        self.source['queue_state'] = 'active'
        self.assertIn('active_source_task', self.reclaim()['reasons'])
        self.source['queue_state'] = 'idle'
        with (self.target / 'fetch.lock').open('r+') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self.assertIn('active_git_operation', self.reclaim()['reasons'])
            self.assertFalse(self.reclaim(apply=True)['removed'])
        self.assertTrue(self.target.exists())

    def test_reclamation_uses_the_actual_grouped_git_fetch_lock(self):
        from datacollect.git_material import GitObjects
        with patch.dict(os.environ, DATACOLLECT_GROUPED='1'):
            git = GitObjects(self.work, 'org/engine')
            git.select_pr_cache()
            self.assertEqual(git.root, self.target)
            with git._locked_cache():
                blocked = self.reclaim()
                self.assertFalse(blocked['eligible'])
                self.assertIn('active_git_operation', blocked['reasons'])
            self.assertTrue(self.reclaim()['eligible'])
        self.assertTrue(self.target.exists())

    def test_unsafe_paths_and_symlink_redirection_are_rejected(self):
        for project in ('../engine', 'org/../engine', 'org/*', '/tmp/engine'):
            with self.subTest(project=project), self.assertRaises(ValueError):
                grouped_cache_path(self.work, project)
        shortcut = self.work / 'redirect'
        shortcut.mkdir()
        (shortcut / 'git-grouped').symlink_to(self.work / 'git-grouped', target_is_directory=True)
        with self.assertRaises(ValueError):
            grouped_cache_path(shortcut, 'org/engine')


@unittest.skipUnless(os.getenv('DATACOLLECT_MYSQL_TESTS') == '1' and
                     os.getenv('DATACOLLECT_DB_NAME') == 'datacollect_engine_test',
                     'Explicitly isolated MySQL only')
class GitCacheReclaimSqlTests(unittest.TestCase):
    def test_terminal_historical_workers_do_not_block_but_work_and_leases_do(self):
        from datacollect.store import Store
        from datacollect.github_native import candidate
        admin = Store()
        self.addCleanup(admin.close)
        database = f'datacollect_cache_reclaim_{os.getpid()}_{time.time_ns()}'
        admin.execute(f'CREATE DATABASE `{database}` CHARACTER SET utf8mb4')
        self.addCleanup(admin.execute, f'DROP DATABASE `{database}`')
        work = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.enterContext(patch.dict(os.environ, DATACOLLECT_DB_NAME=database,
                                    DATACOLLECT_WORK_ROOT=str(work), DATACOLLECT_GROUPED='0'))
        store = Store()
        self.addCleanup(store.close)
        store.init()
        repo = store.register(candidate('org/engine', 'a' * 40))
        pr = store.register(candidate('org/engine', number=1))
        sid = store.items([repo])[0]['source_id']
        store.execute("UPDATE data_candidate SET status='selected',worker='historical-repo',lease_until=NULL WHERE item_id=%s", (repo,))
        store.execute("UPDATE data_candidate SET status='rejected',worker='historical-pr',lease_until=NULL WHERE item_id=%s", (pr,))
        store.execute("UPDATE data_source_registry SET queue_state='idle' WHERE source_id=%s", (sid,))
        store.execute("INSERT INTO output_delivery_batch(name,directory,scope,status) VALUES(%s,%s,%s,%s)",
                      ('verified', 'delivery/verified', 'simulation', 'internal_verified'))
        target = grouped_cache_path(work, 'org/engine')
        target.mkdir(parents=True)
        (target / 'fetch.lock').touch()
        with patch.object(store, 'repo_group_state', return_value=dict(ready=True, reason='complete')):
            done = reclaim_grouped_cache(store, 'org/engine', 'verified')
            self.assertTrue(done['eligible'])
            self.assertFalse(done['removed'])
            self.assertTrue(target.exists())
            store.execute("UPDATE data_candidate SET status='working',lease_until=NULL WHERE item_id=%s", (pr,))
            active = reclaim_grouped_cache(store, 'org/engine', 'verified')
            self.assertIn('active_candidate_task', active['reasons'])
            store.execute("UPDATE data_candidate SET status='rejected',lease_until=DATE_ADD(UTC_TIMESTAMP(),INTERVAL 1 HOUR) WHERE item_id=%s", (pr,))
            leased = reclaim_grouped_cache(store, 'org/engine', 'verified')
            self.assertIn('active_candidate_task', leased['reasons'])
            store.execute("UPDATE data_candidate SET lease_until=NULL WHERE item_id=%s", (pr,))
            self.assertTrue(reclaim_grouped_cache(store, 'org/engine', 'verified')['eligible'])


if __name__ == '__main__':
    unittest.main()
