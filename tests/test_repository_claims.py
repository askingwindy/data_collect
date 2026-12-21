"""Repository leases across independent InnoDB sessions. No GitHub or OSS requests."""
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier
from time import time, time_ns
import unittest
from unittest.mock import patch

from datacollect import github_native as gh
from datacollect.github_native import candidate
from datacollect.pipeline import manifest
from datacollect.store import Store, TABLES, TaskOwnershipError
from scripts import discover_github


@unittest.skipUnless(os.getenv('DATACOLLECT_MYSQL_TESTS') == '1' and
                     os.getenv('DATACOLLECT_DB_NAME') == 'datacollect_engine_test', 'Isolated MySQL only')
class RepositoryClaimTests(unittest.TestCase):
    def test_batch_failures_keep_independent_delays_and_upgrade_review_index(self):
        ids = [self.a.register(candidate('fixture/retry', number=n)) for n in (1, 2, 3)]
        rows = self.a.claim_batch(ids, 'fixture', pr_limit=3)
        self.assertEqual(len(rows), 3)
        self.a.fail_downloads(rows, 'synthetic connection failure', dict(zip(ids, (10, 60, None))))
        delayed = self.a.query('SELECT item_id,status,TIMESTAMPDIFF(SECOND,NOW(6),next_run_at) AS delay '
                               'FROM data_candidate WHERE item_id IN %s ORDER BY item_id', (ids,))
        self.assertEqual([r['status'] for r in delayed], ['queued', 'queued', 'failed'])
        self.assertTrue(8 <= delayed[0]['delay'] <= 10)
        self.assertTrue(58 <= delayed[1]['delay'] <= 60)
        self.a.execute('ALTER TABLE data_review DROP INDEX by_item, ADD KEY by_item (item_id)')
        self.a.init()
        columns = self.a.query("SELECT COLUMN_NAME FROM information_schema.STATISTICS WHERE TABLE_SCHEMA=DATABASE() "
                               "AND TABLE_NAME='data_review' AND INDEX_NAME='by_item' ORDER BY SEQ_IN_INDEX")
        self.assertEqual([r['COLUMN_NAME'] for r in columns], ['item_id', 'text_id', 'check_name'])

    def setUp(self):
        admin = Store()
        self.addCleanup(admin.close)
        name = f'datacollect_claim_test_{time_ns()}'
        admin.execute(f'CREATE DATABASE {name} CHARACTER SET utf8mb4 COLLATE utf8mb4_bin')
        self.addCleanup(admin.execute, f'DROP DATABASE {name}')
        self.enterContext(patch.dict(os.environ, DATACOLLECT_DB_NAME=name))
        self.a, self.b = self.connect('machine-a'), self.connect('machine-b')
        self.a.init()

    def connect(self, node):
        with patch.dict(os.environ, DATACOLLECT_NODE_ID=node):
            db = Store()
        self.addCleanup(db.close)
        return db

    def prs(self, project='org/one', count=3):
        return self.a.register_group([candidate(project, number=n + 1) for n in range(count)])

    def test_bulk_registration_replays_original_ids_and_claims_actual_attempt_ids(self):
        page = [candidate('org/one', number=n) for n in range(1, 261)]
        page.insert(10, candidate('org/two', 'a' * 40))
        page.extend([candidate('org/two', 'b' * 40), page[0]])
        ids = self.a.register_group(page)
        self.assertEqual(ids[-2:], [ids[10], ids[0]])
        self.assertEqual(len(set(ids)), 261)
        self.assertEqual(self.b.register_group(reversed(page)), ids[::-1])
        self.assertTrue(self.a.items([ids[10]])[0]['url'].endswith('a' * 40))
        rows = self.a.claim_batch(ids, 'worker', pr_limit=20)
        self.assertEqual([r['item_id'] for r in rows], ids[:10] + ids[11:21])
        for r in rows:
            self.a.check_fetch_owner(r)
        with self.assertRaises(ValueError):
            self.a.claim_batch(None, 'worker', pr_limit=21)
        self.assertEqual(self.b.register_group(page), ids)
        self.assertEqual(len(self.b.query("SELECT item_id FROM data_candidate WHERE status='working'")), 20)

    def test_read_large_repository_notes_in_item_order_with_small_sort_buffer(self):
        ids = self.a.register_group([candidate('example/large', 'a'*40),
                                     candidate('example/two', 'b'*40)])
        ids.extend(self.prs('example/large', 64))
        self.a.execute("UPDATE data_candidate SET processing_note=JSON_OBJECT('entry',REPEAT('x',990000)) "
                       "WHERE item_id=%s", (ids[0],))
        self.a.execute('SET SESSION sort_buffer_size=262144')
        for records in (self.a.items(), self.a.items(reversed(ids))):
            self.assertEqual([r['item_id'] for r in records], ids)
            self.assertEqual(len(json.loads(records[0]['processing_note'])['entry']), 990000)

    def test_registered_inventory_sizes_each_pr_query_without_changing_manifest(self):
        path = Path(self.enterContext(TemporaryDirectory())) / 'items.csv'
        pulls = [dict(number=n, mergedAt='2026-01-01', headRefOid='a'*40, commits=dict(totalCount=n),
                      reviewThreads=dict(totalCount=n-1), closingIssuesReferences=dict(totalCount=n-1))
                 for n in (1, 2)]
        # A 502 fallback can return an identity without any connection hints.
        pulls.append(dict(number=3, mergedAt='2026-01-01', headRefOid='a'*40))
        repo = dict(nameWithOwner='Org/One', id='r1', isPrivate=False, isFork=False, isMirror=False,
                    defaultBranchRef=dict(target=dict(oid='a'*40)), description='source',
                    pullRequests=dict(nodes=pulls, totalCount=3, pageInfo=dict(hasNextPage=False, endCursor=None)))
        args = ['--project', 'org/one', '--register', '--line', 'pr', '--manifest', str(path)]
        with (patch.object(gh, 'graphql', return_value=dict(repository=repo)),
              patch.object(discover_github, 'github_wait', return_value=0), patch('builtins.print')):
            self.assertEqual(discover_github.main(args), 0)
        self.assertEqual(manifest(path), [candidate('org/one', number=n) for n in (1, 2, 3)])
        rows = self.a.claim_batch(None, 'worker', pr_limit=10)
        notes = [json.loads(r['boundary_note']) for r in rows]
        self.assertEqual([note['repository_id'] for note in notes], ['r1'] * 3)
        self.assertNotIn('pull_counts', notes[2])
        details = dict(repo, p1=pulls[0], p2=pulls[1], p3=pulls[2])
        with patch.object(gh, 'graphql', return_value=dict(repository=details)) as api:
            gh.prefetch_details(rows)
        first, rest = api.call_args.args[0].split('p2:pullRequest')
        second, third = rest.split('p3:pullRequest')
        self.assertIn('commits(first:100)', third)
        self.assertIn('commits(first:1)', first)
        self.assertIn('reviewThreads(first:1)', first)
        self.assertNotIn('timelineItems', first)
        self.assertNotIn('diffHunk', first)
        self.assertIn('commits(first:2)', second)
        self.assertIn('timelineItems', second)
        self.assertIn('diffHunk', second)

    def test_verified_repo_inventory_is_reused_during_graphql_cooldown(self):
        root = Path(self.enterContext(TemporaryDirectory()))
        path = root / 'projects.csv'
        repo = dict(nameWithOwner='Org/One', id='r1', isPrivate=False, isFork=False, isMirror=False,
                    defaultBranchRef=dict(target=dict(oid='a'*40)), description='source', repositoryTopics=dict(nodes=[]))
        args = ['--project', 'org/one', '--project', 'org/two', '--project', 'org/three',
                '--register', '--line', 'repo', '--manifest', str(path)]
        with (patch.object(gh, 'graphql', return_value=dict(
                r0=repo, r1=None, r2=dict(repo, id='r3', nameWithOwner='org/three'))) as query,
              patch.object(discover_github, 'github_wait', return_value=0), patch('builtins.print')):
            self.assertEqual(discover_github.main(args), 1)
            query.assert_called_once()
        self.assertEqual([r['project'] for r in manifest(path)], ['org/one', 'org/three'])
        first, other = self.a.items()
        self.a.execute("UPDATE data_candidate SET boundary_note=JSON_SET(boundary_note,"
                       "'$.inventory.checked_at',%s) WHERE item_id=%s", (time()-7200, other['item_id']))
        self.prs('org/one', 1)
        row, = self.a.claim_batch(None, 'worker', local_only=True)
        self.assertEqual(row['item_id'], first['item_id'])
        self.assertFalse(self.a.claim_batch(None, 'worker', local_only=True))
        with (patch.object(gh, 'graphql', side_effect=AssertionError('GraphQL during cooldown')),
              patch('datacollect.git_material.GitObjects') as objects):
            git = objects.return_value
            git.fetches = 1
            git.read.side_effect = lambda source, *_: source.update(
                licenses=[dict(path='LICENSE', text='x')], files=[], first_date_basis='shallow')
            raw, _, proof = gh.collect(self.a, row)
        self.assertEqual((json.loads(raw)['sha'], proof['repository_id'], proof['graphql_requests']), ('a'*40,'r1',0))
        with patch.object(gh, '_repository', return_value=dict(repo, id='new')) as query:
            with self.assertRaisesRegex(ValueError, 'identity changed'):
                gh._repo_source(self.a.items([other['item_id']])[0])
            query.assert_called_once()

    def race(self, ids):
        barrier = Barrier(2)

        def take(db):
            barrier.wait(timeout=5)
            return db.claim_batch(ids, 'same-worker-name')

        with ThreadPoolExecutor(max_workers=2) as pool:
            return list(pool.map(take, [self.a, self.b]))

    def test_simultaneous_nodes_cannot_split_repo_and_pr_even_with_manifest(self):
        repo = self.a.register(candidate('Org/One', 'a' * 40))
        ids = self.prs()
        left, right = self.race(None)
        self.assertEqual(len(left) + len(right), 1)
        owner, outsider = (self.a, self.b) if left else (self.b, self.a)
        first, = left or right
        self.assertEqual(first['item_id'], repo)
        self.assertIsNone(outsider.claim(ids, 'same-worker-name'))
        self.assertEqual(outsider.claim_batch(None, 'b', pr_limit=5), [])
        self.assertIsNone(outsider.queued_delay(ids))
        with self.assertRaises(TaskOwnershipError):
            outsider.finish(first, 'rejected', 'wrong machine')
        second = self.connect(owner.node_id).claim(ids, 'worker-2')
        self.assertEqual(second['item_id'], ids[0])
        owner.finish(first, 'rejected', 'fixture')
        owner.finish(second, 'rejected', 'fixture')
        self.assertIsNone(outsider.claim(ids, 'b'))
        self.assertEqual(owner.claim(ids, 'worker-3')['item_id'], ids[1])

    def test_concurrent_disjoint_sources_and_rotation(self):
        one, two = self.prs(), self.prs('org/two')
        left, right = self.race(one + two)
        self.assertEqual({left[0]['item_id'], right[0]['item_id']}, {one[0], two[0]})
        three = self.prs('org/three')
        home = self.a.claim_batch(None, 'a')[0]
        self.assertEqual(home['source_id'], left[0]['source_id'])
        self.assertEqual(self.a.claim_batch(None, 'a')[0]['item_id'], three[0])
        self.assertEqual(self.a.claim_batch(None, 'a')[0]['source_id'], home['source_id'])

    def test_locked_source_is_skipped_and_empty_poll_changes_nothing(self):
        first = self.prs(count=1)
        self.a.conn.begin()
        try:
            self.a.query('SELECT source_id FROM data_source_registry FOR UPDATE')
            self.assertEqual(self.b.claim_batch(None, 'b'), [])
            self.assertEqual(self.b.claim_batch([], 'b'), [])
            self.assertEqual(self.a.items(first)[0]['attempts'], 0)
        finally:
            self.a.conn.rollback()
        second = self.prs('org/two', 1)
        self.a.conn.begin()
        try:
            self.a.query('SELECT source_id FROM data_source_registry WHERE project=%s FOR UPDATE', ('org/one',))
            self.assertEqual(self.b.claim(first + second, 'b')['item_id'], second[0])
        finally:
            self.a.conn.rollback()
        self.assertIsNone(self.a.query("SELECT owner_node FROM data_source_registry WHERE project='org/one'")[0]['owner_node'])

    def test_owner_and_item_expiry_fence_renew_completion_and_retries(self):
        item, other = self.prs(count=2)
        old = self.a.claim([item], 'worker')
        self.a.record_traffic(old, 4, 35)
        self.a.execute('UPDATE data_candidate SET lease_until=NOW(6)-INTERVAL 1 SECOND WHERE item_id=%s', (item,))
        self.a.renew([old])
        with self.assertRaises(TaskOwnershipError):
            self.a.finish(old, 'failed', 'expired')
        self.assertIsNone(self.b.claim([item], 'worker'))
        self.a.execute('UPDATE data_source_registry SET owner_until=NOW(6)-INTERVAL 1 SECOND')
        fresh = self.b.claim([item], 'worker')
        self.assertEqual(fresh['attempts'], 2)
        with self.assertRaises(ValueError):
            self.a.retry(item, 'no attempt', 'worker')
        with self.assertRaises(TaskOwnershipError):
            self.a.retry(item, 'foreign node', 'worker', attempt=fresh['attempt_id'])
        with self.assertRaises(TaskOwnershipError):
            self.b.retry(item, 'recycled worker name', 'worker', attempt=old['attempt_id'])
        self.a.renew([old, fresh])
        self.assertIsNone(self.a.claim([other], 'worker'))
        for callback in (lambda: self.a.finish(old, 'failed', 'late'),
                         lambda: self.a.record_traffic(old, 0, 0),
                         lambda: self.a.prefetch_prs(old, None)):
            with self.assertRaises(TaskOwnershipError):
                callback()
        self.assertEqual(self.a.fail_downloads([old], 'late', {item: 10}), {item})
        self.b.finish(fresh, 'failed', 'observed')
        self.b.retry(item, 'retry original')
        with self.assertRaises(ValueError):
            self.b.retry(item, 'same retry')
        current = self.b.claim([item], 'worker')
        self.b.finish(current, 'rejected', 'done')
        attempts = self.b.query('SELECT outcome,reason,requests FROM data_collection_attempt ORDER BY attempt_id')
        self.assertEqual([tuple(r.values()) for r in attempts], [
            ('interrupted', 'Lease expired', 4), ('failed', 'observed', 0), ('rejected', 'done', 0)])

    def test_expiry_while_waiting_on_a_row_lock_blocks_renew_and_finish(self):
        other = self.connect(self.a.node_id)
        first = self.a.claim(self.prs(count=1), 'same-name')
        second = other.claim(self.prs('org/two', 1), 'same-name')
        self.b.execute("UPDATE data_candidate SET lease_until=NOW(6)+INTERVAL 1 SECOND WHERE item_id=%s",
                       (first['item_id'],))
        self.b.execute("UPDATE data_source_registry SET owner_until=NOW(6)+INTERVAL 1 SECOND WHERE source_id=%s",
                       (second['source_id'],))
        self.b.conn.begin()
        with ThreadPoolExecutor(max_workers=2) as pool:
            try:
                self.b.query('SELECT item_id FROM data_candidate FOR UPDATE')
                finish = pool.submit(self.a.finish, first, 'rejected', 'expired during wait')
                renew = pool.submit(other.renew, [second])
                self.b.query('SELECT SLEEP(1.1)')
                self.assertFalse(finish.done() or renew.done())
            finally:
                self.b.conn.rollback()
            with self.assertRaises(TaskOwnershipError):
                finish.result()
            renew.result()
        first, second = self.b.items()
        self.assertEqual((first['status'], second['status']), ('working', 'working'))
        self.assertEqual(self.b.query('SELECT COUNT(*) n FROM data_candidate JOIN data_source_registry '
                                      'USING(source_id) WHERE lease_until<=NOW(6) OR owner_until<=NOW(6)')[0]['n'], 2)

    def test_batch_heartbeat_and_peek_respect_scope_and_cooling(self):
        ids = self.prs(count=8)
        other = self.prs('org/two', 1)
        self.a.execute("UPDATE data_candidate SET raw_location='raw', rights_location='rights' WHERE item_id=%s",
                       (ids[-1],))
        self.a.execute('UPDATE data_candidate SET next_run_at=NOW(6)+INTERVAL 1 DAY WHERE item_id=%s', (ids[6],))
        rows = self.a.claim_batch(ids + other, 'a', pr_limit=5)
        self.assertEqual([r['item_id'] for r in rows], ids[:5])
        self.assertEqual(self.a.prefetch_prs(rows[0], ids[:5]), [])
        self.assertEqual(self.a.prefetch_prs(rows[0], None), [dict(native_key='pull/6')])
        self.assertEqual(self.b.claim_batch(ids, 'b', local_only=True), [])
        local, = self.a.claim_batch(ids, 'a', local_only=True, pr_limit=5)
        self.assertEqual(local['item_id'], ids[-1])
        self.a.finish(rows[0], 'rejected', 'finished')
        self.connect(self.a.node_id).renew(rows)
        current = self.a.items(ids)
        self.assertIsNone(current[0]['lease_until'])
        self.assertGreater(current[1]['lease_until'], rows[1]['lease_until'])
        self.assertFalse(self.a.query('SELECT item_id FROM data_candidate JOIN data_source_registry USING(source_id) '
                                      'WHERE lease_until > owner_until'))
        self.assertEqual([r['attempts'] for r in current], [1, 1, 1, 1, 1, 0, 0, 1])

    def test_init_adds_missing_columns_and_index_without_replacing_history(self):
        item, other = self.prs(count=2)
        row = self.a.claim([item], 'a')
        before = self.a.items()
        self.a.execute('ALTER TABLE data_source_registry DROP COLUMN owner_node, DROP COLUMN owner_until')
        self.a.execute('ALTER TABLE data_candidate DROP INDEX source_queue')
        with self.assertRaisesRegex(ValueError, 'init'):
            self.a.named_tables()
        self.a.init()
        self.a.init()
        self.assertEqual(self.a.named_tables(), TABLES)
        self.assertEqual(before, self.a.items())
        self.assertIsNone(self.b.claim([other], 'b'))
        self.a.execute('UPDATE data_candidate SET lease_until=NOW(6)-INTERVAL 1 SECOND WHERE item_id=%s', (item,))
        current = self.b.claim([item], 'b')
        self.assertGreater(current['attempt_id'], row['attempt_id'])
