"""Synthetic MySQL scheduling contracts; uses its own disposable database only."""
import json
import os
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch, Mock

import pymysql

from datacollect.github_native import candidate
from datacollect.store import Store, TaskOwnershipError
from tests.assembly_fixtures import independent_commit


@unittest.skipUnless(os.environ.get('DATACOLLECT_ENGINE_TESTS') == '1', 'Requires isolated MySQL')
class RepoPriorityTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if os.environ.get('DATACOLLECT_DB_NAME') != 'datacollect_engine_test':
            raise RuntimeError('Launch through the isolated engine test environment')
        cls.admin = Store()
        cls.database = f'datacollect_queue_test_{os.getpid()}_{time.time_ns() % 1000000}'
        cls.admin.execute(f'CREATE DATABASE `{cls.database}` CHARACTER SET utf8mb4')
        cls.environment = patch.dict(os.environ, DATACOLLECT_DB_NAME=cls.database,
                                     DATACOLLECT_COLLECT_KIND='pr', DATACOLLECT_SOURCE_CONTINUE='0')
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
        # This is our class-owned database, never the shared regression database.
        for table in ('data_text', 'data_candidate', 'data_source_registry', 'output_delivery_batch'):
            self.db.execute(f'DELETE FROM {table}')
        self.db._source_positions = {}
        self.db._source_rank_turn = 0
        self.db._last_pr_batch = None
        self.sequence = 0

    def source(self, name=None, *, volume=None, stars=None):
        self.sequence += 1
        project = name or f'fixture/repo-{self.sequence}'
        source = self.db.execute('INSERT INTO data_source_registry(channel,project,github_repo_id) '
                                 'VALUES(%s,%s,%s)', ('GitHub', project, 'R_' + project))
        if volume is not None or stars is not None:
            self.db.set_repo_facts(source, merged_prs=volume, stars=stars)
        return source

    def pr(self, source, number=1, *, status='queued', **values):
        row = self.db.query('SELECT project,github_repo_id FROM data_source_registry WHERE source_id=%s',
                            (source,))[0]
        entry = candidate(row['project'], number=number) | dict(_repository_id=row['github_repo_id'])
        item = self.db.register(entry)
        if status != 'queued' or values:
            self.db.execute('UPDATE data_candidate SET status=%s' + ''.join(f',{k}=%s' for k in values) +
                            ' WHERE item_id=%s', (status, *values.values(), item))
        return item

    def progress(self, source):
        return json.loads(self.db.query('SELECT repo_meta FROM data_source_registry WHERE source_id=%s',
                                        (source,))[0]['repo_meta'] or '{}')

    def test_global_large_repo_beats_more_than_one_ordinary_page(self):
        ordinary = [self.source() for _ in range(65)]
        for source in ordinary:
            self.pr(source)
        large = self.source(volume=500)
        target = self.pr(large)
        self.assertEqual([r['item_id'] for r in self.db.claim_batch(None, 'one')], [target])
        self.assertEqual(self.db.claim_batch([self.pr(ordinary[0], 2)], 'explicit')[0]['source_id'], ordinary[0])

    def test_empty_priority_repo_refills_before_other_repos_inventory(self):
        ordinary, large = self.source(), self.source(volume=500)
        self.pr(ordinary)
        calls = []
        def refill(source):
            calls.append(source)
            state = self.db.claim_refill_source(source, 'one')
            self.assertIsNotNone(state)
            # A peer can acquire the source row during network work.
            peer = Store()
            try:
                peer.conn.begin()
                peer.query('SELECT source_id FROM data_source_registry WHERE source_id=%s FOR UPDATE NOWAIT',
                           (source,))
                peer.conn.rollback()
            finally:
                peer.close()
            entry = candidate(state['project'], number=1) | dict(_repository_id=state['github_repo_id'])
            self.db.commit_refill_page(source, 'one', state['cursor'], [entry], None, True)
            self.db.release_refill_source(source, 'one')
            return True
        rows = self.db.claim_batch(None, 'one', refill=refill)
        self.assertEqual(calls, [large])
        self.assertEqual(rows[0]['source_id'], large)
        self.assertTrue(self.progress(large)['pr_inventory']['exhausted'])

    def test_existing_inventory_and_retries_are_consumed_without_refill_when_threshold_zero(self):
        with patch.dict(os.environ, DATACOLLECT_PR_PREFETCH_THRESHOLD='0'):
            source = self.source(volume=1000)
            self.pr(source)
            callback = Mock()
            self.assertTrue(self.db.claim_batch(None, 'one', refill=callback))
            # With threshold=0, remaining queued just dropped to 0, so prefetch fires once.
            self.assertEqual(callback.call_count, 1)
            self.db.execute("UPDATE data_candidate SET status='queued', next_run_at=TIMESTAMPADD(HOUR,1,NOW(6)) "
                            'WHERE source_id=%s', (source,))
            self.assertIsNone(self.db.claim_refill_source(source, 'peer'))
            callback.reset_mock()
            self.assertFalse(self.db.claim_batch(None, 'one', refill=callback))
            callback.assert_not_called()

    def test_callback_budget_does_not_invent_rotation_without_a_committed_page(self):
        sources = [self.source(volume=500) for _ in range(100)]
        calls = []
        self.assertEqual(self.db.claim_batch(None, 'one', refill=lambda source: calls.append(source) or True), [])
        self.assertEqual(len(calls), 4)
        self.assertTrue(self.db._refill_progress)
        previous = set(calls)
        first = list(calls)
        calls.clear()
        self.db.claim_batch(None, 'one', refill=lambda source: calls.append(source) or True)
        self.assertEqual(len(calls), 4)
        self.assertEqual(previous, set(calls))
        self.assertEqual(first, calls)
        self.assertEqual(first, sources[:4])
        self.assertTrue(set(calls) <= set(sources))

    def test_star_order_is_stable_and_old_eight_turn_ring_cannot_override_it(self):
        high = self.source(volume=1, stars=100000)
        normal = self.source(volume=20001, stars=1000)
        low = self.source(volume=50000, stars=10)
        self.db.execute('UPDATE data_source_registry SET pr_priority=5 WHERE source_id=%s', (high,))
        for turn in (0, 3, 7):
            self.db._source_rank_turn = turn
            self.assertEqual(list(self.db._ranked_sources('pr', include_empty=True)), [high, normal, low])

    def test_four_refill_failures_do_not_hide_existing_inventory(self):
        empty = [self.source(volume=500) for _ in range(6)]
        ordinary = self.source()
        item = self.pr(ordinary)
        callback = Mock(return_value=False)
        rows = self.db.claim_batch(None, 'one', refill=callback)
        self.assertEqual([row['item_id'] for row in rows], [item])
        self.assertEqual([call.args[0] for call in callback.call_args_list], empty[:4])

    def test_continuation_can_refill_the_last_just_exhausted_repository(self):
        source = self.source(volume=500)
        item = self.pr(source)
        with patch.dict(os.environ, DATACOLLECT_SOURCE_CONTINUE='100'):
            self.assertEqual(self.db.claim_batch(None, 'one')[0]['item_id'], item)
            self.db.execute("UPDATE data_candidate SET status='rejected' WHERE item_id=%s", (item,))
            self.db._refresh_source(source)
            self.assertEqual(self.db.query('SELECT queue_state FROM data_source_registry WHERE source_id=%s',
                                           (source,))[0]['queue_state'], 'idle')
            calls = []
            def refill(sid):
                calls.append(sid)
                if len(calls) == 1:
                    self.pr(sid, 2)
                return True
            rows = self.db.claim_batch(None, 'one', refill=refill)
        self.assertGreaterEqual(len(calls), 1)
        self.assertEqual(calls[0], source)
        self.assertEqual(rows[0]['native_key'], 'pull/2')

    def test_cooldown_filters_unavailable_sources_before_opening_transactions(self):
        sources = [self.source() for _ in range(100)]
        for source in sources:
            self.pr(source)
        callback = Mock()
        with patch.object(self.db.conn, 'begin', wraps=self.db.conn.begin) as begin:
            self.assertEqual(self.db.claim_batch(None, 'one', local_only=True, refill=callback), [])
            begin.assert_not_called()
        callback.assert_not_called()
        retained = self.pr(sources[-1], 2, raw_location='raw/synthetic', rights_location='rights/synthetic')
        self.assertEqual(self.db.claim_batch(None, 'one', local_only=True)[0]['item_id'], retained)
        for source, checked in ((sources[0], 0), (sources[1], time.time())):
            project = self.db.query('SELECT project FROM data_source_registry WHERE source_id=%s', (source,))[0]['project']
            self.db.register(candidate(project, sha=independent_commit(project)) | dict(_repo_inventory={'checked_at': checked}))
        with patch.dict(os.environ, DATACOLLECT_COLLECT_KIND='repo'):
            self.assertEqual(self.db.claim_batch(None, 'repo', local_only=True)[0]['source_id'], sources[1])

    def test_repo_lane_is_independent_and_prioritizes_without_prs(self):
        normal, high = self.source(), self.source(volume=500)
        for source in (normal, high):
            project = self.db.query('SELECT project FROM data_source_registry WHERE source_id=%s', (source,))[0]['project']
            self.db.register(candidate(project, sha=independent_commit(project)))
        with patch.dict(os.environ, DATACOLLECT_COLLECT_KIND='repo'):
            callback = Mock()
            self.assertEqual(self.db.claim_batch(None, 'repo', refill=callback)[0]['source_id'], high)
            callback.assert_not_called()

    def test_repo_and_both_lanes_prioritize_actual_merged_counts_within_star_band(self):
        small = self.source(volume=1001, stars=90000)
        large = self.source(volume=4999, stars=50000)
        tied = self.source(volume=4999, stars=70000)
        top = self.source(volume=1, stars=100000)
        for source in (small, large, tied, top):
            project = self.db.query('SELECT project FROM data_source_registry WHERE source_id=%s',
                                    (source,))[0]['project']
            self.db.register(candidate(project, sha=independent_commit(project)))
            self.pr(source)
        expected = [top, tied, large, small]
        self.assertEqual(list(self.db._ranked_sources('repo')), expected)
        self.assertEqual(list(self.db._ranked_sources(None, include_empty=True)), expected)
        with patch.dict(os.environ, DATACOLLECT_COLLECT_KIND='both', DATACOLLECT_GROUPED='1',
                        DATACOLLECT_MERGED_BEFORE='2026-01-01T00:00:00Z'):
            self.assertEqual(self.db.claim_batch(None, 'both')[0]['source_id'], top)

    def test_repo_keyset_keeps_actual_merged_counts_and_stars_over_two_pages(self):
        sources = []
        for i in range(70):
            merged, stars = 1001+i%11, 90000-i%7
            source = self.source(volume=merged, stars=stars)
            project = self.db.query('SELECT project FROM data_source_registry WHERE source_id=%s',
                                    (source,))[0]['project']
            self.db.register(candidate(project, sha=independent_commit(project)))
            sources.append((-merged, -stars, source))
        expected = [source for _, _, source in sorted(sources)]
        self.assertEqual(list(self.db._ranked_sources('repo')), expected)
        self.assertEqual(list(self.db._ranked_sources(None)), expected)

    def test_first_failure_deferral_preserves_other_metadata_and_releases_owner(self):
        source = self.source()
        self.db._alias_add(source, 'fixture/renamed')
        state = self.db.claim_refill_source(source, 'one')
        self.assertIsNotNone(state)
        self.db.release_refill_source(source, 'one', retry_after=60, error='synthetic unavailable')
        meta = self.progress(source)
        self.assertEqual(meta['aliases'], ['fixture/renamed'])
        self.assertGreater(meta['pr_inventory']['retry_at'], time.time())
        self.assertIsNone(self.db.claim_refill_source(source, 'peer'))
        self.assertEqual(self.db.query('SELECT IS_FREE_LOCK(%s) AS free',
                                      (self.db._refill_lock_name(source),))[0]['free'], 1)

    def test_refill_owner_is_exclusive_but_released_with_session(self):
        source = self.source()
        self.assertIsNotNone(self.db.claim_refill_source(source, 'one'))
        peer = Store()
        try:
            self.assertIsNone(peer.claim_refill_source(source, 'peer'))
            with self.assertRaises(TaskOwnershipError):
                peer.commit_refill_page(source, 'peer', None, [], None, True)
        finally:
            peer.close()
        self.db.release_refill_source(source, 'one')
        self.assertIsNotNone(self.db.claim_refill_source(source, 'two'))
        self.db.release_refill_source(source, 'two')

    def test_legacy_identity_conflict_is_a_recoverable_repository_error(self):
        known, legacy = self.source(), self.source()
        identity = self.db.query('SELECT github_repo_id FROM data_source_registry WHERE source_id=%s',
                                 (known,))[0]['github_repo_id']
        self.db.execute('UPDATE data_source_registry SET github_repo_id=NULL WHERE source_id=%s', (legacy,))
        self.db.claim_refill_source(legacy, 'one')
        try:
            with self.assertRaisesRegex(ValueError, 'already bound'):
                self.db.commit_refill_page(legacy, 'one', None, [], 'A', False, repo_id=identity)
        finally:
            self.db.release_refill_source(legacy, 'one', retry_after=60)
        self.assertIsNone(self.db.query('SELECT github_repo_id FROM data_source_registry WHERE source_id=%s',
                                        (legacy,))[0]['github_repo_id'])
        self.assertNotIn('cursor', self.progress(legacy)['pr_inventory'])
        self.assertEqual(self.db.query('SELECT COUNT(*) AS n FROM data_candidate')[0]['n'], 0)

    def test_verified_package_priority_is_batched_and_optional_for_old_schema(self):
        source = self.source()
        item = self.pr(source, status='selected')
        batch = self.db.execute('INSERT INTO output_delivery_batch(name,directory,scope,status) '
                                "VALUES('synthetic','synthetic','pr','internal_verified')")
        text = self.db.execute('INSERT INTO data_text(text_sha256,winner_item_id,source_id,kind,'
            'primary_language,domain,text_bytes,line_breaks,token_count,text_location,dedup_state,content_status,batch_id) '
            "VALUES(%s,%s,%s,'pr','Python','Software Engineering',200000,1000,40000,'synthetic','checked','selected',%s)",
            (item.to_bytes(32, 'big'), item, source, batch))
        self.db.execute('UPDATE data_candidate SET text_id=%s WHERE item_id=%s', (text, item))
        self.db.execute("UPDATE data_source_registry SET pr_priority=2 WHERE source_id=%s", (source,))
        self.db._meta_set(source, 'pr_review_backlog', True)
        self.db._meta_set(source, 'pr_schedule', dict(pages=5))
        self.db.execute('UPDATE data_candidate SET schedule_page=5 WHERE item_id=%s', (item,))
        self.assertTrue(self.db.promote_batch_sources(batch))
        self.assertEqual(self.db.query('SELECT pr_priority FROM data_source_registry WHERE source_id=%s',
                                       (source,))[0]['pr_priority'], 0)
        self.assertEqual(self.progress(source)['pr_schedule']['accepted'], 1)
        self.assertTrue(self.progress(source)['pr_review_backlog'])  # retained history is not new feedback
        self.db.execute('ALTER TABLE data_source_registry DROP INDEX by_pr_priority, DROP COLUMN pr_priority')
        self.assertFalse(self.db.promote_batch_sources(batch))
        self.assertEqual(self.db.query('SELECT status FROM output_delivery_batch WHERE batch_id=%s',
                                       (batch,))[0]['status'], 'internal_verified')
        self.db.init()
        self.assertEqual(self.db.query('SELECT pr_priority FROM data_source_registry WHERE source_id=%s',
                                       (source,))[0]['pr_priority'], 1)
        self.assertTrue(self.db.promote_batch_sources(batch))
        self.assertEqual(self.progress(source)['pr_schedule']['accepted'], 1)
        self.assertEqual(self.db.query('SELECT pr_priority FROM data_source_registry WHERE source_id=%s',
                                       (source,))[0]['pr_priority'], 0)
        self.assertEqual(self.db.items([item])[0]['text_id'], text)

    def test_registration_failure_and_cursor_failure_replay_keep_original_ids(self):
        source = self.source()
        old = self.pr(source, status='rejected', reason='keep original', attempts=3)
        state = self.db.claim_refill_source(source, 'one')
        entries = [candidate(state['project'], number=n) | dict(_repository_id=state['github_repo_id']) for n in (1, 2)]
        with patch.object(self.db, '_meta_set', side_effect=RuntimeError('synthetic crash')):
            with self.assertRaises(RuntimeError):
                self.db.commit_refill_page(source, 'one', None, entries, 'A', False)
        self.assertNotIn('pr_inventory', self.progress(source))
        self.db.release_refill_source(source, 'one')
        second = self.db.query('SELECT item_id FROM data_candidate WHERE source_id=%s AND item_id<>%s', (source, old))[0]['item_id']
        self.db.execute("UPDATE data_candidate SET status='rejected' WHERE item_id=%s", (second,))
        self.db.claim_refill_source(source, 'one')
        ids = self.db.commit_refill_page(source, 'one', None, entries, 'A', False)
        self.db.release_refill_source(source, 'one')
        self.assertEqual(ids, [old, second])
        original = self.db.items([old])[0]
        self.assertEqual((original['status'], original['reason'], original['attempts']), ('rejected', 'keep original', 3))
        self.assertEqual(self.progress(source)['pr_inventory']['cursor'], 'A')

    def test_cursor_cycle_and_end_do_not_repeat_requests(self):
        source = self.source()
        for expected, following in ((None, 'A'), ('A', 'B')):
            self.db.claim_refill_source(source, 'one')
            self.db.commit_refill_page(source, 'one', expected, [], following, False)
            self.db.release_refill_source(source, 'one')
        self.db.claim_refill_source(source, 'one')
        with self.assertRaisesRegex(ValueError, 'cycle'):
            self.db.commit_refill_page(source, 'one', 'B', [], 'A', False)
        self.assertEqual(self.progress(source)['pr_inventory']['cursor'], 'B')
        self.db.commit_refill_page(source, 'one', 'B', [], None, True)
        self.db.release_refill_source(source, 'one')
        self.assertIsNone(self.db.claim_refill_source(source, 'two'))
        callback = Mock()
        self.assertEqual(self.db.claim_batch(None, 'two', refill=callback), [])
        callback.assert_not_called()

    def test_volume_and_alias_updates_are_local_idempotent(self):
        source = self.source()
        self.db._meta_set(source, 'pr_inventory', dict(cursor='A', exhausted=False))
        peer = Store()
        try:
            peer._alias_add(source, 'fixture/new')
            self.db.set_repo_volume(source, 800)
            peer._alias_add(source, 'fixture/another')
            self.db._meta_set(source, 'fork_unverified', True)
        finally:
            peer.close()
        meta = self.progress(source)
        self.assertEqual(meta['aliases'], ['fixture/new', 'fixture/another'])
        self.assertEqual(meta['pr_inventory']['cursor'], 'A')
        self.assertEqual(meta['merged_prs'], 800)
        self.assertTrue(meta['fork_unverified'])
        before = self.db.query('SELECT updated_at FROM data_source_registry WHERE source_id=%s', (source,))[0]
        self.db.set_repo_volume(source, 800)
        self.assertEqual(before, self.db.query('SELECT updated_at FROM data_source_registry WHERE source_id=%s', (source,))[0])
        for invalid in (None, True, -1, 1.0, '500'):
            with self.assertRaises(ValueError):
                self.db.set_repo_volume(source, invalid)

    def test_five_page_feedback_keeps_pending_and_unverified_passes_separate_from_output(self):
        source = self.source(volume=500, stars=10000)
        for number in range(1, 6):
            item = self.pr(source, number, status='quality_rejected')
            self.db.execute('UPDATE data_candidate SET schedule_page=%s WHERE item_id=%s', (number, item))
        self.db._meta_set(source, 'pr_schedule', dict(pages=4))
        self.db.refresh_repo_priority([source])
        self.assertEqual(self.progress(source)['pr_schedule']['state'], 'validation')
        self.db._meta_set(source, 'pr_schedule', dict(pages=5))
        self.db.refresh_repo_priority([source])
        self.assertEqual(self.progress(source)['pr_schedule']['state'], 'later')
        self.assertEqual(self.progress(source)['pr_schedule']['priority'], 4)
        self.db.execute("UPDATE data_candidate SET status='needs_review' WHERE item_id=%s", (item,))
        self.db.refresh_repo_priority([source])
        pending = self.progress(source)['pr_schedule']
        self.assertEqual((pending['state'], pending['pending'], pending['accepted']), ('normal', 1, 0))
        self.assertIsNone(pending['rate'])
        self.db.execute("UPDATE data_candidate SET status='passed' WHERE item_id=%s", (item,))
        self.db.refresh_repo_priority([source])
        self.assertEqual(self.progress(source)['pr_schedule']['accepted'], 0)
        batch = self.db.execute("INSERT INTO output_delivery_batch(name,directory,scope,status) "
                                "VALUES('recovery','synthetic','pr','internal_verified')")
        text = self.db.execute('INSERT INTO data_text(text_sha256,winner_item_id,source_id,kind,'
            'primary_language,domain,text_bytes,line_breaks,token_count,text_location,dedup_state,content_status,batch_id) '
            "VALUES(%s,%s,%s,'pr','Python','Software Engineering',200000,1000,40000,'synthetic','checked','selected',%s)",
            (item.to_bytes(32, 'big'), item, source, batch))
        self.db.execute("UPDATE data_candidate SET text_id=%s,status='selected' WHERE item_id=%s", (text, item))
        self.db.promote_batch_sources(batch)
        result = self.progress(source)['pr_schedule']
        self.assertEqual((result['state'], result['accepted'], result['rate']), ('deep', 1, 20.0))

    def test_short_window_with_deferred_long_pr_keeps_normal_priority_rules(self):
        source = self.source(volume=500)
        self.pr(source, 1, status='needs_review', attempts=1,
                processing_note=json.dumps({'screened_out': {'token_count': 33000}}))
        self.db.refresh_repo_priority([source])
        self.assertEqual(self.db.query('SELECT pr_priority FROM data_source_registry WHERE source_id=%s',
                                       (source,))[0]['pr_priority'], 0)
        for number in range(2, 20):
            self.pr(source, number, status='quality_rejected', attempts=1,
                    processing_note=json.dumps({'screened_out': {'token_count': 100}}))
        self.db.refresh_repo_priority([source])
        self.assertEqual(self.db.query('SELECT pr_priority FROM data_source_registry WHERE source_id=%s',
                                       (source,))[0]['pr_priority'], 0)
        self.assertEqual(self.progress(source)['pr_schedule']['state'], 'validation')
        self.pr(source, 20, status='quality_rejected', attempts=1,
                processing_note=json.dumps({'screened_out': {'token_count': 100}}))
        self.db.refresh_repo_priority([source])
        self.assertEqual(self.db.query('SELECT pr_priority FROM data_source_registry WHERE source_id=%s',
                                       (source,))[0]['pr_priority'], 0)
        self.assertEqual(self.progress(source)['pr_schedule']['pages'], 0)
        self.assertEqual(self.progress(source)['pr_schedule']['state'], 'validation')

    def test_inventory_bot_rejection_preserves_old_ids_and_actual_recent_twenty(self):
        source = self.source(volume=500)
        for number in range(1, 21):
            self.pr(source, number, status='rejected', attempts=1,
                    processing_note=json.dumps({'screened_out': {'token_count': 100}}))
        known = self.pr(source, 21, status='passed', attempts=1,
                        processing_note=json.dumps({'screened_out': {'token_count': 33000}}))
        project = self.db.query('SELECT project FROM data_source_registry WHERE source_id=%s', (source,))[0]['project']
        rejection = dict(reason_code='trivial_pr_change', reason='Trivial PR change (bot_dependency_or_release)',
                         stage='inventory', evidence='bot_author_and_bump_title')
        entries = [dict(candidate(project, number=n), _refill_rejection=rejection) for n in range(21, 122)]
        with patch.object(self.db, 'refresh_repo_priority', wraps=self.db.refresh_repo_priority) as refresh:
            ids = self.db.register_group(entries)
            refresh.assert_not_called()
        self.assertEqual(ids[0], known)
        old, new = self.db.items([known, ids[1]])
        self.assertEqual(old['status'], 'passed')
        self.assertEqual((new['status'], new['reason_code'], new['attempts']), ('rejected', 'trivial_pr_change', 0))
        self.assertEqual(json.loads(new['boundary_note'])['inventory_rejection'], rejection)
        feedback = self.db._source_pr_yield(source, details=True)
        self.assertEqual(feedback, dict(finished=20, reached=1, passed=1, pending=0))
        self.db.refresh_repo_priority([source])
        self.assertEqual(self.db.query('SELECT pr_priority FROM data_source_registry WHERE source_id=%s', (source,))[0]['pr_priority'], 0)

    def test_old_five_table_schema_is_readable_and_init_is_additive(self):
        source = self.source(volume=500)
        item = self.pr(source)
        self.db.execute('ALTER TABLE data_source_registry DROP INDEX by_pr_priority, DROP COLUMN pr_priority')
        self.assertEqual(self.db.named_tables(), {'data_source_registry', 'data_candidate', 'data_text', 'data_pair_review_task', 'output_delivery_batch'})
        self.assertEqual(self.db.items([item])[0]['item_id'], item)
        with self.assertRaisesRegex(ValueError, 'datacollect init'):
            self.db.claim_batch(None, 'one')
        self.db.init()
        self.db.init()
        self.assertEqual(self.db.claim_batch([item], 'one')[0]['item_id'], item)
        self.assertEqual(self.progress(source)['merged_prs'], 500)
        self.assertEqual(self.db.query('SELECT pr_priority FROM data_source_registry WHERE source_id=%s', (source,))[0]['pr_priority'], 1)

    def test_atomic_volume_never_decreases_and_json_null_is_safe(self):
        source = self.source()
        self.db._meta_set(source, 'merged_prs', None)
        self.db.refresh_repo_priority([source])
        self.db.set_repo_volume(source, 800)
        self.db.set_repo_volume(source, 20)
        self.assertEqual(self.progress(source)['merged_prs'], 800)
        def update(value):
            peer = Store()
            try:
                peer.set_repo_volume(source, value)
            finally:
                peer.close()
        with ThreadPoolExecutor(max_workers=3) as pool:
            list(pool.map(update, (1000, 900, 2000, 1200)))
        self.assertEqual(self.progress(source)['merged_prs'], 2000)

    def test_lost_lock_and_cleanup_errors_never_leave_local_ownership(self):
        source = self.source()
        self.db.claim_refill_source(source, 'one')
        with patch.object(self.db, '_require_refill_owner', side_effect=TaskOwnershipError('lost')):
            self.assertFalse(self.db.release_refill_source(source, 'one'))
        self.assertNotIn(source, self.db._refill_owners)
        self.assertIsNotNone(self.db.claim_refill_source(source, 'two'))
        self.db.release_refill_source(source, 'two')
        query = self.db.query
        def broken(sql, args=()):
            if sql.startswith('SELECT source_id,channel'):
                raise RuntimeError('original failure')
            if 'RELEASE_LOCK' in sql:
                raise OSError('cleanup failure')
            return query(sql, args)
        with patch.object(self.db, 'query', side_effect=broken), \
                patch.object(self.db.conn, 'rollback', side_effect=OSError('rollback failure')), \
                patch.object(self.db.conn, 'commit') as commit:
            with self.assertRaisesRegex(RuntimeError, 'original failure'):
                self.db.claim_refill_source(source, 'one')
            commit.assert_not_called()
        self.db.conn.rollback()
        self.db.query('SELECT RELEASE_LOCK(%s)', (self.db._refill_lock_name(source),))
        self.assertNotIn(source, self.db._refill_owners)

    def test_refill_failures_back_off_and_success_resets_without_erasing_old_cursor(self):
        source = self.source()
        self.db._meta_set(source, 'pr_inventory', dict(cursor='old-ASC', direction='ASC'))
        for expected in (60, 300, 1800, 21600, 86400):
            state = self.db.claim_refill_source(source, 'one')
            self.assertIsNone(state['cursor'])
            self.assertEqual(self.progress(source)['pr_inventory']['cursor'], 'old-ASC')
            self.assertEqual(self.db.release_refill_source(source, 'one', error='synthetic'), expected)
            progress = self.progress(source)['pr_inventory']
            progress['retry_at'] = 0
            if 'desc' in progress:
                progress['desc']['retry_at'] = 0
            self.db._meta_set(source, 'pr_inventory', progress)
        self.db.claim_refill_source(source, 'one')
        self.assertEqual(self.db.release_refill_source(source, 'one', retry_after=120, failure=False), 120)
        self.assertEqual(self.progress(source)['pr_inventory']['failures'], 5)
        progress = self.progress(source)['pr_inventory'] | dict(retry_at=0)
        if 'desc' in progress:
            progress['desc']['retry_at'] = 0
        self.db._meta_set(source, 'pr_inventory', progress)
        self.db.claim_refill_source(source, 'one')
        self.db.commit_refill_page(source, 'one', None, [], None, True)
        self.db.release_refill_source(source, 'one')
        self.assertEqual(self.progress(source)['pr_inventory']['failures'], 0)
        self.assertEqual(self.progress(source)['pr_inventory']['direction'], 'DESC')

    def test_terminal_feedback_is_not_repeated_by_claim_or_download_retries(self):
        source = self.source(volume=500)
        item = self.pr(source)
        self.db._meta_set(source, 'pr_schedule', dict(pages=4))
        with patch.object(self.db, 'refresh_repo_priority', wraps=self.db.refresh_repo_priority) as feedback:
            row = self.db.claim_batch(None, 'one')[0]
            self.assertFalse(self.db._explicit_claim)
            self.assertEqual(feedback.call_count, 0)
            self.db.finish(row, 'rejected', 'synthetic')
            self.assertEqual(feedback.call_count, 1)
            another = self.pr(source, 2)
            row = self.db.claim_batch([another], 'one')[0]
            self.db.fail_downloads([row], 'synthetic connection', {another: 60})
            self.assertEqual(feedback.call_count, 1)
            state = self.db.query('SELECT pr_queue_at,pr_refill_at FROM data_source_registry WHERE source_id=%s', (source,))[0]
            self.assertIsNotNone(state['pr_queue_at'])
            # Under low-watermark prefetch, 1 queued PR < threshold 100 keeps refill eligible.
            self.assertIsNotNone(state['pr_refill_at'])

    def test_interrupted_index_initialization_rebuilds_both_lane_caches(self):
        source = self.source()
        working = self.pr(source, status='working')
        project = self.db.query('SELECT project FROM data_source_registry WHERE source_id=%s', (source,))[0]['project']
        repo = self.db.register(candidate(project, sha=independent_commit(project)))
        self.db.execute('UPDATE data_source_registry SET pr_queue_at=NULL,repo_queue_at=NULL,pr_refill_at=NOW(6) '
                        'WHERE source_id=%s', (source,))
        self.db.execute('ALTER TABLE data_source_registry DROP INDEX pr_refill')
        execute = self.db.execute
        def interrupted(sql, args=()):
            if sql.startswith('ALTER TABLE data_source_registry ADD INDEX pr_refill'):
                raise RuntimeError('synthetic interruption after backfill')
            return execute(sql, args)
        with patch.object(self.db, 'execute', side_effect=interrupted):
            with self.assertRaisesRegex(RuntimeError, 'interruption'):
                self.db.init()
        self.db.init()
        state = self.db.query('SELECT pr_queue_at,repo_queue_at,pr_refill_at FROM data_source_registry '
                              'WHERE source_id=%s', (source,))[0]
        self.assertIsNone(state['pr_queue_at'])
        # Under low-watermark prefetch, working PRs no longer block pr_refill_at.
        self.assertIsNotNone(state['pr_refill_at'])
        self.assertIsNotNone(state['repo_queue_at'])
        self.assertEqual(self.db.items([working])[0]['status'], 'working')
        with patch.dict(os.environ, DATACOLLECT_COLLECT_KIND='repo'):
            self.assertEqual(self.db.claim_batch(None, 'repo')[0]['item_id'], repo)

    def test_lane_query_uses_star_index_order_without_filesort(self):
        self.pr(self.source(volume=500, stars=100000))
        plan = self.db.query('EXPLAIN SELECT source_id,repo_star_sort,repo_pr_sort,pr_priority,pr_queue_at '
            'FROM data_source_registry FORCE INDEX(pr_star_queue) WHERE shard_id=1 '
            'AND pr_scheduled=1 AND pr_reprobe_at=0 AND pr_queue_at<=NOW(6) '
            'ORDER BY repo_star_band,repo_pr_sort DESC,repo_star_sort DESC,pr_rotation,pr_priority,pr_queue_at,source_id LIMIT 32')
        self.assertTrue(all(row['key'] == 'pr_star_queue' and 'filesort' not in row['Extra'].lower() for row in plan))

    def test_queue_and_refill_streams_share_global_order_and_rotation_state(self):
        inventory = self.source(stars=100000)
        self.pr(inventory)
        empty = self.source(stars=50000)
        for _ in range(3):
            self.assertEqual(list(self.db._ranked_sources('pr', include_empty=True)), [inventory, empty])
        self.db.execute('UPDATE data_source_registry SET pr_rotation=1 WHERE source_id=%s', (inventory,))
        self.assertEqual(list(self.db._ranked_sources('pr', include_empty=True)), [inventory, empty])

    def test_empty_page_budget_eventually_reaches_all_sources_after_real_exhaustion(self):
        high = [self.source(volume=500, stars=100000) for _ in range(40)]
        normal, low = self.source(stars=1000), self.source(stars=10)
        self.db.execute('UPDATE data_source_registry SET pr_priority=2 WHERE source_id=%s', (low,))
        all_calls = []
        def refill(source):
            all_calls.append(source)
            state = self.db.claim_refill_source(source, 'one')
            self.assertIsNotNone(state)
            self.db.commit_refill_page(source, 'one', state['cursor'], [], None, True)
            self.db.release_refill_source(source, 'one')
            return True
        for _ in range(11):
            before = len(all_calls)
            self.assertEqual(self.db.claim_batch(None, 'one', refill=refill), [])
            self.assertLessEqual(len(all_calls) - before, 4)
        self.assertEqual(all_calls, high + [normal, low])
        self.assertEqual(len(set(all_calls)), len(all_calls))
