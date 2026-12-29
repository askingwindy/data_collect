"""Comprehensive unit & isolated-MySQL tests for dual-cursor pagination, low-watermark prefetch, and Option B."""
import json
import os
import unittest
from unittest.mock import patch

from datacollect import github_native as gh
from datacollect.scheduling import settings
from datacollect.store import Store, TaskOwnershipError
from tests.assembly_fixtures import independent_commit
from tests.test_pr_refill import pull, repository


CUTOFF = '2026-01-01T00:00:00Z'


class DualCursorGraphQLTests(unittest.TestCase):
    def test_prefetch_range(self):
        with patch.dict(os.environ, {}, clear=True):
            self.assertEqual(settings()['prefetch_threshold'], 300)
            for value in (0, 2000):
                os.environ['DATACOLLECT_PR_PREFETCH_THRESHOLD'] = str(value)
                self.assertEqual(settings()['prefetch_threshold'], value)
            for value in ('-1', '2001'):
                os.environ['DATACOLLECT_PR_PREFETCH_THRESHOLD'] = value
                with self.assertRaises(ValueError):
                    settings()

    def test_asc_early_stop_when_min_created_at_after_cutoff(self):
        p1 = pull(101, createdAt='2026-01-02T00:00:00Z', mergedAt='2026-01-03T00:00:00Z')
        p2 = pull(102, createdAt='2026-01-04T00:00:00Z', mergedAt='2026-01-05T00:00:00Z')
        with patch.object(gh, 'graphql', return_value=dict(
                node=repository(p1, p2, more=True, cursor='asc-more', total=500))):
            page = gh.merged_pr_page('org/fixture', 'asc-cur', repository_id='R_fixture',
                                     direction='ASC', merged_before=CUTOFF)
        self.assertTrue(page['asc_cutoff_reached'])
        self.assertTrue(page['exhausted'])
        self.assertIsNone(page['next_cursor'])
        self.assertEqual(page['after_cutoff'], 2)
        self.assertEqual(page['rows'], [])
        self.assertEqual(page['boundary']['min_created_at'], '2026-01-02T00:00:00Z')
        self.assertTrue(page['boundary']['asc_cutoff_reached'])

    def test_asc_continues_when_some_node_created_at_on_or_before_cutoff(self):
        p1 = pull(101, createdAt='2025-12-31T23:59:59Z', mergedAt='2026-01-03T00:00:00Z')
        p2 = pull(102, createdAt='2026-01-04T00:00:00Z', mergedAt='2026-01-05T00:00:00Z')
        with patch.object(gh, 'graphql', return_value=dict(
                node=repository(p1, p2, more=True, cursor='asc-more', total=500))):
            page = gh.merged_pr_page('org/fixture', 'asc-cur', repository_id='R_fixture',
                                     direction='ASC', merged_before=CUTOFF)
        self.assertFalse(page['asc_cutoff_reached'])
        self.assertFalse(page['exhausted'])
        self.assertEqual(page['next_cursor'], 'asc-more')

    def test_list_bot_trivial_prescreen_strict_evidence(self):
        bot_ok = pull(1, title='update lockfile for dependency 1.2.3',
                      author=dict(login='renovate[bot]'), changedFiles=2, additions=5, deletions=5)
        bot_reviewed = pull(2, title='update lockfile for dependency 1.2.3',
                            author=dict(login='renovate[bot]'), changedFiles=2, additions=5, deletions=5,
                            reviews=dict(totalCount=1))
        human = pull(3, title='update lockfile for dependency 1.2.3',
                     author=dict(login='alice'), changedFiles=2, additions=5, deletions=5)
        bot_big = pull(4, title='update packages 1.0 to 2.0',
                       author=dict(login='github-actions[bot]'), changedFiles=10, additions=200, deletions=50)
        with patch.object(gh, 'graphql', return_value=dict(
                node=repository(bot_ok, bot_reviewed, human, bot_big))):
            rows = gh.merged_pr_page('org/fixture', repository_id='R_fixture')['rows']
        self.assertEqual(rows[0]['_refill_rejection']['reason_code'], 'trivial_pr_change')
        for row in rows[1:]:
            self.assertNotIn('_refill_rejection', row)


@unittest.skipUnless(os.environ.get('DATACOLLECT_ENGINE_TESTS') == '1', 'Requires isolated MySQL')
class DualCursorStoreTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if os.environ.get('DATACOLLECT_DB_NAME') != 'datacollect_engine_test':
            raise RuntimeError('Launch through the isolated engine test environment')
        cls.database = f'dc_dual_cursor_{os.getpid()}'
        cls.admin = Store()
        cls.admin.execute(f'CREATE DATABASE `{cls.database}`')
        cls.env = patch.dict(os.environ, DATACOLLECT_DB_NAME=cls.database,
                             DATACOLLECT_GROUPED='1', DATACOLLECT_MERGED_BEFORE=CUTOFF,
                             DATACOLLECT_COLLECT_KIND='pr', DATACOLLECT_PR_BIDIRECTIONAL='1')
        cls.env.start()
        cls.db = Store()
        cls.db.init()
        cls.peer = Store()

    @classmethod
    def tearDownClass(cls):
        cls.peer.close()
        cls.db.close()
        cls.env.stop()
        cls.admin.execute(f'DROP DATABASE IF EXISTS `{cls.database}`')
        cls.admin.close()

    def _setup_repo(self, project):
        repo_id = self.db.register(gh.candidate(project, sha=independent_commit(project)))
        source = self.db.items([repo_id])[0]['source_id']
        from hashlib import sha256
        self.db.execute(
            "INSERT INTO data_text(source_id,kind,text_location,text_bytes,line_breaks,token_count,"
            "text_sha256,dedup_state,content_status,winner_item_id,primary_language,domain) "
            "VALUES (%s,'repo','raw/r',100,10,40000,%s,'checked','selected',%s,'Python','General Library')",
            (source, sha256(project.encode()).digest(), repo_id))
        text_id = self.db.query('SELECT LAST_INSERT_ID() AS id')[0]['id']
        self.db.execute("UPDATE data_candidate SET status='selected',text_id=%s WHERE item_id=%s",
                        (text_id, repo_id))
        self.db._refresh_source(source, refresh_priority=False)
        return repo_id, source

    def _inv(self, source):
        raw = self.db.query('SELECT repo_meta FROM data_source_registry WHERE source_id=%s',
                            (source,))[0]['repo_meta']
        return json.loads(raw)['pr_inventory']

    def test_1_small_repo_finishes_in_one_desc_call_without_asc(self):
        _, source = self._setup_repo('org/small-dual')
        state = self.db.claim_refill_source(source, 'w1')
        self.assertEqual(state['direction'], 'DESC')
        self.assertIsNone(state['cursor'])
        rows = [gh.candidate('org/small-dual', number=1) | dict(_merged_at='2025-06-01T00:00:00Z')]
        self.db.commit_refill_page(
            source, 'w1', None, rows, None, True, total=1, direction='DESC',
            boundary=dict(first_created_at='2025-05-01T00:00:00Z', first_number=1,
                          last_created_at='2025-05-01T00:00:00Z', last_number=1))
        self.db.release_refill_source(source, 'w1')
        inv = self._inv(source)
        self.assertTrue(inv['exhausted'])
        self.assertEqual(inv['desc']['pages'], 1)
        self.assertEqual(inv['asc']['pages'], 0)
        self.assertIsNone(self.db.claim_refill_source(source, 'w1'))

    def test_first_page_requires_known_large_count_and_bidirectional_mode(self):
        _, source = self._setup_repo('org/parallel-gate')
        for count, enabled in ((None, '1'), (100, '1'), (101, '0')):
            with self.subTest(count=count, enabled=enabled), patch.dict(
                    os.environ, DATACOLLECT_PR_BIDIRECTIONAL=enabled):
                if count is not None:
                    self.db._meta_set(source, 'merged_prs', count)
                self.assertEqual(self.db.claim_refill_source(source, 'd')['direction'], 'DESC')
                try:
                    self.assertIsNone(self.peer.claim_refill_source(source, 'a'))
                    self.assertIsNone(self.peer.claim_refill_source(source, 'a', direction='ASC'))
                finally:
                    self.db.release_refill_source(source, 'd')

    def test_both_first_pages_can_run_and_asc_commit_first(self):
        project = 'org/parallel-large'
        _, source = self._setup_repo(project)
        self.db._meta_set(source, 'merged_prs', 101)
        self.assertEqual(self.db.claim_refill_source(source, 'd')['direction'], 'DESC')
        self.assertEqual(self.peer.claim_refill_source(source, 'a')['direction'], 'ASC')
        try:
            for conn, worker, side, numbers in (
                    (self.peer, 'a', 'ASC', range(1, 61)), (self.db, 'd', 'DESC', range(101, 40, -1))):
                def stamp(n):
                    return f'2025-01-01T00:{n // 60:02d}:{n % 60:02d}Z'
                rows = [gh.candidate(project, number=n) | dict(_merged_at=stamp(n)) for n in numbers]
                conn.commit_refill_page(source, worker, None, rows, side + '-next', False,
                                        total=101, direction=side,
                                        boundary=dict(first_created_at=stamp(numbers[0]), first_number=numbers[0],
                                                      last_created_at=stamp(numbers[-1]), last_number=numbers[-1]))
                self.assertEqual(self._inv(source)['exhausted'], side == 'DESC')
        finally:
            self.db.release_refill_source(source, 'd')
            self.peer.release_refill_source(source, 'a')
        keys = self.db.query("SELECT native_key FROM data_candidate WHERE kind='pr' AND source_id=%s", (source,))
        self.assertCountEqual([r['native_key'] for r in keys], [f'pull/{n}' for n in range(1, 102)])
        self.assertIsNone(self.db.claim_refill_source(source, 'd'))

    def test_2_dual_cursor_concurrent_locks_and_strict_tie_safe_meeting(self):
        _, source = self._setup_repo('org/mega-dual')
        # Step 1: DESC page 1 runs first.
        s1 = self.db.claim_refill_source(source, 'w1')
        self.assertEqual(s1['direction'], 'DESC')
        self.db.commit_refill_page(
            source, 'w1', None,
            [gh.candidate('org/mega-dual', number=100) | dict(_merged_at='2025-12-01T00:00:00Z')],
            'desc-1', False, total=100, direction='DESC',
            boundary=dict(first_created_at='2025-12-01T00:00:00Z', first_number=100,
                          last_created_at='2025-06-01T00:00:00Z', last_number=50))
        self.db.release_refill_source(source, 'w1')
        self.assertFalse(self._inv(source)['exhausted'])

        # Step 2: Concurrent dual locks — w1 holds DESC, peer automatically claims ASC!
        d_state = self.db.claim_refill_source(source, 'w1', direction='DESC')
        self.assertEqual(d_state['direction'], 'DESC')
        a_state = self.peer.claim_refill_source(source, 'w2')
        self.assertEqual(a_state['direction'], 'ASC')
        # While both locks are held, repo_group_state MUST NOT be ready!
        self.assertEqual(self.db.repo_group_state(source)['reason'], 'inventory_incomplete')

        # Commit ASC with SAME timestamp as DESC (tie!) -> MUST NOT stop prematurely!
        self.peer.commit_refill_page(
            source, 'w2', None,
            [gh.candidate('org/mega-dual', number=50) | dict(_merged_at='2025-06-01T00:00:00Z')],
            'asc-1', False, total=100, direction='ASC',
            boundary=dict(first_created_at='2025-01-01T00:00:00Z', first_number=1,
                          last_created_at='2025-06-01T00:00:00Z', last_number=50))
        self.peer.release_refill_source(source, 'w2')
        self.assertFalse(self._inv(source)['exhausted'])

        # Commit DESC advancing past tie (down to 2025-05-31T23:59:59Z < 2025-06-01T00:00:00Z)!
        # Overlap includes duplicate pull/50 -> idempotently deduplicated by unique key.
        self.db.commit_refill_page(
            source, 'w1', 'desc-1',
            [gh.candidate('org/mega-dual', number=50) | dict(_merged_at='2025-06-01T00:00:00Z'),
             gh.candidate('org/mega-dual', number=49) | dict(_merged_at='2025-05-31T23:59:59Z')],
            'desc-2', False, total=100, direction='DESC',
            boundary=dict(first_created_at='2025-06-01T00:00:00Z', first_number=50,
                          last_created_at='2025-05-31T23:59:59Z', last_number=49))
        self.db.release_refill_source(source, 'w1')
        inv = self._inv(source)
        self.assertTrue(inv['exhausted'])
        count = self.db.query("SELECT COUNT(*) AS n FROM data_candidate WHERE source_id=%s AND kind='pr'",
                              (source,))[0]['n']
        self.assertEqual(count, 3)  # #100, #50 (deduped), #49

    def test_3_asc_cutoff_early_stop_marks_whole_repo_exhausted(self):
        _, source = self._setup_repo('org/cutoff-asc')
        s1 = self.db.claim_refill_source(source, 'w1')
        self.db.commit_refill_page(
            source, 'w1', None, [], 'desc-1', False, total=500, direction='DESC',
            boundary=dict(first_created_at='2026-02-01T00:00:00Z', first_number=500,
                          last_created_at='2026-01-10T00:00:00Z', last_number=400))
        self.db.release_refill_source(source, 'w1')
        s2 = self.db.claim_refill_source(source, 'w1')
        self.assertEqual(s2['direction'], 'ASC')
        self.db.commit_refill_page(
            source, 'w1', None, [], None, True, total=500, direction='ASC',
            boundary=dict(first_created_at='2026-01-02T00:00:00Z', first_number=1,
                          last_created_at='2026-01-03T00:00:00Z', last_number=10,
                          min_created_at='2026-01-02T00:00:00Z', asc_cutoff_reached=True))
        self.db.release_refill_source(source, 'w1')
        self.assertTrue(self._inv(source)['exhausted'])

    def test_4_crash_replay_idempotency_mid_asc(self):
        _, source = self._setup_repo('org/replay-asc')
        s1 = self.db.claim_refill_source(source, 'w1')
        self.db.commit_refill_page(
            source, 'w1', None,
            [gh.candidate('org/replay-asc', number=10) | dict(_merged_at='2025-12-01T00:00:00Z')],
            'desc-1', False, total=50, direction='DESC',
            boundary=dict(first_created_at='2025-12-01T00:00:00Z', first_number=10,
                          last_created_at='2025-11-01T00:00:00Z', last_number=8))
        self.db.release_refill_source(source, 'w1')
        # Claim ASC, simulate crash before commit (release without commit).
        s2 = self.db.claim_refill_source(source, 'w1')
        self.assertEqual(s2['direction'], 'ASC')
        self.db.release_refill_source(source, 'w1')
        # Wrong expected_cursor must fail with TaskOwnershipError.
        s3 = self.db.claim_refill_source(source, 'w1', direction='ASC')
        with self.assertRaises(TaskOwnershipError):
            self.db.commit_refill_page(source, 'w1', 'wrong-cursor', [], 'asc-1', False, direction='ASC')
        self.db.commit_refill_page(
            source, 'w1', s3['cursor'],
            [gh.candidate('org/replay-asc', number=1) | dict(_merged_at='2025-01-01T00:00:00Z')],
            'asc-1', False, total=50, direction='ASC',
            boundary=dict(first_created_at='2025-01-01T00:00:00Z', first_number=1,
                          last_created_at='2025-02-01T00:00:00Z', last_number=2))
        self.db.release_refill_source(source, 'w1')
        self.assertEqual(self._inv(source)['asc']['cursor'], 'asc-1')

    def test_5_prefetch_runs_with_working_and_group_state_waits_for_both_locks(self):
        _, source = self._setup_repo('org/prefetch-lock')
        s1 = self.db.claim_refill_source(source, 'w1')
        self.db.commit_refill_page(
            source, 'w1', None,
            [gh.candidate('org/prefetch-lock', number=1) | dict(_merged_at='2025-06-01T00:00:00Z')],
            'desc-1', False, total=10, direction='DESC',
            boundary=dict(first_created_at='2025-06-01T00:00:00Z', first_number=1,
                          last_created_at='2025-05-01T00:00:00Z', last_number=1))
        self.db.release_refill_source(source, 'w1')
        pr = self.db.query("SELECT item_id FROM data_candidate WHERE source_id=%s AND kind='pr'",
                           (source,))[0]['item_id']
        # Mark PR as working -> low-watermark prefetch STILL allows refill!
        self.db.execute("UPDATE data_candidate SET status='working',worker='c1',attempts=1 WHERE item_id=%s",
                        (pr,))
        self.db._refresh_source(source, refresh_priority=False)
        a_state = self.peer.claim_refill_source(source, 'w2', direction='ASC')
        self.assertIsNotNone(a_state)
        # Even if inventory is marked exhausted, repo_group_state MUST wait for ASC lock & working PR.
        inv = self._inv(source)
        inv['exhausted'] = True
        self.db._meta_set(source, 'pr_inventory', inv)
        self.db.execute("UPDATE data_candidate SET status='rejected' WHERE item_id=%s", (pr,))
        self.assertEqual(self.db.repo_group_state(source)['reason'], 'working_candidates')
        self.peer.release_refill_source(source, 'w2')
        self.assertEqual(self.db.repo_group_state(source)['reason'], 'no_qualified_pr')

    def test_concurrent_crossing_second_commit_is_idempotent_and_single_end_exhausts(self):
        from datacollect.github_native import _list_bot_trivial_reason
        # GraphQL returns bare bot logins without [bot].
        pr_node = dict(title='chore(deps): bump urllib3 to 2.2.3',
                       comments={'totalCount': 0}, reviews={'totalCount': 0},
                       reviewThreads={'totalCount': 0},
                       closingIssuesReferences={'totalCount': 0},
                       changedFiles=2, additions=4, deletions=4)
        self.assertEqual(_list_bot_trivial_reason(pr_node, 'dependabot'), 'bot_dependency_or_release')
        self.assertEqual(_list_bot_trivial_reason(pr_node, 'renovate'), 'bot_dependency_or_release')
        self.assertIsNone(_list_bot_trivial_reason(pr_node, 'alice'))
        missing_threads = {key: value for key, value in pr_node.items() if key != 'reviewThreads'}
        self.assertIsNone(_list_bot_trivial_reason(missing_threads, 'dependabot'))

        _, source = self._setup_repo('demo/race')
        row = lambda n: gh.candidate('demo/race', number=n) | dict(_merged_at='2025-06-01T00:00:00Z')
        # Page 1 DESC
        d1 = self.db.claim_refill_source(source, 'w1')
        self.db.commit_refill_page(
            source, 'w1', None, [row(100)], 'cur-d1', False,
            direction='DESC',
            boundary=dict(first_created_at='2026-10-01T00:00:00Z', first_number=100,
                          last_created_at='2026-06-01T00:00:00Z', last_number=51))
        self.db.release_refill_source(source, 'w1')
        # Both DESC and ASC claim concurrently
        a1 = self.peer.claim_refill_source(source, 'w2', direction='ASC')
        d2 = self.db.claim_refill_source(source, 'w1', direction='DESC')
        self.assertIsNotNone(a1)
        self.assertIsNotNone(d2)
        # Worker 1 (DESC) reaches hasNextPage=False first -> whole repo exhausted immediately!
        self.db.commit_refill_page(
            source, 'w1', 'cur-d1', [row(50)], None, True,
            direction='DESC',
            boundary=dict(first_created_at='2026-05-31T00:00:00Z', first_number=50,
                          last_created_at='2026-01-01T00:00:00Z', last_number=1))
        self.db.release_refill_source(source, 'w1')
        self.assertTrue(self._inv(source)['exhausted'])
        # Worker 2 (ASC) commits its already-in-flight page -> clean idempotent no-op, no TaskOwnershipError!
        ids = self.peer.commit_refill_page(
            source, 'w2', None, [row(1)], 'cur-a1', False,
            direction='ASC',
            boundary=dict(first_created_at='2026-01-01T00:00:00Z', first_number=1,
                          last_created_at='2026-03-01T00:00:00Z', last_number=25))
        self.assertEqual(len(ids), 1)
        self.peer.release_refill_source(source, 'w2')
        inv = self._inv(source)
        self.assertTrue(inv['exhausted'])
        self.assertEqual(inv.get('failures', 0), 0)
