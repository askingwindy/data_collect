"""Cutoff isolation and completion-order checks; never use the business database."""
from contextlib import redirect_stdout
from hashlib import sha256
from io import StringIO
import json
import os
import unittest
from unittest.mock import Mock, patch
from uuid import uuid4

from datacollect.github_native import RefillUnavailable
from datacollect.store import Store


CUTOFF = '2026-01-01T00:00:00Z'
OTHER_CUTOFF = '2025-01-01T00:00:00Z'


class ClaimConfigurationTests(unittest.TestCase):
    def test_invalid_global_cutoff_fails_before_queue_reads_or_recovery(self):
        store = Store.__new__(Store)
        store.restore_repo_cost = Mock()
        store.query = Mock()
        for kind in ('pr', 'both'):
            for value in ('', 'invalid', '2026-01-01T00:00:00+01:00'):
                with self.subTest(kind=kind, value=value), patch.dict(os.environ,
                        DATACOLLECT_GROUPED='1', DATACOLLECT_COLLECT_KIND=kind,
                        DATACOLLECT_MERGED_BEFORE=value):
                    with self.assertRaisesRegex(ValueError, 'DATACOLLECT_MERGED_BEFORE'):
                        store.claim_batch(None, 'configuration')
        store.restore_repo_cost.assert_not_called()
        store.query.assert_not_called()

    def test_missing_global_cutoff_fails_for_mixed_lane(self):
        store = Store.__new__(Store)
        with patch.dict(os.environ, DATACOLLECT_GROUPED='1', DATACOLLECT_COLLECT_KIND='both'):
            with patch.dict(os.environ):
                os.environ.pop('DATACOLLECT_MERGED_BEFORE', None)
                with self.assertRaisesRegex(ValueError, 'DATACOLLECT_MERGED_BEFORE'):
                    store.claim_batch(None, 'configuration')


@unittest.skipUnless(os.environ.get('DATACOLLECT_ENGINE_TESTS') == '1', 'Requires isolated MySQL')
class CollectionBoundaryTests(unittest.TestCase):
    def setUp(self):
        if os.environ.get('DATACOLLECT_DB_NAME') != 'datacollect_engine_test':
            raise RuntimeError('Use an isolated engine environment')
        self.admin = Store()
        self.database = 'datacollect_boundary_' + uuid4().hex
        self.admin.execute(f'CREATE DATABASE `{self.database}` CHARACTER SET utf8mb4')
        self.env = patch.dict(os.environ, DATACOLLECT_DB_NAME=self.database,
            DATACOLLECT_GROUPED='1', DATACOLLECT_MERGED_BEFORE=CUTOFF,
            DATACOLLECT_COLLECT_KIND='pr', DATACOLLECT_SOURCE_CONTINUE='0',
            DATACOLLECT_PR_SLIM='1',
            DATACOLLECT_PR_VALIDATION_PAGES='5', DATACOLLECT_PR_ROLLING_PAGES='5',
            DATACOLLECT_PR_REEVALUATE_PAGES='1')
        self.env.start()
        self.db = Store()
        self.db.init()
        self.seq = 0

    def tearDown(self):
        self.db.close()
        self.env.stop()
        self.admin.execute(f'DROP DATABASE `{self.database}`')
        self.admin.close()

    def source(self, *, cutoff=CUTOFF, stars=50000, selected=True):
        self.seq += 1
        source = self.db.execute('INSERT INTO data_source_registry(channel,project,repo_meta) VALUES(%s,%s,%s)',
            ('GitHub', f'fixture/boundary-{self.seq}', json.dumps(dict(stars=stars,
                merged_prs=1000, pr_inventory=dict(merged_before=cutoff, cursor='saved', exhausted=False)))))
        if selected:
            item = self.item(source, 0, kind='repo', status='selected')
            text = self.db.execute("INSERT INTO data_text(text_sha256,winner_item_id,source_id,kind,"
                "primary_language,domain,text_bytes,line_breaks,token_count,text_location,dedup_state,content_status) "
                "VALUES(%s,%s,%s,'repo','Python','Software',100,1,32000,'objects/fixture','checked','selected')",
                (sha256(str(item).encode()).digest(), item, source))
            self.db.execute('UPDATE data_candidate SET text_id=%s WHERE item_id=%s', (text, item))
        self.db._refresh_source(source, refresh_priority=False)
        return source

    def item(self, source, number, *, kind='pr', status='queued', cutoff=None, page=None):
        if cutoff is None:
            cutoff = self.meta(source)['pr_inventory']['merged_before']
        key = f'pull/{number}' if kind == 'pr' else 'commit/' + 'a' * 40
        item = self.db.execute('INSERT INTO data_candidate(source_id,kind,native_key,native_key_sha256,url,'
            'boundary_note,status,schedule_page,worker,attempts) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)',
            (source, kind, key, sha256(key.encode()).digest(), f'https://github.com/fixture/native/{number}',
             json.dumps(dict(inventory_merged_before=cutoff)), status, page,
             'boundary-worker' if status == 'working' else None, int(status == 'working')))
        self.db._refresh_source(source, refresh_priority=False)
        return item

    def meta(self, source):
        return json.loads(self.db.query('SELECT repo_meta FROM data_source_registry WHERE source_id=%s',
                                       (source,))[0]['repo_meta'])

    def test_automatic_claim_skips_conflict_preserves_evidence_and_claims_other_repository(self):
        conflict = self.source(cutoff=OTHER_CUTOFF, stars=100000)
        blocked = self.item(conflict, 1)
        good = self.source()
        allowed = self.item(good, 1)
        before = self.meta(conflict)
        log = StringIO()
        with redirect_stdout(log):
            rows = self.db.claim_batch(None, 'boundary-worker', pr_limit=20)
        self.assertEqual([row['item_id'] for row in rows], [allowed])
        self.assertEqual(self.db.items([blocked])[0]['status'], 'queued')
        self.assertEqual(self.meta(conflict), before)
        diagnostic = json.loads(log.getvalue())
        self.assertEqual((diagnostic['source_id'], diagnostic['reason_code']),
                         (conflict, 'inventory_cutoff_conflict'))
        with self.assertRaisesRegex(RefillUnavailable, 'cutoff'):
            self.db.claim_batch([blocked], 'explicit')

    def test_only_conflicting_sources_finish_without_refill_or_repeated_diagnostics(self):
        source = self.source(cutoff=OTHER_CUTOFF)
        self.item(source, 1)
        refill = Mock()
        log = StringIO()
        with redirect_stdout(log):
            self.assertEqual(self.db.claim_batch(None, 'boundary-worker', refill=refill), [])
            self.assertEqual(self.db.claim_batch(None, 'boundary-worker', refill=refill), [])
        refill.assert_not_called()
        self.assertEqual(len(log.getvalue().splitlines()), 1)
        self.assertFalse(self.db._refill_progress)

    def test_conflicting_empty_repositories_do_not_hide_usable_refill_behind_budget(self):
        bad_sources = [self.source(cutoff=OTHER_CUTOFF, stars=100000) for _ in range(5)]
        good = self.source()
        refilled = []
        def refill(source):
            refilled.append(source)
            self.item(source, len(refilled))
            return True
        with redirect_stdout(StringIO()):
            rows = self.db.claim_batch(None, 'boundary-worker', refill=refill)
        self.assertGreaterEqual(len(refilled), 1)
        self.assertTrue(all(s == good for s in refilled))
        self.assertEqual([row['source_id'] for row in rows], [good])
        for source in bad_sources:
            self.assertEqual(self.meta(source)['pr_inventory']['merged_before'], OTHER_CUTOFF)

    def test_same_repository_never_claims_other_cutoff_candidates(self):
        source = self.source()
        old = self.item(source, 1, cutoff=OTHER_CUTOFF)
        current = self.item(source, 2)
        rows = self.db.claim_batch(None, 'boundary-worker', pr_limit=20)
        self.assertEqual([row['item_id'] for row in rows], [current])
        self.assertEqual(self.db.items([old])[0]['status'], 'queued')

    def test_explicit_old_boundary_errors_but_uncovered_legacy_candidate_stays_queued(self):
        source = self.source()
        old = self.item(source, 1, cutoff=OTHER_CUTOFF)
        uncovered = self.item(source, 2)
        self.db.execute('UPDATE data_candidate SET boundary_note=NULL WHERE item_id=%s', (uncovered,))
        with self.assertRaisesRegex(RefillUnavailable, 'Candidate inventory cutoff'):
            self.db.claim_batch([old], 'explicit')
        self.assertEqual(self.db.claim_batch([uncovered], 'explicit'), [])
        with patch.dict(os.environ, DATACOLLECT_MERGED_BEFORE=OTHER_CUTOFF):
            self.assertEqual(self.db.claim_batch([uncovered], 'explicit'), [])
        self.assertEqual([row['status'] for row in self.db.items([old, uncovered])], ['queued', 'queued'])

    def test_explicit_old_boundary_does_not_override_source_exclusion_seal_or_repo_gate(self):
        for blocked in ('excluded', 'sealed', 'repo_not_selected'):
            with self.subTest(blocked=blocked):
                source = self.source(selected=blocked != 'repo_not_selected')
                old = self.item(source, 1, cutoff=OTHER_CUTOFF)
                if blocked == 'excluded':
                    self.db._meta_set(source, 'source_identity', dict(excluded=True))
                elif blocked == 'sealed':
                    self.db._meta_set(source, 'pr_inventory', dict(merged_before=CUTOFF, sealed=42))
                self.assertEqual(self.db.claim_batch([old], 'explicit'), [])
                self.assertEqual(self.db.items([old])[0]['status'], 'queued')

    def test_mixed_lane_keeps_repository_claimable_despite_pr_cutoff_conflict(self):
        source = self.source(cutoff=OTHER_CUTOFF, selected=False)
        repo = self.item(source, 0, kind='repo')
        pr = self.item(source, 1)
        with patch.dict(os.environ, DATACOLLECT_COLLECT_KIND='both'), redirect_stdout(StringIO()):
            rows = self.db.claim_batch(None, 'boundary-worker', pr_limit=20)
        self.assertEqual([row['item_id'] for row in rows], [repo])
        self.assertEqual(self.db.items([pr])[0]['status'], 'queued')

    def pending_page(self):
        source = self.source()
        values = []
        for number in range(1, 499):
            key = f'pull/{number}'
            values.append((source, 'pr', key, sha256(key.encode()).digest(),
                f'https://github.com/fixture/native/{number}',
                json.dumps(dict(inventory_merged_before=CUTOFF)), 'rejected', (number-1)//100+1))
        self.db.executemany('INSERT INTO data_candidate(source_id,kind,native_key,native_key_sha256,url,'
            'boundary_note,status,schedule_page) VALUES(%s,%s,%s,%s,%s,%s,%s,%s)', values)
        first = self.item(source, 499, status='working', page=5)
        second = self.item(source, 500, status='working', page=5)
        self.db._meta_set(source, 'pr_schedule', dict(pages=5))
        return source, {row['item_id']: row for row in self.db.items([first, second])}, first, second

    def complete(self, row, outcome):
        if outcome == 'download_failed':
            self.db.fail_downloads([row], 'ConnectionError: fixture', {row['item_id']: None})
        elif outcome == 'retry':
            self.db.fail_downloads([row], 'ConnectionError: fixture', {row['item_id']: 60})
        else:
            self.db.finish(row, outcome, outcome + ': fixture')

    def test_terminal_failure_order_keeps_scanning_without_auto_low_yield_closure(self):
        decisions = []
        for failure in ('failed', 'interrupted', 'download_failed'):
            for reverse in (False, True):
                with self.subTest(failure=failure, reverse=reverse):
                    source, rows, first, second = self.pending_page()
                    completions = [(rows[first], failure), (rows[second], 'rejected')]
                    for row, outcome in (completions[::-1] if reverse else completions):
                        self.complete(row, outcome)
                    meta = self.meta(source)
                    decisions.append((meta['pr_inventory'].get('closed_reason'),
                        meta['pr_inventory']['cursor'], meta['pr_schedule']['completed_pages'],
                        meta['pr_schedule']['rate_upper'], meta['pr_schedule']['state']))
                    self.assertIsNotNone(self.db.query('SELECT pr_refill_at FROM data_source_registry '
                                                      'WHERE source_id=%s', (source,))[0]['pr_refill_at'])
                    state = self.db.claim_refill_source(source, 'next-page')
                    self.assertIsNotNone(state)
                    self.db.release_refill_source(source, 'next-page')
        self.assertEqual(decisions, [(None, 'saved', 5, 0.2, 'priority')] * 6)

    def test_retry_remains_active_and_low_yield_does_not_auto_close(self):
        for reverse in (False, True):
            with self.subTest(reverse=reverse):
                source, rows, first, second = self.pending_page()
                completions = [(rows[first], 'retry'), (rows[second], 'rejected')]
                for row, outcome in (completions[::-1] if reverse else completions):
                    self.complete(row, outcome)
                self.assertNotIn('closed_reason', self.meta(source)['pr_inventory'])
                retry = self.db.items([first])[0]
                self.assertEqual((retry['status'], retry['attempts']), ('queued', 1))
                self.assertIn('ConnectionError', retry['last_error'])
                self.db.execute("UPDATE data_candidate SET next_run_at=NOW(6) WHERE item_id=%s", (first,))
                retried = self.db.claim_batch([first], 'retry-worker')[0]
                self.assertEqual((retried['item_id'], retried['attempts']), (first, 2))
                self.db.finish(retried, 'failed', 'ConnectionError: final fixture')
                self.assertNotIn('closed_reason', self.meta(source)['pr_inventory'])
                state = self.db.claim_refill_source(source, 'next-page')
                self.assertIsNotNone(state)
                self.db.release_refill_source(source, 'next-page')

    def test_mixed_download_failures_refresh_only_sources_with_terminal_prs(self):
        terminal, terminal_rows, terminal_first, terminal_last = self.pending_page()
        retry, retry_rows, retry_first, retry_last = self.pending_page()
        mixed, mixed_rows, mixed_first, mixed_last = self.pending_page()
        self.complete(terminal_rows[terminal_last], 'rejected')
        self.complete(retry_rows[retry_last], 'rejected')
        rows = [terminal_rows[terminal_first], retry_rows[retry_first],
                mixed_rows[mixed_first], mixed_rows[mixed_last]]
        delays = {terminal_first: None, retry_first: 60, mixed_first: None, mixed_last: 60}
        with patch.object(self.db, '_refresh_source', wraps=self.db._refresh_source) as refresh, \
                patch.object(self.db, 'refresh_repo_priority', wraps=self.db.refresh_repo_priority) as feedback:
            self.db.fail_downloads(rows, 'ConnectionError: mixed fixture', delays)
        requested = [call.args[0] for call in refresh.call_args_list
                     if call.kwargs.get('refresh_priority') is True]
        self.assertEqual(requested, [terminal, mixed])
        self.assertEqual([call.args[0] for call in feedback.call_args_list], [[terminal]])
        for source in (terminal, retry, mixed):
            self.assertNotIn('closed_reason', self.meta(source)['pr_inventory'])

    def test_finish_return_to_queue_does_not_repeat_completed_page_feedback(self):
        source = self.source()
        previous = self.item(source, 1, status='rejected', page=4)
        working = self.item(source, 2, status='working')
        self.db._meta_set(source, 'pr_schedule', dict(pages=4))
        row = self.db.items([working])[0]
        with patch.object(self.db, 'refresh_repo_priority', wraps=self.db.refresh_repo_priority) as feedback:
            self.db.finish(row, 'queued', 'Waiting for retry')
        feedback.assert_not_called()
        self.assertEqual(self.db.items([previous])[0]['status'], 'rejected')
        self.assertEqual(self.db.items([working])[0]['status'], 'queued')

    def test_confirmed_zero_output_keeps_existing_high_star_extra_validation(self):
        source, rows, first, second = self.pending_page()
        for item in (first, second):
            self.complete(rows[item], 'rejected')
        meta = self.meta(source)
        self.assertNotIn('closed_reason', meta['pr_inventory'])
        self.assertEqual((meta['pr_schedule']['state'], meta['pr_schedule']['zero_probe_until']),
                         ('extra_validation', 10))
        state = self.db.claim_refill_source(source, 'extra-validation')
        self.assertIsNotNone(state)
        self.db.release_refill_source(source, 'extra-validation')


if __name__ == '__main__':
    unittest.main()
