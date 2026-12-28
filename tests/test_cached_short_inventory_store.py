"""Verified cached-body inventory rejection on an isolated disposable MySQL."""
import json
import os
import unittest
from copy import deepcopy

from datacollect.store import _inventory_rejection
from tests import test_refill_evidence as fixtures

CUTOFF, listed = fixtures.CUTOFF, fixtures.listed


def short_row(number=1, **changes):
    rejection = dict(reason_code='token_short', stage='inventory', evidence='cached_pr_body',
                     reason='Final assembled PR body below 32000 UTF-8 bytes (cached inventory)',
                     head_sha='a' * 40, repository_id='R_fixture', commit_count=1,
                     discussion_counts=dict(comments=0, reviews=0, reviewThreads=0, closingIssuesReferences=0),
                     body_bytes=31999)
    return listed(number, _refill_rejection=rejection) | changes


class CachedShortEvidenceTests(unittest.TestCase):
    def test_only_actual_verified_cached_assembly_below_byte_minimum_is_accepted(self):
        row = short_row()
        self.assertEqual(_inventory_rejection(row), row['_refill_rejection'])
        for field, value in [('stage', 'details'), ('evidence', 'post_bytes'), ('body_bytes', None),
                             ('body_bytes', True), ('body_bytes', -1), ('body_bytes', 32000),
                             ('head_sha', 'b' * 40), ('repository_id', 'r_fixture'),
                             ('commit_count', True), ('commit_count', 2)]:
            invalid = deepcopy(row)
            invalid['_refill_rejection'][field] = value
            with self.subTest(field=field, value=value):
                self.assertEqual(_inventory_rejection(invalid), {})
        for field in ('comments', 'reviews', 'reviewThreads', 'closingIssuesReferences'):
            for counts in ('_pull_counts', '_refill_rejection'):
                invalid = deepcopy(row)
                target = invalid[counts] if counts == '_pull_counts' else invalid[counts]['discussion_counts']
                del target[field]
                with self.subTest(field=field, counts=counts):
                    self.assertEqual(_inventory_rejection(invalid), {})
        for source in ('gharchive', 'rest', None):
            invalid = deepcopy(row)
            invalid['_pull_counts']['source'] = source
            self.assertEqual(_inventory_rejection(invalid), {})
        invalid = deepcopy(row)
        del invalid['_refill_rejection']['body_bytes']
        invalid['_refill_rejection'].update(body_bytes_upper_bound=31999, byte_check='reference_record_issue')
        self.assertEqual(_inventory_rejection(invalid), {})


@unittest.skipUnless(os.getenv('DATACOLLECT_MYSQL_TESTS') == '1' and
                     os.getenv('DATACOLLECT_DB_NAME') == 'datacollect_engine_test', 'Isolated MySQL only')
class CachedShortInventoryStoreTests(unittest.TestCase):
    setUp = fixtures.RefillEvidenceStoreTests.setUp
    candidate = fixtures.RefillEvidenceStoreTests.candidate
    note = fixtures.RefillEvidenceStoreTests.note
    progress = fixtures.RefillEvidenceStoreTests.progress
    publish = fixtures.RefillEvidenceStoreTests.publish

    def test_new_and_duplicate_pristine_original_ids_reject_without_fetch_or_retry(self):
        ids = self.publish([short_row(), short_row(2)])
        self.assertEqual(ids[0], self.old)
        for item in ids:
            row = self.candidate(item)
            self.assertEqual((row['status'], row['reason_code'], row['attempts']), ('rejected', 'token_short', 0))
            for field in ('raw_location', 'rights_location', 'text_id', 'worker', 'processing_note'):
                self.assertIsNone(row[field])
            self.assertEqual(self.note(item)['inventory_rejection']['body_bytes'], 31999)
            self.assertEqual(self.note(item)['inventory_merged_before'], CUTOFF)
            self.assertEqual(self.note(item)['repository_id'], 'R_fixture')
            self.assertEqual(self.note(item)['head_sha'], 'a' * 40)
            with self.assertRaisesRegex(ValueError, 'failed/interrupted'):
                self.db.retry(item, 'must not revive verified short object')
        self.assertIsNone(self.db.claim(ids, 'must-not-fetch'))
        before = [self.candidate(item) for item in ids]
        replay = self.publish([short_row(), short_row(2)], cursor='next', next_cursor='after-replay')
        self.assertEqual(replay, ids)
        for item, original in zip(ids, before):
            current = self.candidate(item)
            for field in ('status', 'reason_code', 'reason', 'attempts', 'next_run_at'):
                self.assertEqual(current[field], original[field])
        self.assertEqual(self.db.register(short_row(2)), ids[1])

    def test_invalid_or_unknown_short_hints_remain_queued(self):
        variants = []
        for number, changes in enumerate([dict(body_bytes=32000), dict(evidence='post_bytes'),
                                           dict(head_sha='b' * 40), dict(repository_id='wrong'),
                                           dict(commit_count=2)], 2):
            row = short_row(number)
            row['_refill_rejection'].update(changes)
            variants.append(row)
        missing = short_row(7, _pull_counts=dict(source='graphql', commits=1))
        old = short_row(8)
        old['_pull_counts']['source'] = 'gharchive'
        ids = self.publish([*variants, missing, old])
        for item in ids:
            self.assertEqual(self.candidate(item)['status'], 'queued')
            self.assertNotIn('inventory_rejection', self.note(item))

    def test_failed_retried_working_raw_and_terminal_originals_keep_history(self):
        cases = [dict(status='failed', attempts=2, reason='download failed', reason_code='fetch_failed', last_error='timeout'),
                 dict(status='queued', attempts=2, reason='retry original timeout', reason_code='retry', last_error='timeout'),
                 dict(status='working', attempts=1, worker='active-worker'),
                 dict(status='queued', raw_location='raw/original.json'),
                 dict(status='selected', attempts=1),
                 dict(status='rejected', reason='prior decision', reason_code='historical')]
        ids = [self.old] + self.db.register_group([listed(n, _pull_counts=None) for n in range(2, len(cases) + 1)])
        for item, case in zip(ids, cases):
            for key, value in case.items():
                self.db.execute(f'UPDATE data_candidate SET {key}=%s WHERE item_id=%s', (value, item))
        before = {item: self.candidate(item) for item in ids}
        self.publish([short_row(n) for n in range(1, len(cases) + 1)])
        for item in ids:
            current = self.candidate(item)
            for key in ('status', 'attempts', 'worker', 'raw_location', 'reason', 'reason_code', 'last_error', 'next_run_at'):
                self.assertEqual(current[key], before[item][key], (item, key))
            self.assertNotIn('inventory_rejection', self.note(item))

    def test_conflicting_head_or_cutoff_keeps_original_evidence_and_is_not_short_rejected(self):
        for original in (dict(head_sha='b' * 40), dict(inventory_merged_before='2025-01-01T00:00:00Z')):
            self.db.execute("UPDATE data_candidate SET status='queued',reason=NULL,reason_code=NULL,boundary_note=%s WHERE item_id=%s",
                            (json.dumps(original), self.old))
            cursor = self.progress()['cursor']
            self.publish([short_row()], cursor=cursor, next_cursor=cursor + '-more')
            self.assertEqual(self.note(self.old), original)
            self.assertEqual(self.candidate(self.old)['status'], 'needs_review')
            self.assertEqual(self.candidate(self.old)['reason_code'], 'inventory_conflict')

    def test_after_cutoff_never_registers_or_rejects_new_object(self):
        row = short_row(2, _merged_at='2026-02-01T00:00:00Z')
        self.assertEqual(self.publish([row]), [])
        self.assertEqual(self.db.query("SELECT COUNT(*) AS n FROM data_candidate WHERE source_id=%s", (self.source,))[0]['n'], 1)
        self.assertEqual(self.progress()['cursor'], 'next')

    def test_inventory_negatives_keep_native_page_denominator_without_counting_as_fetched(self):
        ids = self.publish([short_row(), short_row(2)])
        self.assertEqual(self.db._source_pr_yield(self.source), (0, 0))
        meta = json.loads(self.db.query('SELECT repo_meta FROM data_source_registry WHERE source_id=%s', (self.source,))[0]['repo_meta'])
        schedule = meta['pr_schedule']
        self.assertEqual((schedule['size'], schedule['rejected'], schedule['effective']), (2, 2, 2))
        self.assertEqual(schedule['accepted'], 0)
        self.assertTrue(all(self.candidate(item)['attempts'] == 0 for item in ids))
