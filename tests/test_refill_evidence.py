"""Replay and historical-evidence contracts on a disposable five-table MySQL."""
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from time import time_ns
import unittest
from unittest.mock import Mock, patch

from datacollect import github_native as gh
from datacollect.git_material import GitObjects
from datacollect.store import Store, TaskOwnershipError


CUTOFF = '2026-01-01T00:00:00Z'


def listed(number=1, project='old/fixture', **changes):
    return dict(gh.candidate(project, number=number), _repository_id='R_fixture',
                _head_sha='a' * 40, _merged_at='2020-01-01T00:00:00Z',
                _pull_counts=dict(source='graphql', commits=1, comments=0, reviews=0,
                                  reviewThreads=0, closingIssuesReferences=0,
                                  body_bytes=10, changedFiles=1, changed_files=1)) | changes


class RefillEvidenceBatchTests(unittest.TestCase):
    def test_one_cutoff_update_for_one_hundred_unchanged_new_candidates(self):
        store = object.__new__(Store)
        source = dict(channel='GitHub', project='old/fixture', github_repo_id='R_fixture')
        rows = [listed(number) for number in range(1, 101)]
        saved = [dict(item_id=n, kind='pr', native_key=row['native_key'], url=row['url'],
                      attempts=0, status='queued', boundary_note=json.dumps({
                          key: row['_' + key] for key in ('repository_id', 'head_sha', 'merged_at', 'pull_counts')}))
                 for n, row in enumerate(rows, 1)]
        store.query = Mock(return_value=saved)
        store.execute = Mock()
        store.event = Mock()
        store._merge_refill_evidence(7, rows, list(range(1, 101)), source, CUTOFF)
        store.execute.assert_called_once()
        sql, args = store.execute.call_args.args
        self.assertIn('JSON_SET', sql)
        self.assertEqual(args, (CUTOFF, 7, tuple(range(1, 101))))
        self.assertNotIn('SELECT *', store.query.call_args.args[0])
        store.event.assert_not_called()


@unittest.skipUnless(os.getenv('DATACOLLECT_MYSQL_TESTS') == '1' and
                     os.getenv('DATACOLLECT_DB_NAME') == 'datacollect_engine_test', 'Isolated MySQL only')
class RefillEvidenceStoreTests(unittest.TestCase):
    def setUp(self):
        admin = Store()
        self.addCleanup(admin.close)
        name = f'datacollect_refill_evidence_{time_ns()}'
        admin.execute(f'CREATE DATABASE {name} CHARACTER SET utf8mb4 COLLATE utf8mb4_bin')
        self.addCleanup(admin.execute, f'DROP DATABASE {name}')
        self.enterContext(patch.dict(os.environ, DATACOLLECT_DB_NAME=name,
                                     DATACOLLECT_GROUPED='1', DATACOLLECT_MERGED_BEFORE=CUTOFF))
        self.db = Store()
        self.addCleanup(self.db.close)
        self.db.init()
        self.db.work = Path(self.enterContext(TemporaryDirectory()))
        self.old = self.db.register(dict(gh.candidate('old/fixture', number=1), _repository_id='R_fixture'))
        self.source = self.candidate(self.old)['source_id']
        self.db._meta_set(self.source, 'pr_inventory', dict(
            cursor='seed', direction='DESC', exhausted=False, merged_before=CUTOFF))
        # Own exactly the same connection lock as a collector, without taking
        # or changing any real collection task or requiring a selected Repo.
        self.db.query('SELECT GET_LOCK(%s,0)', (self.db._refill_lock_name(self.source),))
        self.db._refill_owners = {self.source: 'fixture-worker'}
        self.addCleanup(self.db._release_refill_lock, self.source)

    def candidate(self, item):
        return self.db.query('SELECT * FROM data_candidate WHERE item_id=%s', (item,))[0]

    def note(self, item):
        return json.loads(self.candidate(item)['boundary_note'] or '{}')

    def progress(self):
        return json.loads(self.db.query('SELECT repo_meta FROM data_source_registry WHERE source_id=%s',
                                       (self.source,))[0]['repo_meta'])['pr_inventory']

    def publish(self, rows, *, cursor='seed', next_cursor='next', exhausted=False, **changes):
        return self.db.commit_refill_page(self.source, 'fixture-worker', cursor, rows, next_cursor,
                                         exhausted, repo_id='R_fixture', project=rows[0]['project'], **changes)

    def test_old_and_new_page_merges_evidence_and_rejects_only_pristine_old_number(self):
        rejection = dict(reason_code='trivial_pr_change', reason='Bot bump', evidence='bot_author_and_bump_title')
        rows = [listed(_refill_rejection=rejection), listed(2)]
        ids = self.publish(rows)
        self.assertEqual(ids[0], self.old)
        old = self.candidate(self.old)
        self.assertEqual((old['status'], old['reason_code'], old['attempts']), ('rejected', 'trivial_pr_change', 0))
        self.assertEqual(self.candidate(ids[1])['status'], 'queued')
        for item in ids:
            note = self.note(item)
            self.assertEqual(note['repository_id'], 'R_fixture')
            self.assertEqual(note['head_sha'], 'a' * 40)
            self.assertEqual(note['merged_at'], '2020-01-01T00:00:00Z')
            self.assertEqual(note['pull_counts']['reviews'], 0)
            self.assertEqual(note['inventory_merged_before'], CUTOFF)
        self.assertEqual(self.note(self.old)['inventory_rejection'], rejection)
        self.assertEqual(self.progress()['cursor'], 'next')

    def test_failed_retried_working_raw_and_terminal_records_keep_results(self):
        cases = [dict(status='failed', attempts=2, reason='download failed', last_error='timeout'),
                 dict(status='queued', attempts=2, reason='retry retained failure', reason_code='retry'),
                 dict(status='working', attempts=1, worker='in-flight'),
                 dict(status='queued', raw_location='raw/original.json'),
                 dict(status='selected', attempts=1),
                 dict(status='rejected', reason='historical decision', reason_code='historical')]
        ids = [self.old] + self.db.register_group([listed(n, _pull_counts=None) for n in range(2, len(cases) + 1)])
        for item, case in zip(ids, cases):
            for key, value in case.items():
                self.db.execute(f'UPDATE data_candidate SET {key}=%s WHERE item_id=%s', (value, item))
        before = {item: self.candidate(item) for item in ids}
        rows = [listed(n, _refill_rejection=dict(reason_code='over_limit', reason='commits 251 > 250'))
                for n in range(1, len(cases) + 1)]
        self.publish(rows)
        for item in ids:
            after = self.candidate(item)
            for key in ('status', 'attempts', 'worker', 'raw_location', 'reason', 'reason_code', 'last_error'):
                self.assertEqual(after[key], before[item][key], (item, key))

    def test_current_counts_can_change_without_promoting_archived_unknowns_to_zero(self):
        archived = dict(source='gharchive', commits=1, comments=0, review_comments=9,
                        reviews=0, reviewThreads=0, closingIssuesReferences=0, body_bytes=0,
                        observed_at='2019-01-01T00:00:00Z')
        self.db.execute('UPDATE data_candidate SET boundary_note=%s WHERE item_id=%s',
                        (json.dumps(dict(pull_counts=archived, unrelated='kept')), self.old))
        current = dict(source='graphql', commits=1, reviews=2, reviewThreads=3, changedFiles=10)
        self.publish([listed(_pull_counts=current)])
        note = self.note(self.old)
        self.assertEqual(note['pull_counts'], current)
        self.assertEqual(note['registration_pull_counts'], archived)
        self.assertEqual(note['unrelated'], 'kept')
        self.assertNotIn('comments', note['pull_counts'])
        self.assertNotIn('body_bytes', note['pull_counts'])
        self.assertNotIn('closingIssuesReferences', note['pull_counts'])
        objects = object.__new__(GitObjects)
        with patch.object(objects, 'select_pr_cache'), patch.object(objects, '_local_commits') as local:
            self.assertEqual(objects.prescreen_pr_batch(self.db.items([self.old])), {})
            local.assert_not_called()
        # A later real zero is valid; an absent field never becomes a zero.
        following = dict(source='graphql', commits=1, comments=0, reviews=4)
        self.publish([listed(_pull_counts=following)], cursor='next', next_cursor='later')
        note = self.note(self.old)
        self.assertEqual(note['pull_counts'], following)
        self.assertEqual(note['registration_pull_counts'], archived)

    def test_consistent_rename_updates_canonical_project_and_url_together(self):
        self.publish([listed(project='new/fixture')])
        record = self.db.items([self.old])[0]
        self.assertEqual(record['project'], 'new/fixture')
        self.assertEqual(record['url'], 'https://github.com/new/fixture/pull/1')
        self.assertEqual(self.note(self.old)['canonical_project'], 'new/fixture')
        self.assertEqual(record['source_id'], self.source)

    def test_single_number_conflict_keeps_original_boundary_and_other_number_advances(self):
        original = dict(repository_id='R_fixture', head_sha='b' * 40, pull_counts=dict(source='gharchive', commits=2))
        self.db.execute('UPDATE data_candidate SET boundary_note=%s WHERE item_id=%s',
                        (json.dumps(original), self.old))
        ids = self.publish([listed(), listed(2)])
        self.assertEqual(self.note(self.old), original)
        self.assertEqual(self.candidate(self.old)['status'], 'needs_review')
        self.assertEqual(self.candidate(ids[1])['status'], 'queued')
        self.assertEqual(self.note(ids[1])['inventory_merged_before'], CUTOFF)
        self.assertEqual(self.progress()['cursor'], 'next')
        records = [json.loads(line) for line in (self.db.work / 'logs/events.jsonl').read_text().splitlines()]
        conflict, = [r for r in records if r['check_name'] == 'refill_evidence']
        self.assertEqual(conflict['item_id'], self.old)
        self.assertEqual(json.loads(conflict['reason'])['head_sha'], dict(saved='b' * 40, incoming='a' * 40))

    def test_conflicted_retry_is_not_claimable_and_retains_failure_history(self):
        self.db.execute("UPDATE data_candidate SET attempts=2,reason='retry previous timeout',"
                        "reason_code='retry',last_error='timeout',boundary_note=%s WHERE item_id=%s",
                        (json.dumps(dict(head_sha='b' * 40)), self.old))
        self.publish([listed()])
        record = self.candidate(self.old)
        self.assertEqual((record['status'], record['attempts'], record['reason_code'], record['last_error'], record['reason']),
                         ('needs_review', 2, 'retry', 'timeout', 'retry previous timeout'))
        self.assertEqual(self.note(self.old), dict(head_sha='b' * 40))

    def test_conflicted_original_or_terminal_boundary_and_status_remain_unchanged(self):
        for status, raw in [('working', 'raw/fetched.json'), ('selected', None), ('failed', None)]:
            with self.subTest(status=status):
                original = dict(repository_id='R_old', head_sha='b' * 40)
                self.db.execute('UPDATE data_candidate SET status=%s,raw_location=%s,boundary_note=%s WHERE item_id=%s',
                                (status, raw, json.dumps(original), self.old))
                cursor = self.progress()['cursor']
                self.publish([listed()], cursor=cursor, next_cursor=cursor + '-next')
                self.assertEqual(self.note(self.old), original)
                self.assertEqual(self.candidate(self.old)['status'], status)

    def test_old_url_inconsistent_with_canonical_project_is_single_number_conflict(self):
        self.db.execute('UPDATE data_candidate SET url=%s WHERE item_id=%s',
                        ('https://github.com/unrelated/repo/pull/1', self.old))
        ids = self.publish([listed(), listed(2)])
        self.assertEqual(self.candidate(self.old)['status'], 'needs_review')
        self.assertEqual(self.candidate(self.old)['url'], 'https://github.com/unrelated/repo/pull/1')
        self.assertEqual(self.candidate(ids[1])['status'], 'queued')

    def test_old_cutoff_conflict_is_not_overwritten(self):
        old = dict(inventory_merged_before='2025-01-01T00:00:00Z')
        self.db.execute('UPDATE data_candidate SET boundary_note=%s WHERE item_id=%s', (json.dumps(old), self.old))
        self.publish([listed()])
        self.assertEqual(self.note(self.old), old)
        self.assertEqual(self.candidate(self.old)['status'], 'needs_review')

    def test_base_and_merge_time_conflicts_are_not_replaced_by_current_evidence(self):
        for field, old_value, new_value in [('base_sha', 'b' * 40, 'c' * 40),
                                          ('merged_at', '2019-01-01T00:00:00Z', '2020-01-01T00:00:00Z')]:
            with self.subTest(field=field):
                original = {field: old_value}
                self.db.execute("UPDATE data_candidate SET status='queued',boundary_note=%s WHERE item_id=%s",
                                (json.dumps(original), self.old))
                cursor = self.progress()['cursor']
                self.publish([listed(**{'_' + field: new_value})], cursor=cursor, next_cursor=cursor + '-next')
                self.assertEqual(self.note(self.old), original)
                self.assertEqual(self.candidate(self.old)['status'], 'needs_review')

    def test_after_cutoff_evidence_is_not_applied_but_page_can_advance(self):
        before = self.candidate(self.old)
        self.assertEqual(self.publish([listed(_merged_at='2026-01-02T00:00:00Z')]), [])
        self.assertEqual(self.candidate(self.old)['boundary_note'], before['boundary_note'])
        self.assertEqual(self.candidate(self.old)['status'], 'queued')
        self.assertEqual(self.progress()['cursor'], 'next')

    def test_failed_publish_rolls_back_old_evidence_and_can_replay_same_page(self):
        before = self.candidate(self.old)
        original = self.db._meta_set
        def fail_progress(source, key, value):
            if key == 'pr_inventory' and value.get('cursor') == 'next':
                raise RuntimeError('publication interrupted')
            return original(source, key, value)
        with patch.object(self.db, '_meta_set', side_effect=fail_progress):
            with self.assertRaisesRegex(RuntimeError, 'publication interrupted'):
                self.publish([listed(), listed(2)])
        self.assertEqual(self.candidate(self.old)['boundary_note'], before['boundary_note'])
        self.assertEqual(self.progress()['cursor'], 'seed')
        registered = self.db.query('SELECT item_id FROM data_candidate WHERE native_key=%s', (b'pull/2',))[0]['item_id']
        ids = self.publish([listed(), listed(2)])
        self.assertEqual(ids, [self.old, registered])
        page = self.candidate(self.old)['schedule_page']
        note = self.note(self.old)
        with self.assertRaises(TaskOwnershipError):
            self.publish([listed(), listed(2)])
        self.publish([listed(), listed(2)], cursor='next', next_cursor='later')
        self.assertEqual(self.note(self.old), note)
        self.assertEqual(self.candidate(self.old)['schedule_page'], page)

    def test_page_identity_or_url_error_never_advances_cursor(self):
        for row in [listed(_repository_id='R_different'), listed(url='https://github.com/other/repo/pull/1')]:
            with self.subTest(row=row), self.assertRaises(ValueError):
                self.publish([row])
            self.assertEqual(self.progress()['cursor'], 'seed')
            self.assertEqual(self.note(self.old), dict(repository_id='R_fixture'))


if __name__ == '__main__':
    unittest.main()
