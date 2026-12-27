"""Repository admission and origin election share one isolated MySQL transaction."""
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
import json
import os
from tempfile import TemporaryDirectory
import threading
import time
import unittest
from unittest.mock import Mock, patch

from datacollect import github_native as gh, machine_review, selection
from datacollect.store import Store
from scripts import single_machine


@unittest.skipUnless(os.getenv('DATACOLLECT_MYSQL_TESTS') == '1' and
                     os.getenv('DATACOLLECT_DB_NAME') == 'datacollect_engine_test',
                     'isolated MySQL required')
class OriginAtomicTests(unittest.TestCase):
    def setUp(self):
        admin = Store()
        self.addCleanup(admin.close)
        name = f'datacollect_origin_atomic_{time.time_ns()}'
        admin.execute(f'CREATE DATABASE `{name}` CHARACTER SET utf8mb4')
        self.addCleanup(admin.execute, f'DROP DATABASE `{name}`')
        admin.work.mkdir(parents=True, exist_ok=True)
        temporary = TemporaryDirectory(dir=admin.work)
        self.addCleanup(temporary.cleanup)
        env = patch.dict(os.environ, DATACOLLECT_DB_NAME=name,
                         DATACOLLECT_WORK_ROOT=temporary.name,
                         DATACOLLECT_GROUPED='1', DATACOLLECT_COLLECT_KIND='both',
                         DATACOLLECT_MERGED_BEFORE='2026-01-01T00:00:00Z')
        env.start()
        self.addCleanup(env.stop)
        self.db = Store()
        self.addCleanup(self.db.close)
        self.db.init()
        for target, value in [('checked_source', Mock(text='fixture')),
                              ('sample', {}), ('validate_sample', None)]:
            context = patch.object(selection, target, return_value=value)
            context.start()
            self.addCleanup(context.stop)

    def register(self, project, stars):
        repo, pr = self.db.register_group([gh.candidate(project, sha='a' * 40),
                                           gh.candidate(project, number=1)])
        source = self.db.items([repo])[0]['source_id']
        self.db.set_repo_facts(source, stars=stars)
        # Write retained identity directly so both pending rows start in the
        # pre-election state whose admission previously exposed PR work.
        self.db._meta_set(source, 'source_identity', dict(commit_sha='a' * 40,
                          tree_sha='b' * 40, root_commit_sha='c' * 40))
        cutoff = '2026-01-01T00:00:00Z'
        self.db._meta_set(source, 'pr_inventory', {'merged_before': cutoff})
        self.db.execute('UPDATE data_candidate SET boundary_note=%s WHERE item_id=%s',
                        (json.dumps({'inventory_merged_before': cutoff}), pr))
        text = self.db.execute("INSERT INTO data_text(text_sha256,winner_item_id,source_id,kind,"
            "primary_language,domain,text_bytes,line_breaks,token_count,text_location,proof_location,"
            "dedup_state,content_status) VALUES(%s,%s,%s,'repo','Python','Software',100,1,32000,"
            "'objects/fixture','proof/fixture','checked','pending_dedup')",
            (sha256(project.encode()).digest(), repo, source))
        self.db.execute("UPDATE data_candidate SET status='passed',text_id=%s WHERE item_id=%s", (text, repo))
        self.db._refresh_source(source, refresh_priority=False)
        return repo, pr, source, text

    def state(self, db, source, text):
        return db.query('SELECT s.pr_queue_at,s.repo_meta,t.content_status,c.status '
                        'FROM data_source_registry s JOIN data_text t ON t.source_id=s.source_id '
                        'JOIN data_candidate c ON c.item_id=t.winner_item_id '
                        'WHERE s.source_id=%s AND t.text_id=%s', (source, text))[0]

    def test_election_failure_rolls_back_machine_admission_and_queue(self):
        repo, _, source, text = self.register('org/rollback', 100)
        with patch.object(self.db, 'elect_source_origin', side_effect=RuntimeError('fixture election')):
            with self.assertRaisesRegex(RuntimeError, 'fixture election'):
                selection.finalize_text(self.db, text)
        state = self.state(self.db, source, text)
        self.assertEqual((state['content_status'], state['status'], state['pr_queue_at']),
                         ('pending_dedup', 'passed', None))

    def test_election_failure_rolls_back_explicit_admission(self):
        repo, _, source, text = self.register('org/manual', 100)
        with patch.object(self.db, 'elect_source_origin', side_effect=RuntimeError('fixture election')):
            with self.assertRaisesRegex(RuntimeError, 'fixture election'):
                selection.record_quality(self.db, repo, 'passed', 'fixture', 'retained evidence')
        self.assertEqual(self.state(self.db, source, text)['status'], 'passed')

    def test_second_connection_cannot_observe_admission_before_election(self):
        _, _, source, text = self.register('org/atomic', 100)
        entered, release = threading.Event(), threading.Event()
        observer = Store()
        self.addCleanup(observer.close)

        def finalize():
            db = Store()
            election = db.elect_source_origin
            def paused(source_id):
                entered.set()
                if not release.wait(5):
                    raise TimeoutError('fixture election release')
                return election(source_id)
            try:
                with patch.object(db, 'elect_source_origin', side_effect=paused):
                    return selection.finalize_text(db, text)
            finally:
                db.close()

        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(finalize)
            try:
                self.assertTrue(entered.wait(5))
                state = self.state(observer, source, text)
                self.assertEqual((state['content_status'], state['status'], state['pr_queue_at']),
                                 ('pending_dedup', 'passed', None))
            finally:
                release.set()
            self.assertEqual(future.result(timeout=5)['status'], 'selected')
        self.assertIsNotNone(self.state(observer, source, text)['pr_queue_at'])

    def test_concurrent_origin_admissions_keep_only_winner_pr_queue(self):
        first = self.register('org/first', 100)
        second = self.register('org/second', 200)
        barrier = threading.Barrier(2)
        def finalize(text):
            db = Store()
            try:
                barrier.wait(5)
                return selection.finalize_text(db, text)
            finally:
                db.close()
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(finalize, (first[3], second[3])))
        self.assertEqual([result['status'] for result in results], ['selected', 'selected'])
        first_state = self.state(self.db, first[2], first[3])
        second_state = self.state(self.db, second[2], second[3])
        self.assertIsNone(first_state['pr_queue_at'])
        self.assertEqual(json.loads(first_state['repo_meta'])['source_identity']['superseded_by'], second[2])
        self.assertIsNotNone(second_state['pr_queue_at'])

    def test_sealed_group_still_blocks_new_machine_admission(self):
        _, _, source, text = self.register('org/sealed', 100)
        self.db._meta_set(source, 'pr_inventory', {'sealed': 17})
        with patch.object(self.db, 'elect_source_origin', wraps=self.db.elect_source_origin) as election:
            self.assertEqual(selection.finalize_text(self.db, text),
                             dict(text_id=text, status='blocked', reasons=['repository_group_sealed']))
            election.assert_not_called()
        self.assertEqual(self.state(self.db, source, text)['status'], 'passed')

    def test_assigned_representative_remains_pinned_on_new_admission(self):
        first = self.register('org/assigned', 100)
        second = self.register('org/newcomer', 1000)
        self.assertEqual(selection.finalize_text(self.db, first[3])['status'], 'selected')
        batch = self.db.execute("INSERT INTO output_delivery_batch(name,directory,scope,status) "
                                "VALUES('fixture','fixture','all','internal_verified')")
        self.db.execute('UPDATE data_text SET batch_id=%s WHERE text_id=%s', (batch, first[3]))
        self.db._meta_set(first[2], 'pr_inventory', {'sealed': batch})
        self.assertEqual(selection.finalize_text(self.db, second[3])['status'], 'selected')
        state = self.state(self.db, second[2], second[3])
        self.assertIsNone(state['pr_queue_at'])
        self.assertEqual(json.loads(state['repo_meta'])['source_identity']['superseded_by'], first[2])
        self.assertEqual(self.db.query('SELECT batch_id FROM data_text WHERE text_id=%s',
                                      (first[3],))[0]['batch_id'], batch)

    def test_explicit_rejection_keeps_assigned_batch_correction(self):
        repo, _, source, text = self.register('org/rejected', 100)
        self.assertEqual(selection.finalize_text(self.db, text)['status'], 'selected')
        batch = self.db.execute("INSERT INTO output_delivery_batch(name,directory,scope,status) "
                                "VALUES('fixture','fixture','all','internal_verified')")
        self.db.execute('UPDATE data_text SET batch_id=%s WHERE text_id=%s', (batch, text))
        self.db._meta_set(source, 'pr_inventory', {'sealed': batch})
        self.db._meta_set(source, 'source_identity', {'excluded': True})
        result = selection.record_quality(self.db, repo, 'rejected', 'fixture', 'retained evidence')
        self.assertTrue(result['requires_delivery_correction'])
        self.assertEqual(self.state(self.db, source, text)['content_status'], 'rejected')
        self.assertEqual(self.db.query('SELECT batch_id FROM data_text WHERE text_id=%s',
                                      (text,))[0]['batch_id'], batch)
        self.assertEqual(self.db.query('SELECT status FROM output_delivery_batch WHERE batch_id=%s',
                                      (batch,))[0]['status'], 'correction_required')

    def test_latest_explicit_exclusion_blocks_machine_and_manual_admission_for_both_lines(self):
        for kind in ('repo', 'pr'):
            for manual in (False, True):
                with self.subTest(kind=kind, manual=manual):
                    repo, pr, source, text = self.register(f'org/exclude-{kind}-{manual}', 100)
                    item = repo if kind == 'repo' else pr
                    if kind == 'pr':
                        self.db.execute("UPDATE data_candidate SET status='queued',text_id=NULL WHERE item_id=%s", (repo,))
                        self.db.execute("UPDATE data_text SET kind='pr',winner_item_id=%s WHERE text_id=%s", (pr, text))
                        self.db.execute("UPDATE data_candidate SET status='passed',text_id=%s WHERE item_id=%s", (text, pr))
                    # Source evidence was valid before CPU validation. Exclusion
                    # arrives afterwards and must be seen under the source lock.
                    def checked(*args, **kwargs):
                        self.db._meta_set(source, 'source_identity', {'excluded': True})
                        return Mock(text='fixture')
                    with patch.object(selection, 'checked_source', side_effect=checked):
                        if manual:
                            with self.assertRaises(selection.QualityHoldError) as error:
                                selection.record_quality(self.db, item, 'passed', 'fixture', 'retained evidence')
                            self.assertEqual(error.exception.reason_code, 'source_excluded')
                        else:
                            self.assertEqual(selection.finalize_text(self.db, text),
                                dict(text_id=text, status='blocked', reasons=['source_excluded']))
                    self.assertEqual(self.state(self.db, source, text)['content_status'], 'pending_dedup')
                    self.assertEqual(self.db.items([item])[0]['status'], 'passed')

    def test_excluded_first_text_does_not_starve_next_machine_review_page(self):
        first = self.register('org/excluded-first', 100)
        second = self.register('org/independent-next', 200)
        self.db._meta_set(first[2], 'source_identity', {'excluded': True})
        # A superseded Repo may still be internally admitted. Only explicit
        # exclusion removes its text from the automatic review page.
        self.db._meta_set(second[2], 'source_identity', {'superseded_by': first[2]})
        for finalize_only in (True, False):
            state = 'pending_dedup' if finalize_only else 'pending_review'
            self.db.execute('UPDATE data_text SET content_status=%s', (state,))
            self.assertEqual(machine_review.candidates(self.db, 1, finalize_only=finalize_only), [second[0]])
        self.db.execute("UPDATE data_text SET content_status='pending_dedup'")
        self.assertEqual(selection.finalize_text(self.db, second[3])['status'], 'selected')

    def test_scoped_runner_review_query_rechecks_exclusion_after_scope_loaded(self):
        first = self.register('org/scope-excluded', 100)
        second = self.register('org/scope-next', 200)
        already_excluded = self.register('org/scope-already-excluded', 300)
        self.db._meta_set(already_excluded[2], 'source_identity', {'excluded': True})
        args = single_machine.build_parser().parse_args([
            '--once', '--project', 'org/scope-excluded', '--project', 'org/scope-next',
            '--project', 'org/scope-already-excluded', '--review-limit', '1'])
        def collect(*args, **kwargs):
            self.assertNotIn(already_excluded[2], self.db._collection_source_ids)
            self.db._meta_set(first[2], 'source_identity', {'excluded': True})
            return []
        with patch.object(single_machine, 'Store', return_value=self.db), \
             patch.object(self.db, 'close'), \
             patch.object(single_machine, '_run_discovery', return_value={'rc': 0}), \
             patch.object(single_machine.pipeline, 'run', side_effect=collect), \
             patch.object(single_machine.dedup, 'merge_pending', return_value={}), \
             patch.object(single_machine, '_drain_pairs', return_value={}), \
             patch.object(single_machine.machine_review, 'run_batch', return_value={'counts': {}}) as review, \
             patch.object(single_machine, '_export_and_verify', return_value={'skipped': True}), \
             patch.object(single_machine, '_db_summary', return_value={}):
            result = single_machine.run_round(args, self.db.work, Mock(), threading.Event())
        self.assertEqual(result['errors'], [])
        self.assertEqual(review.call_args.kwargs['items'], [second[0]])
