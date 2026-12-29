"""Repository group delivery checks, independent from collected historical material."""
from collections import Counter
import os
import json
import tempfile
import unittest
from unittest.mock import Mock, patch, call

from datacollect import delivery, repo_groups
from datacollect.verify_package import verify_directory
from tests.test_verify_package import _make_repo_record, _make_pr_record, _write_customer_package


class RepoGroupDeliveryTests(unittest.TestCase):
    def store(self):
        rows = [dict(item_id=i, source_id=(i + 1)//2, primary_language='Python' if i < 3 else 'Go')
                for i in range(1, 5)]
        store = Mock()
        store.items.side_effect = lambda ids: [r for r in rows if r['item_id'] in ids]
        store.repo_group_state.side_effect = lambda sid, **kw: dict(
            ready=True, item_ids=[sid*2-1, sid*2], reason='complete')
        return store, rows

    def test_default_quality_retry_recover_cli_enables_groups(self):
        from datacollect import __main__ as cli
        commands = [('quality', ['--item', '1', '--decision', 'passed', '--reviewer', 'fixture', '--reason', 'review']),
                    ('retry', ['--item', '1', '--reason', 'retry']),
                    ('recover', ['--item', '1', '--reason', 'stopped', '--worker', 'fixture', '--attempt', '1'])]
        for command, args in commands:
            with self.subTest(command=command), patch.dict(os.environ, {}, clear=True):
                def database():
                    self.assertEqual(os.environ['DATACOLLECT_GROUPED'], '1')
                    raise RuntimeError('database fixture')
                with patch('sys.argv', ['datacollect', command] + args), patch.object(cli, 'Store', side_effect=database):
                    with self.assertRaisesRegex(RuntimeError, 'database fixture'):
                        cli.main()
                self.assertEqual(dict(os.environ), {})

    def test_cutoffs_cannot_mix_and_saved_batch_ignores_current_configuration(self):
        store, _ = self.store()
        def state(sid, **kwargs):
            return dict(ready=True, item_ids=[sid*2-1, sid*2], merged_before=f'2026-12-{sid+20}T00:00:00Z')
        store.repo_group_state.side_effect = state
        with self.assertRaisesRegex(ValueError, 'one merged cutoff'):
            repo_groups.require_complete(store, [1, 2, 3, 4])
        with patch.dict(os.environ, DATACOLLECT_MERGED_BEFORE='2026-01-01T00:00:00Z'):
            self.assertEqual(len(repo_groups.require_complete(store, [1, 2], batch_id=7)), 2)

    def test_many_group_locks_follow_one_ascending_source_order(self):
        store = Mock()
        ids = list(range(2003, 0, -1))
        store.items.return_value = [dict(source_id=i, item_id=i) for i in ids]
        store.repo_group_state.side_effect = lambda sid, **kw: dict(ready=True, item_ids=[sid])
        repo_groups.require_complete(store, ids, lock=True)
        chunks = [call.args[1][0] for call in store.query.call_args_list]
        self.assertEqual(list(map(len, chunks)), [1000, 1000, 3])
        self.assertEqual([sid for chunk in chunks for sid in chunk], sorted(ids))

    def test_auto_mix_partitions_cutoffs_and_skips_bad_pool(self):
        store = Mock()
        rows = [dict(item_id=2*sid+i, source_id=sid, primary_language=lang, merged_before=cutoff)
                for sid, lang, cutoff in [(1, 'Python', '2026-12-20T00:00:00Z'), (2, 'Go', '2026-12-20T00:00:00Z'),
                                          (3, 'Python', '2026-12-21T00:00:00Z'), (4, 'Go', '2026-12-21T00:00:00Z')]
                for i in (0, 1)]
        store.repo_group_state.side_effect = lambda sid: dict(ready=sid > 2, reason='fixture_bad',
            item_ids=[2*sid, 2*sid+1], merged_before=rows[(sid-1)*2]['merged_before'])
        with patch.dict(os.environ, {}, clear=True):
            self.assertEqual(repo_groups.select_ids(store, rows, 8, set()), [6, 7, 8, 9])
        store.repo_group_state.reset_mock()
        with patch.dict(os.environ, DATACOLLECT_MERGED_BEFORE='2026-12-21T00:00:00Z'):
            self.assertEqual(repo_groups.select_ids(store, rows, 8, set()), [6, 7, 8, 9])
            self.assertEqual({call.args[0] for call in store.repo_group_state.call_args_list}, {3, 4})

    def test_explicit_ids_cannot_split_group(self):
        store, _ = self.store()
        with self.assertRaisesRegex(ValueError, 'entire repository group'):
            repo_groups.require_complete(store, [1, 3, 4])
        self.assertEqual(len(repo_groups.require_complete(store, [1, 2, 3, 4], lock=True)), 4)
        self.assertTrue(store.repo_group_state.call_args.kwargs['lock'])

    def test_automix_does_not_cut_or_recover_half_of_excluded_group(self):
        store, rows = self.store()
        self.assertEqual(repo_groups.select_ids(store, rows, 4, set()), [1, 2, 3, 4])
        with self.assertRaisesRegex(ValueError, 'No complete balanced'):
            repo_groups.select_ids(store, rows, 3, set())
        with self.assertRaisesRegex(ValueError, 'No complete balanced'):
            repo_groups.select_ids(store, rows, 4, {1})

    def test_later_language_group_can_replace_a_full_same_language_prefix(self):
        store = Mock()
        rows = [dict(item_id=2*sid+i, source_id=sid, primary_language=lang)
                for sid, lang in [(1, 'Python'), (2, 'Python'), (3, 'Go')]
                for i in (0, 1)]
        store.repo_group_state.side_effect = lambda sid: dict(ready=True, item_ids=[2*sid, 2*sid+1])
        ids = repo_groups.select_ids(store, rows, 4, set())
        self.assertEqual(ids, [2, 3, 6, 7])
        self.assertEqual(store.repo_group_state.call_count, 2)
        store.items.assert_not_called()

    def test_bad_group_is_recorded_and_replaced_by_another_complete_group(self):
        store = Mock()
        rows = [dict(item_id=2*sid+i, source_id=sid, primary_language=lang)
                for sid, lang in [(1, 'Python'), (2, 'Go'), (3, 'Go')]
                for i in (0, 1)]
        store.repo_group_state.side_effect = lambda sid: dict(
            ready=sid != 2, item_ids=[2*sid, 2*sid+1], reason='unresolved_candidates' if sid == 2 else 'complete')
        self.assertEqual(repo_groups.select_ids(store, rows, 4, set()), [2, 3, 6, 7])
        self.assertEqual(store.event.call_count, 1)
        self.assertIn('unresolved_candidates', store.event.call_args.args[-1])
        self.assertEqual(repo_groups.select_ids(store, rows, 4, {4}), [2, 3, 6, 7])

    def test_balance_can_require_multiple_small_groups(self):
        groups = [(1, list(range(1, 19)), Counter(Python=18))]
        groups += [(i, [i*100, i*100+1], Counter(Go=2)) for i in range(2, 5)]
        chosen = repo_groups._balanced_groups(groups, 24)
        counts = sum((group[2] for group in chosen), Counter())
        self.assertTrue(delivery.language_share_report(counts)['passed'])
        self.assertLessEqual(sum(len(group[1]) for group in chosen), 24)

    def test_balanced_seed_can_be_extended_by_two_temporarily_unbalanced_groups(self):
        groups = [(1, [1, 2], Counter(Python=1, Go=1)),
                  (2, list(range(3, 13)), Counter(Python=10)),
                  (3, list(range(13, 23)), Counter(Go=10))]
        chosen = repo_groups._balanced_groups(groups, 22)
        self.assertEqual(sum(len(g[1]) for g in chosen), 22)

    def test_state_cap_fallback_preserves_whole_groups_and_dual_denominators(self):
        groups = [(1, list(range(18)), Counter(Python=18)),
                  (2, list(range(100, 102)), Counter(Go=2)),
                  (3, list(range(200, 202)), Counter(Go=2)),
                  (4, list(range(300, 302)), Counter(Go=2))]
        with patch.object(repo_groups, '_MAX_BALANCE_STATES', 1), \
                patch.object(repo_groups, '_greedy_addition', wraps=repo_groups._greedy_addition) as fallback:
            chosen = repo_groups._balanced_groups(groups, 24)
        self.assertTrue(fallback.called)
        self.assertEqual(sum(len(g[1]) for g in chosen), 24)
        self.assertTrue(delivery.language_share_report(sum((g[2] for g in chosen), Counter()))['passed'])
        self.assertTrue(all(g in groups for g in chosen))

    def test_greedy_documents_contribute_to_whole_batch_denominator(self):
        groups = [(1, list(range(20)), Counter(Markdown=20)),
                  (2, [21, 22], Counter(Python=2)),
                  (3, [23, 24], Counter(Go=2))]
        with patch.object(repo_groups, '_MAX_BALANCE_STATES', 1):
            chosen = repo_groups._balanced_groups(groups, 24)
        counts = sum((g[2] for g in chosen), Counter())
        self.assertTrue(delivery.language_share_report(counts)['passed'])
        self.assertEqual(counts, Counter(Markdown=20, Python=2, Go=2))
        addition = repo_groups._greedy_addition(groups[:2], Counter(), 24)
        if addition:
            counts = sum((groups[i][2] for i in addition), Counter())
            self.assertTrue(delivery.language_share_report(counts)['passed'])
            self.assertEqual(counts, Counter(Markdown=20, Python=2))

    def test_seal_records_batch_and_removes_both_queue_hints(self):
        store, rows = self.store()
        repo_groups.seal(store, rows, 17)
        self.assertEqual([call.args[1] for call in store.execute.call_args_list], [(17, 1), (17, 2)])
        sql = store.execute.call_args.args[0]
        self.assertIn("'$.pr_inventory.sealed'", sql)
        self.assertIn('pr_queue_at=NULL,pr_refill_at=NULL', sql)

    def test_large_incomplete_inventory_does_not_trigger_per_source_queries(self):
        store = Mock()
        store.query.return_value = []
        with self.assertRaisesRegex(ValueError, 'No complete balanced'):
            repo_groups.select_ids(store, None, 200, set())
        self.assertEqual(store.query.call_count, 1)
        store.repo_group_state.assert_not_called()
        self.assertNotIn('coverage_complete', store.query.call_args.args[0])
        self.assertIn('closed_reason', store.query.call_args.args[0])

    def test_incomplete_source_cannot_reserve(self):
        store, _ = self.store()
        store.repo_group_state.side_effect = None
        store.repo_group_state.return_value = dict(ready=False, item_ids=[1, 2], reason='unresolved_candidates')
        with self.assertRaisesRegex(ValueError, 'unresolved_candidates'):
            repo_groups.require_complete(store, [1, 2])

    def test_reservation_failure_keeps_all_unassigned(self):
        store, rows = self.store()
        with patch.object(delivery.repo_groups, 'require_complete', return_value=rows), \
                patch.object(delivery, 'checked_source', side_effect=ValueError('bad body')):
            with self.assertRaisesRegex(ValueError, 'bad body'):
                delivery._reserve_groups(store, dict(batch_id=7), [1, 2, 3, 4], Mock())
        store.conn.begin.assert_not_called()
        store.executemany.assert_not_called()

    def test_standalone_group_structure_across_volumes_and_prior_batches(self):
        with tempfile.TemporaryDirectory() as root:
            records = [_make_repo_record('org/demo', lang='Python'),
                       _make_pr_record('org/demo', lang='Go')]
            package = _write_customer_package(root, records, with_manifest=False)
            gate, _ = verify_directory(package, grouped=True, recount_sample=0)
            group_gate = [r for r in gate.rows if r[1].startswith('同仓整组结构')]
            self.assertTrue(group_gate[0][2])
            second = _write_customer_package(root, [records[1]], batch_tag='b000002', with_manifest=False)
            gate, _ = verify_directory(second, grouped=True, also_dirs=[package], recount_sample=0)
            self.assertTrue(any(not ok for _, name, ok, _ in gate.rows if name == '同仓禁止跨批追加'))
            self.assertTrue(any(not ok for _, name, ok, _ in gate.rows if name.startswith('同仓整组结构')))

    def test_standard_four_materials_and_distinct_also_batches_pass(self):
        with tempfile.TemporaryDirectory() as root:
            one = _write_customer_package(root, [_make_repo_record('org/first', lang='Python'),
                _make_pr_record('org/first', lang='Go')], batch_tag='b000001', with_manifest=False)
            two = _write_customer_package(root, [_make_repo_record('org/second', lang='Python'),
                _make_pr_record('org/second', lang='Go')], batch_tag='b000002', with_manifest=False)
            gate, _ = verify_directory(two, grouped=True, also_dirs=[one], recount_sample=0)
            self.assertEqual(gate.failed, [])
            from pathlib import Path
            self.assertEqual(len(list(Path(two).iterdir())), 4)

    def test_reference_auxiliary_stripping_keeps_all_required_materials(self):
        from pathlib import Path
        from scripts.reference_delivery import standard_materials
        with tempfile.TemporaryDirectory() as root:
            package = Path(_write_customer_package(root, [_make_repo_record('org/standard', lang='Python'),
                _make_pr_record('org/standard', lang='Go')], with_manifest=True))
            standard_materials(package, [p.name for p in package.iterdir()])
            self.assertEqual(len(list(package.iterdir())), 4)
            gate, _ = verify_directory(str(package), grouped=True, recount_sample=0)
            self.assertEqual(gate.failed, [])

    def test_internal_diagnostic_disables_group_structure(self):
        with tempfile.TemporaryDirectory() as root:
            package = _write_customer_package(root, [_make_repo_record()], with_manifest=False)
            gate, _ = verify_directory(package, grouped=False, recount_sample=0)
            self.assertFalse(any(name.startswith('同仓整组结构') for _, name, _, _ in gate.rows))


@unittest.skipUnless(os.getenv('DATACOLLECT_MYSQL_TESTS') == '1' and
                     os.getenv('DATACOLLECT_DB_NAME') == 'datacollect_engine_test', 'Isolated MySQL only')
class RepoGroupReservationDatabaseTests(unittest.TestCase):
    def setUp(self):
        from tests.test_five_table_flow import FiveTableFlowTests
        FiveTableFlowTests.setUp(self)
        from datacollect.github_native import candidate
        self.ids = []
        cutoff = '2026-12-27T00:00:00Z'
        with patch.dict(os.environ, DATACOLLECT_GROUPED='0'):
            for number, lang in [(None, 'Python'), (1, 'Go')]:
                item = self.db.register(candidate('fixture/group', 'a'*40, number))
                row = self.db.items([item])[0]
                row.update(primary_language=lang, domain='General Library')
                text = f'grouped body {number}'.encode()
                from hashlib import sha256
                digest = sha256(text).digest()
                tid = self.db.bind_text(dict(text_sha256=digest, text_location='text/'+digest.hex(),
                    text_bytes=len(text), line_breaks=0, token_count=32500), row=row, content_status='selected')
                self.db.execute("UPDATE data_text SET dedup_state='checked' WHERE text_id=%s", (tid,))
                self.db.execute("UPDATE data_candidate SET status='selected',text_id=%s,boundary_note=%s,primary_language=%s,domain='General Library' WHERE item_id=%s",
                    (tid, json.dumps(dict(inventory_merged_before=cutoff)) if number else '{}', lang, item))
                self.ids.append(item)
        self.sid = row['source_id']
        self.db.execute('UPDATE data_source_registry SET repo_meta=%s WHERE source_id=%s',
            (json.dumps(dict(pr_inventory=dict(merged_before=cutoff, exhausted=True, coverage_complete=True))), self.sid))

    def batch(self, name):
        import json
        self.db.execute("INSERT INTO output_delivery_batch(name,directory,scope,rows_per_part,requested_ids,status) "
            "VALUES(%s,%s,'real',1,%s,'planning')", (name.encode(), ('delivery/'+name).encode(), json.dumps(self.ids)))
        return delivery.batch_row(self.db, name)

    def test_atomic_whole_group_crosses_volumes_and_cannot_append(self):
        batch = self.batch('complete-group')
        with patch.dict(os.environ, DATACOLLECT_GROUPED='1'), \
                patch.object(delivery, 'checked_source', return_value=Mock(text='x')), \
                patch.object(delivery, 'formal_sample', return_value={}), \
                patch.object(delivery, 'validate_sample'):
            delivery.reserve(self.db, batch, self.ids, Mock())
            assigned = delivery.mappings(self.db, batch['batch_id'])
            self.assertEqual([r['part_no'] for r in assigned], [1, 2])
            self.assertEqual({r['item_id'] for r in assigned}, set(self.ids))
            self.assertTrue(self.db.repo_group_state(self.sid, batch_id=batch['batch_id'])['ready'])
            source = self.db.query('SELECT repo_meta,pr_queue_at,pr_refill_at FROM data_source_registry WHERE source_id=%s', (self.sid,))[0]
            self.assertEqual(json.loads(source['repo_meta'])['pr_inventory']['sealed'], batch['batch_id'])
            self.assertIsNone(source['pr_queue_at'])
            self.assertIsNone(source['pr_refill_at'])
            delivery.reserve(self.db, batch, self.ids, Mock())
            self.assertEqual(len(delivery.mappings(self.db, batch['batch_id'])), 2)
            with self.assertRaisesRegex(ValueError, 'group_already_assigned'):
                delivery.reserve(self.db, self.batch('later-group'), self.ids, Mock())

    def pending_pr(self, number=2):
        from datacollect.github_native import candidate
        from hashlib import sha256
        cutoff = '2026-12-27T00:00:00Z'
        with patch.dict(os.environ, DATACOLLECT_GROUPED='0'):
            item = self.db.register(candidate('fixture/group', 'a'*40, number))
            row = self.db.items([item])[0]
            row.update(primary_language='Go', domain='General Library')
            body = f'pending group PR {number}'.encode()
            tid = self.db.bind_text(dict(text_sha256=sha256(body).digest(), text_location=f'text/pending-{number}',
                text_bytes=len(body), line_breaks=0, token_count=32500), row=row)
            self.db.execute("UPDATE data_text SET dedup_state='checked',proof_location='fixture/proof' WHERE text_id=%s", (tid,))
            self.db.execute("UPDATE data_candidate SET status='passed',text_id=%s,boundary_note=%s WHERE item_id=%s",
                (tid, json.dumps(dict(inventory_merged_before=cutoff)), item))
        return item, tid

    def test_closed_inventory_allows_cpu_completion_until_reservation(self):
        from datacollect import selection
        item, tid = self.pending_pr()
        self.db.execute("UPDATE data_source_registry SET repo_meta=JSON_SET(repo_meta,"
            "'$.pr_inventory.exhausted',false,'$.pr_inventory.closed_reason','low_yield') WHERE source_id=%s", (self.sid,))
        with patch.dict(os.environ, DATACOLLECT_GROUPED='1'), \
                patch.object(selection, 'checked_source', return_value=Mock(text='x')), \
                patch.object(selection, 'sample', return_value={}), patch.object(selection, 'validate_sample'):
            self.assertEqual(selection.finalize_text(self.db, tid)['status'], 'selected')
            self.assertEqual(set(self.db.repo_group_state(self.sid)['item_ids']), set(self.ids + [item]))

    def test_sealed_group_rejects_new_selection_but_allows_assigned_member_reverification(self):
        from datacollect import selection
        item, tid = self.pending_pr()
        # A retained historical pending object is excluded from this cutoff;
        # unlike current-cutoff CPU work, it must not hold the whole group.
        self.db.execute('UPDATE data_candidate SET boundary_note=%s WHERE item_id=%s',
            (json.dumps(dict(inventory_merged_before='2026-12-26T00:00:00Z')), item))
        batch = self.batch('sealed-pending')
        with patch.dict(os.environ, DATACOLLECT_GROUPED='1'), \
                patch.object(delivery, 'checked_source', return_value=Mock(text='x')), \
                patch.object(delivery, 'formal_sample', return_value={}), patch.object(delivery, 'validate_sample'), \
                patch.object(selection, 'checked_source', return_value=Mock(text='x')), \
                patch.object(selection, 'sample', return_value={}), patch.object(selection, 'validate_sample'):
            delivery.reserve(self.db, batch, self.ids, Mock())
            outcome = selection.finalize_text(self.db, tid)
            self.assertEqual(outcome['status'], 'blocked')
            self.assertEqual(outcome['reasons'], ['repository_group_sealed'])
            with self.assertRaisesRegex(selection.QualityHoldError, 'sealed'):
                selection.record_quality(self.db, item, 'passed', 'fixture-reviewer', 'retained evidence')
            pending = self.db.items([item])[0]
            self.assertEqual(pending['status'], 'passed')
            self.assertEqual(pending['content_status'], 'pending_dedup')
            self.assertIsNone(pending['batch_id'])
            # Existing batch members remain eligible for explicit re-verification.
            selection.record_quality(self.db, self.ids[1], 'passed', 'fixture-reviewer', 'same original')
            self.assertTrue(self.db.repo_group_state(self.sid, batch_id=batch['batch_id'])['ready'])
            delivery.reserve(self.db, batch, self.ids, Mock())
            self.assertEqual({r['item_id'] for r in delivery.mappings(self.db, batch['batch_id'])}, set(self.ids))
            # Deferred originals cannot acquire a fresh lease after reservation.
            self.db.execute("UPDATE data_candidate SET status='needs_review' WHERE item_id=%s", (item,))
            with self.assertRaisesRegex(ValueError, 'sealed'):
                self.db.begin_recheck(item, 'fixture-recheck')
            self.assertEqual(self.db.items([item])[0]['status'], 'needs_review')
            self.assertTrue(self.db.repo_group_state(self.sid, batch_id=batch['batch_id'])['ready'])

    def test_sealed_failed_retry_cannot_reopen_or_change_history_even_in_diagnostic_mode(self):
        from datacollect import selection
        item, tid = self.pending_pr()
        self.db.execute("UPDATE data_candidate SET status='failed',reason='original connection failure',"
                        "reason_code='original_failure',last_error='original diagnostic' WHERE item_id=%s", (item,))
        queued_item, _ = self.pending_pr(3)
        self.db.execute("UPDATE data_candidate SET status='queued',boundary_note='{}' WHERE item_id=%s", (queued_item,))
        batch = self.batch('sealed-failed')
        with patch.dict(os.environ, DATACOLLECT_GROUPED='1'), \
                patch.object(delivery, 'checked_source', return_value=Mock(text='x')), \
                patch.object(delivery, 'formal_sample', return_value={}), patch.object(delivery, 'validate_sample'):
            delivery.reserve(self.db, batch, self.ids, Mock())
        before = self.db.items([item])[0]
        with patch.dict(os.environ, DATACOLLECT_GROUPED='0', DATACOLLECT_MODE='dev'):
            with self.assertRaisesRegex(ValueError, 'sealed'):
                self.db.retry(item, 'new retry reason')
            self.assertEqual(self.db.items([item])[0], before)
            with patch.object(selection, 'checked_source', return_value=Mock(text='x')):
                with self.assertRaisesRegex(selection.QualityHoldError, 'sealed'):
                    selection.record_quality(self.db, item, 'passed', 'fixture-reviewer', 'new review')
            self.assertEqual(self.db.items([item])[0], before)
            with self.assertRaisesRegex(ValueError, 'sealed'):
                self.db.begin_recheck(item, 'fixture-recheck')
            # Rechecking a frozen member may refresh scheduling in diagnostic mode;
            # persisted sealing must still keep every queue shut.
            with patch.object(selection, 'checked_source', return_value=Mock(text='x')):
                selection.record_quality(self.db, self.ids[1], 'passed', 'fixture-reviewer', 'same original')
            self.db._refresh_source(self.sid, refresh_priority=False)
            queues = self.db.query('SELECT queue_state,queue_ready_at,pr_queue_at,repo_queue_at,pr_refill_at '
                                   'FROM data_source_registry WHERE source_id=%s', (self.sid,))[0]
            self.assertEqual(queues, dict(queue_state='idle', queue_ready_at=None, pr_queue_at=None, repo_queue_at=None, pr_refill_at=None))
            self.assertEqual(self.db.claim_batch([queued_item], 'diagnostic-worker'), [])
            self.assertEqual(self.db.items([queued_item])[0]['status'], 'queued')
            self.assertTrue(self.db.repo_group_state(self.sid, batch_id=batch['batch_id'])['ready'])
        with patch.dict(os.environ, DATACOLLECT_MERGED_BEFORE='2027-01-01T00:00:00Z'):
            self.assertEqual({r['item_id'] for r in repo_groups.require_complete(self.db, self.ids,
                             batch_id=batch['batch_id'])}, set(self.ids))

    def test_repo_finalize_refreshes_election_and_preserves_already_assigned_origin(self):
        from datacollect import selection
        from datacollect.github_native import candidate
        from hashlib import sha256
        identity = dict(commit_sha='a'*40, tree_sha='b'*40, root_commit_sha='c'*40)
        self.db.set_repo_facts(self.sid, stars=100)
        with patch.dict(os.environ, DATACOLLECT_GROUPED='1'):
            self.db.set_source_identity(self.sid, source_identity=identity)
        # The lower-Star origin already owns a frozen delivery group.
        batch = self.batch('existing-origin')
        self.db.execute('UPDATE data_text SET batch_id=%s WHERE source_id=%s', (batch['batch_id'], self.sid))
        with patch.dict(os.environ, DATACOLLECT_GROUPED='0'):
            item = self.db.register(candidate('fixture/higher-star', 'a'*40, None))
        row = self.db.items([item])[0]
        source = row['source_id']
        row.update(primary_language='Python', domain='General Library')
        body = b'new higher star repo'
        text_id = self.db.bind_text(dict(text_sha256=sha256(body).digest(), text_location='fixture/high',
            text_bytes=len(body), line_breaks=0, token_count=32500), row=row)
        self.db.execute("UPDATE data_text SET dedup_state='checked',proof_location='fixture/proof' WHERE text_id=%s", (text_id,))
        self.db.execute("UPDATE data_candidate SET status='passed',text_id=%s WHERE item_id=%s", (text_id, item))
        self.db.set_repo_facts(source, stars=10000)
        with patch.dict(os.environ, DATACOLLECT_GROUPED='1'):
            self.db.set_source_identity(source, source_identity=identity)
            with patch.object(selection, 'checked_source', return_value=Mock(text='x')), \
                    patch.object(selection, 'sample', return_value={}), patch.object(selection, 'validate_sample'), \
                    patch.object(self.db, '_refresh_source', wraps=self.db._refresh_source) as refresh:
                self.assertEqual(selection.finalize_text(self.db, text_id)['status'], 'selected')
            # Admission refreshes the new source, then election refreshes both
            # peers so an unchanged identity decision cannot leave stale queues.
            self.assertEqual(refresh.call_args_list, [
                call(source, refresh_priority=False),
                call(self.sid, refresh_priority=False),
                call(source, refresh_priority=False)])
            blocked = self.db.query('SELECT pr_queue_at,repo_queue_at,pr_refill_at FROM data_source_registry '
                                    'WHERE source_id=%s', (source,))[0]
            self.assertEqual(blocked, dict(pr_queue_at=None, repo_queue_at=None, pr_refill_at=None))
            meta = json.loads(self.db.query('SELECT repo_meta FROM data_source_registry WHERE source_id=%s', (source,))[0]['repo_meta'])
            self.assertEqual(meta['source_identity']['superseded_by'], self.sid)
            original = json.loads(self.db.query('SELECT repo_meta FROM data_source_registry WHERE source_id=%s', (self.sid,))[0]['repo_meta'])
            self.assertIsNone(original['source_identity']['superseded_by'])
            self.assertEqual(len(delivery.mappings(self.db, batch['batch_id'])), 2)

    def test_concurrent_exporters_only_one_gets_whole_group(self):
        from concurrent.futures import ThreadPoolExecutor
        from contextlib import closing
        from datacollect.store import Store
        first, second = self.batch('race-a'), self.batch('race-b')
        def worker(batch):
            with closing(Store()) as store:
                try:
                    delivery.reserve(store, batch, self.ids, Mock())
                    return True
                except ValueError:
                    return False
        with patch.dict(os.environ, DATACOLLECT_GROUPED='1'), \
                patch.object(delivery, 'checked_source', return_value=Mock(text='x')), \
                patch.object(delivery, 'formal_sample', return_value={}), \
                patch.object(delivery, 'validate_sample'):
            with ThreadPoolExecutor(2) as pool:
                results = list(pool.map(worker, [first, second]))
        self.assertEqual(sorted(results), [False, True])
        sizes = [len(delivery.mappings(self.db, batch['batch_id'])) for batch in (first, second)]
        self.assertEqual(sorted(sizes), [0, 2])
