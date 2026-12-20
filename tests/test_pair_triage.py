import copy
import json
import io
import unittest
from contextlib import ExitStack
from hashlib import sha256
from unittest.mock import MagicMock, patch

from datacollect import pair_review as review
from datacollect.pair_triage import source_context, context_snippets, valid_snippets, observe, review_route
from datacollect.screening import Candidate


def origin(project, path='src/main.c'):
    return dict(channel='GitHub', project=project, kind='code', native_key=path,
                url=f'https://raw.githubusercontent.com/{project}/abcdef/{path}',
                rights_url=f'https://github.com/{project}/blob/abcdef/LICENSE', primary_language='C')


def candidate(project, text='int answer = 123;\n'):
    return Candidate(project, text, dict(primary_language='C', pair_source=source_context([origin(project)])))


def metric():
    return dict(complete=True, logic_containment=.01, logic_jaccard=.005, literal20=0,
                rename_longest=0, rename_overlap24=.001)


def task():
    return dict(task_id=14, text_id_a=1, text_id_b=2, sha_a=b'a'*32, sha_b=b'b'*32,
                hit_summary=dict(logic=0, skel=1, frag=0), status='running_cpu', worker='cpu', attempt_no=1,
                evidence_key=None, evidence_sha256=None, result_review_id=None, last_error=None)


def proof():
    return dict(mode='bounded_anchor_fallback', strong=False, rename=False, shared=[], counts={},
                identifier_correspondences=[], mapping_conflicts=[], key_differences=[], identifier_occurrences=[])


class TriageTests(unittest.TestCase):
    def setUp(self):
        self.left, self.right = candidate('alpha/a'), candidate('beta/b', 'int different = 456;\n')
        self.proof = dict(proof(), snippets=context_snippets(self.left, self.right))

    def observe(self, metrics=None, **kw):
        return observe(task(), self.left, self.right, self.proof, metrics or metric(), large=True, **kw)

    def test_review_route_marks_candidates_after_full_comparison_only(self):
        low = self.observe(audit_rate=0)
        self.assertEqual(review_route(low), 'low_overlap')
        self.assertEqual(review_route(dict(low, auto_source_eligible=False)), 'human_source')
        self.assertEqual(review_route(self.observe(audit_rate=1)), 'human_audit')
        self.assertEqual(review_route(self.observe(dict(metric(), logic_containment=.8))), 'llm_candidate')
        self.assertEqual(review_route(self.observe(dict(metric(), literal20=1))), 'llm_candidate')
        self.assertEqual(review_route(self.observe(dict(metric(), complete=False, literal20=1))), 'human_incomplete')

    def test_thresholds_strict_and_uncertainty_preserved(self):
        self.assertTrue(self.observe()['eligible'])
        for key, value in [('logic_containment', .05), ('literal20', 1), ('rename_longest', 64),
                           ('rename_overlap24', .01), ('complete', False), ('logic_containment', float('nan'))]:
            self.assertFalse(self.observe(dict(metric(), **{key:value}))['eligible'], key)
        for key, value in [('strong', True), ('shared', [dict(relation='shared_context_only')])]:
            with self.subTest(key=key):
                current = copy.deepcopy(self.proof)
                self.proof[key] = value
                self.assertFalse(self.observe()['eligible'])
                self.proof = current

    def test_source_missing_same_repo_and_aliases(self):
        self.right.source['pair_source'] = source_context([])
        self.assertFalse(self.observe()['eligible'])
        self.right = candidate('alpha/a')
        self.assertFalse(self.observe()['eligible'])
        self.right = candidate('beta/b', 'int different = 456;\n')
        self.right.source['pair_source'] = source_context([origin('beta/b'), origin('alpha/a')])
        observed = self.observe()
        self.assertTrue(observed['eligible'])  # frozen first-source observation
        self.assertFalse(observed['auto_source_eligible'])
        self.right.source['pair_source'] = source_context([origin('beta/b', 'vendor/src/lib.c')])
        self.assertTrue(self.observe()['eligible'])
        self.assertFalse(self.observe()['auto_source_eligible'])

    def test_pinned_archive_provenance_and_mixed_transport_alias(self):
        row = origin('alpha/a')
        base = 'https://codeload.github.com/alpha/a/tar.gz/' + 'a'*40
        row.update(url=base+'#src/main.c', rights_url=base+'#LICENSE', expected_bytes=1024)
        context = source_context([row])
        self.assertTrue(context['trusted'])
        self.assertEqual(context['primary'],'github/alpha/a')
        self.assertTrue(source_context([row,origin('alpha/a')])['trusted'])
        bad = dict(row)
        del bad['expected_bytes']
        self.assertFalse(source_context([bad])['trusted'])

    def test_incomplete_metrics_keep_positive_strong_risk(self):
        incomplete = dict(metric(), complete=False, rename_longest=2580)
        result = self.observe(incomplete)
        self.assertFalse(result['eligible'])
        self.assertTrue(result['strong_risk'])
        small = self.observe(dict(metric(),literal20=1))
        self.assertFalse(small['strong_risk'])
        self.assertTrue(small['general_risk'])

    def test_bundled_component_paths_only_tighten_automatic_gate(self):
        for path in ('lib/librdkafka-2.15.0/src/rdkafka.c','lib/zstd-1.5.7/lib/compress.c',
                     'CMake/Utilities/cmzlib/deflate.c','Utilities/cmlibarchive/archive.c',
                     'node_modules/component/implementation.js'):
            with self.subTest(path=path):
                self.right.source['pair_source'] = source_context([origin('beta/b',path)])
                result = self.observe()
                self.assertTrue(result['eligible'])
                self.assertFalse(result['auto_source_eligible'])

    def test_audit_reproducible_proportional_with_recorded_stratum(self):
        self.assertEqual(self.observe(audit_rate=.5), self.observe(audit_rate=.5))
        self.assertTrue(self.observe(audit_rate=1)['audit_selected'])
        self.assertFalse(self.observe(audit_rate=0)['audit_selected'])
        self.assertIn('large|cross_repo|single_skeleton', self.observe()['stratum'])
        for value in [-.1, 1.1, float('nan')]:
            with self.assertRaises(ValueError):
                self.observe(audit_rate=value)

    def test_snippets_are_real_lines_not_empty_scores(self):
        self.assertTrue(valid_snippets(self.proof['snippets'], self.left, self.right))
        for field, value in [('start',0), ('end',999), ('text','  '), ('text','not in original')]:
            current = copy.deepcopy(self.proof['snippets'])
            current[0]['left'][field] = value
            self.assertFalse(valid_snippets(current, self.left, self.right))
        self.assertFalse(valid_snippets([]))
        self.assertFalse(context_snippets(Candidate('a', '\n '), self.right))


class CpuIntegrationTests(unittest.TestCase):
    def run_cpu(self, *, large=True, refresh=False, audit_rate=0, allow=False, auto_source=True, superseded=False, snippet_case="valid", previous=None):
        self.store = MagicMock()
        self.store.execute.return_value = 17
        self.store.objects.put.side_effect = lambda key, raw: key
        self.task = task()
        if previous:
            self.task.update(evidence_key=previous[0],evidence_sha256=previous[1])
        self.store.query.return_value = [] if superseded else [self.task]
        text = 'int local = 1;\n' * (4100 if large else 20)
        left, right = candidate('alpha/a', text), candidate('beta/b', text.replace('local','different'))
        if not auto_source:
            right.source['pair_source']['trusted'] = False
        self.metrics = dict(metric(), snippets=[dict(context_snippets(left,right)[0], kind='difference')])
        if snippet_case == 'missing':
            self.metrics['snippets'] = []
        elif snippet_case == 'invalid':
            self.metrics['snippets'][0]['left']['text'] = 'fabricated nonexistent code'
        elif snippet_case == 'context_only':
            self.metrics['snippets'][0]['kind'] = 'context'
        with ExitStack() as stack:
            for name in ('require_current','check_hashes','finish'):
                setattr(self, name, stack.enter_context(patch.object(review, name)))
            stack.enter_context(patch.object(review,'reader', return_value=None))
            stack.enter_context(patch.object(review,'original', side_effect=[left,right]))
            stack.enter_context(patch.object(review,'_verified_aliases',return_value=[dict(item_id=1),dict(item_id=2)]))
            stack.enter_context(patch.object(review,'_aliases',return_value=[dict(item_id=1),dict(item_id=2)]))
            stack.enter_context(patch.object(review,'measure_pair', return_value=self.metrics))
            self.anchors = stack.enter_context(patch.object(review,'anchor_difference', return_value=proof()))
            self.full = stack.enter_context(patch.object(review,'compare_candidate_pair', return_value={}))
            stack.enter_context(patch.object(review,'difference', return_value=proof()))
            return review.verify_cpu(self.store,self.task,32,allow_low_overlap=allow,audit_rate=audit_rate,refresh=refresh)

    def test_default_observation_retains_queue_and_full_evidence(self):
        result = self.run_cpu()
        self.assertEqual(result['status'],'queued')
        self.assertTrue(result['triage']['eligible'])
        self.finish.assert_not_called()
        self.full.assert_not_called()  # no redundant sampled whole-file comparison
        self.anchors.assert_called_once()
        raw = self.store.objects.put.call_args.args[1]
        saved = json.loads(raw)['differences']
        self.assertTrue(valid_snippets(saved['snippets']))
        self.assertTrue(saved['full_metrics']['complete'])
        self.assertIn('pair_triage',str(self.store.execute.call_args_list))

    def test_missing_metric_snippets_cannot_clear_using_only_context(self):
        for case in ('missing','invalid','context_only'):
            with self.subTest(case=case):
                result = self.run_cpu(allow=True,snippet_case=case)
                self.assertEqual(result['status'],'queued')
                self.assertFalse(result['triage']['eligible'])
                self.finish.assert_not_called()
                saved = json.loads(self.store.objects.put.call_args.args[1])['differences']
                self.assertFalse(saved['full_metrics']['complete'])
                self.assertTrue(valid_snippets(saved['snippets']))
                self.assertEqual({s['kind'] for s in saved['snippets']},{'context'})

    def test_same_refresh_evidence_reused_without_adding_observations(self):
        self.run_cpu(refresh=True)
        key, raw = self.store.objects.put.call_args.args
        result = self.run_cpu(refresh=True,previous=(key,sha256(raw).digest()))
        self.assertTrue(result['evidence_reused'])
        self.store.execute.assert_not_called()
        self.store.objects.put.assert_not_called()
        self.check_hashes.assert_called_once()

    def test_opt_in_large_and_ordinary_require_non_audit_and_trusted(self):
        self.assertEqual(self.run_cpu(allow=True)['decision'],'low_overlap')
        self.assertEqual(self.run_cpu(allow=True,audit_rate=1)['status'],'queued')
        self.assertEqual(self.run_cpu(allow=True,large=False)['decision'],'low_overlap')
        self.assertEqual(self.run_cpu(allow=True,auto_source=False)['status'],'queued')
        self.assertEqual(self.run_cpu(allow=True,refresh=True)['status'],'queued')

    def test_refresh_snapshot_does_not_change_scheduling_or_decide(self):
        result = self.run_cpu(allow=True,refresh=True)
        self.assertEqual(result['status'],'queued')
        self.finish.assert_not_called()
        updates = [c for c in self.store.execute.call_args_list if c.args[0].startswith('UPDATE')]
        self.assertEqual(len(updates),1)
        self.assertEqual(updates[0].args[0], 'UPDATE data_pair_review_task SET evidence_key=%s,evidence_sha256=%s WHERE task_id=%s')
        self.assertEqual(updates[0].args[1][-1],14)

    def test_changed_refresh_snapshot_cannot_publish(self):
        with self.assertRaises(review.TaskOwnershipError):
            self.run_cpu(refresh=True,superseded=True)
        self.store.objects.put.assert_not_called()
        self.store.execute.assert_not_called()

    def test_legacy_evidence_readable_but_cannot_call_model(self):
        t = task()
        record = dict(ids=[1,2],sha256=[t['sha_a'].hex(),t['sha_b'].hex()],differences=proof())
        raw = json.dumps(record).encode()
        digest = sha256(raw).digest()
        t.update(evidence_sha256=digest,evidence_key=review.pair_key(1,2,digest))
        store = MagicMock()
        store.objects.read.return_value = raw
        self.assertEqual(review.evidence(store,t),record)
        with self.assertRaisesRegex(ValueError,'refresh'):
            review.evidence(store,t,require_snippets=True)

    def test_refresh_refuses_done_running_and_existing_decisions(self):
        for status, decision in [('done',None),('running',None),('queued',31)]:
            store = MagicMock()
            store.query.return_value = [dict(task(),status=status,result_review_id=decision)]
            with self.assertRaises(ValueError):
                review.refresh_one(store,14,'worker')
            store.execute.assert_not_called()

    def test_refresh_body_failure_never_changes_model_task(self):
        store = MagicMock()
        original = dict(task(),status='queued',attempt_no=7,next_run_at='2030-01-01',last_error='old timeout')
        store.query.return_value = [original]
        with patch.object(review,'check_hashes'), patch.object(review,'verify_cpu',side_effect=review.InvalidBody('missing')):
            result = review.refresh_one(store,14,'worker')
        self.assertEqual(result,dict(task_id=14,status='queued',error='InvalidBody',reason='missing'))
        store.execute.assert_not_called()
        self.assertEqual(original['attempt_no'],7)
        self.assertEqual(original['last_error'],'old timeout')
    def test_cli_records_single_failure_and_continues_next_id(self):
        from scripts import verify_pairs
        output = io.StringIO()
        with patch.object(verify_pairs,'Store'), patch.object(verify_pairs,'refresh_one',side_effect=[
                OSError('one object unavailable'),dict(task_id=2,status='queued')]) as refresh, \
                patch('sys.argv',['verify_pairs.py','--refresh-task-id','1','--refresh-task-id','2']), \
                patch('sys.stdout',output):
            verify_pairs.main()
        rows = [json.loads(line) for line in output.getvalue().splitlines()]
        self.assertEqual([r['task_id'] for r in rows],[1,2])
        self.assertEqual(rows[0]['reason'],'one object unavailable')
        self.assertEqual(rows[1]['status'],'queued')
        self.assertEqual(refresh.call_count,2)


if __name__ == '__main__':
    unittest.main()
