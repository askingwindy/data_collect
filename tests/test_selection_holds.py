"""Per-object hold resolution regressions in the explicit synthetic MySQL database."""
import contextlib
import io
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from datacollect import __main__ as cli
from tests.release_fixtures import register_material
from datacollect.selection import (QualityHoldError, eligible, record_quality, record_semantic_review,
                                   parse_review_state, resolve_hold, review_state)
from datacollect.store import Store, runtime_work


class ReviewScopeTests(unittest.TestCase):
    def test_machine_exclusion_needs_source_resolution_and_fresh_quality(self):
        rejected = dict(item_id=1, review_id=2, text_id=9, check_name='machine_screen',
                        result='rejected', reason='recorded forbidden license')
        deferred = dict(rejected, review_id=3, result='needs_review')
        self.assertEqual(parse_review_state([rejected, deferred], 1, 10)[1], [rejected])
        resolution = dict(rejected, review_id=4, check_name='hold_resolution', result='resolved',
                          reason=json.dumps(dict(blocking_review_id=2, item_id=1, reviewer='reviewer',
                                                 basis='original authorization independently verified')))
        history, blockers, cutoff = parse_review_state([rejected, deferred, resolution], 1, 10)
        self.assertEqual((blockers, cutoff), ([], 4))
        self.assertEqual(history, [rejected, deferred, resolution])

    def test_only_definite_machine_observations_on_other_bodies_are_out_of_scope(self):
        note = dict(semantic_change_review_required=True, anonymization_events=[dict(context='string')])
        machine = dict(item_id=1, review_id=1, text_id=9, check_name='semantic_change',
                       result='hold', reason=json.dumps(dict(processing_note=note)))
        rows = [machine, dict(machine, review_id=2, text_id=10), dict(machine, review_id=3, text_id=None),
                dict(machine, review_id=4, reason=json.dumps(dict(processing_note=note, reviewer='person'))),
                dict(machine, review_id=5, check_name='rights'), dict(machine, review_id=6, reason='invalid'),
                dict(machine, review_id=7, reason='{"processing_note": {}}'),
                dict(machine, review_id=8, reason=json.dumps(dict(processing_note=dict(note, anonymization_events=[None]))))]
        history, pending, cutoff = parse_review_state(rows, 1, 10)
        self.assertEqual(history, rows)
        self.assertEqual(pending, rows[1:])
        self.assertEqual(cutoff, 0)
        self.assertEqual(parse_review_state(rows, 1, None)[1], rows)


class ConstantCounter:
    def count(self, text):
        return 32768


@unittest.skipUnless(os.environ.get('DATACOLLECT_MYSQL_TESTS') == '1'
                     and os.environ.get('DATACOLLECT_DB_NAME') == 'datacollect_engine_test',
                     'Requires explicit synthetic MySQL database')
class SelectionHoldTests(unittest.TestCase):
    def setUp(self):
        self.folder = Path(tempfile.mkdtemp(prefix='selection-holds-', dir=runtime_work()))
        env = patch.dict(os.environ, {'DATACOLLECT_WORK_ROOT': str(self.folder)})
        env.start(); self.addCleanup(env.stop)
        self.store = Store(); self.store.init(); self.addCleanup(self.store.close)
        network = patch('datacollect.pipeline.fetch', side_effect=AssertionError('No network'))
        network.start(); self.addCleanup(network.stop)
        self.counter = ConstantCounter()

    def fixture(self, key='body.py', raw=b'def function(x):\n    return x + 1\n'):
        raw = f'# Synthetic {self.folder.name}\n'.encode() + raw
        return register_material(self.store, self.counter, f'fixtures/{self.folder.name}-{key}', raw.decode())

    def quality(self, item, decision='passed'):
        return record_quality(self.store, item, decision, 'synthetic-reviewer', 'Independent fixture basis', self.counter)

    def hold(self, item, result='hold', check='manual_review'):
        return self.store.execute('INSERT INTO data_review(item_id,check_name,result,reason) VALUES(%s,%s,%s,%s)',
                                  (item, check, result, 'Specific unresolved fixture evidence'))

    def test_each_blocker_requires_its_own_bound_resolution_then_new_quality(self):
        item, other = self.fixture(), self.fixture('other.py', b'def other(x):\n    return x + 2\n')
        blocks = [self.hold(item, result) for result in ('hold', 'rights_hold', 'technical_hold',
                   'privacy_conflict', 'technical_exclusion_suggested', 'deferred', 'near_dup_hold')]
        for hold in blocks:
            with self.assertRaises(QualityHoldError): self.quality(item)
            with self.assertRaises(ValueError): resolve_hold(self.store, other, hold, 'reviewer', 'wrong object')
            resolve_hold(self.store, item, hold, 'reviewer', 'resolved with actual source evidence')
        self.quality(item)
        self.assertEqual(self.store.items([item])[0]['status'], 'selected')
        self.assertEqual(review_state(self.store, item)[1], [])
        with self.assertRaises(ValueError): resolve_hold(self.store, item, blocks[0], 'reviewer', 'already closed')

    def test_later_hold_blocks_old_pass_and_resolution_does_not_reactivate_it(self):
        item = self.fixture(); self.quality(item)
        hold = self.hold(item)
        with self.assertRaises(QualityHoldError): eligible(self.store, self.store.items([item])[0])
        resolve_hold(self.store, item, hold, 'reviewer', 'clear finding')
        with self.assertRaises(QualityHoldError): eligible(self.store, self.store.items([item])[0])
        self.quality(item)
        eligible(self.store, self.store.items([item])[0])

    def test_held_peer_is_not_reselected_and_rejection_can_still_be_recorded(self):
        first, second = self.fixture(), self.fixture('same.py')
        self.quality(first); self.quality(second)
        self.hold(second, 'technical_exclusion_suggested', 'net_technical_rights')
        with self.assertRaises(QualityHoldError):
            eligible(self.store, self.store.items([second])[0])
        self.quality(first, 'rejected')
        selected = self.store.query("SELECT item_id FROM data_selection WHERE item_id IN (%s,%s)", (first,second))
        self.assertEqual(selected, [dict(item_id=second)])
        self.quality(second, 'rejected')
        self.assertEqual(self.store.items([second])[0]['status'], 'quality_rejected')

    def test_nonblocking_pending_recommendations_do_not_prevent_independent_review(self):
        item = self.fixture()
        for result in ('pending_human', 'candidate_pending_human', 'conditional_review', 'preview_readback'):
            self.hold(item, result)
        self.quality(item)
        eligible(self.store, self.store.items([item])[0])

    def test_string_hint_does_not_hold_or_duplicate_evidence(self):
        item = self.fixture(raw=''.join(f'email_{i} = "person@example.org"\n' for i in range(1300)).encode())
        reviews, blocks, _ = review_state(self.store, item)
        self.assertFalse(blocks)
        self.assertFalse(any(r['check_name'] == 'semantic_change' for r in reviews))
        note = json.loads(self.store.items([item])[0]['processing_note'])
        self.assertTrue(note['semantic_change_review_required'])
        self.assertEqual(len(note['anonymization_events']), 1300)
        self.quality(item)
        eligible(self.store, self.store.items([item])[0])
        self.hold(item, 'hold', 'semantic_change')
        with self.assertRaises(QualityHoldError): self.quality(item)

    def test_explicit_reviewer_finding_cannot_be_absorbed_by_machine_hold(self):
        item = self.fixture(raw=b'email = "person@example.org"\n')
        note = json.loads(self.store.items([item])[0]['processing_note'])
        auto = self.store.event(item, 'semantic_change', 'hold', json.dumps(dict(processing_note=note)))
        manual = record_semantic_review(self.store, item, 'reviewer', 'Confirm retained meaning')
        self.assertNotEqual(auto, manual['review_id'])
        self.assertEqual(len(review_state(self.store, item)[1]), 2)

    def test_semantic_risk_has_an_operable_evidence_resolution_path(self):
        item = self.fixture(raw=b'email = "person@example.org"\n')
        observation = record_semantic_review(self.store, item, 'reviewer', 'Semantic evidence')
        self.assertEqual(record_semantic_review(self.store, item, 'reviewer', 'See same evidence'), observation)
        with self.assertRaises(QualityHoldError): self.quality(item)
        resolve_hold(self.store, item, observation['review_id'], 'reviewer', 'Meaning checked')
        self.quality(item)
        eligible(self.store, self.store.items([item])[0])

    def test_machine_observation_scope_agrees_for_selection_and_delivery(self):
        from datacollect.delivery import export_delivery, verify_delivery
        item, other = self.fixture(), self.fixture('previous.py', b'previous = True')
        previous = self.store.items([other])[0]['text_id']
        note = dict(semantic_change_review_required=True, anonymization_events=[dict(context='string')])
        def observe(**extra):
            return self.store.execute(
                "INSERT INTO data_review(item_id,text_id,check_name,result,reason) "
                "VALUES(%s,%s,'semantic_change','hold',%s)",
                (item, previous, json.dumps(dict(processing_note=note, **extra))))
        old = observe()
        reviews, pending, _ = review_state(self.store, item)
        self.assertIn(old, [r['review_id'] for r in reviews])
        self.assertEqual(pending, [])
        with self.assertRaises(ValueError):
            resolve_hold(self.store, item, old, 'reviewer', 'Outside this body')
        self.quality(item)
        self.assertEqual(export_delivery(self.store, self.folder.name, [item], None, 1, self.counter,
                                         enforce_language_share=False)['rows'], 1)
        manual = observe(reviewer='reviewer', basis='Privacy concern about original')
        with self.assertRaises(QualityHoldError):
            verify_delivery(self.store, self.folder.name, self.counter)
        resolve_hold(self.store, item, manual, 'reviewer', 'Rechecked')
        with self.assertRaises(QualityHoldError):
            verify_delivery(self.store, self.folder.name, self.counter)
        self.quality(item)
        self.assertEqual(verify_delivery(self.store, self.folder.name, self.counter)['rows'], 1)

    def test_cli_resolves_exact_hold_without_changing_source_record(self):
        item = self.fixture(); hold = self.hold(item)
        with patch('sys.argv', ['datacollect','resolve-hold','--item',str(item),'--review-id',str(hold),
                                '--reviewer','fixture-reviewer','--reason','Fixture evidence checked']):
            with contextlib.redirect_stdout(io.StringIO()) as output:
                cli.main()
        self.assertEqual(json.loads(output.getvalue())['resolved_review_id'], hold)
        self.assertEqual(self.store.query('SELECT result FROM data_review WHERE review_id=%s',(hold,))[0]['result'], 'hold')


if __name__ == '__main__':
    unittest.main()
