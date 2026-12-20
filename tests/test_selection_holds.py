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
from datacollect.pipeline import process, write_once
from datacollect.selection import (QualityHoldError, eligible, record_quality, record_semantic_review,
                                   resolve_hold, review_state)
from datacollect.store import Store, WORK


class ConstantCounter:
    def count(self, text):
        return 32768


@unittest.skipUnless(os.environ.get('DATACOLLECT_MYSQL_TESTS') == '1'
                     and os.environ.get('DATACOLLECT_DB_NAME') == 'datacollect_engine_test',
                     'Requires explicit synthetic MySQL database')
class SelectionHoldTests(unittest.TestCase):
    def setUp(self):
        self.folder = Path(tempfile.mkdtemp(prefix='selection-holds-', dir=WORK/'engine-test'))
        env = patch.dict(os.environ, {'DATACOLLECT_WORK_ROOT': str(self.folder)})
        env.start(); self.addCleanup(env.stop)
        self.store = Store(); self.store.init(); self.addCleanup(self.store.close)
        network = patch('datacollect.pipeline.build_opener', side_effect=AssertionError('No network'))
        network.start(); self.addCleanup(network.stop)
        self.counter = ConstantCounter()

    def fixture(self, key='body.py', raw=b'def function(x):\n    return x + 1\n'):
        raw = f'# Synthetic {self.folder.name}\n'.encode() + raw
        item = self.store.register(dict(channel='GitHub', project=f'fixtures/{self.folder.name}', kind='code',
            native_key=key, url=f'https://raw.githubusercontent.com/fixtures/{self.folder.name}/main/{key}',
            rights_url=f'https://github.com/fixtures/{self.folder.name}/blob/main/LICENSE', domain='Test', primary_language='Python',
            type='fixture', expected_bytes=len(raw)))
        process(self.store, self.store.claim([item], 'hold-regression'), self.counter,
                lambda db,row: (raw,b'Fixture licence',{}))
        self.store.execute("UPDATE data_text JOIN data_candidate USING(text_id) SET dedup_state='checked' WHERE item_id=%s",(item,))
        return item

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
        self.quality(first, 'rejected')
        selected = self.store.query("SELECT item_id FROM data_selection WHERE item_id IN (%s,%s)", (first,second))
        self.assertEqual(selected, [])
        self.quality(second, 'rejected')
        self.assertEqual(self.store.items([second])[0]['status'], 'quality_rejected')

    def test_nonblocking_pending_recommendations_do_not_prevent_independent_review(self):
        item = self.fixture()
        for result in ('pending_human', 'candidate_pending_human', 'conditional_review', 'preview_readback'):
            self.hold(item, result)
        self.quality(item)
        eligible(self.store, self.store.items([item])[0])

    def test_process_semantic_hold_resolve_then_pass_and_new_hold_blocks_again(self):
        item = self.fixture(raw=b'def f():\n    return "developer@example.org"\n')
        with self.assertRaises(QualityHoldError): self.quality(item)
        _, blocks, _ = review_state(self.store, item)
        semantic = next(r for r in blocks if r['check_name']=='semantic_change')
        resolve_hold(self.store, item, semantic['review_id'], 'semantic-reviewer', 'Reviewed string meaning and permitted replacement')
        self.quality(item)
        eligible(self.store, self.store.items([item])[0])
        self.hold(item, 'hold', 'semantic_change')
        with self.assertRaises(QualityHoldError): self.quality(item)

    def test_large_semantic_hold_preserves_every_anonymization_event(self):
        item = self.fixture(raw=b'email = "person@example.org"\n' * 1300)
        _, blocks, _ = review_state(self.store, item)
        semantic, = [r for r in blocks if r['check_name'] == 'semantic_change']
        self.assertGreater(len(semantic['reason'].encode('utf-8')), 65535)
        evidence = json.loads(semantic['reason'])['processing_note']
        self.assertEqual(len(evidence['anonymization_events']), 1300)
        note = json.loads(self.store.items([item])[0]['processing_note'])
        self.assertEqual(evidence['anonymization_events'], note['anonymization_events'])
        with self.assertRaises(QualityHoldError):
            self.quality(item)
        resolve_hold(self.store, item, semantic['review_id'], 'fixture-reviewer', 'Verified all fixture events')
        self.quality(item)
        eligible(self.store, self.store.items([item])[0])

    def test_historical_semantic_risk_has_an_operable_evidence_resolution_path(self):
        item = self.fixture()
        # Simulate a legacy observation without a hold while keeping original/final consistent.
        real_clean = __import__('datacollect.text', fromlist=['clean']).clean
        def legacy(raw, language=None):
            body, note = real_clean(raw, language=language)
            note.update(semantic_change_review_required=True, anonymization_events=[{'line': 2, 'context': 'string'}])
            return body, note
        with patch('datacollect.selection.clean', legacy):
            with self.assertRaises(QualityHoldError): self.quality(item)
            observation = record_semantic_review(self.store, item, 'reviewer', 'Historical semantic evidence')
            resolve_hold(self.store, item, observation['review_id'], 'reviewer', 'Meaning checked')
            self.quality(item)
            eligible(self.store, self.store.items([item])[0])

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
