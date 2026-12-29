"""Original-ID deferral recovery must pass through signatures, pairs and finalization."""
from hashlib import sha256
import json
import os
import threading
import unittest
from unittest.mock import Mock, patch

from datacollect import errors
from datacollect import assembly, dedup, machine_review, pipeline, selection
from datacollect.objects import proof_key
from datacollect.github_native import candidate
from tests import test_pre_screen


PASS = dict(passed=True, disposition='pass', reasons=[], license_family='MIT',
            license_scope='root', metrics={}, license_reference=None, license_attachments=[])
DEFER = dict(PASS, passed=False, disposition='review', reasons=['additional_license_review'])


@unittest.skipUnless(os.getenv('DATACOLLECT_MYSQL_TESTS') == '1' and
                     os.getenv('DATACOLLECT_DB_NAME') == 'datacollect_engine_test', 'Isolated MySQL only')
class MachineRecheckTests(unittest.TestCase):
    setUp = test_pre_screen.PreScreenTests.setUp
    _collect = test_pre_screen.PreScreenTests._collect

    def sig(self, row):
        return self.db.query('SELECT sig_blob FROM data_text WHERE text_id=%s', (row['text_id'],))[0]['sig_blob']

    def recheck(self, item, *, apply=True):
        with patch('datacollect.pr_checks.assess', return_value=dict(PASS)):
            return machine_review.review_one(self.db, item, counter=self.counter, apply=apply, recheck=True)

    def test_same_body_recheck_preserves_original_and_enters_merge(self):
        item, old, _ = self._collect('org/deferred', 1, DEFER)
        source = old['source_id']
        # Fill the completed-result window; one deferred result alone does not
        # establish a backlog signal for automatic scheduling demotion.
        for number in range(2, 21):
            prior = self.db.register(candidate('org/deferred', number=number))
            self.db.execute("UPDATE data_candidate SET status='quality_rejected',attempts=1,processing_note=%s "
                            'WHERE item_id=%s',
                            (json.dumps({'screened_out': {'token_count': 100}}), prior))
        self.db.set_repo_volume(source, 500)
        self.db.refresh_repo_priority([source])
        self.assertEqual(self.db.query('SELECT pr_priority FROM data_source_registry WHERE source_id=%s',
                                       (source,))[0]['pr_priority'], 0)
        self.assertEqual(old['content_status'], 'held')
        self.assertIsNone(self.sig(old))
        self.counter.count = Mock(return_value=32500)
        with patch('datacollect.pipeline.collect', side_effect=AssertionError('No network')):
            result = self.recheck(item)
        row = self.db.items([item])[0]
        self.assertEqual(result['status'], 'queued_for_dedup')
        self.assertEqual(self.db.query('SELECT pr_priority FROM data_source_registry WHERE source_id=%s',
                                       (source,))[0]['pr_priority'], 0)
        self.assertEqual((row['item_id'], row['text_id']), (item, old['text_id']))
        self.assertEqual((row['raw_location'], row['rights_location']),
                         (old['raw_location'], old['rights_location']))
        self.assertEqual((row['status'], row['content_status'], row['dedup_state']),
                         ('passed', 'pending_dedup', 'pending'))
        self.assertIsNotNone(self.sig(row))
        self.counter.count.assert_called_once()
        self.assertEqual(selection.finalize_text(self.db, row['text_id'])['status'], 'ineligible')
        dedup.merge_pending(self.db, workers=1)
        self.db.execute('UPDATE data_source_registry SET pr_priority=1 WHERE source_id=%s', (source,))
        self.assertEqual(machine_review.review_one(self.db, item, apply=True, finalize_only=True)['status'], 'selected')
        self.assertEqual(self.db.query('SELECT pr_priority FROM data_source_registry WHERE source_id=%s',
                                       (source,))[0]['pr_priority'], 0)
        log = (self.db.work / 'logs/events.jsonl').read_text()
        self.assertIn('additional_license_review', log)
        self.assertIn('needs_review', log)

    def test_changed_body_reuses_text_id_with_new_signature_and_keeps_old_object(self):
        item, old, _ = self._collect('org/changed', 2, DEFER)
        old_body = self.db.objects.read(old['text_location'])
        build = assembly.build

        def changed(row, raw):
            text, note = build(row, raw)
            return text.replace('value_', 'other_'), note

        with patch('datacollect.assembly.build', side_effect=changed):
            self.assertEqual(self.recheck(item)['status'], 'queued_for_dedup')
        row = self.db.items([item])[0]
        self.assertEqual(row['text_id'], old['text_id'])
        self.assertNotEqual(row['text_sha256'], old['text_sha256'])
        self.assertIsNotNone(self.sig(row))
        self.assertEqual(row['dedup_state'], 'pending')
        self.assertEqual(self.db.objects.read(old['text_location']), old_body)
        dedup.merge_pending(self.db, workers=1)
        self.assertEqual(selection.finalize_text(self.db, row['text_id'])['status'], 'selected')

    def test_preview_rebuilds_and_counts_without_writing(self):
        item, old, _ = self._collect('org/preview', 3, DEFER)
        with patch.object(self.db.objects, 'put', side_effect=AssertionError('Preview write')):
            self.assertEqual(self.recheck(item, apply=False)['status'], 'would_recheck_pass')
        row = self.db.items([item])[0]
        self.assertEqual((row['status'], row['attempts'], row['text_id']),
                         (old['status'], old['attempts'], old['text_id']))

    def test_failed_recheck_keeps_deferral_and_original_basis(self):
        item, old, _ = self._collect('org/failure', 4, DEFER)
        with patch('datacollect.pr_checks.assess', side_effect=TimeoutError('tool unavailable')):
            with self.assertRaises(TimeoutError):
                machine_review.review_one(self.db, item, counter=self.counter, apply=True, recheck=True)
        row = self.db.items([item])[0]
        self.assertEqual((row['status'], row['processing_note'], row['raw_location']),
                         ('needs_review', old['processing_note'], old['raw_location']))
        self.assertEqual(row['last_error'], 'TimeoutError')
        self.assertEqual(self.recheck(item)['status'], 'queued_for_dedup')

    def test_proof_requires_true_and_exact_source_body_and_licence(self):
        item, row, _ = self._collect('org/proof', 5, PASS)
        proof = selection.verify_proof(self.db, row)
        bad = [dict(proof, passed=False), dict(proof, passed=1), dict(proof, passed='true'), dict(proof, item_id=True),
               dict(proof, item_id=item + 1), dict(proof, text_sha256='0' * 64),
               dict(proof, raw_sha256='0' * 64), dict(proof, rights_sha256='0' * 64),
               dict(proof, token_count=32000), dict(proof, rights_url='https://other.invalid/LICENSE'), []]
        for value in bad:
            raw = json.dumps(value).encode()
            digest = sha256(raw).digest()
            key = proof_key(digest)
            self.db.objects.put(key, raw)
            with self.subTest(value=value), self.assertRaises(selection.QualityHoldError):
                selection.verify_proof(self.db, dict(row, proof_location=key, proof_sha256=digest))
        for lost_digest in (False, True):
            with self.subTest(lost_digest=lost_digest), self.assertRaisesRegex(selection.QualityHoldError, 'Missing required'):
                selection.verify_proof(self.db, dict(row, proof_location=None,
                                                    proof_sha256=None if lost_digest else row['proof_sha256']))
        manual = dict(row, status='selected', proof_location=None, proof_sha256=None,
                      processing_note='{}', reason_code=None, reason='Explicit independent quality review')
        self.assertIsNone(selection.verify_proof(self.db, manual))

    def test_recheck_exact_duplicate_preserves_selected_winner_and_counts_no_selection(self):
        winner, win, _ = self._collect('org/winner', 6, PASS)
        dedup.merge_pending(self.db, workers=1)
        self.assertEqual(selection.finalize_text(self.db, win['text_id'])['status'], 'selected')
        item, old, _ = self._collect('org/duplicate', 7, DEFER, body=self.body + '# different\n')
        build = assembly.build
        def matching(row, raw):
            _, note = build(row, raw)
            return self.db.objects.read(win['text_location']).decode(), note
        with patch('datacollect.assembly.build', side_effect=matching):
            self.assertEqual(self.recheck(item)['status'], 'duplicate')
        row = self.db.items([item])[0]
        self.assertEqual((row['status'], row['text_id']), ('duplicate', win['text_id']))
        now = self.db.items([winner])[0]
        self.assertEqual((now['status'], now['proof_sha256']), ('selected', win['proof_sha256']))
        self.assertEqual(machine_review.review_one(self.db, item, apply=True, finalize_only=True)['status'], 'duplicate')
        self.assertEqual(self.recheck(winner)['status'], 'ineligible')

    def test_recheck_that_still_defers_has_no_signature(self):
        item, old, _ = self._collect('org/still-held', 8, DEFER)
        with patch('datacollect.pr_checks.assess', return_value=dict(DEFER)):
            result = machine_review.review_one(self.db, item, counter=self.counter, apply=True, recheck=True)
        row = self.db.items([item])[0]
        self.assertEqual((result['status'], row['content_status'], self.sig(row)), ('needs_review', 'held', None))
        self.assertEqual(row['text_id'], old['text_id'])

    def test_changed_body_of_merged_or_shared_deferral_is_preserved(self):
        for shared in (False, True):
            with self.subTest(shared=shared):
                number = 10 + int(shared)
                item, old, _ = self._collect(f'org/guard-{number}', number, DEFER,
                                           body=self.body + f'# guard {number}\n')
                if shared:
                    other, duplicate, _ = self._collect(f'org/shared-{number}', number + 20, DEFER,
                                                        body=self.body + f'# other {number}\n')
                    self.db.execute('UPDATE data_candidate SET text_id=%s WHERE item_id=%s', (old['text_id'], other))
                else:
                    self.db.execute("UPDATE data_text SET dedup_state='checked' WHERE text_id=%s", (old['text_id'],))
                build = assembly.build
                def changed(row, raw):
                    text, note = build(row, raw)
                    return text.replace('value_', 'other_'), note
                with patch('datacollect.assembly.build', side_effect=changed), self.assertRaisesRegex(
                        ValueError, 'already merged, shared or paired'):
                    self.recheck(item)
                row = self.db.items([item])[0]
                self.assertEqual((row['status'], row['text_sha256'], row['processing_note']),
                                 ('needs_review', old['text_sha256'], old['processing_note']))

    def test_rejected_recheck_preview_does_not_write(self):
        item, old, _ = self._collect('org/rejected-preview', 30, DEFER)
        with patch('datacollect.assembly.build', side_effect=errors.AssemblyRejected('Missing native context')), \
                patch.object(self.db, 'finish', side_effect=AssertionError('Preview changed queue')):
            self.assertEqual(self.recheck(item, apply=False)['status'], 'rejected')
        row = self.db.items([item])[0]
        self.assertEqual((row['status'], row['attempts']), (old['status'], old['attempts']))

    def test_old_proof_head_does_not_starve_later_valid_finalization(self):
        stale, old, _ = self._collect('org/stale-head', 40, PASS)
        valid, good, _ = self._collect('org/valid-tail', None, PASS, body=''.join(
            f'other_func_{i}(alpha_{i}, beta_{i}, gamma_{i})\n' for i in range(110)))
        proof = selection.verify_proof(self.db, old)
        for key in ('raw_sha256', 'rights_url', 'token_count'):
            proof.pop(key)
        payload = json.dumps(proof).encode()
        digest = sha256(payload).digest()
        key = proof_key(digest)
        self.db.objects.put(key, payload)
        self.db.execute('UPDATE data_text SET proof_location=%s,proof_sha256=%s WHERE text_id=%s',
                        (key, digest, old['text_id']))
        dedup.merge_pending(self.db, workers=1)
        def page(after):
            return machine_review.run_batch(self.db, machine_review.History([]), self.counter,
                                             threading.Event(), apply=True, limit=1, finalize_only=True,
                                             after_text_id=after)
        first = page(0)
        self.assertEqual(first['counts'], {'blocked': 1})
        self.assertEqual(first['items'][0]['reasons'], ['machine_proof_binding_mismatch'])
        self.assertEqual(first['items'][0]['error'], 'QualityHoldError')
        self.assertEqual(first['next_text_id'], old['text_id'])
        second = page(first['next_text_id'])
        self.assertEqual(second['counts'], {'selected': 1})
        self.assertEqual(second['items'][0]['item_id'], valid)
        tail = page(second['next_text_id'])
        self.assertEqual((tail['items'], tail['next_text_id'], tail['scan_complete']), ([], 0, True))
        self.assertEqual(page(0)['items'][0]['item_id'], stale)
        retained = self.db.items([stale])[0]
        self.assertEqual((retained['status'], retained['proof_location']), ('passed', key))
        self.assertEqual(self.db.objects.read(key), payload)


if __name__ == '__main__':
    unittest.main()
