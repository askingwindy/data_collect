"""Replay original PRs in the isolated MySQL database, without issuing a quality decision."""
from hashlib import sha256
import json
import os
import time
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from datacollect.assembly import build
from datacollect.dedup import bitmap, merge_pending
from datacollect.github_native import candidate
from datacollect.pipeline import process
from datacollect.selection import QualityHoldError, eligible, review_state
from datacollect.signature_index import active
from datacollect.store import Store
from scripts.reclean import reclean
from tests.assembly_fixtures import material


class Counter:
    def count(self, text):
        return 32000 + len(text)


@unittest.skipUnless(os.getenv('DATACOLLECT_MYSQL_TESTS') == '1' and
                     os.getenv('DATACOLLECT_DB_NAME') == 'datacollect_engine_test', 'Isolated MySQL only')
class RecleanTests(unittest.TestCase):
    def setUp(self):
        admin = Store()
        self.addCleanup(admin.close)
        name = f'datacollect_supply_test_{time.time_ns()}'
        admin.execute(f'CREATE DATABASE {name} CHARACTER SET utf8mb4 COLLATE utf8mb4_bin')
        self.addCleanup(admin.execute, f'DROP DATABASE {name}')
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        env = patch.dict(os.environ, DATACOLLECT_WORK_ROOT=tmp.name, DATACOLLECT_DB_NAME=name)
        env.start()
        self.addCleanup(env.stop)
        self.db = Store()
        self.addCleanup(self.db.close)
        self.db.init()
        self.counter = Counter()
        self.project = 'example/fixture'

    def seed(self, number, *, extra=False, discussion=False):
        data = material('pr', project=self.project, number=number,
                        text='print("test@example.org")\n' if extra else 'print(1)\n')
        if discussion:
            data['body'] = 'Thanks to [the contributor](https://github.com/author) for the fix.'
        else:
            data['commits'][0]['message'] = 'Fix the output.\n\nSigned-off-by: Contributor <dev@example.org>'
        item = self.db.register(candidate(self.project, number=number))
        raw = json.dumps(data).encode()
        # Reproduce the old mistake without keeping an older renderer in production.
        def historical(row, raw):
            text, note = build(row, raw)
            if discussion:
                return text.replace('Thanks to ANON_USER_1', 'Thanks to https://github.com/author'), note
            return text.replace('Signed-off-by: ANON_USER_2', 'Signed-off-by: Contributor'), dict(
                note, semantic_change_review_required=True)
        with patch('datacollect.assembly.build', side_effect=historical):
            process(self.db, self.db.claim([item], 'fixture'), self.counter,
                    lambda db, row: (raw, b'Fixture terms', dict(sha=data['sha'], license_path='LICENSE')))
        if not discussion:
            note = json.loads(self.db.items([item])[0]['processing_note'])
            self.db.event(item, 'semantic_change', 'hold', json.dumps(dict(processing_note=note)))
        return item

    def test_only_pending_or_short_unassigned_objects_can_change(self):
        item = self.seed(4, discussion=True)
        other = self.seed(5)
        merge_pending(self.db, workers=1)
        self.assertEqual(review_state(self.db, item)[1], [])
        self.db.event(other, 'human_license', 'passed', 'Separate evidence')
        self.assertEqual(reclean(self.db, other, self.counter, apply=True), 'out_of_scope')
        self.assertEqual(reclean(self.db, item, self.counter, apply=True), 'pending_review')
        row = self.db.items([item])[0]
        self.assertNotIn(b'https://github.com/author)', self.db.objects.read(row['text_location']))
        self.assertEqual(row['dedup_state'], 'pending')
        self.assertEqual(review_state(self.db, item)[1], [])

    def test_drops_below_threshold_on_recount_and_preserves_attempt(self):
        item = self.seed(6)
        merge_pending(self.db, workers=1)
        before = self.db.items([item])[0]
        with patch.object(self.counter, 'count', return_value=31999):
            self.assertEqual(reclean(self.db, item, self.counter, apply=True), 'rejected')
            self.assertEqual(reclean(self.db, item, self.counter, apply=True), 'unchanged')
        row = self.db.items([item])[0]
        self.assertEqual(row['token_count'], 31999)
        self.assertEqual(row['attempts'], before['attempts'])
        self.assertIsNone(row['text_id'])
        self.assertFalse(active(bitmap(self.db), before['text_id']))
        receipt, = [json.loads(r['reason']) for r in review_state(self.db, item)[0]
                    if r['check_name'] == 'reprocess']
        self.assertEqual(receipt['previous_text_id'], before['text_id'])
        self.assertEqual(receipt['previous_token_count'], before['token_count'])
        self.assertEqual((receipt['token_count'], receipt['status']), (31999, 'rejected'))

    def test_ambiguous_account_on_identical_body_only_adds_review_flag(self):
        item = self.seed(7, extra=True)
        merge_pending(self.db, workers=1)
        reclean(self.db, item, self.counter, apply=True)
        merge_pending(self.db, workers=1)
        before = self.db.items([item])[0]
        holds = review_state(self.db, item)[1]
        self.assertTrue(holds)
        self.assertFalse(json.loads(before['processing_note'])['mention_review_required'])
        def ambiguous(*args):
            text, note = build(*args)
            return text, dict(note, mention_review_required=True)

        with patch('scripts.reclean.build', side_effect=ambiguous):
            self.assertEqual(reclean(self.db, item, self.counter), 'would_flag_mentions')
            self.assertEqual(self.db.items([item])[0], before)
            self.assertEqual(reclean(self.db, item, self.counter, apply=True), 'flagged_mentions')
            self.assertEqual(reclean(self.db, item, self.counter, apply=True), 'unchanged')
        row = self.db.items([item])[0]
        self.assertEqual(row['text_id'], before['text_id'])
        self.assertTrue(json.loads(row['processing_note'])['mention_review_required'])
        self.assertEqual(review_state(self.db, item)[1], holds)
        self.assertEqual(reclean(self.db, item, self.counter, apply=True), 'metadata_changed')

    def test_replay_renominates_and_keeps_original_hold_without_approving(self):
        item = self.seed(1)
        merge_pending(self.db, workers=1)
        first = self.db.items([item])[0]
        original_hold, = review_state(self.db, item)[1]
        self.assertEqual(reclean(self.db, item, self.counter), 'would_pending_review')
        self.assertEqual(self.db.items([item])[0], first)
        self.assertEqual(reclean(self.db, item, self.counter, apply=True), 'pending_review')
        row = self.db.items([item])[0]
        self.assertEqual(row['raw_location'], first['raw_location'])
        self.assertNotEqual(row['text_id'], first['text_id'])
        self.assertFalse(active(bitmap(self.db), first['text_id']))
        with self.assertRaisesRegex(ValueError, 'no longer active'):
            self.db.bind_text(first)
        self.assertTrue(active(bitmap(self.db), row['text_id']))
        self.assertEqual(row['dedup_state'], 'pending')
        history, holds, _ = review_state(self.db, item)
        receipt, = [json.loads(r['reason']) for r in history if r['check_name'] == 'reprocess']
        self.assertEqual(receipt['token_count'], row['token_count'])
        self.assertEqual(receipt['previous_text_id'], first['text_id'])
        self.assertIn(original_hold, history)
        self.assertEqual(holds, [])
        self.assertFalse(self.db.query('SELECT * FROM data_selection WHERE item_id=%s', (item,)))
        with self.assertRaises(QualityHoldError):
            eligible(self.db, row, False)
        merge_pending(self.db, workers=1)
        current = self.db.items([item])[0]
        text = eligible(self.db, current, False)
        self.assertEqual(sha256(text.encode()).digest(), current['text_sha256'])
        self.assertEqual(self.counter.count(text), current['token_count'])
        with self.assertRaises(QualityHoldError):
            eligible(self.db, current)
        self.assertEqual(reclean(self.db, item, self.counter, apply=True), 'unchanged')

    def test_residual_risk_and_unrelated_holds_do_not_disappear(self):
        item = self.seed(2, extra=True)
        other = self.seed(3)
        merge_pending(self.db, workers=1)
        self.db.event(other, 'manual_review', 'hold', 'Unrelated source question')
        self.assertEqual(reclean(self.db, other, self.counter, apply=True), 'out_of_scope')
        self.assertEqual(len(review_state(self.db, other)[1]), 2)
        self.assertEqual(reclean(self.db, item, self.counter, apply=True), 'pending_review')
        hold, = review_state(self.db, item)[1]
        self.assertEqual(hold['text_id'], self.db.items([item])[0]['text_id'])
        self.assertEqual(hold['check_name'], 'semantic_change')

    def test_duplicate_representative_stays_in_the_index(self):
        other, kept = self.seed(8), self.seed(9)
        merge_pending(self.db, workers=1)
        lost = self.db.items([other])[0]['text_id']
        before = self.db.items([kept])[0]
        number = before['text_id']
        self.db.execute("UPDATE data_text SET content_status='rejected' WHERE text_id=%s", (lost,))
        self.db.execute("INSERT INTO data_review(text_id,related_text_id,check_name,result,reason) "
                        "VALUES(%s,%s,'pair_cpu','duplicate',%s)",
                        (lost, number, json.dumps(dict(rejected_text_id=lost, kept_text_id=number))))
        self.assertEqual(reclean(self.db, kept, self.counter, apply=True), 'out_of_scope')
        self.assertEqual(self.db.items([kept])[0], before)
        self.assertTrue(active(bitmap(self.db), number))
        self.assertFalse(active(bitmap(self.db), lost))
