"""Formal PR policy: no content near-dedup, collision evidence remains reviewable."""
from hashlib import sha256
import json
import os
import unittest
from unittest.mock import Mock, patch

from datacollect import pipeline, signatures
from datacollect.github_native import candidate
from tests.test_five_table_flow import FiveTableFlowTests


class GroupedPRPolicyTests(unittest.TestCase):
    def test_pr_comparison_exemption_covers_repo_and_all_pr_origins(self):
        pr = dict(kind='pr', project='org/a', native_key='pull/1')
        metrics = dict(duplicate=True, left=10, right=10, shared=10)
        with patch.dict(os.environ, DATACOLLECT_GROUPED='1'):
            for other in [dict(kind='repo', project='org/a', native_key='repo'),
                          dict(kind='pr', project='org/a', native_key='pull/2'),
                          dict(kind='pr', project='org/b', native_key='pull/1')]:
                self.assertTrue(signatures.exempt_group(([pr], [other])))
                self.assertEqual(signatures.pair_disposition(metrics, ([pr], [other]), exact=True),
                                 'pr_policy_exempt')
                rejected = signatures.direct_decisions([(1, 2)], {1:b'a'*32, 2:b'b'*32},
                                                       sources={1:[pr], 2:[other]})
                self.assertEqual(rejected, {})


@unittest.skipUnless(os.getenv('DATACOLLECT_MYSQL_TESTS') == '1' and
                     os.getenv('DATACOLLECT_DB_NAME') == 'datacollect_engine_test', 'Isolated MySQL only')
class GroupedPRDatabaseTests(unittest.TestCase):
    setUp = FiveTableFlowTests.setUp

    def publish(self, project, number, text, kind='pr'):
        with patch.dict(os.environ, DATACOLLECT_GROUPED='0'):
            item = self.db.register(candidate(project, 'a'*40, number if kind == 'pr' else None))
            row = self.db.claim([item], 'policy-test')
        row.update(primary_language='Python', domain='General Library')
        with patch.dict(os.environ, DATACOLLECT_GROUPED='1'), patch(f'datacollect.{kind}_checks.quick_screen', return_value=None):
            status, reason, plan, note = pipeline.prepare(self.db, row, text, 'MIT', self.counter)
            self.db.finish(row, status, reason, plan=plan, processing_note=json.dumps(note),
                           primary_language='Python', domain='General Library')
        return self.db.items([item])[0]

    def test_new_pr_bypasses_signature_and_retains_own_winner(self):
        with patch.object(pipeline, 'signature', side_effect=AssertionError('PR signature')):
            row = self.publish('fixture/a', 1, 'body one')
        self.assertEqual(row['dedup_state'], 'checked')
        self.assertIsNone(row['text_sig_blob'])
        self.assertEqual(row['winner_item_id'], row['item_id'])

    def test_true_customer_id_conflicts_are_pending_not_duplicate(self):
        first = self.publish('fixture/a', 1, 'same final body')
        for project, number, kind in [('fixture/a', 2, 'pr'), ('fixture/b', 1, 'pr'),
                                      ('fixture/c', None, 'repo')]:
            other = self.publish(project, number, 'same final body', kind)
            self.assertEqual(other['status'], 'needs_review')
            self.assertEqual(other['reason_code'], 'customer_id_conflict')
            self.assertIsNone(other['text_id'])
            note = json.loads(other['processing_note'])['customer_id_conflict']
            self.assertEqual(note['winner_item_id'], first['item_id'])
            self.assertEqual(note['text_sha256'], sha256(b'same final body').hexdigest())
        self.assertEqual(self.db.items([first['item_id']])[0]['winner_item_id'], first['item_id'])
