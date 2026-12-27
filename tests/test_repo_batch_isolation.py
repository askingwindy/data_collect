"""Repo claims ignore PR batch tuning; PR-capable lanes still validate it offline."""
import os
import unittest
from unittest.mock import Mock, patch

from datacollect import pipeline, pr_refill, store as store_module
from tests.test_candidate_scheduling import QueueFixture, queued


class RepoBatchIsolationTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.dict(os.environ, {}, clear=True))

    def test_repo_pipeline_ignores_shared_twenty_and_invalid_pr_batch(self):
        for batch in ('20', 'invalid'):
            for ids in (None, [1]):
                with self.subTest(batch=batch, ids=ids), patch.dict(os.environ,
                        DATACOLLECT_COLLECT_KIND='repo', DATACOLLECT_GROUPED='1', DATACOLLECT_PR_BATCH=batch,
                        DATACOLLECT_PR_SLIM='0'):
                    db = Mock()
                    db.claim_batch.return_value = []
                    with patch.object(pipeline, 'pr_batch_size', side_effect=AssertionError('PR parser used')), \
                            patch.object(pr_refill, 'enabled', return_value=False), \
                            patch.object(pipeline, 'github_wait', return_value=0):
                        self.assertEqual(pipeline.run(db, ids, 'repo-worker', None, once=True), [])
                    db.claim_batch.assert_called_once_with(ids, 'repo-worker', bundle=True,
                                                            local_only=False, pr_limit=1)

    def test_all_repo_store_claim_paths_ignore_pr_batch_and_claim_one(self):
        for ids in (None, [1, 2]):
            for limit in (1, None, 20, 'invalid'):
                for local_only, bundle in ((False, True), (True, False)):
                    with self.subTest(ids=ids, limit=limit, local=local_only), patch.dict(os.environ,
                            DATACOLLECT_COLLECT_KIND='repo', DATACOLLECT_GROUPED='1', DATACOLLECT_PR_BATCH='20',
                            DATACOLLECT_PR_SLIM='0'), \
                            patch.object(store_module, 'pr_batch_size', side_effect=AssertionError('PR parser used')), \
                            patch.object(store_module, 'max_pr_batch', side_effect=AssertionError('PR cap used')), \
                            patch.object(QueueFixture, '_inventory_candidate_sql', return_value='1=1'):
                        db = QueueFixture([dict(queued(i, 1), kind='repo') for i in (1, 2)])
                        rows = db.claim_batch(ids, 'repo-worker', local_only=local_only,
                                              bundle=bundle, pr_limit=limit)
                        self.assertEqual([r['item_id'] for r in rows], [1])
                        self.assertEqual(db.rows[1]['status'], 'queued')

    def test_pr_capable_pipeline_and_store_still_reject_invalid_batch(self):
        for line in ('pr', 'both'):
            for batch in ('20', 'invalid'):
                with self.subTest(line=line, batch=batch), patch.dict(os.environ,
                        DATACOLLECT_COLLECT_KIND=line, DATACOLLECT_PR_BATCH=batch,
                        DATACOLLECT_PR_SLIM='0'):
                    db = Mock()
                    with self.assertRaisesRegex(ValueError, 'DATACOLLECT_PR_BATCH must be 1..10'):
                        pipeline.run(db, None, 'pr-worker', None, once=True)
                    db.claim_batch.assert_not_called()
                    db = QueueFixture([queued(1, 1)])
                    with self.assertRaisesRegex(ValueError, 'DATACOLLECT_PR_BATCH must be 1..10'):
                        db.claim_batch(None, 'pr-worker', pr_limit=None)
                    self.assertEqual(db.statements, [])
                    with self.assertRaisesRegex(ValueError, 'Expected a PR batch size from 1 to 10'):
                        db.claim_batch(None, 'pr-worker', pr_limit=20)

    def test_slim_pr_still_accepts_explicit_twenty(self):
        os.environ.update(DATACOLLECT_COLLECT_KIND='pr', DATACOLLECT_PR_SLIM='1',
                          DATACOLLECT_PR_BATCH='20')
        db = QueueFixture([queued(i, 1) for i in range(1, 21)])
        self.assertEqual(len(db.claim_batch(None, 'pr-worker', pr_limit=None)), 20)
