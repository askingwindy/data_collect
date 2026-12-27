import threading
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from datacollect import pipeline


class PROverlapTests(unittest.TestCase):
    def setUp(self):
        self.main = Mock(work=Path('/isolated/work'), database='isolated')
        self.worker = Mock(work=self.main.work, database=self.main.database)
        self.stop = threading.Event()
        self.row = {'item_id': 2, 'kind': 'pr'}

    def test_one_ahead_uses_thread_owned_store_and_consumes_once(self):
        entered, release = threading.Event(), threading.Event()
        threads = []

        def fetch(store, row):
            self.assertIs(store, self.worker)
            threads.append(threading.get_ident())
            entered.set()
            self.assertTrue(release.wait(2))
            return b'raw', b'rights', {'complete': True}

        with patch.object(pipeline, 'Store', return_value=self.worker) as create, patch.object(pipeline, 'fetch', fetch):
            overlap = pipeline._PROverlap(self.main, self.stop)
            try:
                overlap.start(self.row)
                self.assertTrue(entered.wait(2))
                # Current-row CPU/publication can run while next fetch blocks.
                self.assertIsNotNone(overlap.pending)
                overlap.start({'item_id': 3})
                self.assertEqual(create.call_count, 1)
                release.set()
                self.assertEqual(overlap.source(self.main, self.row), (b'raw', b'rights', {'complete': True}))
                self.assertIsNone(overlap.pending)
            finally:
                release.set()
                overlap.close()
        self.assertNotEqual(threads[0], threading.get_ident())
        self.worker.check_fetch_owner.assert_called_once_with(self.row)
        self.main.check_fetch_owner.assert_called_once_with(self.row)
        self.worker.close.assert_called_once()

    def test_worker_failure_propagates_to_normal_row_handler(self):
        error = OSError('fetch interrupted')
        with patch.object(pipeline, 'Store', return_value=self.worker), patch.object(pipeline, 'fetch', side_effect=error) as fetch:
            overlap = pipeline._PROverlap(self.main, self.stop)
            try:
                overlap.start(self.row)
                with self.assertRaisesRegex(OSError, 'fetch interrupted'):
                    overlap.source(self.main, self.row)
                self.assertIsNone(overlap.pending)
            finally:
                overlap.close()
        self.worker.close.assert_called_once()
        fetch.assert_called_once()

    def test_stop_does_not_start_fetch(self):
        self.stop.set()
        with patch.object(pipeline, 'Store') as create:
            overlap = pipeline._PROverlap(self.main, self.stop)
            overlap.start(self.row)
            overlap.close()
        create.assert_not_called()

    def test_environment_mismatch_does_not_fetch(self):
        self.worker.work = Path('/different')
        with patch.object(pipeline, 'Store', return_value=self.worker), patch.object(pipeline, 'fetch') as fetch:
            overlap = pipeline._PROverlap(self.main, self.stop)
            try:
                overlap.start(self.row)
                with self.assertRaisesRegex(ValueError, 'environment changed'):
                    overlap.source(self.main, self.row)
            finally:
                overlap.close()
        fetch.assert_not_called()
        self.worker.close.assert_called_once()

    def test_lost_ownership_does_not_fetch(self):
        self.worker.check_fetch_owner.side_effect = pipeline.TaskOwnershipError('lost')
        with patch.object(pipeline, 'Store', return_value=self.worker), patch.object(pipeline, 'fetch') as fetch:
            overlap = pipeline._PROverlap(self.main, self.stop)
            try:
                overlap.start(self.row)
                with self.assertRaises(pipeline.TaskOwnershipError):
                    overlap.source(self.main, self.row)
            finally:
                overlap.close()
        fetch.assert_not_called()

    def test_fetch_row_copy_preserves_main_label_and_consumed_fields(self):
        self.row['_detail'] = 'prefetched'
        def fetch(store, row):
            row.pop('_detail')
            row['downloaded'] = True
            return b'raw', b'rights', {}
        with patch.object(pipeline, 'Store', return_value=self.worker), patch.object(pipeline, 'fetch', fetch):
            overlap = pipeline._PROverlap(self.main, self.stop)
            try:
                overlap.start(self.row)
                self.row['_repo_label'] = {'domain': 'Software'}
                self.assertIn('_detail', self.row)
                overlap.source(self.main, self.row)
            finally:
                overlap.close()
        self.assertNotIn('_detail', self.row)
        self.assertTrue(self.row['downloaded'])
        self.assertEqual(self.row['_repo_label'], {'domain': 'Software'})

    def test_fetch_resolves_label_before_building_original(self):
        self.row.update(source_id=7, domain=None)
        self.worker.repo_label.return_value = {'domain': 'Database'}
        def fetch(store, row):
            self.assertEqual(row['_repo_label'], {'domain': 'Database'})
            return b'raw', b'rights', {'domain': row['_repo_label']['domain']}
        with patch.object(pipeline, 'Store', return_value=self.worker), patch.object(pipeline, 'fetch', fetch):
            overlap = pipeline._PROverlap(self.main, self.stop)
            try:
                overlap.start(self.row)
                self.assertEqual(overlap.source(self.main, self.row)[2]['domain'], 'Database')
            finally:
                overlap.close()
        self.worker.repo_label.assert_called_once_with(7)
        self.main.repo_label.assert_not_called()

    def test_run_advances_after_superseded_prefetched_row(self):
        rows = [dict(item_id=i, kind='pr') for i in (1, 2, 3)]
        self.main.claim_batch.return_value = rows
        self.main.items.side_effect = lambda ids: [dict(status='done', token_count=32000)]
        seen = []
        def owner(row):
            if row['item_id'] == 2:
                raise pipeline.TaskOwnershipError('lost')
        self.main.check_fetch_owner.side_effect = owner
        def process(store, row, counter, **options):
            options['fetch_source'](store, row)
            if options.get('on_built'):
                options['on_built']()
            seen.append(row['item_id'])
        with patch.dict('os.environ', {'DATACOLLECT_PR_OVERLAP': '1'}), \
                patch.object(pipeline, 'Store', return_value=self.worker), \
                patch.object(pipeline, 'fetch', return_value=(b'raw', b'rights', {})), \
                patch.object(pipeline, 'process', process), \
                patch.object(pipeline, 'local_git_prescreen_enabled', return_value=False), \
                patch.object(pipeline, 'github_wait', return_value=0), \
                patch('datacollect.pr_refill.enabled', return_value=False):
            result = pipeline.run(self.main, [1, 2, 3], 'worker', None, once=True)
        self.assertEqual(seen, [1, 3])
        self.assertEqual([r['status'] for r in result], ['done', 'superseded', 'done'])


if __name__ == '__main__':
    unittest.main()
