"""Small real cached-source benchmark, strictly in the engine test database."""
import os
import time
import unittest
from datacollect.store import Store
from scripts.benchmark_engine import fixtures, measure_delivery, replay, verify_counts


class BenchmarkCountTests(unittest.TestCase):
    def test_each_item_count_must_match(self):
        verify_counts([32768, 32769], [32768, 32769])
        with self.assertRaises(AssertionError):
            verify_counts([32768, 32769], [32769, 32768])


@unittest.skipUnless(os.environ.get('DATACOLLECT_ENGINE_TESTS') == '1' and
                     os.environ.get('DATACOLLECT_DB_NAME') == 'datacollect_engine_test', 'Isolated engine trial only')
class MixedBenchmarkTests(unittest.TestCase):
    def test_real_cached_sources_record_stages_and_recover_same_objects(self):
        db = Store()
        self.addCleanup(db.close)
        db.init()
        ids, counts = fixtures(db, 'test-' + str(time.time_ns()), 1, 2)
        result = replay(db, ids, 1)
        verify_counts(counts, result['final_token_counts'])
        self.assertEqual(result['actual_attempts'], 8)
        self.assertEqual(result['processed'], 6)
        self.assertEqual(result['source_channels'], {'GitHub': 4, 'crates.io': 2})
        self.assertEqual(result['requests'], 0)
        self.assertEqual(result['formal_selected'], 0)
        self.assertTrue(result['same_ids_recovered'])
        self.assertTrue(result['same_length_different_body_verified'])
        self.assertTrue(result['initial_history_buckets'])
        for metric in ('fetch_s', 'clean_s', 'text_publish_s', 'exact_lookup_s', 'tokenize_s',
                       'tokenization_calls', 'candidate_body_reads', 'candidate_body_read_bytes'):
            self.assertIn(metric, result['stage_metrics_sum'])
        self.assertGreater(result['stage_metrics_sum']['tokenization_calls'], 0)
        self.assertEqual(result['stage_metrics_sum']['candidate_body_read_bytes'], 0)
        self.assertEqual(result['stage_metrics_sum']['tokenization_calls'], 4)
        export = measure_delivery(db, ids, 'test-export-' + str(time.time_ns()), 2)
        self.assertEqual(export['stats']['rows'], 4)
        self.assertEqual(export['stats']['parts'], 2)
        self.assertEqual(export['stats']['exact_duplicate_excess'], 0)
        self.assertGreater(export['export_with_builtin_readback_s'], 0)
        self.assertGreater(export['independent_readback_s'], 0)


if __name__ == '__main__':
    unittest.main()
