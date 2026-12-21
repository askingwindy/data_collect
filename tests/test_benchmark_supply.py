"""No network or database. Timing is specific to each directory and each attempt."""
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from datacollect import supply_feeder as feeder
from scripts.benchmark_supply import Job, replay, trace


class SupplyBenchmarkTests(unittest.TestCase):
    def test_receipt_uses_final_source_and_worker_totals_including_failed_api(self):
        root = Path(self.enterContext(TemporaryDirectory()))
        folder = root / 'inventory/org/repo'
        folder.mkdir(parents=True)
        (folder / 'objects.jsonl').write_text('')
        row = dict(project='Org/Repo', domain='Storage', commit='a'*40)
        api = dict(row, tree_source='api', status='error', reason='read failed', requests=3, bytes_in=100)
        archive = dict(row, tree_source='archive', status='complete', requests=1, bytes_in=400)
        totals = [dict(requests=10, bytes_in=234), dict(requests=14, bytes_in=734)]
        with patch.object(feeder, 'discover', side_effect=[dict(projects=[api]), dict(projects=[archive])]), patch.object(
                feeder.http_client, 'github_wait', return_value=0), patch.object(
                feeder.http_client, 'stats', side_effect=totals) as stats, patch.object(
                feeder.time, 'monotonic', side_effect=[20, 23, 27, 30]):
            event = dict(scanned=[], errors=[], start=30, end=31)
            result = feeder._inspect(root, row, 'auto', None)
            self.assertEqual(feeder._record_scan(event, result), folder)
        self.assertTrue(all(c.kwargs == dict(local=True) for c in stats.call_args_list))
        self.assertEqual(event['scan_timings'], [dict(project='Org/Repo', seconds=10, requests=4,
                                                      bytes_in=500, tree_source='archive', archive_wait_s=4)])
        events = [dict(start=19, end=20, submitted=['Org/Repo']), event]
        self.assertEqual(trace(root, events), ([Job('archive', 6, 3, 1)], 0))

    def test_missing_diagnostic_cannot_discard_a_completion_or_make_up_a_source(self):
        folder = Path(self.enterContext(TemporaryDirectory()))
        with patch.object(feeder, 'scan', return_value=folder):
            event = dict(scanned=[], errors=[])
            result = feeder._inspect(folder, {'project': 'Org/Demo'}, 'auto', None)
            self.assertEqual(feeder._record_scan(event, result), folder)
        self.assertEqual(event['completed_projects'], 1)
        self.assertIsNone(event['scan_timings'][0]['tree_source'])

    def test_receipts_join_in_dispatch_order_and_exclude_overwritten_attempts(self):
        root = Path(self.enterContext(TemporaryDirectory()))
        inventory = root / 'inventory/org/unknown'
        inventory.mkdir(parents=True)
        (inventory/'discovery.json').write_text(json.dumps(
            dict(projects=[dict(tree_source='api', requests=1, seconds=700)])))
        events = [dict(start=1, end=2, submitted=['Org/Slow', 'Org/Fast', 'Org/Unknown']),
                  dict(start=2, end=5, scanned=['Org/Fast', 'Org/Unknown'], errors=[],
                       scan_timings=[dict(project='Org/Fast', tree_source='api', requests=1, seconds=2)]),
                  dict(start=10, end=11, scanned=['Org/Slow'],
                       errors=[dict(source='Org/Slow', tree_source='api', requests=3)],
                       scan_timings=[dict(project='Org/Slow', tree_source='archive', requests=4, seconds=8)])]
        jobs, skipped = trace(root, events)
        self.assertEqual((jobs, skipped), ([Job('archive', 8, 3, 1), Job('api', 2, 1)], 1))

    def test_pool_host_search_archive_and_project_limits(self):
        api = Job('api', 2, 1)
        self.assertEqual(replay([api]*4, 4, 0), 5)  # launches at 0, 1, 2 and 3
        self.assertEqual(replay([api]*4, 4, 0, limit=1), 8)
        self.assertEqual(replay([Job('archive', 5, 0, 1)]*2, 4, 0), 10)
        self.assertEqual(replay([Job('api', 5, 3), Job('search', 1, 1), api], 4, 0), 6)
        self.assertEqual(replay([Job('search', 1, 1)]*2 + [api]*4, 4, 0), 12)
