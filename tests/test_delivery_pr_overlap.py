"""Final-file same-repository overlap disclosure, independent of task ledgers."""
import json
import copy
import math
from pathlib import Path
import unittest
from unittest.mock import Mock, patch

from datacollect.delivery import (SameRepoPRMonitor, monitor_summary, monitoring_markdown,
                                 quality_report, _same_report_summary)
from datacollect.signatures import overlap


def record(number, text, project='example/project'):
    return dict(id=f'item-{project}-{number}', text=text,
                meta=dict(source=f'GitHub PR: {project}#{number}'))


class DeliveryPROverlap(unittest.TestCase):
    def test_mysql_adjacent_score_round_trip_preserves_the_entire_frozen_receipt(self):
        measured = dict(sampling=dict(rows=43), pair_decisions={}, same_repo_pr_overlap=dict(
            expected_pairs=20, compared_pairs=20, high_overlap_pairs=2,
            containment_threshold=0.7, pair_examples=[dict(
                project='example/project', left=dict(id='left', part_no=1, line_no=1),
                right=dict(id='right', part_no=2, line_no=1),
                jaccard=0.8871234567890123, containment=0.9435791308136369)]))
        recorded = copy.deepcopy(measured)
        recorded['same_repo_pr_overlap']['pair_examples'][0]['containment'] = 0.9435791308136368
        self.assertNotEqual(recorded, measured)
        self.assertTrue(_same_report_summary(recorded, measured))
        # Resume uses the same comparison scoped to the remeasured overlap.
        self.assertTrue(_same_report_summary(
            {'same_repo_pr_overlap': recorded['same_repo_pr_overlap']},
            {'same_repo_pr_overlap': measured['same_repo_pr_overlap']}))
        for change in ('two_ulp', 'score', 'count', 'position', 'identity', 'sampling',
                       'missing', 'type', 'threshold', 'nan', 'infinity'):
            altered = copy.deepcopy(recorded)
            overlap = altered['same_repo_pr_overlap']
            pair = overlap['pair_examples'][0]
            if change == 'two_ulp':
                pair['containment'] = math.nextafter(0.9435791308136368, -math.inf)
            elif change == 'score':
                pair['containment'] -= 0.000001
            elif change == 'count':
                overlap['compared_pairs'] += 1
            elif change == 'position':
                pair['right']['line_no'] += 1
            elif change == 'identity':
                pair['left']['id'] = 'other'
            elif change == 'sampling':
                altered['sampling']['rows'] += 1
            elif change == 'missing':
                del pair['jaccard']
            elif change == 'type':
                overlap['high_overlap_pairs'] = True
            elif change == 'threshold':
                overlap['containment_threshold'] = math.nextafter(0.7, math.inf)
            elif change == 'nan':
                pair['containment'] = math.nan
            elif change == 'infinity':
                pair['containment'] = math.inf
            with self.subTest(change=change):
                self.assertFalse(_same_report_summary(altered, measured))

    def test_all_same_repository_pairs_cross_shards_use_exact_unicode_five_words(self):
        left = ' '.join(f'词_{i}' for i in range(100))
        contained = left + ' ' + ' '.join(f'other_{i}' for i in range(100))
        different = ' '.join(f'unrelated_{i}' for i in range(100))
        with SameRepoPRMonitor() as audit:
            directory = audit.directory
            audit.add(record(1, left, 'Example/Project'), 1, 2)
            audit.add(record(2, contained), 2, 1)
            audit.add(record(3, different), 2, 3)
            audit.add(record(1, left, 'other/project'), 3, 1)
            result = audit.summary()
            self.assertTrue(directory.exists())
        self.assertFalse(directory.exists())
        self.assertEqual(result['expected_pairs'], 3)
        self.assertEqual(result['compared_pairs'], 3)
        self.assertEqual(result['high_overlap_pairs'], 1)
        self.assertEqual(result['involved_records'], 2)
        self.assertEqual(result['pr_records'], 4)
        pair = result['pair_examples'][0]
        exact = overlap(left, contained)
        self.assertEqual(pair['jaccard'], exact['jaccard'])
        self.assertEqual(pair['containment'], exact['containment'])
        self.assertEqual((pair['left']['part_no'], pair['right']['part_no']), (1, 2))
        self.assertNotIn('text', json.dumps(result))

    def test_same_pr_number_and_less_than_five_words_do_not_create_high_pairs(self):
        with SameRepoPRMonitor() as audit:
            audit.add(record(1, 'one two three four'), 1, 1)
            audit.add(record(1, 'one two three four'), 2, 1)
            audit.add(record(2, 'one two three four'), 2, 2)
            audit.add(dict(id='repo', text='one two three four',
                           meta=dict(source='GitHub: example/repo (aaaaaaaaaaaa) 仓库级序列')), 2, 3)
            result = audit.summary()
        self.assertEqual(result['expected_pairs'], 2)
        self.assertEqual(result['compared_pairs'], 2)
        self.assertEqual(result['high_overlap_pairs'], 0)
        self.assertEqual(result['involved_records'], 0)

    def test_disclosure_keeps_exact_duplicate_and_task_decisions_separate(self):
        with SameRepoPRMonitor() as audit:
            for n in range(1, 9):
                audit.add(record(n, 'one two three four five six'), n, 1)
            overlap_result = audit.summary()
        self.assertEqual(overlap_result['expected_pairs'], 28)
        self.assertEqual(overlap_result['high_overlap_pairs'], 28)
        self.assertEqual(overlap_result['involved_records'], 8)
        self.assertEqual(len(overlap_result['pair_examples']), 20)
        self.assertEqual(overlap_result['undisplayed_high_overlap_pairs'], 8)
        stats = dict(rows=8, exact_duplicate_rate=0, monitoring=monitor_summary(
            {}, 8, decisions={}, same_repo_pr_overlap=overlap_result))
        report = monitoring_markdown(stats)
        self.assertIn('应比较 28 对，已比较 28 对；高重合 28 对，涉及 8 条', report)
        self.assertIn('精确重复率 0.0000%', report)
        self.assertIn('配对决定 {}', report)
        self.assertIn('跨批范围本节未测', report)
        self.assertIn('不因本观察项判退', report)
        self.assertIn('另 8 对已计入以上全量统计', report)

    @patch('datacollect.delivery.sampling.report', return_value='sampling\n')
    def test_historical_report_readback_preserves_old_text_customer_copy_can_disclose(self, _):
        with SameRepoPRMonitor() as audit:
            audit.add(record(1, 'one two three four five'), 1, 1)
            result = audit.summary()
        stats = dict(rows=1, parts=1, total_tokens=32000, sampling={}, exact_duplicate_rate=0,
                     monitoring=monitor_summary({}, 1, decisions={}, same_repo_pr_overlap=result))
        store = Mock()
        store.query.return_value = [dict(part_no=1, line_no=1, sample_id='a' * 64)]
        batch = dict(batch_id=1, scope='real', rows_per_part=10)
        self.assertIn('同仓异号 PR 正文重合', quality_report(store, batch, stats))
        stats['_historical_monitoring'] = True
        historical = quality_report(store, batch, stats)
        self.assertNotIn('同仓异号 PR 正文重合', historical)
        self.assertIn('同仓异号 PR 正文重合', monitoring_markdown(stats))
        legacy = dict(stats, monitoring=monitor_summary({}, 1, decisions={}))
        self.assertEqual(historical, quality_report(store, batch, legacy))


if __name__ == '__main__':
    unittest.main()
