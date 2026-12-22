"""Machine worker pacing and candidate sampling do not depend on a running database."""
import sys
import unittest
from unittest.mock import patch

from scripts.audit_candidates import samples
from scripts import machine_review


class MachineReviewTests(unittest.TestCase):
    def test_machine_rejection_is_excluded_from_pending_quality_and_rights(self):
        from datacollect.supply_report import _candidate, _stats
        row = dict(status='quality_rejected', token_count=32000, _note={}, raw_location='raw',
                   rights_location='rights', expected_bytes=12, text_id=1, content_status='pending_review',
                   _blocked=True, _machine_rejected=True, _machine_deferred=False,
                   dedup_state='checked', _issues=[])
        stats = _stats()
        _candidate(stats, row, [], True, [], [dict(review_id=1)], None, None)
        self.assertEqual({k: stats[k] for k in ('quality_rejected', 'machine_rejected', 'pending_quality',
                                              'pending_rights', 'ready_for_quality')},
                         dict(quality_rejected=1, machine_rejected=1, pending_quality=0,
                              pending_rights=0, ready_for_quality=0))
        missing = dict(row, status='failed', token_count=None, _note=dict(missing_root_license=True),
                       raw_location=None, rights_location=None, _machine_rejected=False)
        stats = _stats()
        _candidate(stats, missing, [], True, [], [], None, None)
        self.assertEqual((stats['missing_root_license'], stats['machine_rejected'], stats['quality_rejected']), (1, 0, 0))

    def test_sample_union_and_independent_random_draw(self):
        rows = {i: dict(仓库='repo/a' if i < 4 else 'repo/b', 原生键=f'pull/{i}', 分层='1', 原账编号=str(i),
                        定向样本=str(int(i in (1, 3))), 待核内容='', 人工复核人='', 人工结论='', 依据='') for i in range(1, 5)}
        texts = {1: 'one two three four five', 2: 'one two three four five six',
                 3: 'one five two three four', 4: 'one two three four five'}
        priority, draw, pairs, counts = samples(rows, texts, 4, 12)
        self.assertEqual([r['原账编号'] for r in priority], ['1', '2', '3'])
        self.assertEqual([p['items'] for p in pairs], [[1, 2]])
        self.assertEqual((counts['both'], counts['random_population'], counts['random_in_priority']), (1, 4, 3))
        self.assertEqual(samples(dict(reversed(rows.items())), texts, 4, 12)[1], draw)
        self.assertTrue(all(not row[k] for row in priority + draw for k in ('人工复核人', '人工结论', '依据')))

    def test_continuous_only_skips_wait_after_full_applied_progress(self):
        for apply, status, size, waits in [(True, 'selected', 2, 0), (True, 'needs_review', 2, 0),
                                            (False, 'would_select', 2, 1), (True, 'blocked', 2, 1),
                                            (True, 'selected', 1, 1)]:
            args = ['worker', '--continuous', '--limit', '2'] + (['--apply'] if apply else [])
            with patch.object(sys, 'argv', args), patch.object(machine_review, 'Store'), \
                    patch.object(machine_review, 'CounterTokens'), patch('builtins.print'), \
                    patch.object(machine_review, 'stop_on_signal') as signals, patch.object(machine_review, 'run_batch') as run:
                stop = signals.return_value.__enter__.return_value
                stop.is_set.side_effect = [False, True]
                record = dict(review_id=1) if status in ('selected', 'needs_review') else {}
                run.return_value = dict(items=[record] * size, counts={status: size})
                machine_review.main()
                self.assertEqual(stop.wait.call_count, waits)
