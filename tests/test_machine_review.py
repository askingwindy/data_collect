"""Machine worker pacing and candidate sampling do not depend on a running database."""
import sys
import unittest
from unittest.mock import patch

from scripts.audit_candidates import samples
from scripts import machine_review


class MachineReviewTests(unittest.TestCase):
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

    def test_continuous_advances_full_pages_including_blocked_items(self):
        for apply, status, size, waits in [(True, 'selected', 2, 0), (True, 'needs_review', 2, 0),
                                            (False, 'would_select', 2, 1), (True, 'blocked', 2, 0),
                                            (True, 'selected', 1, 1)]:
            args = ['worker', '--continuous', '--limit', '2'] + (['--apply'] if apply else [])
            with patch.object(sys, 'argv', args), patch.object(machine_review, 'Store'), \
                    patch.object(machine_review, 'CounterTokens'), patch('builtins.print'), \
                    patch.object(machine_review, 'stop_on_signal') as signals, patch.object(machine_review, 'run_batch') as run:
                stop = signals.return_value.__enter__.return_value
                stop.is_set.side_effect = [False, True]
                record = dict(status=status)
                run.return_value = dict(items=[record] * size, counts={status: size},
                                        next_text_id=2 if size == 2 else 0)
                machine_review.main()
                self.assertEqual(stop.wait.call_count, waits)

    def test_continuous_passes_cursor_then_wraps_and_waits_at_end(self):
        args = ['worker', '--continuous', '--limit', '1', '--apply', '--finalize-only']
        with patch.object(sys, 'argv', args), patch.object(machine_review, 'Store'), \
                patch.object(machine_review, 'CounterTokens'), patch('builtins.print'), \
                patch.object(machine_review, 'stop_on_signal') as signals, patch.object(machine_review, 'run_batch') as run:
            stop = signals.return_value.__enter__.return_value
            stop.is_set.side_effect = [False, False, False, False, True]
            run.side_effect = [dict(items=[dict(status='blocked')], counts={'blocked': 1}, next_text_id=29),
                               dict(items=[dict(status='selected')], counts={'selected': 1}, next_text_id=30),
                               dict(items=[], counts={}, next_text_id=0),
                               dict(items=[dict(status='blocked')], counts={'blocked': 1}, next_text_id=29)]
            machine_review.main()
            self.assertEqual([call.kwargs['after_text_id'] for call in run.call_args_list], [0, 29, 30, 0])
            self.assertEqual(stop.wait.call_count, 1)
