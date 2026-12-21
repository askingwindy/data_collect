"""No network: exercise the real search cursor, dry ranges, page fan-in and stop boundaries."""
import fcntl
import json
from contextlib import nullcontext, redirect_stderr, redirect_stdout
from io import StringIO
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
import unittest
from unittest.mock import patch, Mock
from urllib.parse import parse_qs, urlsplit

from datacollect import search_plan as plan, supply_feeder as feeder
from scripts import supply_feeder as cli


class SearchTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.data = self.root / 'search.json'
        self.api = self.enterContext(patch.object(feeder.http_client, 'get_bytes'))
        self.api.return_value = b'{"items": []}'
        self.clock = self.enterContext(patch.object(feeder.time, 'time', return_value=1000.0))
        self.errors = []

    def poll(self, excluded=None):
        stats = {}
        rows = feeder.new_projects(self.root, None, excluded or set(), 1, True, self.errors,
                                   continuous=True, diagnostics=stats)
        return rows, stats

    def test_finite_ranges_rotate_and_resume_without_losing_pending(self):
        query = next(q for q in plan.RANGES if 'language:C++ ' in q[0])
        state = dict(cursor=1410, pending=[dict(project='Existing/Lead', domain='D')], retry_at=0)
        self.data.write_text(json.dumps(state))
        with patch.object(plan, 'RANGES', [query, plan.RANGES[0]]):
            # Filtered items still count toward the upstream page boundary.
            self.api.return_value = json.dumps(dict(items=[dict(full_name='Org/Fork', fork=True)]*50,
                                                    total_count=55)).encode()
            rows, first = self.poll()
            self.assertEqual(rows[0]['project'], 'Existing/Lead')
            self.assertEqual(first['search_cursor'], 1411)
            args = parse_qs(urlsplit(self.api.call_args.args[0]).query)
            self.assertIn('language:C++', args['q'][0])
            self.assertEqual(args['page'], ['1'])
            self.clock.return_value += 11
            self.api.return_value = b'{"items":[]}'
            self.assertNotEqual(self.poll()[1]['search_query'], first['search_query'])
            self.clock.return_value += 11
            self.assertEqual(self.poll()[1]['search_page'], 2)
            self.clock.return_value += 11
            _, stats = self.poll()
            self.assertTrue(stats['search_exhausted'])
            self.assertEqual(stats['search_cooling'], 2)
            self.assertEqual(self.api.call_count, 3)
            self.clock.return_value = stats['search_retry_at']
            self.assertEqual(self.poll()[1]['search_page'], 1)
            self.assertEqual(self.api.call_count, 4)
        self.assertFalse(self.errors)

    def test_disjoint_sizes_and_stars_all_languages_and_no_21st_page(self):
        self.assertEqual(len(set(plan.RANGES)), len(plan.RANGES))
        for language in set(feeder.LANGUAGES.values()):
            keys = [q for q, domain in plan.RANGES if q.startswith(f'language:{language} ')]
            self.assertEqual(len(keys), 9)
        with patch.object(plan, 'RANGES', [plan.RANGES[0]]):
            state = dict(cursor=0)
            for i in range(1, 21):
                req = plan.next_request(state, 100*i)
                self.assertEqual(req.page, i)
                plan.completed(state, req, True, 1, 100*i)
            self.assertIsNone(plan.next_request(state, 2100))
            self.assertEqual(plan.next_request(state, state['retry_at']).page, 1)

    def test_duplicate_only_pages_back_off_and_new_project_restores_normal_delay(self):
        self.api.return_value = b'{"items":[{"full_name":"Org/Old"}]}'
        for _ in range(8):
            rows, event = self.poll({'org/old'})
            self.assertEqual(rows, [])
            self.clock.return_value = event['search_retry_at']
        self.assertEqual(event['search_empty_pages'], 8)
        self.clock.return_value -= 1
        self.poll()
        self.assertEqual(self.api.call_count, 8)
        self.clock.return_value += 1
        self.api.return_value = b'{"items":[{"full_name":"Org/New"}]}'
        rows, event = self.poll()
        self.assertEqual(rows[0]['project'], 'Org/New')
        self.assertEqual((event['search_empty_pages'], event['search_new']), (0, 1))
        self.assertEqual(event['search_retry_at'], self.clock.return_value + 10)

    def test_incomplete_api_data_keeps_page_and_allows_other_ranges(self):
        self.api.return_value = b'{"incomplete_results":true,"items":[]}'
        _, first = self.poll()
        self.assertEqual(first['search_cursor'], 0)
        self.assertEqual(len(self.errors), 1)
        self.clock.return_value = first['search_retry_at']
        self.api.return_value = b'{"items":[]}'
        _, second = self.poll()
        self.assertNotEqual(first['search_query'], second['search_query'])
        self.assertEqual(second['search_cursor'], 1)
        self.assertEqual(json.loads(self.data.read_text())['ranges'][first['search_query']]['page'], 1)

    def test_one_output_writer_and_clean_exit_at_full_water(self):
        argv = ['supply_feeder.py', '--output', str(self.root), '--continuous', '--stop-at-water',
                '--scan-workers', '3', '--low-water', '5000']
        store = Mock()
        store.query.return_value = [dict(n=5000)]
        with patch.object(cli.sys, 'argv', argv), patch.object(cli, 'Store', return_value=store), \
                redirect_stdout(StringIO()), redirect_stderr(StringIO()):
            with (self.root/'feeder.lock').open('a') as lock:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                with self.assertRaises(SystemExit):
                    cli.main()
            self.assertEqual(cli.main(), 0)
        events = [json.loads(line) for line in (self.root/'events.jsonl').read_text().splitlines()]
        self.assertEqual([e['status'] for e in events], ['stocked', 'stopped'])
        self.api.assert_not_called()

    def test_unbounded_requires_continuous_and_rejects_water_stop(self):
        argv = ['supply_feeder.py', '--output', str(self.root), '--unbounded']
        with patch.object(cli, 'run') as run, redirect_stderr(StringIO()):
            for flags in ([], ['--once'], ['--continuous', '--stop-at-water']):
                with self.subTest(flags=flags), patch.object(cli.sys, 'argv', argv + flags):
                    with self.assertRaises(SystemExit) as error:
                        cli.main()
                    self.assertEqual(error.exception.code, 2)
            run.assert_not_called()

    def test_unbounded_cli_reads_queue_past_water_and_obeys_stop(self):
        seeds = self.root / 'seeds.csv'
        seeds.write_text('project,domain,commit\n')
        argv = ['supply_feeder.py', '--output', str(self.root), '--continuous', '--unbounded',
                '--seeds', str(seeds), '--no-search']
        store = Mock()
        store.query.side_effect = lambda sql: [dict(n=5011)] if sql.startswith('SELECT COUNT(*)') else []
        stop = Event()
        with patch.object(cli.sys, 'argv', argv), patch.object(cli, 'Store', return_value=store), \
                patch.object(cli, 'stop_on_signal', return_value=nullcontext(stop)), \
                patch.object(cli, 'log_event', side_effect=lambda *args: stop.set()) as log:
            self.assertEqual(cli.main(), 0)
        event, last = [call.args[2] for call in log.call_args_list]
        self.assertEqual((event['status'], event['queued_after'], last['status']), ('empty', 5011, 'stopped'))
        self.assertTrue(event['unbounded'])
        self.assertIsNone(event['low_water'])
        self.assertIsNone(event['refill_water'])
        self.assertEqual(event['wait_seconds'], 60)
        self.api.assert_not_called()
