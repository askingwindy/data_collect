"""Focused unit tests for Phase 3 fixes and yield optimizations."""
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from datacollect.git_material import GitObjects, _prescreen_timeout
from datacollect.machine_checks import _copyright, _family
from datacollect.source_filter import content_reason
from datacollect.store import Store


TEMPORAL_MIT = b"""The MIT License

Copyright (c) 2025 Temporal Technologies Inc.  All rights reserved.

Copyright (c) 2020 Uber Technologies, Inc.

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
"""


class GitLockAndTimeoutTests(unittest.TestCase):
    def test_prescreen_timeout_default_is_45(self):
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop('DATACOLLECT_LOCAL_GIT_PRESCREEN_TIMEOUT', None)
            self.assertEqual(_prescreen_timeout(), 45.0)
        with patch.dict(os.environ, {'DATACOLLECT_LOCAL_GIT_PRESCREEN_TIMEOUT': '60'}):
            self.assertEqual(_prescreen_timeout(), 60.0)

    def test_git_timeout_terminates_gracefully_before_kill(self):
        with tempfile.TemporaryDirectory() as tmp:
            objs = GitObjects(Path(tmp), 'owner/repo')
            objs.root.mkdir(parents=True)
            objs.git('init', '--bare')
            with patch('datacollect.git_material.subprocess.Popen') as mock_popen:
                child = mock_popen.return_value.__enter__.return_value
                child.poll.return_value = None
                child.wait.side_effect = [None]
                with self.assertRaises(TimeoutError):
                    objs.git('fetch', 'origin', timeout=-1)
                child.terminate.assert_called_once()
                child.kill.assert_not_called()

    def test_locked_cache_cleans_stale_locks_before_and_after_error(self):
        with tempfile.TemporaryDirectory() as tmp:
            objs = GitObjects(Path(tmp), 'owner/repo')
            objs.root.mkdir(parents=True)
            objs.git('init', '--bare')
            pack_dir = objs.root / 'objects' / 'pack'
            pack_dir.mkdir(parents=True, exist_ok=True)
            stale = [
                objs.root / 'shallow.lock',
                objs.root / 'HEAD.lock',
                objs.root / 'packed-refs.lock',
                pack_dir / 'tmp_pack_12345',
            ]
            for path in stale:
                path.write_text('lock')

            with objs._locked_cache():
                for path in stale:
                    self.assertFalse(path.exists(), f'{path} should be removed before yielding')
                (objs.root / 'shallow.lock').write_text('simulated crash')

            # Normal exit does not need cleanup, but a subsequent error triggers finally cleanup.
            self.assertTrue((objs.root / 'shallow.lock').exists())
            with self.assertRaises(RuntimeError):
                with objs._locked_cache():
                    self.assertFalse((objs.root / 'shallow.lock').exists())
                    (objs.root / 'shallow.lock').write_text('created before error')
                    (pack_dir / 'tmp_pack_99999').write_text('partial')
                    raise RuntimeError('fetch failed')
            self.assertFalse((objs.root / 'shallow.lock').exists())
            self.assertFalse((pack_dir / 'tmp_pack_99999').exists())


class MitAllRightsReservedTests(unittest.TestCase):
    def test_temporal_multi_copyright_mit_recognized(self):
        self.assertEqual(_family(TEMPORAL_MIT), 'MIT')

    def test_restricted_all_rights_reserved_still_rejected(self):
        self.assertFalse(_copyright('copyright (c) 2025 acme inc. all rights reserved. confidential'))
        self.assertFalse(_copyright('copyright (c) 2025 acme inc. all rights reserved. no commercial use.'))
        self.assertFalse(_copyright('copyright (c) 2025 acme inc. all rights reserved. no redistribution'))


class SourceFilterGeneratedAlignmentTests(unittest.TestCase):
    def test_generated_patterns_filtered(self):
        self.assertEqual(content_reason('migrations/0001_initial.py', '# Generated by Django 4.2\n'), 'generated')
        self.assertEqual(content_reason('pylintrc', '# Generated by pylint\n[MASTER]\n'), 'generated')
        self.assertEqual(content_reason('foo.py', '# @generated\nx = 1\n'), 'generated')
        self.assertEqual(content_reason('parser.c', '/* A Bison parser, made by GNU Bison */\n'), 'generated')
        self.assertEqual(content_reason('bundle.js', '/* webpackBootstrap */\n'), 'generated')

    def test_markdown_do_not_edit_exemption_preserved(self):
        self.assertIsNone(
            content_reason('CONTRIBUTING.md', 'Do not edit generated Markdown files directly.\n')
        )
        self.assertIsNone(
            content_reason('README.md', 'Do not edit or recreate `docs/other.md`.\n')
        )
        self.assertEqual(
            content_reason('docs/API.md', 'Do not edit or recreate `docs/API.md`.\n'), 'generated'
        )


class _FakeStore(Store):
    def __init__(self, *, queued=1, finished=0, yielded=0, rows=None):
        self.queued = queued
        self.finished = finished
        self.yielded = yielded
        self.rows = rows or []
        self.executed = []

    def query(self, sql, args=()):
        if 'COUNT(*) AS queued' in sql:
            return [{'queued': self.queued, 'ready_at': '2026-12-25 00:00:00'}]
        if 'COUNT(*) AS finished' in sql and 'GROUP BY' not in sql:
            return [{'finished': self.finished, 'yielded': self.yielded}]
        if 'GROUP BY c.source_id' in sql:
            return list(self.rows)
        raise AssertionError(f'Unexpected query: {sql}')

    def execute(self, sql, args=()):
        self.executed.append((sql, args))
        return 0


class SourceYieldDeprioritizationTests(unittest.TestCase):
    def test_refresh_source_unchanged_when_disabled(self):
        store = _FakeStore(queued=2, finished=12, yielded=0)
        with patch.dict(os.environ, {'DATACOLLECT_SOURCE_YIELD_FEEDBACK': '0'}):
            store._refresh_source(42)
        self.assertEqual(len(store.executed), 1)
        self.assertNotIn('TIMESTAMPADD', store.executed[0][0])

    def test_refresh_source_deprioritizes_zero_yield_when_enabled(self):
        store = _FakeStore(queued=2, finished=8, yielded=0)
        with patch.dict(os.environ, {'DATACOLLECT_SOURCE_YIELD_FEEDBACK': '1'}):
            store._refresh_source(42)
        self.assertEqual(len(store.executed), 1)
        self.assertIn('TIMESTAMPADD(SECOND,3600,NOW(6))', store.executed[0][0])

    def test_refresh_source_keeps_active_when_yield_positive(self):
        store = _FakeStore(queued=2, finished=12, yielded=1)
        with patch.dict(os.environ, {'DATACOLLECT_SOURCE_YIELD_FEEDBACK': '1'}):
            store._refresh_source(42)
        self.assertEqual(len(store.executed), 1)
        self.assertNotIn('TIMESTAMPADD', store.executed[0][0])

    def test_deprioritize_low_yield_sources_helper(self):
        store = _FakeStore(rows=[{'source_id': 7, 'finished': 10, 'yielded': 0}])
        ids = store.deprioritize_low_yield_sources(min_finished=8, delay_seconds=1800)
        self.assertEqual(ids, [7])
        self.assertEqual(len(store.executed), 1)
        self.assertIn('TIMESTAMPADD(SECOND,%s,NOW(6))', store.executed[0][0])
        self.assertEqual(store.executed[0][1], (1800, 7))


if __name__ == '__main__':
    unittest.main()
