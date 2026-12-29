"""Focused unit tests for Phase 3 fixes and yield optimizations."""
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from datacollect.git_material import GitObjects, _prescreen_timeout
from datacollect.repo_checks import _copyright, _family, _residual_mentions, _text_contact
from datacollect.source_filter import Mentions
from datacollect.repo_checks import content_reason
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
    def __init__(self, *, queued=1, finished=0, yielded=0, passed=0, pending=0, rows=None, repo_meta=None):
        self.conn = Mock(server_status=1)  # Exercise refresh inside the caller's source transaction.
        self.queued = queued
        self.finished = finished
        self.yielded = yielded
        self.passed, self.pending = passed, pending
        self.rows = rows or []
        self.executed = []
        self.repo_meta = repo_meta or {}

    def query(self, sql, args=()):
        if 'AS queued' in sql:
            return [{'queued': self.queued, 'ready_at': '2026-12-25 00:00:00'}]
        if sql == 'SELECT repo_meta,repo_pr_band FROM data_source_registry WHERE source_id=%s':
            return [dict(repo_meta=self.repo_meta, repo_pr_band=5)]
        if 'COUNT(*) AS finished' in sql and 'GROUP BY' not in sql:
            return [{'finished': self.finished, 'yielded': self.yielded,
                     'passed': self.passed, 'pending': self.pending}]
        if 'SELECT source_id FROM data_source_registry' in sql:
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
        self.assertEqual(len(store.executed), 2)
        self.assertNotIn('TIMESTAMPADD', store.executed[0][0])

    def test_refresh_source_deprioritizes_zero_yield_when_enabled(self):
        store = _FakeStore(queued=2, finished=20, yielded=0)
        with patch.dict(os.environ, {'DATACOLLECT_SOURCE_YIELD_FEEDBACK': '1'}):
            store._refresh_source(42)
        self.assertEqual(len(store.executed), 2)
        self.assertIn('pr_queue_at=%s,repo_queue_at=%s,pr_refill_at=CASE', store.executed[0][0])
        self.assertEqual(store.executed[0][1][:2], ('active', '2026-12-25 00:00:00'))

    def test_refresh_source_keeps_active_when_yield_positive(self):
        store = _FakeStore(queued=2, finished=12, yielded=1)
        with patch.dict(os.environ, {'DATACOLLECT_SOURCE_YIELD_FEEDBACK': '1'}):
            store._refresh_source(42)
        self.assertEqual(len(store.executed), 2)
        self.assertNotIn('TIMESTAMPADD', store.executed[0][0])

    def test_refresh_source_keeps_persisted_seal_with_feedback_and_mode_switches(self):
        for mode in ('0', '1'):
            for feedback in ('0', '1'):
                with self.subTest(mode=mode, feedback=feedback):
                    store = _FakeStore(queued=2, finished=20, yielded=0,
                                       repo_meta={'pr_inventory': {'sealed': 7}})
                    with patch.dict(os.environ, DATACOLLECT_GROUPED=mode, DATACOLLECT_MODE='dev',
                                    DATACOLLECT_SOURCE_YIELD_FEEDBACK=feedback):
                        store._refresh_source(42, refresh_priority=False)
                    self.assertEqual(len(store.executed), 2)
                    args = store.executed[0][1]
                    self.assertEqual(args[:4], ('idle', None, None, None))
                    self.assertTrue(args[4])  # refill_blocked keeps refill_at NULL.
                    self.assertNotIn('UPDATE data_candidate', store.executed[0][0])

    def test_deprioritize_low_yield_sources_helper(self):
        store = _FakeStore(finished=20, yielded=0, rows=[{'source_id': 7}])
        ids = store.deprioritize_low_yield_sources(min_finished=8, delay_seconds=1800)
        self.assertEqual(ids, [7])
        self.assertEqual(len(store.executed), 1)
        self.assertIn('TIMESTAMPADD(SECOND,%s,NOW(6))', store.executed[0][0])
        self.assertEqual(store.executed[0][1], (1800, 7))


class PrivacySignalGenericFalsePositiveTests(unittest.TestCase):
    def test_bot_attribution_allowed_but_personal_websites_blocked(self):
        bot_line = (
            '> <sup>Written by [Cursor Bugbot](https://cursor.com/dashboard?tab=bugbot) '
            'for commit c61e6c4458ad. Configure [here](https://cursor.com/dashboard?tab=bugbot).</sup>'
        )
        self.assertFalse(_text_contact(bot_line, 'temporalio/temporal'))
        self.assertFalse(
            _text_contact('Created by [github-actions[bot]](https://ci.example.org/runs/42)', 'org/repo')
        )
        for bad in (
            'Written by [John Smith](https://johnsmith.dev)',
            'Written by [Cursor Bugbot](https://x.com/cursor_ai)',
            'Written by [Cursor Bugbot](https://cursor.com/@johnsmith)',
            'Written by [Cursor Bugbot](https://cursor.com/users/johnsmith)',
            bot_line + '\nContact: https://johnsmith.me',
            '# Author: https://someone.example.org',
        ):
            self.assertTrue(_text_contact(bad, 'temporalio/temporal'), bad)

    def test_manifest_org_author_allowed_but_personal_author_blocked(self):
        for ok_line, proj in (
            ('  "author": "Payload <xxxxxxxxxxxxxxxxxx> (https://payloadcms.com)",', 'payloadcms/payload'),
            ('  "author": "Payload <ANON_EMAIL_1> (https://payloadcms.com)",', 'payloadcms/payload'),
            ('  "author": "Temporal Technologies Inc. <ANON_EMAIL_1> (https://temporal.io/)",', 'temporalio/temporal'),
            ('  "author": "Acme UK Ltd <ANON_EMAIL_1> (https://acme.co.uk)",', 'acme/toolkit'),
        ):
            self.assertFalse(_text_contact(ok_line, proj), (ok_line, proj))
        for bad_line, proj in (
            ('  "author": "Sindre Sorhus <xxxxxxxxxxxxxxxxxx> (https://sindresorhus.com)",', 'sindresorhus/got'),
            ('  "author": "Jordan Harband <ANON_EMAIL_1> (https://ljharb.com)",', 'ljharb/qs'),
            ('  "author": "ljharb <xxxxxxxxxxxxxxxxxx> (https://ljharb.com)",', 'ljharb/qs'),
            ('  "author": "johndoe <xxxxxxxxxxxxxxxxxx> (https://johndoe.com)",', 'johndoe/johndoe'),
            ('  "author": "Payload <info@payloadcms.com> (https://payloadcms.com)",', 'payloadcms/payload'),
            ('  "author": "Payload <ANON_EMAIL_1> (https://payloadcms.com/~founder)",', 'payloadcms/payload'),
            ('  "author": "Payload <ANON_EMAIL_1> (https://personalblog.dev)",', 'payloadcms/payload'),
        ):
            self.assertTrue(_text_contact(bad_line, proj), (bad_line, proj))

    def test_backtick_dist_tags_and_tsconfig_alias_vs_ambiguous_handles(self):
        note = dict(document_spans=[[0, 29]], assembly={'parts': []})
        doc = 'still advertises `@latest`.\n\n'
        self.assertFalse(_residual_mentions(doc, note, '49115566/opencode-framework', ['Markdown']))
        for ok_doc in (
            'still advertises `@latest`.',
            '  for `@latest`.',
            'Playwright MCP pinned `@latest` → `@0.0.83`',
            'Install the `@canary` dist-tag from npm.',
            'Pinned action to `@v4`.',
            '// Add `@payload-config` to tsconfig.json `paths`',
            '// Check that `@payload-config` path is added to tsconfig',
        ):
            m = Mentions('org/payload')
            self.assertEqual(m.document(ok_doc, language='Markdown'), ok_doc)
            self.assertFalse(m.review_required, ok_doc)
        for hold_doc in (
            'See `@someone`.',
            'Add `@payload-config` annotation.',
            'Check `@canary` in the meeting.',
        ):
            m = Mentions('org/payload')
            m.document(hold_doc, language='Markdown')
            self.assertTrue(m.review_required, hold_doc)
        # Repo owner named `latest` must not bypass owner ambiguity review
        m_owner = Mentions('latest/framework')
        m_owner.document('See `@latest`.', language='Markdown')
        self.assertTrue(m_owner.review_required)
        # Addressed `@latest` or participant named `latest` must still be anonymized
        m_addr = Mentions('org/payload')
        self.assertIn('@ANON_USER_1', m_addr.document('Contact `@latest` for help.', language='Markdown'))
        m_part = Mentions('org/payload')
        m_part.participants = {'latest'}
        self.assertIn('@ANON_USER_1', m_part.document('See `@latest`.', participants={'latest'}))

    def test_jsdoc_fenced_code_blocks_close_cleanly_without_hiding_mentions(self):
        jsdoc = (
            'export type Config = {\n'
            '  /**\n'
            '   * @example\n'
            '   * ```ts\n'
            '   * const x = 1\n'
            '  ```\n'
            '   */\n'
            '  field?: string\n'
            '}\n'
        )
        m = Mentions('payloadcms/payload')
        self.assertEqual(m.code(jsdoc, 'TypeScript'), jsdoc)
        self.assertFalse(m.review_required)
        # Unclosed fence inside JSDoc with @handle inside the unclosed block must still require review
        unclosed_with_handle = jsdoc.replace('   * const x = 1\n  ```\n', '   * const x = "@someone"\n')
        m_bad = Mentions('payloadcms/payload')
        m_bad.code(unclosed_with_handle, 'TypeScript')
        self.assertTrue(m_bad.review_required)
        # Unclosed fence inside JSDoc with zero handles inside the unclosed region is benign
        unclosed_benign = jsdoc.replace('  ```\n', '')
        m_benign = Mentions('payloadcms/payload')
        m_benign.code(unclosed_benign, 'TypeScript')
        self.assertFalse(m_benign.review_required)
        # Real mention after closed JSDoc fence must still be anonymized
        with_contact = jsdoc.replace('   */', '   * Contact @alice for details.\n   */')
        m_contact = Mentions('payloadcms/payload')
        masked = m_contact.code(with_contact, 'TypeScript')
        self.assertNotIn('@alice', masked)
        self.assertIn('@ANON_USER_1', masked)
        # ASCII tilde divider in comment must not open an unclosed fence
        banner = '# ~~~~~~~~~~~~~~~~\n# @param x value\ndef f(x): pass\n'
        m_banner = Mentions('org/demo')
        m_banner.code(banner, 'Python')
        self.assertFalse(m_banner.review_required)

    def test_scss_and_css_at_rules_vs_comment_leaks(self):
        diff = "+@import '../../../../scss/styles';\n+\n+@layer payload-default {\n"
        m = Mentions('payloadcms/payload')
        m.patch('packages/ui/index.scss', diff)
        self.assertFalse(m.review_required)
        for bad_path, bad_diff in (
            ('style.scss', '+@layer base { // @alice'),
            ('style.scss', '+@import "https://cdn.example.com/@alice/x.css";'),
            ('style.scss', '+@someone {'),
        ):
            m_bad = Mentions('payloadcms/payload')
            m_bad.patch(bad_path, bad_diff)
            self.assertTrue(m_bad.review_required, (bad_path, bad_diff))

    def test_multiline_dotted_python_decorator_with_opening_args(self):
        diff = (
            '+@pytest.mark.parametrize("BLOCK_M, BLOCK_N", [(128, 128),\n'
            '+                                              (64, 64)])\n'
        )
        m = Mentions('triton-lang/triton')
        m.patch('python/test/test_core.py', diff)
        self.assertFalse(m.review_required)
        for bad_diff in (
            '+@person("BLOCK_M",\n',
            '+@pytest.mark.parametrize("user", ["@someone",\n',
            '+@pytest.mark.parametrize("x", [1,  # ask @someone\n',
        ):
            m_bad = Mentions('triton-lang/triton')
            m_bad.patch('python/test/test_core.py', bad_diff)
            self.assertTrue(m_bad.review_required, bad_diff)

    def test_mlir_symbols_and_code_tokens_vs_mentions(self):
        for path, diff in (
            ('test/op.mlir', '   tt.func @join_cat(%arg0: !tt.ptr<bf16>) {'),
            ('test_frontend.py', '+    %0 = tt.call @triton.std.sum(%cst) : (tensor<16xf32>) -> f32'),
            ('test_frontend.py', '+  tt.func private @triton.std._sum(%arg0: f32) -> f32 attributes {noinline = false} {'),
            ('access.spec.ts', "+        return req.user.email.endsWith('@admin.com')"),
            ('config.spec.ts', '+    expect(text).toMatch(/import.*from.*@payloadcms\\/db-mongodb/)'),
            ('init-next.ts', '+    packagesToInstall.push(`@payloadcms/db-${dbType}@latest`)'),
        ):
            m = Mentions('org/repo')
            m.patch(path, diff)
            self.assertFalse(m.review_required, (path, diff))
        for path, bad_diff in (
            ('test/op.mlir', '   tt.func @join_cat(%arg0: !tt.ptr<bf16>) { // @alice'),
            ('test_frontend.py', '+    msg = "Please call @alice(reviewer)"'),
            ('access.spec.ts', "+        return req.user.email.endsWith('@admin.com') // @alice"),
            ('access.spec.ts', '+        const s = "@alice. Ask immediately"'),
            ('config.spec.ts', '+    expect(text).toMatch(/import.*from.*@payloadcms\\/db-mongodb/) // @bob'),
            ('init-next.ts', '+    const msg = `Ask ${role} @latest`'),
        ):
            m_bad = Mentions('org/repo')
            m_bad.patch(path, bad_diff)
            self.assertTrue(m_bad.review_required, (path, bad_diff))


if __name__ == '__main__':
    unittest.main()
