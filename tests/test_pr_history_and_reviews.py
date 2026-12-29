"""Offline PR quality and restored native review/template evidence boundaries."""
import copy
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

from datacollect import pr_checks
from datacollect import assembly, reference, sample
from tests.assembly_fixtures import material, row_for


def diff(path, before, after):
    return (f'diff --git a/{path} b/{path}\n--- a/{path}\n+++ b/{path}\n'
            '@@ -1 +1 @@\n-' + before + '\n+' + after + '\n')


def history_record(extra_path='package.json', before='"version": "1.0.0",',
                   after='"version": "1.1.0",', discussion=''):
    history = 'Release notes with real upstream descriptions.\n' * 1500
    manifest = json.dumps({'version': '1.1.0', 'dependencies': {'parser': '1.1.0'}})
    patches = [diff('History.md', 'Previous release', 'New release')]
    patches += [diff(extra_path, before, after)]
    files = {'History.md': history, extra_path: manifest if extra_path == 'package.json' else after}
    body = '# PR: org/demo#1\n## 变更说明\n' + discussion + '\n## 变更轮次\n```diff\n'
    body += '\n'.join(patches) + '\n```\n## 变更后的文件\n'
    parts = []
    for path, text in files.items():
        body += '### ' + path + '\n```text\n' + text + '\n```\n'
        parts.append({'role': 'post-file', 'path': path})
    return {'text': body, 'meta': {'assembly': {'method': 'pull-request', 'parts': parts}}}


class HistoryEvidenceTests(TestCase):
    def test_history_share_does_not_override_real_engineering(self):
        for path, before, after in [('src/cache.py', 'return cached', 'return refresh()'),
                                    ('tests/test_cache.py', 'assert old', 'assert fresh'),
                                    ('Makefile', '\tpython old.py', '\tpython new.py')]:
            with self.subTest(path=path):
                e = pr_checks.pr_history_evidence(history_record(path, before, after))
                self.assertGreaterEqual(e['history_char_share'], .85)
                self.assertFalse(e['rejected'])
                self.assertIn(path, e['substantive_paths'])

    def test_discussion_and_release_title_do_not_create_engineering_diff(self):
        for discussion in ['', 'Security fix discussed in depth.\n' * 20]:
            e = pr_checks.pr_history_evidence(history_record(discussion=discussion))
            self.assertTrue(e['rejected'])
            self.assertEqual(e['substantive_paths'], [])

    def test_final_body_denominator_and_repo_exclusion(self):
        record = history_record(discussion='Technical discussion with bounded evidence.\n' * 2000)
        e = pr_checks.pr_history_evidence(record)
        self.assertLess(e['history_char_share'], .85)
        self.assertFalse(e['rejected'])
        self.assertEqual(e['body_bytes'], len(record['text'].encode()))
        self.assertEqual(e['body_chars'], len(record['text']))
        record['meta']['assembly']['method'] = 'repo-level'
        self.assertIsNone(pr_checks.pr_history_evidence(record))

    def test_multiple_history_documents_are_not_combined_for_the_threshold(self):
        record = history_record()
        history = 'Release notes with real upstream descriptions.\n' * 1500
        record['text'] = record['text'].replace('\n```\n## 变更后的文件',
            '\n' + diff('Changelog.md', 'Previous release', 'New release') + '```\n## 变更后的文件', 1)
        record['text'] += '### Changelog.md\n```text\n' + history + '\n```\n'
        record['meta']['assembly']['parts'].append({'role': 'post-file', 'path': 'Changelog.md'})
        e = pr_checks.pr_history_evidence(record)
        self.assertGreater(e['history_byte_share'], .85)  # Retained aggregate byte diagnostic.
        self.assertLess(e['history_char_share'], .85)
        self.assertEqual(e['history_max_chars'], max(e['history_char_counts'].values()))
        self.assertFalse(e['rejected'])

    @staticmethod
    def replace_history(record, value):
        _, begin, end, _ = next(span for span in reference.finished_source_spans(record)
                                 if span[0] == 'History.md')
        old = record['text'][begin:end].rstrip('\n')
        record['text'] = record['text'][:begin] + value + record['text'][begin + len(old):]

    def test_multibyte_history_does_not_turn_bytes_into_a_character_rejection(self):
        record = history_record()
        e = pr_checks.pr_history_evidence(record)
        outside_chars = e['body_chars'] - e['history_max_chars']
        self.replace_history(record, '汉' * (outside_chars * 3))
        with patch.object(pr_checks, '_pr_source_change', side_effect=AssertionError('below character threshold')):
            e = pr_checks.pr_history_evidence(record)
        self.assertLess(e['history_char_share'], .85)
        self.assertGreater(e['history_byte_share'], .85)
        self.assertFalse(e['rejected'])

    def test_multibyte_nonhistory_body_does_not_hide_character_dominance(self):
        record = history_record(discussion='汉' * 1000)
        e = pr_checks.pr_history_evidence(record)
        outside_chars = e['body_chars'] - e['history_max_chars']
        self.replace_history(record, 'A' * (outside_chars * 6))
        e = pr_checks.pr_history_evidence(record)
        self.assertGreaterEqual(e['history_char_share'], .85)
        self.assertLess(e['history_byte_share'], .85)
        self.assertTrue(e['rejected'])

    def test_single_document_character_threshold_has_an_exact_integer_boundary(self):
        original = history_record()
        e = pr_checks.pr_history_evidence(original)
        outside_chars = e['body_chars'] - e['history_max_chars']
        padding = -outside_chars % 3
        original['text'] += ' ' * padding
        at_threshold = (outside_chars + padding) // 3 * 17
        for delta, rejected in [(-1, False), (0, True), (1, True)]:
            with self.subTest(delta=delta):
                record = copy.deepcopy(original)
                self.replace_history(record, 'A' * (at_threshold + delta))
                e = pr_checks.pr_history_evidence(record)
                self.assertEqual(e['history_max_chars'], at_threshold + delta)
                self.assertEqual(e['history_max_path'], 'History.md')
                self.assertEqual(e['rejected'], rejected)
                if delta == 0:
                    self.assertEqual(e['history_max_chars'] * 100, e['body_chars'] * 85)

    def test_history_filename_and_quoted_history_like_literals_are_not_evidence(self):
        for path in ['src/history.py', 'src/history.ts', 'src/news.go', 'src/changes.js']:
            record = history_record(path, 'return 1', 'return 2')
            self.assertFalse(pr_checks.pr_history_evidence(record)['rejected'])
            self.assertFalse(pr_checks._release_note_diff(path, diff(path, '1.0.0', '1.1.0')))
        record = history_record()
        record['text'] = record['text'].replace('### History.md', '### Data.md')
        self.assertFalse(pr_checks.pr_history_evidence(record)['rejected'])

    def test_unparsed_patch_headers_or_incomplete_manifest_are_not_a_subset_verdict(self):
        record = history_record()
        record['text'] = record['text'].replace('diff --git a/package.json b/package.json',
                                               'diff --git "a/native file.py" "b/native file.py"')
        evidence = pr_checks.pr_history_evidence(record)
        self.assertTrue(evidence['unparsed_patch'])
        self.assertFalse(evidence['rejected'])
        record = history_record()
        record['meta']['assembly']['parts'].append({'role': 'patch', 'path': 'a' * 40, 'n': 3})
        self.assertTrue(pr_checks.pr_history_evidence(record)['unparsed_patch'])
        self.assertFalse(pr_checks.pr_history_evidence(record)['rejected'])

    def test_static_metadata_and_prose_do_not_create_source_changes(self):
        for path, before, after in [('config.yaml', 'timeout: 1', 'timeout: 2'),
                                    ('package.json', '"engines": "1.0.0",', '"engines": "1.1.0",'),
                                    ('README.md', 'Previous behavior', 'New behavior')]:
            with self.subTest(path=path):
                self.assertTrue(pr_checks.pr_history_evidence(history_record(path, before, after))['rejected'])

    def test_changed_inline_commands_and_unknown_formats_remain_source(self):
        for path, before, after in [('package.json', '"build": "node old.js",', '"build": "node new.js",'),
                                    ('config.yaml', 'run: python old.py', 'run: python new.py'),
                                    ('README.md', '    assert old', '    assert new'),
                                    ('config.unknown', 'old', 'new')]:
            with self.subTest(path=path):
                self.assertFalse(pr_checks.pr_history_evidence(history_record(path, before, after))['rejected'])

    def test_unchanged_script_context_does_not_invent_a_script_change(self):
        body = json.dumps({'scripts': {'build': 'node build.js'}, 'engines': {'node': '>= 18'}})
        patch = ('@@ -1,6 +1,6 @@\n "scripts": {\n   "build": "node build.js"\n },\n "engines": {\n-  "node": ">= 4"\n+  "node": ">= 18"\n }\n')
        self.assertFalse(pr_checks._embedded_pr_code(patch, body))
        self.assertTrue(pr_checks._embedded_pr_code('@@ -1 +1 @@\n run: |\n-  ./old-build\n+  ./new-build\n', 'run: |\n  ./new-build'))

    def test_normal_prs_skip_static_format_parsing(self):
        with patch.object(pr_checks, '_pr_source_change', side_effect=AssertionError('unexpected source scan')):
            record = history_record(discussion='Ordinary body.\n' * 10000)
            self.assertFalse(pr_checks.pr_history_evidence(record)['rejected'])
            record = history_record()
            record['text'] = record['text'].replace('### History.md', '### Release-guide.md')
            self.assertFalse(pr_checks.pr_history_evidence(record)['rejected'])

    def test_executable_mode_and_rename_changes_are_substantive(self):
        for metadata in ['old mode 100644\nnew mode 100755\n',
                         'rename from scripts/old.sh\nrename to scripts/new.sh\n']:
            record = history_record('scripts/new.sh', 'run()', 'run()')
            record['text'] = record['text'].replace('--- a/scripts/new.sh', metadata + '--- a/scripts/new.sh')
            self.assertFalse(pr_checks.pr_history_evidence(record)['rejected'])

    @patch('datacollect.sample._pr')
    def test_shared_validation_recomputes_history_from_body(self, _pr):
        record = history_record()
        record['meta']['assembly']['description'] = 'Native PR'
        record['meta']['is_truncated'] = False
        with self.assertRaisesRegex(ValueError, 'history_without_engineering_change'):
            sample.validate_assembly(record['meta'], record['text'])


@patch.dict(os.environ, DATACOLLECT_MODE='dev', DATACOLLECT_GROUPED='0')
@patch('datacollect.reference.checks', return_value=None)
class ReviewStateTests(TestCase):
    def setUp(self):
        self.enterContext(patch.dict(os.environ, DATACOLLECT_WORK_ROOT=self.enterContext(TemporaryDirectory())))

    def test_empty_reviews_keep_real_state_once_in_their_round_or_general_discussion(self, _gate):
        data = material('pr')
        for index, state in enumerate(['APPROVED', 'CHANGES_REQUESTED', 'COMMENTED', 'DISMISSED']):
            data['reviews'].append(dict(id=f'review-{index}', body='', author='reviewer',
                                        created_at=f'2020-01-01T0{index}:00:00Z', state=state,
                                        commit={'oid': data['sha'] if index < 2 else 'b' * 40}))
        text, _ = assembly.build_parsed(row_for(data), data)
        for state in ['APPROVED', 'CHANGES_REQUESTED', 'COMMENTED', 'DISMISSED']:
            self.assertEqual(text.count('（评审结论：' + state + '）'), 1)
        self.assertLess(text.index('（评审结论：COMMENTED）'), text.index('## 变更轮次'))
        self.assertGreater(text.index('（评审结论：APPROVED）'), text.index('#### 本轮评审'))
        self.assertNotIn('reviewer', text)

    def test_unknown_states_and_non_review_comments_do_not_manufacture_conclusions(self, _gate):
        data = material('pr')
        data['reviews'] = [dict(id='pending', body='', state='PENDING', author='reviewer',
                                created_at='2020-01-01', commit={'oid': data['sha']})]
        data['comments'] = [dict(id='comment', body='', state='APPROVED', _review_state='APPROVED',
                                 author='reviewer', created_at='2020-01-01')]
        text, _ = assembly.build_parsed(row_for(data), data)
        self.assertNotIn('评审结论', text)

    def test_nonempty_review_keeps_body_without_duplicate_conclusion(self, _gate):
        data = material('pr')
        data['reviews'] = [dict(id='review', body='The cache key handles this case.', state='APPROVED',
                                author='reviewer', created_at='2020-01-01', commit={'oid': data['sha']})]
        text, _ = assembly.build_parsed(row_for(data), data)
        self.assertEqual(text.count('The cache key handles this case.'), 1)
        self.assertNotIn('评审结论', text)
        data['reviews'].append(copy.deepcopy(data['reviews'][0]))
        with self.assertRaisesRegex(ValueError, 'Duplicate PR comment or review'):
            assembly.build_parsed(row_for(data), data)


class TemplateContextTests(TestCase):
    def test_testsuite_uses_same_scope_render_and_assertions(self):
        body = ('class TemplateTests:\n    def test_render(self):\n'
                '        value = render_template_string("{{ config }}")\n'
                '        self.assert_equal(value, "ok")\n')
        changed = pr_checks._native_placeholder_scan(body, 'package/testsuite/templating.py')
        self.assertIn('[[ config ]]', changed)
        self.assertEqual(pr_checks._native_placeholder_scan(body, 'package/templating.py'), body)
        for candidate in [body.replace('self.assert_equal(value, "ok")', 'print(value)'),
                          body.replace('render_template_string', 'unknown_render')]:
            self.assertEqual(pr_checks._native_placeholder_scan(candidate, 'package/testsuite/templating.py'), candidate)
        unrelated = body + '\nWALL = "{{ missing }}"\n'
        self.assertIn('WALL = "{{ missing }}"', pr_checks._native_placeholder_scan(unrelated, 'tests/template.py'))

    def test_comment_placeholder_wall_is_not_template_source(self):
        body = '# {{ missing }}\n' * 20
        self.assertEqual(pr_checks._native_placeholder_scan(body, 'package/testsuite/templating.py'), body)
