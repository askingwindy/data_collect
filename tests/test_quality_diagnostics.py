"""Focused quality and disk-backed material regressions; never a production run."""
import json
import os
import unittest
from unittest.mock import patch
from types import SimpleNamespace

from datacollect import errors
from datacollect import assembly
from datacollect.repo_checks import repository_evidence
from datacollect.pr_checks import _residual_mentions, _scope
from datacollect.source_filter import Mentions
from tests.assembly_fixtures import material, row_for
from tests.test_machine_checks import MIT, PIN, evaluate


class CountedRecord(dict):
    def __init__(self, path, body):
        super().__init__(path=path)
        self.body, self.body_reads = body, 0

    def get(self, key, default=None):
        if key == 'text':
            self.body_reads += 1
            return self.body
        return super().get(key, default)


@patch.dict(os.environ, DATACOLLECT_MODE='dev', DATACOLLECT_GROUPED='0')
@patch('datacollect.reference.checks', return_value=None)
class QualityDiagnostics(unittest.TestCase):
    def test_ignored_private_path_has_original_ordinal_and_collision_free_public_alias(self, _gate):
        data = material()
        private = 'assets/alice@example.org.png'
        data['files'].extend([dict(path=private, size=5, why='asset'),
                              dict(path='ANON_OMITTED_PATH_3', text='native', size=6)])
        text, note = assembly.build_parsed(row_for(data), data)
        self.assertNotIn(private, text + json.dumps(note))
        entry = note['anonymized_omitted_paths'][0]
        self.assertEqual(entry['source_file_index'], 3)
        self.assertEqual(entry['public_path'], '_ANON_OMITTED_PATH_3')
        self.assertIn(entry['public_path'], note['assembly']['omitted_parts'])
        self.assertEqual(note['assembly']['asset_bytes'], 5)

    def test_retained_and_pr_private_paths_are_content_rejections(self, _gate):
        # A repo whose ONLY file has a private path ends up with no eligible files (AssemblyRejected).
        data = material('repo')
        data['files'][0]['path'] = 'src/alice@example.org.py'
        with self.assertRaises(errors.AssemblyRejected):
            assembly.build_parsed(row_for(data), data)
        # When other valid files exist, the single private-path file is skipped & anonymized.
        multi = material('repo')
        multi['files'].append(dict(path='tests/alice@example.org.py', text='x = 1\n', size=6))
        text, note = assembly.build_parsed(row_for(multi), multi)
        self.assertNotIn('alice@example.org', text + json.dumps(note))
        # A license file with a private path remains strictly rejected.
        data = material()
        path = 'vendor/alice@example.org/LICENSE'
        data['files'].append(dict(path=path, text='License material.', size=17))
        data['licenses'] = [dict(path=path, text='License material.')]
        with self.assertRaises(errors.AssemblyRejected) as raised:
            assembly.build_parsed(row_for(data), data)
        self.assertEqual(raised.exception.reason_code, 'private_file_path')
        self.assertNotIn('alice', json.dumps(raised.exception.diagnostics))

    def test_residual_privacy_and_noise_preserve_safe_categories(self, _gate):
        data = material()
        with patch('datacollect.repo_checks.find_pii_candidates', side_effect=lambda text:
                   {'email'} if text.startswith('# 仓库:') else set()):
            with self.assertRaises(errors.AssemblyRejected) as raised:
                assembly.build_parsed(row_for(data), data)
        self.assertEqual(raised.exception.reason_code, 'privacy_signal')
        self.assertEqual(raised.exception.diagnostics['privacy_signal']['pii_categories'], ['email'])
        with patch('datacollect.repo_checks.measure_cleaning_status', return_value=dict(
                denoised=False, format_normalized=True)), patch(
                'datacollect.repo_checks.residual_noise', return_value={'image_placeholder_heavy': 3}):
            with self.assertRaises(errors.AssemblyRejected) as raised:
                assembly.build_parsed(row_for(data), data)
        self.assertEqual(raised.exception.diagnostics['residual_noise'], {'image_placeholder_heavy': 3})

    def test_irrecoverable_profile_mismatch_is_held_after_masking(self, _gate):
        mentions = Mentions('org/demo')
        cleaned = mentions.document('[@alice](https://github.com/bob)')
        self.assertNotIn('@alice', cleaned)
        note = dict(document_spans=[[0, len(cleaned)]],
                    unresolved_identity_reviews=sorted(mentions.unresolved_identity_reviews))
        self.assertTrue(_residual_mentions(cleaned, note, 'org/demo', ['Markdown']))
        matched = Mentions('org/demo')
        matched.document('[@alice](https://github.com/alice)')
        self.assertEqual(matched.unresolved_identity_reviews, set())

    def test_markdown_diff_examples_are_not_native_patch_spans(self, _gate):
        text = '```diff\n+@syntax\n```\n'
        note = dict(document_spans=[[0, len(text)]], patch_spans=[])
        with patch.object(Mentions, 'document', side_effect=lambda value, **_: value), patch.object(
                Mentions, 'patch', side_effect=AssertionError('example is not a native patch')):
            self.assertFalse(_residual_mentions(text, note, 'org/demo', ['Markdown']))
        patch_text = '@@ -0 +1 @@\n+# Ask @alice\n'
        note = dict(patch_spans=[[0, len(patch_text)]], patch_source_paths=['a.py'])
        self.assertTrue(_residual_mentions(patch_text, note, 'org/demo', []))
        doc = 'Example:\n```diff\n+@syntax\n```'
        text, rendered_note = assembly._anonymize_parts([
            assembly._AnonymizationPart(doc, 'Markdown', 'md'),
            assembly._AnonymizationPart(patch_text, fence='diff', source_path='a.py')], {})
        self.assertEqual(len(rendered_note['patch_spans']), 1)
        begin, end = rendered_note['patch_spans'][0]
        self.assertEqual(text[begin:end], patch_text.rstrip('\n'))
        self.assertEqual(rendered_note['patch_source_paths'], ['a.py'])

    def test_code_rescan_receives_the_source_path(self, _gate):
        body = 'const answer = 1;\n'
        note = dict(code_spans=[[0, len(body), 'JavaScript']], code_source_paths=['src/main.js'])
        with patch.object(Mentions, 'code', return_value=body) as probe:
            self.assertFalse(_residual_mentions(body, note, 'org/demo', []))
        probe.assert_called_once_with(body, 'JavaScript', path='src/main.js')

    def test_reference_only_mask_in_executable_string_needs_semantic_review(self, _gate):
        gate = SimpleNamespace(C=SimpleNamespace(clean=lambda value: value,
                                                neutralize_ctrl=lambda value: value))
        for body, required in (('const value = "legacy_contact";', True),
                               ('// legacy_contact', False)):
            with patch('datacollect.reference.checks', return_value=gate), patch(
                    'datacollect.reference.mask', side_effect=lambda value, *_args, **_kwargs:
                    value.replace('legacy_contact', 'masked_contact')):
                _, note = assembly._anonymize_parts([
                    assembly._AnonymizationPart(body, 'JavaScript', 'js')], {})
            self.assertEqual(note['reference_mask_semantic_review_required'], required)

    def test_language_inventory_reads_only_unknown_or_ambiguous_bodies(self, _gate):
        plain = CountedRecord('src/main.py', 'print(1)\n')
        header = CountedRecord('src/main.h', 'namespace demo { class Node {}; }\n')
        self.assertTrue(repository_evidence([plain, header])['passed'])
        self.assertEqual(plain.body_reads, 0)
        self.assertEqual(header.body_reads, 1)
        Mentions('org/demo').learn_sources(dict(files=[plain]))
        self.assertEqual(plain.body_reads, 1)

    def test_license_scope_early_returns_have_safe_reasons(self, _gate):
        row = dict(expected_bytes=1, project='org/demo')
        proof = dict(received_bytes=1, sha=PIN, license_path='LICENSE',
                     license_paths=['LICENSE', 'docs/license.rst'])
        root = dict(path='LICENSE', text=MIT.decode())
        data = dict(project='org/demo', sha=PIN, licenses=[root, dict(path='docs/license.rst')])
        diagnostics = []
        self.assertEqual(_scope(row, MIT, data, {'docs/a.py'}, proof, None, {}, {}, diagnostics), 'multiple')
        self.assertEqual(diagnostics, [dict(reason='unresolved_license_body', path='docs/license.rst')])
        data['licenses'][1]['text'] = MIT.decode()
        self.assertEqual(_scope(row, MIT, data, {'docs/a.py'}, proof, None, {}), 'root')
        data['commits'] = [dict(patches=[dict(path='docs/license.rst', before='a', after='b')])]
        diagnostics = []
        self.assertEqual(_scope(row, MIT, data, {'docs/a.py'}, proof, None, {}, {}, diagnostics), 'multiple')
        self.assertEqual(diagnostics[0]['reason'], 'patch_touched_license')

    def test_root_scancode_unavailability_is_visible_in_summary(self, _gate):
        unavailable = dict(status='unavailable', reason='scancode_socket_unavailable',
                           expression=None, evaluation=None)
        with patch('datacollect.repo_checks.scan_license', return_value=unavailable):
            result = evaluate(rights=b'Unrecognized but unrestricted license material.\n')
        diagnostic = result['diagnostics']['scancode_unavailable']
        self.assertEqual(diagnostic['count'], 1)
        self.assertEqual(diagnostic['items'][0]['scope'], 'root')
        with patch('datacollect.repo_checks.scan_component', return_value=unavailable):
            result = evaluate(extra_licenses=[dict(path='src/COPYING', text='Unrecognized grant material.')])
        diagnostic = result['diagnostics']['scancode_unavailable']
        self.assertEqual(diagnostic['count'], 1)
        self.assertEqual(diagnostic['items'][0]['scope'], 'component')
