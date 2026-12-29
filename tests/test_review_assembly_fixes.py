"""Offline reproductions for public paths, scratch placement and mask semantics."""
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from datacollect import errors, repo_checks
from datacollect import assembly, delivery, reference
from datacollect.text import _utf8_size
from tests.assembly_fixtures import material, row_for
from tests.test_machine_checks import evaluate


@patch.dict(os.environ, DATACOLLECT_MODE='dev', DATACOLLECT_GROUPED='0')
@patch('datacollect.reference.checks', return_value=None)
class AssemblyReviewTests(unittest.TestCase):
    def setUp(self):
        root = self.enterContext(TemporaryDirectory())
        self.enterContext(patch.dict(os.environ, DATACOLLECT_WORK_ROOT=root))

    def test_pr_skipped_post_file_without_patch_rejects_private_path(self, _gate):
        # Private-path asset omissions are anonymized rather than failing the PR
        # when the PR inventory is otherwise consistent.
        data = material('pr')
        private = 'assets/alice@example.org.png'
        data['files'].append(dict(path=private, size=5, why='asset'))
        data['commits'][0]['patches'].append(dict(path=private, status='added', why='asset'))
        text, note = assembly.build_parsed(row_for(data), data)
        self.assertNotIn('alice@example.org', text + json.dumps(note))
        self.assertTrue(any(str(entry.get('path', '')).startswith('ANON_OMITTED_PATH_')
                            for entry in note['assembly']['omitted_parts']))

    def test_technical_skipped_pr_path_keeps_original_omission(self, _gate):
        data = material('pr')
        path = 'assets/icon@2x.png'
        data['files'].append(dict(path=path, size=5, why='asset'))
        data['commits'][0]['patches'].append(dict(path=path, status='added', why='asset'))
        _, note = assembly.build_parsed(row_for(data), data)
        self.assertIn(dict(role='post-file', path=path, why='asset'), note['assembly']['omitted_parts'])

    def test_pr_original_omission_is_checked_before_metadata_masking(self, _gate):
        # Omitted private asset paths are anonymized to ANON_OMITTED_PATH_N
        # before metadata output so no personal email leaks into omitted_parts.
        data = material('pr')
        data['omitted_parts'] = [dict(role='asset', path='assets/alice@example.org.png', why='asset')]
        text, note = assembly.build_parsed(row_for(data), data)
        self.assertNotIn('alice@example.org', text + json.dumps(note))
        self.assertTrue(any(str(entry.get('path', '')).startswith('ANON_OMITTED_PATH_')
                            for entry in note['assembly']['omitted_parts']))

    def test_private_license_and_referenced_key_omission_are_rejected(self, _gate):
        private = 'native/alice@example.org.py'
        for mode in ('license', 'manifest', 'resolved_license', 'key_context'):
            with self.subTest(mode=mode):
                data = material(text='from importlib import import_module\n')
                data['files'].append(dict(path=private, size=5, why='unsupported'))
                if mode == 'license':
                    data['licenses'] = [dict(path=private)]
                elif mode == 'manifest':
                    data['license_manifests'] = [dict(path=private)]
                elif mode == 'resolved_license':
                    data['licenses'] = [dict(path='LICENSE', resolved=dict(path=private))]
                else:
                    data['files'][0].update(text=f'open("{private}")\n', size=len(f'open("{private}")\n'))
                    # A referenced unknown source is not a benign asset omission.
                    with self.assertRaises(errors.AssemblyRejected) as raised:
                        assembly.build_parsed(row_for(data), data)
                    self.assertEqual(raised.exception.reason_code, 'private_file_path')
                    continue
                with self.assertRaises(errors.AssemblyRejected) as raised:
                    assembly.build_parsed(row_for(data), data)
                self.assertEqual(raised.exception.reason_code, 'private_file_path')

    def test_spool_and_render_files_use_work_root_and_cleanup_on_failure(self, _gate):
        temporary_file, temporary_directory = assembly.tempfile.TemporaryFile, assembly.tempfile.TemporaryDirectory
        for fail in (False, True):
            with self.subTest(fail=fail), TemporaryDirectory() as root:
                work = Path(root).resolve() / 'configured' / 'native'
                parents, streams = [], []

                def directory(**kwargs):
                    parents.append(Path(kwargs['dir']))
                    return temporary_directory(**kwargs)

                def stream(**kwargs):
                    parents.append(Path(kwargs['dir']))
                    handle = temporary_file(**kwargs)
                    streams.append(handle)
                    return handle

                source = material()
                def render(files, parts, mentions, **kwargs):
                    yield 'native code'
                    raise OSError('failed render')

                with patch.dict(os.environ, DATACOLLECT_WORK_ROOT=str(work)):
                    expected = assembly._build_material(row_for(source), source)
                with patch.dict(os.environ, DATACOLLECT_WORK_ROOT=str(work)), \
                        patch.object(assembly.tempfile, 'TemporaryFile', side_effect=stream), \
                        patch.object(assembly.tempfile, 'TemporaryDirectory', side_effect=directory):
                    if fail:
                        with patch.object(assembly, '_file_lines', side_effect=render):
                            with self.assertRaisesRegex(OSError, 'failed render'):
                                assembly.build_parsed(row_for(source), source)
                    else:
                        actual = assembly.build_parsed(row_for(source), source)
                        self.assertEqual(actual, expected)
                self.assertEqual(parents, [work / 'assembly-staging'] * 2)
                self.assertTrue(all(handle.closed for handle in streams))
                self.assertEqual(list((work / 'assembly-staging').iterdir()), [])

    def test_same_repo_monitor_uses_work_root_and_cleans_after_error(self, _gate):
        with TemporaryDirectory() as root, patch.dict(os.environ, DATACOLLECT_WORK_ROOT=root):
            directory = None
            with self.assertRaisesRegex(OSError, 'failed audit'):
                with delivery.SameRepoPRMonitor() as monitor:
                    directory = monitor.directory
                    self.assertEqual(directory.parent, Path(root).resolve() / 'delivery-staging')
                    monitor.add(dict(id='fixture', text='native text',
                                     meta=dict(source='GitHub PR: org/demo#1')), 1, 1)
                    self.assertTrue(any(directory.iterdir()))
                    raise OSError('failed audit')
            self.assertFalse(directory.exists())
            self.assertEqual(list((Path(root) / 'delivery-staging').iterdir()), [])

    def test_mask_observation_does_not_block_but_semantic_review_does(self, _gate):
        for semantic in (False, True):
            def annotate(body, note):
                note['reference_mask_review_required'] = True
                note['reference_mask_semantic_review_required'] = semantic
                return body
            with self.subTest(semantic=semantic):
                result = evaluate(kind='pr', mutate=annotate)
                self.assertEqual('redaction_semantic_risk' in result['reasons'], semantic)
                if semantic:
                    self.assertIn('reference_mask_semantic_review_required',
                                  result['diagnostics']['redaction_semantic_risk'])

    def test_reference_mask_contexts_preserve_existing_review_contract(self, _gate):
        gate = SimpleNamespace(C=SimpleNamespace(clean=lambda value: value,
                                                neutralize_ctrl=lambda value: value))
        fixtures = [('const legacy_contact = 1;', 'JavaScript', 'js', 'code', True),
                    ('const value = "legacy_contact";', 'JavaScript', 'js', 'string', True),
                    ('// legacy_contact', 'JavaScript', 'js', 'comment', False),
                    ('legacy_contact', 'Markdown', None, 'prose', False),
                    ('+legacy_contact', 'Diff', 'diff', 'uncertain', True)]
        for body, language, fence, context, required in fixtures:
            with self.subTest(context=context), patch.object(reference, 'checks', return_value=gate), \
                    patch.object(reference, 'mask', side_effect=lambda value, *_args, **_kwargs:
                                 value.replace('legacy_contact', 'masked_contact')):
                _, note = assembly._anonymize_parts([
                    assembly._AnonymizationPart(body, language, fence)], {})
            self.assertEqual(note['anonymization_events'][0]['context'], context)
            self.assertEqual(note['reference_mask_semantic_review_required'], required)


ROOT = Path(__file__).resolve().parents[1]
PACK, TOKENIZER = ROOT / 'request/pr_pack', ROOT / 'work/models/qwen2.5.json'


@unittest.skipUnless((PACK / 'pipeline/gate.py').is_file() and TOKENIZER.is_file(), 'local customer checks')
@patch.dict(os.environ, DATACOLLECT_MODE='dev', DATACOLLECT_GROUPED='0',
            DATACOLLECT_REFERENCE_PACK=str(PACK), QWEN_TOKENIZER=str(TOKENIZER))
class ReferencePublicPathTests(unittest.TestCase):
    def test_private_repo_omission_is_anonymous_with_and_without_reference(self):
        data = material(text=''.join(f'def compute_{i}(values):\n    return values[{i} % len(values)]\n'
                                    for i in range(1200)))
        private = 'docs/alice@example.org'
        data['files'].append(dict(path=private, size=5, why='asset'))
        gate = reference.checks()
        for enabled in (False, True):
            with self.subTest(reference=enabled), TemporaryDirectory() as work, \
                    patch.dict(os.environ, DATACOLLECT_WORK_ROOT=work), \
                    patch.object(reference, 'checks', return_value=gate if enabled else None):
                text, note = assembly.build_parsed(row_for(data), data)
            self.assertNotIn(private, text + json.dumps(note))
            self.assertEqual(note['assembly']['omitted_parts'], ['ANON_OMITTED_PATH_2'])
            self.assertEqual(note['anonymized_omitted_paths'][0]['pii_categories'], ['email'])


class ReferenceReservationMemoryTests(unittest.TestCase):
    def test_large_unicode_record_counts_whole_and_sections_in_chunks(self):
        class BoundedEncoding(str):
            def encode(self, *args, **kwargs):
                raise AssertionError('full body encoding')

        text = BoundedEncoding('## 文件: a.py\n' + '汉🙂' * (1 << 19) + '\n## 文件: b.py\n乙\n')
        gate = Mock()
        gate.Q.density_shape_reject.return_value = ''
        gate.Q.record_reject.return_value = ''
        gate.LANGS.is_known.return_value = True
        record = dict(text=text, meta=dict(primary_language='Python', assembly=dict(method='repo-level')))
        with patch.object(repo_checks, 'collection_issues', return_value=[]), \
                patch.object(repo_checks, 'record_issues', return_value=[]) as corrected, \
                patch('datacollect.text._utf8_size', wraps=_utf8_size) as size:
            self.assertEqual(repo_checks.reservation_issues(gate, record), [])
        self.assertEqual(corrected.call_args.args[4], len(str(text).encode('utf-8')))
        self.assertEqual(gate.Q.density_shape_reject.call_args.args[1],
                         [len(('\n' + '汉🙂' * (1 << 19) + '\n').encode()), len('\n乙\n'.encode())])
        self.assertEqual(size.call_count, 3)


if __name__ == '__main__':
    unittest.main()
