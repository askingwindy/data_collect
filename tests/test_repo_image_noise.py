"""Offline repo-image boundaries across preparation, export and finished packages."""
import hashlib
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

from datacollect import errors, repo_checks
from datacollect import assembly, cleaning, delivery, pipeline, reference
from datacollect.sample import validate_sample
from datacollect.verify_package import verify_directory
from tests.assembly_fixtures import material, row_for
from tests.test_verify_package import _make_repo_record, _write_customer_package

ROOT = Path(__file__).resolve().parents[1]
PACK = ROOT / 'request/pr_pack'
TOKENIZER = ROOT / 'work/models/qwen2.5.json'


def image_body(count=21, chars=84000, fill='a'):
    images = '# ![diagram](diagram.svg)\n' * count
    return images + fill * (chars - len(images) - 1) + '\n'


class RepoImageNoiseTests(unittest.TestCase):
    def test_character_density_equal_boundary_and_multibyte(self):
        meta = dict(primary_language='Python', assembly=dict(method='repo-level'))
        for fill in ('a', '甲'):
            for chars, expected in ((84000, 0), (83999, 21), (87999, 0)):
                with self.subTest(fill=fill, chars=chars):
                    text = image_body(chars=chars, fill=fill)
                    self.assertEqual(len(text), chars)
                    self.assertEqual(repo_checks.image_placeholder_heavy(text, meta), expected)
                    self.assertEqual(repo_checks.measure_cleaning_status(meta, text, deduplicated=True)['denoised'],
                                     not expected)
        self.assertEqual(repo_checks.image_placeholder_heavy(image_body(1, 100), meta), 0)
        self.assertEqual(repo_checks.image_placeholder_heavy(image_body(2, 100), meta), 2)
        self.assertIn('trailing_space', repo_checks.residual_noise('bad  \n', meta=meta))

    def test_missing_method_and_default_pr_preserve_existing_behavior(self):
        text = image_body(chars=1000)
        for meta in ({}, dict(assembly={}), dict(assembly=None),
                     dict(assembly=dict(method='pull-request'))):
            self.assertEqual(repo_checks.image_placeholder_heavy(text, meta), 0)
            self.assertTrue(repo_checks.measure_cleaning_status(meta, text, deduplicated=True)['denoised'])

    def test_independent_package_recounts_images_instead_of_trusting_status(self):
        for chars, rejected in ((84000, False), (83999, True)):
            for fill in ('a', '甲'):
                with self.subTest(chars=chars, fill=fill), TemporaryDirectory() as tmp:
                    record = _make_repo_record()
                    # Keep the real wrapper, and choose the whole final body's length.
                    prefix, suffix = record['text'].split('def f():', 1)[0], '\n```\n'
                    record['text'] = prefix + image_body(chars=chars-len(prefix)-len(suffix), fill=fill) + suffix
                    record['id'] = hashlib.sha256(record['text'].encode()).hexdigest()
                    pkg = _write_customer_package(tmp, [record])
                    gate, _ = verify_directory(pkg, recount_sample=0, max_lang_share=1)
                    failures = [f for f in gate.failed if f[1] == 'Repo 图片占位密度']
                    self.assertEqual(bool(failures), rejected)

    def test_damaged_assembly_reports_failure_without_trusting_repo_exception(self):
        for value in ('repo-level', ['repo-level'], 1):
            with self.subTest(assembly=value), TemporaryDirectory() as tmp:
                record = _make_repo_record()
                record['meta']['assembly'] = value
                pkg = _write_customer_package(tmp, [record])
                gate, _ = verify_directory(pkg, recount_sample=0, max_lang_share=1)
                self.assertTrue(any('assembly' in f[1] for f in gate.failed))


@unittest.skipUnless((PACK/'pipeline/gate.py').is_file() and TOKENIZER.is_file(), 'local customer checks')
@patch.dict(os.environ, DATACOLLECT_REFERENCE_PACK=str(PACK), QWEN_TOKENIZER=str(TOKENIZER))
class ReferenceRepoImageTests(unittest.TestCase):
    def test_only_repo_absolute_count_is_corrected_without_editing_text(self):
        gate = reference.checks()
        self.assertEqual(repo_checks._IMG.pattern, gate.NZ.IMAGE_MD.pattern)
        for language in ('Python', 'Markdown'):
            meta = dict(primary_language=language, token_count=32000, assembly=dict(method='repo-level'))
            text = image_body(fill='甲')
            raw_hits = gate.NZ.residual_noise(text, gate.NZ.profile_for_meta(meta))
            self.assertEqual(raw_hits, {'image_placeholder_heavy': 21})
            self.assertIsNone(repo_checks.post_issue(gate, dict(text=text, meta=meta)))
            self.assertTrue(repo_checks.measured(meta, text, deduplicated=True)['denoised'])
            self.assertEqual(gate.NZ.residual_noise(text, gate.NZ.profile_for_meta(meta)), raw_hits)
            for bad in (image_body(chars=83999, fill='甲'), text[:-1] + '  \n', text + '\r'):
                self.assertEqual(repo_checks.post_issue(gate, dict(text=bad, meta=meta)), 'noise')
                self.assertFalse(repo_checks.measured(meta, bad, deduplicated=True)['denoised'])
            self.assertFalse(repo_checks.measured(meta, text[:-1], deduplicated=True)['format_normalized'])
        for meta in ({}, dict(assembly={}), dict(assembly=None),
                     dict(assembly=dict(method='pull-request'))):
            meta.update(primary_language='Python', token_count=32000)
            self.assertEqual(repo_checks.post_issue(gate, dict(text=text, meta=meta)), 'noise')
        platform = dict(meta, source='GitHub Issue: org/demo#1', assembly=dict(method='repo-level'))
        self.assertEqual(repo_checks.post_issue(gate, dict(text=text, meta=platform)), 'noise')

    def test_reference_compatibility_is_separate_from_machine_result(self):
        gate = reference.checks()
        text = '\n'.join(f'answer_{i} = calculate({i*i})' for i in range(3000)) + '\n'
        text += '# ![diagram](diagram.svg)\n' * 21
        meta = dict(primary_language='Python', token_count=32000, assembly=dict(method='repo-level'))
        record = dict(text=text, meta=meta)
        self.assertIsNone(repo_checks.post_issue(gate, record))
        small = dict(record, text=text.replace('# ![diagram](diagram.svg)\n', '', 1))
        self.assertNotIn('reference_image_placeholder_heavy',
                         [i['reason_code'] for i in repo_checks.reservation_issues(gate, small)])
        issues = repo_checks.reservation_issues(gate, record)
        self.assertIn('reference_image_placeholder_heavy', [i['reason_code'] for i in issues])
        self.assertIn('characters:', issues[0]['detail'])
        # The original lt_qc/lt_verify still call this unchanged detector.
        self.assertTrue(gate.NZ.residual_noise(text, gate.NZ.profile_for_meta(meta)))
        self.assertIsNone(repo_checks.post_issue(gate, record))

    def test_image_compatibility_uses_existing_skip_and_replacement_without_rejecting_source(self):
        gate = reference.checks()
        store = Mock(database='db', simulation=True)
        body = '\n'.join(f'answer_{i} = calculate({i*i})' for i in range(3000)) + '\n'
        bodies = {1: body + '# ![diagram](diagram.svg)\n' * 21, 2: body, 3: body}
        rows = {i: dict(item_id=i, text_id=i, status='selected', content_status='selected',
                        winner_item_id=i, dedup_state='checked') for i in bodies}
        exclusions = []
        class ReachedReservationLock(Exception):
            pass
        def query(sql, args=()):
            if 'GET_LOCK' in sql:
                raise ReachedReservationLock
            if 'output_delivery_batch' in sql:
                return []
            raise AssertionError(sql)
        def select(store, limit, **kwargs):
            exclusions.append(set(kwargs['exclude_ids']))
            self.assertLessEqual(len(exclusions), 2)
            return [2, 3] if 1 in kwargs['exclude_ids'] else [1, 2]
        def obj(row, text):
            return dict(id=f"hash{row['item_id']}", text=text,
                        meta=dict(primary_language='Python', assembly=dict(method='repo-level')))
        store.query.side_effect = query
        store.objects.names.return_value = []
        store.items.side_effect = lambda ids: [rows[i] for i in ids]
        with patch.object(delivery, 'select_balanced_ids', side_effect=select), \
                patch.object(delivery, 'checked_source', side_effect=lambda db, row, counter: Mock(text=bodies[row['item_id']])), \
                patch.object(delivery, 'formal_sample', side_effect=obj), \
                patch.object(delivery, 'validate_sample'), \
                patch.object(delivery, '_reservation_binding', side_effect=lambda row: row['item_id']), \
                patch.object(pipeline.repo_policy, 'grouped', return_value=False), \
                patch.object(gate.Q, 'density_shape_reject', return_value=''), \
                patch.object(gate.Q, 'record_reject', return_value=''), \
                self.assertRaises(ReachedReservationLock):
            delivery._auto_mix_batch(store, 'fixture', 2, 'delivery/fixture', 10, enforce_language_share=True)
        self.assertEqual(exclusions, [set(), {1}])
        evidence = json.loads(store.event.call_args.args[3])
        self.assertEqual(evidence['issues'][0]['reason_code'], 'reference_image_placeholder_heavy')
        self.assertEqual(store.event.call_args.args[:3], (1, 'reference_reservation', 'skipped'))
        self.assertTrue(all(row['status'] == 'selected' for row in rows.values()))
        store.execute.assert_not_called()

    def test_assembly_prepare_export_and_readback_agree_with_and_without_reference(self):
        gate = reference.checks()
        body = '\n'.join(f'answer_{i} = calculate({i*i})' for i in range(3000)) + '\n'
        body += '# ![diagram](diagram.svg)\n' * 21
        data = material(text=body)
        for enabled in (False, True):
            with self.subTest(reference=enabled), patch.object(reference, 'checks', return_value=gate if enabled else None):
                row = row_for(data)
                text, note = assembly.build(row, json.dumps(data).encode())
                row.update(primary_language=note['primary_language'])
                store, counter = Mock(), Mock()
                store.find_text.return_value = None
                counter.count.return_value = 32000
                status, _, plan, _ = pipeline.prepare(store, row, text, b'Fixture permission', counter,
                                                       compute_signature=False)
                self.assertEqual(status, 'pending_review')
                row.update(processing_note=json.dumps(note), token_count=plan['token_count'])
                obj = delivery.formal_sample(row, text)
                self.assertTrue(obj['meta']['cleaning_status']['denoised'])
                validate_sample(obj, formal=True)
                with TemporaryDirectory() as tmp:
                    pkg = _write_customer_package(tmp, [obj])
                    finished, _ = verify_directory(pkg, recount_sample=0, max_lang_share=1)
                    self.assertEqual(finished.failed, [])
                row['kind'] = 'pr'
                status, _, _, _ = pipeline.prepare(store, row, text, b'Fixture permission', counter,
                                                    compute_signature=False)
                self.assertEqual(status, 'rejected' if enabled else 'pending_review')
                dense = material(text=body + '# ![diagram](diagram.svg)\n' * 100)
                with self.assertRaises(errors.AssemblyRejected):
                    assembly.build(row_for(dense), json.dumps(dense).encode())
