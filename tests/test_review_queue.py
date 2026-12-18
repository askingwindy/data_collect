"""Review accounting refuses incomplete evidence and preserves outside counterparts."""
import copy
import csv
import io
import json
from pathlib import Path
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from unittest.mock import patch

from scripts.review_queue import main, run


class ReviewQueueTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.folder = Path(self.temp.name)
        self.audit_path = self.folder / 'audit.json'
        self.screening = self.folder / 'screening'
        self.screening.mkdir()
        self.manifest = self.folder / 'manifest.csv'
        objects = []
        for item_id, count in [(7, 40000), (20, 40000), (30, 36000), (40, 32050), (50, 500), (60, 500)]:
            band = '<32000' if count < 32000 else '32000-32767' if count < 32768 else '>=32768'
            status = 'rejected' if count < 32000 else 'boundary' if count < 32768 else 'pending_review'
            objects.append(dict(item_id=item_id, channel='GitHub', project='organization/example',
                                native_key=f'src/{item_id}.c', status=status, raw_bytes=80000,
                                expected_bytes=80000, byte_band='64000-127999', cleaned_bytes=80000,
                                recomputed_tokens=count, token_band=band, errors=[], checks_passed=True,
                                raw_verified=True, token_count_matches=True))
        self.audit = dict(checks_passed=True, registration_errors=[], objects=objects,
                          summary=dict(objects=6, item_ids=[7, 20, 30, 40, 50, 60], raw_verified=6,
                                       fully_recomputed_and_matching=6, not_counted=0, total_tokens=149050,
                                       complete_original_bytes=480000,
                                       statuses=dict(pending_review=3, boundary=1, rejected=2),
                                       token_distribution={'<32000': 2, '32000-32767': 1, '>=32768': 3}),
                          global_exact_text=dict(objects=6, unique_bodies=4, equal_groups=[[7, 20], [50, 60]],
                                                 duplicate_excess=2, errors=[]),
                          preview=dict(checks_passed=True, errors=[], missing_ids=[], unexpected_ids=[],
                                       expected_pending_ids=[7, 30], actual_ids=[7, 30],
                                       lines=[dict(item_id=i, matches_raw_recomputed_sample=True) for i in (7, 30)],
                                       readback=dict(rows=2, total_tokens=76000)))
        finding = dict(rule='explicit_generated_marker', line_ranges=[[1, 1]],
                       reason='Explicit marker needs contextual review', action='manual_review_suggested')
        self.quality = [dict(ref=f"item:{r['item_id']}", source=dict(kind='mysql_code', source_id=12, channel='GitHub'),
                             token_count=r['recomputed_tokens'], status=r['status'], counts=dict(utf8_bytes=80000),
                             findings=[finding] if r['item_id'] in (7, 30) else []) for r in objects[:3]]
        self.quality.append(dict(ref='document:1:1', source=dict(kind='local_document', directory_index=1,
                                                               sorted_file_index=1, relative_file='docs/standard.clean.txt'),
                                 token_count=33000, status='external_document_not_registered',
                                 counts=dict(utf8_bytes=80000), findings=[]))
        self.overlap = dict(exact_groups=[dict(members=['item:7', 'item:20'], size=2, relation='full_text_identical')],
                            pairs=[], evidence_groups=[], common_context_groups=[], statistics=dict(objects=4))
        sources = {r['ref']: r['source'] for r in self.quality}
        for left, right in [('item:30', 'item:7'), ('item:20', 'document:1:1')]:
            self.overlap['pairs'].append(dict(left=left, right=right, left_source=sources[left], right_source=sources[right],
                                              relation='suspected_large_shared_body', left_same_ranges=[[10, 20]],
                                              right_same_ranges=[[40, 50]], blocks=[]))
        self.summary = dict(scope='read_only_internal_screening_suggestions', errors=[], database_writes=0,
                            network_requests=0, originals_executed=False, automatically_rejected=0, quality_accepted=0,
                            mysql_rows_selected=3, mysql_bodies_read=3, local_documents_read=1, objects_screened=4,
                            objects_with_quality_suggestions=2, rule_counts=dict(explicit_generated_marker=2),
                            document_inputs=[dict(directory_index=1, exists=True, matching_files=1)],
                            cohorts=dict(all=dict(objects=4, refs=[r['ref'] for r in self.quality])),
                            exact_groups=1, reported_overlap_pairs=2, suspected_large_shared_pairs=2,
                            frequent_large_shared_groups=0, overlap_statistics=dict(objects=4))
        self.write()
        with self.manifest.open('w', encoding='utf-8', newline='') as stream:
            fields = ['channel', 'project', 'kind', 'native_key', 'expected_bytes', 'primary_language']
            writer = csv.DictWriter(stream, fieldnames=fields)
            writer.writeheader()
            for row in objects[1:]:
                writer.writerow({**{k: row[k] for k in ['channel', 'project', 'native_key', 'expected_bytes']},
                                 'kind': 'code', 'primary_language': 'C'})

    def write(self):
        for path, value in [(self.audit_path, self.audit), (self.screening / 'quality.json', self.quality),
                            (self.screening / 'summary.json', self.summary), (self.screening / 'overlap.json', self.overlap)]:
            path.write_text(json.dumps(value), encoding='utf-8')

    def execute(self, manifest=True):
        return run(self.audit_path, self.screening, self.manifest if manifest else None)

    def test_accounting_retains_cross_manifest_and_document_counterparts(self):
        with patch('urllib.request.urlopen', side_effect=AssertionError('Network forbidden')):
            rows, result = self.execute()
        self.assertEqual({r['item_id'] for r in rows}, {20, 30, 40, 50, 60})
        summary = result['summary']
        self.assertEqual(summary['token_distribution'], {'<32000': 2, '32000-32767': 1, '>=32768': 2})
        self.assertEqual((summary['exact_duplicate_excess'], summary['length_candidate_quality_alerts'],
                          summary['suspected_large_shared_items'], summary['quality_or_large_shared_union']), (2, 1, 2, 2))
        by_id = {r['item_id']: r for r in rows}
        self.assertEqual(by_id[20]['exact_group_members'], ['item:7', 'item:20'])
        self.assertEqual(by_id[30]['large_shared_partners'], ['item:7'])
        self.assertEqual(by_id[20]['large_shared_partners'], ['document:1:1'])
        self.assertEqual(by_id[30]['rule_findings'][0]['rule'], 'explicit_generated_marker')
        self.assertEqual(by_id[30]['large_shared_evidence'][0]['partner_same_ranges'], [[40, 50]])
        self.assertEqual(result['by_language']['C']['objects'], 5)
        self.assertTrue(all(r['review_status'] == 'pending_business_review_not_accepted' for r in rows))

    def test_no_manifest_means_full_scope_and_no_inferred_language(self):
        rows, result = self.execute(manifest=False)
        self.assertEqual(len(rows), 6)
        self.assertNotIn('by_language', result)
        self.assertTrue(all(r['primary_language'] == '' for r in rows))

    def test_rfc_in_audited_manifest_keeps_code_counterpart(self):
        self.audit['objects'][2].update(channel='RFC Editor', project='IETF RFC', native_key='rfc30')
        self.quality[2]['source'].update(kind='mysql_rfc', source_id=15, channel='RFC Editor')
        self.summary.update(mysql_rfc_rows_selected=1, mysql_rfc_bodies_read=1)
        self.manifest.write_text(self.manifest.read_text().replace(
            'GitHub,organization/example,code,src/30.c,80000,C', 'RFC Editor,IETF RFC,standard,rfc30,80000,Plain Text'))
        self.write()
        rows, result = self.execute()
        self.assertEqual(result['by_language']['Plain Text']['objects'], 1)
        self.assertEqual(next(r for r in rows if r['item_id'] == 30)['large_shared_partners'], ['item:7'])
        self.quality[2]['source']['kind'] = 'mysql_code'
        self.write()
        with self.assertRaises(ValueError):
            self.execute()

    def test_rfc_outside_code_audit_is_a_counterpart_only(self):
        self.quality.append(dict(self.quality[1], ref='item:99',
                                 source=dict(kind='mysql_rfc', source_id=15, channel='RFC Editor')))
        self.summary.update(mysql_rows_selected=4, mysql_bodies_read=4, mysql_rfc_rows_selected=1,
                            mysql_rfc_bodies_read=1, objects_screened=5, overlap_statistics=dict(objects=5))
        self.summary['cohorts']['all'].update(objects=5, refs=[r['ref'] for r in self.quality])
        self.overlap['statistics']['objects'] = 5
        self.overlap['exact_groups'][0].update(size=3, members=['item:7', 'item:20', 'item:99'])
        self.write()
        rows, _ = self.execute(manifest=False)
        self.assertNotIn(99, {r['item_id'] for r in rows})
        self.assertIn('item:99', next(r for r in rows if r['item_id'] == 20)['exact_group_members'])
        self.summary['mysql_rfc_bodies_read'] = 0
        self.write()
        with self.assertRaises(ValueError):
            self.execute()

    def test_no_alert_is_pending_review_not_acceptance(self):
        self.overlap['pairs'] = []
        self.summary.update(reported_overlap_pairs=0, suspected_large_shared_pairs=0)
        self.write()
        rows, _ = self.execute()
        row = next(r for r in rows if r['item_id'] == 20)
        self.assertEqual(row['queue_group'], 'exact_duplicate_review')
        self.audit['global_exact_text'].update(equal_groups=[[50, 60]], duplicate_excess=1, unique_bodies=5)
        self.audit['preview'].update(expected_pending_ids=[7, 20, 30], actual_ids=[7, 20, 30],
                                     lines=[dict(item_id=i, matches_raw_recomputed_sample=True) for i in (7, 20, 30)],
                                     readback=dict(rows=3, total_tokens=116000))
        self.overlap['exact_groups'] = []
        self.summary['exact_groups'] = 0
        self.write()
        rows, result = self.execute()
        self.assertEqual(next(r for r in rows if r['item_id'] == 20)['queue_group'], 'pending_review')
        self.assertEqual(result['automatically_accepted'], 0)

    def test_failed_audit_outside_selected_manifest_is_not_ignored(self):
        self.audit['objects'][0]['checks_passed'] = False
        self.write()
        with self.assertRaisesRegex(ValueError, 'checks failed'):
            self.execute()

    def test_missing_or_unexpected_screened_sources_are_rejected(self):
        original = copy.deepcopy(self.quality)
        for replacement in [original[1:], original + [dict(original[0], ref='item:999')]]:
            with self.subTest(refs=[r['ref'] for r in replacement]):
                self.quality = replacement
                self.write()
                with self.assertRaisesRegex(ValueError, 'source set differs'):
                    self.execute()

    def test_token_byte_status_and_source_disagreement_are_rejected(self):
        original = copy.deepcopy(self.quality)
        mutations = [('token_count', 1), ('status', 'accepted'), ('source', dict(kind='mysql_code', source_id=12, channel='Other')),
                     ('counts', dict(utf8_bytes=1))]
        for field, value in mutations:
            with self.subTest(field=field):
                self.quality = copy.deepcopy(original)
                self.quality[0][field] = value
                self.write()
                with self.assertRaises(ValueError):
                    self.execute()

    def test_document_and_counterpart_scope_must_be_complete(self):
        self.summary['document_inputs'][0]['matching_files'] = 2
        self.write()
        with self.assertRaisesRegex(ValueError, 'document source set'):
            self.execute()
        self.summary['document_inputs'][0]['matching_files'] = 1
        self.overlap['pairs'][0]['right'] = 'item:999'
        self.write()
        with self.assertRaisesRegex(ValueError, 'counterpart outside'):
            self.execute()

    def test_inconsistent_summary_and_preview_are_rejected(self):
        self.audit['summary']['total_tokens'] += 1
        self.write()
        with self.assertRaisesRegex(ValueError, 'summary counts'):
            self.execute()
        self.audit['summary']['total_tokens'] -= 1
        self.audit['preview']['actual_ids'] = [7]
        self.write()
        with self.assertRaisesRegex(ValueError, 'Preview actual IDs'):
            self.execute()

    def test_whole_text_equality_evidence_must_agree_on_counts_and_scope(self):
        self.audit['global_exact_text']['equal_groups'] = [[7, 30], [50, 60]]
        self.audit['preview'].update(expected_pending_ids=[7, 20], actual_ids=[7, 20],
                                     lines=[dict(item_id=i, matches_raw_recomputed_sample=True) for i in (7, 20)],
                                     readback=dict(rows=2, total_tokens=80000))
        self.write()
        with self.assertRaisesRegex(ValueError, 'per-item counts differ'):
            self.execute()
        self.audit['global_exact_text']['equal_groups'] = [[7, 20], [50, 60]]
        self.audit['preview'].update(expected_pending_ids=[7, 30], actual_ids=[7, 30],
                                     lines=[dict(item_id=i, matches_raw_recomputed_sample=True) for i in (7, 30)],
                                     readback=dict(rows=2, total_tokens=76000))
        self.overlap['exact_groups'] = []
        self.summary['exact_groups'] = 0
        self.write()
        with self.assertRaisesRegex(ValueError, 'exact-text group missing'):
            self.execute()

    def test_manifest_unknown_duplicate_or_changed_original_is_rejected(self):
        original = self.manifest.read_text()
        for text in [original + original.splitlines()[1] + '\n', original.replace('src/20.c', 'src/unknown.c'),
                     original.replace('80000', '79999'), original.replace(',code,', ',document,')]:
            with self.subTest(text=text):
                self.manifest.write_text(text)
                with self.assertRaises(ValueError):
                    self.execute()

    def test_cli_writes_reviewable_files_and_failure_preserves_previous_output(self):
        output = self.folder / 'queue'
        args = ['--audit', str(self.audit_path), '--screening', str(self.screening),
                '--manifest', str(self.manifest), '--output', str(output)]
        with redirect_stdout(io.StringIO()):
            self.assertEqual(main(args), 0)
        before = (output / 'review.csv').read_bytes()
        with (output / 'review.csv').open(newline='') as stream:
            rows = list(csv.DictReader(stream))
        self.assertEqual(len(rows), 5)
        self.assertIn('item:7', json.loads(next(r for r in rows if r['item_id'] == '30')['large_shared_partners']))
        (self.screening / 'quality.json').unlink()
        with redirect_stderr(io.StringIO()):
            self.assertEqual(main(args), 1)
        self.assertEqual((output / 'review.csv').read_bytes(), before)


if __name__ == '__main__':
    unittest.main()
