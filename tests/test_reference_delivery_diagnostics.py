"""A reference diagnostic cannot hide a different content or package failure."""
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

from datacollect import reference, verify_package
from scripts import reference_audit, reference_delivery


class ReferenceDifferenceTests(unittest.TestCase):
    def result(self, name, code, stdout='', stderr=''):
        return dict(script=name, returncode=code, stdout=stdout, stderr=stderr)

    def test_only_completed_audit_can_explain_qc_data_failure(self):
        result = self.result('lt_qc.py', 2)
        self.assertIsNotNone(reference_delivery._reference_failure(result, audited=False))
        self.assertIsNone(reference_delivery._reference_failure(result, audited=True))
        for name, code in [('lt_qc.py', 1), ('lt_qc.py', 3), ('finalize.py', 2), ('lt_verify.py', -9)]:
            self.assertIsNotNone(reference_delivery._reference_failure(self.result(name, code), audited=True))

    def test_other_verify_failures_and_crashes_remain_failures(self):
        content = '| 🔴 | 内容判据复查（抽 5%） | **不通过** | low_density |\n'
        tail = '\n🔴 **1 项硬闸门不通过 —— 不要交付。**\n'
        result = self.result('lt_verify.py', 1, content + tail)
        self.assertIsNone(reference_delivery._reference_failure(result, audited=True))
        for stdout, stderr in [(content, ''), (content + tail, 'Traceback: failed'),
                               (content + '| 🔴 | manifest.csv 校验 | **不通过** | mismatch |\n' +
                                tail.replace('1 项', '2 项'), ''), ('', '')]:
            self.assertIsNotNone(reference_delivery._reference_failure(
                self.result('lt_verify.py', 1, stdout, stderr), audited=True))

    def test_audit_tool_success_without_summary_still_fails_closed(self):
        with TemporaryDirectory() as tmp, patch.object(reference_delivery, '_run_check',
                return_value=dict(returncode=0, stdout='', stderr='')):
            with self.assertRaisesRegex(RuntimeError, 'no valid summary'):
                reference_delivery.audit_finished(Path(tmp) / 'data', Path(tmp), 'pack', 'tokenizer')

    def test_exact_original_streams_command_and_code_are_retained_outside_package(self):
        with TemporaryDirectory() as tmp, patch.object(reference_delivery.subprocess, 'run',
                return_value=Mock(returncode=2, stdout='original report\n', stderr='original error\n')):
            result = reference_delivery._run_check('lt_qc.py', ['python', 'lt_qc.py'], Path(tmp))
            saved = json.loads((Path(tmp) / 'lt_qc.py.json').read_text())
            self.assertEqual(saved, result)
            self.assertEqual(saved['returncode'], 2)
            self.assertEqual(saved['stdout'], 'original report\n')
            self.assertEqual(saved['stderr'], 'original error\n')

    def test_finished_record_audit_does_not_hide_secondary_content_failure(self):
        record = dict(id='a' * 64, text='body', meta={})
        gate = Mock()
        gate.Q.record_reject.return_value = None
        original = Mock(return_value=[('信息密度（低熵）', False, 'low_entropy:.01'),
                                      ('内容判据', False, 'fragmented:lines<40')])
        with TemporaryDirectory() as tmp, patch.dict(os.environ, {}, clear=False), \
                patch.object(reference_audit.runpy, 'run_path', return_value={'check_one': original}), \
                patch.object(reference_audit.reference, 'checks', return_value=gate), \
                patch.object(reference_audit, 'CounterTokens', return_value=Mock()), \
                patch.object(reference_audit.reference, 'reservation_issues', return_value=[
                    dict(reason_code='reference_fragmented', detail='fragmented:lines<40', blocking=False),
                    dict(reason_code='reference_content', detail='minified:avgline9000', blocking=True)]):
            folder = Path(tmp) / 'data'
            folder.mkdir()
            (folder / 'data.jsonl').write_text(json.dumps(record) + '\n')
            report = Path(tmp) / 'report.jsonl'
            self.assertEqual(reference_audit.audit(folder, Path(tmp), 'tokenizer.json', report), 1)
            row = json.loads(report.read_text())
            self.assertTrue(row['failures'])
            self.assertIn('minified:avgline9000', json.dumps(row['failures']))
            self.assertEqual(original.call_count, 2)
            self.assertEqual([c.kwargs['exact'] for c in original.call_args_list], [True, False])

    def test_workflow_context_is_recovered_from_finished_repo_and_diff(self):
        body = ('## 文件: .github/workflows/check.yml\n\n````yaml\n'
                '${{ env.CODE }}\n```\n````\n\n'
                '## 文件: notes.md\n\n```text\n${{ env.PERSON }}\n```\n'
                '```diff\ndiff --git a/.github/workflows/check.yml b/.github/workflows/check.yml\n'
                '+key: ${{ vars.CODE }}\ndiff --git a/notes.md b/notes.md\n+${{ env.PERSON }}\n```\n')
        record = dict(text=body, meta=dict(assembly=dict(parts=[
            dict(role='file', path='.github/workflows/check.yml'), dict(role='file', path='notes.md')])))
        spans = reference.finished_workflow_spans(record)
        covered = ''.join(body[a:b] for a,b in spans)
        self.assertEqual(len(spans), 2)
        self.assertIn('env.CODE', covered)
        self.assertIn('vars.CODE', covered)
        self.assertNotIn('env.PERSON', covered)

    def test_unknown_shape_rule_is_not_a_new_silent_exception(self):
        gate = Mock()
        gate.Q.density_shape_reject.return_value = 'new_substantive_rule:failed'
        gate.Q.record_reject.return_value = None
        gate.NZ.residual_noise.return_value = {}
        gate.LANGS.is_known.return_value = True
        record = dict(text='body', meta=dict(assembly={}, primary_language='Python'))
        with patch.object(reference, 'record_issues', return_value=[]):
            findings = reference.reservation_issues(gate, record)
        self.assertTrue(findings[0]['blocking'])

    def test_only_known_numeric_shape_details_are_diagnostics(self):
        for detail in ('thin_logic:missing_core', 'fragmented:unrelated_sources', 'low_density:new_failure',
                       'low_entropy:0.05;missing_context', 'fragmented_parts:twenty'):
            self.assertFalse(reference.diagnostic_issue(detail), detail)
        for detail in ('thin_logic:defs<8', 'fragmented:lines<40', 'low_density:unique_lines=0.14',
                       'low_entropy:0.051', 'part_dominant:99%', 'fragmented_parts:666/1344'):
            self.assertTrue(reference.diagnostic_issue(detail), detail)

    def test_finished_shape_is_observed_without_new_hard_gate(self):
        shape = verify_package.content_shape('same\n' * 100)
        self.assertEqual(shape, dict(nonblank_lines=100, unique_nonblank_lines=1, unique_line_share=.01))

class ReferenceExportFlowTests(unittest.TestCase):
    def export_case(self, root, *, fast, verify_failure='content', qc_code=2):
        import csv
        import hashlib
        from tests.test_verify_package import _make_repo_record
        records = [_make_repo_record(project='fixtures/one', lang='Python'),
                   _make_repo_record(project='fixtures/two', lang='Go')]
        share = reference_delivery.delivery.language_share_report({'Python': 1, 'Go': 1})

        def source(_store, _batch, _counter, *, output_part, fast):
            with output_part(1) as stream:
                for record in records:
                    stream.write(json.dumps(record, ensure_ascii=False) + '\n')
            path = Path(stream.name)
            return dict(rows=2, file_bytes=path.stat().st_size, total_tokens=65000,
                        exact_duplicate_rate=0, language_share=share)

        def scripts(command, **kwargs):
            name = Path(command[2]).name
            folder = Path(command[3] if name != 'lt_verify.py' else command[4])
            if name == 'lt_qc.py':
                (folder / 'qc_report.md').write_text('# ORIGINAL QC\n\n2 raw diagnostic rows.\n')
                return Mock(returncode=qc_code, stdout='raw qc output\n', stderr='')
            if name == 'finalize.py':
                rows = []
                for path in sorted(folder.iterdir()):
                    if path.name not in {'manifest.csv', 'SHA256SUMS'}:
                        data = path.read_bytes()
                        rows.append([path.name, len(data), hashlib.sha256(data).hexdigest()])
                with (folder / 'manifest.csv').open('w', newline='') as stream:
                    csv.writer(stream).writerows([['relative_path', 'size_bytes', 'sha256'], *rows])
                (folder / 'SHA256SUMS').write_text(''.join(f'{dig}  {name}\n' for name, _, dig in rows))
                return Mock(returncode=0, stdout='raw finalize output\n', stderr='')
            if name == 'lt_verify.py':
                label = '内容判据复查（抽 5%）' if verify_failure == 'content' else 'manifest.csv 字节数与 SHA-256 校验'
                return Mock(returncode=1, stdout=f'| 🔴 | {label} | **不通过** | detail |\n'
                            '\n🔴 **1 项硬闸门不通过 —— 不要交付。**\n', stderr='')
            raise AssertionError(command)

        real_verify = verify_package.verify_directory
        independent = lambda folder, **kw: real_verify(folder, fmt='customer', recount_sample=0, grouped=False)
        with patch.dict(os.environ, DATACOLLECT_REFERENCE_PACK=str(Path(root) / 'pack'),
                        QWEN_TOKENIZER='fixture-tokenizer', DATACOLLECT_FAST_DELIVERY='0'), \
                patch.object(reference, 'checks', return_value=Mock()), \
                patch.object(reference_delivery, 'CounterTokens'), \
                patch.object(reference_delivery.delivery, 'verify_delivery', side_effect=source) as verify, \
                patch.object(reference_delivery.delivery, 'monitoring_markdown', return_value='## monitor\n'), \
                patch.object(reference_delivery.delivery, 'batch_row', return_value=dict(status='internal_verified', batch_id=1)), \
                patch.object(reference_delivery.delivery, 'mappings', return_value=[]), \
                patch.object(reference_delivery.delivery, 'qualified_sources', return_value=[]), \
                patch.object(reference_delivery.repo_policy, 'grouped', return_value=True), \
                patch.object(reference_delivery.repo_groups, 'require_complete'), \
                patch.object(reference_delivery.subprocess, 'run', side_effect=scripts), \
                patch.object(reference_delivery, 'audit_finished', return_value=dict(
                    records=2, observation_records=2, blocked_records=0, exact_recount_records=2)) as audit, \
                patch.object(verify_package, 'verify_directory', side_effect=independent):
            target = reference_delivery.export(None, 'fixture', root, fast=fast)
            self.assertEqual(verify.call_args.kwargs['fast'], fast)
            audit.assert_called_once()
        return target

    def test_fast_and_normal_diagnostic_exports_keep_original_report_and_bound_manifest(self):
        import csv
        import hashlib
        for fast in (False, True):
            with self.subTest(fast=fast), TemporaryDirectory() as tmp:
                target = self.export_case(tmp, fast=fast)
                evidence = next(Path(tmp).glob('reference-check-*'))
                self.assertEqual({p.name for p in target.iterdir()}, {
                    '原生代码长文_00001.jsonl', 'metadata.csv', 'README.md', 'qc_report.md'})
                raw = (evidence / 'qc_report.md').read_text()
                self.assertEqual(raw, '# ORIGINAL QC\n\n2 raw diagnostic rows.\n')
                report = (target / 'qc_report.md').read_text()
                self.assertTrue(report.startswith(raw))
                self.assertIn('原版未通过不改写为原版通过', report)
                self.assertNotIn('另存本批父目录', report)
                readme_text = (target / 'README.md').read_text()
                meta_text = (target / 'metadata.csv').read_text(encoding='utf-8-sig')
                for banned in ('仅供内部核验', '未提交', '机器检查不计入人工抽检', '未计算采购口径'):
                    self.assertNotIn(banned, readme_text)
                    self.assertNotIn(banned, meta_text)
                mon = reference_delivery.delivery.monitoring_markdown(
                    dict(rows=2, exact_duplicate_rate=0.0, monitoring=dict(
                        total_text_chars=100, generated_suspect_chars=0, generated_suspect_ratio=0.0,
                        generated_suspect_ratio_exceeds_2pct=False, news_log_suspect_records=0,
                        news_log_suspect_ratio_records=0.0, news_log_suspect_chars=0,
                        news_log_suspect_ratio_chars=0.0,
                        external_public_corpus_overlap='not_measured: no approved external corpus provided',
                        finished_prompt_dataset_ingest='none: this batch does not collect published prompt datasets',
                        pair_decisions={},
                    )),
                    customer=True,
                )
                for banned in ('文档二', '题 7', 'not_measured', 'none:', '配对决定 {}'):
                    self.assertNotIn(banned, mon)
                with (evidence / 'manifest.csv').open() as stream:
                    manifest = {r['relative_path']: r for r in csv.DictReader(stream)}
                self.assertEqual(manifest['qc_report.md']['sha256'], hashlib.sha256(report.encode()).hexdigest())
                result = json.loads((evidence / 'outcome.json').read_text())
                self.assertFalse(result['original_all_passed'])
                self.assertTrue(result['procurement_file_checks_passed'])
                self.assertEqual([r['returncode'] for r in result['original_scripts']], [2, 0, 1])

    def test_other_package_failure_retains_evidence_and_does_not_block_retry(self):
        with TemporaryDirectory() as tmp:
            with self.assertRaisesRegex(RuntimeError, 'lt_verify.py failed'):
                self.export_case(tmp, fast=True, verify_failure='manifest')
            self.assertFalse((Path(tmp) / reference_delivery.DATASET).exists())
            failed = next(Path(tmp).glob('reference-check-*'))
            self.assertEqual(json.loads((failed / 'lt_verify.py.json').read_text())['returncode'], 1)
            self.assertTrue(list(failed.glob('*/03_native_code_longtext/*.jsonl')))
            self.assertTrue(self.export_case(tmp, fast=False).exists())

    def test_tool_failure_is_not_downgraded_even_if_record_audit_is_clean(self):
        with TemporaryDirectory() as tmp:
            with self.assertRaisesRegex(RuntimeError, 'lt_qc.py failed'):
                self.export_case(tmp, fast=False, qc_code=3)
            evidence = next(Path(tmp).glob('reference-check-*'))
            self.assertEqual(json.loads((evidence / 'lt_qc.py.json').read_text())['returncode'], 3)
            self.assertFalse((Path(tmp) / reference_delivery.DATASET).exists())

    def test_global_mysql_and_local_fallback_part_continuation(self):
        class FakeStore:
            database = 'datacollect_test'

            def __init__(self, rows):
                self.rows = rows
                self.locks = []

            def query(self, sql, args=()):
                if 'GET_LOCK' in sql:
                    self.locks.append(('acquire', args[0]))
                    return [{'acquired': 1}]
                if 'RELEASE_LOCK' in sql:
                    self.locks.append(('release', args[0]))
                    return [{'released': 1}]
                if 'WHERE name=%s' in sql:
                    name = args[0].decode() if isinstance(args[0], bytes) else args[0]
                    return [r for r in self.rows if r['name'] == name]
                if 'WHERE batch_id < %s' in sql:
                    return [r for r in self.rows if r['batch_id'] < args[0]]
                raise AssertionError(sql)

        rows = [
            dict(batch_id=1, name='batch-1', status='internal_verified', part_count=1),
            dict(batch_id=2, name='batch-2', status='internal_verified', part_count=2),
            dict(batch_id=3, name='batch-3', status='internal_verified', part_count=1),
        ]
        store = FakeStore(rows)
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            # Batch 3 exported first on another server -> gets 1 + (1 + 2) = 4
            self.assertEqual(reference_delivery.resolve_first_part(store, 'batch-3', root, auto_batch_dir=True), 4)
            b3 = root / 'b000003' / reference_delivery.DATASET
            b3.mkdir(parents=True)
            (b3 / '原生代码长文_00004.jsonl').write_text('{}\n', encoding='utf-8')
            # Batch 2 exported out-of-order afterward -> still gets 2 (no collision with 4)
            self.assertEqual(reference_delivery.resolve_first_part(store, 'batch-2', root, auto_batch_dir=True), 2)
            # Explicit override always wins
            self.assertEqual(reference_delivery.resolve_first_part(store, 'batch-2', root, first_part=9, auto_batch_dir=True), 9)
            # Local fallback when store=None picks max(existing) + 1 = 5
            self.assertEqual(reference_delivery.resolve_first_part(None, 'batch-x', root, auto_batch_dir=True), 5)
            # Cross-DB collision: another DB starting at batch_id=1 sees 00001 exists locally -> jumps past max
            b1 = root / 'b000001' / reference_delivery.DATASET
            b1.mkdir(parents=True)
            (b1 / '原生代码长文_00001.jsonl').write_text('{}\n', encoding='utf-8')
            self.assertEqual(reference_delivery.resolve_first_part(store, 'batch-1', root, auto_batch_dir=True), 5)
            # Advisory lock always released
            self.assertEqual([op for op, _ in store.locks].count('acquire'),
                             [op for op, _ in store.locks].count('release'))

        # Earlier in-flight batch must block rather than risk collision
        inflight_store = FakeStore([
            dict(batch_id=1, name='batch-1', status='writing', part_count=0),
            dict(batch_id=2, name='batch-2', status='internal_verified', part_count=1),
        ])
        with TemporaryDirectory() as tmp:
            with self.assertRaisesRegex(RuntimeError, 'still in progress'):
                reference_delivery.resolve_first_part(inflight_store, 'batch-2', tmp, auto_batch_dir=True)
            self.assertEqual(inflight_store.locks[-1][0], 'release')

    def test_auto_batch_dir_names_folder_and_companions_with_batch_tag(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            b1 = root / 'b000001' / reference_delivery.DATASET
            b1.mkdir(parents=True)
            (b1 / '原生代码长文_00001.jsonl').write_text('{}\n', encoding='utf-8')
            target_dir = reference_delivery._resolve_batch_dir(None, 'fixture', root, auto_batch_dir=True)
            self.assertEqual(target_dir, (root / 'b000002').resolve())
            self.assertEqual(reference_delivery.resolve_first_part(None, 'fixture', root, auto_batch_dir=True), 2)
