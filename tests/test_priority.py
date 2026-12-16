from io import BytesIO
import json
from pathlib import Path
import tarfile
import tempfile
import unittest
from unittest.mock import patch

from scripts import probe_priority as probe


class FixedCounter:
    def count(self, text):
        return len(text)


class PriorityProbeTests(unittest.TestCase):
    def test_raw_byte_bands_and_core_scope(self):
        for size, expected in [(63999, 'under_64000'), (64000, '64000_to_127999'),
                               (127999, '64000_to_127999'), (128000, '128000_to_2000000'),
                               (2000000, '128000_to_2000000'), (2000001, 'above_2000000')]:
            self.assertEqual(probe.band(size), expected)
        self.assertFalse(probe.flags('kubernetes', 'vendor/core.go')['scoped_core'])
        self.assertFalse(probe.flags('pytorch', 'torch/third_party/core.cpp')['scoped_core'])
        self.assertFalse(probe.flags('pytorch', 'torch/testdata/core.py')['scoped_core'])
        self.assertTrue(probe.flags('kubernetes', 'pkg/kubelet/kubelet.go')['implementation_scope'])
        self.assertTrue(probe.flags('kubernetes', 'pkg/core/core_test.go')['test_path'])
        self.assertTrue(probe.flags('kubernetes', 'pkg/core/types.go')['declaration_path_hint'])
        self.assertTrue(probe.flags('kubernetes', 'pkg/generated/core.go')['generated_path_hint'])
        self.assertEqual(probe.flags('pytorch', 'torch/sparse/_triton_ops_meta.py')['content_role_path_hint'],
                         'precomputed_parameters')

    def test_archive_member_boundaries_controls_and_failed_cleaning(self):
        originals = {
            'native/pkg/kubelet/kubelet.go': b'package kubelet\nfunc Run() {}\n',
            'native/pkg/core/types.go': b'package core\ntype Config struct{}\n',
            'native/pkg/core/core_test.go': b'package core\nfunc TestCore() {}\n',
            'native/pkg/core/generated.pb.go': b'// Code generated. DO NOT EDIT.\npackage core\n',
            'native/pkg/core/bad.go': b'\0not text',
            'native/pkg/core/vendor/ignored.go': b'package ignored\n',
            'native/pkg/core/large.go': b'x' * (probe.LIMIT + 1),
            'native/LICENSE': b'Licence clue; no rights decision.\n',
        }
        stream = BytesIO()
        with tarfile.open(fileobj=stream, mode='w:gz') as archive:
            for name, raw in originals.items():
                member = tarfile.TarInfo(name)
                member.size = len(raw)
                archive.addfile(member, BytesIO(raw))
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            report = probe.analyze('kubernetes', 'https://example.invalid/native',
                                   stream.getvalue(), FixedCounter(), directory)
            self.assertEqual(report['regular_files'], 8)
            self.assertEqual(report['accepted_delivery_samples'], 0)
            self.assertFalse((directory / 'native').exists())
            self.assertFalse(any(directory.rglob('*.tar*')))
            by_path = {sample['path']: sample for sample in report['samples']}
            self.assertNotIn('pkg/core/vendor/ignored.go', by_path)
            self.assertNotIn('pkg/core/large.go', by_path)
            self.assertEqual(by_path['pkg/core/types.go']['observed_content_kind'], 'type_declarations')
            self.assertEqual(by_path['pkg/core/generated.pb.go']['observed_content_kind'], 'generated')
            bad = by_path['pkg/core/bad.go']
            self.assertIn('clean_error', bad)
            self.assertNotIn('tokens', bad)
            good = by_path['pkg/kubelet/kubelet.go']
            self.assertTrue(good['complete_member_bytes'])
            self.assertEqual(Path(good['raw_path']).read_bytes(), originals['native/pkg/kubelet/kubelet.go'])

    def test_cached_success_and_failure_stay_separate_without_download(self):
        sources = [('kubernetes', 'https://example.invalid/kubernetes'),
                   ('pytorch', 'https://example.invalid/pytorch')]
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            for project, url in sources:
                directory = root / project
                directory.mkdir()
                request = {'url': url, 'status': 200, 'complete_response': True,
                           'received_body_bytes': 100, 'request_count': 1}
                if project == 'pytorch':
                    request.update(status=403, error='HTTPError', complete_response=False)
                (directory / 'request.json').write_text(json.dumps(request))
                # A stale report beside a failed request must never count as success.
                report = {'project': project, 'url': url, 'populations': {}, 'samples': []}
                (directory / 'report.json').write_text(json.dumps(report))
            with patch.object(probe, 'urlopen', side_effect=AssertionError('network forbidden')):
                summary = probe.run(root, sources=sources)
            self.assertEqual([r['project'] for r in summary['reports']], ['kubernetes'])
            self.assertEqual([r['project'] for r in summary['failures']], ['pytorch'])
            self.assertEqual(summary['requests_this_run'], 0)
            self.assertEqual(summary['received_body_bytes_this_run'], 0)
            self.assertEqual(summary['historical_received_body_bytes'], 200)
            self.assertEqual(json.loads((root / 'pytorch/request.json').read_text())['status'], 403)

    def test_successful_transfer_without_processed_report_is_not_success(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            directory = root / 'kubernetes'
            directory.mkdir()
            url = 'https://example.invalid/kubernetes'
            (directory / 'request.json').write_text(json.dumps(
                {'url': url, 'status': 200, 'complete_response': True, 'received_body_bytes': 9}))
            (directory / 'processing_error.json').write_text(json.dumps({'error': 'ReadError'}))
            with patch.object(probe, 'fetch', side_effect=AssertionError('no retry')):
                summary = probe.run(root, sources=[('kubernetes', url)], allow_download=True)
            self.assertEqual(summary['reports'], [])
            self.assertEqual(summary['failures'][0]['stage'], 'processing')
            self.assertEqual(summary['failures'][0]['reason'], 'ReadError')
            self.assertEqual(summary['requests_this_run'], 0)

    def test_missing_cache_default_is_read_only(self):
        with tempfile.TemporaryDirectory() as temporary:
            with patch.object(probe, 'fetch', side_effect=AssertionError('network forbidden')):
                result = probe.run(Path(temporary), sources=[('kubernetes', 'https://example.invalid')])
            self.assertEqual(result['reports'], [])
            self.assertEqual(result['failures'][0]['reason'], 'not_downloaded')
            self.assertEqual(result['requests_this_run'], 0)


if __name__ == '__main__':
    unittest.main()
