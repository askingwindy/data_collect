"""Pure fixture changes and downloaded indexes do not become native code samples."""
from hashlib import sha256
import json
import unittest

from datacollect import errors, pr_checks
from datacollect import assembly, sample
from datacollect.verify_package import verify_directory
from tests.assembly_fixtures import material, row_for
from tests.test_verify_package import _make_pr_record, _write_customer_package


def change(path, old='v1.0.0', new='v2.0.0'):
    return (f'diff --git a/{path} b/{path}\n--- a/{path}\n+++ b/{path}\n'
            f'@@ -1 +1 @@\n-{old}\n+{new}\n')


def native(files, *, title='Update fixtures'):
    data = material('pr')
    data['title'] = title
    data['files'] = [dict(path=path, text=body, size=len(body.encode()), blob='b' * 40)
                     for path, body in files.items()]
    data['commits'][0]['patches'] = [dict(path=path, diff=change(path), status='modified') for path in files]
    return data


def index_body(minimum=500_001):
    row = 'v18.12.1\t2022-12-22\thttps://example.org/releases/node.tar.gz\t0123456789abcdef\n'
    return 'version\tdate\turl\tsha256\n' + row * (minimum // len(row) + 1)


def finished(files, *, partial=False):
    record = _make_pr_record()
    meta = record['meta']
    parts = [dict(role='pr-body', path='pull/1', url=meta['url']),
             dict(role='commit', path='a' * 40), dict(role='patch', path='a' * 40, n=len(files))]
    body = '# PR: demo/cache#1 — Update fixtures\n\n## 变更轮次\n\n```diff\n'
    body += '\n'.join(change(path) for path in files)
    if partial:
        body += '+unaccounted change\n'
    body += '```\n\n## 变更后的文件\n'
    for path, text in sorted(files.items()):
        body += f'\n### {path}\n```text\n{text}\n```\n'
        parts.append(dict(role='post-file', path=path, blob='b' * 40))
    meta.update(source='GitHub PR: demo/cache#1', url='https://github.com/demo/cache/pull/1', public_date=None)
    parts[0]['url'] = meta['url']
    meta['assembly'] = dict(method='pull-request', description='Native fixture test.',
                            merged_date='2020-01-02', parts=parts,
                            change_kinds=dict(substantive=len(files)))
    record.update(text=body, id=sha256(body.encode()).hexdigest())
    return record


class PureTestDataTests(unittest.TestCase):
    def test_static_fixture_extensions_are_rejected_without_repository_exceptions(self):
        for directory in ('mocks', '__mocks__', 'testdata', 'fixtures', '__fixtures__', 'test_data', 'test-data'):
            for suffix in ('.tab', '.tsv', '.csv', '.txt', '.json', '.yaml', '.yml', '.xml', '.html', '.snap', ''):
                path = f'test/{directory}/release{suffix}'
                with self.subTest(path=path):
                    self.assertEqual(pr_checks.trivial_pr_reason('Update test data', '',
                        [(path, change(path))], {'substantive': 1}, file_bodies={path: 'v2.0.0\n'}),
                        'test_data_or_mock_only')

    def test_pure_data_native_rejects_even_when_only_index_is_filtered(self):
        for files in ({'test/mocks/index.tab': index_body()},
                      {'test/mocks/release.txt': 'v2.0.0\n', 'test/mocks/versions.tab': 'v2.0.0\n'}):
            data = native(files)
            with self.subTest(paths=list(files)), self.assertRaisesRegex(errors.AssemblyRejected,
                    'test_data_or_mock_only'):
                assembly.build(row_for(data), json.dumps(data).encode())

    def test_source_tests_and_inline_programs_remain_engineering(self):
        cases = [('tests/test_cache.py', 'assert cached == 2'),
                 ('test/mocks/FakeCache.py', 'class FakeCache: pass'),
                 ('test/mocks/script', '#!/bin/sh\necho hello'),
                 ('test/mocks/unknown_test', 'false'),
                 ('test/mocks/check', 'test "$result" = yes'),
                 ('fixtures/check.json', '{"scripts": {"test": "node check.js"}}'),
                 ('fixtures/page.html', '<script src="runner.js"></script>'),
                 ('src/fixtures/data.c', 'return value + 2;')]
        for path, body in cases:
            diff = change(path, 'v1.0.0', body)
            with self.subTest(path=path):
                self.assertIsNone(pr_checks.trivial_pr_reason('Improve test support', '',
                    [(path, diff)], {'substantive': 1}, file_bodies={path: body}))

    def test_yaml_and_json_assertion_changes_remain_executable_tests(self):
        for path, body in (
                ('fixtures/check.yml', '- name: Verify response\n  ansible.builtin.assert:\n    that:\n      - result.status == 201\n'),
                ('testdata/test.yaml', '- assert:\n    that:\n      - response.status == 201\n'),
                ('fixtures/check.json', '{"assertions": {"status": 201}}')):
            diff = change(path, 'status: 200', 'status: 201')
            with self.subTest(path=path):
                self.assertFalse(pr_checks._test_data_only([(path, diff)], {path: body}))
        path = 'fixtures/response.yaml'
        self.assertTrue(pr_checks._test_data_only([(path, change(path, 'status: 200', 'status: 201'))],
                                                 {path: 'status: 201\n'}))

    def test_mixed_native_code_and_partial_or_unknown_data_are_not_pure(self):
        pairs = [('test/mocks/index.tab', change('test/mocks/index.tab')),
                 ('src/cache.py', change('src/cache.py', 'return 1', 'return 2'))]
        self.assertFalse(pr_checks._test_data_only(pairs, {}))
        outside = ('src/cache.py', change('src/cache.py', 'a=2', 'a = 2'))
        self.assertFalse(pr_checks._test_data_only([pairs[0], outside], {}))
        for path, diff in [('test/mocks/index.tab', change('test/mocks/index.tab') + '+extra\n'),
                           ('test/mocks/custom.bintext', change('test/mocks/custom.bintext'))]:
            self.assertFalse(pr_checks._test_data_only([(path, diff)], {path: 'v2.0.0'}))

    def test_finished_pure_data_is_recomputed_by_shared_contract(self):
        record = finished({'test/mocks/versions.tab': 'v2.0.0\n'})
        self.assertTrue(pr_checks.pr_test_data_evidence(record)['rejected'])
        with self.assertRaisesRegex(ValueError, 'PR test_data_or_download_index'):
            sample.validate_assembly(record['meta'], record['text'])
        self.assertFalse(pr_checks.pr_test_data_evidence(finished(
            {'test/mocks/versions.tab': 'v2.0.0\n'}, partial=True))['rejected'])

    def test_standalone_verifier_reports_pure_data_from_actual_finished_text(self):
        from tempfile import TemporaryDirectory
        record = finished({'test/mocks/versions.tab': 'v2.0.0\n'})
        with TemporaryDirectory() as root:
            package = _write_customer_package(root, [record], with_manifest=False)
            gate, stats = verify_directory(package, grouped=False, recount_sample=0)
        self.assertEqual(stats['pr_test_data_records'], 1)
        self.assertIn('两线 assembly 结构与 is_truncated 省略标记', [r[1] for r in gate.failed])


class DownloadIndexTests(unittest.TestCase):
    def test_large_regular_release_index_is_a_benign_file_and_patch_omission(self):
        data = material('pr')
        path = 'tests/fixtures/remote-index.tab'
        table = index_body()
        data['title'] = 'Improve remote-index.tab handling'
        data['body'] = 'Read tests/fixtures/remote-index.tab using the corrected parser.'
        data['files'].append(dict(path=path, text=table, size=len(table.encode()), blob='b' * 40,
                                  required=True))
        data['commits'][0]['patches'].append(dict(path=path, diff=change(path), status='modified'))
        text, note = assembly.build(row_for(data), json.dumps(data).encode())
        self.assertNotIn(table, text)
        self.assertNotIn('diff --git a/' + path, text)
        self.assertIn('print(1)', text)
        omitted = [p for p in note['assembly']['omitted_parts'] if p.get('path') == path]
        self.assertEqual({p['role'] for p in omitted}, {'post-file', 'patch'})
        self.assertTrue(all(p['why'] == 'data_table:download_index' for p in omitted))
        self.assertFalse(note.get('key_omissions'))

    def test_required_omission_needs_recomputed_full_body_evidence(self):
        path = 'fixtures/index.tab'
        for body in (None, 'Important required context for the parser.\n'):
            data = material('pr')
            data['files'].append(dict(path=path, text=body, size=len(body.encode()) if body else 99,
                                      blob='b' * 40, why='data_table:download_index', required=True))
            with self.subTest(body=body), self.assertRaisesRegex(ValueError, 'Missing key file context'):
                assembly._files(data)
        table = index_body()
        data = material('pr')
        data['files'].append(dict(path=path, text=table, size=len(table.encode()), blob='b' * 40,
                                  why='data_table:download_index', required=True))
        included, skipped, *_ = assembly._files(data)
        self.assertNotIn(path, included)
        self.assertEqual(skipped[path], 'data_table:download_index')

    def test_limit_is_strict_and_measured_in_utf8_bytes(self):
        row = 'v1.2.3\t2022-12-22\thttps://example.org/汉\n'
        body = row * (500_000 // len(row.encode()))
        body += ' ' * (500_000 - len(body.encode()))
        self.assertIsNone(pr_checks._download_index_reason('testdata/index.tab', body))
        self.assertEqual(pr_checks._download_index_reason('testdata/index.tab', body + ' '),
                         'data_table:download_index')

    def test_handwritten_large_source_and_executable_tests_are_kept(self):
        for path in ('src/cache.py', 'tests/test_cache.py', 'tests/mocks/Cache.py'):
            body = ''.join(f'def compute_{i}(value):\n    return value + {i}\n' for i in range(20000))
            data = material('pr', text=body)
            data['files'][0]['path'] = path
            with self.subTest(path=path):
                included, skipped, *_ = assembly._files(data)
                self.assertIn(path, included)
                self.assertEqual(skipped, {})
        self.assertIsNone(pr_checks._download_index_reason('tests/fixtures/index.txt',
            ('assert release("v1.2.3") == "2022-12-22"\n') * 15000))

    def test_runtime_download_index_fields_preserve_real_artifact_formats(self):
        # Schema and value forms from the retained native runtime indexes:
        # nightly suffix, multi-part component versions, OpenSSL suffix, LTS and security.
        header = 'version\tdate\tfiles\tnpm\tv8\tuv\tzlib\topenssl\tmodules\tlts\tsecurity\n'
        row = ('v20.0.0-nightly2022122271951a0e86\t2022-12-22\t'
               'aix-ppc64,headers,linux-arm64,osx-x64-pkg,src,win-x64-exe\t'
               '9.2.0\t10.9.194.6\t1.44.2\t1.2.13\t1.1.1l+quic\t112\tBoron\ttrue\n')
        body = header + row * (500_001 // len(row) + 1)
        self.assertEqual(pr_checks._download_index_reason('test/mocks/runtime-index.tab', body),
                         'data_table:download_index')
        self.assertIsNone(pr_checks._download_index_reason('test/mocks/runtime-index.tab',
                          body + 'v1.2.3\t2022-12-22\tunexpected prose and obligations\n'))

    def test_version_tagged_prose_and_unknown_table_values_keep_required_context(self):
        for body in (
                ''.join(f'Expected response for release v1.2.3 contains three users in case {i}\n' for i in range(10000)),
                ''.join(f'v1.2.3\tExpected response contains three users in case {i}\n' for i in range(12000)),
                index_body() + 'v1.2.3\t2022-12-22\tAdditional restrictions apply\t0123456789abcdef\n'):
            path = 'fixtures/expected.txt'
            with self.subTest(prefix=body[:60]):
                self.assertIsNone(pr_checks._download_index_reason(path, body))
                data = material('pr')
                data['files'].append(dict(path=path, text=body, size=len(body.encode()),
                                          blob='b' * 40, required=True))
                if body.startswith('version\t'):
                    # The old repetition filter may reject this deliberately
                    # repetitive fixture, but required context cannot silently vanish.
                    with self.assertRaisesRegex(ValueError, 'Missing key file context'):
                        assembly._files(data)
                else:
                    included, skipped, *_ = assembly._files(data)
                    self.assertIn(path, included)
                    self.assertNotIn(path, skipped)
                self.assertEqual(pr_checks.pr_test_data_evidence(finished(
                    {'src/cache.py': 'return 2\n', path: body}))['download_index_paths'], [])

    def test_compact_json_commands_and_assertions_are_never_omitted_as_indexes(self):
        for field in ('scripts', 'assertions'):
            row = json.dumps(dict(version='v1.2.3', **{field: {'test': 'node check.js'}}))
            body = '[\n' + ',\n'.join(json.dumps(dict(version=f'v1.2.{i}', **{field: {'test': 'node check.js'}}))
                                        for i in range(500_001 // len(row) + 1)) + '\n]\n'
            path = 'fixtures/check.json'
            with self.subTest(field=field):
                self.assertIsNone(pr_checks._download_index_reason(path, body))
                self.assertFalse(pr_checks._static_test_data(path, '', body))
                data = material('pr')
                data['files'].append(dict(path=path, text=body, size=len(body.encode()),
                                          blob='b' * 40, required=True))
                included, skipped, *_ = assembly._files(data)
                self.assertIn(path, included)
                self.assertNotIn(path, skipped)

    def test_arbitrary_fixture_prose_and_nonfixture_indexes_are_not_download_tables(self):
        self.assertIsNone(pr_checks._download_index_reason('src/index.tab', index_body()))
        self.assertIsNone(pr_checks._download_index_reason('fixtures/novel.txt', 'ordinary words\n' * 40000))
        self.assertIsNone(pr_checks._download_index_reason('fixtures/index.tab', 'v1.2.3\t' + 'x' * 600000))

    def test_retained_table_fails_finished_validation_even_with_real_code(self):
        record = finished({'src/cache.py': 'return 2\n', 'testdata/index.tab': index_body()})
        evidence = pr_checks.pr_test_data_evidence(record)
        self.assertEqual(evidence['download_index_paths'], ['testdata/index.tab'])
        with self.assertRaisesRegex(ValueError, 'PR test_data_or_download_index'):
            sample.validate_assembly(record['meta'], record['text'])

    def test_omitted_download_index_does_not_restore_or_replace_missing_real_context(self):
        data = material('pr')
        data['title'] = 'Fix main.py and remote index'
        path = 'src/main.py'
        data['files'].append(dict(path=path, size=1500001, text=None, why='oversize'))
        data['commits'][0]['patches'].append(dict(path=path, diff=change(path), status='modified'))
        with self.assertRaisesRegex(errors.AssemblyRejected, 'Missing key PR context'):
            assembly.build(row_for(data), json.dumps(data).encode())
