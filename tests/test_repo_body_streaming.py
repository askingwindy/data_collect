"""Repo bodies keep their original decisions while working a file at a time."""
import json
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from datacollect import assembly, pipeline
from datacollect.machine_checks import _RepoPayloads, _RepoSources
from datacollect.repo_stream import stage_source, stage_source_json
from datacollect.text import count_encoded_tokens, qwen_chunk_safe, utf8_digest, _QWEN_CHUNK_REGEX
from datacollect.resources import ResourceLimitError
from tests.assembly_fixtures import material, row_for


class ReadRecord(dict):
    def __init__(self, path, body, reads):
        super().__init__(path=path)
        self.body, self.reads = body, reads

    def __getitem__(self, key):
        if key == 'text':
            self.reads.append(super().__getitem__('path'))
            return self.body
        return super().__getitem__(key)


class RepoBodyStreamingTests(unittest.TestCase):
    def test_block_digest_preserves_unicode_bytes_and_empty_body(self):
        for text in ('', 'A' * ((1 << 20) - 1) + '汉🙂' + '\nend'):
            with self.subTest(chars=len(text)):
                digest, size = utf8_digest(text)
                self.assertEqual(digest, sha256(text.encode('utf-8')).digest())
                self.assertEqual(size, len(text.encode('utf-8')))

    def test_cleaned_spool_matches_memory_body_and_processing_evidence(self):
        source = material(text='# Comment\nvalue = 1\n')
        source['files'].append(dict(path='README.md', text='# Overview\nA complete library.\n'))
        row = row_for(source)
        with patch('datacollect.reference.checks', return_value=None):
            expected = assembly._build_material(row, source)
            actual = assembly.build_parsed(row, source)
        self.assertEqual(actual, expected)

    def test_repo_author_follows_all_file_mentions(self):
        source = material()
        files = {'a.py': ('value = 1', source['files'][0])}
        mentions = Mock(participants=set())
        order = []
        mentions.code.side_effect = lambda body, language, *, path: order.append('file') or body
        mentions.author.side_effect = lambda owner: order.append('author') or 'ANON_USER_1'
        lines, fields = assembly._repo(source, '', files, {}, {'a.py': 9}, mentions)
        self.assertEqual(order, [])
        list(lines)
        self.assertEqual(order, ['file', 'author'])
        mentions.code.assert_called_once_with('value = 1', 'Python', path='a.py')
        self.assertEqual(fields['author'], 'ANON_USER_1 Contributors')
        self.assertEqual(fields['assembly']['files_included'], 1)

    def test_machine_sources_and_payloads_are_reiterable_without_inventory_reads(self):
        reads = []
        records = [ReadRecord('a.py', 'alpha', reads), ReadRecord('b.py', 'beta', reads)]
        sources = _RepoSources(records)
        self.assertEqual(list(sources), ['a.py', 'b.py'])
        self.assertIn('a.py', sources)
        self.assertEqual(reads, [])
        approved = {}
        payloads = _RepoPayloads(records, approved, [])
        self.assertEqual(reads, [])
        approved['a.py'] = 'alpha'
        self.assertEqual(list(payloads), [('a.py', 'alpha'), ('b.py', 'beta')])
        self.assertEqual(list(payloads), [('a.py', 'alpha'), ('b.py', 'beta')])
        sources['a.py'] = 'manifest'
        self.assertEqual(sources['a.py'], 'manifest')
        self.assertEqual(list(sources), ['a.py', 'b.py'])

    def test_lazy_machine_assessment_matches_complete_original(self):
        from datacollect.machine_checks import assess
        from tests.test_machine_checks import CODE, MIT
        source = material(text=CODE)
        source['licenses'] = [dict(path='LICENSE', text=MIT.decode())]
        raw = json.dumps(source).encode()
        row = row_for(source)
        with patch('datacollect.reference.checks', return_value=None):
            text, note = assembly.build(row, raw)
            boundary = dict(sha=source['sha'], license_path='LICENSE', license_paths=['LICENSE'])
            row.update(pipeline.build_boundary(row, raw, MIT, boundary,
                                               raw_key='raw/example', rights_key='rights/example'))
            row.update(token_count=32000, **{key: note[key] for key in
                       ('domain', 'primary_language', 'type', 'author')})
            expected = assess(row, text, MIT, note, raw)
            with TemporaryDirectory() as work:
                path = Path(work) / 'input.json'
                path.write_bytes(raw)
                staged = stage_source_json(path, work)
                try:
                    actual = assess(row, text, MIT, note, staged, parsed=staged.source)
                finally:
                    staged.close()
        self.assertEqual(actual, expected)

    def test_shared_token_count_keeps_safe_boundaries_and_ids_only_standins(self):
        calls = []

        class Tokenizer:
            def encode(self, value, **kwargs):
                calls.append(value)
                return SimpleNamespace(ids=list(value))

        text = 'alpha\n  beta\ngamma\nfinal'
        self.assertEqual(count_encoded_tokens(Tokenizer(), text, chunk_safe=True, chunk_chars=4), len(text))
        self.assertEqual(''.join(calls), text)
        self.assertGreater(len(calls), 1)
        spec = dict(pre_tokenizer=dict(type='Sequence', pretokenizers=[
            dict(type='Split', behavior='Isolated', pattern=dict(Regex=_QWEN_CHUNK_REGEX)),
            dict(type='ByteLevel')]))
        self.assertTrue(qwen_chunk_safe(spec))
        spec['added_tokens'] = [dict(content='special\ncontrol')]
        self.assertFalse(qwen_chunk_safe(spec))

    def test_preview_fetch_deferral_does_not_write_state(self):
        from datacollect.git_material import RepoCostDeferred
        store = SimpleNamespace(defer_repo_cost=Mock())
        with patch('datacollect.assembly.build'):
            outcome = pipeline.process(store, dict(kind='repo'), Mock(),
                fetcher=Mock(side_effect=RepoCostDeferred('budget', budget_kind='estimate')), preview=True)
        self.assertEqual(outcome['reason_code'], 'repo_estimate_deferred')
        store.defer_repo_cost.assert_not_called()

    def test_preview_resource_failure_cleans_staging_without_writing_state(self):
        with TemporaryDirectory() as work:
            staged = stage_source(material(), work)
            path = staged.path
            store = SimpleNamespace(work=Path(work), defer_repo_cost=Mock())
            row = dict(kind='repo')

            def fail(*args, fetch_source, **kwargs):
                fetch_source(store, row)
                raise ResourceLimitError('SSD is full')

            with patch('datacollect.pipeline._process_item', side_effect=fail):
                result = pipeline.process(store, row, Mock(),
                                          fetcher=lambda *_: (staged, b'license', {}), preview=True)
            self.assertEqual(result['reason_code'], 'repo_process_deferred')
            store.defer_repo_cost.assert_not_called()
            self.assertFalse(path.exists())
            self.assertNotIn('_stream_repo_raw', row)


if __name__ == '__main__':
    unittest.main()
