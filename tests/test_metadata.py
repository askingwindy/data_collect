"""Decoded two-line metadata and assembly checks."""
import json
import os
from unittest.mock import patch
import unittest
from hashlib import sha256
from tempfile import TemporaryDirectory
from pathlib import Path

from datacollect.assembly import build
from datacollect.preview import readback, sample, validate_sample
from tests.assembly_fixtures import material, row_for


def fixture(kind='repo'):
    data = material(kind)
    data['files'].append(dict(path='img/logo.png', size=32, why='asset'))
    if kind == 'pr':
        data['commits'][0]['patches'].append(dict(path='img/logo.png', why='asset'))
    text, note = build(row_for(data), json.dumps(data).encode())
    return sample(dict(processing_note=json.dumps(note), token_count=32000), text)


class MetadataTests(unittest.TestCase):
    def test_explicit_order_floor_sha_and_types(self):
        for kind in ('repo', 'pr'):
            obj = fixture(kind)
            self.assertIs(validate_sample(obj), obj)
            self.assertEqual(obj['id'], sha256(obj['text'].encode()).hexdigest())
            self.assertEqual(list(obj['meta']), ['source','domain','primary_language','token_count','type',
                             'public_date','url','author','vuln_related','is_truncated','cleaning_status','assembly'])
            for field, value in [('is_truncated', 1), ('vuln_related', 0), ('author', 'null'), ('author', 3),
                                 ('public_date', '2024-02-30'), ('public_date', '20240501'), ('domain', 'Test'),
                                 ('primary_language', []), ('token_count', 31999), ('token_count', 32000.0),
                                 ('type', 'Code'), ('source', 'GitHub')]:
                with self.subTest(kind=kind, field=field, value=value):
                    with self.assertRaises(ValueError):
                        validate_sample(dict(obj, meta=dict(obj['meta'], **{field:value})))
            with self.assertRaises(ValueError):
                validate_sample(dict(obj, id='dc-000000000001'))
            with self.assertRaises(ValueError):
                validate_sample(dict(obj, meta=dict(reversed(list(obj['meta'].items())))))

    def test_two_line_limits_use_decoded_utf8_bytes(self):
        for kind in ('repo', 'pr'):
            obj = fixture(kind)
            field = f'DATACOLLECT_{kind.upper()}_MAX_BYTES'
            n = len(obj['text'].encode())
            with patch.dict(os.environ, {field: str(n - 1)}):
                if kind == 'pr':
                    with self.assertRaises(ValueError):
                        validate_sample(obj)
                else:
                    validate_sample(obj)
            with patch.dict(os.environ, {field: str(n)}):
                validate_sample(obj)

    def test_repo_coverage_omissions_and_commit(self):
        for key, bad in [('order', 'descending'), ('files_included', True), ('coverage', 2),
                         ('coverage_text', False), ('asset_bytes', -1), ('omitted_parts', ['a.py']),
                         ('omitted_total', 0), ('omitted_counts', {'asset': True}), ('description', ' '),
                         ('parts', [dict(role='file', path='a.py', url='https://example.com/a.py')])]:
            with self.subTest(key=key), self.assertRaises(ValueError):
                obj = fixture()
                obj['meta']['assembly'][key] = bad
                validate_sample(obj)

    def test_pr_review_counts_commit_blob_changes_and_privacy(self):
        for index, key, bad in [(0,'path','pull/1'), (1,'desc','user@example.com'), (1,'path','bad'),
                                (2,'path','b'*40), (2,'n',True), (2,'n',2), (3,'blob','HEAD')]:
            with self.subTest(index=index, key=key), self.assertRaises(ValueError):
                obj = fixture('pr')
                obj['meta']['assembly']['parts'][index][key] = bad
                validate_sample(obj)
        for key, bad in [('merged_date', None), ('merged_date', '2019-01-01'),
                         ('change_kinds', {'tiny': 0}), ('change_kinds', {'other': 1}),
                         ('omitted_parts', [dict(role='patch', why='phone: 13800138000')])]:
            with self.subTest(key=key), self.assertRaises(ValueError):
                obj = fixture('pr')
                if bad == '2019-01-01':
                    obj['meta']['public_date'] = '2020-01-01'
                obj['meta']['assembly'][key] = bad
                validate_sample(obj)

    def test_readback_rejects_non_boolean_or_repeated_json_key(self):
        obj = fixture()
        value = json.dumps(obj)
        with TemporaryDirectory() as directory:
            path = Path(directory)/'data.jsonl'
            for bad in (value.replace('"format_normalized": true', '"format_normalized": 1'),
                        value.replace('"id":', '"id": "hidden", "id":')):
                path.write_text(bad + '\n')
                with self.assertRaisesRegex(ValueError, 'line 1'):
                    readback(path, None)
