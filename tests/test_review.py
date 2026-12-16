"""Regression cases from the independent pilot review."""
from pathlib import Path
import json
import os
import tempfile
import time
import unittest
from unittest.mock import Mock

from datacollect.preview import export, readback, sample, verify
from datacollect.store import Store, WORK, runtime_work
from datacollect.text import clean


class ReviewTests(unittest.TestCase):
    def test_contact_aliases_without_renaming_identifiers(self):
        raw = (b'# Contact (dev_AT_example_DOT_org)\n:contact: dev_at_example_dot_org\n'
               b'# dev@example.org\nlook_at_this_dot_product = point_at_x\n')
        body, note = clean(raw)
        self.assertEqual(body.count('ANON_EMAIL_1'), 3)
        self.assertEqual(note['anonymized_unique_values'], {'email': 1})
        self.assertIn('look_at_this_dot_product = point_at_x', body)

    def test_readback_checks_decoded_text_and_meta(self):
        row = dict(item_id=131, channel='GitHub', project='org/repo', domain='Test',
                   primary_language='Python', type='code', token_count=32768, url='https://example.org')
        obj = sample(row, 'import dataclasses\n@dataclasses.dataclass\nclass Row: pass\n')
        counter = Mock()
        counter.count.return_value = 32768
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / 'test.jsonl'
            path.write_text(json.dumps(obj) + '\n')
            self.assertEqual(readback(path, counter)[1]['rows'], 1)
            for bad in (dict(obj, text='# (help_AT_example_DOT_org)'),
                        dict(obj, text='help@example.org'),
                        dict(obj, meta=dict(obj['meta'], url='mailto:help@example.org'))):
                path.write_text(json.dumps(bad) + '\n')
                with self.assertRaisesRegex(ValueError, 'email'):
                    readback(path, counter)

    def test_preserve_code_expressions(self):
        code = ('phone = contact.number\nmobile = settings.mobile or False\n'
                'social_account = profile.name\nphone = 123456 - 123456\n')
        self.assertEqual(clean(code.encode())[0], code)

    def test_same_social_account_keeps_one_alias(self):
        body, note = clean(b'social_account = "@example"\n# social_account: @example\n')
        self.assertEqual(note['anonymized_unique_values'], {'labelled_identifier': 1})
        self.assertEqual(body.count('ANON_LABELLED_IDENTIFIER_1'), 2)

    def test_anonymize_literals_and_sentence_end(self):
        raw = b'phone = "+1 212 555 0100"\n# Email help@example.org.\n# Also help@example.org!\n'
        body, _ = clean(raw)
        self.assertNotIn('212 555', body)
        self.assertNotIn('help@', body)
        self.assertIn('ANON_EMAIL_1.', body)
        self.assertEqual(body.count('ANON_EMAIL_1'), 2)

    def test_empty_preview_is_not_verified(self):
        with tempfile.TemporaryDirectory(dir=runtime_work()) as directory:
            path = Path(directory) / 'empty.jsonl'
            path.touch()
            with self.assertRaises(ValueError):
                readback(path, None)

    def test_verify_checks_entire_preview(self):
        WORK.mkdir(exist_ok=True)
        db, counter = Mock(), Mock()
        db.query.return_value = [{'acquired': 1}]
        counter.count.return_value = 32768
        with tempfile.TemporaryDirectory(dir=runtime_work()) as folder:
            base = Path(folder)
            candidates = []
            for i in (1, 2):
                path = base / f'body{i}'
                path.write_text(f'body {i}', encoding='utf-8')
                candidates.append(dict(item_id=i, text_location=str(path), sample_group='pilot',
                                       status='pending_review', channel='GitHub', project=f'org/project{i}',
                                       domain='Test', primary_language='Python', type='code', token_count=32768,
                                       url='https://example.invalid/file'))
            db.items.return_value = candidates
            export(db, [1, 2], counter, base)
            self.assertEqual(verify(base, counter)['rows'], 2)
            data = base / 'data/part-000001.jsonl'
            csv = base / 'metadata.csv'
            self.assertIn('source,GitHub,count,2,', csv.read_text())
            for path in (csv, base / 'README.md', base / '质检抽检报告.md'):
                with self.subTest(path=path.name):
                    old = path.read_bytes()
                    path.write_bytes(b'')
                    with self.assertRaises(ValueError):
                        verify(base, counter)
                    path.write_bytes(old)
            first = json.loads(data.read_text().splitlines()[0])
            data.write_text(json.dumps(first) + '\n', encoding='utf-8')
            with self.assertRaisesRegex(ValueError, 'totals'):
                verify(base, counter)

    @unittest.skipUnless(os.getenv('DATACOLLECT_MYSQL_TESTS') == '1', 'Requires trial MySQL')
    def test_recycled_worker_name_cannot_finish_old_attempt(self):
        db = Store()
        self.addCleanup(db.close)
        item = db.register(dict(channel='Test', project=f'review/{time.time_ns()}',
                                kind='code', native_key='stale.py', url='test', rights_url='test',
                                domain='Test', primary_language='Python', type='fixture', expected_bytes=1),
                           'test')
        old = db.claim([item], 'same-worker')
        db.retry(item, 'Worker stopped', 'same-worker')
        current = db.claim([item], 'same-worker')
        with self.assertRaises(ValueError):
            db.finish(old, 'failed', 'late write')
        db.finish(current, 'rejected', 'test only')
        attempts = db.query('SELECT outcome FROM attempt WHERE item_id=%s ORDER BY attempt_id', (item,))
        self.assertEqual([r['outcome'] for r in attempts], ['interrupted', 'rejected'])
