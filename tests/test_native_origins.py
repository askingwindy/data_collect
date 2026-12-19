"""Regression coverage for the real manifest/fetch integration boundaries."""
import csv
import gzip
import io
import json
import sys
import tarfile
import unittest
from contextlib import redirect_stdout
from email.message import Message
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

from datacollect.origins import RFC_RIGHTS, read_archive_members
from datacollect.objects import Objects
from datacollect.pipeline import retain, fetch, manifest, validate_origin, FIELDS
from datacollect.preview import export
from datacollect.text import clean
from scripts import review_queue, screen_candidates
from scripts.audit_survey import audit

PROJECT = 'example/demo'
REF = 'a' * 40
ROOT = f'demo-{REF}'
ARCHIVE = f'https://codeload.github.com/{PROJECT}/tar.gz/{REF}'
NATIVE = 'src/main.py'
RFC = b'Request for Comments: 9110\n\nExample fixture.\n'


def row(**updates):
    return dict(dict(channel='GitHub', project=PROJECT, kind='code', native_key=NATIVE,
                     url=ARCHIVE + '#' + NATIVE, rights_url=ARCHIVE + '#LICENSE',
                     domain='test', primary_language='Python', type='fixture', expected_bytes=2),
                **updates)


def rfc(**updates):
    return row(**dict(dict(channel='RFC Editor', project='IETF RFC', kind='standard',
                           native_key='rfc9110', url='https://www.rfc-editor.org/rfc/rfc9110.txt',
                           rights_url=RFC_RIGHTS, primary_language='text/plain', expected_bytes=len(RFC)),
                      **updates))


def make_tar(members=None):
    archive = io.BytesIO()
    with tarfile.open(fileobj=archive, mode='w') as builder:
        for name, content in (members if members is not None else
                              [(f'{ROOT}/{NATIVE}', b'x\n'), (f'{ROOT}/LICENSE', b'Rights fixture\n')]):
            entry = tarfile.TarInfo(name)
            entry.size = len(content)
            builder.addfile(entry, io.BytesIO(content))
    return archive.getvalue()


class Response(io.BytesIO):
    status = 200

    def __init__(self, url, content_type, body):
        super().__init__(body)
        self.url = url
        self.headers = Message()
        self.headers['Content-Type'] = content_type
        self.headers['Content-Length'] = str(len(body))


class FixtureStore:
    def __init__(self, work):
        self.work = work
        self.objects = Objects(work)
        self.statements = []
        self.boundaries = []

    def execute(self, statement, args):
        self.statements.append((statement, args))

    def retrieve(self, item, response):
        def download(url, redirect):
            return response if url == response.url else Response(url, 'text/plain', b'Licence fixture')
        with patch('datacollect.pipeline.open_native', side_effect=download):
            raw, rights, note = fetch(self, item)
        retain(self, item, raw, rights, note)
        self.boundaries.append(note.copy())
        item.update(item.pop('_retained'))
        return raw, self.work / item['raw_location'], note


class NativeOriginTests(unittest.TestCase):
    def test_unchanged_manifest_format_accepts_mixed_native_units(self):
        raw = row(url=f'https://raw.githubusercontent.com/{PROJECT}/main/{NATIVE}',
                  rights_url=f'https://github.com/{PROJECT}/blob/main/LICENSE')
        archive = row(native_key='src/other.py', url=ARCHIVE + '#src/other.py')
        with TemporaryDirectory() as directory:
            path = Path(directory) / 'mixed.csv'
            path.write_text(','.join(FIELDS) + '\n' + '\n'.join(
                ','.join(str(record[k]) for k in FIELDS) for record in [raw, archive, rfc()]),
                encoding='utf-8')
            records = manifest(path)
        self.assertEqual([validate_origin(record) for record in records], ['github_raw', 'archive', 'rfc'])

    def test_foreign_archive_and_nonancestor_declarations_rejected(self):
        for invalid in [row(rights_url=ARCHIVE + '#third-party/LICENSE'),
                        row(rights_url=ARCHIVE.replace(PROJECT, 'example/elsewhere') + '#LICENSE'),
                        row(url=ARCHIVE + '#src/%2e%2e/main.py', native_key='src/../main.py'),
                        row(url=ARCHIVE.replace(REF, 'main') + '#' + NATIVE),
                        rfc(url='https://www.ietf.org/rfc/rfc9110.txt'),
                        rfc(native_key='rfc9111')]:
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                validate_origin(invalid)

    def test_archive_body_not_valid_until_tail_and_members_agree(self):
        good_tar = make_tar()
        bad_tars = [good_tar[:2048], good_tar[:2560], good_tar + b'DATA' + b'\0' * 1024,
                    make_tar([(f'{ROOT}/{NATIVE}', b'x\n'), (f'{ROOT}/{NATIVE}', b'y\n'),
                              (f'{ROOT}/LICENSE', b'Rights fixture\n')]),
                    make_tar([(f'{ROOT}/{NATIVE}', b'x\n'), ('other/LICENSE', b'Rights fixture\n')]),
                    make_tar([(f'{ROOT}/{NATIVE}', b'x\n')])]
        transport_failures = [gzip.compress(data) for data in bad_tars]
        good = gzip.compress(good_tar)
        transport_failures.extend([good[:-8], good[:-8] + bytes([good[-8] ^ 1]) + good[-7:]])
        for bad in transport_failures:
            with self.subTest(length=len(bad)), self.assertRaises((ValueError, OSError, EOFError)):
                read_archive_members(io.BytesIO(bad), NATIVE, 'LICENSE', 2, ROOT)
        original, rights, size = read_archive_members(io.BytesIO(good), NATIVE, 'LICENSE', 2, ROOT)
        self.assertEqual((original, rights, size), (b'x\n', b'Rights fixture\n', len(good)))

    def test_archive_fetch_persists_only_original_member_and_unreviewed_rights(self):
        with TemporaryDirectory() as work:
            store = FixtureStore(Path(work))
            obj = row(item_id=5, attempt_id=3)
            data, path, note = store.retrieve(obj, Response(ARCHIVE, 'application/x-gzip', gzip.compress(make_tar())))
            self.assertEqual(path.read_bytes(), data)
            self.assertEqual(data, b'x\n')
            self.assertEqual((store.work / note['rights_location']).read_bytes(), b'Rights fixture\n')
            self.assertEqual(note['rights_status'], 'candidate_unreviewed')
            self.assertEqual(len(store.statements), 3)

    def test_rfc_response_header_identity_checked_before_publication(self):
        with TemporaryDirectory() as work:
            store = FixtureStore(Path(work))
            obj = rfc(item_id=8, attempt_id=4)
            wrong = RFC.replace(b'9110', b'9111')
            with patch('datacollect.pipeline.open_native', return_value=Response(obj['url'], 'text/plain', wrong)) as request:
                with self.assertRaisesRegex(ValueError, 'RFC header'):
                    fetch(store, obj)
            request.assert_called_once()
            self.assertEqual(store.boundaries, [])
            self.assertFalse((store.work / 'raw' / '8' / '4.bin').exists())
            data, _, note = store.retrieve(obj, Response(obj['url'], 'text/plain', RFC))
            self.assertEqual(data, RFC)
            self.assertEqual(note['rights_status'], 'candidate_unreviewed')


class ArchiveAuditTests(unittest.TestCase):
    """Use the fetcher's actual boundary note, files and transfer counter."""

    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.work = Path(tmp.name)
        self.store = FixtureStore(self.work)
        self.items = []
        self.history = []
        self.body = gzip.compress(make_tar())
        self.add(row(), Response(ARCHIVE, 'application/gzip', self.body))

    def add(self, source, response, tokens=1):
        item_id = len(self.items) + 1
        item = dict(source, item_id=item_id, attempt_id=item_id, attempts=1,
                    source_id=1 if source['project'] == PROJECT else 2,
                    token_count=tokens, status='rejected' if tokens < 32000 else 'pending_review')
        raw, path, note = self.store.retrieve(item, response)
        text = clean(raw, item['primary_language'])[0]
        target = self.work / f'{item_id}.txt'
        target.write_bytes(text.encode())
        item.update(text_location=target.name,
                    text_bytes=target.stat().st_size, line_breaks=text.count('\n'))
        self.items.append(item)
        self.history.append(dict(item_id=item_id, attempt_id=item_id, requests=1,
                                 bytes_in=next(args[0] for sql, args in reversed(self.store.statements)
                                               if 'SET bytes_in=' in sql), archive_url=note.get('final_url'),
                                 outcome=item['status']))

    def report(self, preview=None, tokens=1):
        path = self.work / 'manifest.csv'
        with path.open('w', newline='') as stream:
            writer = csv.DictWriter(stream, fieldnames=FIELDS, extrasaction='ignore')
            writer.writeheader()
            writer.writerows(self.items)
        ledger = Mock(work=self.work, objects=self.store.objects)
        ledger.items.return_value = self.items
        ledger.query.side_effect = [[], [], self.history, []]
        with patch('scripts.audit_survey.CounterTokens') as counter:
            counter.return_value.count.return_value = tokens
            return audit(ledger, [path], self.work / 'tokenizer', preview)

    def test_archive_transfer_and_member_have_different_lengths(self):
        for header in (str(len(self.body)), None):
            with self.subTest(header=header):
                self.items[0]['boundary_note'] = json.dumps(dict(self.store.boundaries[0], content_length=header))
                result = self.report()
                self.assertTrue(result['checks_passed'], result['objects'])
                self.assertEqual(result['summary']['historical_received_bytes'], len(self.body))
                self.assertEqual(result['summary']['complete_original_bytes'], 2)
                self.assertEqual(result['objects'][0]['retrieval_evidence']['direct_completed_download_attempt_ids'], [1])

    def test_truncation_or_missing_tail_proof_never_uses_member_length(self):
        truncated = Response(ARCHIVE, 'application/gzip', self.body[:-8])
        with patch('datacollect.pipeline.open_native', return_value=truncated), self.assertRaises(
                (EOFError, ValueError, OSError)):
            fetch(self.store, row(item_id=2, attempt_id=2))
        self.assertEqual(len(self.store.boundaries), 1)
        self.assertFalse((self.work / 'raw/2/2.bin').exists())
        self.assertFalse((self.work / 'rights/2/2.txt').exists())
        for changes in [dict(content_length=str(len(self.body) + 1)), dict(content_length='broken'),
                        dict(compressed_bytes=len(self.body) - 8, content_length=None),
                        dict(compressed_bytes=0), dict(retrieval='incomplete gzip/tar')]:
            with self.subTest(changes=changes):
                self.items[0]['boundary_note'] = json.dumps(dict(self.store.boundaries[0], **changes))
                self.assertFalse(self.report()['checks_passed'])
        self.items[0]['boundary_note'] = json.dumps(self.store.boundaries[0])
        self.history[0]['bytes_in'] = 2
        self.assertFalse(self.report()['checks_passed'])

    def test_truncated_retained_member_is_not_verified(self):
        (self.work / self.items[0]['raw_location']).write_bytes(b'x')
        result = self.report()
        self.assertFalse(result['checks_passed'])
        self.assertFalse(result['objects'][0]['raw_verified'])
        self.assertIn('Retained archive member length', ' '.join(result['objects'][0]['errors']))

    def test_wrong_source_member_commit_or_licence_fails_audit(self):
        for field, value in [('origin', 'github_raw'), ('native_key', 'other.py'), ('received_bytes', 1),
                             ('expected_bytes', 1), ('archive_root', 'demo-main'), ('final_url', ARCHIVE[:-1] + 'b'),
                             ('rights_url', ARCHIVE + '#NOTICE'), ('rights_member', 'NOTICE'),
                             ('rights_location', 'rights/2/2.txt'), ('rights_bytes', 0)]:
            with self.subTest(field=field):
                self.items[0]['boundary_note'] = json.dumps({**self.store.boundaries[0], field: value})
                self.assertFalse(self.report()['checks_passed'])
        self.items[0]['boundary_note'] = json.dumps(self.store.boundaries[0])
        rights = self.work / self.store.boundaries[0]['rights_location']
        rights.write_bytes(b'short')
        self.assertFalse(self.report()['checks_passed'])
        rights.unlink()
        self.assertFalse(self.report()['checks_passed'])

    def test_reuse_requires_ordered_prior_transfer_and_zero_traffic_completion(self):
        item = self.items[0]
        item.update(attempts=2, attempt_id=2)
        with patch('datacollect.pipeline.open_native', side_effect=AssertionError('unexpected network')):
            raw, rights, note = fetch(self.store, item)
            retain(self.store, item, raw, rights, note)
            item.update(item.pop('_retained'))
        item['boundary_note'] = json.dumps(note)
        self.history[0].update(outcome='failed', clean_failed_after_fetch=True)
        self.history.append(dict(item_id=1, attempt_id=2, requests=0, bytes_in=0, outcome='rejected'))
        report = self.report()
        self.assertTrue(report['checks_passed'])
        evidence = report['objects'][0]['retrieval_evidence']
        self.assertEqual(evidence['archive_reuse_attempt_ids'], [2])
        self.assertEqual(evidence['prior_clean_failure_attempt_ids'], [1])
        self.assertEqual(evidence['direct_completed_download_attempt_ids'], [])
        self.assertEqual(report['summary']['historical_received_bytes'], len(self.body))
        with patch.dict(self.history[0], outcome='interrupted', clean_failed_after_fetch=False):
            self.assertTrue(self.report()['checks_passed'])
        for index, changes in [(0, dict(bytes_in=len(self.body) - 1)), (0, dict(clean_failed_after_fetch=False)),
                               (0, dict(attempt_id=3)), (1, dict(requests=1)), (1, dict(bytes_in=1))]:
            with self.subTest(changes=changes), patch.dict(self.history[index], changes):
                self.assertFalse(self.report()['checks_passed'])
        self.history.pop(0)
        item['attempts'] = 1
        self.assertFalse(self.report()['checks_passed'])

    def test_rfc_reuse_after_failed_count_requires_matching_retained_objects(self):
        self.add(rfc(), Response(rfc()['url'], 'text/plain', RFC))
        item = self.items[-1]
        self.history[-1].update(outcome='failed', raw_key=item['raw_location'], rights_key=item['rights_location'])
        item.update(attempts=2, attempt_id=3)
        with patch('datacollect.pipeline.open_native', side_effect=AssertionError('unexpected network')):
            retain(self.store, item, *fetch(self.store, item))
            item.update(item.pop('_retained'))
        self.history.append(dict(item_id=2, attempt_id=3, requests=0, bytes_in=0, outcome='rejected'))
        report = self.report()
        self.assertTrue(report['checks_passed'], report['objects'])
        (self.work / 'raw/2/2.bin').write_bytes(RFC.replace(b'9110', b'9111'))
        self.assertFalse(self.report()['checks_passed'])

    def test_mixed_fetch_preview_screen_and_review_queue(self):
        # Stub counts only to exercise all three sources in the long-text queue.
        self.items[0].update(token_count=32768, status='pending_review')
        self.history[0]['outcome'] = 'pending_review'
        direct = row(native_key='other.py', url=f'https://raw.githubusercontent.com/{PROJECT}/main/other.py',
                     rights_url=f'https://github.com/{PROJECT}/blob/main/LICENSE')
        self.add(direct, Response(direct['url'], 'text/plain', b'y\n'), 32768)
        self.add(rfc(), Response(rfc()['url'], 'text/plain', RFC), 32768)
        preview = self.work / 'preview'
        ledger = Mock(work=self.work, objects=self.store.objects, simulation=False)
        ledger.items.return_value = self.items
        counter = Mock()
        counter.count.return_value = 32768
        with patch('datacollect.preview.WORK', self.work):
            export(ledger, [1, 2, 3], counter, preview)
        result = self.report(preview, 32768)
        self.assertTrue(result['checks_passed'], result['objects'])
        audit_path = self.work / 'audit.json'
        audit_path.write_text(json.dumps(result))
        screening = self.work / 'screening'
        ledger.query.side_effect = [[], [], self.items]
        args = ['screen_candidates', '--documents', str(self.work), '--output', str(screening)]
        with patch('scripts.screen_candidates.Store', return_value=ledger), patch.object(sys, 'argv', args), \
                redirect_stdout(io.StringIO()):
            screen_candidates.main()
        rows, summary = review_queue.run(audit_path, screening, self.work / 'manifest.csv')
        self.assertEqual({r['item_id'] for r in rows}, {1, 2, 3})
        self.assertEqual(summary['automatically_accepted'], 0)
        for attempt in self.history[1:]:
            with self.subTest(item=attempt['item_id']), patch.dict(attempt, bytes_in=len(self.body)):
                failed = self.report(preview, 32768)
                self.assertFalse(failed['checks_passed'])
                self.assertTrue(failed['objects'][0]['checks_passed'])
