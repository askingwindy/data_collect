"""Regression coverage for the real manifest/fetch integration boundaries."""
import gzip
import io
import tarfile
import unittest
from email.message import Message
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from datacollect.origins import RFC_RIGHTS, read_archive_members
from datacollect.pipeline import fetch, manifest, validate_origin, FIELDS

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
        self.statements = []
        self.boundaries = []

    def execute(self, statement, args):
        self.statements.append((statement, args))

    def publish(self, row, path, data, boundary=None):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        if boundary:
            self.boundaries.append(boundary.copy())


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
            with patch('datacollect.pipeline.open_native', return_value=Response(
                    ARCHIVE, 'application/x-gzip', gzip.compress(make_tar()))):
                data, path, note = fetch(store, obj)
            self.assertEqual(path.read_bytes(), data)
            self.assertEqual(data, b'x\n')
            self.assertEqual((store.work / note['rights_location']).read_bytes(), b'Rights fixture\n')
            self.assertEqual(note['rights_status'], 'candidate_unreviewed')
            self.assertEqual(len(store.statements), 2)

    def test_rfc_response_header_identity_checked_before_publication(self):
        with TemporaryDirectory() as work:
            store = FixtureStore(Path(work))
            obj = rfc(item_id=8, attempt_id=4)
            wrong = RFC.replace(b'9110', b'9111')
            with patch('datacollect.pipeline.open_native', return_value=Response(obj['url'], 'text/plain', wrong)):
                with self.assertRaisesRegex(ValueError, 'RFC header'):
                    fetch(store, obj)
            self.assertEqual(store.boundaries, [])
            self.assertFalse((store.work / 'raw' / '8.txt').exists())
            with patch('datacollect.pipeline.open_native', return_value=Response(obj['url'], 'text/plain', RFC)):
                data, _, note = fetch(store, obj)
            self.assertEqual(data, RFC)
            self.assertEqual(note['rights_status'], 'candidate_unreviewed')
