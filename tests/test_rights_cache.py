"""Synthetic pinned responses only. No public network or business database."""
import io
import json
import multiprocessing
import time
import unittest
from concurrent.futures import ProcessPoolExecutor
from email.message import Message
from http.client import IncompleteRead
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

from datacollect.objects import Objects
from datacollect.origins import RFC_RIGHTS, RFC_RIGHTS_FETCH
from datacollect.pipeline import fetch, read_rights, retain


def item(i=1, project='example/demo', commit='a' * 40, witness='LICENSE'):
    return dict(item_id=i, attempt_id=i, project=project, channel='GitHub', kind='code',
                native_key=f'{i}.py', expected_bytes=2,
                url=f'https://raw.githubusercontent.com/{project}/{commit}/{i}.py',
                rights_url=f'https://github.com/{project}/blob/{commit}/{witness}')


def response(url, data=b'terms', length=None):
    result = io.BytesIO(data)
    result.status, result.url, result.headers = 200, url, Message()
    result.headers['Content-Type'] = 'text/plain'
    result.headers['Content-Length'] = str(len(data) if length is None else length)
    return result


def collect(work, i):
    store = Mock(work=work, objects=Objects(work))
    row = item(i)

    def download(url, redirect):
        if url == row['url']:
            return response(url, b'x\n')
        time.sleep(.1)
        return response(url)

    with patch('datacollect.pipeline.open_native', side_effect=download) as opened:
        raw, rights, note = fetch(store, row)
        retain(store, row, raw, rights, note)
    updates = [args for (query, args), _ in store.execute.call_args_list if 'rights_' in query]
    return note, opened.call_count, updates


class RightsCacheTests(unittest.TestCase):
    def setUp(self):
        self.work = Path(self.enterContext(TemporaryDirectory()))
        self.store = Mock(work=self.work)

    def test_two_processes_one_get_and_separate_attempt_evidence(self):
        ctx = multiprocessing.get_context('spawn')
        barrier = ctx.Barrier(2)
        with ProcessPoolExecutor(2, mp_context=ctx, initializer=barrier.wait, initargs=(15,)) as pool:
            results = list(pool.map(collect, [self.work] * 2, [1, 2]))
        self.assertEqual(sorted(calls for _, calls, _ in results), [1, 2])
        for i, (note, calls, updates) in enumerate(results, start=1):
            self.assertIs(note['rights_cache_hit'], calls == 1)
            self.assertEqual(updates, [] if calls == 1 else [(1, i), (5, i)])
            self.assertEqual(note['rights_reference_url'], item(i)['rights_url'])
            self.assertEqual(note['rights_final_url'], item(i)['url'].rsplit('/', 1)[0] + '/LICENSE')
            self.assertEqual(note['rights_location'], f'rights/{i}/{i}.txt')
            self.assertEqual((self.work / note['rights_location']).read_bytes(), b'terms')
            self.assertEqual(note['rights_bytes'], 5)
            self.assertEqual(note['rights_status'], 'candidate_unreviewed')
            prior = dict(item(i), boundary_note=json.dumps(note), raw_location=f'raw/{i}/{i}.bin',
                         rights_location=note['rights_location'], attempt_id=i + 2)
            self.store.objects = Objects(self.work)
            with patch('datacollect.pipeline.open_native', side_effect=AssertionError('unexpected request')):
                _, _, reused = fetch(self.store, prior)
            self.assertFalse(reused['rights_cache_hit'])

    def test_scope_and_corruption_require_fresh_material(self):
        rows = [item(), item(commit='b' * 40), item(project='demo/example'), item(witness='src/LICENSE')]
        with patch('datacollect.pipeline.open_native', side_effect=lambda url, _: response(url, url.encode())) as get:
            first = read_rights(self.store, rows[0])
            entry, = self.work.rglob('*.bin')
            entry.write_bytes(entry.read_bytes()[:-1])
            self.assertEqual(read_rights(self.store, rows[0]), first)
            for row in rows[1:]:
                self.assertNotEqual(read_rights(self.store, row), first)
            other = next(p for p in self.work.rglob('*.bin') if p != entry)
            entry.write_bytes(other.read_bytes())
            self.assertEqual(read_rights(self.store, rows[0]), first)
            self.assertEqual(read_rights(self.store, rows[0]), first)
            self.assertEqual(get.call_count, 6)

    def test_unpinned_mismatched_redirected_and_rfc_requests_are_not_cached(self):
        rows = [item(commit='main'), dict(item(), url=item(commit='b' * 40)['url']),
                item(witness='LICENSE?preview=1'), item(),
                dict(channel='RFC Editor', rights_url=RFC_RIGHTS, attempt_id=3)]
        with patch('datacollect.pipeline.open_native', side_effect=lambda url, _: response(url)) as get:
            for row in rows * 2:
                proof = dict(final_url=item(2)['url']) if row == item() else {}
                read_rights(self.store, row, proof)
                self.assertFalse(proof['rights_cache_hit'])
            self.assertEqual(get.call_count, 10)
            self.assertEqual(proof['rights_final_url'], RFC_RIGHTS_FETCH)

    def test_incomplete_response_not_published_and_cache_error_does_not_retry(self):
        with patch('datacollect.pipeline.open_native', side_effect=lambda url, _: response(url, length=6)):
            with self.assertRaises(IncompleteRead):
                read_rights(self.store, item())
        with (patch('datacollect.pipeline.open_native', side_effect=lambda url, _: response(url)) as get,
              patch.object(Path, 'replace', side_effect=OSError('cache full'))):
            self.assertEqual(read_rights(self.store, item()), b'terms')
            get.assert_called_once()
        self.assertFalse(list(self.work.rglob('*.bin')))
