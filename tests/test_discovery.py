"""Offline GitHub discovery with real origin validation and registration code."""
import gzip
import io
import json
import os
import tarfile
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch
from urllib.error import HTTPError

from datacollect import http_client as http
from datacollect.discovery import apply_batch_transport, discover
from datacollect.pipeline import manifest, validate_origin

REF = 'a' * 40


def tree(*files, truncated=False):
    entries = [dict(type='tree', path='src', mode='040000')]
    for path, size, *mode in files:
        entries.append(dict(path=path, type='blob', size=size, mode=mode[0] if mode else '100644'))
    return json.dumps(dict(tree=entries, truncated=truncated)).encode()


def archive():
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode='w') as writer:
        for key, size in [('COPYING', 8), ('src/a.py', 128001)]:
            info = tarfile.TarInfo(f'demo-{REF}/' + key)
            info.size = size
            writer.addfile(info, io.BytesIO(b'x' * size))
    return gzip.compress(buf.getvalue())


class DiscoveryTest(unittest.TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.out = Path(folder.name)
        self.projects = self.out / 'projects.csv'
        self.projects.write_text(f'project,domain,commit\nAcme/demo,Data,{REF}\n')
        self.api = self.enterContext(patch('datacollect.discovery.http_client.get_bytes'))
        self.git = self.enterContext(patch('datacollect.discovery.subprocess.run'))
        self.stream = self.enterContext(patch('datacollect.discovery.http_client.get_stream'))

    def scan(self, **options):
        return discover(self.projects, self.out, **options)

    def objects(self):
        return {r['native_key']: r for r in map(json.loads, (self.out / 'objects.jsonl').read_text().splitlines())}

    def test_scope_pin_alias_and_replay(self):
        self.projects.write_text('project,domain,upstream\nMirror/demo,Data,Acme/demo\nacme/demo,Data,\n'
                                 'Acme/demo,Other,\n')
        self.git.return_value.stdout = 'b' * 40 + '\trefs/remotes/origin/HEAD\n' + REF + '\tHEAD\n'
        self.api.return_value = tree(('LICENSE', 8), ('NOTICE', 5), ('src/NOTICE', 2),
                                     ('src/LICENSE.txt', 4), ('other/COPYING', 3), ('src/a #1.py', 255000))
        report = self.scan()
        self.assertEqual([p['status'] for p in report['projects']], ['complete', 'duplicate', 'duplicate'])
        self.assertEqual(report['projects'][2]['reason'], 'conflicting_upstream_metadata')
        self.api.assert_called_once_with(f'https://api.github.com/repos/Acme/demo/git/trees/{REF}?recursive=1')
        row, = manifest(self.out / 'manifest.csv')
        self.assertEqual(row['url'], f'https://raw.githubusercontent.com/Acme/demo/{REF}/src/a%20%231.py')
        self.assertEqual(row['rights_url'], f'https://github.com/Acme/demo/blob/{REF}/src/LICENSE.txt')
        self.assertEqual(self.objects()['src/a #1.py']['materials'], ['src/NOTICE', 'src/LICENSE.txt', 'NOTICE', 'LICENSE'])
        self.assertTrue(self.scan()['projects'][0]['cached'])
        self.git.assert_called_once()
        self.api.assert_called_once()

    def test_batch_transport_uses_actual_subset_commit_and_tree_origin(self):
        self.api.return_value = tree(('LICENSE', 20), ('src/a #.py', 230000), ('b.py', 200000),
                                     ('c.py', 140000), ('d.py', 150000))
        p, = self.scan()['projects']
        objects = self.objects()
        rows = manifest(self.out / 'manifest.csv')
        targets = [(row, dict(objects[row['native_key']], commit=REF, tree_source='api',
                              blob_bytes=p['blob_bytes'])) for row in rows]
        apply_batch_transport(targets[:2])
        self.assertEqual([validate_origin(row) for row in rows], ['github_raw'] * 4)
        targets[-1][1]['commit'] = 'b' * 40
        with self.assertRaisesRegex(ValueError, 'fixed commit'):
            apply_batch_transport(targets[-1:])
        for key in ('url', 'rights_url'):
            targets[-1][0][key] = targets[-1][0][key].replace(REF, 'b' * 40)
        apply_batch_transport(targets)
        self.assertEqual([validate_origin(row) for row in rows], ['archive'] * 3 + ['github_raw'])
        self.assertTrue(rows[0]['url'].endswith('#src/a%20%23.py'))
        self.assertTrue(rows[0]['rights_url'].endswith('#LICENSE'))
        for row, obj in targets:
            for key in ('url', 'rights_url'):
                row[key] = row[key].replace('b' * 40, REF)
            obj.update(commit=REF, blob_bytes=49*1024**2)
        apply_batch_transport(targets)
        self.assertTrue(all(validate_origin(row) == 'github_raw' for row in rows))
        targets[0][1]['tree_source'] = 'archive'
        apply_batch_transport(targets[:1])
        self.assertEqual(validate_origin(rows[0]), 'archive')
        self.assertEqual(rows[0]['expected_bytes'], 230000)

    def test_archive_inventory_default_and_auto_preserve_exported_lengths_for_one_member(self):
        self.stream.side_effect = lambda url, consumer: consumer(io.BytesIO(archive()))
        for mode in (None, 'auto'):
            p, = self.scan(tree_source='archive', transport=mode)['projects']
            self.assertEqual(p['transport'], 'archive')
            row, = manifest(self.out / 'manifest.csv')
            self.assertEqual(validate_origin(row), 'archive')
            self.assertEqual(row['expected_bytes'], '128001')
        self.stream.assert_called_once()

    def test_stratification_limits_and_hints(self):
        self.api.return_value = tree(('LICENSE', 3), ('src/logic.py', 128000), ('src/worker.cc', 511999),
                                     ('test/demo.py', 500000), ('vendor/b.js', 500000), ('src/header.h', 510000),
                                     ('a.rs', 64000), ('b.go', 127999), ('c.cs', 63999), ('d.c', 512000),
                                     ('gen.cpp', 512001), ('e.sql', 320000), ('f.py', 420000, '120000'),
                                     ('g.py', 9 * 1024**2), ('../x.py', 202000))
        p, = self.scan(limits=dict(main=2, small=1, large=1), transport='auto')['projects']
        self.assertEqual(p['blobs'], sum(p['excluded'].values()) + 4)
        rows = manifest(self.out / 'manifest.csv')
        self.assertEqual([r['native_key'] for r in rows], ['src/worker.cc', 'src/logic.py', 'b.go', 'd.c'])
        # Four targets save three slots, but the unselected 9 MiB object makes this export too expensive.
        self.assertTrue(all(validate_origin(r) == 'github_raw' for r in rows))
        objs = self.objects()
        self.assertEqual(objs['test/demo.py']['flags'], ['test'])
        self.assertEqual(objs['vendor/b.js']['flags'], ['vendor'])
        self.assertEqual(objs['a.rs']['band'], 'small')
        for path, reason in [('c.cs', 'under_minimum'), ('e.sql', 'unsupported_language'), ('f.py', 'not_regular'),
                             ('g.py', 'oversize'), ('../x.py', 'invalid_path'), ('a.rs', 'limit')]:
            self.assertEqual(objs[path]['reason'], reason)

    def test_fault_isolation_and_no_notice_substitution(self):
        self.projects.write_text('project,domain,commit\n' + ''.join(f'Acme/{p},Data,{REF}\n' for p in 'abcde'))
        self.api.side_effect = [HTTPError('url', 429, 'rate limited', {}, None),
                                tree(('LICENSE', 1), ('cut.py', 250000), truncated=True),
                                tree(('NOTICE', 1), ('other/LICENSE', 1), ('src/no.py', 250000)),
                                tree(('a.py', 200000), ('a.py', 200000)),
                                tree(('LICENSE', 12), ('src/ok.py', 250000))]
        rows = self.scan()['projects']
        self.assertEqual([r['status'] for r in rows], ['error', 'truncated', 'complete', 'error', 'complete'])
        self.assertIn('429', rows[0]['reason'])
        self.assertEqual(rows[2]['excluded']['no_license'], 1)
        self.assertEqual(rows[2]['reason'], 'zero_selected')
        self.assertEqual([r['native_key'] for r in manifest(self.out / 'manifest.csv')], ['src/ok.py'])

    def test_streaming_archive_damaged_tail_and_per_repo_override(self):
        self.projects.write_text(f'project,domain,commit,tree_source,transport\n'
                                 f'Acme/demo,Data,{REF},archive,raw\n')
        data = archive()
        self.stream.side_effect = lambda url, consumer: consumer(io.BytesIO(data[:-4]))
        self.assertEqual(self.scan()['projects'][0]['status'], 'error')
        self.assertFalse((self.out / 'trees/acme/demo/archive.json').exists())
        self.stream.side_effect = lambda url, consumer: consumer(io.BytesIO(data))
        p, = self.scan(transport='archive')['projects']
        self.assertEqual(p['selected'], 1)
        self.assertEqual(validate_origin(manifest(self.out / 'manifest.csv')[0]), 'github_raw')
        self.api.assert_not_called()

    @patch('datacollect.discovery.Store')
    def test_register_after_validation_rescan_and_conflicting_commit(self, store_type):
        self.api.return_value = tree(('LICENSE', 10), ('x.py', 230000), ('y.go', 210000))
        self.scan()
        def register(row):
            self.assertEqual(len(manifest(self.out / 'manifest.csv')), 2)
            self.assertEqual(json.loads((self.out / 'discovery.json').read_text())['projects'][0]['selected'], 2)
            if row['native_key'] == 'y.go':
                raise ValueError('Existing registration differs')
            return 48
        store_type.return_value.register.side_effect = register
        result = self.scan(register=True)
        self.assertEqual(result['ids'], [48])
        self.assertEqual(result['register_errors'][0]['native_key'], 'y.go')
        evidence = {name: (self.out / name).read_bytes() for name in ('manifest.csv', 'objects.jsonl', 'discovery.json')}
        self.assertEqual(self.scan(register=True)['ids'], [48])
        self.projects.write_text('project,domain,commit\nAcme/demo,Data,' + 'b'*40 + '\n')
        with self.assertRaisesRegex(ValueError, 'Registered batch differs'):
            self.scan(register=True)
        self.assertEqual(store_type.return_value.register.call_count, 4)
        self.assertIn('Commit differs', (self.out / 'rescan.json').read_text())
        for name, content in evidence.items():
            self.assertEqual(content, (self.out / name).read_bytes())


class TransportIsolationTest(unittest.TestCase):
    @patch('datacollect.discovery.Store')
    def test_redirect_repair_preserves_only_reused_inventory_costs(self, store_type):
        stable = tree(('LICENSE', 50), ('src/a.py', 200000))
        moved = tree(('COPYING', 20), ('src/b.cc', 140000))
        pool = Mock()
        pool.request.side_effect = [
            Mock(status=200, headers={}, read=io.BytesIO(stable).read),
            Mock(status=301, reason='Moved', headers={'Location': 'https://other.invalid/redirect'}),
            Mock(status=200, headers={}, read=io.BytesIO(moved).read),
        ]
        store_type.return_value.register.side_effect = [11, 12]
        with (TemporaryDirectory() as folder, patch.object(http, '_next', {}),
              patch.object(http, 'proxy_bypass', return_value=True),
              patch.object(http, '_pool', return_value=pool),
              patch.object(http, '_totals', dict(requests=0, bytes_in=0)),
              patch('datacollect.discovery.subprocess.run', return_value=Mock(stdout=f'{REF}\tHEAD\n')),
              patch.dict(os.environ, DATACOLLECT_HTTP_INTERVAL='0', DATACOLLECT_GITHUB_TOKEN='')):
            projects = Path(folder) / 'input.csv'
            initial = f'project,domain,commit,upstream\nAcme/stable,Data,,\nOld/demo,Data,{REF},'
            projects.write_text(initial + '\n')
            first = discover(projects, folder)
            failure = first['projects'][1]
            self.assertIn('301', failure['reason'])
            self.assertIn('upstream', failure['reason'])
            self.assertEqual(failure['status'], 'error')
            self.assertEqual(pool.request.call_count, 2)
            projects.write_text(initial + 'New/demo\n')
            result = discover(projects, folder, register=True)
            self.assertEqual(result['ids'], [11, 12])
            self.assertEqual(pool.request.call_count, 3)
            self.assertIn('/repos/New/demo/git/trees/' + REF, pool.request.call_args.args[1])
            rows = json.loads((Path(folder) / 'discovery.json').read_text())['projects']
            self.assertEqual([r['cached'] for r in rows], [True, False])
            self.assertEqual([r['requests'] for r in rows], [1, 1])
            self.assertEqual([r['bytes_in'] for r in rows], [len(stable), len(moved)])
            self.assertEqual([r['git_lookups'] for r in rows], [1, 0])
            self.assertEqual(http.stats()['requests'], 3)  # Includes the failed origin only here.

    def test_api_limit_cooldown_and_oversize_do_not_block_next_archive(self):
        def response(data, code=200, **headers):
            return Mock(status=code, reason='fixture', headers=headers, read=io.BytesIO(data).read)

        data = archive()
        pool = Mock()
        pool.request.side_effect = [
            response(b' ' * 1024),
            response(b'', 403, **{'Retry-After': '600'}),
            response(data + bytes(2048)),
            response(data),
        ]
        get_bytes = http.get_bytes
        with (TemporaryDirectory() as folder, patch.object(http, '_next', {}),
              patch.object(http, 'proxy_bypass', return_value=True),
              patch.object(http, '_pool', return_value=pool),
              patch.object(http, '_totals', dict(requests=0, bytes_in=0)),
              patch.object(http, 'get_bytes', lambda url: get_bytes(url, max_bytes=512)),
              patch('datacollect.origins.MAX_ARCHIVE_BYTES', len(data) + 1),
              patch.dict(os.environ, DATACOLLECT_HTTP_INTERVAL='0', DATACOLLECT_GITHUB_TOKEN='')):
            projects = Path(folder) / 'input.csv'
            projects.write_text('project,domain,commit,tree_source\n'
                                + ''.join(f'Acme/{p},Data,{REF},api\n' for p in ['big', 'limited', 'deferred'])
                                + ''.join(f'{o}/demo,Data,{REF},archive\n' for o in ['Other', 'Acme']))
            rows = discover(projects, folder)['projects']
            self.assertEqual([r['status'] for r in rows], ['error'] * 4 + ['complete'])
            self.assertEqual([r['requests'] for r in rows], [1, 1, 0, 1, 1])
            self.assertEqual([r['bytes_in'] for r in rows], [513, 0, 0, len(data) + 2, len(data)])
            self.assertIn('byte limit', rows[0]['reason'])
            self.assertIn('403', rows[1]['reason'])
            self.assertIn('429', rows[2]['reason'])
            self.assertIn('Compressed archive', rows[3]['reason'])
            self.assertEqual(rows[4]['selected'], 1)
            self.assertEqual(pool.request.call_count, 4)


if __name__ == '__main__':
    unittest.main()
