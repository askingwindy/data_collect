"""Real local MySQL fixtures, disposable files and injected OSS adapters."""
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
import io
import json
import os
from pathlib import Path
import random
import signal
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
import unittest
from unittest.mock import Mock, patch

from datacollect import dedup, pair_review
from datacollect.objects import Objects, text_key
from datacollect.signature_index import BASE, BUCKETS, POSTING, stage, publish, valid_blob
from datacollect.signatures import signature, overlap, SIGNATURE_TAG
from datacollect.store import Store


def verify_worker(n):
    db = Store()
    try:
        return pair_review.verify_one(db, str(n))
    finally:
        db.close()


class IndexTests(unittest.TestCase):
    def test_layout_rejects_untagged_data_even_when_lengths_overlap(self):
        for size in (112, 240, 368, 496):
            self.assertFalse(valid_blob(bytes(size)))
        self.assertTrue(valid_blob(SIGNATURE_TAG + bytes(112)))
        self.assertTrue(valid_blob(SIGNATURE_TAG + bytes(368)))

    def test_whole_text_includes_comments_and_imports(self):
        source = 'value = query("SELECT * FROM customers")\n'
        left = signature('# Copyright A\nimport abc\n'+source, 'Python')
        right = signature('# Other comment\nimport xyz\n'+source, 'Python')
        changed = signature(source.replace('customers', 'orders'), 'Python')
        self.assertNotEqual(left[8:120], right[8:120])
        self.assertEqual(left[120:], right[120:])
        self.assertNotEqual(left[8:120], changed[8:120])

    def test_fragment_partition_order_and_zero_hash(self):
        with TemporaryDirectory() as tmp:
            data = [0] * 14 + [0, 31, 15, 31, 2**64 - 1]
            blob = SIGNATURE_TAG + b''.join(v.to_bytes(8, 'big') for v in data)
            root = Path(tmp)
            state, pairs, hot = stage(root, [(8, blob), (1, blob)], b'\x02\x01', 1)
            publish(root, state)
            self.assertEqual(pairs, {(1, 8): dict(logic=14, skel=0, frag=4)})
            self.assertFalse(hot)
            self.assertEqual(len(list(root.glob('*.bin'))), 30)
            self.assertEqual(list(POSTING.iter_unpack((root / 'frag_shard_15.bin').read_bytes())),
                             [(h, n) for h in [15, 31, 2**64-1] for n in (1, 8)])
            self.assertEqual(state['postings'], 36)
            (root / BUCKETS[0]).write_bytes(bytes(3))
            with self.assertRaisesRegex(ValueError, 'Truncated'):
                stage(root, [(1, blob)], b'\x02', 1)

    def test_exactly_200_active_then_201_hot(self):
        with TemporaryDirectory() as tmp:
            rng = random.Random(73)
            rows = [(n, SIGNATURE_TAG + bytes(8) + rng.randbytes(104)) for n in range(1, 202)]
            bits = bytes([255]) * 25 + bytes([1])
            _, pairs, hot = stage(Path(tmp), rows, bits, 1)
            self.assertEqual((len(pairs), len(hot)), (19900, 0))
            _, pairs, hot = stage(Path(tmp), rows, bits[:-1]+bytes([3]), 1)
            self.assertEqual((len(pairs), len(hot), len(hot[0][2])), (0, 1, 201))

    def test_backup_restore_and_corruption(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            bucket = Mock()
            objects = Objects(root, bucket, 'corpus')
            saved = {}
            metadata = {}
            def put(key, stream, headers):
                saved[key] = stream.read()
                metadata[key] = dict(headers, **{'Content-Length': str(len(saved[key]))})
            bucket.put_object.side_effect = put
            bucket.object_exists.side_effect = lambda key: key in saved
            bucket.head_object.side_effect = lambda key: Mock(headers=metadata[key])
            bucket.get_object_to_file.side_effect = lambda key, path: Path(path).write_bytes(saved[key])
            bucket.get_object.side_effect = lambda key: io.BytesIO(saved[key])
            state, _, _ = stage(root, [(1, (SIGNATURE_TAG + bytes(112)))], b'\x02', 1)
            publish(root, state)
            objects.backup_index(root, state['checksums'])
            self.assertEqual(list(saved)[-1], f'corpus/{BASE}/state.json')
            bucket.put_object.reset_mock()
            objects.backup_index(root, state['checksums'])
            self.assertEqual(bucket.put_object.call_count, 1)  # manifest only
            bucket.get_object_to_file.assert_not_called()
            restored = root/'restored'
            dedup.restore(Mock(objects=objects), restored)
            for name in BUCKETS:
                self.assertEqual((restored/name).read_bytes(), (root/name).read_bytes())
            saved[f'corpus/{BASE}/{BUCKETS[1]}'] = b'broken'
            with self.assertRaisesRegex(ValueError, 'Incomplete backup'):
                dedup.restore(Mock(objects=objects), root/'damaged')
            self.assertFalse((root/'damaged'/'state.json').exists())

    def test_small_batch_auto_runs_in_process_without_pool(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            blob = SIGNATURE_TAG + bytes(112)
            with patch('datacollect.signature_index.ProcessPoolExecutor', side_effect=AssertionError('pool should not start')):
                state, pairs, hot = stage(root, [(1, blob), (2, blob)], b'\x06', workers=4)
            self.assertEqual(state['batch'], 2)
            self.assertEqual(pairs, {(1, 2): dict(logic=14, skel=0, frag=0)})
            self.assertFalse(hot)


@unittest.skipUnless(os.getenv('DATACOLLECT_MYSQL_TESTS') == '1' and
                     os.getenv('DATACOLLECT_DB_NAME') == 'datacollect_engine_test', 'Isolated MySQL only')
class MergeTests(unittest.TestCase):
    def test_invalid_signature_needs_rebuild_merge_and_explicit_review(self):
        from datacollect.text_review import resolve_text, text_issues

        number = self.native('fixture/damaged', 1)
        self.db.execute('UPDATE data_text_signature SET sig_blob=%s WHERE text_id=%s', (b'bad', number))
        self.assertEqual(self.merge()['malformed'], [number])
        issue, = text_issues(self.db, number)[0]
        self.assertEqual(issue['check_name'], 'invalid_signature')

        def resolve():
            return resolve_text(self.db, number, 'independent', 'fixture', 'verified', review_id=issue['review_id'])

        with self.assertRaisesRegex(ValueError, 'Rebuild and merge'):
            resolve()
        dedup.rebuild_index(self.db, workers=1)
        with self.assertRaisesRegex(ValueError, 'Rebuild and merge'):
            resolve()
        self.native('fixture/damaged', None)
        self.assertEqual(self.merge()['queued_cpu'], 1)
        self.assertEqual(text_issues(self.db, number)[0], [issue])
        dedup.hold(self.db, number, None, 'hot_bucket', 'another finding')
        state, = resolve()['texts']
        self.assertTrue(state['open_pair'])
        self.assertEqual(state['content_status'], 'pending_human')
        self.assertEqual([r['check_name'] for r in text_issues(self.db, number)[0]], ['hot_bucket'])
        with self.assertRaisesRegex(ValueError, 'unresolved'):
            resolve()

    def test_pending_only_rebuild_leaves_index_empty_and_buffer_unacknowledged(self):
        pending = self.native('fixture/pending', 1)
        self.db.execute('UPDATE data_text_signature SET sig_blob=%s WHERE text_id=%s', (bytes(496), pending))
        report = dedup.rebuild_index(self.db, workers=1)
        self.assertEqual((report['rebuilt'], report['refreshed_pending'], report['postings']), (0, 1, 0))
        self.assertEqual(self.db.query('SELECT dedup_state FROM data_text WHERE text_id=%s', (pending,)),
                         [dict(dedup_state='pending')])
        self.assertEqual(self.merge()['batch'], 1)

    def test_explicit_rebuild_refreshes_pending_layout_without_acknowledging_or_releasing_holds(self):
        checked = self.native('fixture/checked', 1)
        self.merge()
        pending = self.native('fixture/pending', 2)
        self.db.execute('UPDATE data_text_signature SET sig_blob=%s,created_at=NOW(6)-INTERVAL 1 HOUR '
                        'WHERE text_id=%s', (bytes(496), pending))
        before = self.db.query('SELECT * FROM data_text_signature WHERE text_id=%s', (pending,))[0]
        self.db.execute("UPDATE data_text SET content_status='pending_human' WHERE text_id=%s", (pending,))
        report = dedup.rebuild_index(self.db, workers=1)
        after = self.db.query('SELECT * FROM data_text_signature WHERE text_id=%s', (pending,))[0]
        self.assertEqual((report['rebuilt'], report['refreshed_pending']), (1, 1))
        self.assertEqual(after['created_at'], before['created_at'])
        self.assertTrue(after['sig_blob'].startswith(SIGNATURE_TAG))
        self.assertEqual(self.db.query('SELECT content_status,dedup_state FROM data_text WHERE text_id=%s',
                                      (pending,))[0], dict(content_status='pending_human', dedup_state='pending'))
        self.assertEqual({n for _, n in POSTING.iter_unpack((self.folder/BUCKETS[0]).read_bytes())}, {checked})
        self.assertEqual(len(list(self.folder.glob('*.bin'))), 30)

    def test_different_index_layout_refuses_merge_before_changing_pending_evidence(self):
        self.native('fixture/pending', 1)
        self.folder.mkdir(parents=True)
        (self.folder/'state.json').write_text(json.dumps(dict(checksums={'skel_band_00.bin': 'different'})))
        before = self.db.query('SELECT * FROM data_text_signature')
        with self.assertRaisesRegex(ValueError, 'rebuild'):
            self.merge()
        self.assertEqual(self.db.query('SELECT * FROM data_text_signature'), before)
        self.assertEqual(self.db.query('SELECT * FROM data_review WHERE check_name=%s', ('invalid_signature',)), [])

    def setUp(self):
        admin = Store()
        self.addCleanup(admin.close)
        name = f'datacollect_merge_test_{time.time_ns()}'
        admin.execute(f'CREATE DATABASE {name} CHARACTER SET utf8mb4 COLLATE utf8mb4_bin')
        self.addCleanup(admin.execute, f'DROP DATABASE {name}')
        admin.work.mkdir(exist_ok=True, parents=True)
        tmp = TemporaryDirectory(dir=admin.work)
        self.addCleanup(tmp.cleanup)
        env = patch.dict(os.environ, DATACOLLECT_WORK_ROOT=tmp.name, DATACOLLECT_DB_NAME=name)
        env.start()
        self.addCleanup(env.stop)
        self.db = Store()
        self.addCleanup(self.db.close)
        self.db.init()
        self.folder = self.db.work / BASE
        self.body = ''.join(f'answer_{i} = operation_{i}(input_{i}, factor_{i})\n' for i in range(110))

    def add(self, suffix, blob=None, body=None):
        body = body if body is not None else self.body + '# ' + suffix
        raw = body.encode()
        digest = sha256(raw).digest()
        key = self.db.objects.put(text_key(digest), raw)
        with pair_review.transaction(self.db):
            return self.db.bind_text(dict(text_sha256=digest, text_location=key, text_bytes=len(raw),
                                          line_breaks=body.count('\n'), token_count=32768,
                                          sig_blob=blob if blob is not None else signature(body, 'Python')))

    def merge(self, **kwargs):
        return dedup.merge_pending(self.db, workers=1, **kwargs)

    def tasks(self):
        return self.db.query('SELECT * FROM data_pair_review_task ORDER BY task_id')

    def statuses(self):
        return [r['content_status'] for r in self.db.query('SELECT * FROM data_text ORDER BY text_id')]

    def native(self, project, number, text=None):
        from datacollect.github_native import candidate
        from datacollect.pipeline import process
        from tests.assembly_fixtures import material
        data = material('pr' if number else 'repo', project, number or 42, text or self.body)
        item = self.db.register(candidate(project, data['sha'], number))
        raw = json.dumps(data).encode()
        process(self.db, self.db.claim([item], 'fixture'), Mock(count=lambda value: 32000),
                lambda store, row: (raw, b'Fixture licence', dict(sha=data['sha'], license_path='LICENSE')))
        return self.db.items([item])[0]['text_id']

    def test_same_project_pr_skips_alias_safe_pairs_and_hot_buckets(self):
        a, b = self.native('example/demo', 51), self.native('example/demo', 52)
        self.assertEqual(self.merge()['queued_cpu'], 0)
        self.assertEqual(dedup.hold_hot_buckets(self.db, [('logic', 1, [a, b])]), 0)
        self.assertEqual(self.statuses(), ['pending_review']*2)
        # An alias with another origin must remove the exception.
        from datacollect.github_native import candidate
        alias = self.db.register(candidate('example/other', number=51))
        self.db.execute("UPDATE data_candidate SET text_id=%s WHERE item_id=%s", (a, alias))
        self.assertEqual(dedup.dispatch(self.db, {(a, b):dict(logic=1)}), 1)

    def test_hot_project_of_201_prs_does_not_hold_or_hide_unrelated_work(self):
        from datacollect.github_native import candidate
        ids = self.db.register_group([candidate('org/hot', number=n) for n in range(1,202)])
        numbers = [self.add(str(n), blob=(SIGNATURE_TAG + bytes(112))) for n in ids]
        self.db.executemany('UPDATE data_candidate SET text_id=%s WHERE item_id=%s', list(zip(numbers,ids)))
        self.native('unrelated/work', 12)
        state = self.merge()
        self.assertEqual(state['new_hot_holds'], 0)
        self.assertEqual(self.statuses(), ['pending_review']*202)
        self.assertEqual(self.tasks(), [])

    def test_indirect_pair_cannot_collapse_two_prior_prs(self):
        a, b = self.native('example/demo', 51), self.native('example/demo', 52)
        self.assertEqual(self.merge()['queued_cpu'], 0)
        hub = self.native('other/demo', 51)
        self.assertEqual(self.merge()['queued_cpu'], 2)
        self.assertEqual(pair_review.verify_one(self.db, 'cpu')['status'], 'verified')
        self.assertTrue(pair_review.open_pair(self.db, a))
        self.assertEqual(pair_review.verify_one(self.db, 'cpu')['status'], 'done')
        self.assertEqual(self.statuses(), ['pending_review', 'pending_review', 'rejected'])
        self.assertEqual([(t['text_id_a'], t['text_id_b']) for t in self.tasks()], [(a, hub), (b, hub)])
        for task in self.tasks():
            proof = pair_review.evidence(self.db, task)
            self.assertTrue(proof['differences']['full_metrics']['duplicate'])
            for snippet in proof['differences']['snippets']:
                for side in ('left', 'right'):
                    self.assertEqual(snippet[side]['text'].count('\n'), snippet[side]['end']-snippet[side]['start'])
        self.assertFalse(self.db.query('SELECT * FROM data_selection'))

    def test_new_shared_peer_lowest_hash_cannot_merge_same_repo_prs_concurrently(self):
        a, b = self.native('example/demo', 51), self.native('example/demo', 52)
        peer = self.native('outside/demo1', 51)
        hashes = self.db.query('SELECT text_sha256 FROM data_text ORDER BY text_id')
        self.assertEqual(min(r['text_sha256'] for r in hashes), hashes[2]['text_sha256'])
        self.assertEqual(self.merge()['queued_cpu'], 2)
        with ThreadPoolExecutor(2) as pool:
            outcomes = list(pool.map(verify_worker, range(2)))
        self.assertCountEqual([r['status'] for r in outcomes], ['verified', 'done'])
        self.assertEqual(self.statuses(), ['pending_review','pending_review','rejected'])
        self.assertEqual([t['status'] for t in self.tasks()], ['done','done'])
        self.assertEqual(sum(r['rejected'].get(peer) in (a,b) for r in outcomes), 1)

    def test_verified_edge_with_broken_binding_and_unrelated_pair(self):
        self.native('example/demo', 51)
        self.native('example/demo', 52)
        self.native('foreign/demo', 51)
        self.merge()
        self.assertEqual(pair_review.verify_one(self.db, 'cpu')['status'], 'verified')
        self.db.execute("UPDATE data_pair_review_task SET evidence_key='bad' WHERE status='verified'")
        self.assertEqual(pair_review.verify_one(self.db, 'cpu')['status'], 'done')
        self.assertEqual([t['status'] for t in self.tasks()], ['done','done'])
        issues = self.db.query("SELECT * FROM data_review WHERE check_name='pair_alignment'")
        self.assertEqual(len(issues), 1)
        a = self.native('other/first', 1, 'first only')
        b = self.native('other/second', 1, 'second only')
        self.db.execute("UPDATE data_text SET dedup_state='checked'")
        self.assertEqual(dedup.dispatch(self.db, {(a,b):dict(logic=1)}), 1)
        self.assertEqual(pair_review.verify_one(self.db,'cpu')['status'], 'done')

    def test_cross_line_without_band_hit_in_either_order(self):
        for i, (first, second) in enumerate([(None, 7), (8, None)]):
            project = f'example/order{i}'
            a = self.native(project, first)
            self.db.execute('UPDATE data_text_signature SET sig_blob=%s WHERE text_id=%s',
                            (SIGNATURE_TAG + bytes([10+i]) * 112, a))
            self.merge()
            b = self.native(project, second)
            self.db.execute('UPDATE data_text_signature SET sig_blob=%s WHERE text_id=%s',
                            (SIGNATURE_TAG + bytes([20+i]) * 112, b))
            self.assertEqual(self.merge()['queued_cpu'], 1)
            task = self.tasks()[-1]
            self.assertEqual((task['text_id_a'], task['text_id_b']), (a,b))
            self.assertTrue(json.loads(task['hit_summary'])['cross_line'])
            self.assertEqual(self.merge()['batch'], 0)
            self.assertEqual(len(self.tasks()), i+1)

    def test_new_cross_line_pair_uses_sha_priority_and_whole_text(self):
        a, b = self.native('example/demo', 12), self.native('example/demo', None)
        self.assertEqual(self.merge()['queued_cpu'], 1)
        task = self.tasks()[0]
        keep, lose = (a,b) if task['sha_a'] < task['sha_b'] else (b,a)
        outcome = pair_review.verify_one(self.db, 'cpu')
        self.assertEqual(outcome['rejected'], {lose:keep})
        self.assertEqual(self.statuses()[lose-1], 'rejected')

    def test_error_in_last_neighbor_closes_verified_and_holds_unreadable_pair(self):
        self.native('example/demo', 51)
        second = self.native('example/demo', 52)
        self.native('outside/demo1', 51)
        self.merge()
        self.assertEqual(pair_review.verify_one(self.db, 'cpu')['status'], 'verified')
        self.assertEqual(second, self.tasks()[1]['text_id_a'])
        (self.db.work / text_key(self.tasks()[1]['sha_a'])).unlink()
        self.assertEqual(pair_review.verify_one(self.db,'cpu')['decision'], 'hold')
        self.assertEqual([t['status'] for t in self.tasks()], ['done','done'])
        self.assertEqual(self.statuses()[second-1], 'pending_human')

    def test_unrelated_whole_text_closes_direct_relationship(self):
        a, b = self.native('example/demo', 1), self.native('elsewhere/demo', 1,
            ''.join(f'const number_{i} = {i*i};\n' for i in range(500)))
        self.assertEqual(dedup.dispatch(self.db, {(a,b):dict(skel=1)}), 1)
        self.assertIsNone(pair_review.claim(self.db, 'cpu'))
        self.db.execute("UPDATE data_text SET dedup_state='checked'")
        result = pair_review.verify_one(self.db, 'cpu')
        self.assertEqual(result['decision'], 'independent')
        self.assertEqual(self.statuses(), ['pending_review', 'pending_review'])
        self.assertFalse(pair_review.open_pair(self.db, a))

    def test_history_and_current_batch_close_using_fresh_originals(self):
        a = self.add('a')
        self.merge()
        self.add('b')
        self.add('c')
        with patch.object(self.db.objects, 'read') as read:
            self.assertEqual(self.merge()['queued_cpu'], 3)
            read.assert_not_called()
        for task in self.tasks():
            expected = [a] if task['text_id_a'] == a else []
            self.assertEqual(json.loads(task['hit_summary'])['history'], expected)
        with patch.object(self.db.objects, 'read', wraps=self.db.objects.read) as read:
            for _ in range(3):
                pair_review.verify_one(self.db, 'cpu')
            self.assertEqual(sum(c.args[0].startswith('text/') for c in read.call_args_list), 6)
        self.assertTrue(all(task['status']=='done' for task in self.tasks()))
        self.assertEqual(self.statuses(), ['pending_review', 'rejected', 'rejected'])

    def test_bitmap_excludes_and_recovers_without_rebuilding(self):
        a = self.add('a')
        self.merge()
        self.db.execute("UPDATE data_text SET content_status='rejected' WHERE text_id=%s", (a,))
        self.add('b')
        state = self.merge()
        self.assertEqual(state['pairs'], 0)
        self.assertIn(a, [n for _, n in POSTING.iter_unpack((self.folder/BUCKETS[0]).read_bytes())])
        self.db.execute("UPDATE data_text SET content_status='eligible' WHERE text_id=%s", (a,))
        self.add('c')
        self.assertEqual(self.merge()['pairs'], 2)
        self.assertEqual([(t['text_id_a'], t['text_id_b']) for t in self.tasks()], [(1, 3), (2, 3)])

    def test_kill_mid_rename_and_replay(self):
        self.add('a')
        self.merge()
        self.add('b')
        command = """import os, signal
from datacollect.dedup import merge_pending
from datacollect.store import Store
def kill(name):
    if name == 'logic_band_03.bin':
        os.kill(os.getpid(), signal.SIGKILL)
merge_pending(Store(), workers=1, after_rename=kill)
"""
        stopped = subprocess.run([sys.executable, '-c', command], timeout=30)
        self.assertEqual(stopped.returncode, -signal.SIGKILL)
        self.assertTrue((self.folder/'state.tmp').exists())
        self.assertEqual(len(self.db.query('SELECT * FROM data_text_signature')), 1)
        prior = json.loads((self.folder/'state.tmp').read_bytes())
        self.assertEqual(self.merge()['existing'], 1)
        self.assertEqual(len(self.tasks()), 1)
        for name in BUCKETS:
            raw = (self.folder/name).read_bytes()
            self.assertEqual(sha256(raw).hexdigest(), prior['checksums'][name])
            entries = list(POSTING.iter_unpack(raw))
            self.assertEqual(entries, sorted(set(entries)))
        self.assertFalse(self.db.query('SELECT * FROM data_text_signature'))

    def test_backup_failure_preserves_pending_and_collection_continues(self):
        self.add('a')
        self.add('b')
        def fail(*args):
            self.add('concurrent')
            raise OSError('mock backup failure')
        with patch.object(self.db.objects, 'backup_index', side_effect=fail), self.assertRaises(OSError):
            self.merge()
        self.assertEqual(len(self.db.query("SELECT * FROM data_text WHERE dedup_state='pending'")), 3)
        self.assertEqual(len(self.db.query('SELECT * FROM data_text_signature')), 3)
        self.assertEqual(self.merge(limit=2)['existing'], 1)
        self.assertEqual(self.merge()['queued_cpu'], 2)
        self.assertEqual(len(self.tasks()), 3)

    def test_merge_waits_for_valid_count_or_oldest_age_and_one_pass_still_drains(self):
        self.add('malformed', b'x')
        self.db.execute('UPDATE data_text_signature SET created_at=NOW(6)-INTERVAL 1 HOUR')
        self.add('a')
        options = dict(min_pending=2, max_wait=600)
        waiting = self.merge(**options)
        self.assertEqual((waiting['batch'], waiting['waiting'], waiting['malformed']), (0, 1, [1]))
        self.assertFalse((self.folder / 'state.json').exists())
        self.add('b')
        self.assertEqual(self.merge(**options)['batch'], 2)
        self.add('c')
        self.db.execute('UPDATE data_text_signature SET created_at=NOW(6)-INTERVAL 10 MINUTE')
        self.assertEqual(self.merge(**options)['batch'], 1)
        self.add('d')
        self.assertEqual(self.merge()['batch'], 1)
        self.assertEqual(self.db.query('SELECT text_id FROM data_text_signature'), [dict(text_id=1)])

    def test_partial_oss_overwrite_then_empty_disk_rebuild_preserves_pending_and_history(self):
        old = self.native('fixture/a', 1)
        self.native('fixture/b', 2)
        self.merge()
        prior = {name: (self.folder/name).read_bytes() for name in (*BUCKETS, 'state.json')}
        self.db.execute("UPDATE data_text SET content_status='inactive' WHERE text_id=%s", (old,))
        self.db.execute('UPDATE data_candidate SET text_id=NULL WHERE text_id=%s', (old,))
        pending = self.native('fixture/c', 3)
        root = self.db.work
        bucket = Mock()
        remote = {f'corpus/{BASE}/{name}': raw for name, raw in prior.items()}
        def put(key, stream, headers):
            remote[key] = stream.read()
        def interrupt(key, stream, headers):
            if key.endswith(BUCKETS[2]):
                raise OSError('interrupted upload')
            put(key, stream, headers)
        bucket.put_object.side_effect = interrupt
        bucket.object_exists.side_effect = lambda key: key in remote
        bucket.head_object.return_value.headers = {}
        bucket.get_object_to_file.side_effect = lambda key, path: Path(path).write_bytes(remote[key])
        bucket.get_object.side_effect = lambda key: io.BytesIO(
            remote[key] if key in remote else (root / key.removeprefix('corpus/')).read_bytes())
        self.db.objects = Objects(root, bucket, 'corpus')
        with self.assertRaisesRegex(OSError, 'interrupted upload'):
            self.merge()
        before = self.tasks()
        self.db.work = root / 'empty'
        self.db.mode = 'prod'
        with self.assertRaisesRegex(ValueError, 'Incomplete backup'):
            self.merge()
        with self.assertRaisesRegex(OSError, 'interrupted upload'):
            dedup.rebuild_index(self.db, workers=1, limit=1)
        self.assertFalse((self.db.work / BASE / 'state.json').exists())
        bucket.put_object.side_effect = put
        result = dedup.rebuild_index(self.db, workers=1, limit=1)
        self.assertEqual((result['rebuilt'], result['oss_backup']), (2, True))
        self.assertEqual(before, self.tasks())
        self.assertEqual(self.db.query('SELECT text_id FROM data_text_signature'), [dict(text_id=pending)])
        for name in BUCKETS:
            self.assertEqual((self.db.work / BASE / name).read_bytes(), prior[name])
            self.assertEqual(remote[f'corpus/{BASE}/{name}'], prior[name])
        self.db.work = root / 'second-empty'
        self.assertEqual(self.merge()['batch'], 1)
        self.assertEqual(before, self.tasks())
        self.assertFalse(self.db.query('SELECT * FROM data_text_signature'))
        self.assertEqual(self.statuses()[0], 'inactive')

    def test_rebuild_detects_invalid_bodies_before_publishing_any_replacement(self):
        self.native('fixture/a', 1)
        self.native('fixture/b', 2)
        self.merge()
        before = {name: (self.folder/name).read_bytes() for name in (*BUCKETS, 'state.json')}
        self.db.execute("UPDATE data_text SET line_breaks=line_breaks+1 WHERE text_id=2")
        with self.assertRaisesRegex(ValueError, 'Invalid body for text 2'):
            dedup.rebuild_index(self.db, workers=1, limit=1)
        self.assertEqual(before, {name: (self.folder/name).read_bytes() for name in before})

    def test_hot_holds_malformed_and_independent_rows(self):
        rng = random.Random(9)
        self.add('broken', b'x')
        for i in range(201):
            self.add(str(i), SIGNATURE_TAG + bytes(8) + rng.randbytes(104))
        self.add('safe', SIGNATURE_TAG + rng.randbytes(112))
        # Stop after one committed chunk. Retrying should only write the missing tail.
        first = self.db.executemany
        def interrupted(sql, values):
            nonlocal first
            if first is None:
                raise OSError('interrupted')
            first(sql, values)
            first = None
        with patch.object(self.db, 'executemany', side_effect=interrupted), self.assertRaises(OSError):
            self.merge()
        written = self.db.query("SELECT COUNT(*) n FROM data_review WHERE check_name='hot_bucket'")[0]['n']
        self.assertTrue(0 < written < 201)
        result = self.merge()
        self.assertEqual(result['new_hot_holds'], 201 - written)
        self.assertEqual((result['malformed'], result['hot_buckets'], result['pairs']), ([1], 1, 0))
        self.assertEqual(self.statuses(), ['pending_human'] * 202 + ['pending_review'])
        self.assertEqual(len(self.db.query("SELECT * FROM data_review WHERE check_name='hot_bucket'")), 201)
        self.assertEqual(len(self.db.query('SELECT * FROM data_text_signature')), 1)

    @patch('datacollect.signature_index.HOT_LIMIT', 2)
    def test_hot_growth_replay_and_resolution_do_not_duplicate_the_same_finding(self):
        from datacollect.text_review import resolve_text, text_issues
        rng = random.Random(15)
        def add_member(n):
            return self.add(str(n), SIGNATURE_TAG + b'\xff' * 8 + rng.randbytes(104))
        a, b, c = map(add_member, range(3))
        self.assertEqual(self.merge()['new_hot_holds'], 3)
        old = text_issues(self.db, a)[0][0]
        self.assertEqual(json.loads(old['reason'])['hash_u64'], 2**64 - 1)
        resolve_text(self.db, a, 'independent', 'reviewer', 'verified', review_id=old['review_id'])
        dedup.hold(self.db, a, None, 'hot_bucket', json.dumps(dict(json.loads(old['reason']), active=30)))
        # A second historical receipt for b remains open even after the first is resolved.
        first = text_issues(self.db, b)[0][0]
        self.db.execute("INSERT INTO data_review(text_id,check_name,result,reason) "
                        "VALUES(%s,'hot_bucket','hold',%s)",
                        (b, json.dumps(dict(json.loads(first['reason']), active=7))))
        resolve_text(self.db, b, 'independent', 'reviewer', 'verified', review_id=first['review_id'])
        self.db.execute("UPDATE data_text SET content_status='eligible' WHERE text_id=%s", (b,))
        d = add_member(4)
        with patch.object(self.db.objects, 'backup_index', side_effect=OSError('interrupted')):
            with self.assertRaises(OSError):
                self.merge()
        self.assertEqual(self.statuses(), ['pending_review'] + ['pending_human'] * 3)
        self.assertEqual(self.merge()['new_hot_holds'], 0)
        self.assertEqual(text_issues(self.db, a)[0], [])
        self.assertEqual(len(text_issues(self.db, b)[0]), 1)
        self.assertEqual(json.loads(text_issues(self.db, c)[0][0]['reason'])['active'], 3)
        self.assertEqual(json.loads(text_issues(self.db, d)[0][0]['reason'])['active'], 4)
        self.assertEqual(self.db.query("SELECT COUNT(*) n FROM data_review WHERE check_name='hot_bucket'"),
                         [{'n': 5}])

    def test_hot_keys_distinguish_band_and_hash_and_rollback_with_state(self):
        from datacollect.text_review import text_issues
        a, b = self.add('a'), self.add('b')
        keys = [(BUCKETS[0], 0, [a, b]), (BUCKETS[1], 0, [a]), (BUCKETS[0], 1, [a])]
        with patch.object(self.db, 'executemany', side_effect=OSError('write failed')):
            with self.assertRaises(OSError):
                dedup.hold_hot_buckets(self.db, keys)
        self.assertEqual(self.statuses(), ['pending_review'] * 2)
        self.assertEqual(text_issues(self.db, a)[0], [])
        def submit():
            db = Store()
            try:
                return dedup.hold_hot_buckets(db, keys)
            finally:
                db.close()
        with ThreadPoolExecutor(2) as pool:
            self.assertEqual(sorted(job.result() for job in [pool.submit(submit) for _ in range(2)]), [0, 4])
        self.assertEqual(dedup.hold_hot_buckets(self.db, keys), 0)
        self.assertEqual([len(text_issues(self.db, n)[0]) for n in [a, b]], [3, 1])

    def test_missing_body_is_unresolved(self):
        self.add('a')
        self.add('b')
        self.add('unrelated', (SIGNATURE_TAG + bytes(112)))
        row = self.db.query('SELECT text_location FROM data_text WHERE text_id=1')[0]
        (self.db.work / row['text_location']).unlink()
        self.assertEqual(self.merge()['queued_cpu'], 1)
        self.assertEqual(pair_review.verify_one(self.db, 'cpu')['decision'], 'hold')
        self.assertEqual(self.statuses(), ['pending_human', 'pending_human', 'pending_review'])
        self.assertEqual(self.tasks()[0]['status'], 'done')
        self.assertEqual(self.db.query('SELECT check_name FROM data_review')[0]['check_name'], 'pair_alignment')

    def test_cpu_retry_expiry_and_late_result(self):
        self.add('a')
        self.add('b')
        self.merge()
        with patch.object(self.db.objects, 'read', side_effect=TimeoutError('temporary')):
            self.assertEqual(pair_review.verify_one(self.db, 'cpu')['status'], 'queued_cpu')
        self.assertIsNone(pair_review.verify_one(self.db, 'cpu'))
        self.db.execute("UPDATE data_pair_review_task SET next_run_at=NOW(6)")
        def expire(*args, **kwargs):
            self.db.execute("UPDATE data_pair_review_task SET lease_until=NOW(6)-INTERVAL 1 SECOND")
            self.assertTrue(pair_review.open_pair(self.db, 1))
            return overlap(*args, **kwargs)
        with patch.object(pair_review, 'overlap', side_effect=expire):
            self.assertEqual(pair_review.verify_one(self.db, 'cpu')['status'], 'superseded')
        self.assertFalse((self.db.work / 'pairs').exists())
        self.assertFalse(self.db.query('SELECT * FROM data_review'))
        result = pair_review.verify_one(self.db, 'replacement')
        self.assertEqual((result['status'], result['attempt_no']), ('done', 3))

    def test_cpu_corrupt_original_and_manual_queue(self):
        self.add('a')
        self.add('b')
        self.merge()
        self.db.execute("UPDATE data_pair_review_task SET status='queued'")
        self.assertIsNone(pair_review.claim(self.db, 'cpu'))
        self.db.execute("UPDATE data_pair_review_task SET status='queued_cpu'")
        with patch.object(self.db.objects, 'read', return_value=b'wrong'):
            self.assertEqual(pair_review.verify_one(self.db, 'cpu')['decision'], 'hold')
        self.assertEqual(self.statuses(), ['pending_human'] * 2)

    def test_dispatch_preserves_protected_states_and_prior_clearance(self):
        for suffix in 'abc':
            self.add(suffix)
        self.db.execute("UPDATE data_text SET content_status='selected' WHERE text_id=1")
        self.db.execute("UPDATE data_text SET content_status='pending_human' WHERE text_id=2")
        self.db.execute("INSERT INTO data_review(text_id,related_text_id,check_name,result,reason) "
                        "VALUES(1,2,'pair_cpu','shared_context','fixture')")
        self.assertEqual(self.merge()['existing'], 1)
        self.assertEqual(self.statuses(), ['selected', 'pending_human', 'pending_dedup'])
        self.assertTrue(pair_review.open_pair(self.db, 1))
        self.assertEqual(len(self.tasks()), 2)

    def test_finish_renames_completes_even_when_buffer_empty(self):
        self.add('a')
        self.merge()
        state_bytes = (self.folder / 'state.json').read_bytes()
        (self.folder / 'state.tmp').write_bytes(state_bytes)
        (self.folder / 'state.json').unlink()
        self.assertEqual(self.merge()['batch'], 0)
        self.assertFalse((self.folder / 'state.tmp').exists())
        self.assertTrue((self.folder / 'state.json').exists())
