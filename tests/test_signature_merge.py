"""Real local MySQL fixtures, disposable files and injected model/OSS adapters."""
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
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
from datacollect.screening import Candidate, compare_candidate_pair, development_pairs, evaluation_counts
from datacollect.signature_index import BASE, BUCKETS, POSTING, stage, publish
from datacollect.signatures import signature, overlap
from datacollect.store import Store, TaskOwnershipError


def controls():
    cases = []
    with TemporaryDirectory() as tmp:
        for name, left, right, expected in development_pairs():
            rows = [(i, signature('\n'.join(lines), 'Python')) for i, lines in enumerate((left, right), 1)]
            state, pairs, hot = stage(Path(tmp), rows, b'\x06', 1)
            cases.append(dict(case=name, detected=(1, 2) in pairs, expected=expected))
    return evaluation_counts(cases)


def verify_worker(n):
    db = Store()
    try:
        return pair_review.verify_one(db, str(n))
    finally:
        db.close()


class IndexTests(unittest.TestCase):
    def test_large_anchor_fallback(self):
        lines = [f'    result_{i} = operation_{i}(input_{i}, factor_{i})\n' for i in range(60000)]
        left = Candidate('a', ''.join(lines), dict(primary_language='Python'))
        right = Candidate('b', ''.join(lines[10000:25000]), left.source)
        with patch('datacollect.screening.difflib.SequenceMatcher') as matcher:
            start = time.perf_counter()
            report = compare_candidate_pair(left, right)
            self.assertLess(time.perf_counter() - start, .5)
            matcher.assert_not_called()
        self.assertEqual(report['lexical_mode'], 'bounded_anchor_fallback')
        self.assertTrue(report['body_relationship_evidence'])
        self.assertGreater(report['containment']['logic'], .95)
        self.assertEqual(report['literal_evidence']['pairs'][0]['matched_right_lines'], 15000)

    def test_ab_isolates_changed_streams_and_counts_only_single_skeleton(self):
        from scripts.eval_signature_ab import encode, pairs, spill, winnow
        import numpy as np
        text = ''.join(f'x_{i} = call({i}, b_{i})\n' for i in range(400))
        base = signature(text, 'Python')
        self.assertEqual(encode(text, 'Python', 'baseline_r4'), base)
        five = encode(text, 'Python', 'skel_r5')
        self.assertEqual((five[:112], five[240:]), (base[:112], base[240:]))
        self.assertNotEqual(five[112:240], base[112:240])
        local = encode(text, 'Python', 'winnow_only_swap')
        self.assertEqual(local[:240], five[:240])
        self.assertNotEqual(local[240:], five[240:])
        grams = np.array([3, 0, 1, 0, 5, 4, 3, 8, 9, 2], dtype=np.uint64)
        for w in range(1, len(grams)+1):
            expected = sorted(set(min(grams[i:i+w]) for i in range(len(grams)-w+1)))
            self.assertEqual(winnow(grams, w).tolist(), expected)
        # A hot band, three skeleton collisions, one reinforced by a fragment at a different ordinal.
        data = np.zeros(201, dtype=[('logic4', 'u8', (1,)), ('skel4', 'u8', (1,)),
                                   ('window', 'u8', (2,)), ('window_size', 'u1')])
        data['skel4'][3:, 0] = np.arange(1, 199)
        data['window_size'][:2] = [1, 2]
        data['window'][1] = [2, 0]
        with TemporaryDirectory() as folder:
            names = ('logic4', 'skel4', 'window')
            hot = [spill(data, k, Path(folder), ['Python']*201, [False]*201)[0] for k in names]
            self.assertEqual(hot, [{(0, 0)}, set(), set()])
            self.assertEqual(dict(pairs(Path(folder), names)), {1: False, 2: True, 203: True})

    def test_ab_all_arms_and_sliding_shift(self):
        import numpy as np
        from scripts.eval_signature_ab import streams, winnow
        grams = np.array([300, 12, 4, 9, 8, 3, 11, 15], dtype=np.uint64)
        moved = np.r_[np.array([200, 300], dtype=np.uint64), grams]
        self.assertTrue(set(winnow(grams, 3)) <= set(winnow(moved, 3)))
        self.assertEqual(winnow(grams, 3, 1).tolist(), [3])
        parts = streams('def f(x): return x + 1', 'Python')[0]
        for key, blob in parts.items():
            if key.startswith(('logic', 'skel')):
                self.assertEqual(len(blob), 112 if key.startswith('logic') else 128)

    def test_ab_streaming_matches_index_and_skips_bad_input(self):
        from argparse import Namespace
        from scripts.eval_signature_ab import run
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = ''.join(f'item_{i} = call({i})\n' for i in range(120))
            bodies = [source, '# updated\n'+source, 'unrelated = something_else()\n']
            docs = [(root / str(i), 'Python') for i in range(4)]
            for (path, _), body in zip(docs, bodies):
                path.write_text(body)
            rows = [(i, signature(body, 'Python')) for i, body in enumerate(bodies, 1)]
            _, pairs, _ = stage(root/'index', rows, b'\x0e', 1)
            args = Namespace(seed=1, workers=2, samples=1, window=128, cap=32, guard_samples=0,
                             verify_pairs=True)
            report = run([docs[-1], *docs[:-1]], root, args)
            baseline = report['configs']['baseline_r4']
            self.assertEqual((report['documents'], report['skipped']), (3, 1))
            self.assertEqual(baseline['nominated_pairs'], len(pairs))
            self.assertEqual((baseline['near_pairs'], report['union_extra']), (1, 1))
            self.assertEqual(len(baseline['controlled']), 6)

    def test_fixed_development_pairs_including_full_rename(self):
        report = controls()
        self.assertEqual((report['true_positives'], report['true_negatives']), (5, 2), report)
        # A common template can nominate a pair. It must not suffice to reject it.
        for name, left, right, expected in development_pairs():
            verified = overlap('\n'.join(left), '\n'.join(right))['duplicate']
            self.assertEqual(verified, expected and name != 'extensive_renaming')

    def test_whole_text_includes_comments_and_imports(self):
        source = 'value = query("SELECT * FROM customers")\n'
        left = signature('# Copyright A\nimport abc\n'+source, 'Python')
        right = signature('# Other comment\nimport xyz\n'+source, 'Python')
        changed = signature(source.replace('customers', 'orders'), 'Python')
        self.assertNotEqual(left[:112], right[:112])
        self.assertEqual(left[112:], right[112:])
        self.assertNotEqual(left[:112], changed[:112])
        self.assertEqual(left[112:240], changed[112:240])

    def test_fragment_partition_order_and_zero_hash(self):
        with TemporaryDirectory() as tmp:
            data = [0] * 30 + [0, 31, 15, 31, 2**64 - 1]
            blob = b''.join(v.to_bytes(8, 'big') for v in data)
            root = Path(tmp)
            state, pairs, hot = stage(root, [(8, blob), (1, blob)], b'\x02\x01', 1)
            publish(root, state)
            self.assertEqual(pairs, {(1, 8): dict(logic=14, skel=16, frag=4)})
            self.assertFalse(hot)
            self.assertEqual(len(list(root.glob('*.bin'))), 46)
            self.assertEqual(list(POSTING.iter_unpack((root / 'frag_shard_15.bin').read_bytes())),
                             [(h, n) for h in [15, 31, 2**64-1] for n in (1, 8)])
            self.assertEqual(state['postings'], 68)
            (root / BUCKETS[0]).write_bytes(bytes(3))
            with self.assertRaisesRegex(ValueError, 'Truncated'):
                stage(root, [(1, blob)], b'\x02', 1)

    def test_exactly_200_active_then_201_hot(self):
        with TemporaryDirectory() as tmp:
            rng = random.Random(73)
            rows = [(n, bytes(8) + rng.randbytes(232)) for n in range(1, 202)]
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
            def put(key, path):
                saved[key] = Path(path).read_bytes()
            bucket.put_object_from_file.side_effect = put
            bucket.get_object_to_file.side_effect = lambda key, path: Path(path).write_bytes(saved[key])
            bucket.get_object.side_effect = lambda key: io.BytesIO(saved[key])
            state, _, _ = stage(root, [(1, bytes(240))], b'\x02', 1)
            publish(root, state)
            objects.backup_index(root, state['checksums'])
            self.assertEqual(list(saved)[-1], f'corpus/{BASE}/state.json')
            restored = root/'restored'
            dedup.restore(Mock(objects=objects), restored)
            for name in BUCKETS:
                self.assertEqual((restored/name).read_bytes(), (root/name).read_bytes())
            saved[f'corpus/{BASE}/{BUCKETS[1]}'] = b'broken'
            with self.assertRaisesRegex(ValueError, 'Incomplete backup'):
                dedup.restore(Mock(objects=objects), root/'damaged')
            self.assertFalse((root/'damaged'/'state.json').exists())


@unittest.skipUnless(os.getenv('DATACOLLECT_MYSQL_TESTS') == '1' and
                     os.getenv('DATACOLLECT_DB_NAME') == 'datacollect_engine_test', 'Isolated MySQL only')
class MergeTests(unittest.TestCase):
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

    def pair(self):
        self.add('a')
        self.add('b')
        self.assertEqual(self.merge()['queued_cpu'], 1)
        self.assertEqual(pair_review.verify_one(self.db, 'cpu')['status'], 'queued')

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
        numbers = [self.add(str(n), blob=bytes(240)) for n in ids]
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
            proof = pair_review.evidence(self.db, task, require_snippets=True)
            self.assertTrue(proof['differences']['full_metrics']['duplicate'])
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
        self.assertIsNone(pair_review.claim(self.db, 'cpu', cpu=True))
        self.db.execute("UPDATE data_text SET dedup_state='checked'")
        result = pair_review.verify_one(self.db, 'cpu')
        self.assertEqual(result['decision'], 'independent')
        self.assertEqual(self.statuses(), ['pending_review', 'pending_review'])
        self.assertFalse(pair_review.open_pair(self.db, a))

    def test_new_old_new_new_and_lru(self):
        self.add('a')
        self.merge()
        self.add('b')
        self.add('c')
        with (patch.object(self.db.objects, 'read') as read,
              patch.object(self.db.objects, 'put') as put,
              patch('datacollect.pair_review.compare_candidate_pair') as align,
              patch('datacollect.screening.compare_candidate_pair') as compare):
            report = self.merge()
            read.assert_not_called()
            put.assert_not_called()
            align.assert_not_called()
            compare.assert_not_called()
        self.assertEqual((report['pairs'], report['queued_cpu']), (3, 3))
        for t in self.tasks():
            self.assertEqual(json.loads(t['hit_summary']), dict(logic=14, skel=16, frag=32))
            self.assertEqual((t['status'], t['evidence_key'], t['evidence_sha256']), ('queued_cpu', None, None))
        self.assertIsNone(pair_review.consume(self.db, 'model', Mock()))
        with patch.object(self.db.objects, 'read', wraps=self.db.objects.read) as read:
            for _ in range(3):
                self.assertEqual(pair_review.verify_one(self.db, 'cpu')['status'], 'queued')
        self.assertEqual(sum(c.args[0].startswith('text/') for c in read.call_args_list), 3)
        self.assertEqual(len(self.tasks()), 3)
        self.assertFalse(self.db.query('SELECT * FROM data_text_signature'))
        self.assertEqual(self.merge()['batch'], 0)
        self.assertEqual(self.statuses(), ['pending_model'] * 3)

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
    if name == 'skel_band_03.bin':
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

    def test_hot_holds_malformed_and_independent_rows(self):
        rng = random.Random(9)
        self.add('broken', b'x')
        for i in range(201):
            self.add(str(i), bytes(8) + rng.randbytes(232))
        self.add('safe', rng.randbytes(240))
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
            return self.add(str(n), b'\xff' * 8 + rng.randbytes(232))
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
        self.add('unrelated', bytes(240))
        row = self.db.query('SELECT text_location FROM data_text WHERE text_id=1')[0]
        (self.db.work / row['text_location']).unlink()
        self.assertEqual(self.merge()['queued_cpu'], 1)
        self.assertEqual(pair_review.verify_one(self.db, 'cpu')['decision'], 'hold')
        self.assertEqual(self.statuses(), ['pending_human', 'pending_human', 'pending_review'])
        self.assertEqual(self.tasks()[0]['status'], 'done')
        self.assertEqual(self.db.query('SELECT check_name FROM data_review')[0]['check_name'], 'pair_alignment')

    def test_context_alone(self):
        prefix = ''.join(f'// Shared comment and copyright paragraph number {i}\n' for i in range(15))
        self.add('a', bytes(240), prefix+'return 34;\n')
        self.add('b', bytes(240), prefix+'return 67;\n')
        self.assertEqual(self.merge()['queued_cpu'], 1)
        self.assertEqual(pair_review.verify_one(self.db, 'cpu')['decision'], 'shared_context')
        self.assertEqual(self.tasks()[0]['status'], 'done')
        self.assertIsNone(self.tasks()[0]['evidence_key'])
        self.assertEqual(self.statuses(), ['pending_review'] * 2)

    def test_no_transitive_pair_or_early_release_with_other_open_task(self):
        rng = random.Random(777)
        a, b, c = (rng.randbytes(240) for _ in range(3))
        self.add('a', a)
        self.add('b', a[:8]+b[8:])
        self.add('c', c[:8]+b[8:16]+c[16:])
        self.assertEqual(self.merge()['pairs'], 2)
        self.assertEqual([(t['text_id_a'], t['text_id_b']) for t in self.tasks()], [(1, 2), (2, 3)])
        for _ in range(2):
            pair_review.verify_one(self.db, 'cpu')
        model = Mock(return_value=dict(decision='independent', reason='test'))
        pair_review.consume(self.db, 'worker', model)
        self.assertEqual(self.statuses(), ['pending_review', 'pending_model', 'pending_model'])
        pair_review.consume(self.db, 'worker', model)
        self.assertEqual(self.statuses(), ['pending_review'] * 3)

    def test_guard_never_clears_large_shared_header(self):
        prefix = ''.join(f'// Shared comment and copyright paragraph number {i}\n' for i in range(4500))
        self.add('a', bytes(240), prefix+'return 34;\n')
        self.add('b', bytes(240), prefix+'return 67;\n')
        self.merge()
        result = pair_review.verify_one(self.db, 'cpu')
        self.assertEqual((result['status'], result['mode']), ('queued', 'bounded_anchor_fallback'))
        proof = pair_review.evidence(self.db, self.tasks()[0])['differences']
        self.assertNotEqual(proof['shared'][0]['relation'], 'shared_context_only')
        self.assertEqual(self.statuses(), ['pending_model'] * 2)

    def test_cpu_multiprocess_to_model_and_context(self):
        prefix = ''.join(f'// Shared comment and copyright paragraph number {i}\n' for i in range(15))
        self.add('a', bytes(240), prefix+'return 34;\n')
        self.add('b', bytes(240), prefix+'return 67;\n')
        self.add('c')
        self.add('d')
        self.assertEqual(self.merge()['queued_cpu'], 2)
        with ProcessPoolExecutor(3) as pool:
            results = list(pool.map(verify_worker, range(3)))
        self.assertCountEqual([r['status'] for r in results if r], ['done', 'queued'])
        self.assertEqual(self.statuses(), ['pending_review'] * 2 + ['pending_model'] * 2)
        self.assertEqual(self.tasks()[0]['attempt_no'], 1)
        model = Mock(return_value=dict(decision='independent', reason='test'))
        self.assertEqual(pair_review.consume(self.db, 'model', model)['status'], 'done')
        self.assertEqual(self.statuses(), ['pending_review'] * 4)
        self.assertEqual([r['check_name'] for r in self.db.query('SELECT * FROM data_review ORDER BY review_id')],
                         ['pair_triage', 'pair_cpu', 'pair_triage', 'pair_model'])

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
            return compare_candidate_pair(*args, **kwargs)
        with patch.object(pair_review, 'compare_candidate_pair', side_effect=expire):
            self.assertEqual(pair_review.verify_one(self.db, 'cpu')['status'], 'superseded')
        self.assertFalse((self.db.work / 'pairs').exists())
        self.assertFalse(self.db.query('SELECT * FROM data_review'))
        result = pair_review.verify_one(self.db, 'replacement')
        self.assertEqual((result['status'], result['attempt_no']), ('queued', 3))

    def test_cpu_corrupt_original_and_incomplete_model_task(self):
        self.add('a')
        self.add('b')
        self.merge()
        self.db.execute("UPDATE data_pair_review_task SET status='queued'")
        self.assertIsNone(pair_review.claim(self.db, 'model'))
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
        self.assertEqual(self.statuses(), ['selected', 'pending_human', 'pending_model'])
        self.assertTrue(pair_review.open_pair(self.db, 1))
        self.assertEqual(len(self.tasks()), 2)

    def test_model_rechecks_identity_before_request(self):
        self.pair()
        self.db.execute('UPDATE data_text SET text_sha256=%s WHERE text_id=1', (bytes(32),))
        model = Mock()
        self.assertEqual(pair_review.consume(self.db, 'worker', model)['status'], 'queued')
        model.assert_not_called()
        self.assertIn('Current text', self.tasks()[0]['last_error'])

    def test_model_independent_with_retry_and_untrusted_evidence(self):
        self.pair()
        task = self.tasks()[0]
        path = self.db.work / task['evidence_key']
        raw = path.read_bytes()
        self.assertNotIn(self.body.encode(), raw)
        path.write_bytes(b'bad')
        model = Mock(return_value=dict(decision='independent', reason='Synthetic explanation'))
        self.assertEqual(pair_review.consume(self.db, 'worker', model)['status'], 'queued')
        self.assertIn('checksum', self.tasks()[0]['last_error'])
        self.assertIsNone(pair_review.consume(self.db, 'worker', model))
        model.assert_not_called()
        path.write_bytes(raw)
        self.db.execute('UPDATE data_pair_review_task SET next_run_at=NOW(6)')
        result = pair_review.consume(self.db, 'worker', Mock(side_effect=TimeoutError('mock timeout')))
        self.assertEqual(result['status'], 'queued')
        self.db.execute('UPDATE data_pair_review_task SET next_run_at=NOW(6)')
        result = pair_review.consume(self.db, 'worker', model)
        self.assertEqual((result['status'], result['attempt_no']), ('done', 3))
        self.assertEqual(self.statuses(), ['pending_review'] * 2)
        self.assertEqual(self.tasks()[0]['result_review_id'], result['review_id'])
        self.assertFalse(self.db.query('SELECT * FROM data_selection'))

    def test_model_lease_superseded_and_current_sha_checked(self):
        self.pair()
        observations = self.db.query('SELECT * FROM data_review ORDER BY review_id')
        self.assertEqual([r['check_name'] for r in observations], ['pair_triage'])
        old = pair_review.claim(self.db, 'worker')
        self.assertIsNone(pair_review.claim(self.db, 'other'))
        self.db.execute('UPDATE data_pair_review_task SET lease_until=NOW(6)-INTERVAL 1 SECOND')
        new = pair_review.claim(self.db, 'worker')
        answer = dict(decision='duplicate', reason='Synthetic test only')
        with self.assertRaises(TaskOwnershipError):
            pair_review.complete(self.db, old, answer)
        self.db.execute('UPDATE data_text SET text_sha256=%s WHERE text_id=1', (bytes(32),))
        with self.assertRaisesRegex(ValueError, 'Current text'):
            pair_review.complete(self.db, new, answer)
        self.assertEqual(self.db.query('SELECT * FROM data_review ORDER BY review_id'), observations)
        self.assertIsNone(self.tasks()[0]['result_review_id'])
        self.db.execute('UPDATE data_text SET text_sha256=%s WHERE text_id=1', (new['sha_a'],))
        pair_review.complete(self.db, new, answer)
        self.assertEqual(self.statuses(), ['pending_human'] * 2)
        self.assertFalse(self.db.query('SELECT * FROM data_selection'))

    def test_concurrent_claim_insufficient_done_without_selection(self):
        self.pair()
        def worker(n):
            db = Store()
            try:
                return pair_review.consume(db, str(n), Mock(return_value=dict(decision='insufficient', reason='Unclear')))
            finally:
                db.close()
        with ThreadPoolExecutor(2) as pool:
            results = list(pool.map(worker, [1, 2]))
        self.assertEqual(len([r for r in results if r]), 1)
        self.assertEqual(self.tasks()[0]['status'], 'done')
        self.assertEqual(self.statuses(), ['pending_human'] * 2)
        self.assertEqual(len(self.db.query("SELECT * FROM data_review WHERE check_name='pair_model'")), 1)
        self.assertFalse(self.db.query('SELECT * FROM data_selection'))

    def test_finish_renames_completes_even_when_buffer_empty(self):
        self.add('a')
        self.merge()
        state_bytes = (self.folder / 'state.json').read_bytes()
        (self.folder / 'state.tmp').write_bytes(state_bytes)
        (self.folder / 'state.json').unlink()
        self.assertEqual(self.merge()['batch'], 0)
        self.assertFalse((self.folder / 'state.tmp').exists())
        self.assertTrue((self.folder / 'state.json').exists())
