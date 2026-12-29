"""Disposable MySQL with separate S1 index and S2 formal local object directories."""
from contextlib import redirect_stdout
import io
import json
import os
import unittest
from unittest.mock import patch

from datacollect import dedup, machine_review, pair_review, pipeline
from datacollect.github_native import candidate
from datacollect.objects import Objects
from datacollect.store import Store
from scripts import upload_objects
from tests.assembly_fixtures import independent_commit, material
from tests import test_five_table_flow
from tests.test_upload_objects import FakeBucket


@unittest.skipUnless(os.getenv('DATACOLLECT_MYSQL_TESTS') == '1' and
                     os.getenv('DATACOLLECT_DB_NAME') == 'datacollect_engine_test',
                     'Isolated MySQL only')
class LocalProdFlowTests(unittest.TestCase):
    def setUp(self):
        test_five_table_flow.FiveTableFlowTests.setUp(self)
        root = self.db.work
        self.s1 = self.node(root / 's1')
        self.s2 = self.node(root / 's2')
        self.enterContext(patch.dict(os.environ, DATACOLLECT_MODE='prod',
                                    DATACOLLECT_OBJECT_STORAGE='local', DATACOLLECT_GROUPED='1',
                                    DATACOLLECT_COLLECT_KIND='both',
                                    DATACOLLECT_MERGED_BEFORE='2026-01-01T00:00:00Z'))

    def node(self, work):
        # Open only the fixture's disposable local database. Exercise formal prod
        # semantics after opening it, without substituting a remote host or SDK.
        with patch.dict(os.environ, DATACOLLECT_MODE='dev', DATACOLLECT_WORK_ROOT=str(work)):
            store = Store()
        self.addCleanup(store.close)
        store.mode, store.simulation = 'prod', False
        with patch.dict(os.environ, DATACOLLECT_OBJECT_STORAGE='local'):
            store.objects = Objects.configured('prod', work)
        return store

    def collect(self, project, text, *, number=None):
        sha = independent_commit(project) if number is None else 'c' * 40
        data = material('repo' if number is None else 'pr', project, number or 1, text, sha)
        item = self.s2.register(candidate(project, sha, number))
        row = self.s2.claim([item], 's2-collector')
        self.assertIsNotNone(row)
        raw = json.dumps(data).encode()
        proof = dict(passed=True, disposition='pass', reasons=[], license_family='MIT',
                     license_scope='root', metrics={}, license_reference=None, license_attachments=[])
        with patch(f"datacollect.{data['kind']}_checks.assess", return_value=proof):
            pipeline.process(self.s2, row, self.counter,
                             lambda store, source: (raw, b'MIT fixture license',
                                                    dict(sha=sha, license_path='LICENSE')))
        result = self.s2.items([item])[0]
        self.assertEqual(result['status'], 'passed', result.get('reason'))
        self.assertEqual(self.s2.objects.read(result['raw_location']), raw)
        return result

    def test_s1_merges_signatures_s2_compares_finalizes_and_opens_pr_inventory(self):
        self.assertEqual(self.s1.database, self.s2.database)
        self.assertNotEqual(self.s1.work, self.s2.work)
        self.assertIsNot(self.s1.conn, self.s2.conn)
        self.assertFalse(self.s1.simulation or self.s2.simulation)
        text = ''.join(f'value_{i}_shared = compute_{i}(arg_{i}, factor_{i})\n' for i in range(120))
        first = self.collect(f'fixtures/{self.name}-left', text)
        second = self.collect(f'fixtures/{self.name}-right', text + '# extra explanation\n')
        self.assertNotEqual(first['url'], second['url'])
        self.assertNotEqual(first['url'].rsplit('/', 1)[-1], second['url'].rsplit('/', 1)[-1])
        for row in (first, second):
            self.assertEqual(row['dedup_state'], 'pending')
            self.assertTrue(row['text_sig_blob'])
            self.assertIsNone(self.s2.claim_refill_source(row['source_id'], 'before-selection'))

        # The index writer consumes only MySQL sig_blob. Neither decoded bodies
        # nor other objects are available in its independent working directory.
        with patch.object(self.s1.objects, 'read', side_effect=AssertionError('S1 object read')), \
                patch.object(self.s1.objects, 'materialize_file', side_effect=AssertionError('S1 body read')):
            merged = dedup.merge_pending(self.s1, workers=1)
        self.assertGreaterEqual(merged['queued_cpu'], 1)
        self.assertTrue((self.s1.work / 'signatures/base/state.json').is_file())
        self.assertFalse(self.s1.objects.root.exists())

        compared = []
        for _ in range(4):
            outcome = pair_review.verify_one(self.s2, 's2-pair-cpu')
            if outcome is None:
                break
            compared.append(outcome)
        self.assertTrue(compared)
        self.assertFalse(self.s2.query("SELECT task_id FROM data_pair_review_task WHERE status<>'done'"))
        tasks = self.s2.query('SELECT evidence_key FROM data_pair_review_task')
        self.assertTrue(all(self.s2.objects.exists(row['evidence_key']) for row in tasks))
        states = self.s2.query('SELECT content_status FROM data_text')
        self.assertIn('dup_rejected', [row['content_status'] for row in states])

        outcomes = [machine_review.review_one(self.s2, row['item_id'], apply=True, finalize_only=True)
                    for row in (first, second)]
        selected = [row for row in outcomes if row['status'] == 'selected']
        self.assertEqual(len(selected), 1, outcomes)
        winner = self.s2.items([selected[0]['item_id']])[0]
        state = self.s2.claim_refill_source(winner['source_id'], 's2-refill')
        self.assertIsNotNone(state)
        self.assertEqual(state['merged_before'], '2026-01-01T00:00:00Z')
        self.s2.commit_refill_page(winner['source_id'], 's2-refill', state['cursor'],
                                   [candidate(winner['project'], number=1)], None, True, total=1)
        self.s2.release_refill_source(winner['source_id'], 's2-refill')

        with patch.object(pipeline, 'signature', side_effect=AssertionError('grouped PR signature')):
            pr = self.collect(winner['project'], text + '# accepted PR change\n', number=1)
        self.assertEqual(pr['dedup_state'], 'checked')
        self.assertIsNone(pr['text_sig_blob'])
        self.assertEqual(machine_review.review_one(self.s2, pr['item_id'], apply=True,
                                                  finalize_only=True)['status'], 'selected')
        self.assertEqual(dedup.merge_pending(self.s1, workers=1)['batch'], 0)
        self.assertFalse(self.s1.objects.root.exists())
        self.assertTrue(all(path.is_relative_to(self.s1.work / 'signatures')
                            for path in self.s1.work.rglob('*') if path.is_file()))
        self.assertTrue(self.s2.repo_group_state(winner['source_id'])['ready'])

        local_before = {path.relative_to(self.s2.objects.root).as_posix(): path.read_bytes()
                        for path in self.s2.objects.root.rglob('*') if path.is_file()}
        self.assertEqual({key.split('/')[0] for key in local_before},
                         {'raw', 'rights', 'text', 'proof', 'pairs'})
        bucket = FakeBucket()
        prefix = 'fixture/formal'
        upload_stores = []

        def open_upload_store():
            # Each CLI owns and closes its own connection to the disposable DB.
            # Keep the live S1/S2 connections open for the assertions below.
            with patch.dict(os.environ, DATACOLLECT_MODE='dev',
                            DATACOLLECT_WORK_ROOT=str(self.s2.work)):
                store = Store()
            self.addCleanup(lambda: store.close() if store.conn.open else None)
            upload_stores.append(store)
            return store

        def fake_oss(work):
            return Objects(work, bucket=bucket, prefix=prefix)

        with patch.dict(os.environ, DATACOLLECT_WORK_ROOT=str(self.s2.work)), \
                patch.object(upload_objects, 'open_store', side_effect=open_upload_store), \
                patch.object(Objects, 'configured_oss', side_effect=fake_oss):
            for repeat in (False, True):
                output = io.StringIO()
                with redirect_stdout(output):
                    code = upload_objects.main(['--apply'])
                events = [json.loads(line) for line in output.getvalue().splitlines()]
                self.assertEqual(code, 0, events)
                summary = events[-1]
                self.assertEqual(summary['errors'], 0)
                self.assertGreater(summary['references'], 0)
                self.assertEqual(summary['files'], len(local_before))
                self.assertEqual(summary['uploaded'], 0 if repeat else len(local_before))
                self.assertEqual(summary['existing'], len(local_before) if repeat else 0)
                self.assertEqual(bucket.data, {f'{prefix}/{key}': data
                                               for key, data in local_before.items()})
                self.assertEqual(len(bucket.uploads), len(local_before))
            self.assertEqual(len(upload_stores), 2)
            self.assertIsNot(upload_stores[0].conn, upload_stores[1].conn)
            self.assertTrue(all(not store.conn.open for store in upload_stores))
            self.assertTrue(self.s1.conn.open and self.s2.conn.open)

            with patch.dict(os.environ, DATACOLLECT_OBJECT_STORAGE='oss'):
                self.s1.objects = Objects.configured('prod', self.s1.work)
            self.assertIs(self.s1.objects.bucket, bucket)
            for row in (first, second, pr):
                with self.s1.objects.materialize_file(row['text_location']) as remote_body:
                    self.assertEqual(remote_body.read_bytes(), self.s2.objects.read(row['text_location']))
        self.assertFalse((self.s1.work / 'objects').exists())
        self.assertEqual({path.relative_to(self.s2.objects.root).as_posix(): path.read_bytes()
                          for path in self.s2.objects.root.rglob('*') if path.is_file()}, local_before)


if __name__ == '__main__':
    unittest.main()
