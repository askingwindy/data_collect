"""Per-attempt source publication, recovery and exact retained material checks."""
import json
import os
import time
import unittest
from unittest.mock import Mock, patch

from tests.assembly_fixtures import independent_commit, material
from datacollect import pr_checks, repo_checks
from datacollect.github_native import candidate
from datacollect.pipeline import run, fetch, prepare, process
from datacollect.selection import rebuild
from datacollect.store import Store, TaskOwnershipError


class WholeSampleLimits(unittest.TestCase):
    def test_repo_resource_budget_and_pr_limits_remain_separate(self):
        with patch.dict(os.environ, {}, clear=True):
            self.assertIsNone(repo_checks.limit_reason(1024 * 1024 * 1024, 10**11))
            self.assertIn('Repo body resource limit', repo_checks.limit_reason(1024 * 1024 * 1024 + 1))
            with patch.dict(os.environ, DATACOLLECT_REPO_MAX_BYTES='1', DATACOLLECT_REPO_MAX_TOKENS='invalid'):
                self.assertIsNone(repo_checks.limit_reason(1024 * 1024 * 1024, 10**11))
            prefix = 'DATACOLLECT_PR_MAX_'
            with patch.dict(os.environ, {prefix + 'BYTES': '6', prefix + 'TOKENS': '32000'}):
                self.assertIsNone(pr_checks.limit_reason(6, 32000))
                self.assertIn(prefix + 'BYTES', pr_checks.limit_reason(7, 32000))
                self.assertIn(prefix + 'TOKENS', pr_checks.limit_reason(6, 32001))
                self.assertIsNone(repo_checks.limit_reason(7, 32001))
                os.environ[prefix + 'TOKENS'] = '0'
                with self.assertRaisesRegex(ValueError, prefix + 'TOKENS'):
                    pr_checks.limit_reason(6, 32000)

    def test_exact_digest_hit_rechecks_identities_and_current_token_ceiling(self):
        store, counter = Mock(), Mock()
        store.find_text.return_value = dict(token_count=32001)
        with patch.dict(os.environ, {'DATACOLLECT_PR_MAX_TOKENS': '32000'}, clear=True):
            status, reason, plan, note = prepare(store, dict(kind='pr'), '相同', b'license', counter)
        self.assertEqual((status, plan), ('rejected', None))
        self.assertIn('DATACOLLECT_PR_MAX_TOKENS', reason)
        self.assertTrue(note['stage_metrics']['same_body_count_reused'])
        self.assertEqual(note['screened_out']['text_bytes'], 6)
        counter.count.assert_not_called()


@unittest.skipUnless(os.getenv('DATACOLLECT_MYSQL_TESTS') == '1' and
                     os.getenv('DATACOLLECT_DB_NAME') == 'datacollect_engine_test', 'Isolated MySQL only')
class AttemptPublicationTests(unittest.TestCase):
    def setUp(self):
        self.db = Store()
        self.db.init()
        self.addCleanup(self.db.close)
        self.project = f'fixture/source-{time.time_ns()}'
        self.item = self.db.register(candidate(self.project, independent_commit(self.project)))
        self.counter = Mock()
        self.counter.count.return_value = 32000
        self.enterContext(patch('builtins.print'))

    def download(self, db, row):
        data = material(project=row['project'], sha=independent_commit(row['project']))
        return json.dumps(data).encode(), b'Fixture permission', dict(sha=data['sha'], license_path='LICENSE')

    def download_pr(self, db, row):
        source = material('pr', project=row['project'], number=int(row['native_key'][5:]))
        usage = dict(graphql_cost=21, graphql_requests=22, graphql_unknown=1)
        db.record_traffic(row, 22, 1000, usage=usage)
        proof = dict(sha=source['sha'], license_path='LICENSE', **usage)
        return json.dumps(source).encode(), b'Fixture permission', proof

    def test_pr_hard_stop_stays_exclusive_and_reuses_bound_pair_after_explicit_recovery(self):
        item = self.db.register(candidate(self.project, number=1))
        claimed = self.db.claim([item], 'stopped')
        with patch('datacollect.assembly.build', side_effect=SystemExit), self.assertRaises(SystemExit):
            process(self.db, claimed, self.counter, self.download_pr)
        saved, = self.db.items([item])
        self.assertEqual((saved['status'], saved['text_id']), ('working', None))
        self.assertEqual(saved['raw_location'], f"raw/{item}/{claimed['attempt_id']}.bin")
        # Even if a past lease_until exists in DB, workers never auto-reclaim working tasks.
        self.db.execute('UPDATE data_candidate SET lease_until=NOW(6)-INTERVAL 1 SECOND WHERE item_id=%s', (item,))
        self.assertIsNone(self.db.claim([item], 'other'))
        # Only explicit operator recovery returns the stopped item to queued.
        self.db.retry(item, 'confirmed stopped', 'stopped', attempt=claimed['attempt_id'])
        with (patch('datacollect.pipeline.collect') as collect,
              patch('datacollect.pipeline.github_wait', return_value=600),
              patch.object(self.db.objects, 'put', wraps=self.db.objects.put) as put):
            result, = run(self.db, [item], 'restart', self.counter, once=True)
            self.assertEqual(result['status'], 'needs_review')
            collect.assert_not_called()
            self.assertTrue(all(c.args[0].startswith('text/') for c in put.call_args_list))
        with self.assertRaises(TaskOwnershipError):
            self.db.retain_pr(claimed, **claimed['_retained'])
        self.assertIsNone(self.db.claim([item], 'another'))

    def test_bound_pr_reuse_checks_pair_origin_and_both_digests(self):
        item = self.db.register(candidate(self.project, number=56))
        claimed = self.db.claim([item], 'stopped')
        with patch('datacollect.assembly.build', side_effect=SystemExit), self.assertRaises(SystemExit):
            process(self.db, claimed, self.counter, self.download_pr)
        saved, = self.db.items([item])
        note = json.loads(saved['boundary_note'])
        raw, rights = (self.db.objects.read(saved[k]) for k in ('raw_location', 'rights_location'))
        with patch('datacollect.pipeline.collect') as collect:
            for altered in [dict(raw_location='raw/999/888.bin'), dict(rights_location='rights/999/888.txt'),
                            dict(boundary_note=json.dumps(dict(note, native_key='pull/57')))]:
                with self.assertRaises(ValueError):
                    fetch(self.db, dict(saved, **altered))
            for damaged in [(b'x' * len(raw), rights), (raw, b'x' * len(rights))]:
                with patch.object(self.db.objects, 'read', side_effect=damaged), self.assertRaises(ValueError):
                    fetch(self.db, saved)
            collect.assert_not_called()
        self.db.finish(claimed, 'interrupted', 'fixture', **claimed['_retained'])

    def test_retained_original_retried_without_network_and_verified_by_digest(self):
        self.counter.count.side_effect = ValueError('Tokenizer unavailable')
        run(self.db, [self.item], 'first', self.counter, self.download)
        first, = self.db.items([self.item])
        self.assertEqual(first['status'], 'failed')
        raw = self.db.objects.read(first['raw_location'])
        self.assertEqual(len(raw), first['expected_bytes'])
        self.db.retry(self.item, 'Tokenizer ready')
        self.counter.count.side_effect = None
        with patch('datacollect.pipeline.collect', side_effect=AssertionError('No network')):
            run(self.db, [self.item], 'next', self.counter)
        row, = self.db.items([self.item])
        self.assertEqual((row['status'], row['token_count']), ('needs_review', 32000))
        self.assertNotEqual(row['raw_location'], first['raw_location'])
        self.assertEqual(rebuild(self.db, row)[1]['assembly']['method'], 'repo-level')
        proof = json.loads(row['boundary_note'])
        proof['license_manifest_blobs'] = {'Cargo.toml': 'a' * 40}
        with self.assertRaisesRegex(ValueError, 'package license declarations changed'):
            rebuild(self.db, dict(row, boundary_note=json.dumps(proof)))
        self.db.set_metadata(self.item, vuln_related=False, reviewer='fixture', basis='fixture')
        self.assertEqual(self.db.items([self.item])[0]['author'], row['author'])
        with self.assertRaises(ValueError):
            self.db.set_metadata(self.item, author='other', reviewer='fixture', basis='fixture')
        with patch.object(self.db.objects, 'read', side_effect=[b'x' * len(raw), b'Fixture permission']):
            with self.assertRaisesRegex(ValueError, 'evidence changed'):
                fetch(self.db, row)

    def test_registration_replays_cannot_replace_witness_or_spawn_revisions(self):
        ids = self.db.register_group([candidate(self.project.upper(), 'b' * 40),
                                      candidate(self.project, number=1), candidate(self.project, number=2)])
        self.assertEqual(ids[0], self.item)
        self.assertEqual(len(set(ids)), 3)
        row, = self.db.items([self.item])
        self.assertTrue(row['url'].endswith(independent_commit(self.project)))
        for key in ('expected_bytes', 'rights_url', 'primary_language', 'domain', 'type'):
            self.assertIsNone(row[key])
        run(self.db, [self.item], 'first', self.counter, self.download)
        saved, = self.db.items([self.item])
        self.assertEqual(self.db.register(candidate(self.project, 'c' * 40)), self.item)
        self.assertEqual(self.db.items([self.item]), [saved])
        for item in ids[1:]:
            self.db.finish(self.db.claim([item], 'fixture'), 'rejected', 'fixture only')

    def test_repo_body_ceiling_removed_while_pr_token_ceiling_retains_original(self):
        pr = self.db.register(candidate(self.project, number=42))

        def download(db, row):
            data = material(row['kind'], project=row['project'], sha=independent_commit(row['project']))
            return json.dumps(data).encode(), b'Fixture license', dict(sha=data['sha'], license_path='LICENSE')

        self.counter.count.return_value = 32001
        with patch.dict(os.environ, DATACOLLECT_REPO_MAX_BYTES='1', DATACOLLECT_PR_MAX_TOKENS='32000'):
            run(self.db, [self.item, pr], 'ceiling', self.counter, download)
        repo, pull = self.db.items([self.item, pr])
        self.assertEqual(self.counter.count.call_count, 2)
        self.assertEqual(repo['token_count'], 32001)
        self.assertNotEqual(repo['status'], 'rejected')
        self.assertIsNotNone(repo['text_id'])
        self.assertEqual(pull['token_count'], 32001)
        self.assertEqual((pull['status'], pull['text_id']), ('rejected', None))
        self.assertIn('PR_MAX_TOKENS', pull['reason'])
        self.assertIs(json.loads(pull['processing_note'])['over_limit'], True)
        for row in (repo, pull):
            self.assertEqual(self.db.objects.read(row['rights_location']), b'Fixture license')
            self.assertEqual(len(self.db.objects.read(row['raw_location'])), row['expected_bytes'])

    def test_filtered_repository_is_rejected_and_retains_both_inputs(self):
        def filtered(db, row):
            data = material(project=row['project'], sha=independent_commit(row['project']))
            data['files'][0]['path'] = 'generated.min.js'
            return json.dumps(data).encode(), b'Fixture license', dict(sha=data['sha'], license_path='LICENSE')

        run(self.db, [self.item], 'filtered', self.counter, filtered)
        saved, = self.db.items([self.item])
        self.assertEqual(saved['status'], 'rejected')
        self.assertIsNone(saved['text_id'])
        self.assertEqual(self.db.objects.read(saved['rights_location']), b'Fixture license')
        self.assertIn(b'generated.min.js', self.db.objects.read(saved['raw_location']))
        self.counter.count.assert_not_called()

    def test_pr_inherits_repo_domain_without_using_changed_readme_or_live_replay_lookup(self):
        self.db.execute('UPDATE data_candidate SET domain=%s WHERE item_id=%s', ('Database', self.item))
        pr = self.db.register(candidate(self.project, number=42))
        explicit = self.db.register(dict(candidate(self.project, number=43), domain='OS Kernel'))
        other = self.db.register(candidate(self.project + '-unrelated', number=42))

        def download(db, row):
            data = material('pr', project=row['project'], number=int(row['native_key'].split('/')[1]),
                            text='New compiler documentation')
            data.pop('domain')
            data['files'][0]['path'] = 'subdir/README.md'
            data['commits'][0]['patches'][0]['path'] = 'subdir/README.md'
            return json.dumps(data).encode(), b'Fixture license', dict(sha=data['sha'], license_path='LICENSE')

        run(self.db, [pr, explicit, other], 'inherit', self.counter, download)
        inherited, requested, unrelated = self.db.items([pr, explicit, other])
        self.assertEqual([r['domain'] for r in (inherited, requested, unrelated)],
                         ['Database', 'OS Kernel', 'General Library'])
        self.assertEqual(json.loads(inherited['boundary_note'])['repo_label']['item_id'], self.item)
        self.db.execute('UPDATE data_candidate SET domain=NULL WHERE item_id=%s', (self.item,))
        self.assertEqual(rebuild(self.db, inherited)[1]['domain'], 'Database')
        self.db.finish(self.db.claim([self.item], 'fixture'), 'rejected', 'fixture only')

    def test_losing_ownership_does_not_stop_independent_objects(self):
        other = self.db.register(candidate(self.project + '-other', independent_commit(self.project + '-other')))

        def supersede(db, row):
            if row['item_id'] == self.item:
                db.retry(self.item, 'Worker gone', worker='initial', attempt=row['attempt_id'])
                current = db.claim([self.item], 'initial')
                db.finish(current, 'failed', 'new owner')
                raise ValueError('late worker')
            return self.download(db, row)

        results = run(self.db, [self.item, other], 'initial', self.counter, supersede)
        self.assertEqual([r['status'] for r in results], ['superseded', 'pending_review'])
