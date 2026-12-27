"""Fixed-commit inventory replay and terminal origin changes without GitHub or a collector."""
from hashlib import sha256
import json
import os
from time import time_ns
import unittest
from unittest.mock import patch

from datacollect import pair_review, repo_origin
from datacollect.github_native import candidate
from datacollect.objects import pair_key
from datacollect.store import Store
from scripts.dedupe_repo_commits import reconcile_inventory

CUTOFF = '2026-12-27T00:00:00Z'


class PinnedCommitTests(unittest.TestCase):
    def test_only_full_tree_url_is_a_pin(self):
        self.assertEqual(repo_origin.pinned_commit('https://github.com/f/a/tree/' + 'B'*40), 'b'*40)
        for url in (None, '', 'https://github.com/f/a/tree/main', 'https://github.com/f/a/pull/'+'a'*40,
                    'https://github.com/f/a/tree/'+'d'*39, 'https://other.invalid/f/a/tree/'+'f'*40):
            self.assertIsNone(repo_origin.pinned_commit(url))


@unittest.skipUnless(os.getenv('DATACOLLECT_MYSQL_TESTS') == '1' and
                     os.getenv('DATACOLLECT_DB_NAME') == 'datacollect_engine_test', 'Isolated MySQL only')
class OfflineCommitTests(unittest.TestCase):
    def setUp(self):
        admin = Store()
        self.addCleanup(admin.close)
        name = f'datacollect_commits_{time_ns()}'
        admin.execute(f'CREATE DATABASE {name} CHARACTER SET utf8mb4')
        self.addCleanup(admin.execute, f'DROP DATABASE {name}')
        self.enterContext(patch.dict(os.environ, DATACOLLECT_DB_NAME=name, DATACOLLECT_GROUPED='1',
                                      DATACOLLECT_MERGED_BEFORE=CUTOFF, DATACOLLECT_COLLECT_KIND='repo'))
        self.db = Store()
        self.addCleanup(self.db.close)
        self.db.init()

    def seed(self, name, stars, commit='a', count=1):
        item = self.db.register(candidate('org/'+name, commit*40))
        source = self.db.items([item])[0]['source_id']
        self.db.set_repo_facts(source, stars=stars, merged_prs=count)
        return item, source

    def meta(self, source):
        return json.loads(self.db.query('SELECT repo_meta FROM data_source_registry WHERE source_id=%s',
                                         (source,))[0]['repo_meta'])

    def winner(self, source):
        return self.meta(source)['source_identity']['superseded_by']

    def select(self, item, source, *, status='selected', batch=None):
        text = self.db.execute(
            "INSERT INTO data_text(text_sha256,winner_item_id,source_id,kind,primary_language,domain,"
            "text_bytes,line_breaks,token_count,text_location,proof_location,dedup_state,content_status,batch_id) "
            "VALUES(%s,%s,%s,'repo','Rust','General Library',90000,10,42000,'fixture','proof','checked',%s,%s)",
            (sha256(str(item).encode()).digest(), item, source, status, batch))
        self.db.execute('UPDATE data_candidate SET text_id=%s,status=%s WHERE item_id=%s',
                        (text,'selected' if status=='selected' else 'passed',item))
        return text

    def test_read_only_then_apply_twice_preserves_candidate_evidence_and_no_repo(self):
        first, low = self.seed('first', 30)
        second, high = self.seed('second', 50)
        _, zero = self.seed('zero', 500, count=0)
        # Model a historical ledger created before registration elected fixed commits.
        self.db.execute("UPDATE data_source_registry SET repo_meta=JSON_REMOVE(repo_meta,'$.source_identity')")
        self.db.register(candidate('org/only-pr', number=3))
        self.db.register(candidate('org/first', number=7))
        self.db._meta_set(low, 'discovery', dict(commit_sha='c'*40,tree_sha='d'*40))
        before = self.db.query('SELECT * FROM data_source_registry ORDER BY source_id')
        original = self.db.query('SELECT * FROM data_candidate ORDER BY item_id')
        summary, preview = reconcile_inventory(self.db)
        self.assertEqual(summary['comparable'], 3)
        self.assertEqual(summary['missing_candidates'][0]['project'], 'org/only-pr')
        self.assertEqual(before, self.db.query('SELECT * FROM data_source_registry ORDER BY source_id'))
        self.assertEqual(preview, reconcile_inventory(self.db,apply=True)[1])
        self.assertEqual(self.winner(low), high)
        self.assertEqual(self.winner(zero), high)
        self.assertEqual(self.meta(low)['discovery']['commit_sha'], 'c'*40)
        self.assertEqual(reconcile_inventory(self.db,apply=True)[0]['changed_sources'], 0)
        self.assertEqual(original, self.db.query('SELECT * FROM data_candidate ORDER BY item_id'))
        self.assertEqual(self.db.claim_batch([first], 'loser'), [])
        self.assertEqual(self.db.claim_batch([second], 'winner')[0]['item_id'], second)

    def test_direct_discovery_shares_the_mining_election_and_keeps_the_manifest_clean(self):
        from scripts.discover_github import register_page
        original, source = self.seed('original', 1)
        page = [dict(candidate('org/new', 'a'*40), _repo_inventory=dict(repository=dict(
            stargazerCount=200, diskUsage=456, mergedInventory=dict(totalCount=10))))]
        self.assertEqual(register_page(self.db, page, []), page)
        self.assertNotIn('_mining_facts', page[0])
        winner = self.winner(source)
        self.assertIsNotNone(winner)
        self.assertEqual(self.meta(winner)['stars'],200)
        self.assertEqual(self.meta(winner)['disk_kb'],456)
        self.assertEqual(self.meta(winner)['merged_prs'],10)
        self.assertEqual(self.db.claim_batch([original],'stopped'),[])
        self.assertEqual(self.db.claim_batch(None,'active')[0]['source_id'],winner)

    def test_all_zero_stays_parked_until_positive_observation(self):
        _, low = self.seed('low', 1,count=0)
        _, high = self.seed('high', 2,count=0)
        reconcile_inventory(self.db,apply=True)
        self.assertEqual(self.winner(low), high)
        self.assertFalse(self.db.claim_batch(None,'worker'))
        self.db.set_repo_volume(low, 1)
        self.assertEqual(self.winner(high), low)
        self.assertEqual(self.db.claim_batch(None,'worker')[0]['source_id'], low)

    def test_bad_verified_pin_is_isolated_and_never_overwritten(self):
        _, first = self.seed('first', 999)
        self.seed('second', 100)
        self.db._meta_set(first, 'source_identity', dict(commit_sha='b'*40))
        _, third = self.seed('third', 100, 'c')
        _, fourth = self.seed('fourth', 2, 'c')
        summary, _ = reconcile_inventory(self.db,apply=True)
        self.assertEqual(len(summary['skipped']),1)
        self.assertEqual(self.meta(first)['source_identity'], dict(commit_sha='b'*40))
        self.assertEqual(self.winner(fourth), third)

    def test_terminal_repo_failure_switches_in_place_without_rediscovery(self):
        first, high = self.seed('first', 50)
        second, low = self.seed('second', 1)
        reconcile_inventory(self.db,apply=True)
        claimed = self.db.claim_batch(None, 'primary')[0]
        self.db.finish(claimed, 'rejected','insufficient original content')
        self.assertEqual(self.winner(high),low)
        self.assertIsNone(self.winner(low))
        self.assertEqual(self.db.items([first])[0]['reason'],'insufficient original content')
        self.assertEqual(self.db.claim_batch(None,'fallback')[0]['item_id'],second)

    def test_zero_deliverable_pr_after_last_page_activates_backup(self):
        item, high = self.seed('first', 50)
        _, low = self.seed('second', 1)
        reconcile_inventory(self.db,apply=True)
        self.select(item, high)
        self.db._refresh_source(high, refresh_priority=False)
        self.assertIsNotNone(self.db.claim_refill_source(high, 'refill'))
        self.db.commit_refill_page(high,'refill',None,[],None,True,total=0)
        self.db.release_refill_source(high,'refill')
        self.assertEqual(self.winner(high), low)
        self.assertEqual(self.db.repo_group_state(high)['reason'], 'same_origin_superseded')
        self.assertEqual(self.db.claim_batch(None,'next')[0]['source_id'],low)

    def test_retryable_pr_and_awaiting_review_keep_representative(self):
        item, high = self.seed('first', 50)
        _, low = self.seed('second', 1)
        pr = self.db.register(candidate('org/first', number=1))
        self.select(item, high)
        self.db._meta_set(high,'pr_inventory',dict(merged_before=CUTOFF,exhausted=True))
        for status in ('failed','needs_review','passed','working','queued'):
            self.db.execute("UPDATE data_candidate SET status=%s,boundary_note=JSON_OBJECT('inventory_merged_before',%s) WHERE item_id=%s",
                            (status,CUTOFF,pr))
            reconcile_inventory(self.db,apply=True)
            self.assertEqual(self.winner(low),high)
        self.db.execute("UPDATE data_candidate SET status='rejected' WHERE item_id=%s",(pr,))
        self.db.refresh_repo_priority([high])
        self.assertEqual(self.winner(high),low)

    def test_verified_tree_bridge_keeps_assigned_representative_on_reencounter(self):
        first,a = self.seed('a',100)
        _,b = self.seed('b',50)
        third,c = self.seed('c',5,'c')
        reconcile_inventory(self.db,apply=True)
        self.select(first,a)
        self.select(third,c,batch=5)
        for source,sha in ((a,'a'),(c,'c')):
            self.db.set_source_identity(source,source_identity=dict(commit_sha=sha*40,tree_sha='d'*40,root_commit_sha='f'*40))
        self.assertEqual(self.winner(b),c)
        self.db.set_repo_facts(b,stars=10000)
        self.assertEqual(self.db.elect_source_origin(b),c)
        reconcile_inventory(self.db,apply=True)
        self.assertEqual((self.winner(a),self.winner(b),self.winner(c)),(c,c,None))

    def test_verified_near_rejection_unlocks_backup_under_original_id(self):
        item,high = self.seed('first', 50)
        _,low = self.seed('second', 1)
        other,history = self.seed('history',100,'b')
        reconcile_inventory(self.db,apply=True)
        a = self.select(item,high,status='pending_dedup')
        b = self.select(other,history)
        digest=sha256(b'fixture').digest()
        self.db.execute("INSERT INTO data_pair_review_task(text_id_a,text_id_b,sha_a,sha_b,hit_summary,status,"
            "evidence_key,evidence_sha256) VALUES(%s,%s,%s,%s,'{}','verified',%s,%s)",
            (a,b,sha256(str(item).encode()).digest(),sha256(str(other).encode()).digest(),pair_key(a,b,digest),digest))
        with pair_review.transaction(self.db):
            self.assertEqual(pair_review._settle(self.db,[a,b]),{a:b})
        self.assertEqual(self.winner(high),low)
        self.assertEqual(self.db.claim_batch(None,'next')[0]['source_id'],low)
