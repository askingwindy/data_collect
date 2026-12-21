"""Deterministic queue and tree fixtures. No live network, model or collection database."""
import json
import lzma
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event, Barrier
import unittest
from unittest.mock import Mock, patch
from urllib.error import HTTPError

from datacollect import discovery, supply_feeder as feeder
from datacollect.http_client import get_stream
from datacollect.pipeline import manifest
from scripts.supply_feeder import next_wait, read_queue
from scripts.catalog_projects import catalog_rows

REF = 'a'*40


def tree(*files):
    return json.dumps(dict(tree=[dict(type='blob', mode='100644', path=p, size=n)
                                 for p,n in [('LICENSE',8),*files]], truncated=False)).encode()


class Queue:
    mode = 'dev'
    database = 'offline'
    simulation = True

    def __init__(self):
        self.pending = 0
        self.rows = []
        self.broken = set()

    def query(self, sql, args=()):
        if sql.startswith('SELECT COUNT(*)'):
            return [dict(n=self.pending)]
        if sql.startswith('SELECT c.item_id,s.channel'):
            return self.rows
        raise AssertionError(sql)

    def items(self, ids):
        return [row for row in self.rows if row['item_id'] in ids]

    def register(self, row):
        if row['native_key'] in self.broken:
            raise ValueError('conflicting path')
        for known in self.rows:
            if feeder.identity(row) == feeder.identity(known):
                return known['item_id']
        number = len(self.rows)+1
        self.rows.append(dict(row, item_id=number, attempts=0, text_id=None))
        return number


class FeederTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.output = self.root/'feed'
        self.seeds = self.root/'seeds.csv'
        self.seeds.write_text(f'project,domain,commit\nOrg/Demo,Software,{REF}\n')
        self.api = self.enterContext(patch('datacollect.discovery.http_client.get_bytes'))
        self.git = self.enterContext(patch('datacollect.discovery.subprocess.run'))
        self.git.return_value.stdout = REF+'\tHEAD\n'
        self.archive = self.enterContext(patch('datacollect.discovery.http_client.get_stream'))
        self.queue = Queue()

    def cycle(self, **kw):
        opts=dict(search=False, seeds=self.seeds, tree_source='api')
        opts.update(kw)
        return feeder.feed(self.queue,self.output,**opts)

    def test_dense_and_sparse_handoffs_use_actual_bytes_and_request_budget(self):
        mib = 1024**2
        stats = dict(tree_source='api', blob_bytes=126*mib)
        self.assertEqual(discovery._auto_transport(stats, 128, 26*mib), 'archive')
        self.assertEqual(discovery._auto_transport(stats, 128, 6*mib), 'raw')
        self.assertEqual(discovery._auto_transport(dict(stats, archive_unavailable=True), 128, 26*mib), 'raw')
        self.assertEqual(discovery._auto_transport(dict(stats, blob_bytes=145*mib), 128, 80*mib), 'raw')
        self.assertEqual(discovery._auto_transport(dict(stats, blob_bytes=30*mib), 4, mib), 'raw')
        self.assertEqual(discovery._auto_transport(dict(stats, tree_source='archive'), 1, mib), 'archive')

    def test_raw_turns_build_stock_without_requiring_downloads(self):
        self.seeds.write_text('project,domain,commit\n' + ''.join(
            f'Org/{name},Software,{REF}\n' for name in ('A','B','C')))
        self.api.return_value = tree(('weight.dat', 190*1024**2), *[(f'f{i}.py', 151000) for i in range(9)])
        first = self.cycle(batch_size=6, max_raw_per_project=2)
        self.assertEqual(first['transports'], {'raw': 6})
        self.assertEqual([r['project'] for r in self.queue.rows], ['Org/A','Org/B','Org/C'] * 2)
        for row in self.queue.rows:
            row.update(status='queued')
        self.queue.rows[0].update(status='working', attempts=1)
        again = self.cycle(max_per_project=4, max_raw_per_project=2)
        self.assertEqual(again['transports'], {'raw': 6})
        self.assertEqual(again['deferred_by_reason'], {'stock_limit': 15})
        for row in self.queue.rows[6:]:
            row['status'] = 'queued'
        after = self.cycle(max_per_project=4, max_raw_per_project=2)
        self.assertEqual((after['registered'], after['idle_reason']), (0, 'project_capacity'))
        self.queue.rows[0].update(status='rejected')
        last = self.cycle(max_per_project=4, max_raw_per_project=2)
        self.assertEqual((last['registered'], self.queue.rows[-1]['project']), (1,'Org/A'))
        self.assertEqual(len({feeder.identity(row) for row in self.queue.rows}), 13)
        self.assertEqual(self.api.call_count, 3)

    def test_mixed_inventory_scopes_cannot_bypass_raw_limit(self):
        from collections import Counter
        targets = [(dict(channel='GitHub', project='A/B', native_key=str(i), expected_bytes=160000-i),
                    dict(band='main', tree_source='api' if i else 'archive', blob_bytes=200*1024**2, commit=REF))
                   for i in range(24)]
        picked = feeder.schedule(targets, {}, Counter(), 100, 128, 12)
        self.assertEqual(picked, targets[:1])
        self.assertEqual(feeder.schedule(targets[1:], {}, Counter(), 100, 128, 12), targets[1:13])

    def test_pending_raw_does_not_block_a_different_archive_group(self):
        from collections import Counter
        targets = [(dict(channel='GitHub', project='Org/Lib', native_key=str(i), expected_bytes=151000),
                    dict(band='main', tree_source='api', blob_bytes=1510000, commit=REF))
                   for i in range(9)]
        outstanding = Counter({'org/lib': 1})
        self.assertEqual(feeder.schedule(targets, {}, Counter(), 1, 128, 12), targets[:1])
        self.assertEqual(feeder.schedule(targets[1:], {}, outstanding, 100, 128, 12), targets[1:])
        deferred = {}
        self.assertEqual(feeder.schedule(targets[1:], {}, outstanding, 100, 128, 12,
                                         archives={discovery._archive_url('Org/Lib', REF)}, deferred=deferred), [])
        self.assertEqual(deferred, {'archive_inflight': 8})

    def test_bad_project_and_search_files_leave_other_inventories_usable(self):
        for status in ('truncated', 'duplicate', 'broken'):
            folder = self.output/'inventory'/'old'/status
            folder.mkdir(parents=True)
            (folder/'discovery.json').write_text('{' if status == 'broken' else json.dumps(
                dict(projects=[dict(project='old/' + status, status=status)])))
        state = self.output/'search.json'
        state.write_text('{')
        self.api.return_value = tree(('a.py', 160000), ('b.py', 160000))
        first = self.cycle(search=True, batch_size=1)
        self.assertEqual(first['registered'], 1)
        self.assertTrue(first['discovery']['search_unavailable'])
        self.assertEqual(len(first['errors']), 2)
        second = self.cycle(search=False)
        self.assertEqual((second['registered'], len(second['errors'])), (1, 1))
        self.assertEqual(state.read_text(), '{')
        self.api.assert_called_once()

    def test_bad_inventory_record_does_not_hide_the_next_valid_row(self):
        self.api.return_value = tree(('a.py', 160000), ('b.py', 160000))
        self.cycle(batch_size=1)
        rows = self.output/'inventory/org/demo/eligible.jsonl'
        valid = rows.read_bytes()
        bad = json.loads(valid.splitlines()[-1])
        del bad['band']
        rows.write_bytes(b'\xff\n' + json.dumps(bad).encode() + b'\n' + valid)
        event = self.cycle()
        self.assertEqual([err['line'] for err in event['errors']], [1, 2])
        self.assertEqual(event['registered'], 1)
        self.assertEqual(len(self.queue.rows), 2)

    def test_capped_inventory_leaves_room_for_discovery_and_keeps_archive_together(self):
        self.api.return_value = tree(*[(f'f{i}.py', 151000) for i in range(9)])
        first = self.cycle(batch_size=5, max_per_project=3)
        self.assertEqual((first['transports'], first['deferred_files']), ({'archive': 3}, 6))
        for row in self.queue.rows:
            row.update(status='queued')
        with self.seeds.open('a') as f:
            f.write(f'Org/B,Software,{REF}\n')
        second = self.cycle(batch_size=5, max_per_project=3)
        self.assertEqual(second['project_counts'], {'org/b': 3})
        self.assertEqual(second['transports'], {'archive': 3})
        self.assertEqual(self.api.call_count, 2)

    def test_stocked_and_stopped(self):
        self.queue.pending=5
        self.assertEqual(self.cycle(low_water=5,search=True)['status'],'stocked')
        self.queue.pending=0
        stop=Event()
        stop.set()
        self.assertEqual(self.cycle(stop=stop)['status'],'stopped')
        self.api.assert_not_called()
        self.assertEqual(self.queue.rows,[])

    def test_unbounded_keeps_raw_turns_and_discovers_past_full_stock(self):
        self.api.return_value = tree(('weight.dat', 190*1024**2), *[(f'f{i}.py', 151000) for i in range(133)])
        self.assertEqual(self.cycle(batch_size=128, max_raw_per_project=128)['registered'], 128)
        for row in self.queue.rows:
            row['status'] = 'queued'
        self.queue.pending = 5011
        self.assertEqual(self.cycle(low_water=5000)['status'], 'stocked')

        self.seeds.write_text(f'project,domain,commit\nOrg/New,Software,{REF}\n')
        self.api.return_value = tree(('other.py', 151000))
        stop = Event()
        scans = feeder.RollingScans(1, stop)
        self.addCleanup(scans.close)

        def turn(batch_size):
            return self.cycle(continuous=True, stop=stop, scans=scans, unbounded=True, low_water=5000,
                              batch_size=batch_size, max_raw_per_project=2)

        first = turn(3)
        self.assertTrue(first['unbounded'])
        self.assertIsNone(first['low_water'])
        self.assertEqual(first['project_limits'], {'total': None, 'raw': 2})
        self.assertEqual(first['project_counts'], {'org/demo': 2})
        self.assertEqual(first['deferred_by_reason'], {'raw_turn': 3})
        self.assertEqual(next_wait(first, 15), 5)
        self.assertEqual(first['submitted'], ['Org/New'])
        scans.jobs['org/new'].result(3)
        self.assertEqual(turn(2)['project_counts'], {'org/new': 1, 'org/demo': 1})
        small_batch = turn(1)
        self.assertEqual(small_batch['deferred_by_reason'], {'batch_limit': 1})
        self.assertEqual(next_wait(small_batch, 15), 5)
        self.assertEqual(turn(3)['registered'], 1)
        self.assertEqual(turn(3)['registered'], 0)
        self.assertEqual(len({feeder.identity(row) for row in self.queue.rows}), 134)
        self.assertEqual(self.api.call_count, 2)

    def test_last_ready_stock_does_not_launch_another_scan(self):
        self.api.return_value = tree(('a.py', 150000), ('b.py', 160000))
        self.cycle(batch_size=1)
        with self.seeds.open('a') as f:
            f.write(f'Org/Unneeded,Software,{REF}\n')
        self.queue.pending = 4999
        stop = Event()
        scans = feeder.RollingScans(3, stop)
        self.addCleanup(scans.close)
        result = self.cycle(continuous=True, scans=scans, search=True, low_water=5000)
        self.assertEqual(result['registered'], 1)
        self.assertFalse(scans.jobs)
        self.assertIsNone(scans.search)
        self.api.assert_called_once()

    def test_catalog_reads_only_engineering_homepages_not_distributions_or_assets(self):
        def paragraph(name,section='libdevel',size=4000000):
            return (f'Package: candidate\nSection: misc\nHomepage: https://github.com/{name}\n'
                    f'Checksums-Sha256:\n {"a"*64} {size} x.orig.tar.xz\n {"b"*64} 9000000 x.debian.tar.gz\n'
                    f'Package-List:\n x deb {section} optional arch=any')
        path = self.root/'Sources.xz'
        entries = [paragraph('Org/Code.git/'),paragraph('org/code'),paragraph('Org/Old'),paragraph('Org/Code/wiki'),
                   paragraph('Org/Other','fonts'),paragraph('Org/tiny',size=1000),paragraph('Org/themes'),
                   paragraph('Org/exploits'),paragraph('Org/large',size=50000001),paragraph('Org/DB','database',9000000)]
        path.write_bytes(lzma.compress('\n\n'.join(entries).encode()))
        self.assertEqual(list(catalog_rows(path,{'org/old'})),[('Org/DB','Storage'),('Org/Code','System Libraries')])
        self.api.assert_not_called()
        self.assertEqual(self.queue.rows,[])

    def test_queue_bounded_and_replay_uses_source_key(self):
        self.api.return_value=tree(('a.py',153000),('b.go',115000),('test/c.py',170000),('d.go',99999))
        first=self.cycle(batch_size=1)
        self.assertEqual((first['available'],first['registered']),(2,1))
        p=self.output/'batches'/first['batch']
        rows=manifest(p/'manifest.csv')
        self.assertEqual([r['native_key'] for r in rows],['a.py'])
        self.assertIn('/'+REF+'/',rows[0]['url'])
        report=json.loads((p/'discovery.json').read_text())
        self.assertEqual(report['ids'],[1])
        self.assertEqual(discovery.history_keys([p]),{('org/demo',REF,'a.py')})
        self.queue.rows[0].update(project='org/DEMO',url='a different commit')
        self.assertEqual(self.cycle()['registered'],1)
        self.assertEqual(self.cycle()['registered'],0)
        self.assertEqual([r['native_key'] for r in self.queue.rows],['a.py','b.go'])
        self.api.assert_called_once()

    def test_history_is_channel_specific_and_excludes_revisions(self):
        self.api.return_value=tree(('a.py',135000),('b.go',145000),('c.rs',132000))
        old=self.root/'old'
        discovery.discover(self.seeds,old,limits=dict(main=1,small=0,large=0))
        history=self.root/'record.csv'
        history.write_text('channel,project,native_key,commit\nGitHub,org/demo,c.rs,previous\nRFC Editor,org/demo,a.py,\n')
        with (old/'objects.jsonl').open('a') as f:
            f.write(json.dumps(dict(reason='selected',channel='RFC Editor',project='IETF RFC',native_key='rfc123'))+'\n')
        self.assertEqual(discovery.history_keys([old]),{('org/demo',REF,'b.go')})
        self.cycle(inventories=[old],history=[history])
        self.assertEqual([r['native_key'] for r in self.queue.rows],['a.py'])
        self.assertEqual(feeder.identity(dict(channel='GitHub',project='FACEBOOK/React.git',native_key='p')),
                         ('GitHub','react/react','p'))

    def test_search_excludes_mirrors_rotates_and_retains_next_project(self):
        projects=[dict(full_name='Org/Fork',fork=True),dict(full_name='Org/Hidden',private=True),
                  dict(full_name='Org/Same',mirror_url='other'),dict(full_name='Org/First'),dict(full_name='Org/Next')]
        self.api.side_effect=[json.dumps(dict(items=projects)).encode(),tree(('abc.py',148000)),tree(('def.py',150000))]
        self.assertEqual(self.cycle(search=True,project_limit=1)['scanned'],['Org/First'])
        self.assertEqual(self.cycle(search=True,project_limit=1)['scanned'],['Org/Next'])
        self.assertEqual(self.api.call_count,3)
        self.assertIn('/search/repositories?',self.api.call_args_list[0].args[0])
        self.assertEqual(self.git.call_count,2)

    def test_continuous_reserves_curated_then_ranks_relevant_cached_hits(self):
        self.output.mkdir()
        pool=[dict(project='Org/30-Days-Of-Python',domain='A'),dict(project='Org/awesome-cheatsheets',domain='A'),
              dict(project='Org/Reader',domain='A'),dict(project='Org/Scanner',domain='B'),
              dict(project='sqlmapproject/sqlmap',domain='B'),dict(project='Org/Writer',domain='A')]
        (self.output/'search.json').write_text(json.dumps(dict(cursor=1,retry_at=feeder.time.time()+100,pending=pool)))
        projects=feeder.new_projects(self.output,self.seeds,set(),2,True,[],continuous=True,domain_rates={'B':.5,'A':.1})
        self.assertEqual([r['project'] for r in projects],['Org/Demo','Org/Scanner'])
        projects=feeder.new_projects(self.output,self.seeds,set(),3,False,[],continuous=True)
        self.assertEqual([r['project'] for r in projects],['Org/Demo'])
        self.api.assert_not_called()

    def test_continuous_preloads_one_page_without_losing_or_repeating_hits(self):
        self.output.mkdir()
        state = self.output/'search.json'
        pool = [dict(project='Org/Reader',domain='A'),dict(project='Org/Writer',domain='B')]
        state.write_text(json.dumps(dict(cursor=2,retry_at=0,pending=pool)))
        self.api.return_value = json.dumps(dict(items=[dict(full_name='org/reader'),dict(full_name='Org/Next')])).encode()
        stats = {}
        for _ in range(2):
            selected = feeder.new_projects(self.output,None,set(),2,True,[],continuous=True,diagnostics=stats)
            self.assertEqual([r['project'] for r in selected],['Org/Reader','Org/Writer'])
        self.api.assert_called_once()
        self.assertEqual((stats['search_pending'],stats['search_cursor']),(3,3))
        self.assertEqual(json.loads(state.read_text())['pending'][2]['project'],'Org/Next')

    def test_long_tree_wait_uses_pinned_archive_without_attempting_api(self):
        with patch.object(feeder.http_client,'github_wait',return_value=600):
            self.archive.return_value = json.loads(tree(('src/a.py',155000)))
            result = self.cycle(tree_source='auto')
        self.api.assert_not_called()
        self.archive.assert_called_once()
        self.assertIn(REF,self.archive.call_args.args[0])
        self.assertEqual(result['registered'],1,result)
        self.assertEqual(result['transports'],{'archive':1})
        self.assertTrue(self.queue.rows[0]['url'].startswith('https://codeload.github.com/'))
        read_queue(self.queue,result,[],3)
        self.assertEqual(next_wait(result,45),5)
        self.assertEqual(next_wait(dict(result,queued_after=100),45),45)
        self.assertEqual(next_wait(result,2),2)
        idle = self.cycle()
        self.assertEqual(idle['idle_reason'],'no_new_projects')
        self.assertEqual(next_wait(idle,45),45)

    def test_prohibited_project_and_path_skipped_in_search_and_existing_inventory(self):
        items=[dict(full_name='Org/SqlMap'),dict(full_name='Org/Foo',topics=['malware']),
               dict(full_name='Org/tutorials'),dict(full_name='Org/Normal',language='C')]
        self.api.return_value=json.dumps(dict(items=items)).encode()
        self.assertEqual([r['project'] for r in feeder.search_page(feeder.search_plan.next_request({}, 0)).projects],['Org/Normal'])
        self.seeds.write_text(f'project,domain,commit\nOrg/sqlmap,Data,{REF}\nOrg/Good,Data,{REF}\n')
        self.api.return_value=tree(('src/clean.py',179000),('src/malware/sample.py',148000))
        folder=self.root/'old'
        discovery.discover(self.seeds,folder,limits=dict(main=0,small=0,large=0))
        errors=[]
        pool=list(feeder.inventory(folder,set(),errors))
        self.assertEqual([(r['project'],r['native_key']) for r,_ in pool],[('Org/Good','src/clean.py')])
        self.assertEqual(len(errors),3)
        self.assertEqual({r['reason'] for r in errors},{'prohibited_source_or_path'})

    def test_rate_limit_uses_seed_and_does_not_repeat_search(self):
        error=HTTPError('https://api.github.com',403,'rate limited',{},None)
        self.addCleanup(error.close)
        error.retry_after=800
        self.api.side_effect=[error,tree(('a.py',190000))]
        before=feeder.time.time()
        first=self.cycle(search=True)
        self.assertGreaterEqual(first['errors'][0]['retry_at'],before+800)
        self.assertEqual(first['registered'],1)
        idle = self.cycle(search=True)
        self.assertEqual(idle['idle_reason'],'search_wait')
        self.assertEqual(next_wait(idle,45),45)
        self.assertEqual(self.api.call_count,2)

    def test_bad_source_and_bad_row_do_not_stop_remainder(self):
        self.seeds.write_text(f'project,domain,commit\nOrg/A,Data,{REF}\nOrg/B,Data,{REF}\n')
        self.api.side_effect=[OSError('bad tree'),tree(('a.py',150000),('b.py',140000))]
        self.queue.broken.add('a.py')
        event=self.cycle()
        self.assertEqual(event['errors'][0]['source'],'Org/A')
        self.assertEqual(event['registered'],1)
        self.assertEqual(event['register_errors'][0]['native_key'],'a.py')
        self.assertEqual(self.queue.rows[0]['native_key'],'b.py')

    def test_recover_interrupted_registration_without_new_batch(self):
        self.api.return_value=tree(('a.py',170000))
        with patch.object(feeder,'register_manifest',side_effect=OSError('lost socket')):
            with self.assertRaises(OSError):
                self.cycle()
        event=self.cycle()
        self.assertEqual((event['status'],event['registered'],event['batch']),('resumed',1,'000001'))
        self.api.assert_called_once()

    def test_inventory_ignores_final_review_and_credits_only_long_unique_texts(self):
        self.queue.rows=[dict(channel='GitHub',project='o/a',native_key=str(i),attempts=1,status=status,
                              item_id=i,text_id=i,domain='D',token_count=length,primary_language='C')
                         for i,(status,length) in enumerate([('selected',33000),('pending_review',32768),
                                                              ('rejected',32767),('failed',None)],1)]
        from collections import Counter
        counts=Counter()
        self.assertEqual(feeder.ledger(self.queue,language_counts=counts)[1],{'o/a':.5})
        self.assertEqual(counts,{'C':2})

    def test_wait_measures_depletion_since_last_read_and_uses_post_scan_count(self):
        history=[]
        event=dict(queued=200,registered=400,low_water=5000,status='registered',completed_projects=4)
        with patch('scripts.supply_feeder.time.monotonic',side_effect=[100,160,220]):
            self.queue.pending=130
            read_queue(self.queue,event,history,3)
            event['registered']=10
            self.queue.pending=80
            read_queue(self.queue,event,history,3)
            self.assertEqual(event['refill_water'],180)
            self.assertEqual(next_wait(event,15),5)
            self.queue.pending=500
            read_queue(self.queue,event,history,3)
            self.assertEqual(next_wait(event,15),15)

    def test_frequent_wakeups_keep_one_minute_of_claims(self):
        history = []
        event = dict(registered=0, low_water=5000)
        with patch('scripts.supply_feeder.time.monotonic', side_effect=range(0, 121, 5)):
            for i in range(25):
                self.queue.pending = 250 - 10*i
                read_queue(self.queue, event, history, 3)
        self.assertEqual((event['estimated_claims_per_minute'], event['refill_water']), (120, 360))
        self.assertEqual(len(history), 13)

    def test_one_free_slot_still_rotates_discovery_sources(self):
        scans = feeder.RollingScans(2, Event())
        self.addCleanup(scans.close)
        pending = [dict(project=f'Org/Search{i}') for i in range(28)]
        (self.root/'search.json').write_text(json.dumps(dict(cursor=1, pending=pending, retry_at=0)))
        origins = []
        for _ in range(4):
            picked = feeder.new_projects(self.root, self.seeds, set(), 1, True, [], continuous=True,
                                         catalog=[dict(project='Org/Lib')], scans=scans)
            origins.append(picked[0]['origin'])
        self.assertEqual(origins, ['seed', 'search', 'catalog', 'search'])

    def test_spdx_priorities_keep_unknowns_and_do_not_promote_duplicate_copyleft(self):
        self.api.return_value=json.dumps(dict(items=[
            dict(full_name='Org/Demo',license={'spdx_id':'GPL-3.0-only'}),
            dict(full_name='Org/Unknown',license=None),
            dict(full_name='Org/First',language='Go',license={'spdx_id':'MIT'}),
            dict(full_name='Org/Go',language='Go',license={'spdx_id':'Zlib'}),
            dict(full_name='Org/Scala',language='Scala',license={'spdx_id':'BSL-1.0'})])).encode()
        picked=feeder.new_projects(self.root,self.seeds,set(),6,True,[],continuous=True,
                                    catalog=[dict(project='Org/Library',domain='System Libraries')],
                                    language_counts={'Go':80})
        self.assertEqual([r['project'] for r in picked[:2]],['Org/Scala','Org/First'])
        self.assertEqual(picked[2]['project'],'Org/Go')
        self.assertEqual(picked[-1]['project'],'Org/Demo')
        self.assertEqual(len(picked),6)
        self.assertEqual(picked[-1]['spdx'],'GPL-3.0-only')
        self.assertEqual(len([r for r in picked if r['origin']=='catalog']),1)

    def test_scans_can_overlap_but_publish_one_ordered_registration(self):
        self.seeds.write_text(f'project,domain,commit\nOrg/A,Data,{REF}\nOrg/B,Data,{REF}\n')
        barrier=Barrier(2)
        def read_tree(url):
            barrier.wait(timeout=3)
            return tree(('a.py',180000),('b.py',140000),('c.py',148000))
        self.api.side_effect=read_tree
        result=self.cycle(scan_workers=2)
        self.assertEqual(result['scanned'],['Org/A','Org/B'])
        self.assertEqual(result['transports'],{'archive':6})
        self.assertEqual((result['batch'],result['registered']),('000001',6))
        self.assertEqual(len({r['url'].split('#')[0] for r in self.queue.rows}),2)

    def test_rolling_publishes_old_and_ready_stock_while_first_directory_waits(self):
        self.api.return_value = tree(('weight.dat', 190*1024**2), *[(f'{i}.py', 132000) for i in range(3)])
        self.cycle(max_raw_per_project=1)
        self.queue.rows[0]['status'] = 'working'
        self.seeds.write_text('project,domain,commit\n' + ''.join(
            f'Org/{name},D,{REF}\n' for name in ('Slow', 'Fast', 'Next')))
        stop, release, slow_started = Event(), Event(), Event()
        scans = feeder.RollingScans(2, stop)
        self.addCleanup(scans.close)
        self.addCleanup(release.set)

        def read(url):
            if '/Slow/' in url:
                slow_started.set()
                self.assertTrue(release.wait(6))
            return tree(('a.py', 150000))
        self.api.side_effect = read
        def run():
            return self.cycle(continuous=True, stop=stop, scans=scans, project_limit=2, scan_workers=2,
                              max_per_project=2, max_raw_per_project=2)
        first = run()
        self.assertTrue(slow_started.wait(3))
        self.assertEqual(first['project_counts'], {'org/demo': 1})
        self.queue.rows[1]['status'] = 'queued'
        scans.jobs['org/fast'].result(3)
        second = run()
        self.assertEqual(second['project_counts'], {'org/fast': 1})
        self.assertEqual(second['submitted'], ['Org/Next'])
        self.assertFalse(scans.jobs['org/slow'].done())
        scans.jobs['org/next'].result(3)
        self.queue.rows[0]['status'] = 'pending_review'
        self.assertEqual(run()['project_counts'], {'org/demo': 1, 'org/next': 1})
        release.set()
        scans.jobs['org/slow'].result(3)
        self.assertEqual(run()['project_counts'], {'org/slow': 1})
        self.assertEqual(len({feeder.identity(r) for r in self.queue.rows}), 6)
        self.assertEqual(run()['registered'], 0)
        self.assertEqual(self.api.call_count, 4)

    def test_pending_search_hit_remains_durable_until_scan_has_published(self):
        self.output.mkdir()
        pending = self.output / 'search.json'
        project = dict(project='Org/Slow', domain='D')
        pending.write_text(json.dumps(dict(cursor=4, retry_at=feeder.time.time()+600, pending=[project])))
        stop, release, started = Event(), Event(), Event()
        scans = feeder.RollingScans(1, stop)
        self.addCleanup(scans.close)
        self.addCleanup(release.set)
        def blocked(*args, **kwargs):
            started.set()
            self.assertTrue(release.wait(6))
        with patch.object(feeder, 'scan', side_effect=blocked):
            self.cycle(continuous=True, scans=scans, search=True, seeds=None, stop=stop)
            self.assertTrue(started.wait(3))
            event = self.cycle(continuous=True, scans=scans, search=True, seeds=None, stop=stop)
            self.assertEqual(event['submitted'], [])
            self.assertEqual(json.loads(pending.read_text())['pending'], [project])
            stop.set()
            release.set()
            scans.jobs['org/slow'].result(3)
        self.api.return_value = tree(('kept.py', 155000))
        self.assertEqual(self.cycle(search=True, seeds=None)['registered'], 1)
        self.assertEqual(self.queue.rows[0]['project'], 'Org/Slow')

    def test_slow_search_does_not_serialize_directory_or_advance_cursor_early(self):
        stop, release = Event(), Event()
        scans = feeder.RollingScans(2, stop)
        self.addCleanup(scans.close)
        self.addCleanup(release.set)
        self.api.return_value = tree(('a.py', 154000))
        def search_page(request):
            self.assertTrue(release.wait(6))
            return feeder.search_plan.Page([dict(project='Org/Cached', domain='C')], False)
        def run():
            return self.cycle(search=True, continuous=True, scans=scans, stop=stop, scan_workers=2)
        with patch.object(feeder, 'search_page', side_effect=search_page) as search:
            run()
            scans.jobs['org/demo'].result(3)
            self.assertEqual(run()['registered'], 1)
            state = self.output / 'search.json'
            self.assertEqual(json.loads(state.read_text())['cursor'], 0)
            release.set()
            scans.search.result(3)
            self.assertEqual(run()['submitted'], ['Org/Cached'])
            self.assertEqual(json.loads(state.read_text())['cursor'], 1)
            scans.jobs['org/cached'].result(3)
            self.assertEqual(run()['registered'], 1)
            search.assert_called_once_with(feeder.search_plan.next_request({}, 0))

    def test_interrupted_directory_remains_retryable_on_the_same_pin(self):
        stop = Event()
        def interrupted(*args, **kwargs):
            stop.set()
            raise InterruptedError('stopped')
        self.api.side_effect = interrupted
        result = self.cycle(stop=stop, tree_source='auto')
        self.assertEqual(result['status'], 'stopped')
        self.archive.assert_not_called()
        self.api.side_effect = None
        self.api.return_value = tree(('main.py', 174000))
        self.assertEqual(self.cycle()['registered'], 1)
        self.assertEqual(self.api.call_count, 2)
        self.assertTrue(all(REF in c.args[0] for c in self.api.call_args_list))

    def test_stopped_directory_threads_do_not_retry_or_sleep_during_cooldown(self):
        stop = Event()
        scans = feeder.RollingScans(1, stop)
        self.addCleanup(scans.close)
        stop.set()
        with patch.object(feeder.http_client, '_pool') as pool, patch.object(
                feeder.http_client, '_host_delay', return_value=0):
            future = scans.pool.submit(get_stream, 'https://example.invalid/tree', bytes)
            with self.assertRaises(InterruptedError):
                future.result(3)
            pool.return_value.request.assert_not_called()

    def test_directory_download_checks_stop_between_chunks_and_releases_connection(self):
        stop = Event()
        scans = feeder.RollingScans(1, stop)
        self.addCleanup(scans.close)
        raw = Mock(status=200, headers={})
        def consume(response):
            response.read(16)
            stop.set()
            response.read(16)
        raw.read.return_value = b'a'*16
        with patch.object(feeder.http_client, '_pool') as pool, patch.object(
                feeder.http_client, '_host_delay', return_value=0):
            pool.return_value.request.return_value = raw
            future = scans.pool.submit(get_stream, 'https://example.invalid/tree', consume)
            with self.assertRaises(InterruptedError):
                future.result(3)
        raw.read.assert_called_once_with(16)
        raw.release_conn.assert_called_once()

    def test_failed_inventory_cools_down_and_retries_same_pin_at_most_twice(self):
        self.api.side_effect=OSError('network')
        for epoch,expected in [(0,1),(10,1),(1801,2),(5402,3),(12000,3)]:
            with patch.object(feeder.time,'time',return_value=epoch):
                self.assertEqual(self.cycle()['registered'],0)
            self.assertEqual(self.api.call_count,expected)
        self.assertTrue(all(REF in args.args[0] for args in self.api.call_args_list))

    def test_over_limit_export_waits_for_tree_quota_without_redownloading(self):
        self.archive.side_effect=ValueError('Compressed archive exceeds the transport bound')
        with patch.object(feeder.http_client,'github_wait',return_value=700), patch.object(feeder.time,'time',return_value=1):
            self.assertEqual(self.cycle(tree_source='auto')['registered'],0)
        with patch.object(feeder.http_client,'github_wait',return_value=500), patch.object(feeder.time,'time',return_value=2001):
            waiting=self.cycle(tree_source='auto')
            self.assertEqual((waiting['deferred_to_api'],waiting['scanned']),(1,[]))
        with patch.object(feeder.http_client,'github_wait',return_value=0):
            self.api.side_effect=[OSError('temporarily unavailable'),tree(('ok.py',154000))]
            with patch.object(feeder.time,'time',return_value=2201):
                self.assertEqual(self.cycle(tree_source='auto')['registered'],0)
            with patch.object(feeder.time,'time',return_value=6001):
                self.assertEqual(self.cycle(tree_source='auto')['registered'],1)
        self.archive.assert_called_once()
        self.assertEqual(self.api.call_count,2)

    def test_source_rates_count_each_long_body_once(self):
        self.queue.rows=[dict(channel='GitHub',project=f'o/{p}',native_key=str(n),attempts=2,status='pending_review',
                             item_id=n,text_id=i,token_count=37000,dedup_state='checked',content_status='pending_review')
                         for n,(p,i) in enumerate([('a',1),('a',2),('b',2),('b',3),('b',4)],1)]
        keys,rates=feeder.ledger(self.queue)
        self.assertEqual(len(keys),5)
        self.assertEqual(rates,{'o/a':1.0,'o/b':2/3})
        ranked=sorted([(dict(channel='GitHub',project=p,native_key='src.py',expected_bytes=size),dict(band='main'))
                       for p,size in [('o/b',250000),('o/a',175000)]],key=lambda pair:feeder.rank_key(pair,rates))
        self.assertEqual(ranked[0][0]['project'],'o/a')

    def test_undecided_quality_does_not_lower_domain_unique_yield(self):
        self.queue.rows=[dict(channel='GitHub',project='o/a',native_key='src.py',domain='A',attempts=1,
                              status='pending_review',item_id=1,text_id=1,dedup_state='checked',
                              content_status='pending_review',token_count=33000,machine_deferred=True)]
        domains={}
        self.assertEqual(feeder.ledger(self.queue,domains)[1],{'o/a':1})
        self.assertEqual(domains,{'A':1})


if __name__=='__main__':
    unittest.main()
