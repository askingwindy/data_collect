"""Next-source controls and historical fixed locators use offline inventories only."""
import io
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from datacollect.discovery import discover, history_keys, select_band
from scripts.discovery_replay import replay

REF='a'*40


class PriorityTests(unittest.TestCase):
    def test_keep_baseline_and_explicit_controls_without_padding(self):
        rows=[dict(native_key=f'{i}.py',flags=flags,expected_bytes=size) for i,flags,size in
              [(1,[],200000),(2,[],180000),(3,[],150000),(4,['test'],190000),(5,['vendor'],200000)]]
        self.assertEqual([r['native_key'] for r in select_band(rows,'main',3)],['1.py','2.py','3.py'])
        self.assertEqual([r['native_key'] for r in select_band(rows,'main',3,'clean_controls',1)],['1.py','2.py','5.py'])
        self.assertEqual(len(select_band(rows[3:],'main',8,'clean_controls',1)),1)
        self.assertEqual(select_band(rows,'main',0,'clean_controls'),[])

    @patch('datacollect.discovery.http_client.get_bytes')
    def test_replay_history_and_commit_scope_no_io_side_effects(self,fetch):
        with TemporaryDirectory() as folder:
            root=Path(folder)
            projects=root/'projects.csv'
            projects.write_text(f'project,domain,commit\norg/repo,Data,{REF}\n')
            blobs=[('LICENSE',10),('src/a.py',300000),('src/b.py',290000),('src/c.py',280000),('test/a.py',310000)]
            fetch.return_value=json.dumps(dict(tree=[dict(type='blob',mode='100644',path=p,size=n) for p,n in blobs],truncated=False)).encode()
            discover(projects,root/'first',limits=dict(main=1,small=0,large=0))
            keys=history_keys([root/'first'])
            self.assertIn(('org/repo',REF,'src/a.py'),keys)
            result=discover(projects,root/'next',limits=dict(main=3,small=0,large=0),
                            strategy='clean_controls',history_objects=[root/'first'])
            self.assertEqual(result['historical_selected'],1)
            selected=[json.loads(x) for x in (root/'next/objects.jsonl').read_text().splitlines()]
            self.assertEqual(next(r for r in selected if r['native_key']=='src/a.py')['reason'],'historical_selected')
            self.assertEqual(sum(r.get('selection_role')=='hinted_control' for r in selected),1)
            before=fetch.call_count
            summary=replay(root/'first',root/'replay',limits=dict(main=2,small=0,large=0))
            self.assertEqual(fetch.call_count,before)
            self.assertEqual(summary['counts']['untested_main'],3)
            self.assertEqual(summary['priority_clean'],1)
            self.assertEqual(summary['priority_hinted'],1)
            self.assertIn('inventory_line',(root/'replay/candidates.csv').read_text())
            self.assertIn(REF,(root/'replay/candidates.csv').read_text())
            with self.assertRaises(FileExistsError):
                replay(root/'first',root/'replay')
            report=json.loads((root/'next/discovery.json').read_text())
            report['projects'][0]['commit']='b'*40
            (root/'next/discovery.json').write_text(json.dumps(report))
            # Newly emitted objects carry their own fixed commit even if another report changed.
            self.assertIn(('org/repo',REF,'src/b.py'),history_keys([root/'next']))


if __name__=='__main__':
    unittest.main()
