"""Offline preview isolation with a fake store and temporary synthetic files only."""
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from datacollect.preview import export, verify


class Counter:
    def __init__(self): self.seen=[]
    def count(self,text):
        self.seen.append(text)
        if text=='count failure': raise ValueError('Must never appear: private@example.org')
        return 32769 if text=='wrong count' else 32768


class Store:
    def __init__(self, rows):
        self.rows = rows
        self.objects = self

    def read(self, path):
        return Path(path).read_bytes()
    def items(self, ids=None):
        return [dict(r) for r in self.rows if ids is None or r['item_id'] in ids]


class PreviewExclusionsTests(unittest.TestCase):
    def row(self,root,item,body='valid native source'):
        path=root/f'{item}.txt'
        path.write_bytes(body if isinstance(body,bytes) else body.encode())
        return dict(item_id=item,text_location=str(path),status='pending_review',
                    channel='GitHub',project=f'fixture/project{item}',domain='Test',primary_language='Python',
                    type='code',token_count=32768,url='https://example.org/source')

    def test_invalid_objects_are_recorded_without_plaintext_and_independent_candidate_continues(self):
        with tempfile.TemporaryDirectory() as folder,patch('datacollect.preview.WORK',Path(folder)):
            root=Path(folder)
            items=[self.row(root,1),self.row(root,2),self.row(root,3,b'\xff'),
                   self.row(root,4,'phone: 13800138000'),self.row(root,5,'wrong count'),self.row(root,6,'count failure')]
            Path(items[1]['text_location']).unlink()
            before=[dict(r) for r in items]
            output=root/'preview';counter=Counter()
            result=export(Store(items),list(range(1,7)),counter,output)
            self.assertEqual(result['rows'],1)
            self.assertEqual(verify(output,counter),result)
            exclusions=json.loads((output/'exclusions.json').read_text())
            self.assertEqual({r['item_id'] for r in exclusions},{2,3,4,5,6})
            self.assertEqual({r['reason'] for r in exclusions},{'final_body_missing_or_unreadable','final_body_invalid_utf8',
                'decoded_sample_invalid_or_residual_privacy','final_body_token_count_mismatch','final_body_count_failed'})
            report=(output/'质检抽检报告.md').read_text()
            self.assertNotIn('13800138000',report)
            self.assertNotIn('private@example.org',report)
            self.assertEqual(items,before)
            self.assertEqual(export(Store(items),list(range(1,7)),counter,output),result)

    def test_invalid_requested_metadata_does_not_displace_valid_same_body_source(self):
        with tempfile.TemporaryDirectory() as folder,patch('datacollect.preview.WORK',Path(folder)):
            root=Path(folder);first,second=self.row(root,1),self.row(root,2)
            first['url']='mailto:private@example.org'
            output=root/'preview'
            stats=export(Store([first,second]),[1,2],Counter(),output)
            obj=json.loads((output/'data/part-000001.jsonl').read_text())
            self.assertEqual(stats['rows'],1)
            self.assertEqual(obj['id'],'dc-000000000002')
            self.assertEqual(json.loads((output/'exclusions.json').read_text())[0]['same_body_as_item_id'],2)

    def test_outside_scope_only_reads_bodies_and_reports_unreadable_history(self):
        with tempfile.TemporaryDirectory() as folder,patch('datacollect.preview.WORK',Path(folder)):
            root=Path(folder);history=self.row(root,1,'history body');history['token_count']=None
            history['url']='mailto:private@example.org'
            missing=self.row(root,2,'unavailable');Path(missing['text_location']).unlink()
            same=self.row(root,3,'history body');independent=self.row(root,4,'independent body')
            counter=Counter();output=root/'preview'
            result=export(Store([history,missing,same,independent]),[3,4],counter,output)
            self.assertEqual(result['rows'],1)
            # Only the requested same-body candidate is counted; history itself is not.
            self.assertEqual(counter.seen.count('history body'),1)
            exclusions=json.loads((output/'exclusions.json').read_text())
            self.assertEqual(exclusions,[dict(item_id=2,scope='historical',reason='final_body_missing_or_unreadable'),
                dict(item_id=3,scope='requested',reason='known_same_final_body_not_added',same_body_as_item_id=1)])

    def test_empty_preview_fails_but_preserves_exclusion_evidence(self):
        with tempfile.TemporaryDirectory() as folder,patch('datacollect.preview.WORK',Path(folder)):
            root=Path(folder);row=self.row(root,1,'phone: 13800138000');output=root/'preview'
            with self.assertRaisesRegex(ValueError,'No pending'):export(Store([row]),[1],Counter(),output)
            self.assertEqual(json.loads((output/'exclusions.json').read_text())[0]['item_id'],1)
            self.assertFalse((output/'data/part-000001.jsonl').exists())
            with self.assertRaises(ValueError):verify(output,Counter())

    def test_existing_output_unchanged_and_readback_remains_strict(self):
        with tempfile.TemporaryDirectory() as folder,patch('datacollect.preview.WORK',Path(folder)):
            root=Path(folder);row=self.row(root,1);output=root/'preview'
            export(Store([row]),[1],Counter(),output)
            data=output/'data/part-000001.jsonl';before=data.read_bytes()
            Path(row['text_location']).write_text('changed native source')
            with self.assertRaises(ValueError):export(Store([row]),[1],Counter(),output)
            self.assertEqual(data.read_bytes(),before)
            obj=json.loads(before);obj['text']='phone: 13800138000';data.write_text(json.dumps(obj)+'\n')
            with self.assertRaises(ValueError):verify(output,Counter())


if __name__=='__main__':unittest.main()
