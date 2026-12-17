"""Offline field differences and first-fact preservation."""
import csv
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from scripts.incremental_supply import inventory, object_row, reconcile, run, table, FIELDS


class IncrementalSupplyTests(unittest.TestCase):
    def row(self, **changes):
        row=dict(project='fixture',path='src/A.java',status='counted',raw_bytes='64000',tokens='32768',
                 raw_path='raw/A',clean_path='clean/A',url='https://github.com/apache/fixture',failure='')
        row.update(changes);return row

    def test_business_key_and_first_fact_conflict(self):
        row=object_row(self.row(),True)
        self.assertEqual((row['channel'],row['project'],row['native_key']),('GitHub','apache/fixture','src/A.java'))
        rows,added,conflicts=reconcile([row,row],[])
        self.assertEqual((len(rows),len(added),len(conflicts)),(1,1,0))
        again,added,conflicts=reconcile([row],rows)
        self.assertEqual((again,added,conflicts),(rows,[],[]))
        changed=dict(row,tokens='32769')
        again,added,conflicts=reconcile([changed],rows)
        self.assertEqual(again,rows);self.assertEqual(added,[]);self.assertEqual(conflicts[0]['observed'],changed)
        case=object_row(self.row(path='src/a.java'),True)
        self.assertEqual(len(reconcile([row,case],[])[0]),2)

    def test_actual_shapes_and_zero_not_complete_claim(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);work=root/'field';(work/'asf').mkdir(parents=True);(work/'native').mkdir()
            table(work/'asf/items.csv',[self.row(tokens='5'),self.row(path='src/B.java',status='not_measured_budget',tokens='')],list(self.row()))
            report=dict(repository_name='fixture',inventory_complete='False',archive_integrity='')
            table(work/'asf/projects.csv',[report],list(report))
            table(work/'native/items.csv',[],list(self.row()))
            (work/'native/summary.json').write_text(json.dumps(dict(projects=[dict(project='fixture-native',source_inventory_complete=True,counted=0,failed_files=0)])))
            with patch('urllib.request.urlopen',side_effect=AssertionError('Network forbidden')):
                first=run(work,root/'out');second=run(work,root/'out')
            self.assertEqual(first['new_inventory_records'],2)
            self.assertEqual(second['new_inventory_records'],0)
            self.assertEqual(second['new_qualified_supply'],0)
            self.assertEqual(first['project_flags'],dict(directory_incomplete=1,tail_unverified=1,complete_tail_unverified=0,no_measured=1,measured_zero_long=1))
            with (root/'out/pending.csv').open() as stream:
                self.assertEqual(len(list(csv.DictReader(stream))),1)
            table(work/'asf/items.csv',[self.row(tokens='32768'),self.row(path='src/B.java',status='not_measured_budget',tokens='')],list(self.row()))
            changed=run(work,root/'out')
            self.assertEqual(changed['conflicts'],1)
            with (root/'out/projects.csv').open() as stream:
                self.assertEqual(next(csv.DictReader(stream))['long_candidates'],'0')
            before={p.name:p.read_bytes() for p in (root/'out').iterdir()}
            (work/'native/summary.json').unlink()
            with self.assertRaises(ValueError):run(work,root/'out')
            self.assertEqual(before,{p.name:p.read_bytes() for p in (root/'out').iterdir()})

    def test_resumed_measurement_closes_gap_but_preserves_first_observation(self):
        from scripts.incremental_supply import resolve_gap_observations, gap_actions
        first = object_row(self.row(status='failed', raw_bytes='4', tokens=''), True)
        current = dict(first, status='counted', tokens='2', failure='')
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            self.assertEqual(resolve_gap_observations([first], [current], [], root), ({}, 0))
            for item in ('raw/A', 'clean/A'):
                p = root/item
                p.parent.mkdir(exist_ok=True)
                p.write_bytes(b'abc\n')
            self.assertEqual(resolve_gap_observations([first], [dict(current, url='https://example.invalid')], [], root),
                             ({}, 0))
            resolved, added = resolve_gap_observations([first], [current], [], root)
            self.assertEqual(added, 1)
            self.assertEqual(resolve_gap_observations([first], [current], [current], root), (resolved, 0))
            self.assertEqual(first['status'], 'failed')
            actions = gap_actions([dict(channel='GitHub', project='apache/fixture',
                                        directory_incomplete=True, tail_unverified=True)], [])
            self.assertEqual({r['action'] for r in actions}, {'complete_directory', 'verify_archive_tail'})

    def test_queue_manifest_matches_exact_item_source_and_bytes_without_enqueue(self):
        from datacollect.pipeline import FIELDS as manifest_fields, manifest
        from scripts.incremental_supply import queue_manifest
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            fp = '0123456789abcdef0123456789abcdef01234567'
            sources = []
            gaps = []
            for native in ('same.py', 'moved.py', 'size.py', 'other.py'):
                url = f'https://raw.githubusercontent.com/apache/fixture/{fp}/{native}'
                sources.append(dict(channel='GitHub', project='apache/fixture', kind='code',
                    native_key=native, url=url, rights_url=f'https://github.com/apache/fixture/blob/{fp}/LICENSE',
                    domain='Test', primary_language='Python', type='code', expected_bytes=4))
                gaps.append(object_row(self.row(path=native, status='not_measured_budget',
                    url=url, raw_bytes='4', tokens=''), True))
            gaps[1]['url'] = gaps[1]['url'].replace(fp, 'older-ref')
            gaps[2]['raw_bytes'] = '5'
            table(root/'pending.csv', gaps[:3], FIELDS)
            table(root/'manifest.csv', sources, manifest_fields)
            args = (root/'pending.csv', root/'manifest.csv', root/'queue.csv')
            self.assertEqual(queue_manifest(*args)['unmatched'], 2)
            self.assertEqual([row['native_key'] for row in manifest(args[2])], ['same.py'])
            self.assertEqual(queue_manifest(*args)['ready_manifest_rows'], 1)
