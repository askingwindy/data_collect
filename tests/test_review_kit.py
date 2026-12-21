"""Review forms bind retained evidence and never create business decisions."""
import csv
from hashlib import sha256
import json
import io
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from datacollect.objects import Objects, text_key, pair_key
from datacollect.review_kit import build_review_kit, body_page, inspect_header
from tests.release_fixtures import local_row
from tests.assembly_fixtures import material


class ReadOnlyStore:
    mode = 'dev'

    def __init__(self, root):
        self.objects = Objects(root)
        raw = b'# contact: jane@example.org\r\ndef run():\r\n    return "<script>not executable</script>"\r\n'
        rights = b'Permission is hereby granted, free of charge\n'
        Path(root).mkdir(parents=True, exist_ok=True)
        data = material(project='org/repo', text=raw.decode())
        data['files'][0]['path'] = 'src/main.py'
        self.row = local_row(root, 7, data, rights, 40000)
        self.row.update(text_id=31, source_id=4, content_status='pending_model')
        for field in ('raw_location','text_location','rights_location'):
            self.row[field] = Path(self.row[field]).name
        proof = json.loads(self.row['boundary_note'])
        proof['rights_location'] = self.row['rights_location']
        self.row['boundary_note'] = json.dumps(proof)
        self.queries = []

    def items(self, ids):
        return [self.row] if 7 in ids else []

    def query(self, sql, args):
        assert sql.startswith('SELECT '), sql
        self.queries.append((sql, args))
        if 'data_pair_review_task' in sql:
            return [dict(task_id=12, text_id_a=31, text_id_b=40, status='queued', evidence_key='pairs/31-40/a.json')]
        return []

    def execute(self, *args):
        raise AssertionError('Business write forbidden')


class PairStore(ReadOnlyStore):
    def __init__(self, root):
        super().__init__(root)
        left=(self.objects.root/self.row['text_location']).read_bytes()
        self.row['text_location']=text_key(self.row['text_sha256'])
        right=b'def other():\n    return 9\n'
        self.texts={31:dict(self.row),40:dict(self.row,text_id=40,item_id=8,native_key='src/other.py',
                     text_sha256=sha256(right).digest(),text_location=text_key(sha256(right).digest()))}
        for number,data in ((31,left),(40,right)):
            target=self.objects.root/self.texts[number]['text_location']
            target.parent.mkdir(parents=True,exist_ok=True)
            target.write_bytes(data)
        self.tasks={}
        for task_id in (12,13,14,15,16):
            snippets=[dict(kind='difference',left=dict(start=1,end=1,text='# 仓库: org/repo'),
                                              right=dict(start=1,end=1,text='def other():'))]
            if task_id==14:
                snippets=[]
            if task_id==15:
                snippets[0]['left']['text']='def forged():'
            record=dict(ids=[31,40],sha256=[self.texts[31]['text_sha256'].hex(),self.texts[40]['text_sha256'].hex()],
                        differences=dict(snippets=snippets))
            if task_id==16:
                record['ids']=[31,41]
            data=json.dumps(record).encode()
            digest=sha256(data).digest()
            key=pair_key(31,40,digest)
            target=self.objects.root/key
            target.parent.mkdir(parents=True,exist_ok=True)
            target.write_bytes(data)
            self.tasks[task_id]=dict(task_id=task_id,text_id_a=31,text_id_b=40,
                sha_a=self.texts[31]['text_sha256'],sha_b=self.texts[40]['text_sha256'],
                status='done' if task_id==13 else 'queued',result_review_id=99 if task_id==13 else None,
                evidence_key=key,evidence_sha256=digest)

    def query(self, sql, args):
        if sql=='SELECT * FROM data_pair_review_task WHERE task_id=%s':
            return [self.tasks[args[0]]] if args[0] in self.tasks else []
        if sql.startswith('SELECT t.text_id,'):
            return [self.texts[args[0]]] if args[0] in self.texts else []
        return super().query(sql,args)


class ReviewKitTests(unittest.TestCase):
    def test_forms_blank_and_evidence_bound_no_mutation(self):
        with TemporaryDirectory() as folder:
            root = Path(folder)
            store = ReadOnlyStore(root / 'objects')
            before = dict(store.row)
            original_read = store.objects.read
            # Material generation must use only local reads, never network-capable Objects.read.
            store.objects.read = lambda key: self.fail('Do not call storage/network read')
            out = root / 'kit'
            result = build_review_kit(store, [7], out, conditional_ids=[7], blocking_tasks={'7': [12]},
                                      link_root=root / 'stable')
            self.assertEqual(store.row, before)
            self.assertEqual(result['database_writes'], 0)
            self.assertEqual(result['network_requests'], 0)
            self.assertEqual(result['decisions'], 0)
            self.assertTrue((out / 'decisions.csv').read_bytes().startswith(b'\xef\xbb\xbf'))
            forms = list(csv.DictReader(io.StringIO((out / 'decisions.csv').read_text(encoding='utf-8-sig'))))
            self.assertEqual([r['stage'] for r in forms], ['quality', 'license'])
            for row in forms:
                for field in ('decision','reviewer','basis','elapsed_seconds'):
                    self.assertEqual(row[field], '')
                self.assertEqual(row['text_sha256'], before['text_sha256'].hex())
                self.assertEqual(row['rights_sha256'], sha256(original_read(before['rights_location'])).hexdigest())
            doc = result['items'][0]
            self.assertEqual(doc['blocking_tasks'], [12])
            self.assertFalse(doc['missing'])
            self.assertEqual(doc['licenses'][0]['scope'], 'root')
            self.assertEqual(doc['licenses'][0]['hits'][0]['group'], 'MIT wording')
            self.assertIn('/stable/7.raw', doc['raw_source_link'])
            clean_html = (out / doc['clean_fulltext']).read_text()
            self.assertIn('&lt;script&gt;', clean_html)
            self.assertNotIn('<script>not executable', clean_html)
            self.assertIn('id="L2"', clean_html)
            self.assertIn('条件释放', (out / 'index.html').read_text())
            self.assertIn('id="item-7"', (out / 'index.html').read_text())
            self.assertIn('href="#item-7"', (out / 'index.html').read_text())
            self.assertIn('id="project"', (out / 'index.html').read_text())
            with self.assertRaises(FileExistsError):
                build_review_kit(store, [7], out)

    def test_missing_and_changed_objects_keep_other_rows(self):
        with TemporaryDirectory() as folder:
            root = Path(folder)
            store = ReadOnlyStore(root / 'objects')
            (store.objects.root / store.row['rights_location']).unlink()
            (store.objects.root / store.row['text_location']).write_text('changed')
            result = build_review_kit(store, [7, 8], root / 'kit')
            self.assertEqual(result['requested'], 2)
            self.assertEqual(result['found'], 1)
            self.assertEqual(result['missing_items'], 2)
            missing = '\n'.join(result['items'][0]['missing'])
            self.assertIn('rights_location', missing)
            self.assertIn('摘要不一致', missing)
            self.assertIn('重建', missing)
            self.assertIn('未找到', result['items'][1]['missing'][0])
            forms = list(csv.DictReader(io.StringIO((root / 'kit/decisions.csv').read_text(encoding='utf-8-sig'))))
            self.assertTrue(all(not r['decision'] for r in forms))
            self.assertTrue(all(not r['rights_sha256'] for r in forms))

    def test_history_binds_text_id_and_native_path_and_ancestor_evidence(self):
        with TemporaryDirectory() as folder:
            root = Path(folder)
            store = ReadOnlyStore(root / 'objects')
            extra = root / 'NOTICE'
            extra.write_text('Apache License, Version 2.0\n')
            evidence = {'7': {'source': {'project':'wrong','path':'wrong'}},
                        '31': {'source': {'project':'org/repo','path':'repo'}, 'token_count':40000}}
            result = build_review_kit(store, [7], root / 'kit', quality_evidence=evidence,
                     license_materials={'7':[dict(path='LICENSE',local_path=str(store.objects.root/store.row['rights_location'])),
                                             dict(path='src/NOTICE',local_path=str(extra)),
                                             dict(path='src2/NOTICE',local_path=str(extra))]})
            doc = result['items'][0]
            self.assertEqual(doc['historical_quality'], evidence['31'])
            self.assertEqual(len(doc['licenses']), 2)
            self.assertEqual(doc['licenses'][1]['scope'], 'ancestor')
            self.assertTrue(any('不是该原生路径' in m for m in doc['missing']))
            bad = dict(evidence['31'], source={'project':'org/repo','path':'wrong.py'})
            doc = build_review_kit(store, [7], root/'other', quality_evidence={'31':bad})['items'][0]
            self.assertNotIn('historical_quality', doc)
            self.assertTrue(any('历史质审' in m for m in doc['missing']))

    def test_current_pair_rows_precede_source_rows_and_bind_readable_snippets(self):
        with TemporaryDirectory() as folder:
            root=Path(folder)
            store=PairStore(root/'objects')
            store.objects.read=lambda key:self.fail('Use only local read adapter')
            result=build_review_kit(store,[7],root/'kit',pair_task_ids=[12,12])
            self.assertEqual(result['pair_requested'],1)
            self.assertEqual(result['pair_exported'],1)
            forms=list(csv.DictReader(io.StringIO((root/'kit/decisions.csv').read_text(encoding='utf-8-sig'))))
            self.assertEqual([r['stage'] for r in forms],['pair','quality','license'])
            form=forms[0]
            self.assertEqual(form['task_id'],'12')
            self.assertEqual(form['text_id'],'31')
            self.assertEqual(form['related_text_id'],'40')
            self.assertEqual(form['text_sha256'],store.tasks[12]['sha_a'].hex())
            self.assertEqual(form['related_text_sha256'],store.tasks[12]['sha_b'].hex())
            self.assertEqual(form['evidence_key'],store.tasks[12]['evidence_key'])
            self.assertTrue(all(form[k]=='' for k in ('decision','reviewer','basis','elapsed_seconds','rejected_text_id')))
            pair=result['pairs'][0]
            self.assertFalse(pair['missing'])
            self.assertEqual(pair['evidence']['differences']['snippets'][0]['left']['start'],1)
            self.assertTrue((root/'kit'/pair['sides']['left']['fulltext']).exists())
            page=(root/'kit/index.html').read_text()
            self.assertIn('id="pair-12"',page)
            self.assertIn('pair-12-left.html#L1',page)

    def test_bad_or_completed_pairs_keep_per_task_reason_and_do_not_export_binding(self):
        with TemporaryDirectory() as folder:
            root=Path(folder)
            store=PairStore(root/'objects')
            result=build_review_kit(store,[],root/'kit',pair_task_ids=[13,14,15,16,17,12])
            self.assertEqual(result['requested'],0)
            self.assertEqual(result['pair_requested'],6)
            self.assertEqual(result['pair_exported'],1)
            self.assertTrue(all(p['missing'] and not p['csv_row_exported'] for p in result['pairs'][:5]))
            messages=[p['missing'][0] for p in result['pairs'][:5]]
            self.assertIn('已结案',messages[0])
            self.assertIn('snippets',messages[1])
            self.assertIn('不匹配',messages[2])
            self.assertIn('identity mismatch',messages[3])
            self.assertIn('未找到',messages[4])
            forms=list(csv.DictReader(io.StringIO((root/'kit/decisions.csv').read_text(encoding='utf-8-sig'))))
            self.assertEqual(len(forms),1)
            self.assertEqual(forms[0]['task_id'],'12')

    def test_prod_reads_only_bound_oss_objects_and_keeps_forms_local(self):
        with TemporaryDirectory() as folder:
            root = Path(folder)
            store = PairStore(root / 'objects')
            class Bucket:
                def get_object(self, key):
                    return io.BytesIO((root/'objects'/key).read_bytes())
            store.mode = 'prod'
            store.objects = Objects(root/'empty-local', Bucket())
            result = build_review_kit(store, [7], root/'kit', pair_task_ids=[12])
            self.assertEqual(result['source_storage'], 'OSS')
            self.assertEqual(result['database_writes'], 0)
            self.assertIsNone(result['network_requests'])
            self.assertEqual(result['missing_items'], 0)
            self.assertEqual(result['pair_exported'], 1)
            page = (root/'kit/index.html').read_text()
            self.assertNotIn('href="None"', page)
            self.assertNotIn('empty-local', page)
            self.assertTrue((root/'kit/decisions.csv').exists())

    def test_store_mismatch_and_invalid_scope(self):
        with TemporaryDirectory() as folder:
            root = Path(folder)
            store = ReadOnlyStore(root / 'objects')
            for ids, conditional in [([0], []), ([7], [8]), ([], [])]:
                with self.assertRaises(ValueError):
                    build_review_kit(store, ids, root / 'kit', conditional_ids=conditional)
            store.mode = 'prod'
            with self.assertRaises(ValueError):
                build_review_kit(store, [7], root / 'kit')

    def test_invalid_single_file_is_not_offered_for_source_decisions(self):
        with TemporaryDirectory() as folder:
            root = Path(folder)
            store = ReadOnlyStore(root / 'objects')
            store.row['kind'] = 'code'
            result = build_review_kit(store, [7], root / 'kit')
            self.assertEqual(result['missing_items'], 1)
            with (root/'kit/decisions.csv').open(encoding='utf-8-sig') as stream:
                self.assertFalse(list(csv.DictReader(stream)))

    def test_generation_and_bundle_headers_are_manual_hints_only(self):
        examples = [('// This file is @generated by prost-build.', 'generation_header', 1),
                    ('/* license */\n\n// GENERATED by tooling/generate-css-data.js - do not edit.', 'generation_header', 3),
                    ('/* DO NOT EDIT: automatically built by dist/stat.py. */', 'generation_header', 1),
                    ('/* DO NOT EDIT: automatically built by dist/api_config.py. */', 'generation_header', 1),
                    ('/* Generated by re2c 1.0.3 on Thu */', 'generation_header', 1),
                    ('parcelRequire=function(e,r,n,t){return 0}', 'bundle_header', 1)]
        for text, rule, line in examples:
            hints = inspect_header(text)
            self.assertTrue(any(f['rule'] == rule and f['line'] == line for f in hints['findings']))
            self.assertNotIn('decision', hints)
        self.assertFalse(inspect_header('def ordinary():\n    return 3')['findings'])
        self.assertFalse(inspect_header('plain\n' * 121 + '// Generated by tool')['findings'])

    def test_physical_lines_preserve_form_feed(self):
        page = body_page('RFC', 'one\ftwo\nthree\n')
        self.assertIn('id="L2"', page)
        self.assertNotIn('id="L3"', page)


if __name__ == '__main__':
    unittest.main()
