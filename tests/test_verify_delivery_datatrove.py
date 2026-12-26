"""The parser, accounting and thresholds run without optional third-party packages."""
import io
import json
from contextlib import redirect_stdout
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from scripts.verify_delivery_datatrove import aggregate, main, records, _check


class IndependentAuditTests(unittest.TestCase):
    def test_full_pairs_find_containment_missed_by_nominations_without_rejecting_sibling_prs(self):
        from hashlib import sha256
        from scripts.verify_delivery_datatrove import _all_pairs
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / 'part-1.jsonl'
            sources = ['GitHub PR: a/b#1', 'GitHub PR: a/b#2', 'GitHub: a/b (aaaaaaaaaaaa) 仓库级序列',
                       'GitHub PR: x/y#1']
            # 10 distinct windows. Seven are also present in the longer repository.
            base = ' '.join('词'+str(i) for i in range(14))
            texts = [base, base + ' more', ' '.join(base.split()[:11]) + ' ' + 'new ' * 80, 'tiny']
            rows = [dict(id=sha256(t.encode()).hexdigest(), text=t, meta=dict(source=s))
                    for s, t in zip(sources, texts)]
            path.write_text(''.join(json.dumps(r)+'\n' for r in rows))
            ids, positions, identities = [], [], []
            list(records([path], ids, {}, {}, positions, identities))
            hits, report = _all_pairs(positions, identities, ids, set(), 2)
            self.assertEqual(hits, set())
            self.assertEqual(report['cross_line_observation_hits'], 1)
            self.assertEqual(report['automatic_duplicate_hits'], 0)
            self.assertEqual(report['missed_by_minhash'], 1)
            self.assertEqual(report['exempt_threshold_hits'], 1)
            self.assertEqual(report['exempt_involved'], 2)
            self.assertEqual(report['omitted_pairs'], 0)
            sibling, missed = report['threshold_pairs']
            self.assertTrue(sibling['exempt'])
            self.assertFalse(missed['nominated'] or missed['exempt'])
            self.assertEqual((missed['shared'], missed['containment']), (7, .70))
            self.assertEqual(missed['jaccard'], 7/(missed['right_windows']+3))
            self.assertEqual((report['possible_pairs'], report['compared_pairs']), (6, 5))
            pairs = {(a, b) for a in range(4) for b in range(a+1, 4)}
            self.assertEqual(_check(pairs, positions, identities), (hits, 1))
            path.write_text(json.dumps(dict(rows[0], text=base+'!'))+'\n')
            with self.assertRaisesRegex(ValueError, 'changed'):
                _all_pairs(positions, identities, ids, set(), 2)

    def test_independent_parse_and_whole_body_tokens(self):
        from hashlib import sha256
        from unittest.mock import Mock
        with TemporaryDirectory() as tmp:
            part = Path(tmp) / 'part-1.jsonl'
            row = dict(id=sha256(b'body').hexdigest(), text='body',
                       meta=dict(source='GitHub PR: a/b#7', token_count=32000))
            diagnostic = Mock()
            diagnostic.tokenizer.encode.return_value.ids = range(32000)
            def read(data):
                part.write_text(data+'\n')
                return list(records([part], [], {}, {}, [], [], diagnostic))
            self.assertEqual(len(read(json.dumps(row))), 1)
            diagnostic.tokenizer.encode.assert_called_once_with('body', add_special_tokens=False)
            for value in ('31999', '32001', '32000.0', 'NaN', '32000, "token_count": 32000'):
                with self.subTest(value=value), self.assertRaises(ValueError):
                    read(json.dumps(row).replace('32000', value))

    def test_exact_is_global_and_uses_decoded_bytes(self):
        with TemporaryDirectory() as tmp:
            parts = [Path(tmp)/f'part-{i}.jsonl' for i in range(3)]
            for i, path in enumerate(parts):
                path.write_text(json.dumps(dict(id=str(i), text='长文\n' if i != 1 else '长文'),
                                           ensure_ascii=i == 0)+'\n', encoding='utf-8')
            ids, first, copies = {}, {}, {}
            self.assertEqual(len(list(records(parts, ids, first, copies))), 3)
            self.assertEqual(copies, {2: 0})
            self.assertEqual(len(first), 2)

    def test_invalid_and_duplicate_ids_are_not_counted(self):
        with TemporaryDirectory() as tmp:
            part = Path(tmp)/'part-1.jsonl'
            for row in [dict(id='a', text='x'), dict(text='x'), dict(id='b', text=None)]:
                part.write_text('{"id":"a","text":"x"}\n'+json.dumps(row)+'\n')
                with self.assertRaises(ValueError):
                    list(records([part], {}, {}, {}))

    def test_exact_overlap_and_unshingled_copies_are_counted_once(self):
        report = aggregate(list('abcdefgh'), {2: 0, 4: 3, 6: 5}, [(0, 1), (0, 2), (3, 7)], 1)
        self.assertEqual(report['minhash']['extra'], 3)
        self.assertEqual(report['residual']['extra'], 5)
        self.assertEqual(report['residual']['involved_rate'], 1)
        self.assertEqual(report['residual']['top'], [dict(size=3, ids=list('abc'))])

    def test_rejected_bridge_cannot_eliminate_another_neighbor(self):
        report = aggregate(['aaa', 'bbb', 'ccc'], {}, [(0,1), (1,2)], 2)
        self.assertEqual(report['residual']['extra'], 1)
        self.assertEqual(report['residual']['involved'], 3)
        self.assertEqual(report['residual']['top'], [dict(size=2, ids=['aaa','bbb'])])

    def test_direct_checks_exclude_same_project_prs_and_prefer_both_over_shared_peer(self):
        with TemporaryDirectory() as tmp:
            positions = []
            identities = [('outside/other',1), ('example/code',51), ('example/code',52), ('example/code',None)]
            for i, tail in enumerate(('old','left','right','different')):
                path = Path(tmp)/f'part-{i}.jsonl'
                text = (' '.join('word' + str(n) for n in range(30)) if i < 3 else 'unrelated text only') + ' ' + tail
                path.write_text(json.dumps(dict(text=text))+'\n', encoding='utf-8')
                positions.append((path,0))
            verified, skipped = _check({(0,1), (0,2), (1,2), (1,3)}, positions, identities)
            self.assertEqual((verified, skipped), ({(0,1), (0,2)}, 1))
            result = aggregate(['a','b','c','d'], {}, verified, 4, identities)['residual']
            self.assertEqual((result['extra'], result['involved']), (1,3))
            self.assertEqual(result['top'][0]['ids'], ['b','a'])

    def test_shard_mode_records_duplicate_id_and_unrecalled_business_identity(self):
        from hashlib import sha256
        from scripts.verify_delivery_datatrove import _duplicates, _pair_scopes, summary
        with TemporaryDirectory() as tmp:
            path = Path(tmp)/'part-1.jsonl'
            rows = [dict(id=sha256(text.encode()).hexdigest(), text=text,
                         meta=dict(source=f"GitHub: demo/tool ({pin*12}) 仓库级序列"))
                    for text, pin in [('first','a'), ('first','a'), ('different','b')]]
            path.write_text(''.join(json.dumps(r)+'\n' for r in rows))
            ids, first, copies, positions, identities = [], {}, {}, [], []
            self.assertEqual(len(list(records([path],ids,first,copies,positions,identities))), 3)
            exact, business = _duplicates(ids), _duplicates(identities)
            self.assertEqual(copies, {1:0})
            self.assertEqual(summary(exact,ids,0)['involved'], 2)
            self.assertEqual(summary(business,ids,0)['extra'], 2)
            result = _pair_scopes(identities, set(), set(), exact, business)['repo_repo']
            self.assertEqual((result['nominated_pairs'], result['duplicate_pairs']), (0,3))
            rows[2]['id'] = rows[0]['id']
            path.write_text(json.dumps(rows[2]))
            with self.assertRaisesRegex(ValueError,'body SHA-256'):
                list(records([path],[],{},{},[],[]))

    def test_pair_scope_denominators_and_overlap(self):
        from scripts.verify_delivery_datatrove import _pair_scopes
        identities = [('a/a', None),('b/b',None),('a/a',5),('a/a',7),('b/b',5)]
        pairs = {(0,1),(0,2),(2,3),(2,4)}
        result = _pair_scopes(identities, pairs, {(0,1),(0,2)}, set(), set())
        self.assertEqual(result['repo_repo']['possible_pairs'], 1)
        self.assertEqual(result['pr_pr']['possible_pairs'], 3)
        self.assertEqual(result['cross_line']['possible_pairs'], 6)
        self.assertEqual(result['pr_pr']['exempt_pairs'], 1)
        self.assertEqual(result['pr_pr']['compared_pairs'], 1)
        self.assertEqual(result['cross_line']['threshold_hits'], 1)

    def test_dynamic_fences_ignore_nested_examples_and_skip_missing_files(self):
        from scripts.verify_delivery_datatrove import FileDiagnostics
        class Tokenizer:
            def encode(self, text, add_special_tokens):
                self.last_text = text
                self.ids = list(text)
                return self
        counter = Tokenizer()
        audit = FileDiagnostics(counter)
        body = '## 文件: demo.md\n\n```md\nnested\n```\n'
        repo = dict(text='# 仓库: demo/r\n\n## 目录结构（深度优先遍历顺序，即下文各文件的顺序）\n\n'
                    '```\nr/\n    demo.md\n```\n\n## 文件: demo.md\n\n````md\n'+body+'````\n',
                    meta=dict(source='GitHub: demo/r (aaaaaaaaaaaa) 仓库级序列',
                              assembly=dict(method='repo-level', files_included=1, parts=[dict(role='file',path='demo.md')])))
        pr = dict(text='# PR: demo/r#7 — Example\n\n## 变更说明\n\n````\n## 变更后的文件\n\n### demo.md\n\n'
                  '```md\nexample\n```\n````\n\n## 变更后的文件\n\n### demo.md\n\n````md\n'+body+'````\n',
                  meta=dict(source='GitHub PR: demo/r#7', assembly=dict(method='pull-request', parts=[
                      dict(role='pr-body', path='pull/7'), dict(role='post-file', path='demo.md')])))
        audit.add(repo, ('demo/r',None))
        audit.add(pr, ('demo/r',7))
        audit.add(dict(pr,text=pr['text'][:-2]), ('demo/r',8))
        audit.add(dict(repo,meta=dict(source=repo['meta']['source'])), ('demo/r',None))
        result = audit.report()
        self.assertEqual(counter.last_text, body)
        self.assertEqual((result['file_tokens'], result['extra_file_tokens']), (len(body)*2, len(body)))
        self.assertEqual(result['extra_file_token_rate'], .5)
        self.assertEqual(result['cross_line_equal_pairs'], 1)
        self.assertEqual(result['coverage']['pr']['unmeasured_files'], 1)
        self.assertEqual(result['coverage']['repo']['unmeasured_rows'], 1)
        self.assertEqual(result['unmeasured_reasons']['missing_parts'], 1)

    def test_multi_directory_dedup_and_invalid_even_below_ratio(self):
        with TemporaryDirectory() as tmp, redirect_stdout(io.StringIO()):
            a, b, out = [Path(tmp)/name for name in ('a','b','out')]
            for folder in (a,b):
                folder.mkdir()
                (folder / ('part-1.jsonl' if folder == a else '原生代码长文_00002.jsonl')).touch()
            report = dict(exact_rate=.01, residual=dict(extra_rate=.01), invalid=True)
            with patch('scripts.verify_delivery_datatrove.verify', return_value=report) as verify:
                code = main([str(a),str(out),'--also',str(a),'--also',str(b)])
            self.assertEqual(code, 1)
            self.assertEqual(len(verify.call_args.args[0]), 2)
            self.assertEqual(report['duplicate_directories_skipped'], 1)
            self.assertFalse(report['exceeded'])

    def test_no_clusters(self):
        report = aggregate(['one'], {}, [], 0)
        self.assertEqual(report['residual']['largest'], 0)
        self.assertEqual(report['residual']['extra_rate'], 0)

    def test_cli_strict_threshold_and_optional_involved_metric(self):
        with TemporaryDirectory() as tmp, redirect_stdout(io.StringIO()):
            parts = Path(tmp)/'parts'
            parts.mkdir()
            (parts/'part-a.jsonl').touch()
            out = Path(tmp)/'out'
            argv = [str(parts), str(out), '--max-dup-rate', '.25']
            with patch('scripts.verify_delivery_datatrove.verify',
                       return_value=aggregate(list('abcd'), {}, [[0, 1]], 1)):
                self.assertEqual(main(argv), 0)
                self.assertEqual(main(argv+['--metric', 'involved_rate']), 1)
                self.assertTrue(json.loads((out/'report.json').read_text())['exceeded'])
