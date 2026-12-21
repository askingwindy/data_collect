"""Offline boundary examples. No token, licensing or procurement claims."""
import json
import math
import unittest

from datacollect.assembly import build, change_kind
from datacollect.sample import sample, validate_sample
from datacollect.selection import _same_assembly
from tests.assembly_fixtures import material, row_for


def render(data, **updates):
    raw = json.dumps(data, ensure_ascii=False).encode()
    row = dict(row_for(data), **updates)
    text, note = build(row, raw)
    validate_sample(sample(dict(token_count=32000, processing_note=json.dumps(note)), text))
    return text, note


def comment(body, day=1, **kwargs):
    return dict(body=body, author='tester', created_at=f'2020-01-{day:02}', **kwargs)


class RepositoryTests(unittest.TestCase):
    def test_repo_coverage_mysql_adjacent_double_only(self):
        original = dict(method='repo-level', coverage=0.5, coverage_text=0.9816591821552381, files_included=1)
        stored = dict(original, coverage_text=0.981659182155238)
        self.assertTrue(_same_assembly(stored, original))
        self.assertFalse(_same_assembly(dict(stored, coverage_text=math.nextafter(stored['coverage_text'], 0)), original))
        self.assertFalse(_same_assembly(dict(stored, files_included=True), original))
        self.assertFalse(_same_assembly(dict(stored, coverage=0.49), original))

    def test_sorted_paths_fence_normalization_and_reproducibility(self):
        data = material(text='\ufeffdef f():\r\n    return 1\r\n')
        data['files'] += [dict(path='部件.py', text='# hi\n'), dict(path='README #1.md', text='```\n## 文件: fake.md\n```\n')]
        text, note = render(data)
        parts = note['assembly']['parts']
        self.assertEqual([p['path'] for p in parts], ['README #1.md', 'a.py', '部件.py'])
        self.assertTrue(parts[0]['url'].endswith('README%20%231.md'))
        self.assertIn('````md\n```\n## 文件: fake.md\n```\n````', text)
        self.assertIn('    return 1\n', text)
        self.assertNotIn('\r', text)
        self.assertNotIn('\ufeff', text)
        data['files'].reverse()
        self.assertEqual(render(data), (text, note))

    def test_reason_counts_coverage_and_capped_listing(self):
        data = material(text='value')
        data['files'] += [dict(path=f'img/{i}.png', size=10, why='asset') for i in range(2002)]
        data['files'].append(dict(path='vendor/tool.c', text='third'))
        _, note = render(data)
        a = note['assembly']
        self.assertEqual(a['omitted_counts'], {'asset':2002, 'dependency':1})
        self.assertEqual((a['omitted_total'], a['omitted_listed'], len(a['omitted_parts'])), (2003, 2000, 2000))
        self.assertEqual((a['coverage_text'], a['asset_bytes'], a['coverage']), (.5, 20020, 5/20030))
        self.assertTrue(note['is_truncated'])

    def test_language_type_and_date(self):
        data = material(text='长')
        data['files'][0]['first_date'] = '2022-01-02'
        data['files'].append(dict(path='cache.rs', text='abc', first_date='2018-01-01'))
        data.update(major=True, domain='OS Kernel')
        _, note = render(data)
        self.assertEqual((note['primary_language'], note['public_date'], note['type']),
                         ('Rust', None, '底层系统分析文本'))
        data['public_date_verified'] = True
        self.assertEqual(render(data)[1]['public_date'], '2018-01-01')
        data.update(domain='Database')
        self.assertEqual(render(data)[1]['type'], '大型框架完整源码长文件')
        data['files'].append(dict(path='notes.ipynb', text='{"a":1}'))
        _, note = render(data)
        self.assertIsNone(note['public_date'])
        self.assertEqual((note['primary_language'], note['type']), ('Jupyter Notebook', '软件工程全生命周期长文档'))
        data['files'][-1]['path'] = 'manual.rst'
        self.assertEqual(render(data)[1]['type'], '软件工程全生命周期长文档')

    def test_technical_documents_test_and_ddl_counts(self):
        data = material()
        data['files'] = [dict(path='tests/driver.py', text='import app\n'),
                         dict(path='schema.ddl', text='CREATE TABLE example (x INT);'),
                         dict(path='tests/plan.md', text='Test design'),
                         dict(path='page.html', text='<html><header>Example</header></html>'),
                         dict(path='data.xml', text='<footer>native</footer>')]
        text, note = render(data)
        self.assertEqual(note['file_stats'], dict(tests=1, ddl=1, documents=2, other=1))
        self.assertIn('<html><header>Example</header></html>', text)
        self.assertIn('<footer>native</footer>', text)

    def test_noise_and_generated_families(self):
        data = material()
        excluded = {'a.min.js':'library', 'bundle.js':'function x(){a();}'*100,
                    'dist/main.js':'release', 'go.sum':'lock', 'copy.py':'# File automatically generated\n',
                    'third_party/file.py':'tool', 'bad.c':'\ufffd', 'sdk.h':'// proprietary sdk',
                    'table.sql':'INSERT INTO t VALUES (0);\n'*1000}
        data['files'] += [dict(path=p, text=t) for p,t in excluded.items()]
        _, note = render(data)
        self.assertEqual(set(note['assembly']['omitted_parts']), set(excluded))

    def test_incomplete_mismatched_or_private_source(self):
        for key, val in [('channel','Other'), ('native_key','pull/44'), ('project','other/project'),
                         ('boundary_note',dict(sha='b'*40)), ('boundary_note',dict(file_count=20))]:
            with self.subTest(key=key), self.assertRaises(ValueError):
                render(material(), **{key:val})
        for file in (dict(path='x.py'), dict(path='../test.py', text='x'), dict(path='x.py', size=2, text='a'),
                     dict(path='test/a@example.com', text='a'), dict(path='a.py', text='print(2)'),
                     dict(path='missing.py', size=1, why='missing', required=True)):
            data = material()
            data['files'].append(file)
            with self.subTest(file=file), self.assertRaises(ValueError):
                render(data)


class PullRequestTests(unittest.TestCase):
    def test_closed_issue_discussion_and_exact_sha_placement(self):
        data = material('pr')
        first = 'c'*40
        data['commits'].insert(0, dict(sha=first, message='First fix\nDetails', patches=[
            dict(path='a.py', diff='@@ -1 +1 @@\n-a\n+b\n', status='modified')]))
        data.update(pr_id='P', issues=[dict(project='other/project', number=7, title='Bug', body='Details',
                         closure=[{'closer':{'id':'P'}}], comments=[comment('Confirm')])],
                    comments=[comment('General', 5)],
                    reviews=[comment('Overall', 7, commit=dict(oid=first)),
                             comment('Orphan', 1, commit=dict(oid='f'*40))],
                    review_comments=[comment('Inline', 4, path='a.py', originalCommit=dict(oid=first),
                                             commit=dict(oid=data['sha']), diff_hunk='@@ -1 +1 @@\n+x\n'),
                                     comment('No source', 3, path='a.py', originalCommit=None)])
        text, note = render(data)
        expected = ['## 关联 Issue','Confirm','## 变更说明','## 评审讨论','Orphan','No source','General',
                    '### 第 1 轮','Details\n\n```diff','#### 本轮评审','Inline','Overall','### 第 2 轮','## 变更后的文件']
        positions = [text.index(s) for s in expected]
        self.assertEqual(sorted(positions), positions)
        self.assertEqual(text.count('Inline'), 1)
        self.assertIn('（针对 a.py）', text)
        self.assertIn('+x', text)
        self.assertEqual(note['assembly']['parts'][0], dict(role='linked-issue', path='issue/7',
                            n=1, url='https://github.com/other/project/issues/7'))
        self.assertEqual([p['n'] for p in note['assembly']['parts'] if 'n' in p], [1,1,2,2,1,1])
        data['issues'][0]['closure'] = []
        with self.assertRaisesRegex(ValueError, 'issue'):
            render(data)

    def test_clean_prose_anonymizes_across_parts_and_preserves_code(self):
        data = material('pr', text='@author\ndef f():\n    pass\n# alice@example.org\n')
        data['body'] = ('@author thanks alice@example.org\r\n<nav>menu</nav>\r\n'
                        '```py\n@author\n```\nOn Tuesday,\n  Alice wrote:\n> stale reply\n'
                        'useful log\n-- \nsignature')
        data['commits'][0]['message'] = 'Fix alice@example.org'
        text, note = render(data)
        self.assertEqual(text.count('ANON_EMAIL_1'), 3)
        self.assertEqual(text.count('@author\n'), 2)
        self.assertIn('@' + note['author'] + ' thanks', text)
        self.assertIn('useful log', text)
        for label in ('Alice wrote', 'stale reply', 'menu', 'signature', 'alice@'):
            self.assertNotIn(label, text)
        self.assertEqual(note['assembly']['parts'][1]['desc'], 'Fix ANON_EMAIL_1')

    def test_oversize_generated_filtered_and_reviews_move_to_discussion(self):
        data = material('pr', text='x'*500000)
        for path, body in [('tool.js', 'x'*500001), ('helper.py','# Code generated by x. DO NOT EDIT.\n')]:
            data['files'].append(dict(path=path, text=body, blob='a'*40))
            data['commits'][0]['patches'].append(dict(path=path, diff='bad file content'))
            data['review_comments'].append(comment(path, path=path, originalCommit=dict(oid=data['sha']),
                                                   diff_hunk='removed source'))
        text, note = render(data)
        self.assertEqual(len(note['assembly']['omitted_parts']), 4)
        self.assertEqual(note['assembly']['change_kinds'], dict(tiny=1))
        self.assertIn('## 评审讨论', text)
        self.assertNotIn('#### 本轮评审', text)
        self.assertNotIn('bad file content', text)
        self.assertNotIn('removed source', text)

    def test_delete_only_and_document_only(self):
        data = material('pr')
        data['files'] = [dict(path='a.py', status='removed')]
        data['commits'][0]['patches'][0].update(status='removed', diff='@@ -1 +0,0 @@\n-old\n')
        text, note = render(data)
        self.assertNotIn('## 变更后的文件', text)
        self.assertFalse(note['is_truncated'])
        self.assertEqual(note['primary_language'], 'Text')
        self.assertEqual(note['assembly']['change_kinds'], {'one_sided':1})
        data = material('pr')
        data['files'][0]['path'] = data['commits'][0]['patches'][0]['path'] = 'README.md'
        self.assertEqual(render(data)[1]['type'], '开源项目完整迭代记录')
        for path in ('locale/zh/summary.md', 'src/i18n/index.ts'):
            data['files'][0]['path'] = data['commits'][0]['patches'][0]['path'] = path
            self.assertIn('### ' + path, render(data)[0])
        data['files'][0]['path'] = data['commits'][0]['patches'][0]['path'] = 'locale/zh/messages.json'
        with self.assertRaisesRegex(ValueError, 'Translation'):
            render(data)

    def test_translation_catalogs_filtered_only_on_pr_line(self):
        data = material('pr')
        path = 'translations/fr/messages.json'
        data['files'].append(dict(path=path, text='CATALOG', blob='b' * 40))
        data['commits'][0]['patches'].append(dict(path=path, diff='+CATALOG'))
        data['review_comments'].append(comment('Check fallback', path=path, diff_hunk='+CATALOG'))
        text, note = render(data)
        self.assertIn('Check fallback', text)
        self.assertNotIn('CATALOG', text)
        self.assertEqual([(p['role'], p['why']) for p in note['assembly']['omitted_parts']],
                         [('post-file', 'translation_data'), ('patch', 'translation_data')])
        repo = material('repo')
        repo['files'].append(data['files'][-1])
        self.assertIn('CATALOG', render(repo)[0])

    def test_no_merge_unverified_head_or_missing_file(self):
        for options in [dict(merged_at=None), dict(merged=False), dict(files=[]), dict(commits=[]),
                        dict(sha='c'*40), dict(created_at='2023-01-01'),
                        dict(omitted_parts=[dict(role='files', why='unavailable')])]:
            with self.subTest(options=options), self.assertRaises(ValueError):
                render(dict(material('pr'), **options))

    def test_change_statistics(self):
        for status, diff, expected in [('modified', 'index ...', 'no_diff'), ('added','', 'one_sided'),
              ('modified','@@...\n-x y\n+x    y', 'whitespace'), ('modified','@@...\n-a\n+b\n+c','tiny'),
              ('modified','@@...\n-a\n+b\n+c\n+d','substantive')]:
            self.assertEqual(change_kind(status, diff), expected)
