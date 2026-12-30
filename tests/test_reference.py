"""Offline customer fixtures. The supplied checking package is not redistributed."""
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from datacollect import pr_checks, repo_checks
from datacollect import assembly, reference
from datacollect.repository_licenses import OPEN_SPDX, license_hint
from datacollect.text import CounterTokens, anonymize, find_pii_candidates
from scripts import reference_delivery
from tests.assembly_fixtures import material, row_for

ROOT = Path(__file__).resolve().parents[1]
PACK = ROOT / 'request/pr_pack'
TOKENIZER = ROOT / 'work/models/qwen2.5.json'


class ReferenceContract(unittest.TestCase):
    def test_license_is_a_hint(self):
        self.assertEqual(len(OPEN_SPDX), 37)
        self.assertEqual(license_hint('GPL-3.0-only'), 'allow')
        self.assertEqual(license_hint('NOASSERTION'), 'defer')
        for spdx in (None, '', 'LicenseRef-custom'):
            self.assertEqual(license_hint(spdx), 'defer')
        self.assertEqual(license_hint('NONE'), 'block')

    def test_checking_path_and_pack_are_required_for_export(self):
        with patch.dict(os.environ, DATACOLLECT_REFERENCE_PACK=''):
            with self.assertRaises(ValueError):
                reference_delivery.export(None, 'test', '.')
        with patch.dict(os.environ, DATACOLLECT_REFERENCE_PACK='missing-pack', QWEN_TOKENIZER='missing'):
            with self.assertRaises(ValueError):
                reference.checks()

    def test_numeric_code_and_contacts(self):
        email = 'dev@example.org'
        masked, note = anonymize(email, 'Text', equal_length=True)
        self.assertEqual(masked, 'x' * len(email))
        self.assertEqual(note['anonymized_unique_values']['email'], 1)

    def test_social_alias_does_not_match_a_new_plaintext_login(self):
        value = 'wechat: example_user'
        masked, _ = anonymize(value, 'Text', equal_length=True)
        self.assertIn('ANON_LABELLED_IDENTIFIER_', masked)
        self.assertFalse(find_pii_candidates(masked))
        self.assertTrue(find_pii_candidates('wechat: xxx'))
        numeric, _ = anonymize('QQ: 123456789', 'Text', equal_length=True)
        self.assertFalse(find_pii_candidates(numeric))

    def test_stats_use_real_channels_and_named_files(self):
        with TemporaryDirectory() as tmp:
            folder = Path(tmp) / 'b000003' / reference_delivery.DATASET
            folder.mkdir(parents=True)
            p = folder / 'part.jsonl'
            with p.open('w') as out:
                for source in ('GitHub PR: a/b#1', 'GitHub: a/c'):
                    meta = dict(token_count=35000, primary_language='Python', domain='General Library',
                                source=source, type='demo', assembly=dict(method='repo-level'))
                    print(json.dumps(dict(meta=meta)), file=out)
            stats = dict(rows=2, file_bytes=p.stat().st_size, total_tokens=70000, exact_duplicate_rate=0)
            names = reference_delivery.documents(folder, [p], stats)
            content = (folder/'metadata_b000003.csv').read_text(encoding='utf-8-sig')
            self.assertIn('数据源渠道[GitHub] 条数/占比,2/100.0000%', content)
            self.assertIn('产线[PR] 条数/占比,1/50.0000%', content)
            self.assertIn('产线[Repo] 条数/占比,1/50.0000%', content)
            self.assertIn('单一编程语言≤80%(全批分母),超限', content)
            self.assertIn('单一编程语言占比(仅编程分母，观察),>80%', content)
            for name in names:
                self.assertIn(name, (folder/'README_b000003.md').read_text())
            with self.assertRaises(ValueError):
                reference_delivery.documents(folder, [p], dict(stats, rows=1))


@unittest.skipUnless((PACK/'pipeline/gate.py').is_file() and TOKENIZER.is_file(), 'local customer checks')
@patch.dict(os.environ, DATACOLLECT_REFERENCE_PACK=str(PACK), QWEN_TOKENIZER=str(TOKENIZER))
class CustomerExamples(unittest.TestCase):
    def test_workflow_expressions_are_source_only_with_complete_native_syntax(self):
        gate = reference.checks()
        source = '\n'.join(f'  value_{i}: "${{{{ env.KEY_{i} }}}}"' for i in range(20))
        self.assertIn('placeholder', gate.file_reject('build.yml', source))
        self.assertIsNone(pr_checks.file_issue(gate, '.github/workflows/build.yml', source))
        self.assertIn('placeholder', pr_checks.file_issue(gate, 'docs/build.yml', source))
        for value in ('{{ env.KEY }}', '${{ unknown.KEY }}', '${{ env..KEY }}', '${{ env.KEY }}}',
                      '# ${{ env.KEY }}', '+# ${{ env.KEY }}', 'key: value # ${{ env.KEY }}', '${{{ env.KEY }}}', '${{ NAME }}'):
            body = '\n'.join(value + f' # row {i}' for i in range(20))
            self.assertIn('placeholder', pr_checks.file_issue(gate, '.github/workflows/build.yml', body), value)
        self.assertEqual(pr_checks._workflow_expression_scan('${{ env.KEY }'), '${{ env.KEY }')
        self.assertEqual(pr_checks._workflow_expression_scan('key: "# ${{ vars.KEY }}"'), 'key: "# $[[ vars.KEY ]]"')

    def test_record_workflow_expressions_do_not_exempt_discussion_or_other_source(self):
        gate = reference.checks()
        native = '\n'.join(f'  value_{i}: "${{{{ github.sha }}}}"' for i in range(30))
        rest = '\n'.join(f'answer_{i} = calculate({i*i})' for i in range(1200))
        text = native + '\n' + rest
        meta = dict(primary_language='Python')
        self.assertIsNone(pr_checks.record_issue(gate, text, meta, [], len(text)))
        self.assertTrue(any('placeholder' in s for s in pr_checks.review_signals(gate, text, meta, [])))
        self.assertFalse(any('placeholder' in s for s in pr_checks.review_signals(
            gate, text, meta, [], workflow_spans=[(0, len(native))])))
        text = native + '\n' + native + '\n' + rest
        self.assertTrue(any('placeholder' in s for s in pr_checks.review_signals(
            gate, text, meta, [], workflow_spans=[(0, len(native))])))

    def test_source_syntax_is_not_a_placeholder_wall(self):
        gate = reference.checks()
        xml = '<project>\n' + ''.join(f'<name>component_{i}</name>\n' for i in range(20)) + '</project>'
        self.assertIn('placeholder', gate.file_reject('pom.xml', xml))
        self.assertIsNone(pr_checks.file_issue(gate, 'pom.xml', xml))
        code = '\n'.join(f'const state_{i} = {{ todo: ["item_{i}"] }};' for i in range(20))
        self.assertIn('placeholder', gate.file_reject('board.test.ts', code))
        self.assertIsNone(pr_checks.file_issue(gate, 'board.test.ts', code))
        for text in ('\n'.join(f'// todo: implement case {i}' for i in range(20)),
                     '\n'.join(f'const value_{i} = "TODO";' for i in range(20)),
                     '\n'.join(f'<name><NAME></name><!-- {i} -->' for i in range(20))):
            self.assertIn('placeholder', pr_checks.file_issue(gate, 'source.ts', text))

    def test_only_workflow_yaml_escapes_dotdir_and_other_filters_remain(self):
        gate = reference.checks()
        self.assertIsNone(pr_checks.file_issue(gate, '.github/workflows/build.yml'))
        for path in ('.github/CODEOWNERS', '.github/workflows/key.pem',
                     '.github/workflows/dist/build.yml', '.github/workflows/result.csv'):
            self.assertTrue(pr_checks.file_issue(gate, path), path)
        self.assertIn('encoded_blob', pr_checks.file_issue(gate, '.github/workflows/build.yml', 'A' * 2048))

    def test_template_targets_need_retained_content_but_source_is_not_expanded(self):
        gate = reference.checks()
        docs = ''.join('{% include feature.html text="Native template ' + str(i) + '" %}\n' for i in range(12))
        self.assertIn('unresolved_include', gate.Q.unresolved_include_reject(docs))
        files = {'docs/index.md': (docs, {})}
        self.assertEqual(len(repo_checks.template_include_context(files)), 12)
        self.assertEqual(repo_checks.template_include_context({'docs/index.md': ('{% include missing.html %}\n' * 4, {})}), [])
        self.assertEqual(len(repo_checks.template_include_context({'docs/index.md': ('{% include   %}\n' * 5, {})})), 5)
        files['docs/_includes/feature.html'] = ('<section>{{ include.text }}</section>', {})
        self.assertEqual(repo_checks.template_include_context(files), [])
        body = docs + '\n'.join(f'answer_{i} = calculate({i*i})' for i in range(3000))
        meta = dict(primary_language='Python', assembly=dict(method='repo-level'))
        self.assertIsNone(repo_checks.record_issue(gate, body, meta, [], len(body)))
        missing_snippets = ('--8<-- "missing.py"\n' * 5) + body
        self.assertIsNone(repo_checks.record_issue(gate, missing_snippets, meta, [], len(missing_snippets)))
        self.assertTrue(any(s.startswith('unresolved_include') for s in
                            repo_checks.review_signals(gate, missing_snippets, meta, [])))

    def test_assembly_keeps_missing_template_evidence_pending(self):
        docs = ''.join('{% include feature.html text="Feature ' + str(i) + '" %}\n' for i in range(12))
        data = material('pr')
        data['files'].append(dict(path='docs/index.md', text=docs, blob='c' * 40))
        data['commits'][0]['patches'].append(dict(path='docs/index.md', diff='@@ -0,0 +1,12 @@\n' +
                                               '\n'.join('+' + line for line in docs.splitlines())))
        with patch.object(pr_checks, 'record_issue', return_value=None):
            text, note = assembly.build(row_for(data), json.dumps(data).encode())
        self.assertIn('{% include feature.html', text)
        self.assertTrue(note['context_review_required'])
        self.assertEqual(len(note['template_include_context']), 12)
        data['files'].append(dict(path='docs/_includes/feature.html',
                                  text='<section>{{ include.text }}</section>', blob='d' * 40))
        data['commits'][0]['patches'].append(dict(path='docs/_includes/feature.html',
                                               diff='@@ -0,0 +1 @@\n+<section>{{ include.text }}</section>'))
        with patch.object(pr_checks, 'record_issue', return_value=None):
            _, note = assembly.build(row_for(data), json.dumps(data).encode())
        self.assertNotIn('template_include_context', note)
        self.assertFalse(note.get('context_review_required'))

    def test_internal_language_exception_never_publishes_customer_copy(self):
        share = reference_delivery.delivery.language_share_report({'Python': 5, 'Go': 1})
        self.assertFalse(share['all_denom_passed'])
        self.assertFalse(share['programming_denom_passed'])
        with TemporaryDirectory() as tmp, patch.object(reference_delivery.delivery, 'verify_delivery',
                return_value={'language_share': share}), patch.object(reference_delivery.subprocess, 'run') as run:
            with self.assertRaisesRegex(ValueError, 'all_rows:Python=5/6'):
                reference_delivery.export(None, 'fixture', tmp)
            run.assert_not_called()
            self.assertFalse((Path(tmp) / reference_delivery.DATASET).exists())

    def test_status_change_during_reference_verification_prevents_publication(self):
        from unittest.mock import Mock
        with TemporaryDirectory() as tmp, patch.object(reference_delivery.delivery, 'verify_delivery',
                return_value={'rows': 2, 'language_share': {'passed': True}}), \
                patch.object(reference_delivery, 'documents', return_value=[]), \
                patch.object(reference_delivery.subprocess, 'run',
                             return_value=Mock(returncode=0, stdout='', stderr='')) as run, \
                patch.object(reference_delivery.delivery, 'batch_row', return_value={'status': 'correction_required'}):
            with self.assertRaisesRegex(ValueError, 'Quality decision changed'):
                reference_delivery.export(None, 'fixture', tmp)
            self.assertEqual(run.call_count, 3)
            self.assertFalse((Path(tmp) / reference_delivery.DATASET).exists())

    def test_invisible_characters_are_removed_before_mention_detection(self):
        source = '# Ask @review\u200ber.\n@staticmethod\ndef run():\n    return 1\n'
        data = material('pr', text=source)
        data['author'] = 'reviewer'
        data['comments'] = [dict(author='reviewer', created_at='2020-01-02',
                                 body='Please ask @\u200breviewer.')]
        commit = data['commits'][0]
        commit['message'] = 'Fix by @review\u2060er'
        guide = 'Ask @\u200creviewer.\n```py\n@staticmethod\n```\n'
        data['files'].append(dict(path='guide.md', text=guide, blob='c'*40))
        commit['patches'].append(dict(path='guide.md', diff='@@ -1 +1 @@\n+Ask @\ufeffreviewer.\n'))
        with patch.object(pr_checks, 'record_issue', return_value=None):
            text, note = assembly.build(row_for(data), json.dumps(data).encode())
        self.assertEqual(text.count('@ANON_USER_1'), 5)
        self.assertEqual(note['anonymized_users'], 1)
        self.assertNotIn('reviewer', text)
        desc, = [p['desc'] for p in note['assembly']['parts'] if p['role'] == 'commit']
        self.assertEqual(desc, 'Fix by @ANON_USER_1')
        self.assertIn('```py\n@staticmethod\n```', text)
        self.assertIn('@staticmethod\ndef run():\n    return 1', text)

    def test_review_hunks_respect_filtered_paths_and_retained_rounds(self):
        from datacollect.pr_checks import _review_hunks

        data = material('pr')
        data['files'].append(dict(path='removed.key', status='removed'))
        data['commits'][0]['patches'].append(dict(path='removed.key', status='removed', diff=''))
        data['commits'].insert(0, dict(sha='b'*40, message='Earlier edit', patches=[
            dict(path='a.py', status='modified', why='oversize', diff='')]))
        for path, oid, label in (
            ('removed.key', None, 'deleted'),
            ('.github/stale.yml', 'c'*40, 'hidden'),
            ('a.py', 'b'*40, 'filtered'),
            ('a.py', 'c'*40, 'rewritten'),
            ('a.py', None, 'unknown'),
            ('a.py', data['sha'], 'retained'),
            ('other.py', None, 'orphan'),
        ):
            data['review_comments'].append(dict(
                path=path, originalCommit={'oid': oid} if oid else None, created_at='2020-01-02',
                body='Review ' + label, diff_hunk='@@ -1 +1 @@\n+context_' + label))
        with patch.object(pr_checks, 'record_issue', return_value=None):
            text, note = assembly.build(row_for(data), json.dumps(data).encode())
        for comment in data['review_comments']:
            self.assertEqual(text.count(comment['body']), 1)
        expected = ['context_retained', 'context_orphan']
        self.assertEqual(sorted(line[1:] for line in text.splitlines() if line.startswith('+context_')),
                         sorted(expected))
        hunks = _review_hunks(data, set(map(tuple, note['retained_patches'])), {'a.py'})
        self.assertEqual([body.strip() for _, _, body in hunks], expected)

    def test_clean_controls_and_metadata(self):
        data = material('pr', text='  val = 1  \r\n\x1b[34mprint(val)\u2028# <|endoftext|> \n')
        data['commits'][0]['message'] = 'Fix <|im_start|> now'
        data['files'].append(dict(path='.github/x.yml', text='jobs: test'))
        data['commits'][0]['patches'].append(dict(path='.github/x.yml', diff='ignored'))
        with patch.object(pr_checks, 'record_issue', return_value=None):
            text, note = assembly.build(row_for(data), json.dumps(data).encode())
        self.assertIn('  val = 1\nprint(val)', text)
        self.assertNotIn('<|im_start|>', json.dumps(note))
        self.assertIn('#NEUTRALIZED', text)
        self.assertEqual(reference.checks().C.clean(text), text)
        self.assertNotIn('jobs: test', text)
        self.assertTrue(note['is_truncated'])
        self.assertFalse(note['cleaning_status']['deduplicated'])

    def test_technical_path_and_key(self):
        gate = reference.checks()
        value = 'https://example.org/tile/0/1/2@2x.png'
        self.assertEqual(reference.mask(value, gate), value)
        for unit in ('daemon@.service', 'worker@.socket', 'tools/daemon@.service.go-template',
                     'units/job@.timer.in', 'worker@.service.jinja2'):
            self.assertEqual(reference.mask(unit, gate), unit)
            mixed = reference.mask(unit + ' dev@example.org', gate)
            self.assertIn(unit, mixed)
            self.assertNotIn('dev@example.org', mixed)
        for contact in ('dev@service.example.org', 'dev@.service.example.org',
                        'alice@example.org@.service.in'):
            self.assertNotEqual(reference.mask(contact, gate), contact)
        phone = reference.mask('phone: 13812345678 daemon@.service', gate)
        self.assertNotIn('13812345678', phone)
        self.assertIn('daemon@.service', phone)
        self.assertNotIn('example.com', reference.mask('dev [at] example.com', gate))
        self.assertFalse(pr_checks.measured(dict(), 'bad  \n', deduplicated=True)['format_normalized'])

    def test_file_count_ignores_commit_messages_and_discussion(self):
        gate = reference.checks()
        pr = dict(assembly=dict(method='pull-request', parts=[{}, {}, {}]), primary_language='Python')
        body = '\n'.join(f'answer_{i} = calculate({i*i})' for i in range(3000))
        # After key-omission checks run in assembly, a single/zero post-file PR is not hard-rejected for files<2.
        self.assertIsNone(pr_checks.record_issue(gate, body, pr, [len(body)], len(body)))
        sizes = [len(body)-1, 1]
        repo = dict(pr, assembly=dict(method='repo-level'))
        self.assertIsNone(repo_checks.record_issue(gate, body, repo, [len(body)], len(body)))
        self.assertIn('few_repo_files', repo_checks.review_signals(gate, body, repo, [len(body)]))
        self.assertIsNone(repo_checks.record_issue(gate, body, repo, sizes, len(body)))
        self.assertTrue(any('part_dominant' in x for x in repo_checks.review_signals(gate, body, repo, sizes)))
        self.assertIsNone(pr_checks.record_issue(gate, body, pr, sizes, len(body)))
        self.assertIn('part_dominant', gate.observe_shape(body, sizes))

    def test_counter_must_use_the_control_token_dictionary(self):
        reference.checks()
        with self.assertRaisesRegex(ValueError, 'same local'):
            CounterTokens(__file__)
        with patch.dict(os.environ, QWEN_TOKENIZER=__file__), self.assertRaisesRegex(ValueError, 'new process'):
            reference.checks()

    def test_pr_priority_excludes_filtered_paths(self):
        from datacollect.github_native import _signals
        paths = ['.github/x.yml', 'demo.csv', 'locales/fr.json', 'src/i18n/app.ts']
        pr = dict(headRefOid='a', files=dict(nodes=[dict(path=p, changeType='ADDED') for p in paths]))
        signals = _signals(pr, {'a:' + p: 200000 for p in paths})
        self.assertEqual(signals['paths'], ['src/i18n/app.ts'])
        self.assertEqual(signals['post_bytes'], 200000)

    def test_thresholds_and_noise(self):
        gate = reference.checks()
        for path in ('.github/w.yml', 'LICENSE', 'demo.csv', 'sample.key', 'test.snap'):
            self.assertTrue(gate.file_reject(path))
        self.assertIn('placeholder', gate.file_reject('a.md', '{{ var }}\n' * 100))
        self.assertEqual(pr_checks.record_issue(gate, '', {}, [], 16 * 1024**2 + 1), 'record_too_big')
        repo = dict(primary_language='Python', assembly=dict(method='repo-level'))
        body = '\n'.join(f'answer_{i} = calculate({i*i})' for i in range(3000))
        self.assertIsNone(repo_checks.record_issue(gate, body, repo, [len(body)], 16 * 1024**2 + 1))
        self.assertEqual(repo_checks.record_issue(gate, '', repo, [], 1), 'bytes<token_min')
