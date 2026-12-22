"""Offline customer fixtures. The supplied checking package is not redistributed."""
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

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
        for spdx in (None, 'NONE', 'LicenseRef-custom'):
            self.assertEqual(license_hint(spdx), 'block')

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
            self.assertIn('单一编程语言≤80%(仅编程分母),超限', content)
            for name in names:
                self.assertIn(name, (folder/'README_b000003.md').read_text())
            with self.assertRaises(ValueError):
                reference_delivery.documents(folder, [p], dict(stats, rows=1))


@unittest.skipUnless((PACK/'pipeline/gate.py').is_file() and TOKENIZER.is_file(), 'local customer checks')
@patch.dict(os.environ, DATACOLLECT_REFERENCE_PACK=str(PACK), QWEN_TOKENIZER=str(TOKENIZER))
class CustomerExamples(unittest.TestCase):
    def test_internal_language_exception_never_publishes_customer_copy(self):
        share = reference_delivery.delivery.language_share_report({'Python': 1, 'Markdown': 4})
        self.assertTrue(share['all_denom_passed'])
        self.assertFalse(share['programming_denom_passed'])
        with TemporaryDirectory() as tmp, patch.object(reference_delivery.delivery, 'verify_delivery',
                return_value={'language_share': share}), patch.object(reference_delivery.subprocess, 'run') as run:
            with self.assertRaisesRegex(ValueError, 'programming_only:Python=1/1'):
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
        with patch.object(reference, 'record_issue', return_value=None):
            text, note = assembly.build(row_for(data), json.dumps(data).encode())
        self.assertEqual(text.count('@ANON_USER_1'), 5)
        self.assertEqual(note['anonymized_users'], 1)
        self.assertNotIn('reviewer', text)
        desc, = [p['desc'] for p in note['assembly']['parts'] if p['role'] == 'commit']
        self.assertEqual(desc, 'Fix by @ANON_USER_1')
        self.assertIn('```py\n@staticmethod\n```', text)
        self.assertIn('@staticmethod\ndef run():\n    return 1', text)

    def test_review_hunks_respect_filtered_paths_and_retained_rounds(self):
        from datacollect.machine_checks import _review_hunks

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
        with patch.object(reference, 'record_issue', return_value=None):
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
        with patch.object(reference, 'record_issue', return_value=None):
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
        self.assertNotIn('example.com', reference.mask('dev [at] example.com', gate))
        self.assertFalse(reference.measured(dict(), 'bad  \n', deduplicated=True)['format_normalized'])

    def test_file_count_ignores_commit_messages_and_discussion(self):
        gate = reference.checks()
        pr = dict(assembly=dict(method='pull-request', parts=[{}, {}, {}]), primary_language='Python')
        body = '\n'.join(f'answer_{i} = calculate({i*i})' for i in range(3000))
        # After key-omission checks run in assembly, a single/zero post-file PR is not hard-rejected for files<2.
        self.assertIsNone(reference.record_issue(gate, body, pr, [len(body)], len(body)))
        sizes = [len(body)-1, 1]
        repo = dict(pr, assembly=dict(method='repo-level'))
        self.assertIn('thin_logic', reference.record_issue(gate, body, repo, [len(body)], len(body)))
        self.assertIn('part_dominant', reference.record_issue(gate, body, repo, sizes, len(body)))
        self.assertIsNone(reference.record_issue(gate, body, pr, sizes, len(body)))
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
        self.assertEqual(reference.record_issue(gate, '', {}, [], 16 * 1024**2 + 1), 'record_too_big')
