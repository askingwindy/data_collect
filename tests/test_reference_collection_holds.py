"""Reference compatibility defers work without changing quality or source facts."""
from contextlib import nullcontext
from hashlib import sha256
from copy import deepcopy
import json
import os
import unittest
from unittest.mock import Mock, patch

from datacollect import pr_checks, repo_checks
from datacollect import github_native as gh, pipeline, reference, selection
from datacollect.store import Store


class ReferenceCollectionHolds(unittest.TestCase):
    def gate(self, *, images=0, known=True):
        gate = Mock()
        gate.NZ.residual_noise.return_value = {'image_placeholder_heavy': images} if images else {}
        gate.LANGS.is_known.return_value = known
        return gate

    def record(self, method='repo-level'):
        return dict(text='a' * 84000, meta=dict(primary_language='Vim Script', assembly=dict(method=method)))

    def test_reference_image_limit_and_real_language_are_preserved(self):
        record = self.record()
        original = deepcopy(record)
        gate = self.gate(images=21, known=False)
        with patch.object(repo_checks, 'noise_issues', return_value={}):
            issues = repo_checks.collection_issues(record, gate)
        self.assertEqual([i['reason_code'] for i in issues],
                         ['reference_image_placeholder_heavy', 'reference_unknown_language'])
        self.assertTrue(all(not i['blocking'] for i in issues))
        self.assertEqual(issues[1]['detail'], 'Vim Script')
        self.assertEqual(record, original)
        gate.LANGS.is_known.assert_called_once_with('Vim Script')

    def test_supported_languages_are_diagnostics_and_unknowns_still_block(self):
        for rules, method in ((repo_checks, 'repo-level'), (pr_checks, 'pull-request')):
            record = self.record(method)
            gate = self.gate()
            gate.LANGS.is_known.side_effect = {'Assembly (x86-64)', 'Protocol Buffers'}.__contains__
            for language in ('Assembly', 'Protocol Buffer', 'Zig', 'Solidity', 'XSLT', 'NOT-A-LANGUAGE'):
                record['meta']['primary_language'] = language
                issues = rules.collection_issues(record, gate)
                if language in ('Assembly', 'Protocol Buffer'):
                    self.assertEqual(issues, [])
                else:
                    self.assertEqual(issues[0]['blocking'], language == 'NOT-A-LANGUAGE')
                self.assertEqual(record['meta']['primary_language'], language)

    def test_mts_cts_outer_fences_match_per_file_template_scan(self):
        body = 'export const fixture = { value: "{{ slot }}" };'
        expected = repo_checks._placeholder_scan(body, javascript=True)
        self.assertNotEqual(expected, body)
        for tag in ('ts', 'mts', 'cts', 'tsx'):
            wrapped = '```' + tag + '\n' + body + '\n```'
            self.assertEqual(repo_checks._placeholder_scan(wrapped), '```' + tag + '\n' + expected + '\n```')

    def test_no_reference_and_pr_skip_repo_image_scan(self):
        with patch.object(reference, 'checks', return_value=None):
            self.assertEqual(repo_checks.collection_issues(self.record()), [])
        gate = self.gate(images=21, known=False)
        self.assertEqual([i['reason_code'] for i in pr_checks.collection_issues(self.record('pull-request'), gate)],
                         ['reference_unknown_language'])
        gate.NZ.residual_noise.assert_not_called()
        with patch.object(repo_checks, 'noise_issues', return_value={'image_placeholder_heavy': 21}):
            # Real project-density failures remain the normal quality rule;
            # this helper only names the difference from the original exporter.
            self.assertEqual(repo_checks.collection_issues(self.record(), self.gate(images=21)), [])

    def test_deferred_quality_pass_keeps_proof_and_true_failure_takes_precedence(self):
        store = Mock()
        proof = dict(passed=True, reasons=[], reference_delivery_issues=[dict(reason_code='reference_unknown_language')])
        saved = Store._proof(store, None, ('machine_screen', 'needs_review', proof), 7)
        payload = json.loads(store.objects.put.call_args.args[1])
        self.assertIs(payload['passed'], True)
        self.assertEqual(payload['item_id'], 7)
        self.assertEqual(saved['proof']['reference_delivery_issues'], proof['reference_delivery_issues'])
        self.assertEqual(Store._reason_code('needs_review', '', ('machine_screen', 'needs_review', proof)),
                         'reference_delivery_incompatible')
        proof.update(passed=False, reasons=['privacy_signal'])
        self.assertEqual(Store._reason_code('needs_review', '', ('machine_screen', 'needs_review', proof)),
                         'privacy_signal')
        store.objects.put.reset_mock()
        self.assertIsNone(Store._proof(store, None, ('machine_screen', 'needs_review', proof), 7))
        store.objects.put.assert_not_called()

    def test_explicit_recheck_forces_screen_then_recreates_signature_once(self):
        store, counter = Mock(), Mock()
        raw, text = b'{}', 'ordinary source\n'
        digest = sha256(text.encode()).digest()
        store.find_text.return_value = dict(text_id=3, text_sha256=digest, token_count=32000,
            text_bytes=len(text), line_breaks=1, text_location=pipeline.text_key(digest),
            dedup_state='pending', sig_blob=None)
        counter.count.return_value = 32000
        row = dict(kind='repo', item_id=7, source_id=4, raw_location='raw/7/1.bin',
                   rights_location='rights/7/1.txt', rights_url='https://example.invalid/license',
                   expected_bytes=len(raw))
        note = dict(domain='Software Engineering', primary_language='Python',
                    type='Open Source Project', author=None, public_date=None)
        fetcher = Mock(return_value=(raw, b'license', dict(sha='a'*40)))
        proof = dict(passed=True, disposition='pass', reasons=[])
        with patch.dict(os.environ, DATACOLLECT_PRE_SCREEN='0'), \
                patch('datacollect.assembly.build', return_value=(text, note)), \
                patch('datacollect.repo_checks.assess', return_value=proof) as assess, \
                patch.object(repo_checks, 'quick_screen', return_value=None), \
                patch.object(reference, 'checks', return_value=None), \
                patch.object(pipeline, 'prepare', wraps=pipeline.prepare) as prepare, \
                patch.object(pipeline, 'signature', return_value=b'deferred-signature') as signature:
            pipeline._process_item(store, row, counter, fetcher, [], recheck=True, fetch_source=fetcher)
        self.assertFalse(prepare.call_args.kwargs['compute_signature'])
        self.assertTrue(prepare.call_args.kwargs['recount'])
        assess.assert_called_once()
        signature.assert_called_once_with(text, 'Python')
        self.assertEqual(store.finish.call_args.kwargs['plan']['sig_blob'], b'deferred-signature')
        self.assertEqual(store.finish.call_args.kwargs['pre_review'][1], 'passed')
        self.assertEqual(row['item_id'], 7)

    def test_finalizer_holds_before_selection_and_keeps_prior_quality_proof(self):
        store = Mock()
        number = dict(content_status='pending_dedup', dedup_state='checked', winner_item_id=7)
        row = dict(item_id=7, text_id=3, source_id=4, kind='repo', status='passed', proof_location='proof/passed',
                   processing_note=json.dumps(dict(old_evidence=True)))
        store.query.return_value = [number]
        store.items.return_value = [row]
        issue = dict(reason_code='reference_unknown_language', blocking=True, detail='NOT-A-LANGUAGE')
        with patch.object(selection, 'open_pair', return_value=False), \
                patch.object(selection, 'checked_source', return_value=Mock(text='body')), \
                patch.object(selection, 'sample', return_value={}), patch.object(selection, 'validate_sample'), \
                patch.object(selection, 'reference_collection_issues', return_value=[issue]), \
                patch.object(selection, '_lock_selection_source', return_value=None), \
                patch.object(selection, '_refresh_selection_source'), \
                patch.object(selection, 'transaction', side_effect=lambda db: nullcontext()):
            outcome = selection.finalize_text(store, 3)
        self.assertEqual(outcome['status'], 'needs_review')
        updates = [call.args[0] for call in store.execute.call_args_list]
        self.assertTrue(any("content_status='held',sig_blob=NULL" in sql for sql in updates))
        self.assertFalse(any("content_status='selected'" in sql or 'proof_location=' in sql for sql in updates))
        saved = json.loads(store.execute.call_args_list[1].args[1][0])
        self.assertTrue(saved['old_evidence'])
        self.assertTrue(saved['machine_screen_summary']['quality_passed'])


    def test_reference_hold_does_not_mutate_sealed_group(self):
        store = Mock()
        store.query.return_value = [dict(content_status='pending_dedup', dedup_state='checked', winner_item_id=7)]
        store.items.return_value = [dict(item_id=7, text_id=3, source_id=4, kind='repo', status='passed',
                                        proof_location='proof/passed')]
        with patch.object(selection, 'open_pair', return_value=False), \
                patch.object(selection, 'checked_source', return_value=Mock(text='body')), \
                patch.object(selection, 'sample', return_value={}), patch.object(selection, 'validate_sample'), \
                patch.object(selection, 'reference_collection_issues', return_value=[dict(reason_code='reference_unknown_language')]), \
                patch.object(selection, '_lock_selection_source', return_value=5), \
                patch.object(selection, 'transaction', side_effect=lambda db: nullcontext()):
            outcome = selection.finalize_text(store, 3)
        self.assertEqual(outcome['reasons'], ['repository_group_sealed'])
        store.execute.assert_not_called()
        store.event.assert_not_called()


class CompleteSingleCommitMetadata(unittest.TestCase):
    def source(self, paths):
        row = dict(gh.candidate('org/fixture', number=1),
                   boundary_note=json.dumps(dict(repository_id='R1')), _registry_github_repo_id='R1')
        repo = dict(id='R1', nameWithOwner='org/fixture', isPrivate=False, isFork=False, isMirror=False,
                    defaultBranchRef=dict(target=dict(oid='a'*40)))
        pr = dict(id='P1', number=1, merged=True, mergedAt='2026-01-01', state='MERGED',
                  title='Change source', author=dict(login='author'), baseRefOid='a'*40, headRefOid='b'*40,
                  changedFiles=len(paths), commits=dict(totalCount=1, nodes=[dict(commit=dict(oid='b'*40))],
                                                        pageInfo=dict(hasNextPage=False)),
                  files=dict(totalCount=len(paths), nodes=[dict(path=p, changeType='MODIFIED') for p in paths],
                             pageInfo=dict(hasNextPage=False)))
        return row, repo, pr

    def test_complete_docs_and_omitted_assets_skip_git_but_code_stays(self):
        with patch.dict(os.environ, DATACOLLECT_GROUPED='1'):
            self.assertEqual(gh.detail_rejection(*self.source(['README.md']))['reason_code'], 'documentation_only_pr')
            self.assertEqual(gh.detail_rejection(*self.source(['assets/logo.png']))['reason_code'],
                             'no_eligible_pr_file_diffs')
            self.assertIsNone(gh.detail_rejection(*self.source(['docs/runtime.py', 'README.md'])))

    def test_missing_pages_rename_identity_and_unreliable_paths_fall_back(self):
        for mutate in (lambda r,p: p['files']['pageInfo'].update(hasNextPage=True),
                       lambda r,p: p['commits'].update(nodes=[]),
                       lambda r,p: p['commits']['nodes'][0]['commit'].update(oid='c'*40),
                       lambda r,p: p['files']['nodes'][0].update(changeType='RENAMED'),
                       lambda r,p: p['files']['nodes'][0].update(path='../README.md'),
                       lambda r,p: p['files']['nodes'][0].update(path='docs\\README.md'),
                       lambda r,p: r.update(_registry_github_repo_id='different'),
                       lambda r,p: r.update(channel='Test')):
            row, repo, pr = self.source(['README.md'])
            mutate(row, pr)
            with patch.dict(os.environ, DATACOLLECT_GROUPED='1'):
                self.assertIsNone(gh.detail_rejection(row, repo, pr))

    def test_bot_title_cannot_override_actual_source_paths_or_absent_inventory(self):
        row, repo, pr = self.source(['src/runtime.py'])
        pr.update(title='Bump runtime from 1 to 2', author=dict(login='dependabot[bot]'))
        self.assertIsNone(gh.detail_rejection(row, repo, pr))
        pr.pop('files')
        self.assertIsNone(gh.detail_rejection(row, repo, pr))
        row, repo, pr = self.source(['Cargo.toml'])
        pr.update(title='Bump runtime from 1 to 2', author=dict(login='dependabot[bot]'))
        self.assertIsNone(gh.detail_rejection(row, repo, pr))
