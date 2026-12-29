"""Positive and negative tests for Track 1 compliance, assembly, cleaning, reference & delivery fixes."""
import json
import ssl
import unittest
from unittest.mock import patch

import urllib3

from datacollect import errors
from datacollect import (
    assembly,
    delivery,
    http_client,
    repo_checks, pr_checks,
    reference,
    source_filter,
    text as text_mod,
)
from tests.test_machine_checks import CODE, DOC, MIT, evaluate, material


class LegalZoneScopingTests(unittest.TestCase):
    def test_no_training_clause_scoped_to_legal_readme_and_header(self):
        # Negative: real no-training clause in root LICENSE is strictly rejected.
        res = evaluate(rights=MIT + b'\nNo AI training is permitted.\n')
        self.assertFalse(res['passed'])
        self.assertIn('no_training_clause', res['reasons'])

        # Negative: real no-training clause in README.md is strictly rejected.
        res = evaluate(key='README.md', text=DOC + '\nDo not use this repository to train AI models.\n')
        self.assertFalse(res['passed'])
        self.assertIn('no_training_clause', res['reasons'])

        # Negative: real no-training clause in source file header block is strictly rejected.
        res = evaluate(text='# No AI training allowed.\n' + CODE)
        self.assertFalse(res['passed'])
        self.assertIn('no_training_clause', res['reasons'])

        # Positive: ML tutorial docs deep inside non-legal docs/*.md discussing model training are allowed.
        padding = 'Training hyperparameters and cross-validation metrics.\n' * 80  # beyond 2048-char header zone
        body = DOC + padding + 'Do not train a model on validation data in eval mode.\n'
        res = evaluate(key='docs/training.md', text=body)
        self.assertNotIn('no_training_clause', res['reasons'])

    def test_restricted_content_scoped_to_legal_zones(self):
        # Negative: real proprietary/internal restriction in root LICENSE is blocked.
        res = evaluate(rights=MIT + b'\nConfidential - internal use only.\n')
        self.assertFalse(res['passed'])
        self.assertIn('restricted_or_prohibited', res['reasons'])

        # Positive: ordinary code comment mentioning confidential/proprietary protocol field is allowed.
        pad = 'val = 1\n' * 600
        res = evaluate(kind='repo', text=pad + '# Proprietary SDK header format marker\n# internal use only flag\n')
        self.assertNotIn('restricted_or_prohibited', res['reasons'])

    def test_prohibited_distinguishes_engineering_terms_and_mild_profanity(self):
        # Positive: engineering security term & mild profanity in comments do not kill repo.
        res = evaluate(text=CODE + '# detect reverse shell pattern in syscall logs\n# fuck this legacy parser\n')
        self.assertNotIn('restricted_or_prohibited', res['reasons'])

        # Negative: real malware, hate speech, gambling, CSAM/illegal keywords stay strictly blocked.
        for bad in ('credential stealer', 'ransomware payload', 'keylogger', 'hate speech', '挖矿木马', '窃取密码'):
            res = evaluate(text=CODE + f'# {bad}\n')
            self.assertFalse(res['passed'], f'Expected {bad!r} to remain blocked')
            self.assertIn('restricted_or_prohibited', res['reasons'])


class LicenseDenoisingAndOriginTests(unittest.TestCase):
    def test_standard_notice_and_test_fixtures_do_not_trigger_license_review(self):
        # Standard NOTICE.md with no restriction/no-training clause is allowed.
        notice = dict(path='NOTICE.md', text='Example Project\nCopyright 2025 Example Org\n')
        res = evaluate(extra_licenses=[notice])
        self.assertNotIn('additional_license_review', res['reasons'])

        # Test fixture data files are excluded from license review.
        fixture = dict(path='testdata/licenses/sample.prototext', text='license: "custom"\n')
        res = evaluate(extra_licenses=[fixture])
        self.assertNotIn('additional_license_review', res['reasons'])

    def test_pr_review_hunk_touching_standard_notice_is_allowed(self):
        commit = material('pr')['commits'][0]
        commit['patches'].append(dict(path='NOTICE.md', status='removed', why='binary', diff=''))
        res = evaluate(kind='pr', commits=[commit])
        self.assertNotIn('additional_license_review', res['reasons'])

    def test_external_comment_no_longer_blocks_whole_item(self):
        for comment in ('# Ported from another library, source:\n# https://example.org/project',
                        '# Methods adapted from Go 1.7 in net/http.'):
            res = evaluate(text=comment + '\n' + CODE)
            self.assertNotIn('unconfirmed_origin_or_third_party', res['reasons'])

        # Negative: bundled/vendor/third_party files are skipped per-file in assembly
        # (so a repo containing only bundled files has no eligible files).
        with self.assertRaises(errors.AssemblyRejected):
            evaluate(key='lib/pkg-1.2.3/core.py')


class PrivateKeyAndHomePathTests(unittest.TestCase):
    def test_pem_masking_handles_escaped_indented_and_ed25519_keys(self):
        fake_b64 = 'MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC7' + ('A' * 80)
        escaped = f'key = "-----BEGIN RSA PRIVATE KEY-----\\n{fake_b64}\\n-----END RSA PRIVATE KEY-----"'
        indented = (
            'secret: |\n'
            '      -----BEGIN ED25519 PRIVATE KEY-----\n'
            f'      {fake_b64[:64]}\n'
            f'      {fake_b64[64:]}\n'
            '      -----END ED25519 PRIVATE KEY-----\n'
        )
        for sample in (escaped, indented):
            masked, _ = text_mod.anonymize(sample, equal_length=True)
            self.assertNotIn(fake_b64[:20], masked)
            self.assertFalse(repo_checks._private_key_block(masked))

    def test_fragmented_pem_masks_payload_only_and_still_detects_residue(self):
        for prefix, join in (('', '\\n" +\n    "'), ('+', '\\n" +\n+    "'),
                             ('// ', '\n// '), ('# ', '\n# '), ('', '\n')):
            start = prefix + '"-----BEGIN EC PRIVATE KEY-----'
            end = '-----END EC PRIVATE KEY-----"'
            payload = ('A' * 23 + '/', 'B' * 23 + '=')
            original = join.join((start, *payload, end))
            expected = join.join((start, 'x' * 24, 'x' * 24, end))
            for equal_length in (True, False):
                masked, _ = text_mod.anonymize(original, 'Diff' if prefix == '+' else 'JavaScript',
                                               equal_length=equal_length)
                self.assertEqual(masked, expected)
                self.assertFalse(text_mod.find_pii_candidates(masked))
            for rules in (repo_checks, pr_checks):
                self.assertTrue(rules._private_key_block(original))
                self.assertFalse(rules._private_key_block(expected))
                self.assertTrue(rules._private_key_block(expected.replace('x', 'A', 1)))
                self.assertTrue(rules._private_key_block(original.removesuffix(end)))

    def test_private_key_block_allows_short_placeholders_blocks_real_keys(self):
        for placeholder in (
            '-----BEGIN PRIVATE KEY-----\n...\n-----END PRIVATE KEY-----',
            '-----BEGIN RSA PRIVATE KEY-----\n<your key here>\n-----END RSA PRIVATE KEY-----',
            '-----BEGIN PRIVATE KEY-----\nREDACTED\n-----END PRIVATE KEY-----',
            '-----BEGIN PRIVATE KEY-----\n-----END PRIVATE KEY-----',
        ):
            self.assertFalse(repo_checks._private_key_block(placeholder), placeholder)

        real_unmasked = (
            '-----BEGIN RSA PRIVATE KEY-----\n'
            'MIIEowIBAAKCAQEA0Z3VS5JJcds3xfn/ygWyF8PbnGy0AHB7MhgHcTz6sE2I2yQ\n'
            '-----END RSA PRIVATE KEY-----'
        )
        self.assertTrue(repo_checks._private_key_block(real_unmasked))

    def test_traceback_home_path_anonymized_in_place(self):
        tb = (
            'Traceback (most recent call last):\n'
            '  File "/Users/alice/work/repo/app.py", line 42, in run\n'
            '  File "/home/bob/src/lib.py", line 9, in helper\n'
            '  File "/home/runner/work/ci.py", line 1, in ci\n'
        )
        self.assertTrue(text_mod.residual_home_path(tb))
        masked, _ = text_mod.anonymize(tb, 'Python', equal_length=True)
        self.assertFalse(text_mod.residual_home_path(masked))
        self.assertNotIn('/Users/alice/', masked)
        self.assertNotIn('/home/bob/', masked)
        self.assertIn('ANON_USER_', masked)
        # CI/service home stays intact.
        self.assertIn('/home/runner/', masked)


class RepoVsPrAndEngineeringTests(unittest.TestCase):
    def test_repo_missing_key_context_and_redaction_risk_are_observations(self):
        res_repo = evaluate(
            kind='repo',
            mutate=lambda t, note: (t, note.update(
                context_review_required=True,
                numeric_fixture_review_required=True,
            ))[0],
        )
        self.assertNotIn('missing_key_context_review', res_repo['reasons'])
        self.assertNotIn('redaction_semantic_risk', res_repo['reasons'])
        self.assertTrue(res_repo['metrics'].get('observed_missing_key_context'))
        self.assertEqual(res_repo['metrics'].get('observed_redaction_semantic_risk'),
                         ['numeric_fixture_review_required'])

        # PR still retains the review flags.
        res_pr = evaluate(
            kind='pr',
            mutate=lambda t, note: (t, note.update(
                context_review_required=True,
                numeric_fixture_review_required=True,
            ))[0],
        )
        self.assertIn('missing_key_context_review', res_pr['reasons'])
        self.assertIn('redaction_semantic_risk', res_pr['reasons'])

    def test_pure_config_data_repo_rejected_real_code_repo_passes(self):
        data_files = [dict(path=f'channels/stable-{i}.yaml', text='name: stable\n') for i in range(40)]
        data_files.append(dict(path='hack/validate.sh', text='#!/bin/sh\necho ok\n'))
        ev = repo_checks.repository_evidence(data_files)
        self.assertFalse(ev['passed'])
        self.assertEqual(ev['reason'], 'non_engineering_data_or_config_only')

        # Real Go repo with many YAML fixtures still passes.
        go_files = [dict(path=f'config/crd-{i}.yaml', text='kind: CRD\n') for i in range(40)]
        go_files.extend(dict(path=f'pkg/controller/ctrl_{i}.go', text='package controller\n') for i in range(5))
        ev_go = repo_checks.repository_evidence(go_files)
        self.assertTrue(ev_go['passed'])


class AssemblyAndCleaningTests(unittest.TestCase):
    def test_strip_encoded_blobs_in_prose(self):
        blob = 'data:image/png;base64,' + ('A' * 200)
        self.assertEqual(assembly._strip_encoded_blobs(f'before {blob} after'),
                         'before [encoded data omitted] after')
        long_b64 = 'A' * 600
        self.assertEqual(assembly._strip_encoded_blobs(long_b64), '[encoded data omitted]')

    def test_is_benign_omission_dotfiles_and_prefixes(self):
        self.assertTrue(pr_checks._is_benign_omission('.babelrc', 'unknown'))
        self.assertTrue(pr_checks._is_benign_omission('foo.py', 'boilerplate:mit'))
        self.assertTrue(pr_checks._is_benign_omission('data.csv', 'data_table:csv'))
        self.assertTrue(pr_checks._is_benign_omission('gen.go', 'generated_header'))
        self.assertTrue(pr_checks._is_benign_omission('lib.js', 'bundled_dep'))
        self.assertFalse(pr_checks._is_benign_omission('src/core.py', 'oversize'))

    def test_clean_prose_strips_html_tables_in_discussion(self):
        comment = 'Summary:\n<table><tr><td>metric</td><td>100</td></tr></table>\n<details><summary>log</summary>ok</details>'
        cleaned = source_filter.clean_prose(comment, discussion=True)
        self.assertNotIn('<table', cleaned.lower())
        self.assertNotIn('<details', cleaned.lower())
        self.assertIn('metric', cleaned)

    def test_private_file_path_and_fixture_key_skipped_per_file(self):
        data = {
            'kind': 'repo',
            'project': 'demo/cache',
            'sha': 'a' * 40,
            'files': [
                dict(path='main.py', text='print(1)\n', size=9, sha='a' * 40),
                dict(path='test/a@example.com', text='a', size=1, sha='a' * 40),
                dict(path='testdata/server.key',
                     text='-----BEGIN PRIVATE KEY-----\n' + 'A' * 60 + '\n-----END PRIVATE KEY-----\n',
                     size=115, sha='a' * 40),
                dict(path='third_party/foo/bar.c', text='int x;\n', size=7, sha='a' * 40),
            ],
        }
        included, skipped, _, _, _ = assembly._files(data)
        self.assertIn('main.py', included)
        self.assertEqual(skipped.get('test/a@example.com'), 'private_file_path')
        self.assertEqual(skipped.get('testdata/server.key'), 'credential_fixture')
        self.assertEqual(skipped.get('third_party/foo/bar.c'), 'dependency')


class DeliveryAndHttpTests(unittest.TestCase):
    def test_news_log_suspect_primary_metric_is_char_ratio(self):
        # Record ratio = 1/1 = 100%, but char ratio = 50 / 10000 = 0.5% <= 1%.
        summary = delivery.monitor_summary(
            dict(chars=10000, lines=100, generated_chars=0, news_log_chars=50, news_log_lines=1),
            rows=1,
        )
        self.assertFalse(summary['news_log_suspect_ratio_exceeds_1pct'])
        self.assertAlmostEqual(summary['news_log_suspect_ratio_chars'], 0.005)
        self.assertAlmostEqual(summary['news_log_suspect_ratio_records'], 1.0)

        md = delivery.monitoring_markdown({'rows': 1, 'monitoring': summary}, customer=True)
        self.assertIn('主口径字符占比', md)
        self.assertIn('按条数', md)

    def test_ssl_eof_retry_backoff_up_to_max_ssl_eof_attempts(self):
        err = urllib3.exceptions.SSLError(ssl.SSLEOFError(8, 'EOF occurred'))
        self.assertEqual(http_client.retry_delay(err, 1), 1)
        self.assertEqual(http_client.retry_delay(err, 2), 2)
        self.assertEqual(http_client.retry_delay(err, 3), 4)
        self.assertEqual(http_client.retry_delay(err, 4), 8)
        self.assertIsNone(http_client.retry_delay(err, 5))


class ReferenceDiagnosticsTests(unittest.TestCase):
    def test_diagnostic_issue_recognizes_demoted_heuristics(self):
        self.assertTrue(repo_checks.diagnostic_issue('unresolved_include:10'))
        self.assertTrue(repo_checks.diagnostic_issue('placeholder:20个/73.14每KB'))
        self.assertFalse(repo_checks.diagnostic_issue('placeholder:template_braces'))
        self.assertFalse(repo_checks.diagnostic_issue('placeholder:new_failure'))
        self.assertFalse(repo_checks.diagnostic_issue('bytes<token_min'))
        self.assertFalse(repo_checks.diagnostic_issue('garbled:replacement_char'))
        self.assertFalse(repo_checks.diagnostic_issue('encoded_blob:base64'))

    def test_pem_parser_constants_across_functions_are_not_swallowed(self):
        code = (
            'def parse_pem(line):\n'
            '    if line.startswith("-----BEGIN PRIVATE KEY-----"):\n'
            '        return start_key()\n'
            '    def helper(x):\n'
            '        return x * 2 + 1234567890\n'
            '    if line.startswith("-----END PRIVATE KEY-----"):\n'
            '        return end_key()\n'
        )
        masked, _ = text_mod.anonymize(code, 'Python', equal_length=True)
        self.assertEqual(masked, code)
        self.assertFalse(repo_checks._private_key_block(code))


class Round6ComplianceFixesTests(unittest.TestCase):
    def test_text_contact_exempts_prose_at_dns_security_and_team_links_but_blocks_pii(self):
        # Positive: ordinary English "word at domain", DNS TXT records, security disclosure, team homepage.
        for safe in (
            '// Success due to the DNS TXT records at _dnsaddr.bootstrap.libp2p.io.',
            'Creative Commons may be contacted at creativecommons.org.',
            'which can be found at github.com/go-gorm/gorm.io',
            'tagline: "Author of \'Exploring JavaScript\', educator at 2ality.com"',
            '[Tidelift security contact]: https://tidelift.com/security',
            'This library is created by the team behind [Next.js](https://nextjs.org), with contributions.',
        ):
            self.assertFalse(repo_checks._text_contact(safe, 'org/demo', owner_type='Organization'), safe)

        # Negative: obfuscated emails, bare personal "someone at", social accounts, personal websites stay blocked.
        for bad in (
            'alice [at] example.org',
            'alice (at) example.org',
            'alice at example dot org',
            'contact someone at example.org',
            'Author: Jane Doe <https://janedoe.org/>',
            'https://twitter.com/real_user',
        ):
            self.assertTrue(repo_checks._text_contact(bad, 'org/demo', owner_type='Organization'), bad)

    def test_attributed_ignores_shell_template_var_but_catches_real_handles(self):
        self.assertIsNone(repo_checks._ATTRIBUTED.search(
            'git config --global author.email "${GITHUB_ACTOR}@users.noreply.github.com"'
        ))
        self.assertIsNotNone(repo_checks._ATTRIBUTED.search('Author: @alice_dev'))
        self.assertIsNotNone(repo_checks._ATTRIBUTED.search('Thanks, @someone'))

    def test_mentions_literal_tag_email_bug_and_changelog_owner_credits(self):
        # Angle-bracket email starting with <code@...> must NOT open HTML <code> literal mode.
        m = source_filter.Mentions('koajs/koa')
        doc = ' * feat (#1262) (Martin Michaelis <<code@mgjm.de>>)\n * add feature @tejasmanohar #486\n'
        out = m.document(doc, language='Markdown')
        self.assertNotIn('@tejasmanohar', out)
        self.assertIn('@ANON_USER_', out)
        self.assertFalse(m.review_required)

        # Changelog bullet credits after inline backticks properly anonymize @owner.
        m2 = source_filter.Mentions('sharkdp/hyperfine')
        cl = '- Fix `--input=null` (@sharkdp)\n- Reject zeros, see #923 (@alice, @sharkdp)\n'
        out2 = m2.document(cl, language='Markdown')
        self.assertNotIn('@sharkdp', out2)
        self.assertNotIn('@alice', out2)
        self.assertFalse(m2.review_required)

    def test_prefixed_surnames_anonymized_in_manifest_author(self):
        m = source_filter.Mentions('phoenixframework/phoenix')
        manifest = '{"name": "phoenix", "author": "Chris McCord <chris@chrismccord.com> (https://www.phoenixframework.org)"}'
        m.learn_sources({'files': [dict(path='package.json', text=manifest)]})
        out = m.code(manifest, 'JSON', path='package.json')
        self.assertNotIn('Chris McCord', out)
        self.assertNotIn('phoenixframework.org', out)
        self.assertFalse(m.semantic_review_required)
        # Technical CamelCase identifiers are NOT treated as person names.
        self.assertFalse(source_filter._is_person_name('HttpClient DataStore'))

    def test_inline_backtick_code_symbols_exempt_but_ordinary_prose_still_held(self):
        m = source_filter.Mentions('activeadmin/activeadmin')
        m.learn_sources({'files': [
            dict(path='lib/post.rb', text='def show\n  @post = Post.find(1)\nend\n'),
            dict(path='src/action.ts', text='@RegisterAction\nexport class Move {}\n'),
        ]})
        for ok in (
            'Note that `@post` can also be used here.',
            'a class decorated with `@RegisterAction` in `src/actions/`',
            'added a `@api_token_validity_in_days` module attribute',
            'placing them into a `@flash` assign',
            'replace non-standard JSDoc of `@api private` with documented `@private`',
            '- **Never** use `@apply` when writing raw css',
            'as literal JSON or an `@file` reference (see below).',
        ):
            m.review_required = False
            self.assertEqual(m.document(ok, language='Markdown'), ok, ok)
            self.assertFalse(m.review_required, ok)
        # Negative: ordinary prose mentioning `@someone` still triggers review_required.
        m.review_required = False
        m.document('A note about `@someone` in ordinary prose.', language='Markdown')
        self.assertTrue(m.review_required)

    def test_pr_diff_code_line_handles_go_dsn_delimiters_and_scoped_pkgs(self):
        for path, line in (
            ('tests/db_test.go', 'dsn := "root:@tcp(localhost:9940)/gorm?parseTime=true"'),
            ('tests/schema.go', 'PrimaryKey string = "@@@py@@@"'),
            ('test/plugin.js', "const name = '@some-scope/hexo-plugin-test';"),
        ):
            m = source_filter.Mentions('org/demo')
            diff = '@@ -1 +1 @@\n+' + line + '\n'
            self.assertEqual(m.patch(path, diff), diff)
            self.assertFalse(m.review_required, line)
        # Negative: real personal handle in code string stays reviewed.
        m = source_filter.Mentions('org/demo')
        m.patch('tests/db_test.go', '@@ -1 +1 @@\n+owner := "@real_person"\n')
        self.assertTrue(m.review_required)

    def test_license_conflict_fixes_and_config_data_ratio_rejection(self):
        # Apache v2.0, MIT License (MIT), proto struct `license: {`, permissive URL suffix, cosign quote typo.
        self.assertFalse(repo_checks._conflicting_terms('/* Licensed under the Apache License v2.0 */\n', 'Apache-2.0'))
        self.assertFalse(repo_checks._conflicting_terms('/* Licensed under MIT License (MIT) */\n', 'Apache-2.0'))
        self.assertFalse(repo_checks._conflicting_terms('// license: {\n// name: "BSD 3-Clause License";\n', 'BSD-3-Clause'))
        self.assertFalse(repo_checks._conflicting_terms(
            '/* License: MIT (https://raw.githubusercontent.com/pinojs/pino-http/master/LICENSE) */\n', 'MIT'
        ))
        cosign_hdr = (
            '# Licensed under the Apache License, Version 2.0 (the "License"";\n'
            '# you may not use this file except in compliance with the License.\n'
            '# You may obtain a copy of the License at\n'
            '# http://www.apache.org/licenses/LICENSE-2.0\n'
            '# Unless required by applicable law or agreed to in writing, software\n'
            '# distributed under the License is distributed on an "AS IS" BASIS,\n'
            '# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.\n'
            '# See the License for the specific language governing permissions and\n'
            '# limitations under the License.\n'
        )
        self.assertFalse(repo_checks._conflicting_terms(cosign_hdr, 'Apache-2.0'))
        # Whitelisted GPL is compatible; unknown declarations stay flagged.
        self.assertFalse(repo_checks._conflicting_terms('/* License: GPL-3.0-only (https://example.org/LICENSE) */\n', 'MIT'))
        self.assertTrue(repo_checks._conflicting_terms('/* License: LicenseRef-Custom */\n', 'MIT'))

        # Configuration volume does not negate a substantive source inventory.
        files = [dict(path=f'graph/ch-{i}.yaml', text='name: ch\n') for i in range(1000)]
        files.extend(dict(path=f'hack/tool_{i}.py', text='print(1)\n') for i in range(17))
        ev = repo_checks.repository_evidence(files)
        self.assertTrue(ev['passed'])
        self.assertEqual(ev['reason'], 'engineering_source_tree')

    def test_merged_pr_page_ssl_eof_retry_up_to_5_no_unbound_local(self):
        from datacollect import github_native
        err = urllib3.exceptions.SSLError(ssl.SSLEOFError(8, 'EOF occurred'))
        fake_repo = {
            'id': 'R_kgDO123',
            'nameWithOwner': 'org/demo',
            'isPrivate': False,
            'isFork': False,
            'isArchived': False,
            'isDisabled': False,
            'isEmpty': False,
            'isMirror': False,
            'stargazerCount': 10,
            'diskUsage': 100,
            'pullRequests': {'totalCount': 0, 'pageInfo': {'hasNextPage': False, 'endCursor': None}, 'nodes': []},
        }
        # 3 consecutive SSLEOFError then success on 4th attempt must succeed cleanly (never UnboundLocalError).
        calls = {'n': 0}

        def flaky(*args, **kwargs):
            calls['n'] += 1
            if calls['n'] <= 3:
                raise err
            return {'repository': fake_repo}

        with patch('datacollect.github_native.graphql', side_effect=flaky), \
                patch('datacollect.http_client._wait'):
            page = github_native.merged_pr_page('org/demo', None)
            self.assertEqual(calls['n'], 4)
            self.assertEqual(page['rows'], [])

        # 5 consecutive SSLEOFError must re-raise SSLError, never UnboundLocalError.
        with patch('datacollect.github_native.graphql', side_effect=err), \
                patch('datacollect.http_client._wait'):
            with self.assertRaises(urllib3.exceptions.SSLError):
                github_native.merged_pr_page('org/demo', None)

    def test_verify_package_reverse_gate_exempts_masked_mailto_email(self):
        from datacollect import verify_package
        # Masked 18-char email in mailto: link must NOT trigger 18-digit overmask false positive.
        safe = 'Please email [user](mailto:xxxxxxxxxxxxxxxxxx) to report security issues.\n'
        hits = []
        for nm, pat, need_ctx in verify_package._OVERMASK:
            for m in pat.finditer(safe):
                if safe[max(0, m.start() - 7):m.start()].lower() == 'mailto:':
                    continue
                if not need_ctx:
                    hits.append(nm)
        self.assertEqual(hits, [])
        # Genuine overmasked 18-digit code literal STILL triggers the reverse gate.
        bad = 'const id = xxxxxxxxxxxxxxxxxx;\n'
        bad_hits = [nm for nm, pat, need_ctx in verify_package._OVERMASK if not need_ctx and pat.search(bad)]
        self.assertIn('18位数字被掩', bad_hits)

    def test_scancode_html_entities_80rel_exact_notice_and_benign_provenance(self):
        from hashlib import sha256
        from datacollect.repository_licenses import _scancode_result

        def make_payload(rule_id, rule_text, start, end, *, expr='MIT', score=100.0, cov=100.0,
                         rel=100, is_text=True, is_notice=False):
            return {
                'headers': [{'errors': []}],
                'files': [{
                    'detected_license_expression_spdx': expr,
                    'license_clues': [],
                    'license_detections': [{
                        'matches': [{
                            'rule_identifier': rule_id,
                            'start_line': start,
                            'end_line': end,
                            'score': score,
                            'match_coverage': cov,
                            'rule_relevance': rel,
                            'license_expression_spdx': expr,
                        }]
                    }],
                }],
                'license_rule_references': [{
                    'identifier': rule_id,
                    'text': rule_text,
                    'is_license_text': is_text,
                    'is_license_notice': is_notice,
                }],
                'license_references': [],
            }

        # 1. HTML-escaped &quot; in ScanCode rule text must match verbatim quotes + multi-year All rights reserved.
        bsd_actual = (
            b'Copyright 2010, 2019 The Go Authors.  All rights reserved.\n\n'
            b'THIS SOFTWARE IS PROVIDED "AS IS" WITHOUT WARRANTY OF ANY KIND.\n'
        )
        bsd_rule = 'THIS SOFTWARE IS PROVIDED &quot;AS IS&quot; WITHOUT WARRANTY OF ANY KIND.'
        pl = make_payload('bsd-new_166.RULE', bsd_rule, 3, 3, expr='BSD-3-Clause')
        res = _scancode_result(pl, sha256(bsd_actual).hexdigest(), bsd_actual)
        self.assertEqual(res['status'], 'allow', res)

        # 2. Exact 100%-coverage 87-word mit_17.RULE notice (static rule_relevance=80) + benign provenance line.
        mit_short = (
            'Permission is hereby granted, free of charge, to any person obtaining a copy '
            'of this software and associated documentation files (the "Software"), to deal '
            'in the Software without restriction, including without limitation the rights '
            'to use, copy, modify, merge, publish, distribute, sublicense, and/or sell '
            'copies of the Software, and to permit persons to whom the Software is '
            'furnished to do so, subject to the following conditions:\n'
            'The above copyright notice and this permission notice shall be included in '
            'all copies or substantial portions of the Software.'
        )
        notice_bytes = (
            'Portions of this package originated from ion-sfu: https://github.com/pion/ion-sfu.\n\n'
            'Copyright (c) 2019\n\n' + mit_short + '\n'
        ).encode()
        pl_notice = make_payload(
            'mit_17.RULE', mit_short, 5, 6, expr='MIT', score=80.0, cov=100.0, rel=80,
            is_text=False, is_notice=True,
        )
        res_notice = _scancode_result(pl_notice, sha256(notice_bytes).hexdigest(), notice_bytes)
        self.assertEqual(res_notice['status'], 'allow', res_notice)

        # Negative: < 100% coverage at score=80 MUST still defer!
        pl_partial = make_payload(
            'mit_17.RULE', mit_short, 5, 6, expr='MIT', score=80.0, cov=98.0, rel=80,
            is_text=False, is_notice=True,
        )
        self.assertEqual(_scancode_result(pl_partial, sha256(notice_bytes).hexdigest(), notice_bytes)['status'], 'defer')

        # Negative: uncovered restrictive/fee/no-training/code lines MUST still defer!
        for bad_line in (
            'Portions originated from foo, except commercial use is prohibited.\n\n',
            'Portions originated from foo; additional fees apply.\n\n',
            'Portions originated from foo. No AI training allowed.\n\n',
            'executable_code()\n\n',
            '#[allow(clippy::all)]\n\n',
        ):
            bad_bytes = (bad_line + 'Copyright (c) 2019\n\n' + mit_short + '\n').encode()
            pl_bad = make_payload(
                'mit_17.RULE', mit_short, 5, 6, expr='MIT', score=80.0, cov=100.0, rel=80,
                is_text=False, is_notice=True,
            )
            bad_res = _scancode_result(pl_bad, sha256(bad_bytes).hexdigest(), bad_bytes)
            self.assertEqual(bad_res['status'], 'defer', (bad_line, bad_res))
            self.assertEqual(bad_res['reason'], 'scancode_uncovered_terms', bad_res)

    def test_grants_historical_fallback_cargo_slash_and_non_license_code_files(self):
        from hashlib import sha1
        from datacollect.repo_checks import _grant_comment, _cargo_conflict, _copyright
        from datacollect.repository_licenses import Grant, GRANTS
        from tests.test_machine_checks import MIT, evaluate

        def oid(body):
            return sha1(f'blob {len(body)}\0'.encode() + body).hexdigest()

        # 1. Pinned GRANTS falls back to normal verification on earlier commit with LICENSE.rst / older year.
        pinned = Grant('b' * 40, 'MIT', 'LICENSE.txt', {'LICENSE.txt': oid(MIT)})
        older_mit = MIT.replace(b'2025', b'2019')
        with patch.dict(GRANTS, {'demo/cache': pinned}):
            res_old_name = evaluate(kind='pr', witness='LICENSE.rst', rights=older_mit)
            self.assertTrue(res_old_name['passed'], res_old_name)
            res_old_year = evaluate(kind='pr', witness='LICENSE.txt', rights=older_mit)
            self.assertTrue(res_old_year['passed'], res_old_year)

        # 2. Legacy Cargo '/' OR syntax (MIT/Apache-2.0, Unlicense/MIT) allowed; prohibited still blocked.
        self.assertIsNone(_cargo_conflict('[package]\nlicense = "MIT/Apache-2.0"\n', 'Apache-2.0 OR MIT'))
        self.assertIsNone(_cargo_conflict('[package]\nlicense = "Unlicense/MIT"\n', 'MIT'))
        self.assertEqual(_cargo_conflict('[package]\nlicense = "SSPL-1.0/BUSL-1.1"\n', 'MIT'), 'prohibited')
        self.assertIsNone(_cargo_conflict('[package]\nlicense = "GPL-3.0-only/LGPL-3.0-only"\n', 'MIT'))

        # 3. _grant_comment separates // from Rust #![...] attributes and handles blank-line MIT headers.
        rust_attr = '// Copyright 2018 Parity\n//\n// Permission is hereby granted, free of charge.\n#![allow(clippy::all)]\n'
        self.assertNotIn('#![allow', _grant_comment(rust_attr))
        rust_spaced = (
            '// Copied from console\n\n'
            '// Copyright (c) 2017 Example\n\n'
            '// Permission is hereby granted, free of charge.\n\n'
            '#[cfg(test)]\nmod tests {}\n'
        )
        extracted = _grant_comment(rust_spaced)
        self.assertIsNotNone(extracted)
        self.assertIn('Permission is hereby granted', extracted)
        self.assertNotIn('#[cfg(test)]', extracted)

        # 4. Non-license UI/workflow code files swept by LICENSE regex do not trigger additional_license_review,
        #    while a code file with restrictive/GPL/other-terms declarations STILL gets blocked!
        ui_code = "import React from 'react';\nexport function NoticeBar() { return <div />; }\n"
        res_ui = evaluate(
            extra_files=[dict(path='src/components/notice-bar.tsx', text=ui_code)],
            extra_licenses=[dict(path='src/components/notice-bar.tsx', text=ui_code)],
        )
        self.assertTrue(res_ui['passed'], res_ui)
        bad_ui = "// SPDX-License-Identifier: LicenseRef-Unknown\n" + ui_code
        res_bad_ui = evaluate(
            extra_files=[dict(path='src/components/notice-bar.tsx', text=bad_ui)],
            extra_licenses=[dict(path='src/components/notice-bar.tsx', text=bad_ui)],
        )
        self.assertFalse(res_bad_ui['passed'], res_bad_ui)

        # 5. Multi-year comma and 2013-NOW copyright formats.
        self.assertTrue(_copyright('copyright (c) 2013-now jinzhu'))
        self.assertTrue(_copyright('copyright 2010, 2019 the go authors.  all rights reserved.'))
        self.assertFalse(_copyright('copyright 2010, 2019 the go authors. additional terms apply.'))

    def test_linkedin_share_and_sphinx_root_license_include(self):
        from datacollect.source_filter import social_url_safe
        from tests.test_machine_checks import MIT, evaluate

        # Generic CodeRabbit / Sourcery LinkedIn share buttons (no PII/handles) are safe;
        # personal LinkedIn profiles or share links containing PII/handles stay blocked.
        self.assertTrue(social_url_safe(
            'https://www.linkedin.com/sharing/share-offsite/?url=https%3A%2F%2Fcoderabbit.ai&mini=true'
        ))
        self.assertFalse(social_url_safe('https://www.linkedin.com/in/real-person'))
        self.assertFalse(social_url_safe(
            'https://www.linkedin.com/sharing/share-offsite/?url=https%3A%2F%2Fexample.com&summary=email%20a@b.com'
        ))

        # Sphinx docs/license.rst purely including ../LICENSE passes; pointing elsewhere stays held.
        rst_ok = 'MIT License\n===========\n\n.. include:: ../LICENSE\n'
        res_ok = evaluate(
            extra_files=[dict(path='docs/index.rst', text='Intro\n=====\n')],
            extra_licenses=[dict(path='docs/license.rst', text=rst_ok)],
        )
        self.assertTrue(res_ok['passed'], res_ok)
        mismatched = rst_ok.replace('MIT License', 'BSD-3-Clause License')
        res_mismatch = evaluate(
            extra_files=[dict(path='docs/index.rst', text='Intro\n=====\n')],
            extra_licenses=[dict(path='docs/license.rst', text=mismatched)],
        )
        self.assertIn('additional_license_review', res_mismatch['reasons'])

        rst_other = 'License\n=======\n\n.. include:: ../LICENSE\n.. include:: ../artwork/LICENSE\n'
        res_other = evaluate(
            extra_files=[dict(path='docs/index.rst', text='Intro\n=====\n')],
            extra_licenses=[dict(path='docs/license.rst', text=rst_other)],
        )
        self.assertIn('additional_license_review', res_other['reasons'])


if __name__ == '__main__':
    unittest.main()
