"""Offline acceptance cases for attribution and fixed-commit rights boundaries."""
import json
import os
import subprocess
import sys
import unittest
from unittest.mock import patch

from datacollect.pr_checks import _scope, _sphinx_renamed_license_patch, _residual_mentions
from datacollect.repo_checks import _blob, _text_contact, _restricted_content
from datacollect.repository_licenses import evaluate_spdx, canonical_spdx, Grant
from datacollect.source_filter import Mentions, _is_person_name, social_url_safe, find_residual_author_names
from datacollect.text import anonymize, find_pii_candidates
from tests.test_machine_checks import MIT, CODE, PIN, evaluate


class AttributionBoundaries(unittest.TestCase):
    def wash(self, path, body, language):
        mentions = Mentions('org/demo')
        mentions.learn_sources({'files': [dict(path=path, text=body)]})
        return mentions, mentions.code(body, language, path=path)

    def test_manifest_arrays_objects_initials_and_copyright(self):
        body = json.dumps(dict(name='demo', author='TJ Holowaychuk <tj@example.org>',
                               contributors=[dict(name='Jane Doe', email='jane@example.org', url='https://jane.example.org'),
                                             'John Smith <john@example.org>', 'Example Foundation'],
                               license='MIT', copyright='Copyright 2026 Jane Doe'))
        mentions, washed = self.wash('package.json', body, 'JSON')
        actual = json.loads(washed)
        self.assertTrue(actual['author'].startswith('ANON_USER_'))
        self.assertTrue(actual['contributors'][0]['name'].startswith('ANON_USER_'))
        self.assertTrue(actual['contributors'][0]['url'].startswith('ANON_USER_'))
        self.assertTrue(actual['contributors'][1].startswith('ANON_USER_'))
        self.assertEqual(actual['contributors'][2], 'Example Foundation')
        self.assertEqual(actual['copyright'], 'Copyright 2026 Jane Doe')
        washed = anonymize(washed, 'JSON')[0]
        self.assertFalse(find_pii_candidates(washed))
        self.assertEqual(Mentions('org/demo').code(washed, 'JSON', path='package.json'), washed)
        self.assertTrue(_is_person_name('TJ Holowaychuk'))
        self.assertFalse(_is_person_name('TJ Software'))
        self.assertTrue(find_residual_author_names(body, code_language='JSON'))
        self.assertFalse(find_residual_author_names(washed, code_language='JSON'))

    def test_cargo_and_pyproject_attribution_arrays(self):
        for path, body in [('Cargo.toml', '[package]\nname = "demo"\nauthors = [\n"Jane Doe <jane@example.org>",\n"John Smith"\n]\n'),
                           ('pyproject.toml', '[project]\nname = "demo"\nauthors = [{name = "Jane Doe", email="jane@example.org"}, {name="John Smith"}]\n')]:
            with self.subTest(path=path):
                mentions, washed = self.wash(path, body, 'TOML')
                self.assertNotIn('Jane Doe', washed)
                self.assertNotIn('John Smith', washed)
                self.assertFalse(mentions.semantic_review_required)
                self.assertFalse(find_pii_candidates(anonymize(washed, 'TOML')[0]))
        mentions, washed = self.wash('tests/fixtures/Cargo.toml', body.replace('[project]', '[package]'), 'TOML')
        self.assertTrue(mentions.semantic_review_required)

    def test_mail_display_history_and_man_section_are_rescanned(self):
        bodies = ['[dead_horse](mailto:author@example.org)',
                  '* Fixed #23 (fengmk2 <<xxxxxxxxxxxxxxxxxx>>)',
                  '.SH AUTHOR\nJane Doe <xxxxxxxxxxxxxxxxxx>\n.SH COPYRIGHT\nCopyright 2026 Jane Doe\n']
        for body in bodies:
            with self.subTest(body=body):
                washed = Mentions('org/demo').document(body, language='Text')
                self.assertIn('ANON_USER_', washed)
                self.assertFalse(_residual_mentions(washed, dict(document_spans=[(0, len(washed))]), 'org/demo', ['Text']))
                self.assertTrue(_residual_mentions(body, dict(document_spans=[(0, len(body))]), 'org/demo', ['Text']))
                if 'Copyright' in body:
                    self.assertIn('Copyright 2026 Jane Doe', washed)
        washed = Mentions('org/demo').document('[alice](mailto:alice@example.org)')
        self.assertIn('mailto:ANON_EMAIL_1', washed)
        self.assertNotRegex(washed, r'x{18}')
        source = '(René LÉVY <<rene@example.org>>) (louis garcia <<xxxxxxxxxxxx>>)'
        washed = Mentions('org/demo').document(source)
        self.assertEqual(washed.count('ANON_USER_'), 2)
        for source in ('(parameter <Type>)', '(Example Foundation <team@example.org>)', '(field <xxxxxxxxxxxxxxxxxx>)'):
            self.assertEqual(Mentions('org/demo').document(source), source)
        washed = Mentions('org/demo').document('[alice](mailto:alice@example.org) [bob](mailto:bob@example.org)')
        self.assertIn('mailto:ANON_EMAIL_1', washed)
        self.assertIn('mailto:ANON_EMAIL_2', washed)

    def test_manifest_patch_hunk_masks_known_array_identity_without_at(self):
        body = '{"name":"demo","contributors":["Jane Doe"]}'
        mentions, _ = self.wash('package.json', body, 'JSON')
        diff = '@@ -2,2 +2,2 @@\n   "contributors": [\n-  "Jane Doe",\n+  "Jane Doe"'
        washed = mentions.patch('package.json', diff)
        self.assertNotIn('Jane Doe', washed)
        data = dict(files=[dict(path='package.json', text=body)])
        note = dict(patch_spans=[(0, len(diff))], patch_source_paths=['package.json'])
        self.assertTrue(_residual_mentions(diff, note, 'org/demo', [], data))
        self.assertFalse(_residual_mentions(washed, dict(patch_spans=[(0, len(washed))], patch_source_paths=['package.json']), 'org/demo', [], data))
        for diff in ('@@ -2 +2 @@\n-  "Jane Doe",\n+  "Jane Doe"',
                     '@@ -2 +2 @@\n- "expected": "Jane Doe"\n+ "expected": "Jane Doe"'):
            mentions, _ = self.wash('package.json', body, 'JSON')
            self.assertEqual(mentions.patch('package.json', diff), diff)
            self.assertTrue(mentions.review_required)

    def test_manifest_bad_types_whitespace_dependencies_and_account_authors(self):
        for fields in (dict(author='Jane Smith', contributors=42),
                       dict(author='    Jane Smith   <j@demo.io>'),
                       dict(contributors=['devhandle <devhandle@site.invalid>'])):
            body = json.dumps(dict(name='demo', **fields))
            _, washed = self.wash('package.json', body, 'JSON')
            self.assertNotIn('Jane Smith', washed)
            self.assertNotIn('mith', washed)
            self.assertNotIn('devhandle <', washed)
            json.loads(washed)
        body = json.dumps(dict(name='demo', author='Jane Smith <j@demo.io>', expected='Jane Smith'))
        mentions, washed = self.wash('package.json', body, 'JSON')
        self.assertTrue(mentions.semantic_review_required)
        self.assertEqual(json.loads(washed)['expected'], 'Jane Smith')

    def test_manifest_aliases_keep_source_order_across_python_hash_seeds(self):
        script = '''import json
from datacollect.source_filter import Mentions
body = json.dumps(dict(name='demo', author='Mary Jones',
                       contributors=['Jane Doe', 'John Smith', 'Alice Brown', 'David Green']))
mentions = Mentions('org/demo')
mentions.learn_sources(dict(files=[dict(path='package.json', text=body)]))
mentions.patch('package.json', '@@ -1 +1 @@\\n- "version": "1.0"\\n+ "version": "1.1"')
print(mentions.code(body, 'JSON', path='package.json'))
'''
        results = []
        for seed in ('1', '2', '3'):
            result = subprocess.run([sys.executable, '-c', script], check=True, capture_output=True,
                                    text=True, env=dict(os.environ, PYTHONHASHSEED=seed))
            results.append(json.loads(result.stdout))
        self.assertEqual(results, [results[0]] * len(results))
        self.assertEqual(results[0]['author'], 'ANON_USER_1')
        self.assertEqual(results[0]['contributors'], [f'ANON_USER_{i}' for i in range(2, 6)])

    def test_technical_tokens_keep_neighbor_handles_protected(self):
        for body in ('Pass the response-file path using `@file`.', '/**\n * @extends {Base}\n * @file Implementation details\n */'):
            mentions = Mentions('org/demo')
            washed = mentions.document(body)
            self.assertEqual(washed, body)
            self.assertFalse(mentions.review_required)
        self.assertNotIn('@file', Mentions('org/demo').document('Thanks `@file` for the patch.'))
        self.assertNotIn('@alice', Mentions('org/demo').document('/**\n * @file Ask @alice\n */'))
        dynamic = 'https://twitter.com/${tweet.user}'
        self.assertTrue(social_url_safe(dynamic))
        self.assertFalse(_text_contact(dynamic, 'org/demo'))
        for unsafe in (dynamic + '?via=alice', dynamic + '/alice', 'https://twitter.com/alice'):
            self.assertFalse(social_url_safe(unsafe))
            self.assertTrue(_text_contact(unsafe, 'org/demo'))


class RightsBoundaries(unittest.TestCase):
    def scope(self, patches, entries=None, grant=None):
        root = dict(path='LICENSE.txt', text=MIT.decode(), mode='100644', blob=_blob(MIT))
        data = dict(sha=PIN, project='org/demo', licenses=[root, *(entries or [])], commits=patches)
        proof = dict(license_path='LICENSE.txt', sha=PIN, received_bytes=len(MIT), license_paths=[entry['path'] for entry in data['licenses']])
        diagnostics = []
        result = _scope(dict(expected_bytes=len(MIT), project='org/demo'), MIT, data, {'src/main.py', *(e['path'] for e in entries or [])}, proof, grant, {}, diagnostics=diagnostics)
        return result, diagnostics

    def rename(self, old='LICENSE.rst', new='LICENSE.txt', before=None, after=None):
        oid = _blob(MIT)
        return [dict(path=old, status='removed', before=before or oid, after='0' * 40),
                dict(path=new, status='added', before='0' * 40, after=after or oid)]

    def test_same_commit_same_scope_unchanged_rename_only(self):
        self.assertEqual(self.scope([dict(patches=self.rename())])[0], 'root')
        for patches in ([dict(patches=[self.rename()[0]]), dict(patches=[self.rename()[1]])],
                        [dict(patches=self.rename(old='module/LICENSE.rst'))],
                        [dict(patches=self.rename(before='b' * 40))],
                        [dict(patches=self.rename() + [dict(path='COPYING', status='modified', before='b' * 40, after='c' * 40)])],
                        [dict(patches=self.rename() + [dict(self.rename()[0], path='COPYING')])]):
            with self.subTest(patches=patches):
                result, diagnostics = self.scope(patches)
                self.assertEqual(result, 'multiple')
                self.assertIn('patch_touched_license', {entry['reason'] for entry in diagnostics})

    def test_sphinx_relative_include_resolves_only_proven_root(self):
        path = 'docs/artwork/LICENSE.rst'
        body = 'License\n=======\n\n.. include:: ../../LICENSE.txt\n'
        entry = dict(path=path, text=body, mode='100644', blob=_blob(body.encode()))
        self.assertEqual(self.scope([], [entry])[0], 'root')
        for changed in (body.replace('../../LICENSE.txt', '../LICENSE.txt'),
                        body + '\nNo AI training.\n', body + '\n:lines: 1-2\n'):
            item = dict(entry, text=changed, blob=_blob(changed.encode()))
            self.assertEqual(self.scope([], [item])[0], 'multiple')

    def test_sphinx_directive_follows_verified_license_rename_only(self):
        old = 'MIT License\n===========\n\n.. include:: ../LICENSE.rst\n'
        body = old.replace('include:: ../LICENSE.rst', 'literalinclude:: ../LICENSE.txt') + '    :language: text\n'
        import difflib
        diff = ''.join(difflib.unified_diff(old.splitlines(keepends=True), body.splitlines(keepends=True),
                                           fromfile='a/docs/license.rst', tofile='b/docs/license.rst'))
        patch = dict(path='docs/license.rst', before=_blob(old.encode()), after=_blob(body.encode()), diff=diff)
        self.assertTrue(_sphinx_renamed_license_patch(patch, body, [('LICENSE.rst', 'LICENSE.txt')], 'MIT'))
        self.assertFalse(_sphinx_renamed_license_patch(patch, body, []))
        self.assertFalse(_sphinx_renamed_license_patch(dict(patch, before='a' * 40), body, [('LICENSE.rst', 'LICENSE.txt')], 'MIT'))
        changed = body + '    :lines: 1-3\n'
        self.assertFalse(_sphinx_renamed_license_patch(dict(patch, after=_blob(changed.encode())), changed, [('LICENSE.rst', 'LICENSE.txt')], 'MIT'))
        extra = dict(path='docs/license.rst', text=body, mode='100644', blob=_blob(body.encode()))
        self.assertEqual(self.scope([dict(patches=self.rename() + [dict(patch, status='modified')])], [extra])[0], 'root')

    @patch('datacollect.repo_checks.scan_component', return_value=dict(status='defer', reason='unknown'))
    def test_nested_readme_and_fixture_operative_restrictions(self, scanner):
        body = 'Introduction.\n' + 'Normal engineering details.\n' * 100 + '\nNo AI training.\n'
        self.assertIn('no_training_clause', evaluate(extra_files=[dict(path='docs/sub/README.md', text=body)])['reasons'])
        for path in ('tests/fixtures/LICENSE.txt', 'data.prototext'):
            for text, reason in [('No AI training.\n', 'no_training_clause'),
                                 ('SPDX-License-Identifier: SSPL-1.0\n', 'prohibited_license')]:
                with self.subTest(path=path, text=text):
                    self.assertIn(reason, evaluate(extra_files=[dict(path=path, text=text)])['reasons'])
        # A test quote is not an operative declaration.
        self.assertNotIn('no_training_clause', evaluate(extra_files=[dict(path='tests/test_policy.py', text='value = "No AI training."\n')])['reasons'])

    def test_nuclear_use_restriction_differs_from_pure_warranty(self):
        for value in ('BSD-3-Clause-No-Nuclear-License', 'BSD-3-Clause-No-Nuclear-License-2014', 'BSD 3 Clause No Nuclear License'):
            self.assertEqual(evaluate_spdx(canonical_spdx(value))['status'], 'block')
        self.assertEqual(evaluate_spdx('BSD-3-Clause-No-Nuclear-Warranty')['status'], 'allow')
        self.assertTrue(_restricted_content('This software is not designed, licensed or intended for use in the design, construction, operation or maintenance of any nuclear facility.'))
        self.assertFalse(_restricted_content('The software is not designed or intended for use in nuclear facilities. No warranty is provided.'))
        self.assertEqual(canonical_spdx('ASL 2.0'), 'Apache-2.0')
        self.assertEqual(evaluate_spdx(canonical_spdx('ASL 2.0'))['status'], 'allow')
