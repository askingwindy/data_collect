"""Offline positive/negative probes for native file and redaction boundaries."""
import json
import os
from pathlib import Path
import unittest
from unittest.mock import patch

from datacollect import errors, repo_checks
from datacollect import assembly, reference
from datacollect.repo_checks import repository_evidence
from datacollect.source_filter import language_for
from datacollect.repo_checks import content_reason
from datacollect.text import unexplained_replacement

ROOT = Path(__file__).resolve().parents[1]
PACK = ROOT / 'request/pr_pack'
TOKENIZER = ROOT / 'work/models/qwen2.5.json'


class EngineeringBoundaries(unittest.TestCase):
    def test_explicit_learning_collections_need_structure_and_purpose(self):
        for readme, paths in (
            ('A collection of algorithms implemented in Go for education.', ['sort/bubble.go', 'graph/flow.go']),
            ('Sample code for several design patterns.', ['Creational/Factory.php', 'Structural/Proxy.php']),
            ('This is a collection of known design patterns and some sample codes on how to implement them in PHP. '
             'Every pattern has a small list of examples.', ['Creational/Factory.php', 'Structural/Proxy.php']),
            ('Learn Go with tests.', ['integers/add.go', 'iteration/repeat.go']),
            ('A collection of TypeScript type challenges.', ['questions/001/question.ts', 'utils/index.ts']),
        ):
            files = [dict(path='README.md', text=readme)] + [dict(path=p, text='') for p in paths]
            self.assertEqual(repository_evidence(files)['reason'], 'non_engineering_learning_collection')
        files = [dict(path='README.md', text='A collection of examples for the database engine.'),
                 dict(path='src/engine.go', text=''), dict(path='examples/basic/main.go', text='')]
        self.assertTrue(repository_evidence(files)['passed'])
        files[0]['text'] = 'An actual library with several independent packages.'
        files[1]['path'] = 'sort/engine.go'
        files.append(dict(path='graph/node.go', text=''))
        self.assertTrue(repository_evidence(files)['passed'])
        files[0]['text'] = 'A collection of algorithms implemented for production systems.'
        self.assertTrue(repository_evidence(files)['passed'])

    def test_learning_collection_is_rechecked_at_build_and_machine_review_without_grouped_mode(self):
        from tests import test_machine_checks as checks
        from tests.assembly_fixtures import material, row_for
        from datacollect.repo_checks import assess
        readme = ('This is a collection of known design patterns and some sample codes on how to implement them. '
                  'Every pattern has a small list of examples.\n')
        extra = [dict(path='README.md', text=readme),
                 dict(path='Creational/Factory.php', text='<?php class Factory {}\n')]
        with patch.dict(os.environ, DATACOLLECT_MODE='dev', DATACOLLECT_GROUPED='0'), \
                patch.object(reference, 'checks', return_value=None):
            data = material(text=checks.CODE)
            data['files'][0]['path'] = 'Structural/Adapter.php'
            data['files'].extend(extra)
            data['engineering_evidence'] = dict(passed=True, reason='historic_evidence')
            with self.assertRaisesRegex(errors.AssemblyRejected, 'non_engineering_learning_collection'):
                assembly.build_parsed(row_for(data), data)
            # Simulate a historical cleaned body; machine review must not trust
            # its earlier pass or depend on the grouped command wrapper.
            with patch('datacollect.repo_checks.repository_evidence', return_value=dict(
                    passed=True, reason='engineering_source_tree')), patch('datacollect.repo_checks.assess') as delegated:
                checks.evaluate(key='Structural/Adapter.php', extra_files=extra)
                args, kwargs = delegated.call_args
            proof = assess(*args, **kwargs)
            self.assertIn('non_engineering_learning_collection', proof['reasons'])
            self.assertEqual(proof['disposition'], 'reject')

    def test_vim_runtime_is_programming(self):
        self.assertEqual(language_for('plugin/runtime.vim'), 'Vim Script')
        files = [dict(path='README.md', text='Editor integration.'),
                 dict(path='plugin/runtime.vim', text='function! Runtime()\nendfunction\n')]
        self.assertTrue(repository_evidence(files)['passed'])

    def test_repo_direct_source_reference_needs_omitted_evidence(self):
        files = {'lib/runtime.js': ("const child = require('./child');", {}),
                 'README.md': ('[guide](docs/guide.md)', {})}
        skipped = {'lib/child.js': 'placeholder', 'docs/guide.md': 'dotdir:.hidden',
                   'vendor/copy.js': 'dependency'}
        data = dict(files=[dict(path=p) for p in skipped])
        missing = repo_checks.key_omissions(data, files, skipped, dict.fromkeys(skipped, 100))
        self.assertEqual([item['path'] for item in missing], ['lib/child.js'])
        self.assertEqual(missing[0]['referenced_by'], ['lib/runtime.js'])
        files['.github/workflows/release.yml'] = ('prompt: Please see .claude/skills/release.md\n', {})
        skipped['.claude/skills/release.md'] = 'dotdir:.claude'
        data['files'].append(dict(path='.claude/skills/release.md'))
        self.assertEqual([item['path'] for item in repo_checks.key_omissions(
            data, files, skipped, dict.fromkeys(skipped, 100))], ['lib/child.js'])
        files['lib/runtime.js'] = ("const text = readFileSync('../.claude/skills/release.md');", {})
        self.assertEqual([item['path'] for item in repo_checks.key_omissions(
            data, files, skipped, dict.fromkeys(skipped, 100))], ['.claude/skills/release.md'])
        files['lib/child.js'] = ('module.exports = 1;', {})
        self.assertEqual(repo_checks.key_omissions(data, files, {}, {}), [])

    def test_go_utf8_fixtures_are_verified_against_input(self):
        source = ('if !utf8.ValidString(string(str)) {\n'
                  ' // Convert to []rune to replace duplicated \ufffd\n'
                  ' str = T([]rune(str))\n}\n')
        case = '{name: "invalid utf8", str: "привет"[1:], offset: 0, length: 6, expected: "\ufffdривет"},\n'
        self.assertFalse(unexplained_replacement(source + case, 'Go'))
        self.assertTrue(unexplained_replacement(case.replace('�ривет', '�сломано'), 'Go'))
        self.assertTrue(unexplained_replacement('// broken input �\nfunc Real() {}\n', 'Go'))
        self.assertTrue(unexplained_replacement('var value = "�"\n', 'Go'))
        self.assertIsNone(content_reason('string_test.go', case))


@unittest.skipUnless((PACK / 'pipeline/gate.py').is_file() and TOKENIZER.is_file(), 'local customer checks')
@patch.dict(os.environ, DATACOLLECT_REFERENCE_PACK=str(PACK), QWEN_TOKENIZER=str(TOKENIZER))
class NativeQualityBoundaries(unittest.TestCase):
    def test_numeric_shape_is_diagnostic_and_actual_placeholder_walls_remain(self):
        gate = reference.checks()
        source = '\n'.join('expect(selected).toBe(true);\n' * 8 + f'test_name_{i} = "case_{i}_different_implementation_branch";' for i in range(100))
        self.assertIn('low_density', gate.Q.density_reject(source))
        self.assertIsNone(repo_checks.file_issue(gate, 'tabs.test.tsx', source))
        one_line = 'result = run_with_context(argument); ' * 2000
        meta = dict(primary_language='JavaScript', assembly=dict(method='repo-level'))
        self.assertNotIn('fragmented:lines<30', repo_checks.record_issues(gate, one_line, meta, [], len(one_line)))
        self.assertIn('fragmented:lines<30', repo_checks.review_signals(gate, one_line, meta, []))
        wall = '\n'.join(f'// TODO implement case {i}' for i in range(20))
        self.assertIn('placeholder', repo_checks.file_issue(gate, 'source.ts', wall))
        for skeleton in ('class Empty {}\n', 'function empty() { return 1; }\n'):
            self.assertIn('placeholder', repo_checks.file_issue(gate, 'source.ts', skeleton + wall))
        self.assertEqual(content_reason('filler.js', ('copy repeated meaningless material here\n' * 1000)), 'repetition')

    def test_implementation_comments_methods_and_bindings_are_native(self):
        gate = reference.checks()
        source = 'class Logger {\n' + '\n'.join(f'/**\n * TODO support case {i}\n */\nstep{i}() {{ return this.emit({i}); }}' for i in range(20)) + '\n}'
        self.assertIsNone(repo_checks.file_issue(gate, 'logger.js', source))
        calls = '\n'.join(f'Selector.hack(Selector{i});' for i in range(20))
        self.assertIsNone(repo_checks.file_issue(gate, 'prefixes.js', calls))
        bindings = '\n'.join(f'<span data-case="{i}">{{{{ value }}}}</span>' for i in range(20))
        self.assertIsNone(repo_checks.file_issue(gate, 'view.html', bindings))
        self.assertIn('placeholder', repo_checks.file_issue(gate, 'view.html', '{{ value }}\n' * 30))
        generated_import = 'import { item } from "@generated/components";\nexport const result = item();\n'
        self.assertIsNone(repo_checks.file_issue(gate, 'source.ts', generated_import))
        generated = '// Code generated by Tool. DO NOT EDIT.\nlet result = 1;\n'
        self.assertEqual(content_reason('generated.ts', generated), 'generated')

    def test_native_template_configuration_and_build_scripts_survive_path_hints(self):
        gate = reference.checks()
        for path in ('.template.config/template.json', 'src/.template.config/ide.host.json',
                     'build/Build.cs', 'build/index.cjs', 'build/install.sh'):
            self.assertIsNone(repo_checks.file_issue(gate, path), path)
        for path in ('.template.config/token.pem', 'build/dependency.min.js', 'build/cache.bin', 'dist/index.js'):
            self.assertTrue(repo_checks.file_issue(gate, path), path)

    def test_ci_shell_source_is_fetched_without_allowing_github_templates_or_assets(self):
        gate = reference.checks()
        path = '.github/scripts/install-deps.sh'
        source = '#!/bin/sh\nset -eu\nfor item in "$@"; do\n  install_dependency "$item"\ndone\n'
        self.assertIsNone(repo_checks.file_issue(gate, path))
        self.assertIsNone(repo_checks.file_issue(gate, path, source))
        self.assertEqual(repo_checks.file_issue(gate, path, '#!/bin/sh\n# Instructions only\n'), 'empty')
        for other in ('.github/scripts/template.md', '.github/scripts/icon.png', '.github/scripts/token.pem',
                      '.github/ISSUE_TEMPLATE/bug.yml', '.github/scripts/vendor/extra.sh'):
            self.assertTrue(repo_checks.file_issue(gate, other), other)
        missing = dict(path=path, text=None, size=100, why='dotdir:.github')
        workflow = dict(path='.github/workflows/ci.yml', text='steps:\n  - run: bash .github/scripts/install-deps.sh\n')
        data = dict(kind='repo', sha='a' * 40, files=[missing, workflow])
        files, skipped, sizes, _, _ = assembly._files(data)
        self.assertNotIn(path, files)
        self.assertEqual(skipped[path], 'dotdir:.github')
        self.assertEqual([item['path'] for item in repo_checks.key_omissions(data, files, skipped, sizes)], [path])
        for path, source in (('.ci/install.sh', '#!/bin/sh\nset -eu\nrun_install "$@"\n'),
                             ('.ci/test.js', 'const suite = require("./helpers");\nsuite.run();\n'),
                             ('.ci/helpers.js', 'module.exports = { run() { return 1; } };\n')):
            self.assertIsNone(repo_checks.file_issue(gate, path))
            self.assertIsNone(repo_checks.file_issue(gate, path, source))
        for path in ('.ci/README.md', '.ci/template.yml', '.ci/icon.png', '.ci/token.pem', '.ci/vendor/tool.js'):
            self.assertTrue(repo_checks.file_issue(gate, path), path)
        data = dict(kind='repo', sha='a' * 40, files=[
            dict(path='runtime.js', text='require("./.ci/helpers.js").run();\n'),
            dict(path='.ci/helpers.js', text=None, size=120, why='dotdir:.ci')])
        files, skipped, sizes, _, _ = assembly._files(data)
        self.assertNotIn('.ci/helpers.js', files)
        self.assertEqual([item['path'] for item in repo_checks.key_omissions(data, files, skipped, sizes)],
                         ['.ci/helpers.js'])

    def test_at_comparisons_and_calls_survive_but_contacts_still_mask(self):
        gate = reference.checks()
        for source in ('if (stats.end < at) choices.set(at, value);',
                       'if (at) this.data.lastAssistantResponseAt = Date.now();'):
            self.assertEqual(reference.mask(source, gate, language='JavaScript'), source)
        for source in ('// dev [at] example.com', 'const email = "dev [at] example.com";',
                       '// if (at) this.data.lastAssistantResponseAt',
                       'const source = "if (at) this.data.lastAssistantResponseAt";'):
            self.assertNotEqual(reference.mask(source, gate, language='JavaScript'), source)

    def test_runtime_i18n_and_template_test_strings_are_not_missing_content(self):
        gate = reference.checks()
        locale = 'export const english = {\n' + '\n'.join(
            f'  field_{i}:\n    "{{{{count}}}} field {i}",' for i in range(20)) + '\n};\n'
        bench = 'export const templates = {\n' + '\n'.join(
            f'  case_{i}: {{ template: "Hello {{{{person.name}}}}", input: {{ person: {{ name: "test" }} }} }},'
            for i in range(20)) + '\n};\n'
        tests = '\n'.join("expectTemplate('{{value}}').withInput({ value: 'ok' }).toCompileTo('ok');"
                          for _ in range(20))
        separate_export = locale.replace('export const english', 'const english') + 'export { english };\n'
        for source in (locale, separate_export, bench, tests):
            self.assertIn('placeholder:', gate.Q.placeholder_reject(source))
            self.assertIsNone(repo_checks.file_issue(gate, 'runtime.js', source))
            body = '## 文件: runtime.js\n```js\n' + source + '\n```\n'
            self.assertIsNone(repo_checks._placeholder_issue(gate, body))
        for source in ('{{value}}\n' * 30,
                       'export const live = { value: 1 };\n' + "'{{value}}';\n" * 30,
                       'export const live = { value: 1 };\n' + '// {{value}}\n' * 30,
                       'export const live = { value: 1 };\n' + '// TODO implement\n' * 30):
            self.assertIn('placeholder:', repo_checks.file_issue(gate, 'runtime.js', source))
        from datacollect.pr_checks import path_reason
        self.assertEqual(path_reason('locales/fr.json'), 'translation_data')

    def test_js_template_evidence_cannot_cross_files_or_prose(self):
        gate = reference.checks()
        proof = "export const templates = { real: 'Hello {{name}}' };\n"
        wall = '\n'.join(f'  missing_{i}: "{{{{value}}}}",' for i in range(30))
        body = ('## 文件: implemented.js\n```js\n' + proof + '```\n\n'
                '## 文件: incomplete.js\n```js\n' + wall + '\n```\n')
        self.assertIn('placeholder:', repo_checks._placeholder_issue(gate, body))
        prose = '```js\n' + proof + '```\n\n' + wall
        self.assertIn('placeholder:', repo_checks.file_issue(gate, 'guide.md', prose))
        self.assertIn('placeholder:', repo_checks.file_issue(gate, 'guide.md', proof + wall))

    def test_redaction_events_and_numeric_fixture_risk_are_separate_from_mentions(self):
        source = 'if (at) this.data.lastAssistantResponseAt = Date.now();\n'
        _, note = assembly._anonymize_parts([assembly._AnonymizationPart(source, 'JavaScript', 'js')], {})
        self.assertFalse(any(e['category'] == 'reference_mask' for e in note['anonymization_events']))
        ordinary = 'const email = "user@example.org";\n'
        _, note = assembly._anonymize_parts([assembly._AnonymizationPart(ordinary, 'JavaScript', 'js')], {})
        self.assertFalse(note['numeric_fixture_review_required'])
        phone = 'phone = "13824681357"\n' + 'result = 1\n' * 100 + 'assert value == "13824681357"\n'
        _, note = assembly._anonymize_parts([assembly._AnonymizationPart(phone, 'Python', 'py')], {})
        self.assertTrue(note['numeric_fixture_review_required'])
        self.assertTrue(note['anonymization_mapping_review_required'])
        self.assertNotIn('13824681357', json.dumps(note))

    def test_record_checks_do_not_stop_at_first_failure(self):
        gate = reference.checks()
        body = ('{{ value }}\n' * 20) + ('--8<-- "missing.py"\n' * 10)
        issues = repo_checks.record_issues(gate, body, dict(primary_language='Python'), [], len(body))
        self.assertIn('bytes<token_min', issues)
        # placeholder:* and unresolved_include:* are now non-blocking observations.
        signals = repo_checks.review_signals(gate, body, dict(primary_language='Python', assembly=dict(method='repo-level')), [])
        self.assertTrue(any(s.startswith('placeholder:') for s in signals))
        self.assertTrue(any(s.startswith('unresolved_include:') for s in signals))
