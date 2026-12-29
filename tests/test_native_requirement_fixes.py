"""Offline requirement boundaries for actual native source and PR evidence."""
import json
import unittest
from datacollect import repo_checks
from datacollect import assembly, pr_checks, repo_checks, github_native as gh
from scripts import mining_daemon as mining
from tests.test_repo_only_mining import repo_node


def diff(before, after):
    return '@@ -1 +1 @@\n-' + before + '\n+' + after + '\n'


class NativeRequirementTests(unittest.TestCase):
    def reason(self, title, path, before, after, **kwargs):
        return pr_checks.trivial_pr_reason(title, 'maintainer', [(path, diff(before, after))], {'tiny': 1}, **kwargs)

    def test_actual_version_evidence_and_explained_upgrades(self):
        self.assertEqual(self.reason('Release: 4.20.0', 'package.json', '"version": "4.19.2",', '"version": "4.20.0",'), 'release_or_bump_only')
        bodies = {'package.json': json.dumps({'dependencies': {'parser': '^1.1.0'}})}
        args = ('deps: parser@1.1.0', 'package.json', '"parser": "~1.0.0",', '"parser": "^1.1.0",')
        self.assertEqual(self.reason(*args, file_bodies=bodies), 'release_or_bump_only')
        self.assertIsNone(self.reason(*args, discussion=True, file_bodies=bodies))
        for key in ['threshold', 'scripts']:
            self.assertIsNone(self.reason('Release: 1.1.0', 'package.json', f'"{key}": "1.0.0",', f'"{key}": "1.1.0",'))
        self.assertIsNone(pr_checks.trivial_pr_reason('bump parser from 1.0.0 to 1.1.0', 'dependabot[bot]', [('src/app.js', diff('return a;', 'return b;'))], {'tiny': 1}))

    def test_only_test_description_spelling_is_trivial(self):
        args = ('chore: fix typos in test', 'test/parser.js', "it('should presist state', function () {", "it('should persist state', function () {")
        self.assertEqual(self.reason(*args), 'trivial_typo_or_comment')
        self.assertIsNone(self.reason(args[0], 'src/parser.js', args[2], args[3]))
        self.assertIsNone(self.reason('fix typo', 'test/parser.js', 'expect(value).toBe("presist");', 'expect(value).toBe("persist");'))
        self.assertIsNone(self.reason('fix typo', 'src/parser.js', 'return "presist";', 'return "persist";'))

    def test_tail_comments_preserve_literals_directives_and_semantics(self):
        title = 'Chore: Typos and grammar'
        self.assertEqual(self.reason(title, 'test/parser.ts', 'run("state"); // get result with cache', 'run("state"); // get the result with cache'), 'trivial_typo_or_comment')
        for before, after in [('run("old"); // commnt', 'run("new"); // comment'), ('// do not retry', '// do retry'), ('// @ts-ignore reason', '// @ts-expect-error reason'), ('// retry 3 times', '// retry 5 times'), ('// returns a value', '// throws an error'), ('// allow the connection', '// deny the connection')]:
            self.assertIsNone(self.reason(title, 'src/parser.ts', before, after))
        self.assertTrue(pr_checks._is_comment_only_diff(' /**\n' + diff(' * As a work around, always assume online.', ' * As a workaround, always assume online.'), 'src/parser.ts'))
        self.assertIsNone(self.reason('修复文档错别字', 'docs/guide.md', '允许访问缓存', '禁止访问缓存'))

    def test_dates_and_engineering(self):
        for value, expected in [('2020-02-29T12:00:00Z', '2020-02-29'), ('2020-02-30', None), ('wrong', None), (None, None), (123, None)]:
            self.assertEqual(assembly._created_day(value), expected)
        self.assertFalse(pr_checks._is_housekeeping_file('.github/scripts/build.sh'))
        self.assertFalse(pr_checks.documentation_path('docs/example.ipynb'))
        files = [{'path': f'data/{n}.yaml'} for n in range(200)]
        self.assertTrue(repo_checks.repository_evidence(files + [{'path': 'src/engine.go'}, {'path': 'go.mod'}])['passed'])
        self.assertFalse(repo_checks.repository_evidence(files + [{'path': 'update.sh'}])['passed'])

    def test_archived_owner_and_bot_list_boundaries(self):
        for project in ['sql-machine-learning/elasticdl', 'digital-asset/daml']:
            node = dict(repo_node(8), nameWithOwner=project, isArchived=True)
            self.assertIsNone(mining.evaluate_search_repo_node(node)[2])
            self.assertEqual(gh.public_project(node), project)
        pr = dict(title='Bump parser from 1.0.0 to 1.1.0', changedFiles=1, additions=1, deletions=1, **{k: {'totalCount': 0} for k in ('comments', 'reviews', 'reviewThreads', 'closingIssuesReferences')})
        self.assertEqual(gh._list_bot_trivial_reason(pr, 'dependabot[bot]'), 'bot_dependency_or_release')
        for extra in [dict(reviewThreads={'totalCount': 1}), dict(comments={'totalCount': False}), dict(additions=-1)]:
            self.assertIsNone(gh._list_bot_trivial_reason(dict(pr, **extra), 'dependabot[bot]'))
        self.assertIn('local resource limit', gh._over_limit({'commits': {'totalCount': 1001}}))
        self.assertIsNone(gh._over_limit({'commits': {'totalCount': 1000}}))

    def test_native_syntax_and_real_placeholder_walls(self):
        import os
        from pathlib import Path
        from unittest.mock import patch
        from datacollect import reference
        root = Path(__file__).resolve().parents[1]
        with patch.dict(os.environ, DATACOLLECT_REFERENCE_PACK=str(root / 'request/pr_pack'), QWEN_TOKENIZER=str(root / 'work/models/qwen2.5.json')):
            gate = reference.checks()
            for path, body in [('.github/workflows/ci.yml', '\n'.join(f'value_{i}: ${{{{ needs.job{i}.outputs.result }}}}' for i in range(12))), ('src/types.ts', '\n'.join(f'type Header{i}<Name extends string> = Lowercase<Name>' for i in range(12))), ('tests/test_templating.py', 'def test_template():\n' + '\n'.join(f'    assert render_template_string("{{{{ var{i} }}}}") == "value"' for i in range(12))), ('tests/templates/page.txt', '{% autoescape false %}\n' + '{{ value }}\n' * 20 + '{% endautoescape %}')]:
                self.assertIsNone(repo_checks.file_issue(gate, path, body), path)
            for path, body in [('src/types.ts', 'const value = "<Name>";\n' * 20), ('tests/templates/page.txt', '{{ value }}\n' * 20), ('tests/test_templating.py', '# {{ value }}\n' * 20), ('.github/workflows/ci.yml', '# ${{ needs.build.output }}\n' * 20)]:
                self.assertIn('placeholder', repo_checks.file_issue(gate, path, body), path)
        for imported, target in [('./types.js', 'src/types.ts'), ('./types.js', 'src/types.tsx'), ('./types.mjs', 'src/types.mts'), ('./types.cjs', 'src/types.cts')]:
            missing = repo_checks.key_omissions({'files': [{'path': target}]}, {'src/main.ts': (f'import type {{ Name }} from "{imported}";', {})}, {target: 'placeholder:8'}, {target: 100})
            self.assertEqual([x['path'] for x in missing], [target])

    def test_dependency_grammar_does_not_include_runtime_or_business_settings(self):
        self.assertIsNone(self.reason('Set minimum Go version', 'go.mod', 'go 1.20', 'go 1.21'))
        self.assertIsNone(self.reason('Update compiler', 'go.mod', 'toolchain go1.20.0', 'toolchain go1.21.0'))
        self.assertEqual(self.reason('Update dependency', 'go.mod', 'require example.org/lib v1.0.0', 'require example.org/lib v1.1.0'), 'release_or_bump_only')
        block = '@@ -5,3 +5,3 @@\n require (\n- example.org/lib v1.0.0\n+ example.org/lib v1.1.0\n )\n'
        self.assertTrue(pr_checks._mechanical_version_diff('go.mod', block))
        self.assertIsNone(self.reason('Update dependency', 'go.mod', 'example.org/lib v1.0.0', 'example.org/lib v1.1.0'))
        self.assertEqual(self.reason('Update dependency', 'requirements.txt', 'requests==2.31.0', 'requests==2.32.0'), 'release_or_bump_only')
        for before, after in [('python>=3.10', 'python>=3.11'),
                              ('python_version>=3.10', 'python_version>=3.11'),
                              ('pkg==1.0.0; python_version >= "3.10"', 'pkg==1.1.0; python_version >= "3.10"'),
                              ('pkg @ https://example.org/1.0.0', 'pkg @ https://example.org/1.1.0')]:
            self.assertIsNone(self.reason('Update requirements', 'requirements.txt', before, after))
        for path, header in [('Cargo.toml', '[dependencies]'), ('pyproject.toml', '[tool.poetry.dependencies]')]:
            positive = '@@ -1,2 +1,2 @@\n ' + header + '\n-pkg = "1.0.0"\n+pkg = "1.1.0"\n'
            self.assertTrue(pr_checks._mechanical_version_diff(path, positive))
            business = '@@ -1,3 +1,3 @@\n ' + header + '\n [tool.business]\n-pkg = "1.0.0"\n+pkg = "1.1.0"\n'
            self.assertFalse(pr_checks._mechanical_version_diff(path, business))
            new_hunk = positive + '@@ -20 +20 @@\n-business = "1.0.0"\n+business = "1.1.0"\n'
            self.assertFalse(pr_checks._mechanical_version_diff(path, new_hunk))

    def test_prose_rule_does_not_consume_document_code_or_configuration(self):
        for path, before, after in [('README.md', '    assert allow', '    assert allot'),
                                    ('README.md', 'assert allow', 'assert allot'),
                                    ('_typos.toml', 'allow = "allow"', 'allow = "allot"'),
                                    ('docs/config.toml', 'allow = "allow"', 'allow = "allot"')]:
            self.assertIsNone(self.reason('fix typo', path, before, after))
        fenced = '@@ -1,4 +1,4 @@\n ```python\n-allow\n+allot\n ```\n'
        self.assertFalse(pr_checks._is_prose_typo_diff('README.md', fenced))
        self.assertEqual(self.reason('fix typo', 'README.md', 'Spelling commnt corrected.', 'Spelling comment corrected.'), 'trivial_typo_or_comment')
        self.assertTrue(pr_checks._spelling_only('a' * 100000 + 'z', 'a' * 100000))
        self.assertFalse(pr_checks._spelling_only('a' * 100000 + 'zz', 'a' * 100000))

    def test_only_complete_comment_templates_are_empty_discussion(self):
        for body in ['<!-- template -->', '<!-- first -->\n\n<!-- second -->', '<!-- first --><!-- second -->']:
            self.assertFalse(pr_checks._has_discussion_text(body))
        for body in ['<!-- template -->\nFixes CVE-2025-12345 by validating input.',
                     '<!-- prompt -->\nAdded a null check.\n<!-- checklist -->',
                     '```html\n<!-- example -->\n```', '    <!-- code example -->',
                     '`<!-- code example -->`', '<!-- incomplete template']:
            self.assertTrue(pr_checks._has_discussion_text(body))

    def test_existing_same_cve_link_is_layout_only_for_project_release(self):
        old = '* Backported a fix for CVE-2024-47764'
        linked = '* Backported a fix for [CVE-2024-47764](https://nvd.nist.gov/vuln/detail/CVE-2024-47764)'
        change = diff(old, linked)
        self.assertTrue(pr_checks._release_note_diff('History.md', change, project_release=True))
        self.assertFalse(pr_checks._release_note_diff('History.md', change))
        for after in [linked.replace('CVE-2024-47764', 'CVE-2024-47765'),
                      linked.replace('nvd.nist.gov', 'example.org'),
                      linked + ' by adding an input bound check.',
                      linked.replace('Backported', 'Implemented')]:
            self.assertFalse(pr_checks._release_note_diff('History.md', diff(old, after), project_release=True))
        self.assertFalse(pr_checks._release_note_diff('History.md', diff('* Previous release.', linked), project_release=True))
