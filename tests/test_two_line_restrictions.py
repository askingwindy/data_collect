"""A2. Check both rendered originals and rights evidence."""
import unittest

from datacollect import pr_checks, repo_checks
from tests.test_machine_checks import CODE, DOC, evaluate, material


class RestrictionContext(unittest.TestCase):
    def test_training_conditions_do_not_hide_rights(self):
        for kind in ('repo', 'pr'):
            for comment in ('If there is no training data, we cannot train the model.',
                            'Cannot train model when training data is empty.',
                            'Cannot train model without labels.'):
                body = '# ' + comment + '\n' + CODE
                self.assertTrue(evaluate(kind=kind, text=body)['passed'], (kind, comment))
                result = evaluate(kind=kind, text=body + '# Do not use this code to train LLMs.\n')
                self.assertIn('no_training_clause', result['reasons'])

    def test_readme_context_and_legal_sections(self):
        description = ('Supports proprietary formats. Compatible with proprietary tools.\n'
                       'An alternative to confidential SaaS, not a non-free SaaS.\n')
        self.assertTrue(evaluate(key='README.md', text=DOC + description)['passed'])
        for rules in (repo_checks, pr_checks):
            self.assertFalse(rules._restricted_declaration('README.md', description))
            self.assertFalse(rules.content_reason('README.md', 'Compatible with proprietary SDKs.'))
            for suffix in ('This code is proprietary.', 'Non-commercial use only.',
                           '## Terms\n### Usage\n' + description):
                self.assertTrue(rules._restricted_declaration('README.md', description + suffix))
            for path in ('LICENSE', 'COPYING', 'NOTICE.txt'):
                self.assertTrue(rules._restricted_declaration(path, description))
                self.assertTrue(rules._no_train_hit(path, 'No training data.'))
            self.assertTrue(rules._no_train_hit('README.md', '## License\nNo training data.'))
            self.assertTrue(rules._restricted_declaration('source.py', '# Proprietary\n' + CODE))

    def test_pr_patch_and_review_only_declarations(self):
        commits = material('pr')['commits']
        commits[0]['patches'][0]['diff'] = '@@ -1 +1 @@\n-print(0)\n+# Cannot train model without labels.\n'
        review = dict(body='Please check', author='test', path='README.md',
                      created_at='2020-01-01', originalCommit=None,
                      diff_hunk='@@ -4 +5 @@\n+Compatible with proprietary tools.\n')
        args = dict(kind='pr', commits=commits, review_comments=[review])
        self.assertTrue(evaluate(**args)['passed'])
        review['diff_hunk'] += '+## Legal\n+Non-commercial use only.\n'
        commits[0]['patches'][0]['diff'] += '+# No AI training.\n'
        self.assertTrue({'no_training_clause', 'restricted_or_prohibited'} <= set(evaluate(**args)['reasons']))

    def test_repo_labels_cannot_suppress_another_hit(self):
        labels = 'keywords = ["keylogger", "online casino"]\n'
        self.assertTrue(evaluate(key='tests/classifier.py', text=CODE + labels)['passed'])
        for path, body in (('src/main.py', labels), ('tests/classifier.py', labels + '# keylogger\n'),
                           ('rules/test.py', 'payload = "deploy a keylogger"\n')):
            self.assertIn('restricted_or_prohibited', evaluate(key=path, text=CODE + body)['reasons'])
