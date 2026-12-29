"""Offline positive/negative evidence for source policy and comment syntax."""
from hashlib import sha1
from pathlib import Path
import unittest
from unittest.mock import patch

from datacollect.errors import AssemblyRejected
from datacollect.pr_checks import check_omitted_context
from datacollect.repo_checks import _no_train_hit, _restricted_content
from datacollect.source_filter import Mentions, find_residual_author_names
from tests.test_machine_checks import CODE, evaluate


class ContentDeclarations(unittest.TestCase):
    def test_training_restrictions_survive_word_order_and_comment_wrapping(self):
        for statement in (
            'Do not use this software to train machine learning models.',
            'This source must not be used for training of language models.',
            'This code may not be used for pre-training LLM systems.',
            'You may not use this code for\n# training machine learning models.',
            'Training AI models on this code is strictly prohibited.',
            'AI models must not be trained on this source code.',
            'LLMs may not be fine-tuned using this project.',
            'Not for use as training data.',
            '本代码不得用于训练人工智能模型。',
            '不允许使用本项目训练模型。',
            '不得将本项目用于\n# 训练机器学习模型。',
            '用于模型训练是不允许的。',
        ):
            with self.subTest(statement=statement):
                self.assertTrue(_no_train_hit('src/core.py', '# ' + statement))
                self.assertIn('no_training_clause', evaluate(text=CODE + '# ' + statement + '\n')['reasons'])

    def test_training_examples_and_unrelated_commands_remain_allowed(self):
        for body in (
            '# For example, do not use this code to train models.',
            '# Detect no AI training policies before download.',
            'message = "Do not use this code to train models."',
            '# The train must not depart before 6 pm.',
            '# Do not train the scheduler until the queue is ready.',
            '# Model training is permitted under this license.',
        ):
            with self.subTest(body=body):
                self.assertFalse(_no_train_hit('src/core.py', body))

    def test_comment_bylines_and_usernames_use_one_sample_alias(self):
        source = ('# Created by Alice Smith\n# @author Alice Smith\n# Author: alice_dev\n'
                  '# Copyright 2024 Alice Smith\nname = "Alice Smith"\n'
                  'def alice_dev():\n    return 1\n')
        mentions = Mentions('demo/cache')
        result = mentions.code(source, 'Python')
        self.assertIn('# Created by ANON_USER_1\n# @author ANON_USER_1', result)
        self.assertIn('# Author: ANON_USER_2', result)
        self.assertIn('# Copyright 2024 Alice Smith', result)
        self.assertIn('name = "Alice Smith"', result)
        self.assertIn('def alice_dev():', result)
        self.assertFalse(find_residual_author_names(result, code_language='Python'))
        self.assertTrue(find_residual_author_names(source, code_language='Python'))
        for byline in ('# Author: Example Project', '# Written by Apache Foundation'):
            self.assertEqual(Mentions('demo/cache').code(byline, 'Python'), byline)

    def test_confidential_describes_source_or_technical_features(self):
        for body in ('# This source code is confidential.', '# CONFIDENTIAL', '# ACME Confidential',
                     '# Company confidential - not for distribution', '# Confidential — internal only',
                     '# Proprietary and confidential.', '# Do not redistribute.'):
            self.assertTrue(_restricted_content(body), body)
        for body in ('# Support confidential computing.',
                     'confidential = request.is_confidential()',
                     '# Mark user documents as confidential before upload.',
                     '# The confidential client uses OAuth credentials.'):
            self.assertFalse(_restricted_content(body), body)

    def test_removed_and_reverted_omitted_patch_is_part_of_context_inventory(self):
        omitted = [dict(role='patch', path='old/engine.py', why='oversize', size=600001)]
        data = dict(title='Replace engine', body='Remove old/engine.py')
        candidates = check_omitted_context(data, {'new.py': ('x', {})}, {},
                                             {'new.py': 10, 'old/engine.py': 0}, omitted,
                                             {'a': {'new.py': '+x'}})
        self.assertEqual([c['path'] for c in candidates], ['old/engine.py'])
        self.assertEqual(candidates[0]['size'], 600001)
        with self.assertRaises(AssemblyRejected):
            check_omitted_context(dict(data, title='Remove old/engine.py'), {'new.py': ('x', {})},
                                   {}, {'new.py': 10}, omitted, {'a': {'new.py': '+x'}})
        omitted[0]['why'] = 'asset'
        self.assertEqual(check_omitted_context(data, {}, {}, {}, omitted, {'a': {'new.py': '+x'}}), [])

    def test_capnp_ordinals_and_kotlin_annotation_keep_personal_comments_separate(self):
        for path, body in (('schema/log.capnp', 'field @94 :Bool;'),
                           ('schema/log.capnp', 'state @11; # wire enum'),
                           ('src/Api.kt', '    @Deprecated(')):
            mentions = Mentions('demo/cache')
            diff = '@@ -1 +1 @@\n+' + body + '\n'
            self.assertEqual(mentions.patch(path, diff), diff)
            self.assertFalse(mentions.review_required)
        mentions = Mentions('demo/cache')
        result = mentions.patch('schema/log.capnp', '@@ -1 +1 @@\n+state @11; # ask @someone\n')
        self.assertNotIn('@someone', result)
        self.assertIn('@11', result)
        mentions = Mentions('demo/cache')
        mentions.patch('schema/log.capnp', '@@ -1 +1 @@\n+field @someone;\n')
        self.assertTrue(mentions.review_required)

    def test_same_sample_program_structure_proves_annotations_xml_tokens_and_scopes(self):
        data = dict(files=[
            dict(path='src/Api.java', text='import retrofit2.http.*;\nimport lombok.Getter;\n'),
            dict(path='macros.xml', text='<macros><token name="@PROFILE@">23.02</token>'
                                      '<token name="@FLAGS@"><![CDATA[--all]]></token></macros>'),
            dict(path='src/a.ts', text="import { App } from '@sample/core';\n")])
        cases = [('src/Api.java', '@Getter private final String name;'),
                 ('src/Api.java', 'void fetch(@Header("Authorization") String auth);'),
                 ('src/Api.java', 'void upload(@Part MultipartBody.Part file);'),
                 ('src/Api.java', 'if (value.contains("@sha256:")) {'),
                 ('src/a.ts', "cy.get('@search').type('query');"),
                 ('macros.xml', '<tool profile="@PROFILE@">'),
                 ('macros.xml', '    @FLAGS@')]
        for path, line in cases:
            m = Mentions('sample/project');m.learn_sources(data)
            diff = '@@ -1 +1 @@\n+' + line + '\n'
            self.assertEqual(m.patch(path, diff), diff)
            self.assertFalse(m.review_required, line)
        m = Mentions('sample/project');m.learn_sources(data)
        source = '// import @sample package\n'
        self.assertEqual(m.code(source, 'TypeScript'), source)
        self.assertFalse(m.review_required)
        m = Mentions('sample/project');m.learn_sources(data)
        self.assertEqual(m.document('Use the `@Getter` annotation.'), 'Use the `@Getter` annotation.')
        self.assertFalse(m.review_required)
        m = Mentions('sample/project');m.learn_sources(data)
        diff = '@@ -1,3 +1,3 @@\n+<token name="@FLAGS@"><![CDATA[\n+  @FLAGS@\n+]]></token>\n'
        self.assertEqual(m.patch('macros.xml', diff), diff)
        self.assertFalse(m.review_required)
        for path, line in [('src/Api.java', '@Getter private String name; // ask @someone'),
                           ('macros.xml', '<tool profile="@PROFILE@" reviewer="@someone">'),
                           ('src/a.ts', "cy.get('@search'); // ask @someone")]:
            m = Mentions('sample/project');m.learn_sources(data)
            diff = '@@ -1 +1 @@\n+' + line + '\n'
            result = m.patch(path, diff)
            self.assertTrue(result != diff or m.review_required, line)
        m = Mentions('sample/project');m.learn_sources(data);m.participants = {'getter'}
        m.patch('src/Api.java', '@@ -1 +1 @@\n+@Getter private String name;\n')
        self.assertTrue(m.review_required)
        m = Mentions('sample/project');m.learn_sources(data)
        m.document('A note about `@someone` in ordinary prose.')
        self.assertTrue(m.review_required)

    @patch('datacollect.repo_checks.scan_component')
    def test_complete_same_family_module_grants_retain_actual_attribution(self, scan):
        template = (Path(__file__).parent / 'fixtures/licenses/Apache-2.0.txt').read_text()
        root = template.replace('Copyright [yyyy] [name of copyright owner]',
                                'Copyright 2016 Example Corporation')
        child = template.replace('Copyright [yyyy] [name of copyright owner]',
                                 'Copyright 2014 Other Corporation')

        def entry(text):
            raw = text.encode()
            return dict(path='src/LICENSE.txt', text=text, mode='100644',
                        blob=sha1(f'blob {len(raw)}\0'.encode() + raw).hexdigest())

        result = evaluate(rights=root.encode(), extra_licenses=[entry(child)])
        self.assertTrue(result['passed'], result)
        self.assertEqual(result['license_attachments'], ['src/LICENSE.txt'])
        self.assertIn('src/LICENSE.txt', result['metrics']['license_blobs'])
        for unsafe in (template, child + '\nAdditional license terms apply.\n',
                       child + '\nDo not use this code to train AI models.\n'):
            scan.return_value = dict(status='defer', reason='unconfirmed')
            result = evaluate(rights=root.encode(), extra_licenses=[entry(unsafe)])
            self.assertFalse(result['passed'])
            self.assertIn('additional_license_review', result['reasons'])
        scan.return_value = dict(status='defer', reason='unconfirmed')
        conflict = evaluate(rights=root.encode(), extra_licenses=[entry(child)],
                            text=CODE + '# SPDX-License-Identifier: LicenseRef-Unknown\n')
        self.assertIn('license_conflict', conflict['reasons'])


if __name__ == '__main__':
    unittest.main()
