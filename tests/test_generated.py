"""Translation state is generated only when the complete record supplies evidence."""
import json
import unittest

from datacollect.repo_checks import generated_header
from datacollect.repo_checks import content_reason


class TranslationCacheTests(unittest.TestCase):
    path = 'docs/mpress/translation/state/de/guide/start.json'

    def setUp(self):
        self.state = dict(sourceHash='a'*64, targetHash='b'*64, status='protected', sourcePreview='Example')
        self.machine = dict(self.state, status='machine-translated', machineHash='c'*64, machineText='Beispiel',
                            provider='fixture', model='fixture', promptVersion='fixture', updatedAt='2026-01-01')
        self.document = dict(schemaVersion=2, extractor='markdown-blocks-v2', pageKey='start',
                             sourceFile='guide/start.md', sourceLanguage='en', targetLanguage='de',
                             segments=dict(one=self.machine, two=self.state))

    def test_only_recognized_state_path_matches(self):
        text = json.dumps(self.document)
        self.assertEqual(content_reason(self.path, text), 'generated')
        for path in ('docs/de/guide/start.json', 'translation/state/fr/guide/start.json',
                     'translation/state/de/guide/other.json', 'translation/state/de/guide/start.md'):
            self.assertIsNone(generated_header(path, text))
        self.assertIsNone(generated_header(self.path, text[:-1]))

    def test_keep_handwritten_translations_and_incomplete_state(self):
        for change in (
                dict(segments={}), dict(segments=dict(one=self.state)),
                dict(segments=dict(one=self.machine, two=dict(self.state, translation='manually translated'))),
                dict(segments=dict(one=self.machine, two=dict(self.state, machineText='partial'))),
                dict(segments=dict(one=self.machine, two={'sourceHash': 'invalid'})),
                dict(segments=dict(one=dict(self.machine, machineHash=''))),
                dict(segments=dict(one=dict(self.machine, provider=None))),
                dict(translation='manually maintained'), dict(sourceFile='other.md'), dict(extractor='editor'),
                dict(migration={'translation': 'manually maintained'})):
            with self.subTest(change=change):
                self.assertIsNone(generated_header(self.path, json.dumps(dict(self.document, **change))))
        self.assertIsNone(generated_header(self.path, '{"title":"Hallo","body":"Unverändert."}'))
