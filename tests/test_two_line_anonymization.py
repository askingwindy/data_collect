"""Assembly masks contacts using the context of each source part."""
import unittest

from tests.assembly_fixtures import material
from tests.test_assembly import render


class StructuredAnonymization(unittest.TestCase):
    def test_repository_uses_each_file_language_and_output_lines(self):
        data = material(text='# contact: author@example.org\nprint(1)\n')
        data['files'].append(dict(path='other.js', text='// Contact author@example.org\n'))
        text, note = render(data)
        events = note['anonymization_events']
        self.assertEqual([e['context'] for e in events], ['comment', 'comment'])
        self.assertFalse(note['semantic_change_review_required'])
        self.assertEqual(note['anonymized_unique_values'], {'email': 1})
        self.assertTrue(all('ANON_EMAIL_1' in text.splitlines()[e['line'] - 1] for e in events))

    def test_prose_is_safe_but_embedded_code_is_not(self):
        data = material('pr')
        data['body'] = 'Please contact engineer@example.org about the change.'
        final, note = render(data)
        self.assertNotIn('engineer@example.org', final)
        self.assertEqual([e['context'] for e in note['anonymization_events']], ['prose'])
        self.assertFalse(note['semantic_change_review_required'])
        data['body'] += '\n\n```python\nx = "engineer@example.org"\n```'
        _, note = render(data)
        self.assertTrue(note['semantic_change_review_required'])

    def test_code_string_patch_and_copyright_require_review(self):
        for body, context in [
            ('value = "author@example.org"\n', 'string'),
            ('# Copyright author@example.org\nprint(1)\n', 'uncertain'),
        ]:
            with self.subTest(context=context):
                _, note = render(material(text=body))
                self.assertEqual(note['anonymization_events'][0]['context'], context)
                self.assertTrue(note['semantic_change_review_required'])
        data = material('pr')
        data['commits'][0]['patches'][0]['diff'] += '+value = "author@example.org"\n'
        _, note = render(data)
        self.assertEqual(note['anonymization_events'][0]['context'], 'uncertain')
        self.assertTrue(note['semantic_change_review_required'])
