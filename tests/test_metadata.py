"""Decoded metadata/privacy checks; all fixtures stay in temporary files."""
import json
from pathlib import Path
import tempfile
import unittest

from datacollect.preview import sample, validate_sample, readback


class MetadataTests(unittest.TestCase):
    def fixture(self):
        return sample(dict(item_id=1, channel='GitHub', project='org/project', domain='Test',
                           primary_language='Python', token_count=32768, type='Code',
                           url='https://example.org/source'), '# complete source\n')

    def test_strict_boolean_date_and_optional_types(self):
        for field, value in [('is_truncated', 0), ('vuln_related', 0), ('author', 3),
                             ('public_date', '2024-02-30'), ('public_date', '20240501')]:
            with self.subTest(field=field, value=value):
                obj=self.fixture(); obj['meta'][field]=value
                with self.assertRaises(ValueError): validate_sample(obj)
        obj=self.fixture(); obj['meta']['cleaning_status']['deduplicated']=0
        with self.assertRaises(ValueError): validate_sample(obj)
        obj=self.fixture();obj['meta'].update(public_date='2024-05-01',author='Organization',vuln_related=False)
        self.assertIs(validate_sample(obj),obj)

    def test_all_strings_checked_including_url(self):
        for value in ['phone: 13800138000', 'social_account: @alice_dev',
                      'https://example.org/?email=person@example.org']:
            for field in ['text','url','author']:
                with self.subTest(field=field,value=value):
                    obj=self.fixture()
                    (obj if field=='text' else obj['meta'])[field]=value
                    with self.assertRaises(ValueError): validate_sample(obj)

    def test_readback_rejects_non_boolean_even_when_python_equal(self):
        obj=self.fixture();obj['meta']['cleaning_status']['format_normalized']=1
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/'data.jsonl';path.write_text(json.dumps(obj)+'\n')
            with self.assertRaisesRegex(ValueError,'line 1'): readback(path,None)

    def test_unverified_optional_database_values_stay_unknown(self):
        obj=sample(dict(item_id=1,channel='GitHub',project='org/project',domain='Test',
                        primary_language='Python',token_count=32768,type='Code',url='https://example.org',
                        public_date='2024-05-01',author='Organization',vuln_related=False),'text')
        self.assertIsNone(obj['meta']['author'])
        self.assertIsNone(obj['meta']['public_date'])
        self.assertIsNone(obj['meta']['vuln_related'])
