import csv
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from scripts.field_rights import materials_for,classify,member_name,full_license,resolve_notice,run

BSD=b"""Copyright (c) Test Authors
Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:
The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.
THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
"""
class RightsTests(unittest.TestCase):
    def test_missing_source_url_cannot_be_ready_or_destroy_past_review(self):
        with tempfile.TemporaryDirectory() as root:
            folder = Path(root)
            plan = folder/'plan.json'
            row = dict(record=1, project='example', path='test.c', clean_path='text.txt',
                       tokens=33000, archive_url='fixture', archive_path=str(plan), source_url=None)
            plan.write_text(json.dumps([row]))
            with patch('builtins.print'):
                run(plan, folder)
            with (folder/'rights.csv').open() as handle:
                result = next(csv.DictReader(handle))
            self.assertEqual(result['rights'], 'hold')
            self.assertIn('missing source URL', result['reason'])
            with self.assertRaisesRegex(ValueError, 'Previous rights evidence'):
                run(plan, folder)

    def test_sibling_does_not_grant_rights(self):
        entries={'repo/LICENSE':BSD,'repo/sub/LICENSE':BSD,'repo/other/LICENSE':b'private','repo/sub/code.py':b'x'}
        self.assertEqual([n for n,_ in materials_for(entries,'repo/sub/code.py')],['repo/LICENSE','repo/sub/LICENSE'])
    def test_unresolved_placeholder_held_even_with_copyright(self):
        self.assertEqual(classify(b'Copyright Correct',b'Copyright Correct',b'Copyright Correct',[('LICENSE',BSD),('NOTICE',b'Copyright ${holder}')])[0],'hold')
    def test_unrelated_license_does_not_satisfy_target(self):
        self.assertEqual(classify(b'x',b'x',b'x',[('LICENSE',BSD)],required_families=['Apache-2.0'])[0],'hold')
    def test_notice_resolution_requires_real_properties(self):
        resolution={'variables':{'holder':{'property':'holder','value':'A'}}}
        with self.assertRaises(ValueError):resolve_notice(b'Copyright ${holder}',resolution,b'<holder>B</holder>',b'Copyright A')
        with self.assertRaises(ValueError):resolve_notice(b'Copyright ${holder}',resolution,b'<holder>A</holder>',b'Copyright B')
        self.assertEqual(resolve_notice(b'Copyright ${holder}',resolution,b'<holder>A</holder>',b'Copyright A'),'Copyright A')
    def test_truncated_license_not_full(self):
        self.assertFalse(full_license(b'Permission is hereby granted, free of charge'))
    def test_nested_meta_inf_does_not_apply(self):
        self.assertEqual(materials_for({'repo/other/src/META-INF/LICENSE':BSD},'repo/module/code.java'),[])
    def test_modified_notice_is_held(self):
        self.assertEqual(classify(b'copyright A',b'copyright ANON',b'copyright A',[('LICENSE',BSD)])[0],'hold')
    def test_missing_full_text_is_held(self):
        self.assertEqual(classify(b'x',b'x',b'x',[('NOTICE',b'Apache project')])[0],'hold')
    def test_source_mismatch_is_held(self):
        self.assertEqual(classify(b'x',b'x',b'y',[('LICENSE',BSD)])[0],'hold')
    def test_original_equal_with_full_terms_is_ready(self):
        self.assertEqual(classify(b'x',b'x',b'x',[('LICENSE',BSD)])[0],'ready')
    def test_ambiguous_source_raises(self):
        with self.assertRaises(ValueError):member_name({'a/f':b'x','b/f':b'x'},'f',True)
    def test_contact_in_attachment_is_held(self):
        self.assertEqual(classify(b'x',b'x',b'x',[('LICENSE',BSD+b'\nA <person@example.org>')])[0],'hold')

if __name__=='__main__':unittest.main()
