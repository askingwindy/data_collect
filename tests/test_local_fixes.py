"""Small reproductions of the fifteen-issue review; never collect real sources."""
from collections import Counter
from hashlib import sha256
import json
import os
from pathlib import Path
import random
import tempfile
import unittest
from unittest.mock import Mock, patch

from datacollect import dedup
from datacollect.assembly import build
from datacollect.machine_checks import _dual_license, _conflicting_terms, _family
from datacollect.objects import Objects, content_md5
from datacollect.pipeline import _process, fetch
from datacollect.github_native import candidate
from datacollect.resources import ResourceLimitError
from datacollect.signature_index import stage
from datacollect.source_filter import Mentions
from datacollect.signatures import overlap, words, SIGNATURE_TAG
from datacollect.text import find_pii_candidates
from tests.assembly_fixtures import material, row_for
from tests.test_machine_checks import MIT, CODE, evaluate

LICENSES = Path(__file__).parent / 'fixtures' / 'licenses'


class LocalFixes(unittest.TestCase):
    def test_python_svg_font_face_patch_only_exempts_real_style_rules(self):
        svg = '<svg xmlns="http://www.w3.org/2000/svg"><style>\n    @font-face { font-family: "Demo"; }\n    @font-face { font-weight: bold; }</style></svg>\n'
        safe = 'EXPECTED_SVG = ' + repr(svg)
        checks = [(safe, False), ('EXPECTED_SVG = ' + repr(svg.replace('@font-face {', '@font-face-helper {')), True),
                  ('EXPECTED_SVG = ' + repr(svg.replace('<style>', '<text>')), True),
                  ('EXPECTED_SVG = ' + repr(svg.replace('</svg>', '<text>@actual_user</text></svg>')), True),
                  ('EXPECTED_SVG = ' + repr(svg.replace('</svg>', '<text>@font-face</text></svg>')), True),
                  ('EXPECTED_SVG = ' + repr(svg.replace('@font-face {', '/* @font-face { */')), True),
                  ('EXPECTED_SVG = ' + repr(svg.replace('@font-face {', 'content: "@font-face {";')), True),
                  ('EXPECTED_SVG = ' + repr(svg).rstrip("'"), True),
                  ('message = "Ask @font-face { for help"', True),
                  (safe + '; account = "@actual_user"', True),
                  (safe + '; account = "@font-face"', True)]
        for line, review in checks:
            with self.subTest(line=line):
                mentions = Mentions('demo/cache')
                diff = '@@ -1 +1 @@\n+' + line + '\n'
                self.assertEqual(mentions.patch('tests/test_console.py', diff), diff)
                self.assertEqual(mentions.review_required, review)

    def test_asset_path_stays_literal_and_private_omission_is_anonymous(self):
        data = material()
        data['files'].append(dict(path='ui/icons/icon-20@2x.png', size=100, why='asset'))
        body, note = build(row_for(data), json.dumps(data).encode())
        self.assertIn('ui/icons/icon-20@2x.png', note['assembly']['omitted_parts'])
        self.assertIn('email', find_pii_candidates('Contact a@2x.png for help'))
        data['files'][-1]['path'] = 'docs/author@example.org'
        body, note = build(row_for(data), json.dumps(data).encode())
        self.assertNotIn('author@example.org', body + json.dumps(note))
        self.assertIn('ANON_OMITTED_PATH_2', note['assembly']['omitted_parts'])
        self.assertEqual(note['anonymized_omitted_paths'][0]['source_file_index'], 2)
        # Non-required private file paths are omitted per-file and anonymized instead of killing the repo.
        data['files'][-1] = dict(path='src/author@example.org.py', text='print(2)\n')
        body, note = build(row_for(data), json.dumps(data).encode())
        self.assertNotIn('author@example.org', body + json.dumps(note))
        self.assertIn('ANON_OMITTED_PATH_2', note['assembly']['omitted_parts'])

    def test_pr_retained_budget_is_checked_before_object_read(self):
        row = dict(candidate('demo/cache', number=1), item_id=1,
                   raw_location='raw/1/1.bin', rights_location='rights/1/1.txt',
                   boundary_note='{}', expected_bytes=100)
        store = Mock()
        with patch.dict(os.environ, DATACOLLECT_PROCESS_MAX_BYTES='10'):
            with self.assertRaises(ResourceLimitError):
                fetch(store, row)
        store.objects.read.assert_not_called()

    def test_pr_fetched_budget_retains_evidence_and_skips_assembly(self):
        data = material('pr')
        raw = json.dumps(data).encode()
        row = dict(row_for(data), item_id=1, attempt_id=1)
        store = Mock()
        store.objects.put.side_effect = lambda key, data: key
        with patch.dict(os.environ, DATACOLLECT_PROCESS_MAX_BYTES='10'), \
                patch('datacollect.assembly.build') as assemble:
            with self.assertRaises(ResourceLimitError):
                _process(store, row, Mock(), lambda *a: (raw, b'rights',
                         dict(sha=data['sha'], license_path='LICENSE')), ())
        assemble.assert_not_called()
        self.assertEqual(row['_retained']['raw_location'], 'raw/1/1.bin')

    def test_new_complete_licenses_and_modified_terms(self):
        for family in ('BSD-2-Clause', 'ISC'):
            body = (LICENSES / (family + '.txt')).read_bytes()
            self.assertEqual(_family(body), family)
            self.assertTrue(evaluate(rights=body)['passed'])
            self.assertIsNone(_family(body + b' Additional fees apply.'))
            self.assertFalse(evaluate(rights=body + b' Additional fees apply.')['passed'])
        apache = (LICENSES / 'Apache-2.0.txt').read_text()
        grants = {'LICENSE-MIT': MIT.decode(), 'LICENSE-APACHE': apache}
        data = {'files': [dict(path='Cargo.toml', text='[package]\nlicense="MIT OR Apache-2.0"\n')]}
        self.assertTrue(_dual_license(data, grants))
        self.assertFalse(_dual_license({'files': []}, grants))
        self.assertFalse(_dual_license(data, dict(grants, **{'LICENSE-MIT': 'MIT'})))
        self.assertFalse(_conflicting_terms('# SPDX-License-Identifier: MIT OR Apache-2.0\n', 'Apache-2.0 OR MIT'))
        self.assertFalse(_conflicting_terms('# SPDX-License-Identifier: GPL-3.0 OR MIT\n', 'Apache-2.0 OR MIT'))
        self.assertFalse(_conflicting_terms('# SPDX-License-Identifier: GPL-3.0 AND MIT\n', 'Apache-2.0 OR MIT'))
        cargo = '[package]\nname="sample"\nlicense="MIT OR Apache-2.0"\n'
        options = dict(rights=MIT, witness='LICENSE-MIT',
                       extra_licenses=[dict(path='LICENSE-APACHE', text=apache)])
        result = evaluate(**options, extra_files=[dict(path='Cargo.toml', text=cargo, size=len(cargo))])
        self.assertTrue(result['passed'], result)
        self.assertEqual(result['license_family'], 'Apache-2.0 OR MIT')
        # Complete whitelisted MIT + Apache-2.0 additional license files auto-approve even without Cargo.toml.
        self.assertTrue(evaluate(**options)['passed'])
        self.assertIn('license_conflict', evaluate(**options, text=CODE+'# SPDX-License-Identifier: LicenseRef-Unknown\n',
                      extra_files=[dict(path='Cargo.toml', text=cargo, size=len(cargo))])['reasons'])
        self.assertFalse(evaluate(rights=b'Unknown root terms',
                         extra_licenses=[dict(path=k, text=v) for k, v in grants.items()],
                         extra_files=[dict(path='Cargo.toml', text=cargo, size=len(cargo))])['passed'])

    def test_exact_overlap_matches_tuple_oracle_with_unicode_and_short_inputs(self):
        rng = random.Random(17)
        for size in (0, 1, 4, 5, 6, 100, 1000):
            a = ' '.join(rng.choices(['alpha', 'β', '汉字', 'A', 'x_1', '42'], k=size))
            b = a[:len(a)//2] + ' suffix with more Unicode 词语'
            aa, bb = words(a), words(b)
            left = {tuple(aa[i:i+5]) for i in range(len(aa)-4)}
            right = {tuple(bb[i:i+5]) for i in range(len(bb)-4)}
            result = overlap(a, b)
            self.assertEqual((result['left'], result['right'], result['shared']),
                             (len(left), len(right), len(left & right)))

    def test_201_siblings_and_one_external_produce_only_201_pairs(self):
        sources = {n: [dict(kind='pr', project='org/repo', native_key=f'pull/{n}')]
                   for n in range(1, 202)}
        sources[202] = [dict(kind='repo', project='other/repo', native_key='repo')]
        with patch.object(dedup, '_sources', return_value=sources):
            pairs, hot = dedup.source_groups(Mock(), [('logic_band_00.bin', 0, list(sources))], set(sources))
        self.assertFalse(hot)
        self.assertEqual(set(pairs), {(n, 202) for n in range(1, 202)})
        with tempfile.TemporaryDirectory() as tmp, patch.object(dedup, '_sources', return_value=sources):
            state, pairs, hot = stage(Path(tmp), [(n, (SIGNATURE_TAG + bytes(112))) for n in sources], bytes([255])*26, 1,
                                     resolve_groups=lambda g, f: dedup.source_groups(Mock(), g, f))
        self.assertEqual(len(pairs), 201)
        self.assertFalse(hot)
        self.assertEqual(pairs[1,202], dict(logic=14, skel=0, frag=0))

    def test_multipart_checks_each_part_and_aborts_failed_upload(self):
        with tempfile.TemporaryDirectory() as tmp, patch('datacollect.objects.MULTIPART_BYTES', 4):
            path = Path(tmp) / 'index.bin'
            path.write_bytes(b'abcdefghij')
            bucket = Mock()
            bucket.init_multipart_upload.return_value.upload_id = 'fixture'
            bucket.upload_part.return_value.etag = 'part'
            objects = Objects(tmp, bucket, 'corpus')
            headers = {'x-oss-forbid-overwrite': 'true'}
            objects._upload_file('part.jsonl', path, headers)
            self.assertEqual(bucket.upload_part.call_count, 3)
            for call in bucket.upload_part.call_args_list:
                self.assertEqual(call.kwargs['headers']['Content-MD5'], content_md5(call.args[3]))
            self.assertEqual(bucket.complete_multipart_upload.call_args.kwargs['headers'], headers)
            bucket.upload_part.side_effect = OSError('connection lost')
            with self.assertRaises(OSError):
                objects._upload_file('part.jsonl', path, headers)
            bucket.abort_multipart_upload.assert_called_once()
