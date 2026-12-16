import tempfile
import unittest
from pathlib import Path

from datacollect.store import ROOT,WORK
from datacollect.text import clean
from scripts.net_rights import license_types,observe,scoped_rights


class NetRightsTests(unittest.TestCase):
    def setUp(self):
        folder=WORK/'net/rights/tests';folder.mkdir(parents=True,exist_ok=True)
        self.temporary=tempfile.TemporaryDirectory(dir=folder)
        self.base=Path(self.temporary.name)
        self.addCleanup(self.temporary.cleanup)

    def test_unrelated_nested_licenses_never_apply_to_whole_package(self):
        records=[dict(native_path=p,exists=True,text_types=['MIT-style']) for p in (
            'package/LICENSE','package/src/LICENSE','package/src/sub/LICENSE','package/vendor/other/LICENSE')]
        scoped,unrelated=scoped_rights('debian','package/src/sub/native.py',records)
        scopes={r['native_path']:r['scope'] for r in scoped}
        self.assertEqual(scopes['package/LICENSE'],'archive_root_or_top_directory_candidate')
        self.assertEqual(scopes['package/src/sub/LICENSE'],'ancestor_module_candidate')
        self.assertEqual(scopes['package/src/LICENSE'],'farther_ancestor_not_assumed_applicable')
        self.assertEqual(unrelated,['package/vendor/other/LICENSE'])
        scoped,_=scoped_rights('maven','org/example/Main.java',[dict(native_path='META-INF/LICENSE',exists=True,text_types=['Apache-2.0'])])
        self.assertEqual(scoped[0]['scope'],'archive_META-INF_declaration_pending_applicability')

    def fixture(self,final=None):
        raw=b'# Copyright contact: owner@example.org\r\nvalue = "user@example.org"\r\n'
        normalized=clean(raw)[0]
        (self.base/'raw.txt').write_bytes(raw)
        (self.base/'body.clean.txt').write_text(normalized if final is None else final)
        return dict(channel='pypi',project='test-project',upstream='github.com/org/test-project',path='pkg/native.py',
                    raw_path=(self.base/'raw.txt').relative_to(ROOT).as_posix(),
                    clean_path=(self.base/'body.clean.txt').relative_to(ROOT).as_posix(),tokens='40000',raw_bytes=str(len(raw)),license='MIT',url='https://example.org/source')

    def test_declared_attribution_and_string_changes_are_observations_not_passes(self):
        row=observe(self.fixture(),[],[],ROOT)
        self.assertEqual(row['observation_status'],'observed')
        self.assertFalse(row['normalized_raw_exactly_equals_clean'])
        self.assertTrue(row['clean_replay_exactly_equals_final'])
        self.assertTrue(row['changes_touch_declaration_line'])
        self.assertTrue(row['changes_touch_string'])
        self.assertFalse(row['remaining_contact_markers_present'])
        self.assertFalse(row['standalone_license_text_available'])
        self.assertEqual(row['review_status'],'pending_no_automatic_pass')
        self.assertNotIn('owner@example.org',str(row))
        self.assertNotIn('user@example.org',str(row))

    def test_residual_contact_and_replay_mismatch_remain_visible(self):
        item=self.fixture(final='# Copyright contact: owner@example.org\nvalue = "user@example.org"\n')
        row=observe(item,[],[],ROOT)
        self.assertTrue(row['normalized_raw_exactly_equals_clean'])
        self.assertFalse(row['clean_replay_exactly_equals_final'])
        self.assertTrue(row['remaining_contact_markers_present'])
        self.assertIn('residual_contact_markers_require_review',row['doubts'])

    def test_license_types_distinguish_terms_from_just_copyright(self):
        self.assertIn('MIT-style',license_types('Permission is hereby granted, free of charge'))
        self.assertIn('restrictive_terms_present',license_types('Non-commercial use only. No redistribution'))
        self.assertEqual(license_types('Copyright a project. All rights reserved.'),['copyright_or_notice_only'])


if __name__=='__main__':
    unittest.main()
