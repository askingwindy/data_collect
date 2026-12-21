"""Local directory fixtures. No remote listing or source collection."""
import csv
import io
import json
import lzma
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from scripts import catalog_projects as catalogs
from scripts.supply_feeder import Catalogs


class CatalogProjects(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.formula = self.root / 'formula.json'
        self.debian = self.root / 'Sources.xz'
        self.debian.write_bytes(lzma.compress((
            'Package: engine\nHomepage: https://github.com/Org/Engine.git/\n'
            f'Checksums-Sha256:\n {"a"*64} 4000000 engine.orig.tar.xz\n'
            'Package-List:\n engine deb database optional arch=any\n').encode()))

    def test_homebrew_supplies_only_upstream_projects_and_hints(self):
        self.formula.write_text(json.dumps([
            dict(homepage='https://github.com/Org/Frontend.git/', desc='Compiler for new language',
                 urls={'stable': {'url': 'https://github.com/Other/Dist.git'}}, license='MIT'),
            dict(homepage='https://example.org/', desc='Fast database engine', license='GPL-3.0-only',
                 urls={'stable': {'url': 'https://github.com/Org/Storage/archive/refs/tags/v1.2.3.tar.gz'}}),
            dict(urls={'stable': {'url': 'https://github.com/Org/Runtime.git'}}),
            dict(urls={'stable': {'url': 'https://github.com/Org/Lib/archive/abc.zip'}}, desc='A library'),
        ]))
        rows, errors = catalogs.load_catalogs([self.formula])
        self.assertEqual(errors, [])
        self.assertEqual(rows, [
            dict(project='Org/Frontend', domain='Compiler', catalog_source='homebrew', spdx='MIT'),
            dict(project='Org/Storage', domain='Storage', catalog_source='homebrew', spdx='GPL-3.0-only'),
            dict(project='Org/Runtime', domain='Software Engineering', catalog_source='homebrew'),
            dict(project='Org/Lib', domain='System Libraries', catalog_source='homebrew'),
        ])

    def test_unsafe_or_non_source_urls_cannot_dispatch_samples(self):
        invalid = [
            'https://github.com.example.org/Org/Repo', 'http://github.com/Org/Repo',
            'https://github.com/Org/Repo/wiki', 'https://github.com/Org/Repo/tree/main',
            'https://github.com/Org/Repo/releases/download/latest/package.zip',
            'https://github.com/Org/Repo/archive/../unsafe.tar.gz',
            'https://github.com/org/../', 'https://github.com/Homebrew/homebrew-core',
            'https://github.com/Mirrors/Project', 'https://github.com/Org/Package-mirror',
            'https://github.com/Org/Assets', 'https://github.com/Org/Exercises',
            'https://github.com/Org/Exploit', 'https://github.com/Org/homebrew-package',
        ]
        self.formula.write_text(json.dumps([
            *(dict(homepage=url, urls={'stable': {'url': url}}) for url in invalid),
            dict(homepage='https://github.com/org/unsafe', desc='Password cracker'),
            dict(homepage='https://github.com/org/archived', deprecated=True),
            dict(homepage='https://github.com/org/disabled', disabled=True),
            dict(bottle={'stable': {'url': 'https://github.com/org/packaging'}}),
            dict(homepage=34, urls={'stable': None}), None, 'bad',
            dict(homepage='https://github.com/Org/Real', desc=None, license=['invalid']),
        ]))
        rows, errors = catalogs.load_catalogs([self.formula])
        self.assertEqual(errors, [])
        self.assertEqual([r['project'] for r in rows], ['Org/Real'])

    def test_case_alias_and_cross_catalog_dedup_preserve_first_origin_and_license_hint(self):
        self.formula.write_text(json.dumps([
            dict(homepage='https://github.com/org/engine', license='Apache-2.0'),
            dict(homepage='https://github.com/ORG/Engine.GIT/'),
            dict(homepage='https://github.com/facebook/react'),
            dict(homepage='https://github.com/React/React.git'),
        ]))
        rows, errors = catalogs.load_catalogs([self.debian, self.formula, self.debian])
        self.assertEqual(errors, [])
        self.assertEqual(rows[0], dict(project='Org/Engine', domain='Storage', spdx='Apache-2.0',
                                       catalog_source='debian'))
        self.assertEqual([r['project'] for r in rows], ['Org/Engine', 'facebook/react'])

    def test_one_bad_file_does_not_prevent_other_catalogs_loading(self):
        self.formula.write_text('[{}')
        truncated = self.root / 'short.xz'
        truncated.write_bytes(self.debian.read_bytes()[:-3])
        malformed = self.root / 'object.json'
        malformed.write_text('{}')
        bad = [self.formula, self.root / 'absent.xz', truncated, malformed]
        rows, errors = catalogs.load_catalogs([*bad, self.debian])
        self.assertEqual([r['project'] for r in rows], ['Org/Engine'])
        self.assertEqual([r['source'] for r in errors], list(map(str, bad)))

    def test_running_feeder_picks_up_replaced_files_and_recovers_independently(self):
        indexes = Catalogs([self.debian, self.formula])
        self.assertEqual([r['project'] for r in indexes.read()], ['Org/Engine'])
        self.assertEqual(len(indexes.errors), 1)
        self.formula.write_text('[{"homepage":"https://github.com/Org/Other"}]')
        self.assertEqual([r['project'] for r in indexes.read()], ['Org/Engine', 'Org/Other'])
        self.assertEqual(indexes.errors, [])
        with patch('scripts.supply_feeder.load_catalogs', side_effect=AssertionError('unneeded reread')):
            self.assertEqual(len(indexes.read()), 2)
        replacement = self.root / 'replacement.json'
        replacement.write_text('[{"homepage":"https://github.com/Org/Fresh"}]')
        replacement.replace(self.formula)
        self.assertEqual([r['project'] for r in indexes.read()], ['Org/Engine', 'Org/Fresh'])

    def test_cli_keeps_seed_csv_columns_and_filters_already_scanned(self):
        seeds = self.root / 'seeds.csv'
        seeds.write_text('project,domain\norg/engine,Tools\n')
        scanned = self.root / 'inventory/react/react'
        scanned.mkdir(parents=True)
        (scanned / 'discovery.json').write_text('{}')
        self.formula.write_text(json.dumps([dict(homepage='https://github.com/facebook/react'),
                                            dict(homepage='https://github.com/Org/Extra', desc='Build tool')]))
        argv = ['catalog_projects.py', str(self.debian), '--seeds', str(seeds), '--feeder', str(self.root),
                '--catalog', str(self.formula), '--catalog', str(self.root / 'missing.json')]
        with patch('sys.argv', argv), patch('sys.stdout', new=io.StringIO()) as out, \
                patch('sys.stderr', new=io.StringIO()) as err:
            self.assertEqual(catalogs.main(), 0)
        self.assertEqual(list(csv.reader(out.getvalue().splitlines())),
                         [['project', 'domain'], ['Org/Extra', 'Developer Tools']])
        self.assertIn('missing.json', err.getvalue())
