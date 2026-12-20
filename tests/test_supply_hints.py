"""Offline coverage for browser bundles, saved inventories and automatic source leads."""
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from datacollect import discovery, supply_feeder as feeder


def candidate(path, project='Org/engine'):
    blobs = {'LICENSE': (100, True)}
    return discovery._candidate(project, path, 150000, True, False, discovery._rights(blobs), blobs)


class SupplyHints(unittest.TestCase):
    def test_browser_bundle_is_a_hint_not_a_rejection(self):
        for path in ('BTPanel/static/ace/ace.js', 'docs/source/_static/dashboard/data.js',
                     'Assets/js/app.MJS', 'public/js/app.js', 'lib/ace/mode-python.js',
                     'ace-builds/src/ace.js'):
            row = candidate(path)
            self.assertIn('static_asset', row['flags'], path)
            self.assertEqual(row['reason'], 'limit')
        for path in ('src/static.py', 'pkg/static/graph.py', 'Assets/engine/State.cs',
                     'assets/ui/Source.ts', 'public/json/parser.js', 'src/ace/editor.js',
                     'src/statics/engine.js'):
            self.assertNotIn('static_asset', candidate(path)['flags'], path)
        clean, hint = candidate('src/runtime.js'), candidate('assets/runtime.js')
        self.assertEqual(discovery.select_band([hint, clean], 'main', 2), [clean, hint])

    def test_inventory_rechecks_saved_hints_without_rewriting_prior_rows(self):
        folder = Path(self.enterContext(TemporaryDirectory()))
        rows = [candidate('static/ace/ace.js'), candidate('src/worker.js'),
                candidate('src/solver.py', 'Org/database_system_concepts_answers')]
        projects = [dict(project=name, domain='Software', origin='search', commit='a'*40, status='complete')
                    for name in ('Org/engine', 'Org/database_system_concepts_answers')]
        (folder/'discovery.json').write_text(json.dumps(dict(projects=projects)))
        saved = ''.join(json.dumps(dict(row, flags=[]))+'\n' for row in rows)
        for filename in ('objects.jsonl', 'eligible.jsonl'):
            (folder/filename).write_text(saved)
            errors = []
            pool = list(feeder.inventory(folder, set(), errors))
            self.assertEqual(errors, [])
            self.assertEqual([row['native_key'] for row, _ in pool], ['src/worker.js'])
            self.assertEqual((folder/filename).read_text(), saved)

    def test_search_and_saved_leads_skip_exercise_answers_not_answers_in_general(self):
        blocked = ['Org/database_system_concepts_answers', 'Org/problem-sets', 'Org/Coursework']
        valid = ['Org/answers', 'Org/solutions-engine', 'Org/answering-service']
        items = [dict(full_name=name) for name in blocked + valid]
        items.append(dict(full_name='Org/cs101', topics=['homework']))
        with patch.object(feeder.http_client, 'get_bytes', return_value=json.dumps(dict(items=items)).encode()):
            self.assertEqual([r['project'] for r in feeder.search_page(0)], valid)
        folder = Path(self.enterContext(TemporaryDirectory()))
        cached = [dict(project=name, domain='Storage') for name in blocked + valid]
        (folder/'search.json').write_text(json.dumps(dict(cursor=2, retry_at=0, pending=cached)))
        with patch.object(feeder, 'search_page') as api:
            projects = feeder.new_projects(folder, None, set(), len(valid), True, [])
            api.assert_not_called()
        self.assertCountEqual([row['project'] for row in projects], valid)
