"""Protect the physical source boundaries and the two native entry points."""
import ast
from contextlib import nullcontext
from pathlib import Path
import unittest
from unittest.mock import Mock, patch

from datacollect import machine_review, pr_checks, repo_checks


class IndependentChecks(unittest.TestCase):
    def test_line_boundaries(self):
        root = Path(repo_checks.__file__).parent
        for old in ('engineering.py', 'machine_checks.py'):
            self.assertFalse((root / old).exists())
        for module, forbidden in (
            (repo_checks, {'pr_checks', 'documentation_only_pr', 'patch_touched_license',
                           '_review_hunks', 'single_or_zero_post_file_review', 'MAX_RECORD_BYTES',
                           'PR_FILE_LIMIT', 'scan_window', 'pull-request', 'pr'}),
            (pr_checks, {'repo_checks', 'stream_repo', '_RepoSources', '_RepoPayloads',
                         'repository_evidence', 'learning_collection_evidence', 'image_placeholder_heavy',
                         'DATACOLLECT_REPO_BODY_MAX_BYTES', 'repo-level'}),
        ):
            tree = ast.parse(Path(module.__file__).read_text())
            names = set()
            for node in ast.walk(tree):
                if isinstance(node, (ast.Import, ast.ImportFrom)):
                    names.update((node.module or '').split('.') if isinstance(node, ast.ImportFrom) else ())
                    names.update(part for alias in node.names for part in alias.name.split('.'))
                elif isinstance(node, (ast.Name, ast.Attribute, ast.arg, ast.FunctionDef, ast.ClassDef)):
                    names.add(getattr(node, 'id', None) or getattr(node, 'attr', None)
                              or getattr(node, 'arg', None) or getattr(node, 'name', None))
                elif isinstance(node, ast.Constant) and isinstance(node.value, str):
                    names.add(node.value)
                elif isinstance(node, ast.keyword):
                    self.assertNotEqual(node.arg, 'pr')
            self.assertFalse(names & forbidden, names & forbidden)

    def test_machine_review_preserves_staged_source_and_raw_pr(self):
        store, checked, raw = Mock(), Mock(), Mock()
        checked.boundary = {'raw_sha256': 'digest'}
        raw.sha256 = 'digest'
        raw.source = {'kind': 'repo'}
        raw.__len__ = Mock(return_value=123)
        store.objects.materialize_file.return_value = nullcontext('raw')
        store.objects.read.return_value = b'{"kind":"pr"}'
        with patch('datacollect.selection.checked_source', return_value=checked), \
             patch('datacollect.objects.supports_file_io', return_value=True), \
             patch('datacollect.repo_stream.stage_source_json', return_value=raw):
            for kind, rules in (('repo', repo_checks), ('pr', pr_checks)):
                row = dict(kind=kind, text_id=1, winner_item_id=7, raw_location='raw',
                           expected_bytes=123, content_status='pending_review')
                store.items.return_value = [row]
                with patch.object(rules, 'assess', side_effect=StopIteration) as assess:
                    with self.assertRaises(StopIteration):
                        machine_review.review_one(store, 7)
                if kind == 'repo':
                    self.assertIs(assess.call_args.kwargs['parsed'], raw.source)
                    raw.close.assert_called_once()
                else:
                    self.assertEqual(assess.call_args.args[-1], store.objects.read.return_value)
                    self.assertEqual(assess.call_args.kwargs, {})
