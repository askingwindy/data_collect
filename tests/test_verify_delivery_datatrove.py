"""The parser, accounting and thresholds run without optional third-party packages."""
import io
import json
from contextlib import redirect_stdout
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from scripts.verify_delivery_datatrove import aggregate, main, records


class IndependentAuditTests(unittest.TestCase):
    def test_exact_is_global_and_uses_decoded_bytes(self):
        with TemporaryDirectory() as tmp:
            parts = [Path(tmp)/f'part-{i}.jsonl' for i in range(3)]
            for i, path in enumerate(parts):
                path.write_text(json.dumps(dict(id=str(i), text='长文\n' if i != 1 else '长文'),
                                           ensure_ascii=i == 0)+'\n', encoding='utf-8')
            ids, first, copies = {}, {}, {}
            self.assertEqual(len(list(records(parts, ids, first, copies))), 3)
            self.assertEqual(copies, {2: 0})
            self.assertEqual(len(first), 2)

    def test_invalid_and_duplicate_ids_are_not_counted(self):
        with TemporaryDirectory() as tmp:
            part = Path(tmp)/'part-1.jsonl'
            for row in [dict(id='a', text='x'), dict(text='x'), dict(id='b', text=None)]:
                part.write_text('{"id":"a","text":"x"}\n'+json.dumps(row)+'\n')
                with self.assertRaises(ValueError):
                    list(records([part], {}, {}, {}))

    def test_exact_overlap_and_unshingled_copies_are_counted_once(self):
        report = aggregate(list('abcdefgh'), {2: 0, 4: 3, 6: 5}, [[0, 1, 2], [3, 7]], 1)
        self.assertEqual(report['minhash']['extra'], 3)
        self.assertEqual(report['residual']['extra'], 5)
        self.assertEqual(report['residual']['involved_rate'], 1)
        self.assertEqual(report['residual']['top'], [dict(size=3, ids=list('abc'))])

    def test_no_clusters(self):
        report = aggregate(['one'], {}, [], 0)
        self.assertEqual(report['residual']['largest'], 0)
        self.assertEqual(report['residual']['extra_rate'], 0)

    def test_cli_strict_threshold_and_optional_involved_metric(self):
        with TemporaryDirectory() as tmp, redirect_stdout(io.StringIO()):
            parts = Path(tmp)/'parts'
            parts.mkdir()
            (parts/'part-a.jsonl').touch()
            out = Path(tmp)/'out'
            argv = [str(parts), str(out), '--max-dup-rate', '.25']
            with patch('scripts.verify_delivery_datatrove.verify',
                       return_value=aggregate(list('abcd'), {}, [[0, 1]], 1)):
                self.assertEqual(main(argv), 0)
                self.assertEqual(main(argv+['--metric', 'involved_rate']), 1)
                self.assertTrue(json.loads((out/'report.json').read_text())['exceeded'])
