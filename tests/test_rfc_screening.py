"""Offline screening of registered standards alongside code and loose documents."""
import io
import json
import os
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import Mock, patch

from datacollect.screening import Candidate, compare_candidate_pair
from datacollect.store import Store
from scripts.screen_candidates import main


class RFCScreeningTests(unittest.TestCase):
    def test_mixed_scope_keeps_rfc_evidence_and_reports_missing_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            output = folder / 'report'
            common = ''.join(f'from the previous section the receiver MUST check field {n}\n' for n in range(105))
            standard = 'Introduction\n' + common + '\fReferences\n'
            (folder / 'copy.clean.txt').write_text(standard, encoding='utf-8')
            sources = [(1, 'RFC Editor', 'IETF RFC'), (2, 'GitHub', 'example'), (3, 'Other', 'Other'),
                       (4, 'Test', 'Test'), (5, 'RFC Editor', 'Other')]
            rows = []

            def add(item, source, text=standard, tokens=32768):
                path = folder / f'{item}.txt'
                if text:
                    path.write_text(text, encoding='utf-8')
                rows.append((item, source, 'code' if source in (2, 4) else 'standard', item,
                             f'rfc{item}' if source == 1 else 'main.c',
                             'Plain Text' if source == 1 else 'C', tokens, 'rejected',
                             str(path) if text is not None else None, len((text or '').encode()), (text or '').count('\n')))

            add(1, 1)
            add(2, 1, None)
            add(3, 1, '')
            add(4, 1, 'Different introductory text\n' + common)
            add(5, 2, '/*\n' + ''.join(common.splitlines(keepends=True)[:8]) + '*/\nint main(void) { return 0; }\n')
            add(6, 4)
            add(7, 1, tokens=32767)
            add(8, 3)
            add(9, 4)
            add(10, 5)

            db = Store() if os.environ.get('DATACOLLECT_MYSQL_TESTS') == '1' else None
            if db:
                self.addCleanup(db.close)

            def query(sql, args=()):
                if not sql.startswith('SELECT '):
                    return []
                self.assertIn('token_count>=32768', sql)
                self.assertEqual(args, (b'Test', b'code', b'standard', b'RFC Editor', b'IETF RFC', 0))
                if db:
                    # Exercise the actual predicates with literal MySQL rows, without creating tables.
                    def values(count, width):
                        return 'VALUES ' + ','.join(['ROW(' + ','.join(['%s']*width) + ')']*count)

                    cte = ('WITH data_source_registry(source_id,channel,project) AS (' + values(len(sources), 3)
                           + '), data_candidate(item_id,source_id,kind,text_id,native_key,primary_language) AS ('
                           + values(len(rows), 6) + '), '
                           'data_text(text_id,token_count,status,text_location,text_bytes,line_breaks) AS ('
                           + values(len(rows), 6) + ') ')
                    fixtures = sources + [r[:6] for r in rows] + [(r[3], *r[6:]) for r in rows]
                    return db.query(cte + sql, tuple(v for r in fixtures for v in r) + args)
                columns = ('item_id source_id kind text_id native_key primary_language token_count '
                           'status text_location text_bytes line_breaks').split()
                return [dict(zip(columns, row), channel=sources[row[1]-1][1]) for row in rows[:5]]

            store = Mock(simulation=False)
            store.query.side_effect = query
            store.objects.read.side_effect = lambda key: Path(key).read_bytes()
            argv = ['screen_candidates', '--documents', tmp, '--output', str(output)]
            with patch('scripts.screen_candidates.Store', return_value=store), patch.object(sys, 'argv', argv), \
                    patch('scripts.screen_candidates.CounterTokens') as counter, redirect_stdout(io.StringIO()):
                counter.return_value.count.return_value = 32768
                main()

            def report(name):
                return json.loads((output / f'{name}.json').read_text(encoding='utf-8'))

            summary = report('summary')
            self.assertEqual((summary['mysql_rows_selected'], summary['mysql_bodies_read']), (5, 3))
            self.assertEqual((summary['mysql_rfc_rows_selected'], summary['mysql_rfc_bodies_read']), (4, 2))
            self.assertEqual([e['ref'] for e in summary['errors']], ['item:2', 'item:3'])
            self.assertEqual(summary['errors'][0]['reason'], 'missing_final_text_location')
            self.assertEqual(summary['errors'][1]['error_type'], 'FileNotFoundError')
            self.assertEqual(summary['cohorts']['mysql_rfc_unlabelled']['refs'], ['item:1', 'item:4'])
            self.assertEqual(summary['cohorts']['initial_33_development']['refs'], ['item:5'])
            control = report('validation')['development']['groups']['general_engineering_control']
            self.assertEqual(control['present_ids'], [5])
            self.assertEqual({r['ref']: r['source']['kind'] for r in report('quality')},
                             {'item:1': 'mysql_rfc', 'item:4': 'mysql_rfc', 'item:5': 'mysql_code',
                              'document:1:1': 'local_document'})
            overlap = report('overlap')
            self.assertEqual(overlap['exact_groups'][0]['members'], ['item:1', 'document:1:1'])
            pair = next(p for p in overlap['pairs'] if p['left'] == 'item:1' and p['right'] == 'item:4')
            self.assertEqual(pair['relation'], 'suspected_large_shared_body')
            self.assertEqual(pair['left_same_ranges'], [[2, 106]])
            local = next(p for p in overlap['pairs'] if p['left'] == 'item:1' and p['right'] == 'item:5')
            self.assertEqual(local['relation'], 'local_shared_content')
            self.assertEqual(local['left_same_ranges'], [[2, 9]])
            store.conn.rollback.assert_called_once()

    def test_rfc_word_changes_do_not_count_as_renamed_code(self):
        text = ''.join(f'The sender MUST provide the option in section {n}.\n' for n in range(105))
        result = compare_candidate_pair(Candidate('item:1', text, {'kind': 'mysql_rfc'}),
                                        Candidate('item:2', text.replace('sender', 'client'), {'kind': 'mysql_rfc'}))
        self.assertFalse(result['consistent_rename_evidence'])
        self.assertFalse(result['body_relationship_evidence'])
        self.assertEqual(result['identifier_correspondences'], [])
