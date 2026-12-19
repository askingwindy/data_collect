"""Human import never manufactures decisions or conflates source approval stages."""
import contextlib
from hashlib import sha256
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from datacollect import review_decisions as decisions
from datacollect.pipeline import process
from datacollect.store import Store, WORK


class DecisionParsingTests(unittest.TestCase):
    def pair(self, **changes):
        return dict(stage='pair', task_id='4', text_id='2', related_text_id='3',
                    text_sha256='aa', related_text_sha256='bb', evidence_key='pairs/example',
                    decision='independent', reviewer='Human', basis='Reviewed both complete files', **changes)

    def test_explicit_identity_reviewer_and_basis_required(self):
        for field in ('task_id', 'text_id', 'evidence_key', 'decision', 'reviewer', 'basis'):
            row = self.pair(); row[field] = ''
            with self.subTest(field=field), self.assertRaises(ValueError):
                decisions.normalize(row)
        row = self.pair(); row['decision'] = 'reject'
        for rejected in ('', '8'):
            row['rejected_text_id'] = rejected
            with self.assertRaises(ValueError): decisions.normalize(row)
        row['rejected_text_id'] = '3'
        self.assertEqual(decisions.normalize(row)['rejected_text_id'], 3)

    def test_elapsed_is_optional_but_never_negative_or_infinite(self):
        for value in ('-1', 'nan', 'inf'):
            with self.assertRaises(ValueError): decisions.normalize(self.pair(elapsed_seconds=value))
        self.assertEqual(decisions.normalize(self.pair(elapsed_seconds='0'))['elapsed_seconds'], 0)

    def test_blank_decisions_and_bad_rows_do_not_stop_following_objects(self):
        store = Mock()
        good = self.pair()
        missing = dict(good, reviewer='')
        with patch.object(decisions, 'pair_decision', return_value={'status': 'ready'}) as action:
            report = decisions.import_decisions(store, [dict(good, decision=''), missing, good])
        self.assertEqual(report['counts'], {'not_decided': 1, 'blocked': 1, 'ready': 1})
        self.assertEqual(action.call_count, 1)
        store.group_lock.assert_not_called()
        store.execute.assert_not_called()

    def test_select_is_an_explicit_separate_step(self):
        source = {key: 'binding' for key in decisions.SOURCE_FIELDS}
        source.update(stage='select', decision='selected', item_id='1', text_id='2', source_id='3')
        self.assertNotIn('reviewer', decisions.normalize(source))
        with patch.object(decisions, 'source_decision', return_value={'status': 'ready'}) as action:
            self.assertEqual(decisions.import_decisions(Mock(), [source])['counts'], {'blocked': 1})
            action.assert_not_called()
            self.assertEqual(decisions.import_decisions(Mock(), [source], select=True)['counts'], {'ready': 1})

    def test_csv_bom_preserves_quoted_multiline_basis(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)/'decisions.csv'
            path.write_text('\ufeffstage,decision,basis\nquality,passed,"first\nsecond"\n')
            self.assertEqual(decisions.read_decisions(path)[0]['basis'], 'first\nsecond')
            path.write_text('stage,stage\nquality,pair\n')
            with self.assertRaises(ValueError): decisions.read_decisions(path)

    def test_pair_defer_does_not_close_task_and_repeat_does_not_append(self):
        decision = decisions.normalize(self.pair())
        decision['decision'] = 'deferred'
        task = dict(task_id=4, text_id_a=2, text_id_b=3, sha_a=bytes.fromhex('aa'),
                    sha_b=bytes.fromhex('bb'), evidence_key='pairs/example', status='queued', result_review_id=None)
        store = Mock()
        store.query.side_effect = [[task], [], [task]]
        store.execute.return_value = 9
        with patch.object(decisions, 'check_hashes'), patch.object(decisions, 'evidence'):
            result = decisions.pair_decision(store, decision, True)
        self.assertEqual(result, dict(status='deferred', review_id=9))
        self.assertEqual(store.execute.call_count, 1)
        self.assertIn('INSERT INTO data_review', store.execute.call_args.args[0])
        store.query.side_effect = [[task], [dict(review_id=9, check_name='pair_human', reason=json.dumps(decision))]]
        store.execute.reset_mock()
        with patch.object(decisions, 'check_hashes'), patch.object(decisions, 'evidence'):
            self.assertEqual(decisions.pair_decision(store, decision, True)['status'], 'unchanged')
        store.execute.assert_not_called()

    def test_pair_binding_change_never_calls_resolution(self):
        decision = decisions.normalize(self.pair())
        store = Mock()
        store.query.return_value = [dict(task_id=4,text_id_a=2,text_id_b=3,sha_a=b'a',sha_b=b'b',evidence_key='changed')]
        with patch.object(decisions, 'resolve_text') as resolve:
            with self.assertRaisesRegex(ValueError, 'binding'):
                decisions.pair_decision(store, decision, True)
        resolve.assert_not_called()
        store.execute.assert_not_called()

    def test_resolution_refuses_evidence_changed_after_import_preflight(self):
        from datacollect.text_review import resolve_text
        store = Mock()
        expected = dict(task_id=7, text_id_a=2, text_id_b=3, evidence_key='old')
        store.query.return_value = [dict(expected, evidence_key='new')]
        with self.assertRaisesRegex(ValueError, 'explicitly reviewed evidence'):
            resolve_text(store,2,'independent','Human','Read both',task_id=7,expected_task=expected)
        store.objects.read.assert_not_called()
        store.execute.assert_not_called()


class Counter:
    def count(self, text): return 32768


@unittest.skipUnless(os.environ.get('DATACOLLECT_MYSQL_TESTS') == '1'
                     and os.environ.get('DATACOLLECT_DB_NAME') == 'datacollect_engine_test',
                     'Requires explicit synthetic MySQL database')
class DecisionImportMySQLTests(unittest.TestCase):
    def setUp(self):
        self.folder = Path(tempfile.mkdtemp(prefix='human-decisions-', dir=WORK/'engine-test'))
        env = patch.dict(os.environ, {'DATACOLLECT_WORK_ROOT': str(self.folder)})
        env.start(); self.addCleanup(env.stop)
        self.store = Store(); self.store.init(); self.addCleanup(self.store.close)
        self.counter = Counter()
        raw = f'# Fixture {self.folder.name}\ndef complex_pipeline(x):\n    return x + 1\n'.encode()
        item = self.store.register(dict(channel='GitHub', project=f'fixtures/{self.folder.name}', kind='code',
            native_key='source.py', url=f'https://example.org/{self.folder.name}/source.py',
            rights_url='https://example.org/LICENSE', domain='Test', primary_language='Python',
            type='fixture', expected_bytes=len(raw)))
        process(self.store, self.store.claim([item], 'fixture'), self.counter,
                lambda db,row: (raw,b'Fixture licence',{}))
        self.store.execute("UPDATE data_text JOIN data_candidate USING(text_id) SET dedup_state='checked' WHERE item_id=%s", (item,))
        self.row = self.store.items([item])[0]
        self.binding = {key: str(self.row[key]) for key in decisions.SOURCE_FIELDS if key not in ('text_sha256','rights_sha256')}
        self.binding.update(text_sha256=self.row['text_sha256'].hex(),
                            rights_sha256=sha256(self.store.objects.read(self.row['rights_location'])).hexdigest())

    def opinion(self, stage='quality', decision='passed', **changes):
        return dict(self.binding, stage=stage, decision=decision, reviewer='Actual human', basis='Fixture manual evidence', **changes)

    def run_rows(self, rows, **options):
        return decisions.import_decisions(self.store, rows, counter=self.counter, **options)

    def selection(self):
        return self.store.query('SELECT * FROM data_selection WHERE text_id=%s', (self.row['text_id'],))

    def test_dry_run_then_separate_approvals_select_and_idempotence(self):
        rows = [self.opinion(), self.opinion('license')]
        before = self.store.query('SELECT * FROM data_review WHERE item_id=%s', (self.row['item_id'],))
        self.assertEqual(self.run_rows(rows)['counts'], {'ready': 2})
        self.assertEqual(self.store.query('SELECT * FROM data_review WHERE item_id=%s', (self.row['item_id'],)), before)
        self.assertEqual(self.run_rows(rows, apply=True)['counts'], {'recorded': 2})
        self.assertEqual(self.selection(), [])
        self.assertEqual(self.run_rows(rows, apply=True)['counts'], {'unchanged': 2})
        selected = dict(self.binding, stage='select', decision='selected')
        self.assertEqual(self.run_rows([selected], select=True)['counts'], {'ready': 1})
        self.assertEqual(self.selection(), [])
        self.assertEqual(self.run_rows([selected], select=True, apply=True)['counts'], {'selected': 1})
        self.assertEqual(self.run_rows([selected], select=True, apply=True)['counts'], {'unchanged': 1})
        self.assertEqual(len(self.selection()), 1)

    def test_quality_only_stale_binding_or_unknown_blocker_cannot_select(self):
        self.run_rows([self.opinion()], apply=True)
        selected = dict(self.binding, stage='select', decision='selected')
        self.assertEqual(self.run_rows([selected], select=True, apply=True)['counts'], {'blocked': 1})
        self.run_rows([self.opinion('license')], apply=True)
        changed = dict(selected, rights_sha256='changed')
        self.assertEqual(self.run_rows([changed], select=True, apply=True)['counts'], {'blocked': 1})
        self.store.event(self.row['item_id'], 'manual_review', 'hold', 'Outstanding finding')
        self.assertEqual(self.run_rows([selected], select=True, apply=True)['counts'], {'blocked': 1})
        self.assertEqual(self.selection(), [])

    def test_reject_and_defer_leave_blockers_without_selection(self):
        report = self.run_rows([self.opinion(decision='rejected'), self.opinion('license', decision='deferred')], apply=True)
        self.assertEqual(report['counts'], {'recorded': 2})
        unresolved = decisions.selection.review_state(self.store, self.row['item_id'])[1]
        self.assertEqual({r['check_name'] for r in unresolved}, {'human_quality','human_license'})
        self.assertEqual(self.selection(), [])
        self.assertEqual(self.run_rows([self.opinion()], apply=True)['counts'], {'blocked': 1})

    def test_resolution_requires_fresh_quality_and_allows_explicit_recheck(self):
        self.run_rows([self.opinion(), self.opinion('license')], apply=True)
        hold = self.store.event(self.row['item_id'], 'manual_review', 'hold', 'Specific later finding')
        decisions.selection.resolve_hold(self.store,self.row['item_id'],hold,'Human','Checked actual evidence')
        selected = dict(self.binding, stage='select', decision='selected')
        self.assertEqual(self.run_rows([selected], select=True, apply=True)['counts'], {'blocked': 1})
        self.assertEqual(self.run_rows([self.opinion()], apply=True)['counts'], {'recorded': 1})
        self.assertEqual(self.run_rows([selected], select=True, apply=True)['counts'], {'selected': 1})

    def test_late_resolution_before_core_transaction_blocks_old_human_quality(self):
        self.run_rows([self.opinion(), self.opinion('license')], apply=True)
        selected = dict(self.binding, stage='select', decision='selected')
        original = decisions.selection.record_quality
        def changed(*args, **kwargs):
            hold = self.store.event(self.row['item_id'],'manual_review','hold','Late observation')
            decisions.selection.resolve_hold(self.store,self.row['item_id'],hold,'Human','Late resolution')
            return original(*args, **kwargs)
        with patch.object(decisions.selection, 'record_quality', side_effect=changed):
            report = self.run_rows([selected], select=True, apply=True)
        self.assertEqual(report['counts'], {'blocked': 1})
        self.assertEqual(self.selection(), [])
        self.assertIsNone(decisions.selection.latest_quality(self.store,self.row['item_id']))

    def test_deferred_source_can_be_completed_after_its_explicit_resolution(self):
        self.run_rows([self.opinion('license',decision='deferred')], apply=True)
        blocking = decisions.selection.review_state(self.store,self.row['item_id'])[1][0]
        decisions.selection.resolve_hold(self.store,self.row['item_id'],blocking['review_id'],'Human','Obtained permission')
        self.assertEqual(self.run_rows([self.opinion('license')],apply=True)['counts'], {'recorded': 1})
        self.assertEqual(self.run_rows([self.opinion('license')],apply=True)['counts'], {'unchanged': 1})

    def test_pair_defer_then_reject_retains_task_binding_duration_and_side(self):
        from datacollect import dedup, pair_review
        raw = f'# Peer {self.folder.name}\nclass Worker:\n    def run(self):\n        return 42\n'.encode()
        item = self.store.register(dict(channel='GitHub',project=f'fixtures/{self.folder.name}',kind='code',
            native_key='peer.py',url='https://example.org/peer.py',rights_url='https://example.org/LICENSE',
            domain='Test',primary_language='Python',type='fixture',expected_bytes=len(raw)))
        process(self.store,self.store.claim([item],'fixture'),self.counter,lambda db,row:(raw,b'Fixture licence',{}))
        a,b = self.row['text_id'],self.store.items([item])[0]['text_id']
        dedup.dispatch(self.store,{(a,b):dict(logic=5)})
        verified = pair_review.verify_one(self.store,'fixture-cpu')
        self.assertEqual(verified['status'],'queued')
        task = self.store.query('SELECT * FROM data_pair_review_task WHERE task_id=%s',(verified['task_id'],))[0]
        row = dict(stage='pair',task_id=str(task['task_id']),text_id=str(a),related_text_id=str(b),
                   text_sha256=task['sha_a'].hex(),related_text_sha256=task['sha_b'].hex(),
                   evidence_key=task['evidence_key'],decision='deferred',reviewer='Human',basis='Need full comparison',elapsed_seconds='5.5')
        self.assertEqual(self.run_rows([row],apply=True)['counts'], {'deferred':1})
        row.update(decision='reject',rejected_text_id=str(b),basis='Reviewed both; reject peer')
        self.assertEqual(self.run_rows([row],apply=True)['counts'], {'recorded':1})
        self.assertEqual(self.run_rows([row],apply=True)['counts'], {'unchanged':1})
        event = self.store.query("SELECT * FROM data_review WHERE text_id=%s AND check_name='text_resolution'",(a,))[-1]
        proof = json.loads(event['reason'])
        self.assertEqual((proof['task_id'],proof['evidence_key'],proof['elapsed_seconds'],proof['rejected_text_id']),
                         (task['task_id'],task['evidence_key'],5.5,b))
        self.assertEqual(self.store.items([item])[0]['content_status'],'rejected')


if __name__ == '__main__':
    unittest.main()
