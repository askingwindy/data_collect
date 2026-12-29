"""Reference-only compatibility never rewrites selected objects or frozen lists."""
import json
import unittest
from unittest.mock import Mock, patch

from datacollect import pr_checks
from datacollect import delivery, reference


class ReachedReservationLock(Exception):
    pass


class ReferenceReservationTests(unittest.TestCase):
    def gate(self):
        gate = Mock()
        gate.Q.density_shape_reject.return_value = ''
        gate.Q.record_reject.return_value = ''
        gate.LANGS.is_known.return_value = True
        return gate

    def test_compatibility_uses_external_rendered_file_counts_and_safe_reason_codes(self):
        gate = self.gate()
        gate.Q.density_shape_reject.return_value = 'low_entropy:0.051'
        gate.Q.record_reject.return_value = 'low_density:unique_lines=0.12'
        gate.LANGS.is_known.return_value = False
        record = dict(text='## 变更后的文件\n### a.ini\ncode\n',
                      meta=dict(primary_language='Groovy', assembly=dict(method='pull-request', parts=[{}, {}, {}])))
        with patch.object(pr_checks, 'record_issues', return_value=[]):
            issues = pr_checks.reservation_issues(gate, record)
        self.assertEqual([i['reason_code'] for i in issues],
                         ['reference_low_entropy', 'reference_low_density', 'reference_unknown_language'])
        gate.Q.density_shape_reject.assert_called_once_with(record['text'], [])
        gate.Q.record_reject.assert_called_once_with(record['text'], 'repo', n_files=3, lang='Groovy')
        record['text'] = '## 文件: a.py\n甲\n## 文件: b.py\n乙\n'
        with patch.object(pr_checks, 'record_issues', return_value=[]):
            pr_checks.reservation_issues(gate, record)
        self.assertEqual(gate.Q.density_shape_reject.call_args.args[1], [5,5])

    def run_auto_mix(self, enabled=True, existing=None, *, blocking=True):
        store = Mock(database='db', simulation=True)
        rows = {i: dict(item_id=i, text_id=i, status='selected', content_status='selected',
                        winner_item_id=i, dedup_state='checked') for i in (1,2,3)}
        def query(sql, args=()):
            if 'GET_LOCK' in sql:
                raise ReachedReservationLock()
            if 'output_delivery_batch' in sql:
                return [existing] if existing else []
            raise AssertionError(sql)
        store.query.side_effect = query
        store.objects.names.return_value = []
        store.items.side_effect = lambda ids: [rows[i] for i in ids]
        gate = self.gate() if enabled else None
        exclusions = []
        def select(store, limit, **kwargs):
            exclusions.append(set(kwargs['exclude_ids']))
            return [2,3] if 1 in kwargs['exclude_ids'] else [1,2]
        def issues(gate, obj):
            return [dict(reason_code='reference_low_entropy',detail='low_entropy:0.051', blocking=blocking)] if obj['id']=='hash1' else []
        with patch.object(delivery, 'select_balanced_ids', side_effect=select), \
                patch.object(delivery, 'checked_source', return_value=Mock(text='body')), \
                patch.object(delivery, 'formal_sample', side_effect=lambda row,text: dict(id='hash'+str(row['item_id']), meta=dict(assembly=dict(method='pull-request')))), \
                patch.object(delivery, 'validate_sample'), \
                patch.object(delivery, '_reservation_binding', side_effect=lambda row: row['item_id']), \
                patch.object(reference, 'checks', return_value=gate), \
                patch.object(pr_checks, 'reservation_issues', side_effect=issues) as check:
            if existing and existing['status'] != 'planning':
                result = delivery._auto_mix_batch(store,'batch',2,'delivery/batch',10,enforce_language_share=True)
                self.assertEqual(result,[1,2])
                check.assert_not_called()
            else:
                with self.assertRaises(ReachedReservationLock):
                    delivery._auto_mix_batch(store,'batch',2,'delivery/batch',10,enforce_language_share=True)
        self.assertTrue(all(r['status']=='selected' for r in rows.values()))
        store.execute.assert_not_called()
        return store, exclusions, check

    def test_reference_enabled_skips_outside_lock_and_rebalances_with_replacement(self):
        store, exclusions, _ = self.run_auto_mix()
        self.assertEqual(exclusions,[set(),{1}])
        store.event.assert_called_once()
        self.assertEqual(store.event.call_args.args[:3],(1,'reference_reservation','skipped'))
        evidence=json.loads(store.event.call_args.args[3])
        self.assertEqual(evidence['issues'][0]['reason_code'],'reference_low_entropy')
        self.assertEqual(evidence['text_sha256'],'hash1')

    def test_diagnostic_only_keeps_object_and_group_eligible(self):
        store, exclusions, _ = self.run_auto_mix(blocking=False)
        self.assertEqual(exclusions, [set()])
        self.assertEqual(store.event.call_args.args[:3], (1, 'reference_reservation', 'observed'))

    def test_without_reference_no_compatibility_filter(self):
        store, exclusions, check = self.run_auto_mix(enabled=False)
        self.assertEqual(exclusions,[set()])
        check.assert_not_called()
        store.event.assert_not_called()

    def test_frozen_batch_is_unchanged(self):
        self.run_auto_mix(existing=dict(directory='delivery/batch',scope='simulation',rows_per_part=10,
                                        status='internal_verified'))

    def test_frozen_planning_batch_does_not_apply_new_filter(self):
        store, exclusions, check = self.run_auto_mix(existing=dict(
            directory='delivery/batch',scope='simulation',rows_per_part=10,status='planning'))
        check.assert_not_called()
        store.event.assert_not_called()
        self.assertEqual(exclusions,[set()])
