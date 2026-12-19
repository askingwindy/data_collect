import copy
from contextlib import ExitStack
from dataclasses import replace
from decimal import Decimal
import json
import unittest
from unittest.mock import MagicMock, patch

from datacollect import pair_review
from datacollect.text_review import parse_text_issues

COMPLETE = pair_review.complete
CONSUME = pair_review.consume
from datacollect.llm_adapter import Adapter, Config, payload, parse_answer, http_transport


def config(**values):
    return replace(Config(endpoint='http://localhost:8000/v1/chat/completions', model='local-mock',
                          budget='1', max_calls=2, input_per_million='1', output_per_million='2', currency='CNY'), **values)


def evidence():
    return dict(text='NEVER SEND FULL BODY', path='/private/body.txt', ids=[1, 2],
                differences=dict(secret='DO NOT SEND', snippets=[dict(kind='difference',
                left=dict(start=10, end=11, text='first();\nsecond();', path='/private/a'),
                right=dict(start=20, end=21, text='changed();\nsecond();'))]))


def response(*, usage=True, refs=None, decision='independent'):
    value = dict(choices=[dict(message=dict(content=json.dumps(dict(decision=decision, reason='local differences',
                 references=refs if refs is not None else [dict(side='left', start=10, end=11)]))))])
    if usage:
        value['usage'] = dict(prompt_tokens=100, completion_tokens=20, total_tokens=120)
    return json.dumps(value).encode()


class LedgerStore:
    database = 'isolated_mock'

    def __init__(self):
        self.conn = MagicMock()
        self.rows = []
        self.objects = MagicMock()

    def query(self, sql, args=()):
        if 'GET_LOCK' in sql:
            return [dict(acquired=1)]
        if 'RELEASE_LOCK' in sql:
            return []
        if "check_name='pair_llm_call'" in sql:
            return copy.deepcopy(self.rows)
        raise AssertionError(sql)

    def execute(self, sql, args):
        if sql.startswith('INSERT INTO data_review'):
            self.rows.append(dict(review_id=len(self.rows)+1, reason=args[3], result=args[2]))
            return len(self.rows)
        if sql.startswith('UPDATE data_review'):
            result, reason, number = args
            self.rows[number-1].update(reason=reason, result=result)
            return number
        raise AssertionError(sql)


class AdapterTests(unittest.TestCase):
    def setUp(self):
        self.store = LedgerStore()
        self.task = dict(task_id=7, attempt_no=1, text_id_a=1, text_id_b=2,
                         evidence_sha256=b'a'*32)
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        self.claim = self.stack.enter_context(patch.object(pair_review, 'claim', return_value=self.task))
        self.stack.enter_context(patch.object(pair_review, 'evidence', return_value=evidence()))
        self.stack.enter_context(patch.object(pair_review, 'check_hashes'))
        self.stack.enter_context(patch.object(pair_review, 'require_current'))
        self.complete = self.stack.enter_context(patch.object(pair_review, 'complete', return_value=11))
        self.retry = self.stack.enter_context(patch.object(pair_review, 'retry'))

    def test_whitelist_excludes_full_body_paths_ids_and_unbounded_fields(self):
        raw, snippets = payload(evidence(), config())
        sent = json.loads(raw)['messages'][1]['content']
        self.assertNotIn('NEVER SEND', sent)
        self.assertNotIn('/private', sent)
        self.assertNotIn('DO NOT SEND', sent)
        self.assertEqual(json.loads(sent), dict(snippets=snippets))
        self.assertIn('first();', sent)

    def test_missing_invalid_and_excessive_snippets_do_not_dispatch(self):
        for snippets in ([], [dict(kind='difference')], evidence()['differences']['snippets']*13):
            with self.subTest(snippets=len(snippets)):
                record = evidence()
                record['differences']['snippets'] = snippets
                with self.assertRaises(ValueError):
                    payload(record, config())
        with self.assertRaises(ValueError):
            payload(evidence(), config(max_request_bytes=1))

    def test_valid_response_records_usage_cost_and_always_human(self):
        transport = MagicMock(return_value=response())
        adapter = Adapter(config(), transport=transport)
        result = adapter.consume(self.store, 'worker')
        self.assertTrue(result['human_required'])
        self.assertEqual(result['decision'], 'independent')
        self.assertTrue(self.complete.call_args.kwargs['human_only'])
        saved = json.loads(self.store.rows[0]['reason'])
        self.assertEqual((saved['prompt_tokens'], saved['completion_tokens'], saved['total_tokens']), (100, 20, 120))
        self.assertEqual(Decimal(saved['cost_actual']), Decimal('0.00014'))
        self.assertEqual(saved['cost_accounted'], saved['cost_actual'])
        self.store.objects.read.assert_not_called()
        self.retry.assert_not_called()

    def test_dispatch_starts_only_after_committed_unknown_receipt(self):
        def transport(cfg, raw):
            self.store.conn.commit.assert_called()
            receipt = json.loads(self.store.rows[0]['reason'])
            self.assertEqual(receipt['state'], 'unknown')
            self.assertEqual(receipt['cost_accounted'], receipt['cost_reserved'])
            return response()
        Adapter(config(), transport=transport).consume(self.store, 'worker')

    def test_http_transport_one_post_and_bounded_read_without_network(self):
        stream = MagicMock()
        stream.read.return_value = response()
        opener = MagicMock()
        opener.open.return_value.__enter__.return_value = stream
        with patch('datacollect.llm_adapter.build_opener', return_value=opener), \
                patch.dict('os.environ', {'DATACOLLECT_LLM_API_KEY': 'mock-secret'}):
            self.assertEqual(http_transport(config(allow_network=True), b'{}'), response())
        opener.open.assert_called_once()
        request = opener.open.call_args.args[0]
        self.assertEqual(request.method, 'POST')
        self.assertEqual(request.get_header('Authorization'), 'Bearer mock-secret')
        stream.read.assert_called_once_with(config().max_response_bytes+1)

    def test_busy_budget_lock_does_not_claim(self):
        with patch.object(self.store, 'query', return_value=[dict(acquired=0)]):
            result = Adapter(config(), transport=MagicMock()).consume(self.store, 'worker')
        self.assertEqual(result['status'], 'budget_busy')
        self.claim.assert_not_called()

    def test_call_and_budget_limits_never_claim(self):
        for cfg in (config(budget='0'), config(max_calls=1)):
            self.claim.reset_mock()
            adapter = Adapter(cfg, transport=MagicMock(return_value=response()))
            if cfg.max_calls == 1:
                adapter.consume(self.store, 'worker')
                self.claim.reset_mock()
            result = adapter.consume(self.store, 'worker')
            self.assertEqual(result['status'], 'budget_exhausted')
            self.claim.assert_not_called()

    def test_unknown_timeout_consumes_reservation_and_never_resends(self):
        transport = MagicMock(side_effect=TimeoutError('PRIVATE ENDPOINT OR KEY'))
        adapter = Adapter(config(), transport=transport)
        first = adapter.consume(self.store, 'worker')
        saved = json.loads(self.store.rows[0]['reason'])
        self.assertEqual(saved['state'], 'unknown')
        self.assertIsNone(saved['prompt_tokens'])
        self.assertEqual(saved['cost_accounted'], saved['cost_reserved'])
        self.assertNotIn('PRIVATE', self.store.rows[0]['reason'])
        second = Adapter(config(), transport=transport).consume(self.store, 'restart')
        self.assertEqual((first['decision'], second['decision']), ('insufficient', 'insufficient'))
        self.assertEqual(transport.call_count, 1)

    def test_crash_after_reservation_does_not_resend_on_restart(self):
        transport = MagicMock(side_effect=KeyboardInterrupt())
        with self.assertRaises(KeyboardInterrupt):
            Adapter(config(), transport=transport).consume(self.store, 'worker')
        receipt = json.loads(self.store.rows[0]['reason'])
        self.assertEqual(receipt['state'], 'unknown')
        again = MagicMock(return_value=response())
        result = Adapter(config(), transport=again).consume(self.store, 'restart')
        self.assertEqual(result['decision'], 'insufficient')
        again.assert_not_called()

    def test_missing_usage_conservatively_keeps_reservation(self):
        Adapter(config(), transport=MagicMock(return_value=response(usage=False))).consume(self.store, 'worker')
        receipt = json.loads(self.store.rows[0]['reason'])
        self.assertIsNone(receipt['cost_actual'])
        self.assertEqual(receipt['cost_accounted'], receipt['cost_reserved'])

    def test_invalid_response_keeps_observed_usage_and_manual_hold(self):
        result = Adapter(config(), transport=MagicMock(return_value=response(refs=[dict(side='right', start=999, end=999)]))).consume(self.store, 'worker')
        self.assertEqual(result['decision'], 'insufficient')
        receipt = json.loads(self.store.rows[0]['reason'])
        self.assertEqual(receipt['prompt_tokens'], 100)
        self.assertEqual(receipt['error'], 'ValueError')

    def test_no_receipt_written_or_call_made_for_missing_evidence(self):
        self.stack.enter_context(patch.object(pair_review, 'evidence', side_effect=ValueError('missing')))
        transport = MagicMock()
        result = Adapter(config(), transport=transport).consume(self.store, 'worker')
        self.assertEqual(result['status'], 'queued')
        self.assertFalse(self.store.rows)
        transport.assert_not_called()

    def test_changed_evidence_does_not_replay_old_advice(self):
        adapter = Adapter(config(), transport=MagicMock(return_value=response()))
        adapter.consume(self.store, 'worker')
        self.task['evidence_sha256'] = b'b'*32
        result = adapter.consume(self.store, 'restart')
        self.assertEqual(result['decision'], 'insufficient')
        self.assertEqual(adapter.transport.call_count, 1)

    def test_human_advice_is_a_persistent_resolvable_hold(self):
        store = MagicMock()
        store.execute.return_value = 21
        task = dict(self.task, worker='worker', evidence_key='pairs/example.json')
        with patch.object(pair_review, 'finish') as finish:
            result = COMPLETE(store, task, dict(decision='independent', reason='local advice'), human_only=True)
        args = store.execute.call_args.args[1]
        self.assertEqual(args[2], 'hold')
        proof = json.loads(args[3])
        self.assertEqual(proof['advice'], 'independent')
        finding = dict(review_id=21, text_id=1, related_text_id=2, check_name='pair_model',
                       result='hold', reason=args[3])
        self.assertEqual(parse_text_issues([finding])[0], [finding])
        finish.assert_called_once_with(store, task, 21, hold=True)

    def test_legacy_mock_callback_still_uses_ordinary_consume(self):
        model = MagicMock(return_value=dict(decision='independent', reason='legacy'))
        result = CONSUME(self.store, 'worker', model)
        self.assertEqual(result['decision'], 'independent')
        model.assert_called_once()
        self.assertFalse(self.complete.call_args.kwargs)

    def test_default_network_off_before_claim(self):
        with self.assertRaisesRegex(ValueError, 'disabled'):
            Adapter(config()).consume(self.store, 'worker')
        self.claim.assert_not_called()

    def test_config_validates_prices_limits_and_endpoint(self):
        for values in (dict(budget='NaN'), dict(max_calls=True), dict(input_per_million='0'),
                       dict(endpoint='http://key:secret@localhost/v1/chat/completions'),
                       dict(timeout_seconds=float('nan')), dict(max_request_bytes=100000)):
            with self.subTest(values=values), self.assertRaises(ValueError):
                config(**values)

    def test_logic5_match_is_only_a_location_anchor(self):
        record = evidence()
        record['differences']['snippets'][0]['kind'] = 'logic5_match'
        raw, snippets = payload(record, config())
        self.assertEqual(snippets[0]['kind'], 'logic5_match')
        self.assertIn('never proof of common origin', raw.decode())

    def test_references_must_stay_within_supplied_lines(self):
        raw, snippets = payload(evidence(), config())
        with self.assertRaises(ValueError):
            parse_answer(json.loads(response(refs=[])), snippets)
        self.assertEqual(parse_answer(json.loads(response()), snippets)['decision'], 'independent')


if __name__ == '__main__':
    unittest.main()
