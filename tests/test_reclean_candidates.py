"""Correction behavior in a transactional fake, using only work/validation files."""
import copy
from hashlib import sha256
from datacollect.objects import Objects, text_key
from contextlib import contextmanager
import csv
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from datacollect.pipeline import FIELDS
from datacollect.store import ROOT
from scripts.reclean_candidates import CHECK, Conflict, reclean


class Counter:
    def count(self, text):
        return len(text)


class Connection:
    def __init__(self, store):
        self.store = store
        self.saved = None
        self.fail_commit = False

    def begin(self):
        self.saved = copy.deepcopy((self.store.records, self.store.events))

    def commit(self):
        if self.fail_commit:
            raise RuntimeError('simulated DB publication failure')
        self.saved = None

    def rollback(self):
        if self.saved is not None:
            self.store.records, self.store.events = self.saved
            self.saved = None


class FakeStore:
    def __init__(self, records):
        self.records = records
        self.texts = {}
        self.events = []
        self.protection = set()
        self.conn = Connection(self)
        self.read_only = False
        self.updated = 0

    def items(self, ids=None):
        return [dict(r) for i, r in sorted(self.records.items()) if ids is None or i in ids]

    def query(self, sql, args=()):
        if sql.startswith('START TRANSACTION'):
            self.read_only = True
            return []
        if sql.endswith('FOR UPDATE'):
            return [dict(item_id=args[0])]
        if sql.startswith('SELECT reason FROM data_review'):
            item_id, check = args
            return [dict(reason=e['reason']) for e in reversed(self.events)
                    if e['item_id'] == item_id and e['check_name'] == check][:1]
        if "check_name IN ('independent_quality','machine_quality')" in sql:
            kind = 'quality'
        elif 'FROM data_selection' in sql:
            kind = 'selection'
        elif 'FROM output_delivery_sample' in sql:
            kind = 'delivery'
        elif 'FROM data_collection_attempt' in sql:
            kind = 'working'
        else:
            raise AssertionError(sql)
        return [dict(item_id=args[0])] if kind in self.protection else []

    @contextmanager
    def group_lock(self, *args):
        yield {}

    def find_text(self, digest):
        return self.texts.get(digest)

    def bind_text(self, plan):
        if plan:
            self.texts[plan['text_sha256']] = dict(plan, text_id=plan.get('text_id', 2))
            return self.texts[plan['text_sha256']]['text_id']

    def execute(self, sql, args):
        if not sql.startswith('UPDATE data_candidate SET text_id='):
            raise AssertionError(sql)
        row = self.records[args[-1]]
        row.update(dict(zip(('text_id','status','processing_note','reason'), args[:-1])))
        if row['text_id']:
            row.update(next(t for t in self.texts.values() if t['text_id'] == row['text_id']))
        else:
            row.update(json.loads(row['processing_note'])['screened_out'], text_location=None)
        self.updated += 1

    def event(self, item_id, check, result, reason):
        self.events.append(dict(item_id=item_id, check_name=check, result=result, reason=reason))


def corrected_clean(raw, language=None):
    text = raw.decode().replace('sample at example dot org', 'ANON_EMAIL_1')
    return text, dict(anonymized_unique_values=dict(email=1))


class RecleanCandidatesTests(unittest.TestCase):
    def setUp(self):
        location = ROOT / 'work/validation'
        location.mkdir(parents=True, exist_ok=True)
        self.temporary = tempfile.TemporaryDirectory(dir=location, prefix='reclean-test-')
        self.addCleanup(self.temporary.cleanup)
        self.directory = Path(self.temporary.name)
        self.input = self.directory / 'manifest.csv'
        self.destination = self.directory / 'privacy'
        self.raw = self.directory / 'raw.txt'
        self.old = self.directory / 'old.txt'
        self.body = b'/* Contact: sample at example dot org */\n' + b'x' * 32750
        self.raw.write_bytes(self.body)
        self.old.write_bytes(self.body)
        registered = dict(channel='GitHub', project='example/project', kind='code', native_key='src/a.c',
                          url='https://raw.githubusercontent.com/example/project/release/src/a.c',
                          rights_url='https://github.com/example/project/blob/release/LICENSE',
                          domain='Compiler', primary_language='C', type='完整源码', expected_bytes=len(self.body))
        with self.input.open('w', newline='', encoding='utf-8') as stream:
            writer = csv.DictWriter(stream, fieldnames=FIELDS, lineterminator='\n')
            writer.writeheader()
            writer.writerow(registered)
        self.row = dict(registered, item_id=1, text_id=1, status='pending_review',
                        token_count=len(self.body), text_bytes=len(self.body), line_breaks=1,
                        raw_location=self.raw.name, text_location=self.old.name, attempts=1,
                        rights_location='licence', processing_note=json.dumps(dict(anonymized_unique_values={})),
                        reason='Original counted result')
        self.store = FakeStore({1: dict(self.row)})
        self.store.objects = Objects(self.directory)
        self.store.objects.put('licence', b'Fixture permissions')
        self.key = text_key(sha256(corrected_clean(self.body)[0].encode()).digest())
        self.clean_patch = patch('scripts.reclean_candidates.clean', corrected_clean)
        self.clean_patch.start()
        self.addCleanup(self.clean_patch.stop)

    def test_default_dry_run_has_no_body_or_database_mutations(self):
        result = reclean(self.store, self.input, Counter(), self.destination)
        self.assertEqual(result['changed_ids'], [1])
        self.assertEqual(result['downloaded_requests'], 0)
        self.assertTrue(self.store.read_only)
        self.assertEqual(self.store.records[1], self.row)
        self.assertFalse(self.destination.exists())
        self.assertNotIn('sample at example', json.dumps(result))
        self.assertEqual(result['objects'][0]['after_status'], 'pending_review')

    def test_apply_preserves_history_and_is_idempotent(self):
        result = reclean(self.store, self.input, Counter(), self.destination, True, 'Observed contact leak')
        self.assertEqual(result['corrected'], 1)
        target = self.directory / self.key
        self.assertEqual(target.read_bytes(), corrected_clean(self.body)[0].encode())
        self.assertEqual(self.raw.read_bytes(), self.body)
        self.assertEqual(self.old.read_bytes(), self.body)
        self.assertEqual(self.store.records[1]['attempts'], 1)
        self.assertEqual(self.store.records[1]['text_location'], self.key)
        evidence = json.loads(self.store.events[0]['reason'])
        self.assertEqual(evidence['old_text_location'], self.old.name)
        self.assertEqual(evidence['old_reason'], 'Original counted result')
        self.assertEqual(self.store.events[0]['check_name'], CHECK)
        rerun = reclean(self.store, self.input, Counter(), self.destination, True, 'Observed contact leak')
        self.assertEqual(rerun['objects'][0]['result'], 'already_corrected')
        self.assertEqual(len(self.store.events), 1)

    def test_conflicts_do_not_change_protected_objects(self):
        for protection in ('quality', 'selection', 'delivery', 'working'):
            with self.subTest(protection=protection):
                self.store.protection = {protection}
                result = reclean(self.store, self.input, Counter(), self.destination, True, 'Observed contact leak')
                self.assertEqual(result['conflicts'], 1)
                self.assertEqual(self.store.records[1], self.row)
                self.assertFalse(self.destination.exists())

    def test_new_same_body_is_bound_without_changing_other_source(self):
        new = corrected_clean(self.body)[0].encode()
        self.store.objects.put(self.key, new)
        self.store.texts[sha256(new).digest()] = dict(text_id=42, text_sha256=sha256(new).digest(), text_location=self.key, text_bytes=len(new),
                                                     line_breaks=new.count(b'\n'), token_count=len(new))
        self.store.records[2] = dict(self.row, item_id=2, native_key='src/b.c', text_id=42, text_location=self.key)
        before = self.store.records[2].copy()
        result = reclean(self.store, self.input, Counter(), self.destination, True, 'Observed contact leak')
        self.assertEqual(result['corrected'], 1)
        self.assertEqual(self.store.records[1]['text_id'], 42)
        self.assertEqual(before, self.store.records[2])

    def test_commit_failure_retains_old_reference_and_allows_exact_retry(self):
        self.store.conn.fail_commit = True
        result = reclean(self.store, self.input, Counter(), self.destination, True, 'Observed contact leak')
        self.assertEqual(result['conflicts'], 1)
        self.assertEqual(self.store.records[1], self.row)
        self.assertEqual(self.old.read_bytes(), self.body)
        self.assertTrue((self.directory / self.key).exists())
        self.assertEqual(self.store.events, [])
        self.store.conn.fail_commit = False
        retried = reclean(self.store, self.input, Counter(), self.destination, True, 'Observed contact leak')
        self.assertEqual(retried['corrected'], 1)
        self.assertEqual(len(self.store.events), 1)

    def test_missing_registration_is_not_silent_success(self):
        self.store.records.clear()
        result = reclean(self.store, self.input, Counter(), self.destination)
        self.assertEqual(result['conflicts'], 1)
        self.assertEqual(result['objects'], [{'result': 'not_registered'}])

    def test_apply_requires_explicit_reason_and_directory(self):
        with self.assertRaises(Conflict):
            reclean(self.store, self.input, Counter(), apply=True, reason='Observed')
        with self.assertRaises(Conflict):
            reclean(self.store, self.input, Counter(), self.destination, True, ' ')

    def test_length_is_recomputed_after_actual_cleaning(self):
        body = b'x' * (32767 - len(b'ANON_EMAIL_1')) + b'sample at example dot org'
        self.raw.write_bytes(body)
        self.old.write_bytes(body)
        self.row.update(expected_bytes=len(body), text_bytes=len(body), token_count=len(body), line_breaks=0)
        self.store.records[1] = dict(self.row)
        with self.input.open('w', newline='', encoding='utf-8') as stream:
            writer = csv.DictWriter(stream, fieldnames=FIELDS, lineterminator='\n')
            writer.writeheader()
            writer.writerow({field: self.row[field] for field in FIELDS})
        result = reclean(self.store, self.input, Counter(), self.destination, True, 'Observed contact leak')
        self.assertEqual(result['corrected'], 1)
        self.assertEqual(self.store.records[1]['token_count'], 32767)
        self.assertEqual(self.store.records[1]['status'], 'boundary')


if __name__ == '__main__':
    unittest.main()
