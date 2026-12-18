"""Opt-in delivery regressions; keep synthetic evidence in the engine test database.

Run only with DATACOLLECT_MYSQL_TESTS=1 and
DATACOLLECT_DB_NAME=datacollect_engine_test. Every test retains its own directory
under work/engine-test; no real collection, network access or ledger cleanup.
"""
import os
import json
from contextlib import contextmanager
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from datacollect.delivery import export_delivery, verify_delivery
from datacollect.pipeline import process, write_once
from datacollect.selection import record_quality
from datacollect.store import Store, WORK
from datacollect.text import clean


class FixtureCounter:
    """The fixture tests source identity, not tokenizer implementation."""

    def count(self, text):
        return 32768


@unittest.skipUnless(
    os.environ.get('DATACOLLECT_MYSQL_TESTS') == '1'
    and os.environ.get('DATACOLLECT_DB_NAME') == 'datacollect_engine_test',
    'Requires explicit MySQL test opt-in and datacollect_engine_test database',
)
class DeliveryReviewTests(unittest.TestCase):
    def setUp(self):
        # Do not substitute a database name here: a caller targeting a real
        # database must skip before Store can establish any connection.
        self.assertEqual(os.environ.get('DATACOLLECT_DB_NAME'), 'datacollect_engine_test')
        base = WORK / 'engine-test'
        base.mkdir(parents=True, exist_ok=True)
        self.directory = Path(tempfile.mkdtemp(prefix='delivery-review-', dir=base))
        environment = patch.dict(os.environ, {'DATACOLLECT_WORK_ROOT': str(self.directory)})
        environment.start()
        self.addCleanup(environment.stop)
        no_network = patch('datacollect.pipeline.build_opener',
                           side_effect=AssertionError('Regression fixtures cannot fetch from network'))
        no_network.start()
        self.addCleanup(no_network.stop)
        self.store = Store()
        self.store.init()
        self.addCleanup(self.store.close)
        self.assertEqual(self.store.database, 'datacollect_engine_test')
        self.assertTrue(self.store.simulation)
        self.counter = FixtureCounter()
        self.project = f'fixtures/{self.directory.name}'

    def fixture(self, native_key='body.py', passed=True, body=None):
        raw = body or (f'# Synthetic fixture {self.project}/{native_key}\n'
               'value = "alpha"\n').encode('utf-8')
        item_id = self.store.register({
            'channel': 'GitHub', 'project': self.project, 'kind': 'code',
            'native_key': native_key,
            'url': f'https://raw.githubusercontent.com/{self.project}/main/{native_key}',
            'rights_url': f'https://github.com/{self.project}/blob/main/LICENSE',
            'domain': 'Test', 'primary_language': 'Python', 'type': 'fixture',
            'expected_bytes': len(raw),
        }, sample_group='test')
        raw_path = self.directory / 'raw' / f'{item_id}.txt'
        write_once(raw_path, raw)
        row = self.store.claim([item_id], 'delivery-regression-fixture')
        self.assertIsNotNone(row)
        process(self.store, row, self.counter)
        current = self.store.items([item_id])[0]
        self.assertEqual(current['sample_group'], 'test')
        self.assertIn(current['status'], ('pending_review', 'duplicate'))
        self.assertEqual(Path(current['text_location']).read_text(), clean(raw)[0])
        requests = self.store.query('SELECT requests FROM data_collection_attempt WHERE item_id=%s', (item_id,))
        self.assertEqual([r['requests'] for r in requests], [0])
        if passed:
            self.quality(item_id, 'passed')
        return item_id

    def quality(self, item_id, decision):
        return record_quality(self.store, item_id, decision, 'synthetic-regression-reviewer',
                              'Simulation fixture only; no real quality or procurement acceptance',
                              self.counter)

    def batch_name(self, suffix):
        return f'{self.directory.name}-{suffix}'

    def export(self, item_id, suffix='delivery', directory=None, ids=None):
        return export_delivery(self.store, self.batch_name(suffix),
                               [item_id] if ids is None else ids,
                               directory or self.directory / suffix,
                               1, self.counter)

    def assignments(self, item_id):
        return self.store.query('SELECT * FROM output_delivery_sample WHERE item_id=%s', (item_id,))

    def rewrite_same_size_body(self, item_id):
        row = self.store.items([item_id])[0]
        path = Path(row['text_location'])
        old = path.read_bytes()
        changed = old.replace(b'"alpha"', b'"bravo"')
        self.assertNotEqual(old, changed)
        self.assertEqual(len(old), len(changed))
        self.assertEqual(old.count(b'\n'), changed.count(b'\n'))
        self.assertEqual(self.counter.count(old.decode()), self.counter.count(changed.decode()))
        path.write_bytes(changed)

    def test_unknown_later_id_leaves_no_assignment_and_record_can_export(self):
        item_id = self.fixture()
        unknown = 9223372036854775807
        self.assertEqual(self.store.items([unknown]), [])
        with self.assertRaises(ValueError):
            self.export(item_id, suffix='unknown', ids=[item_id, unknown])
        self.assertEqual(self.assignments(item_id), [])
        stats = self.export(item_id, suffix='corrected')
        self.assertEqual(stats['rows'], 1)
        self.assertEqual(verify_delivery(self.store, self.batch_name('corrected'), self.counter)['rows'], 1)

    def test_nonempty_output_leaves_no_assignment_and_record_can_export(self):
        item_id = self.fixture()
        output = self.directory / 'occupied'
        output.mkdir()
        marker = output / 'existing-evidence.txt'
        marker.write_text('Preserve existing evidence.\n')
        with self.assertRaises(ValueError):
            self.export(item_id, suffix='occupied', directory=output)
        self.assertEqual(marker.read_text(), 'Preserve existing evidence.\n')
        self.assertEqual(self.assignments(item_id), [])
        # A fresh output path corrects the request without deleting old evidence.
        self.assertEqual(self.export(item_id, suffix='corrected')['rows'], 1)

    def test_same_size_body_rewrite_cannot_export_even_after_passed_review(self):
        item_id = self.fixture()
        self.rewrite_same_size_body(item_id)
        with self.assertRaises(ValueError):
            self.export(item_id)

    def test_same_size_body_rewrite_cannot_pass_quality_review(self):
        item_id = self.fixture(passed=False)
        self.rewrite_same_size_body(item_id)
        with self.assertRaises(ValueError):
            self.quality(item_id, 'passed')
        reviews = self.store.query("SELECT review_id FROM data_review WHERE item_id=%s "
                                   "AND check_name='independent_quality' AND result='passed'", (item_id,))
        self.assertEqual(reviews, [])
        self.assertEqual(self.assignments(item_id), [])

    def test_repeated_pass_stays_verifiable_then_rejection_requires_correction(self):
        item_id = self.fixture()
        self.export(item_id)
        original_assignment = self.assignments(item_id)
        self.assertEqual(len(original_assignment), 1)
        self.quality(item_id, 'passed')
        self.assertEqual(self.assignments(item_id), original_assignment)
        self.assertEqual(verify_delivery(self.store, self.batch_name('delivery'), self.counter)['rows'], 1)
        self.quality(item_id, 'rejected')
        batch = self.store.query('SELECT status FROM output_delivery_batch WHERE name=%s',
                                 (self.batch_name('delivery').encode(),))[0]
        self.assertEqual(batch['status'], 'correction_required')
        self.assertEqual(self.assignments(item_id), original_assignment)
        with self.assertRaises(ValueError):
            verify_delivery(self.store, self.batch_name('delivery'), self.counter)

    def test_export_reuses_one_disk_scan_but_independent_verify_scans_again(self):
        from datacollect import delivery
        item = self.fixture()
        with patch.object(delivery, 'scan', wraps=delivery.scan) as scan:
            self.assertEqual(self.export(item)['rows'], 1)
            self.assertEqual(scan.call_count, 1)
            self.assertEqual(verify_delivery(self.store, self.batch_name('delivery'), self.counter)['rows'], 1)
            self.assertEqual(scan.call_count, 2)

    def test_forged_extra_report_detail_is_detected(self):
        item_id = self.fixture()
        self.export(item_id)
        report = self.directory / 'delivery' / '质检抽检报告.md'
        with report.open('a', encoding='utf-8') as stream:
            stream.write('| dc-9223372036854775807 | data/part-000001.jsonl | 2 | 9223372036854775807 |\n')
        with self.assertRaises(ValueError):
            verify_delivery(self.store, self.batch_name('delivery'), self.counter)

    def test_optional_verified_metadata_and_assignment_immutability(self):
        item_id = self.fixture()
        self.store.set_metadata(item_id, public_date='2024-05-01', author='Example Organization',
                                vuln_related=False, reviewer='fixture', basis='Synthetic verified facts')
        self.store.init()
        self.store.init()
        self.export(item_id)
        path = self.directory/'delivery/data/part-000001.jsonl'
        meta = json.loads(path.read_text())['meta']
        self.assertEqual(meta['public_date'], '2024-05-01')
        self.assertIs(meta['vuln_related'], False)
        self.assertEqual(meta['author'], 'Example Organization')
        with self.assertRaises(ValueError):
            self.store.set_metadata(item_id, author='Changed', reviewer='fixture', basis='Changed')
        self.assertEqual(verify_delivery(self.store, self.batch_name('delivery'), self.counter)['rows'], 1)

    def test_legacy_report_name_read_only_verification(self):
        item_id = self.fixture()
        self.export(item_id)
        directory = self.directory/'delivery'
        new = directory/'质检抽检报告.md'
        old = directory/'质检报告.md'
        new.rename(old)
        with self.assertRaises(ValueError):
            verify_delivery(self.store, self.batch_name('delivery'), self.counter)
        readme=directory/'README.md'
        readme.write_text(readme.read_text().replace('metadata.csv、质检抽检报告.md、readback.json',
                                                   'metadata.csv、质检报告.md、readback.json'))
        before = {p.name: p.read_bytes() for p in directory.iterdir() if p.is_file()}
        self.assertEqual(verify_delivery(self.store, self.batch_name('delivery'), self.counter)['rows'], 1)
        self.assertEqual(before, {p.name: p.read_bytes() for p in directory.iterdir() if p.is_file()})
        self.assertFalse(new.exists())

    def test_hold_one_object_does_not_block_other_selected_object(self):
        held = self.fixture('held.py')
        good = self.fixture('good.py')
        self.store.event(held, 'rights', 'rights_hold', 'Synthetic unresolved rights')
        self.assertEqual(self.export(good, ids=[held, good])['rows'], 1)
        self.assertEqual(self.assignments(held), [])
        self.assertEqual(len(self.assignments(good)), 1)

    def test_real_and_simulation_same_body_are_separate(self):
        raw = f'# Mixed scope fixture {self.project}\nvalue = "alpha"\n'.encode()
        simulated = self.fixture('simulation.py', body=raw)
        self.export(simulated, suffix='simulation')
        real = self.fixture('real.py', passed=False, body=raw)
        self.store.execute("UPDATE data_candidate SET sample_group='other',status='pending_review',duplicate_of=NULL WHERE item_id=%s", (real,))
        self.store.simulation = False
        try:
            self.quality(real, 'passed')
            self.assertEqual(self.export(real, suffix='real')['rows'], 1)
            self.assertEqual(verify_delivery(self.store, self.batch_name('real'), self.counter)['rows'], 1)
            self.store.simulation = True
            self.assertEqual(verify_delivery(self.store, self.batch_name('simulation'), self.counter)['rows'], 1)
        finally:
            self.store.simulation = True

    def test_real_groups_share_cross_batch_duplicate_scope(self):
        raw=f'# Real cross-group fixture {self.project}\nvalue = 42\n'.encode()
        first=self.fixture('first-real.py',passed=False,body=raw)
        self.store.execute("UPDATE data_candidate SET sample_group='first' WHERE item_id=%s",(first,))
        self.store.simulation=False
        try:
            self.quality(first,'passed')
            self.export(first,suffix='first-real')
            self.store.simulation=True
            second=self.fixture('second-real.py',passed=False,body=raw)
            self.store.execute("UPDATE data_candidate SET sample_group='second' WHERE item_id=%s",(second,))
            self.store.simulation=False
            self.quality(second,'passed')
            # Deliberately forge a second selected representative to exercise reserve,
            # independent of the selection layer's own duplicate protection.
            self.store.execute("UPDATE data_candidate SET status='selected',duplicate_of=NULL WHERE item_id=%s",(second,))
            self.store.execute("UPDATE data_selection SET status='selected' WHERE item_id=%s",(second,))
            with self.assertRaises(ValueError):self.export(second,suffix='second-real')
            self.assertEqual(self.assignments(second),[])
            self.assertEqual(verify_delivery(self.store,self.batch_name('first-real'),self.counter)['rows'],1)
        finally:
            self.store.simulation=True

    def test_personal_information_url_blocked_before_part_publication(self):
        item_id = self.fixture()
        self.store.execute('UPDATE data_candidate SET url=%s WHERE item_id=%s',
                           ('https://example.org/?email=person@example.org', item_id))
        with self.assertRaises(ValueError):
            self.export(item_id)
        self.assertFalse((self.directory/'delivery/data/part-000001.jsonl').exists())

    def test_invalid_unassigned_originals_do_not_block_independent_object(self):
        for damage in ('same_size_change', 'missing_final', 'invalid_raw'):
            with self.subTest(damage=damage):
                bad=self.fixture(damage+'-bad.py')
                good=self.fixture(damage+'-good.py')
                row=self.store.items([bad])[0]
                raw_path=Path(row['raw_location'])
                text_path=Path(row['text_location'])
                read_bytes=Path.read_bytes
                def damaged_read(path):
                    if path==text_path and damage=='missing_final':
                        raise FileNotFoundError('Synthetic scoped missing final body')
                    if path==raw_path and damage=='invalid_raw':
                        return b'\xff'*row['expected_bytes']
                    body=read_bytes(path)
                    if path==text_path and damage=='same_size_change':
                        return body.replace(b'"alpha"',b'"bravo"')
                    return body
                # Limit damage to this export call. Persistent engine-test records
                # and their originals remain readable for subsequent test runs.
                with patch.object(Path,'read_bytes',damaged_read):
                    self.assertEqual(self.export(good,suffix=damage,ids=[bad,good])['rows'],1)
                    self.assertEqual(self.assignments(bad),[])
                    reasons=self.store.query("SELECT reason FROM data_review WHERE item_id=%s AND check_name='delivery_validation'",(bad,))
                    self.assertTrue(reasons)
                    proof=json.loads(reasons[-1]['reason'])
                    self.assertEqual(proof['stage'],'eligibility')
                    self.assertNotIn(row['raw_location'],reasons[-1]['reason'])
                    with self.assertRaisesRegex(ValueError,'No qualified'):
                        self.export(bad,suffix=damage+'-only-bad')
                self.assertEqual(text_path.read_bytes(),clean(raw_path.read_bytes())[0].encode())

    def test_new_hold_before_locked_validation_skips_only_that_object(self):
        held=self.fixture('late-held.py')
        good=self.fixture('late-good.py')
        original=self.store.group_lock
        observed=[]
        @contextmanager
        def add_hold(*args):
            with original(*args) as metrics:
                if not observed:
                    self.store.event(held,'rights','rights_hold','Synthetic late rights evidence')
                    observed.append(held)
                yield metrics
        with patch.object(self.store,'group_lock',side_effect=add_hold):
            self.assertEqual(self.export(good,ids=[held,good])['rows'],1)
        self.assertEqual(self.assignments(held),[])
        records=self.store.query("SELECT reason FROM data_review WHERE item_id=%s AND check_name='delivery_validation'",(held,))
        self.assertEqual(json.loads(records[-1]['reason'])['stage'],'locked_eligibility_or_metadata')

    def test_quality_replays_unchanged_original_once_and_rejects_mid_review_change(self):
        from datacollect import selection
        one = self.fixture('quality-one.py', passed=False)
        with patch.object(selection, 'clean', wraps=selection.clean) as clean_call:
            self.assertEqual(self.quality(one, 'passed')['selected_item_id'], one)
            self.assertEqual(clean_call.call_count, 1)
        two = self.fixture('quality-two.py', passed=False)
        raw = Path(self.store.items([two])[0]['raw_location'])
        group_lock = self.store.group_lock

        @contextmanager
        def change_before_lock(*args):
            raw.write_bytes(raw.read_bytes().replace(b'alpha', b'bravo'))
            with group_lock(*args) as lock:
                yield lock

        with patch.object(self.store, 'group_lock', side_effect=change_before_lock):
            with self.assertRaisesRegex(ValueError, 'Original or cleaning language changed'):
                self.quality(two, 'passed')
        self.assertIsNone(selection.latest_quality(self.store, two))
        self.assertEqual(self.assignments(two), [])

    def test_readback_rejects_equal_but_wrong_json_types(self):
        item = self.fixture()
        self.export(item)
        part = self.directory / 'delivery' / 'data' / 'part-000001.jsonl'
        original = part.read_text()
        for key, value in [('token_count', 32768.0), ('is_truncated', 0)]:
            with self.subTest(key=key):
                obj = json.loads(original)
                obj['meta'][key] = value
                part.write_text(json.dumps(obj, ensure_ascii=False, separators=(',', ':')) + '\n')
                with self.assertRaises(ValueError):
                    verify_delivery(self.store, self.batch_name('delivery'), self.counter)
        part.write_text(original)
        self.assertEqual(verify_delivery(self.store, self.batch_name('delivery'), self.counter)['rows'], 1)

    def test_reserve_reuses_clean_only_and_independent_readback_recleans(self):
        from datacollect import selection
        item = self.fixture()
        with patch.object(selection, 'clean', wraps=selection.clean) as clean_call:
            self.assertEqual(self.export(item)['rows'], 1)
            self.assertEqual(clean_call.call_count, 3)
            verify_delivery(self.store, self.batch_name('delivery'), self.counter)
            self.assertEqual(clean_call.call_count, 4)

    def test_equal_length_original_or_final_change_after_preflight_is_skipped(self):
        for changed_path in ('raw_location', 'text_location'):
            with self.subTest(changed_path=changed_path):
                bad = self.fixture('bad-race-' + changed_path + '.py')
                good = self.fixture('good-race-' + changed_path + '.py')
                target = Path(self.store.items([bad])[0][changed_path])
                original = self.store.group_lock
                read = Path.read_bytes
                locked = False

                @contextmanager
                def locked_group(*args):
                    nonlocal locked
                    with original(*args) as metrics:
                        locked = True
                        try:
                            yield metrics
                        finally:
                            locked = False

                def change_only_in_lock(path):
                    data = read(path)
                    if path == target and locked:
                        return data.replace(b'"alpha"', b'"bravo"')
                    return data

                with patch.object(self.store, 'group_lock', side_effect=locked_group):
                    with patch.object(Path, 'read_bytes', change_only_in_lock):
                        self.assertEqual(self.export(good, suffix=changed_path, ids=[bad, good])['rows'], 1)
                self.assertEqual(self.assignments(bad), [])
                self.assertEqual(len(self.assignments(good)), 1)
                rows = self.store.query("SELECT reason FROM data_review WHERE item_id=%s AND check_name='delivery_validation'", (bad,))
                self.assertEqual(json.loads(rows[-1]['reason'])['stage'], 'locked_eligibility_or_metadata')

    def test_existing_assigned_anomaly_preserves_old_part_and_allows_new_object(self):
        old=self.fixture('assigned.py')
        self.export(old,suffix='assigned')
        mapping=self.assignments(old)
        part=self.directory/'assigned/data/part-000001.jsonl'
        original=part.read_bytes()
        self.rewrite_same_size_body(old)
        good=self.fixture('new-independent.py')
        self.assertEqual(self.export(good,suffix='independent',ids=[old,good])['rows'],1)
        self.assertEqual(self.assignments(old),mapping)
        self.assertEqual(part.read_bytes(),original)
        with self.assertRaises(ValueError):
            verify_delivery(self.store,self.batch_name('assigned'),self.counter)


if __name__ == '__main__':
    unittest.main()
