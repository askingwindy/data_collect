"""Offline companion-file tests and opt-in delivery regressions.

Run DeliveryReviewTests only with DATACOLLECT_MYSQL_TESTS=1 and
DATACOLLECT_DB_NAME=datacollect_engine_test. Every test retains its own directory
under work/engine-test; no real collection, network access or ledger cleanup.
"""
import csv
import os
import json
from contextlib import contextmanager
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from datacollect import delivery, sampling
from datacollect.delivery import export_delivery, verify_delivery
from datacollect.objects import Objects
from scripts.audit_rebuild import audit
from datacollect.selection import record_quality
from datacollect.store import Store
from datacollect.sampling import FIELDS
from datacollect.assembly import build
from tests.release_fixtures import register_material


class FixtureCounter:
    """The fixture tests source identity, not tokenizer implementation."""

    def count(self, text):
        return 32768


class DeliveryFileTests(unittest.TestCase):
    def test_history_checks_same_project_cross_line_even_without_signature_hits(self):
        from datacollect.machine_review import History
        from tests.assembly_fixtures import material
        from tests.release_fixtures import local_row

        body = ''.join(f'value_{i} = process_{i}(source_{i})\n' for i in range(100))
        repo, pr = [local_row(self.folder, kind, material(kind, text=body)) for kind in ('repo', 'pr')]
        for old, new, name in [(repo, pr, 'part-000001.jsonl'), (pr, repo, '原生代码长文_00001.jsonl')]:
            folder = self.folder / old['kind']
            folder.mkdir()
            sample = delivery.formal_sample(old, Path(old['text_location']).read_text())
            (folder / name).write_text(json.dumps(sample) + '\n')
            history = History([folder])
            text = Path(new['text_location']).read_text()
            with patch.object(history, 'keys', return_value=()):
                self.assertEqual(history.matches(new, text), [sample['id']])
                self.assertEqual(history.matches(new, 'different content'), [])
                self.assertEqual(history.matches(dict(new, project='other/project'), text), [])

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.folder = Path(tmp.name) / 'delivery' / 'fixture'
        self.store = Mock(objects=Objects(tmp.name))
        self.review = dict(part_no=1, line_no=1, review_id=7, sample_id='a' * 64, check_name='machine_quality')
        self.store.query.return_value = [self.review]
        self.batch = dict(batch_id=1, name='fixture', scope='simulation', directory='delivery/fixture',
                          rows_per_part=1, status='internal_verified')
        self.stats = dict(scope='simulation', rows=1, parts=1, file_bytes=100, total_tokens=32768,
                          mean_tokens=32768, min_tokens=32768, exact_duplicate_excess=0,
                          exact_duplicate_rate=0, file_counts={}, sampling=sampling.Sampling('fixture', []).summary())
        delivery.documents(self.store, self.batch, self.stats, {})

    def test_companion_csv_requires_valid_quotes_and_quality_rows_must_cover_batch(self):
        path = self.folder / 'metadata.csv'
        original = path.read_bytes()
        # A permissive CSV parser silently turns this malformed field back into "dimension".
        path.write_bytes(original.replace(b'dimension,', b'"dim"ension,', 1))
        with self.assertRaisesRegex(ValueError, 'CSV'):
            delivery.verify_documents(self.store, self.batch, self.stats, {})
        path.write_bytes(original)
        for rows in ([], [dict(self.review, line_no=2)], [dict(self.review, check_name='delivery_sampling')]):
            self.store.query.return_value = rows
            with self.assertRaises(ValueError):
                delivery.quality_report(self.store, self.batch, self.stats)

    def test_published_readme_is_diagnosed_only_with_matching_historical_report(self):
        path = self.folder / 'README.md'
        readme = path.read_text().replace(delivery.QUALITY_BASIS,
            '对象来自限定清单，必须有独立质审通过依据与有效入选明细。合成测试只在独立测试库模拟。').replace(
            delivery.QUALITY_SCOPE, '独立质审承担来源、隐私、禁收、深度及近重复判断并留据。')
        path.write_text(readme)
        with self.assertRaises(ValueError):
            delivery.verify_documents(self.store, self.batch, dict(self.stats), {})
        report = self.folder / '质检抽检报告.md'
        report.write_text(report.read_text().replace('原件字节数及 SHA-256、许可摘要', '原件登记、许可摘要'))
        delivery.verify_documents(self.store, self.batch, self.stats, {})
        self.assertIn('readme_notice', self.stats)
        self.assertEqual(self.stats['quality'], dict(machine_quality=1, independent_quality=0))
        self.assertEqual(path.read_text(), readme)
        with self.assertRaises(ValueError):
            delivery.verify_documents(self.store, dict(self.batch, status='writing'), self.stats, {})

    def test_incomplete_packages_and_unregistered_files_fail_readback(self):
        self.store.query.return_value = [dict(self.batch, status='writing')]
        with self.assertRaisesRegex(ValueError, 'completed export'):
            verify_delivery(self.store, 'fixture', FixtureCounter())
        for change in [dict(scope='real'), dict(directory='delivery/other')]:
            self.store.query.return_value = [dict(self.batch, **change)]
            with self.assertRaisesRegex(ValueError, 'directory or scope'):
                verify_delivery(self.store, 'fixture', FixtureCounter())
        (self.folder / 'part-000001.jsonl').touch()
        self.store.query.side_effect = [[dict(part_no=1, status='writing')], []]
        with self.assertRaisesRegex(ValueError, 'completed verification'):
            delivery.scan(self.store, self.batch, FixtureCounter())
        (self.folder / 'debug.log').touch()
        self.store.query.side_effect = [[dict(part_no=1, status='complete')], []]
        with self.assertRaisesRegex(ValueError, 'Unexpected file'):
            delivery.scan(self.store, self.batch, FixtureCounter())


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
        self.directory = Path(os.environ['DATACOLLECT_WORK_ROOT'])
        self.directory.mkdir(parents=True, exist_ok=True)
        self.tag = Path(tempfile.mkdtemp(prefix='delivery-review-', dir=self.directory)).name
        no_network = patch('datacollect.pipeline.fetch',
                           side_effect=AssertionError('Regression fixtures cannot fetch from network'))
        no_network.start()
        self.addCleanup(no_network.stop)
        self.store = Store()
        self.store.init()
        self.addCleanup(self.store.close)
        self.assertEqual(self.store.database, 'datacollect_engine_test')
        self.assertTrue(self.store.simulation)
        self.counter = FixtureCounter()
        self.project = f'fixtures/{self.tag}'

    def fixture(self, native_key='body.py', passed=True, body=None):
        raw = body or (f'# Synthetic fixture {self.project}/{native_key}\n'
               'value = "alpha"\n').encode('utf-8')
        item_id = register_material(self.store, self.counter, self.project + '-' + native_key, raw.decode())
        current = self.store.items([item_id])[0]
        self.assertEqual(self.store.mode, 'dev')
        self.assertIn(current['status'], ('pending_review', 'duplicate'))
        self.assertEqual(self.store.objects.read(current['text_location']).decode('utf-8'), build(current, self.store.objects.read(current['raw_location']))[0])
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
        return f'{self.tag}-{suffix}'

    def export(self, item_id, suffix='delivery', directory=None, ids=None, *, enforce_language_share=False):
        return export_delivery(self.store, self.batch_name(suffix),
                               [item_id] if ids is None else ids,
                               directory or self.directory / 'delivery' / self.batch_name(suffix),
                               1, self.counter, enforce_language_share=enforce_language_share)

    def assignments(self, item_id):
        return self.store.query('SELECT * FROM output_delivery_sample WHERE item_id=%s', (item_id,))

    def rewrite_same_size_body(self, item_id):
        row = self.store.items([item_id])[0]
        path = self.directory/row['text_location']
        old = self.store.objects.read(row['text_location'])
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
        output = self.directory / 'delivery' / self.batch_name('occupied')
        output.mkdir(parents=True)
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

    def test_staged_copy_rebuilds_before_writing_and_does_not_modify_original_batch(self):
        import io
        from datacollect import selection
        item = self.fixture()
        self.export(item)
        name = self.batch_name('delivery')
        original = self.assignments(item)
        with patch.object(selection, 'build', wraps=selection.build) as build_call:
            verify_delivery(self.store, name, self.counter, output_part=lambda _: io.StringIO())
            self.assertEqual(build_call.call_count, 1)
        with patch.object(selection, 'build', return_value=('changed under current rules', {})):
            with self.assertRaisesRegex(ValueError, 'cleaned original'):
                verify_delivery(self.store, name, self.counter, output_part=lambda _: io.StringIO())
        self.assertEqual(self.assignments(item), original)
        self.assertEqual(verify_delivery(self.store, name, self.counter)['rows'], 1)

    def test_forged_extra_report_detail_is_detected(self):
        item_id = self.fixture()
        self.export(item_id)
        report = self.directory / 'delivery' / self.batch_name('delivery') / '质检抽检报告.md'
        with report.open('a', encoding='utf-8') as stream:
            stream.write('| dc-9223372036854775807 | data/part-000001.jsonl | 2 | 9223372036854775807 |\n')
        with self.assertRaises(ValueError):
            verify_delivery(self.store, self.batch_name('delivery'), self.counter)

    def test_published_check_descriptions_match_across_all_three_files(self):
        from datacollect.delivery import DIGEST_CHECK, DIRECT_CHECK
        item = self.fixture()
        self.export(item)
        name = self.batch_name('delivery')
        folder = self.directory / 'delivery' / name
        for filename, digest, direct in zip(('metadata.csv', '质检抽检报告.md', 'README.md'),
                                            DIGEST_CHECK, DIRECT_CHECK):
            path = folder / filename
            path.write_bytes(path.read_bytes().replace(digest.encode(), direct.encode()))
            if filename != 'README.md':
                with self.assertRaises(ValueError):
                    verify_delivery(self.store, name, self.counter)
        self.assertEqual(verify_delivery(self.store, name, self.counter)['rows'], 1)
        path.write_bytes(path.read_bytes().replace(direct.encode(), b'Unchecked.'))
        with self.assertRaises(ValueError):
            verify_delivery(self.store, name, self.counter)

    def test_new_hold_during_token_count_invalidates_scan(self):
        item = self.fixture()
        self.export(item)
        def count(text):
            self.store.event(item, 'source', 'hold', 'New finding while reading')
            return 32768
        with patch.object(self.counter, 'count', side_effect=count), self.assertRaisesRegex(ValueError, 'unresolved'):
            verify_delivery(self.store, self.batch_name('delivery'), self.counter)

    def test_optional_verified_metadata_and_assignment_immutability(self):
        item_id = self.fixture()
        self.store.set_metadata(item_id,
                                vuln_related=False, reviewer='fixture', basis='Synthetic verified facts')
        self.store.init()
        self.store.init()
        self.export(item_id)
        path = self.directory/'delivery'/self.batch_name('delivery')/'part-000001.jsonl'
        meta = json.loads(path.read_text())['meta']
        self.assertIsNone(meta['public_date'])
        self.assertIs(meta['vuln_related'], False)
        self.assertEqual(meta['author'], 'ANON_USER_1 Contributors')
        with self.assertRaises(ValueError):
            self.store.set_metadata(item_id, author='Changed', reviewer='fixture', basis='Changed')
        self.assertEqual(verify_delivery(self.store, self.batch_name('delivery'), self.counter)['rows'], 1)

    def test_legacy_report_name_read_only_verification(self):
        item_id = self.fixture()
        self.export(item_id)
        directory = self.directory/'delivery'/self.batch_name('delivery')
        new = directory/'质检抽检报告.md'
        old = directory/'质检报告.md'
        new.rename(old)
        with self.assertRaises(ValueError):
            verify_delivery(self.store, self.batch_name('delivery'), self.counter)
        self.assertFalse(new.exists())
        self.assertTrue(old.exists())

    def test_hold_one_object_does_not_block_other_selected_object(self):
        held = self.fixture('held.py')
        good = self.fixture('good.py')
        self.store.event(held, 'rights', 'rights_hold', 'Synthetic unresolved rights')
        self.assertEqual(self.export(good, ids=[held, good])['rows'], 1)
        self.assertEqual(self.assignments(held), [])
        self.assertEqual(len(self.assignments(good)), 1)

    def test_same_source_can_only_be_assigned_once_and_two_pr_numbers_remain_distinct(self):
        ids = [register_material(self.store, self.counter, self.project, 'value = "alpha"\n',
                                 kind=kind, number=number) for kind, number in [('repo', 0), ('pr', 1), ('pr', 2)]]
        for item in ids:
            self.quality(item, 'passed')
        self.assertEqual(self.export(ids[0], ids=ids + ids)['rows'], 3)
        directory = self.directory / 'delivery' / self.batch_name('delivery')
        self.assertEqual({f.name for f in directory.iterdir()}, {'metadata.csv', '质检抽检报告.md', 'README.md',
                         'part-000001.jsonl', 'part-000002.jsonl', 'part-000003.jsonl'})
        self.assertEqual(verify_delivery(self.store, self.batch_name('delivery'), self.counter)['rows'], 3)
        with self.assertRaises(ValueError):
            self.export(ids[0], ids=ids, suffix='again')
        self.assertTrue(all(len(self.assignments(item)) == 1 for item in ids))

    def test_two_lines_reach_machine_selection_and_delivery_without_fabricating_human_review(self):
        from datacollect.machine_review import History, review_one
        from tests.test_machine_checks import CODE, MIT
        ids = [register_material(self.store, self.counter, self.project, CODE, rights=MIT, kind=kind)
               for kind in ('repo', 'pr')]
        for item in ids:
            result = review_one(self.store, item, History([]), self.counter, apply=True)
            self.assertEqual(result['status'], 'selected', result)
        result = self.export(ids[0], ids=ids)
        self.assertEqual(result['sampling']['random']['rows'], 0)
        report = (self.directory / 'delivery' / self.batch_name('delivery') / '质检抽检报告.md').read_text()
        self.assertIn('机器质审 2 条和独立质审 0 条', report)
        self.assertEqual(result['quality'], dict(machine_quality=2, independent_quality=0))
        readme = (self.directory / 'delivery' / self.batch_name('delivery') / 'README.md').read_text()
        self.assertIn('机器质审不计入独立质审或人工抽检', readme)
        self.assertNotIn('必须有独立质审通过依据', readme)

    def test_hold_resolved_between_machine_runs_still_requires_fresh_pass(self):
        from datacollect.machine_review import History, review_one, suspend_blocked
        from datacollect.selection import resolve_hold
        from tests.test_machine_checks import CODE, MIT
        item = register_material(self.store, self.counter, self.project, CODE, rights=MIT)
        first = review_one(self.store, item, History([]), self.counter, apply=True)
        self.assertEqual(first['status'], 'selected')
        hold = self.store.event(item, 'rights', 'rights_hold', 'New evidence')
        resolve_hold(self.store, item, hold, 'reviewer', 'Verified')
        suspend_blocked(self.store)
        self.assertEqual(self.store.items([item])[0]['status'], 'pending_review')
        second = review_one(self.store, item, History([]), self.counter, apply=True)
        self.assertEqual(second['status'], 'selected')
        self.assertGreater(second['review_id'], first['review_id'])

    def test_late_manual_hold_invalidates_batch_without_changing_assignment(self):
        from datacollect import delivery
        from datacollect.selection import record_semantic_review, resolve_hold
        item = self.fixture(body=b'email = "person@example.org"\n')
        documents = delivery.documents

        def late_hold(*args):
            documents(*args)
            finding = record_semantic_review(self.store, item, 'reviewer', 'Check literal')
            resolve_hold(self.store, item, finding['review_id'], 'reviewer', 'Verified')

        with patch.object(delivery, 'documents', side_effect=late_hold):
            with self.assertRaisesRegex(ValueError, 'correction required'):
                self.export(item)
        self.assertEqual(len(self.assignments(item)), 1)
        self.assertEqual(self.store.items([item])[0]['status'], 'pending_review')
        self.assertEqual(delivery.batch_row(self.store, self.batch_name('delivery'))['status'], 'correction_required')

    def test_review_started_before_resolution_cannot_publish_a_stale_pass(self):
        from datacollect import selection
        item = self.fixture(passed=False)
        check = selection.check_eligibility

        def resolve_during_review(*args, **kwargs):
            checked = check(*args, **kwargs)
            hold = self.store.event(item, 'rights', 'rights_hold', 'Fresh evidence')
            selection.resolve_hold(self.store, item, hold, 'reviewer', 'Verified')
            return checked

        with patch.object(selection, 'check_eligibility', side_effect=resolve_during_review):
            with self.assertRaisesRegex(ValueError, 'resolution changed'):
                self.quality(item, 'passed')
        self.assertIsNone(selection.latest_quality(self.store, item))
        self.assertEqual(self.quality(item, 'passed')['selected_item_id'], item)

    def test_pr_dates_bound_to_retained_timestamps_before_selection_and_export(self):
        item = register_material(self.store, self.counter, self.project, 'print(1)\n', kind='pr')
        row, = self.store.items([item])
        # Unverified PR public_date defaults to None while raw created_at/merged_at remain verified.
        self.assertIsNone(row['public_date'])
        boundary = dict(json.loads(row['boundary_note']), created_at='2020-01-01T00:00:00Z',
                        merged_at='2020-01-01T20:00:00-05:00')
        self.store.execute('UPDATE data_candidate SET boundary_note=%s WHERE item_id=%s',
                           (json.dumps(dict(boundary, merged_at='2021-01-02')), item))
        with self.assertRaisesRegex(ValueError, 'PR dates'):
            self.quality(item, 'passed')
        # When public_date is populated, it must still agree with created_at.
        self.store.execute("UPDATE data_candidate SET boundary_note=%s,public_date='2020-01-01',"
                           "processing_note=JSON_SET(processing_note,'$.public_date','2020-01-01') WHERE item_id=%s",
                           (json.dumps(dict(boundary, created_at='2021-01-02')), item))
        with self.assertRaisesRegex(ValueError, 'PR dates'):
            self.quality(item, 'passed')
        self.store.execute("UPDATE data_candidate SET boundary_note=%s,public_date=NULL,"
                           "processing_note=JSON_SET(processing_note,'$.public_date',NULL) WHERE item_id=%s",
                           (json.dumps(boundary), item))
        self.quality(item, 'passed')
        note = json.loads(row['processing_note'])
        note['assembly']['merged_date'] = '2021-01-02'
        self.store.execute('UPDATE data_candidate SET processing_note=%s WHERE item_id=%s', (json.dumps(note), item))
        with self.assertRaisesRegex(ValueError, 'No qualified'):
            self.export(item)
        self.assertFalse(self.assignments(item))

    def test_history_exempts_sibling_pr_and_flags_same_identity(self):
        from datacollect.machine_review import History
        first, second = [register_material(self.store, self.counter, self.project, 'print(1)\n',
                                         kind='pr', number=i) for i in (1, 2)]
        self.quality(first, 'passed')
        self.export(first)
        history = History([self.directory / 'delivery' / self.batch_name('delivery')])
        row, sibling = self.store.items([first, second])
        self.assertEqual(history.matches(row, ''), ['exact'])
        self.assertEqual(history.matches(dict(row, text_sha256=b''), ''), ['native_identity'])
        text = self.store.objects.read(sibling['text_location']).decode()
        self.assertEqual(history.matches(sibling, text), [])
        self.assertEqual(history.matches(dict(sibling, project='other/repo'), text), [row['text_sha256'].hex()])

    def test_line_limits_apply_per_object_at_selection_assignment_and_readback(self):
        repo = self.fixture(passed=False)
        pr = register_material(self.store, self.counter, self.project, 'print(1)\n', kind='pr')
        with patch.dict(os.environ, DATACOLLECT_REPO_MAX_TOKENS='32767'):
            with self.assertRaises(ValueError):
                self.quality(repo, 'passed')
            self.quality(pr, 'passed')
        self.quality(repo, 'passed')
        with patch.dict(os.environ, DATACOLLECT_REPO_MAX_BYTES='1'):
            self.assertEqual(self.export(pr, ids=[repo, pr])['rows'], 1)
            self.assertFalse(self.assignments(repo))
        name = self.batch_name('delivery')
        with patch.dict(os.environ, DATACOLLECT_PR_MAX_TOKENS='32767'):
            with self.assertRaises(ValueError):
                verify_delivery(self.store, name, self.counter)
        with patch.dict(os.environ, DATACOLLECT_PR_MAX_TOKENS='32768'):
            self.assertEqual(verify_delivery(self.store, name, self.counter)['rows'], 1)

    def test_token_mismatch_skips_only_unassigned_source(self):
        bad, good = self.fixture('bad.py'), self.fixture('good.py')
        self.store.execute("UPDATE data_text JOIN data_candidate USING(text_id) SET token_count=32000 WHERE item_id=%s",
                           (bad,))
        self.assertEqual(self.export(good, ids=[bad, good])['rows'], 1)
        self.assertEqual(self.assignments(bad), [])

    def test_sampling_is_bound_to_actual_hash_batch_and_characters_and_kept_private(self):
        items = [self.fixture(), register_material(self.store, self.counter, self.project, 'print(1)\n', kind='pr')]
        self.quality(items[1], 'passed')
        repo, pr = self.store.items(items)
        name = self.batch_name('sampling')
        path = self.directory / (name + '.csv')
        record = dict(batch=name, id=repo['text_sha256'].hex(), method='random', reviewer='private-reviewer',
                      basis='fixture', generated_chars=20, news_log_chars=8, prompt_chars=0, prompt_license='',
                      result='issue', remediation='checked', recheck='pending')
        targeted = dict(record, id=pr['text_sha256'].hex(), method='targeted', generated_chars=0,
                        news_log_chars=0, prompt_chars=5, prompt_license='fixture', result='pass',
                        remediation='', recheck='')
        with path.open('w', newline='') as output:
            writer = csv.DictWriter(output, fieldnames=FIELDS)
            writer.writeheader()
            writer.writerows([dict(record, batch='elsewhere'), dict(record, id='0'*64),
                              dict(record, id=pr['text_sha256'].hex(), generated_chars=99999),
                              record, record, targeted])
        stats = export_delivery(self.store, name, items, None, 1, self.counter,
                                sampling_records=path, enforce_language_share=False)
        self.assertEqual(set(stats['sampling_errors'].values()), {'invalid_batch_or_hash', 'not_in_batch',
                                                                  'count_exceeds_body', 'duplicate_sample'})
        length = len(self.store.objects.read(repo['text_location']).decode())
        group = stats['sampling']['random']
        self.assertEqual((group['rows'], group['characters'], group['pending']), (1, length, 1))
        self.assertEqual(stats['sampling']['targeted']['prompt_chars'], 5)
        report = (self.directory / 'delivery' / name / '质检抽检报告.md').read_text()
        self.assertIn(f'20/{length} 字符', report)
        self.assertIn('超过 2%', report)
        self.assertNotIn('private-reviewer', report)
        result = verify_delivery(self.store, name, self.counter, sampling_records=path)
        self.assertEqual(result['sampling'], result['supplemental_sampling'])
        self.assertEqual(result['sampling'], stats['sampling'])
        self.assertEqual(len(self.store.query("SELECT review_id FROM data_review WHERE item_id IN %s "
                         "AND check_name='delivery_sampling'", (items,))), 2)
        path.unlink()
        self.assertEqual(verify_delivery(self.store, name, self.counter)['sampling'], stats['sampling'])

    def test_wrong_metadata_order_nested_count_or_material_fails_independent_readback(self):
        item = register_material(self.store, self.counter, self.project, 'print(1)\n', kind='pr')
        self.quality(item, 'passed')
        self.export(item)
        path = self.directory / 'delivery' / self.batch_name('delivery') / 'part-000001.jsonl'
        row, = self.store.items([item])
        original = path.read_bytes()
        for change in ('order', 'count', 'commit', 'description'):
            obj = json.loads(original)
            a = obj['meta']['assembly']
            if change == 'order':
                obj['meta']['source'] = obj['meta'].pop('source')
            elif change == 'count':
                a['parts'][2]['n'] = True
            elif change == 'commit':
                a['parts'][1]['path'] = 'b' * 40
            else:
                a['description'] = 'incorrect'
            path.write_text(json.dumps(obj) + '\n')
            with self.assertRaises(ValueError):
                verify_delivery(self.store, self.batch_name('delivery'), self.counter)
        path.write_bytes(original)
        for key in ('raw_location', 'rights_location'):
            retained = self.directory / row[key]
            data = retained.read_bytes()
            retained.write_bytes(b'X' + data[1:])
            try:
                with self.assertRaises(ValueError):
                    verify_delivery(self.store, self.batch_name('delivery'), self.counter)
                result = audit(self.store, [item], self.counter)
                self.assertEqual(result['passed'], 0)
                self.assertEqual(result['failures'][0]['stage'], 'rights' if key == 'rights_location' else 'rebuild')
            finally:
                retained.write_bytes(data)
        exists = self.store.objects.exists
        with patch.object(self.store.objects, 'exists', side_effect=lambda key: key != row['raw_location'] and exists(key)):
            with self.assertRaises(FileNotFoundError):
                verify_delivery(self.store, self.batch_name('delivery'), self.counter)
        self.assertEqual(path.read_bytes(), original)

    def test_personal_information_url_blocked_before_part_publication(self):
        item_id = self.fixture()
        self.store.execute('UPDATE data_candidate SET url=%s WHERE item_id=%s',
                           ('https://example.org/?email=person@example.org', item_id))
        with self.assertRaises(ValueError):
            self.export(item_id)
        self.assertFalse((self.directory/'delivery'/self.batch_name('delivery')/'part-000001.jsonl').exists())

    def test_invalid_unassigned_originals_do_not_block_independent_object(self):
        for damage in ('same_size_change', 'same_size_raw', 'missing_final', 'missing_raw'):
            with self.subTest(damage=damage):
                bad=self.fixture(damage+'-bad.py')
                good=self.fixture(damage+'-good.py')
                row=self.store.items([bad])[0]
                raw_path=self.directory/row['raw_location']
                text_path=self.directory/row['text_location']
                read_bytes=Path.read_bytes
                def damaged_read(path):
                    if path==text_path and damage=='missing_final':
                        raise FileNotFoundError('Synthetic scoped missing final body')
                    body=read_bytes(path)
                    if path==text_path and damage=='same_size_change':
                        return body.replace(b'"alpha"',b'"bravo"')
                    if path == raw_path and damage == 'same_size_raw':
                        return b'X' + body[1:]
                    return body
                # Limit damage to this export call. Persistent engine-test records
                # and their originals remain readable for subsequent test runs.
                exists = self.store.objects.exists
                with patch.object(Path,'read_bytes',damaged_read), patch.object(
                        self.store.objects, 'exists', side_effect=lambda key:
                        False if damage == 'missing_raw' and key == row['raw_location'] else exists(key)):
                    self.assertEqual(self.export(good,suffix=damage,ids=[bad,good])['rows'],1)
                    self.assertEqual(self.assignments(bad),[])
                    reasons=self.store.query("SELECT reason FROM data_review WHERE item_id=%s AND check_name='delivery_validation'",(bad,))
                    self.assertTrue(reasons)
                    proof=json.loads(reasons[-1]['reason'])
                    self.assertEqual(proof['stage'],'eligibility')
                    self.assertNotIn(row['raw_location'],reasons[-1]['reason'])
                    with self.assertRaisesRegex(ValueError,'No qualified'):
                        self.export(bad,suffix=damage+'-only-bad')
                self.assertEqual(self.store.objects.read(row['text_location']), build(row, self.store.objects.read(row['raw_location']))[0].encode())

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
        self.assertEqual(json.loads(records[-1]['reason'])['stage'],'eligibility')

    def test_quality_reuses_final_text_and_rejects_changed_binding(self):
        from datacollect import selection
        one = self.fixture('quality-one.py', passed=False)
        with patch.object(selection, 'build', wraps=selection.build) as clean_call:
            self.assertEqual(self.quality(one, 'passed')['selected_item_id'], one)
            self.assertEqual(clean_call.call_count, 0)
        two = self.fixture('quality-two.py', passed=False)
        group_lock = self.store.group_lock

        @contextmanager
        def change_before_lock(*args):
            self.store.execute("UPDATE data_candidate SET author='Changed' WHERE item_id=%s", (two,))
            with group_lock(*args) as lock:
                yield lock

        with patch.object(self.store, 'group_lock', side_effect=change_before_lock):
            with self.assertRaisesRegex(ValueError, 'Source changed during quality review'):
                self.quality(two, 'passed')
        self.assertIsNone(selection.latest_quality(self.store, two))
        self.assertEqual(self.assignments(two), [])

    def test_readback_rejects_equal_but_wrong_json_types(self):
        item = self.fixture()
        self.export(item)
        part = self.directory / 'delivery' / self.batch_name('delivery') / 'part-000001.jsonl'
        original = part.read_text()
        for key, value in [('token_count', 32768.0), ('is_truncated', 0), ('coverage', 1)]:
            with self.subTest(key=key):
                obj = json.loads(original)
                if key == 'coverage':
                    assembly = obj['meta']['assembly']
                    assembly[key] = value if type(assembly[key]) is float else float(value)
                else:
                    obj['meta'][key] = value
                part.write_text(json.dumps(obj, ensure_ascii=False, separators=(',', ':')) + '\n')
                with self.assertRaises(ValueError):
                    verify_delivery(self.store, self.batch_name('delivery'), self.counter)
        part.write_text(original)
        self.assertEqual(verify_delivery(self.store, self.batch_name('delivery'), self.counter)['rows'], 1)

    def test_single_pass_tokens_batched_queries_and_offline_reconstruction(self):
        from datacollect import selection
        ids = [self.fixture(f'stream-{i}.py') for i in range(16)]
        name = self.batch_name('window')
        originals = {row['raw_location'] for row in self.store.items(ids)}
        with patch.object(selection, 'build', wraps=selection.build) as clean_call, patch.object(
                self.counter, 'count', wraps=self.counter.count) as count, patch.object(
                self.store.objects, 'read', wraps=self.store.objects.read) as reads:
            self.assertEqual(export_delivery(self.store, name, ids, None, 16, self.counter,
                                             enforce_language_share=False)['rows'], 16)
            self.assertEqual(count.call_count, 16)
            self.assertEqual(sum(call.args[0] in originals for call in reads.call_args_list), 32)
            with patch.object(self.store, 'query', wraps=self.store.query) as query:
                verify_delivery(self.store, name, self.counter)
                self.assertLess(query.call_count, 20)
            self.assertEqual(count.call_count, 32)
            self.assertEqual(sum(call.args[0] in originals for call in reads.call_args_list), 48)
            self.assertEqual(clean_call.call_count, 0)
            result = audit(self.store, ids, self.counter, rate=0.25, seed=92)
            self.assertEqual(result['passed'], 4)
            self.assertEqual(clean_call.call_count, 4)
            self.assertEqual(audit(self.store, reversed(ids), self.counter, rate=0.25, seed=92), result)
            bad, good = ids[:2]
            raw_key = self.store.items([bad])[0]['raw_location']
            path = self.directory / raw_key
            original_raw = path.read_bytes()
            plain_raw = self.store.objects.read(raw_key)
            try:
                path.write_bytes(plain_raw.replace(b'alpha', b'bravo'))
                report = audit(self.store, [bad, good, 99999999999], self.counter)
                self.assertEqual(report['passed'], 1)
                self.assertEqual([f['stage'] for f in report['failures']], ['rebuild', 'lookup'])
            finally:
                path.write_bytes(original_raw)

    def test_equal_length_final_or_rights_change_under_lock_is_skipped(self):
        for changed_path in ('rights_location', 'text_location'):
            with self.subTest(changed_path=changed_path):
                bad = self.fixture('bad-race-' + changed_path + '.py')
                good = self.fixture('good-race-' + changed_path + '.py')
                target = self.directory/self.store.items([bad])[0][changed_path]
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
                        return b'X' + data[1:]
                    return data

                with patch.object(self.store, 'group_lock', side_effect=locked_group):
                    with patch.object(Path, 'read_bytes', change_only_in_lock):
                        self.assertEqual(self.export(good, suffix=changed_path, ids=[bad, good])['rows'], 1)
                self.assertEqual(self.assignments(bad), [])
                self.assertEqual(len(self.assignments(good)), 1)
                rows = self.store.query("SELECT reason FROM data_review WHERE item_id=%s AND check_name='delivery_validation'", (bad,))
                self.assertEqual(json.loads(rows[-1]['reason'])['stage'], 'eligibility')

    def test_existing_assigned_anomaly_preserves_old_part_and_allows_new_object(self):
        old=self.fixture('assigned.py')
        self.export(old,suffix='assigned')
        mapping=self.assignments(old)
        part=self.directory/'delivery'/self.batch_name('assigned')/'part-000001.jsonl'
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
