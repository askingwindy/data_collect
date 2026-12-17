import json
import tempfile
import unittest
from pathlib import Path

from datacollect.screening import (Candidate, compare_candidates, compare_candidates_on_disk,
                                   external_comparison, retrieve_source_pairs)
from scripts.screen_candidates import independent_pair_validation, iter_source_links


def body(name):
    return '\n'.join(f'{name}_{i:03d} = calculate_business_result({i})' for i in range(130))


class ExternalScreeningTests(unittest.TestCase):
    def test_disk_report_matches_reference_for_exact_local_common_and_unsorted_refs(self):
        header = '\n'.join(f'# original shared boilerplate line {i:03d}' for i in range(110))
        original = header + '\n' + body('source')
        items = [Candidate('z-original', original, {'primary_language': 'Python'}),
                 Candidate('a-exact', original, {'primary_language': 'Python'}),
                 Candidate('m-template', header + '\n' + body('other'), {'primary_language': 'Python'}),
                 Candidate('b-overlap', '# changed preface\n' + body('source'), {'primary_language': 'Python'}),
                 Candidate('u-common', header + '\n' + body('unique'), {'primary_language': 'Python'}),
                 Candidate('empty', ''), Candidate('control', body('control'))]
        with tempfile.TemporaryDirectory() as folder:
            for options in ({}, {'separate_context': True, 'max_anchor_documents': 3}):
                old = compare_candidates(items, **options)
                new = compare_candidates_on_disk(iter(items), scratch_dir=folder, **options)
                self.assertEqual(json.dumps(new, sort_keys=True), json.dumps(old, sort_keys=True))
                self.assertEqual(list(Path(folder).iterdir()), [])
                self.assertEqual(new['exact_groups'][0]['members'], ['z-original', 'a-exact'])

    def test_same_bytes_and_line_count_are_not_full_equality_and_spool_cleans_up(self):
        items = [Candidate('a', 'foo\x00可见\n'), Candidate('b', 'foo\x00额外\n')]
        with tempfile.TemporaryDirectory() as folder:
            report = compare_candidates_on_disk(iter(items), scratch_dir=folder, min_anchor_chars=1)
            self.assertEqual(report['exact_groups'], [])
            self.assertEqual(report['statistics']['indexed_distinct_original_lines'], 2)
            with self.assertRaisesRegex(ValueError, 'references must be unique'):
                compare_candidates_on_disk(iter([items[0], items[0]]), scratch_dir=folder)
            self.assertEqual(list(Path(folder).iterdir()), [])

    def test_manual_labels_distinguish_automatic_miss_from_supplied_pair_hit(self):
        source, moved, distinct = (body(n) for n in ('source', 'moved', 'independent'))
        items = [Candidate('a', source, {'primary_language': 'Python'}),
                 Candidate('b', moved, {'primary_language': 'Python'}),
                 Candidate('c', distinct.replace('calculate_business_result', 'calculate_unrelated_value') + '\n# changed')]
        with tempfile.TemporaryDirectory() as folder:
            label_path = Path(folder) / 'labels.csv'
            label_path.write_text('left,right,label,reviewer,basis\na,b,near,R1,manual reading\n'
                                  'a,c,distinct,R2,manual reading\nb,c,unresolved,,\n'
                                  'a,missing,near,R1,manual reading\n')
            with external_comparison(iter(items), scratch_dir=folder) as (report, members, load):
                self.assertTrue(all(not c.text for c in members))
                mapped = retrieve_source_pairs(members, load=load, source_links=[('a','b','project_family')])
                self.assertEqual(mapped['pairs'][0]['action'], 'review_only')
                scored = independent_pair_validation(label_path, report, mapped, load)
            self.assertEqual(scored['label_rows'], 4)
            self.assertEqual(scored['assessed_pairs'], 2)
            self.assertEqual(scored['automatic_retrieval']['false_negatives'], 1)
            self.assertEqual(scored['supplied_pair_recognition']['true_positives'], 1)
            self.assertEqual(scored['supplied_pair_recognition']['true_negatives'], 1)
            self.assertEqual([r['reason'] for r in scored['skipped']], ['not_labelled', 'body_not_available'])

    def test_source_mapping_reads_same_pair_evidence_from_spool(self):
        path = 'src/implementation/Example.py'
        items = [Candidate('a', body('source'), {'primary_language': 'Python'}, native_path=path),
                 Candidate('b', body('target'), {'primary_language': 'Python'}, native_path=path)]
        with external_comparison(iter(items)) as (_, members, load):
            self.assertEqual(retrieve_source_pairs(members, load=load), retrieve_source_pairs(items))

    def test_source_link_evidence_stays_out_of_report_and_not_auto_reject(self):
        items = [Candidate('a', body('source'), {'primary_language': 'Python'}),
                 Candidate('b', body('target'), {'primary_language': 'Python'}),
                 Candidate('c', 'a distinct object')]
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / 'links.csv'
            path.write_text('left,right,basis,evidence\na,b,release_build_mapping,private receipt\n'
                            'a,c,dependency_mapping,another receipt\nx,c,project_family,private receipt\n')
            with external_comparison(iter(items)) as (_, members, load):
                result = retrieve_source_pairs(members, load=load, max_pairs=1, source_links=iter_source_links(path))
            self.assertEqual(result['supplied_links_over_budget'], 1)
            self.assertEqual(result['supplied_links_unavailable'], 1)
            self.assertEqual(result['pairs'][0]['reasons'], ['supplied_release_build_mapping'])
            self.assertEqual(result['pairs'][0]['action'], 'review_only')
            self.assertNotIn('receipt', json.dumps(result))


if __name__ == '__main__':
    unittest.main()
