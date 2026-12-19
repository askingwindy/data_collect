import copy
import unittest
from struct import pack

from datacollect.component_review import aggregate_evidence, replay_signatures


def inventory():
    return {'51':dict(item_id=51,text_id=1,project='upstream/core',text_sha256='a'*64),
            '72':dict(item_id=72,text_id=2,project='upstream/core',text_sha256='b'*64),
            '83':dict(item_id=83,text_id=3,project='other/repo',text_sha256='c'*64)}


def pair(task, a=1, b=2, text='int answer = 42;'):
    return dict(task=task,text_id_a=a,text_id_b=b,snippets=[dict(kind='logic5_match',
             left=dict(start=1,end=1,text=text), right=dict(start=5,end=5,text='different '+str(b)))])


def signature(i, body=None, shared=1):
    # Production-shaped compact blobs with only first skeleton band in common.
    values = list(range(1000+i*40,1030+i*40))
    values[14] = shared
    return dict(i=i, body=body or f'{i+1:064x}', signature=pack('>30Q',*values).hex())


class ComponentEvidenceTests(unittest.TestCase):
    def test_alias_inventory_is_indexed_by_text_not_item(self):
        records = [pair(10),pair(11,1,3)]
        result = aggregate_evidence(records,inventory())
        self.assertEqual(result['pair_count'],2)
        self.assertEqual(result['individual_pair_reviews_required'],2)
        self.assertEqual(result['fragment_occurrences'],4)
        self.assertEqual(result['unique_fragment_observations'],3)
        self.assertEqual(result['repeat_fragment_reads_avoided'],1)
        self.assertEqual(result['verified_local_observation_reuses'],0)
        self.assertEqual(result['auto_closed'],0)

    def test_verified_local_basis_only_reused_for_exact_same_source_body_range(self):
        records=[pair(10),pair(11,1,3)]
        proof=dict(component='upstream/core',text_id=1,body_sha256='a'*64,start=1,end=1,
                   text='int answer = 42;',reviewer='local fixture',basis='read these lines',conclusion='local syntax context only')
        result=aggregate_evidence(records,inventory(),[proof])
        self.assertEqual(result['verified_local_observation_reuses'],1)
        self.assertEqual(result['individual_pair_reviews_required'],2)
        self.assertEqual(sum(bool(x['verified_local_basis']) for x in result['observations']),1)
        changed=dict(proof,body_sha256='b'*64)
        invalid=aggregate_evidence(records,inventory(),[changed])
        self.assertEqual(invalid['verified_local_observations'],0)
        self.assertEqual(len(invalid['invalid_verified']),1)

    def test_no_edge_transitivity_and_filename_never_used_as_proof(self):
        items=inventory()
        for item in items.values():item['native_key']='same-component.c'
        records=[pair(1,1,2),pair(2,2,3)]
        result=aggregate_evidence(records,items)
        self.assertEqual([t['pair'] for t in result['tasks']],[[1,2],[2,3]])
        self.assertTrue(all(x['status']=='individual_review_required' for x in result['tasks']))
        self.assertEqual(result['verified_local_observations'],0)

    def test_same_text_in_distinct_body_ranges_does_not_inherit_proof(self):
        records=[pair(1),pair(2,1,3)]
        records[1]['snippets'][0]['left'].update(start=8,end=8)
        result=aggregate_evidence(records,inventory())
        self.assertEqual(result['repeat_fragment_reads_avoided'],0)
        self.assertTrue(result['source_component_excerpt_clusters'])
        self.assertTrue(all(x['verified_local_basis'] is None for x in result['observations']))

    def test_cross_body_reuse_is_only_a_local_basis_suggestion(self):
        items=inventory()
        records=[pair(1),pair(2,2,3)]
        records[1]['snippets'][0]['left']['text']='int answer = 42;'
        proof=dict(component='upstream/core',text_id=1,body_sha256='a'*64,start=1,end=1,
                   text='int answer = 42;',reviewer='fixture',basis='local fixture reading',conclusion='local context')
        result=aggregate_evidence(records,items,[proof])
        suggestions=result['cross_body_local_basis_suggestions']
        self.assertEqual(len(suggestions),1)
        self.assertEqual(suggestions[0]['status'],'human_local_confirmation_required')
        target=next(x for x in result['observations'] if x['observation_id']==suggestions[0]['target_observation_id'])
        self.assertIsNone(target['verified_local_basis'])
        self.assertEqual(target['decision'],'unresolved')
        self.assertEqual(result['individual_pair_reviews_required'],2)

    def test_missing_evidence_or_ambiguous_alias_falls_back(self):
        record=pair(1)
        record['snippets']=[]
        result=aggregate_evidence([record],inventory())
        self.assertEqual(result['individual_pair_reviews_required'],1)
        self.assertEqual(result['unique_fragment_observations'],0)
        self.assertTrue(result['missing_evidence'])
        aliases=inventory()
        aliases['99']=dict(aliases['51'],item_id=99,project='different/upstream')
        result=aggregate_evidence([pair(1)],aliases)
        self.assertTrue(any(x.get('text_id')==1 for x in result['missing_evidence']))


class ReplayTests(unittest.TestCase):
    def test_production_46_buckets_and_threshold_boundary(self):
        records=[signature(i) for i in range(201)]
        inputs=[dict(project='upstream/component',language='C') for _ in records]
        regular=replay_signatures(records[:200],inputs,known_positive=[dict(left=0,right=1)])
        self.assertEqual(regular['buckets'],46)
        self.assertEqual(regular['hot_limit'],200)
        self.assertEqual(regular['baseline_generated_pairs'],19900)
        self.assertEqual(regular['governed_generated_pairs'],19900)
        self.assertEqual(regular['hot_bucket_count'],0)
        self.assertEqual(regular['known_positive'][0]['baseline'],'nominated')
        hot=replay_signatures(records,inputs,known_positive=[dict(left=0,right=1)])
        self.assertEqual(hot['baseline_generated_pairs'],0)
        self.assertEqual(hot['hot_bucket_count'],1)
        self.assertEqual(hot['hot_member_holds'],201)
        self.assertEqual(hot['governed_hot_member_holds'],201)
        self.assertEqual(hot['known_positive'][0]['baseline'],'hot_member_unresolved')
        self.assertFalse(hot['known_positive'][0]['positive_retained'])
        self.assertFalse(hot['hot_buckets'][0]['actual_overlap_intervals_verified'])

    def test_exact_body_reuse_and_explicit_positive_miss_are_separate(self):
        records=[signature(0),signature(1),signature(2,shared=2)]
        records[1].update(body=records[0]['body'],signature=records[0]['signature'])
        inputs=[dict(project='a/b',language='C') for _ in records]
        result=replay_signatures(records,inputs,known_positive=[dict(left=0,right=1),dict(left=0,right=2)])
        self.assertEqual(result['exact_body_reuses'],1)
        self.assertEqual(result['known_positive_counts'],dict(exact_body_reuse=1,missed=1))
        self.assertTrue(result['complete_input_coverage'])
        self.assertEqual(result['baseline_generated_pairs'],result['governed_generated_pairs'])

    def test_sparse_indices_stay_zero_based_and_unknown_remains_unknown(self):
        inputs=[dict(project='a/b',language='C') for _ in range(4)]
        result=replay_signatures([signature(1),signature(3)],inputs,
            known_positive=[dict(left=0,right=1),dict(left=1,right=3)])
        self.assertEqual(result['pairs'][0]['left'],1)
        self.assertEqual(result['pairs'][0]['right'],3)
        self.assertFalse(result['complete_input_coverage'])
        self.assertEqual(result['known_positive'][0]['baseline'],'not_replayed')


if __name__=='__main__':unittest.main()
