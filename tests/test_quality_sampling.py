import csv
import tempfile
import unittest
from pathlib import Path

from scripts.quality_sampling import allocate, evaluate, plan, run, triage


class QualitySamplingTests(unittest.TestCase):
    def test_triage_preserves_labels_and_keeps_processing_after_bad_input(self):
        with tempfile.TemporaryDirectory() as d:
            d = Path(d)
            raw, body = d/'raw', d/'body'
            raw.write_text('value = "contact@example.invalid"')
            body.write_text('value = "ANON_EMAIL_1"')
            record = dict(source='GitHub', project='example', path='test.py',
                          raw_path=str(raw), clean_path=str(body), primary_language='Python', tokens='33000')
            class Fixed:
                def count(self, text):
                    return 33000
            result = triage([record, dict(record, path='missing.py', raw_path=str(d/'missing'))], Fixed())
            self.assertEqual(result['priorities'], {'evidence_conflict': 1, 'semantic_review': 1})
            self.assertEqual(result['items'][1]['events'][0]['context'], 'string')
            self.assertNotIn('contact@example.invalid', str(result))
            self.assertNotIn('reference_result', result['items'][1])
            body.write_text('value = "contact@example.invalid"')
            bad = triage([dict(record, tokens='1')], Fixed())['items'][0]
            self.assertEqual(set(bad['reasons']), {'retained_body_differs_from_recleaned_original',
                             'retained_token_count_differs', 'recognized_contact_remains'})

    def fixture(self):
        panel=[];retention=[];supply=[]
        for n in range(12):
            row=dict(source='GitHub',channel='GitHub',project='postgres/postgres' if n<7 else 'other/project',
                     path=f'file{n}.c',clean_path=f'/fixture/{n}.clean',raw_path=f'/fixture/{n}.raw',
                     primary_language='C',tokens='33000')
            panel.append(row)
            retention.append(dict(row,retention='hold' if n==11 else 'keep',quality='hold' if n==11 else 'keep'))
        for n in range(18):
            row=dict(source='ASF' if n%2 else 'Other',project=f'project{n}',path=f'file{n}.c',
                     clean_path=f'/supply/{n}.clean',raw_path=f'/supply/{n}.raw',primary_language='C' if n%3 else 'Java',tokens='33000',
                     stage='priority_review' if n<3 else ['near_or_quality_review','source_path_review','additional_material_review'][n%3])
            supply.append(row)
        return retention,panel,supply

    def test_plan_stable_order_seed_strata_and_random_vs_directed(self):
        a,b,c=self.fixture()
        selected,strata=plan(a,b,c,postgres_count=3,diverted_count=9)
        other,other_strata=plan(list(reversed(a)),list(reversed(b)),list(reversed(c)),postgres_count=3,diverted_count=9)
        self.assertEqual((selected,strata),(other,other_strata))
        self.assertEqual(len(selected),3+4+1+3+9)
        self.assertEqual(sum(s['population'] for s in strata if s['method']=='random' and s['batch']=='supply'),15)
        self.assertTrue(all(0<s['selected']<=s['population'] for s in strata))
        self.assertTrue(all(not r['inverse_probability'] for r in selected if r['method']!='random'))
        self.assertNotEqual(plan(a,b,c,seed=1,postgres_count=3,diverted_count=9)[0],selected)

    def test_empty_labels_are_null_metrics_and_templates_are_not_judgments(self):
        selected,_=plan(*self.fixture(),postgres_count=3,diverted_count=9)
        for report in evaluate(selected,[]):
            for reference in report['references'].values():
                self.assertIsNone(reference['false_accept_rate'])
                self.assertIsNone(reference['false_accept_denominator'])
                self.assertIsNone(reference['minutes_total'])
            self.assertEqual(report['reference_labels'],0)
        templates=[dict(r,reference_result='',reviewer='',recommendation='',minutes='') for r in selected]
        self.assertEqual(evaluate(selected,templates),evaluate(selected,[]))

    def test_independent_labels_define_error_denominators_and_hold_is_unresolved(self):
        selected,_=plan(*self.fixture(),postgres_count=3,diverted_count=9)
        pg=[r for r in selected if r['stratum']=='postgres-retained']
        labels=[dict(pg[0],recommendation='keep',reference_result='exclude',reference_kind='human',reviewer='R',minutes='3',basis='source lines'),
                dict(pg[1],recommendation='exclude',reference_result='keep',reference_kind='independent_reference',reviewer='R',minutes='5',basis='source lines'),
                dict(pg[2],recommendation='keep',reference_result='hold',reference_kind='human',reviewer='R',minutes='2',basis='source lines')]
        report=next(r for r in evaluate(selected,labels) if r['batch']=='retention' and r['method']=='random')
        human,reference=report['references']['human'],report['references']['independent_reference']
        self.assertEqual((human['false_accept_count'],human['false_accept_denominator']),(1,1))
        self.assertEqual((reference['false_reject_count'],reference['false_reject_denominator']),(1,1))
        self.assertEqual(human['unresolved'],1)
        self.assertEqual(human['minutes_total'],5)
        self.assertEqual(reference['minutes_total'],5)
        self.assertIsNone(report['population_error_estimate'])
        with self.assertRaises(ValueError):evaluate(selected,labels+labels[:1])
        with self.assertRaises(ValueError):evaluate(selected,[dict(labels[0],reference_kind='AI')])
        with self.assertRaises(ValueError):evaluate(selected,[dict(labels[0],minutes='nan')])
        with self.assertRaises(ValueError):evaluate(selected,[dict(labels[0],basis='')])

    def test_mismatched_panel_and_cross_group_duplicate_rejected(self):
        a,b,c=self.fixture()
        with self.assertRaises(ValueError):plan(a[:-1],b,c,postgres_count=3,diverted_count=9)
        for field,value in [('tokens','99999'),('raw_path','/other/raw')]:
            bad=[dict(r) for r in a];bad[0][field]=value
            with self.assertRaises(ValueError):plan(bad,b,c,postgres_count=3,diverted_count=9)
        with self.assertRaises(ValueError):plan(a,b,c+[dict(c[0],stage='source_path_review')],postgres_count=3,diverted_count=9)

    def test_allocation_respects_capacity_and_every_stratum(self):
        self.assertEqual(sum(allocate({'a':1,'b':9,'c':10},9).values()),9)
        self.assertEqual(allocate({'a':1,'b':9,'c':10},9)['a'],1)
        with self.assertRaises(ValueError):allocate({'a':1,'b':9},1)

    def test_write_once_preserves_previous_plan_and_inputs(self):
        with tempfile.TemporaryDirectory() as folder:
            inputs=self.fixture()
            summary=run(*inputs,folder,postgres_count=3,diverted_count=9)
            self.assertEqual(summary,run(*inputs,folder,postgres_count=3,diverted_count=9))
            with (Path(folder)/'labels-template.csv').open() as handle:
                template=list(csv.DictReader(handle))
            self.assertTrue(all(not r['reference_result'] and not r['recommendation'] for r in template))
            before=(Path(folder)/'plan.csv').read_bytes()
            with self.assertRaises(ValueError):run(*inputs,folder,seed=1,postgres_count=3,diverted_count=9)
            self.assertEqual((Path(folder)/'plan.csv').read_bytes(),before)


if __name__=='__main__':unittest.main()
