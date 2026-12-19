"""Exact small oracles and bounded-resource evidence, without a database."""
import json
import random
import os
import subprocess
import sys
import unittest
from unittest.mock import patch

from datacollect import pair_metrics as metrics
from datacollect.screening import Candidate, PAIR_TOKEN


def candidate(text, language='C'):
    return Candidate('local', text, {'primary_language': language})


def brute_rename(left, right):
    best = 0
    for i in range(len(left)):
        for j in range(len(right)):
            forward, reverse = {}, {}
            n = 0
            for a, b in zip(left[i:], right[j:]):
                ai = a.isidentifier() and a not in metrics._KEEP
                bi = b.isidentifier() and b not in metrics._KEEP
                if ai != bi:
                    break
                if ai:
                    if forward.get(a, b) != b or reverse.get(b, a) != a:
                        break
                    forward[a], reverse[b] = b, a
                elif a != b:
                    break
                n += 1
            best = max(best, n)
    return best if best >= 24 else 0


class PairMetricsTests(unittest.TestCase):
    def test_entire_body_and_exact_set_denominators(self):
        a = ' '.join(str(i) for i in range(100))
        b = ' '.join(str(i) for i in range(25, 100))
        result = metrics.measure_pair(candidate(a), candidate(b))
        self.assertTrue(result['complete'])
        self.assertEqual(result['logic_containment'], 1)
        self.assertAlmostEqual(result['logic_jaccard'], 71/96)
        self.assertEqual(result['literal20'], 56)
        self.assertEqual(result['rename_longest'], 75)
        self.assertEqual(result['rename_overlap24'], 1)
        json.dumps(result)

    def test_true_longest_above_64_and_identifier_bijection(self):
        left = ' '.join(['foo', '+', 'bar', '*']*30)
        right = ' '.join(['alice', '+', 'bob', '*']*30)
        result = metrics.measure_pair(candidate(left), candidate(right))
        self.assertEqual(result['rename_longest'], 120)
        self.assertEqual(result['rename_overlap24'], 1)
        bad = ' '.join(['alice', '+', 'alice', '*']*30)
        result = metrics.measure_pair(candidate(left), candidate(bad))
        self.assertEqual(result['rename_longest'], 0)
        self.assertEqual(result['rename_overlap24'], 0)

    def test_scope_mapping_resets_at_fragment_boundary(self):
        left = 'foo + bar ; ' + ' '.join(['foo','+','bar','*']*9)
        right = 'alice + bob ; ' + ' '.join(['bob','+','alice','*']*9)
        result = metrics.measure_pair(candidate(left), candidate(right))
        self.assertEqual(result['rename_longest'], brute_rename(PAIR_TOKEN.findall(left), PAIR_TOKEN.findall(right)))
        self.assertGreaterEqual(result['rename_longest'], 36)

    def test_shorter_than_24_is_not_weak_negative_evidence(self):
        result = metrics.measure_pair(candidate('a + b'), candidate('c + d'))
        self.assertFalse(result['complete'])
        self.assertEqual(result['rename_longest'], 0)
        self.assertEqual(result['rename_overlap24'], 0)
        self.assertTrue(result['snippets'])

    def test_comments_imports_ignored_strings_kept_only_in_literal(self):
        a = '/* comment */\n#include <a>\n'+('f("same");\n'*20)
        b = '/* DIFFERENT */\n#include <b>\n'+('g("same");\n'*20)
        result = metrics.measure_pair(candidate(a), candidate(b))
        self.assertTrue(result['complete'])
        self.assertEqual(result['rename_longest'], 80)
        self.assertEqual(result['literal20'], 0)
        changed = metrics.measure_pair(candidate(a), candidate(b.replace('same','different')))
        self.assertEqual(result['rename_overlap24'], changed['rename_overlap24'])

    def test_numbers_and_reserved_words_are_not_renameable(self):
        a = ' '.join(['if','a','+','1',';']*10)
        b = ' '.join(['for','b','+','2',';']*10)
        result = metrics.measure_pair(candidate(a), candidate(b))
        self.assertEqual(result['rename_longest'], 0)

    def test_multiset_overlap_not_set_overlap(self):
        a, b = candidate('a + '*50), candidate('b + '*25)
        result = metrics.measure_pair(a, b)
        self.assertEqual(result['rename_overlap24'], 1)
        self.assertEqual(result['rename_longest'], 50)

    def test_matches_are_located_after_unrelated_opening(self):
        shared = '\n'.join(f'int v{i} = {i};' for i in range(10))
        left = '// left\nleftOnly();\n'+shared+'\nfinishA();'
        right = '// right\nrightOnly(9);\n\n'+shared+'\nfinishB(8);'
        result = metrics.measure_pair(candidate(left), candidate(right))
        match = next(s for s in result['snippets'] if s['kind']=='literal_match')
        self.assertGreaterEqual(match['left']['start'], 3)
        self.assertGreaterEqual(match['right']['start'], 4)
        self.assertIn('difference', [s['kind'] for s in result['snippets']])
        for snippet in result['snippets']:
            for side, text in [('left',left),('right',right)]:
                excerpt = snippet[side]
                self.assertIn(excerpt['text'], text)
                self.assertGreaterEqual(excerpt['start'], 1)
                self.assertLessEqual(len(excerpt['text']), metrics._EXCERPT_CHARS)
                self.assertEqual(excerpt['end']-excerpt['start'], excerpt['text'].rstrip('\n').count('\n'))

    def test_seed_explosion_and_lexical_errors_are_incomplete(self):
        with patch.object(metrics, '_MAX_WORK', 10):
            result = metrics.measure_pair(candidate('a + '*100), candidate('b + '*101))
        self.assertFalse(result['complete'])
        self.assertTrue(result['snippets'])
        result = metrics.measure_pair(candidate('x=(\n'+'a + '*30, 'Python'), candidate('b + '*30))
        self.assertFalse(result['complete'])

    def test_size_and_token_budget_incomplete(self):
        with patch.object(metrics, '_MAX_TOKENS', 25):
            result = metrics.measure_pair(candidate('x + '*40),candidate('y + '*40),cache_bytes=0)
        self.assertFalse(result['complete'])
        with patch.object(metrics, '_MAX_CHARS', 30):
            result = metrics.measure_pair(candidate('x + '*41),candidate('y + '*41),cache_bytes=0)
        self.assertFalse(result['complete'])

    def test_cache_keys_include_language_body_and_budget(self):
        with patch.object(metrics, '_features', wraps=metrics._features) as feature:
            a, b = candidate('a + '*20), candidate('b + '*20)
            metrics.measure_pair(a,b,cache_bytes=0)
            metrics.measure_pair(a,b)
            calls = feature.call_count
            metrics.measure_pair(a,b)
            self.assertEqual(feature.call_count, calls)
            metrics.measure_pair(candidate(a.text,'Java'),b)
            self.assertEqual(feature.call_count, calls+1)
            metrics.measure_pair(a,b,cache_bytes=0)
            self.assertEqual(metrics._CACHE_USED,0)

    def test_random_small_against_independent_bijection_oracle(self):
        rng = random.Random(731)
        alphabet = ['a','b','c','d','+', '-', ';','1','2']
        for _ in range(60):
            left = [rng.choice(alphabet) for _ in range(80)]
            right = [rng.choice(alphabet) for _ in range(80)]
            if rng.random()<.8:
                p, q = rng.randrange(10), rng.randrange(10)
                right[q:q+30] = [{'a':'e','b':'f','c':'g','d':'h'}.get(t,t) for t in left[p:p+30]]
            result = metrics.measure_pair(candidate(' '.join(left)),candidate(' '.join(right)),cache_bytes=0)
            self.assertTrue(result['complete'])
            self.assertEqual(result['rename_longest'],brute_rename(left,right))

    def test_hash_collisions_are_verified_not_treated_as_matches(self):
        class ConstantDigest:
            def digest(self):
                return bytes(8)
        with patch.object(metrics,'blake2b',return_value=ConstantDigest()):
            left = ' '.join(map(str,range(100)))
            right = ' '.join(map(str,range(25,100)))
            result = metrics.measure_pair(candidate(left),candidate(right),cache_bytes=0)
            self.assertEqual(result['literal20'],56)
            self.assertEqual(result['logic_containment'],1)
            self.assertAlmostEqual(result['logic_jaccard'],71/96)
            self.assertEqual(result['rename_longest'],75)
            self.assertEqual(result['rename_overlap24'],1)

    def test_original_snippets_long_line_blank_tail_and_formfeed(self):
        from datacollect.pair_triage import valid_snippets
        left = candidate(' '*5000+' '.join(map(str,range(100)))+'\n\n\n')
        right = candidate('\f'+' '.join(map(str,range(20,120)))+'\n\n')
        result = metrics.measure_pair(left,right)
        self.assertTrue(valid_snippets(result['snippets'],left,right))
        self.assertTrue(all(not s[side]['text'].endswith('\n')
                            for s in result['snippets'] for side in ('left','right')))

    def test_cross_process_evidence_is_hash_seed_independent(self):
        code = """
import json
from datacollect.screening import Candidate
from datacollect.pair_metrics import measure_pair
left = Candidate('a','\\n'.join('int value%d = %d;'%(i,i) for i in range(80)),{'primary_language':'C'})
right = Candidate('b',left.text.replace('value','other')+'different();',left.source)
print(json.dumps(measure_pair(left,right),sort_keys=True))
"""
        outputs = [subprocess.check_output([sys.executable,'-c',code],
                   env={**os.environ,'PYTHONHASHSEED':str(seed)}) for seed in (1,97)]
        self.assertEqual(outputs[0],outputs[1])

    def test_invalid_python_quote_and_open_block_comment(self):
        for body,language in [('value = \"oops\n','Python'),('/* unfinished\n','C')]:
            result = metrics.measure_pair(candidate(body+'a + '*80,language),candidate('b + '*80))
            self.assertFalse(result['complete'])
            self.assertIn('lexical scan',result['snippets'][0]['limitation'])

    def test_short_logic_anchor_reuses_real_unique_five_token_window(self):
        from datacollect.pair_triage import valid_snippets
        common = 'repeatKey(a, b); {0};\nrepeatKey(a, b); {1};\nuniqueFn(input, limit); {2};\n'
        left = candidate(common.format(901, 902, 903) + ' '.join(map(str, range(100))))
        right = candidate(common.format(801, 802, 803) + ' '.join(map(str, range(1000, 1100))))
        result = metrics.measure_pair(left, right)
        self.assertEqual(result['literal20'], 0)
        self.assertEqual(result['rename_longest'], 0)
        self.assertTrue(result['complete'])
        short = next(s for s in result['snippets'] if s['kind'] == 'logic5_match')
        self.assertEqual(short['left']['start'], 3)
        self.assertEqual(short['right']['start'], 3)
        self.assertIn('uniqueFn(input, limit)', short['left']['text'])
        self.assertIn('not strong', short['limitation'])
        self.assertTrue(valid_snippets(result['snippets'], left, right))

    def test_no_common_five_tokens_does_not_invent_matching_anchor(self):
        left = candidate(' '.join(map(str, range(100))))
        right = candidate(' '.join(map(str, range(1000, 1100))))
        result = metrics.measure_pair(left, right)
        self.assertEqual(result['logic_containment'], 0)
        self.assertEqual([s['kind'] for s in result['snippets']], ['difference'])
