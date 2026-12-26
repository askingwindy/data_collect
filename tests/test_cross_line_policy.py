"""Cross-line containment observations preserve hard identity and exact checks."""
from collections import defaultdict
from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from datacollect.machine_review import History
from datacollect.signatures import overlap, pair_disposition
from scripts.verify_delivery_datatrove import _all_pairs, _check, records


def identity(kind, project='org/tool', key=None):
    return dict(kind=kind, project=project, native_key=key or ('repo' if kind == 'repo' else 'pull/7'))


class CrossLinePolicyTests(unittest.TestCase):
    def setUp(self):
        self.short = ' '.join('word' + str(i) for i in range(120))
        self.long = self.short + ' ' + ' '.join('other' + str(i) for i in range(160))
        self.metrics = overlap(self.short, self.long)

    def test_observation_requires_only_unambiguous_cross_line_and_low_jaccard(self):
        self.assertGreaterEqual(self.metrics['containment'], .7)
        self.assertLess(self.metrics['jaccard'], .88)
        pr, repo = identity('pr'), identity('repo')
        for groups in (([pr], [repo]), ([repo], [pr]),
                       ([pr], [identity('repo', 'other/tool')])):
            self.assertEqual(pair_disposition(self.metrics, groups), 'cross_line_containment_observation')
        for groups in (([pr], []), ([pr], [repo, repo]), ([repo], [repo]),
                       ([pr], [identity('pr', 'other/tool')]),
                       ([pr], [dict(repo, native_key='')])):
            self.assertEqual(pair_disposition(self.metrics, groups), 'duplicate')
        self.assertEqual(pair_disposition(self.metrics, ([pr], [identity('pr', key='pull/8')])), 'same_project_pr')
        self.assertEqual(pair_disposition(self.metrics, ([pr], [repo]), exact=True), 'duplicate')
        almost_same = overlap(self.short, self.short + ' suffix')
        self.assertGreaterEqual(almost_same['jaccard'], .88)
        self.assertEqual(pair_disposition(almost_same, ([pr], [repo])), 'duplicate')

    def test_independent_check_keeps_raw_hits_and_unrecalled_observation(self):
        with TemporaryDirectory() as tmp:
            part = Path(tmp) / 'part-1.jsonl'
            texts = [self.short, self.long]
            sources = ['GitHub PR: org/tool#7', 'GitHub: org/tool (aaaaaaaaaaaa) 仓库级序列']
            rows = [dict(id=sha256(t.encode()).hexdigest(), text=t, meta=dict(source=s)) for t,s in zip(texts,sources)]
            part.write_text(''.join(json.dumps(r) + '\n' for r in rows))
            ids, positions, identities = [], [], []
            list(records([part], ids, {}, {}, positions, identities))
            observations = {}
            self.assertEqual(_check({(0,1)}, positions, identities, observations), (set(), 0))
            self.assertEqual(set(observations), {(0,1)})
            observations = {}
            hits, report = _all_pairs(positions, identities, ids, set(), 2, observations)
            self.assertFalse(hits)
            self.assertEqual((report['threshold_hits'], report['missed_by_minhash'],
                              report['automatic_duplicate_hits'], report['cross_line_observation_hits']), (1,1,0,1))
            self.assertTrue(report['threshold_pairs'][0]['observation'])
            self.assertFalse(report['threshold_pairs'][0]['automatic_duplicate'])

    def test_history_observation_is_replayable_and_stronger_match_still_blocks(self):
        with TemporaryDirectory() as tmp:
            part = Path(tmp) / 'part-1.jsonl'
            digest = sha256(self.long.encode()).hexdigest()
            part.write_text(json.dumps(dict(id=digest, text=self.long)) + '\n')
            history = object.__new__(History)
            history.exact, history.identities, history.counts = set(), set(), [1]
            history.by_project_kind = defaultdict(list)
            history.by_project_kind['org/tool', 'repo'].append((part,0,digest,identity('repo')))
            history.keys = lambda text, language: []
            row = dict(identity('pr'), text_sha256=sha256(self.short.encode()).digest(), primary_language='Python')
            self.assertEqual(history.matches(row, self.short), [])
            self.assertEqual(history.observed_matches[0]['sha256'], digest)
            self.assertEqual(history.observed_matches[0]['offset'], 0)
            self.assertTrue(history.observed_matches[0]['metrics']['duplicate'])
            stronger = self.long + ' suffix'
            row['text_sha256'] = sha256(stronger.encode()).digest()
            self.assertEqual(history.matches(row, stronger), [digest])
            self.assertEqual(history.observed_matches, [])
