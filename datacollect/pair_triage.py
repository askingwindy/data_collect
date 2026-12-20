"""Conservative observation and reproducible stratified audit, without changing signatures."""
from hashlib import sha256
import json
import math
import re

from .screening import physical_lines


def source_context(rows):
    # Validate every alias; selecting only the first source can hide same-upstream reuse.
    from .pipeline import validate_origin
    from .discovery import HINTS
    origins, languages = set(), set()
    primary = None
    aliases_valid = True
    trusted = bool(rows)
    for index, row in enumerate(rows):
        languages.add(row.get('primary_language') or 'unknown')
        try:
            validate_origin(row)
            project = row['project'].lower().removesuffix('.git')
            if row['channel'] != 'GitHub' or len(project.split('/')) != 2:
                trusted = False
            origins.add('github/' + project)
            if index == 0 and row['channel'] == 'GitHub':
                primary = 'github/' + project
            path = row['native_key'].lower()
            if (HINTS['vendor'].search(path)
                    or re.search(r'(^|/)(vendors|contrib|bundled)(/|$)', path)
                    or re.search(r'(^|/)(lib|libs|libraries)/(librdkafka|zstd)([-/]|$)', path)
                    or re.search(r'(^|/)(cmake/)?utilities/cm[^/]+(/|$)', path)):
                trusted = False
        except (ValueError, KeyError, TypeError, AttributeError):
            trusted = False
            aliases_valid = False
    return dict(origins=sorted(origins), trusted=trusted and len(origins) == 1 and len(languages) == 1
                and 'unknown' not in languages,
                languages=sorted(languages), primary=primary, aliases_valid=aliases_valid)


def context_snippets(left, right):
    """Readable bounded context is still useful when no matching interval exists."""
    result = []
    lines = [physical_lines(c.text) for c in (left, right)]
    if any(not any(line.strip() for line in side) for side in lines):
        return result
    for fraction in (0, .5, 1):
        snippet = dict(kind='context', limitation='Context only; not an aligned or matching interval')
        for side, values in zip(('left', 'right'), lines):
            start = min(int((len(values) - 1) * fraction), max(0, len(values) - 3))
            # Find nearby readable context, including for originals with long blank tails.
            if not any(v.strip() for v in values[start:start+3]):
                start = next(i for i, v in enumerate(values) if v.strip())
            text = '\n'.join(values[start:start+3])[:1200]
            if not text.strip():
                start = next(i for i in range(start, len(values)) if values[i].strip())
                text = values[start].lstrip()[:1200]
            snippet[side] = dict(start=start+1, end=start+1+text.count('\n'), text=text)
        if snippet not in result:
            result.append(snippet)
    return result


def valid_snippets(snippets, left=None, right=None):
    if not isinstance(snippets, list) or not snippets:
        return False
    originals = None if left is None else dict(left=physical_lines(left.text), right=physical_lines(right.text))
    for snippet in snippets:
        if not isinstance(snippet, dict) or not isinstance(snippet.get('kind'), str):
            return False
        for side in ('left', 'right'):
            value = snippet.get(side)
            if not isinstance(value, dict):
                return False
            start, end, text = (value.get(k) for k in ('start', 'end', 'text'))
            if (type(start) is not int or type(end) is not int or start < 1 or end < start
                    or not isinstance(text, str) or not text.strip() or len(text) > 8000
                    or text.count('\n') != end-start):
                return False
            if originals is not None:
                lines = originals[side]
                if end > len(lines) or text not in '\n'.join(lines[start-1:end]):
                    return False
    return True


def observe(task, left, right, proof, metrics, *, large, audit_rate=.1, audit_seed='pair-audit'):
    if not math.isfinite(audit_rate) or not 0 <= audit_rate <= 1 or not audit_seed:
        raise ValueError('Expected audit rate in [0,1] and a nonempty audit seed')
    hit = task.get('hit_summary') or {}
    if isinstance(hit, str):
        hit = json.loads(hit)
    single = hit == dict(logic=0, skel=1, frag=0) and all(type(n) is int for n in hit.values())
    contexts = [c.source.get('pair_source', {}) for c in (left, right)]
    cross = bool(all(c.get('primary') for c in contexts) and contexts[0]['primary'] != contexts[1]['primary'])
    auto_trusted = bool(cross and all(c.get('trusted') for c in contexts)
                        and set(contexts[0].get('origins', ())).isdisjoint(contexts[1].get('origins', ())))
    complete = metrics.get('complete') is True
    def finite(key):
        value = metrics.get(key)
        return type(value) in (float, int) and math.isfinite(value)
    measured = (complete and all(finite(k) for k in ('logic_containment', 'logic_jaccard', 'literal20',
                                                   'rename_longest', 'rename_overlap24')))
    signal = lambda key, threshold: finite(key) and metrics[key] >= threshold
    general_risk = bool(proof.get('strong') or proof.get('rename') or signal('logic_containment', .05)
                        or signal('literal20', 1) or signal('rename_longest', 64) or signal('rename_overlap24', .01))
    # Positive local evidence remains useful even if another full scan exhausted its budget.
    strong = bool(proof.get('strong') or proof.get('rename') or signal('logic_containment', .5)
                  or signal('rename_longest', 64) or signal('rename_overlap24', .1))
    eligible = bool(single and cross and measured and proof.get('shared') == [] and not general_risk
                    and proof.get('strong') is False and proof.get('rename') is False
                    and proof.get('mode') != 'python_unresolved' and 0 <= metrics['logic_jaccard'] <= 1
                    and 0 <= metrics['logic_containment'] < .05 and metrics['literal20'] == 0
                    and 0 <= metrics['rename_longest'] < 64 and 0 <= metrics['rename_overlap24'] < .01
                    and valid_snippets(proof.get('snippets'), left, right))
    languages = sorted({c.source.get('primary_language') or 'unknown' for c in (left, right)})
    stratum = '|'.join(('+'.join(languages), 'large' if large else 'ordinary',
                        'cross_repo' if cross else 'untrusted_or_same', 'single_skeleton' if single else 'other_hits'))
    unit = f'{audit_seed}|{stratum}|{task["text_id_a"]}|{task["text_id_b"]}'
    draw = int.from_bytes(sha256(unit.encode()).digest()[:8], 'big') / 2**64
    selected = eligible and draw < audit_rate
    return dict(task_id=task['task_id'], eligible=eligible, strong_risk=strong, general_risk=general_risk, large=large,
                trusted_cross_repo=bool(cross), auto_source_eligible=auto_trusted, metrics_complete=bool(measured), stratum=stratum,
                audit_selected=selected, audit_rate=audit_rate, audit_seed=audit_seed,
                audit_draw=draw, audit_method='deterministic_bernoulli_within_stratum',
                result='audit' if selected else 'low_overlap' if eligible else 'risk' if strong else 'ordinary')


def review_route(triage):
    """Propose the next review after a full comparison. Never close a task here."""
    if not triage['metrics_complete']:
        return 'human_incomplete'
    if triage['audit_selected']:
        return 'human_audit'
    if triage['eligible']:
        return 'low_overlap' if triage['auto_source_eligible'] else 'human_source'
    return 'llm_candidate'
