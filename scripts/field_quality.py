#!/usr/bin/env python3
"""Offline evidence preparation and review validation; never assigns quality.

Inputs are a CSV manifest (clean_path, raw_path, project, path) and a local
tokenizer. Literal text comparisons only; no database, network, digests or
generated per-object opinions. Source code is read as text and never executed.
"""
import argparse
import csv
import difflib
import json
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from datacollect.text import CounterTokens
from scripts.review_evidence import context_scan, changed_ranges, logic_evidence, privacy


def read_rows(path):
    with Path(path).open(encoding='utf-8', newline='') as handle:
        return list(csv.DictReader(handle))


def language(path):
    return {'.py': 'Python', '.c': 'C', '.go': 'Go', '.ts': 'TypeScript',
            '.java': 'Java', '.clj': 'Clojure'}.get(Path(path).suffix, 'text')


def observe(row, counter):
    final = Path(row['clean_path']).read_text(encoding='utf-8')
    raw = Path(row['raw_path']).read_bytes().decode('utf-8-sig').replace('\r\n', '\n').replace('\r', '\n')
    lang = language(row['path'])
    masked, regions, error = context_scan(final, lang)
    logic = logic_evidence(final, lang, masked)
    lines = final.splitlines()
    windows = []
    for example in logic['reading_examples']:
        a, b = example['definition']
        # Read the entry and a distinct central portion of each selected function.
        spans = [(a, min(b, a + 15))]
        if b - a > 25:
            middle = (a + b) // 2
            spans.append((middle, min(b, middle + 12)))
        windows.append(dict(function=example['function'], definition=[a, b],
                            spans=[dict(start=x, end=y, text='\n'.join(lines[x-1:y])) for x, y in spans],
                            calls=example['calls']))
    return dict(row, tokens=counter.count(final), lines=len(lines),
                normalized_raw_equal=raw == final, changes=changed_ranges(raw, final),
                privacy=privacy(final, regions), parse_observation=error,
                function_count=logic['function_definition_count'],
                reading_windows=windows, head='\n'.join(lines[:12]), tail='\n'.join(lines[-8:]))


def literal_overlaps(rows, minimum=30):
    """Same-project candidate comparisons. Emit readable blocks, never a score.

    SequenceMatcher's popular-line heuristic can miss boilerplate; this is an
    aid to review, not a global similarity clearance or an automatic decision.
    """
    texts = [Path(r['clean_path']).read_text(encoding='utf-8') for r in rows]
    findings = []
    for i, left in enumerate(rows):
        for j in range(i):
            right = rows[j]
            if texts[i] == texts[j]:
                findings.append(dict(left=left['clean_path'], right=right['clean_path'], kind='exact'))
            elif left['project'] == right['project']:
                a, b = texts[i].splitlines(), texts[j].splitlines()
                matches = difflib.SequenceMatcher(None, a, b, autojunk=True).get_matching_blocks()
                blocks = [dict(left=[m.a+1, m.a+m.size], right=[m.b+1, m.b+m.size],
                               text='\n'.join(a[m.a:m.a+m.size])) for m in matches
                          if m.size >= minimum and sum(bool(s.strip()) for s in a[m.a:m.a+m.size]) >= minimum // 2]
                if blocks:
                    findings.append(dict(left=left['clean_path'], right=right['clean_path'], kind='shared_literal_blocks', blocks=blocks))
    return findings


def validate_review(row, original, counter=None, measured_tokens=None):
    """Bind the existing readable CSV opinion to its actual object and JSON evidence."""
    errors = []
    for field in ('project', 'path', 'tokens', 'reason', 'evidence'):
        if not str(row.get(field, '')).strip():
            errors.append(f'missing {field}')
    if row.get('quality') not in {'keep', 'hold', 'exclude'}:
        errors.append('invalid quality')
    if not str(row.get('tokens', '')).isdigit():
        errors.append('invalid tokens')
    for field in ('project', 'path', 'item_id'):
        if original.get(field) and row.get(field) and row[field] != original[field]:
            errors.append(f'{field} differs from manifest')
    for field in ('raw_path', 'clean_path'):
        if original.get(field) and row.get(field) and Path(row[field]).resolve() != Path(original[field]).resolve():
            errors.append(f'{field} differs from manifest')
    if original.get('tokens') and str(original['tokens']) != str(row.get('tokens')):
        errors.append('tokens differ from manifest')
    # Historical CSVs combine a JSON path with Chinese prose and Lx–y references.
    match = re.search(r'([^\s；;]+\.json)(?=$|[\s；;])', row.get('evidence', ''))
    if not match:
        errors.append('missing JSON evidence path')
        return errors
    try:
        proof = json.loads(Path(match[1]).read_text(encoding='utf-8'))
        if not isinstance(proof, dict):
            raise ValueError('Evidence must be a JSON object')
        for field in ('project', 'path'):
            if proof.get(field) != original.get(field):
                errors.append(f'evidence {field} differs from manifest')
        for field in ('raw_path', 'clean_path'):
            if not proof.get(field) or Path(proof[field]).resolve() != Path(original[field]).resolve():
                errors.append(f'evidence {field} differs from manifest')
        if str(proof.get('tokens')) != str(row.get('tokens')):
            errors.append('evidence tokens differ from review')
        final = Path(original['clean_path']).read_text(encoding='utf-8')
        raw = Path(original['raw_path']).read_bytes().decode('utf-8-sig').replace('\r\n', '\n').replace('\r', '\n')
        lines = final.splitlines()
        if proof.get('lines') != len(lines):
            errors.append('evidence line count differs from final body')
        if proof.get('normalized_raw_equal') != (raw == final) or proof.get('changes') != changed_ranges(raw, final):
            errors.append('evidence cleaning differences changed')
        if proof.get('head') != '\n'.join(lines[:12]) or proof.get('tail') != '\n'.join(lines[-8:]):
            errors.append('evidence head/tail differs from final body')
        for window in proof.get('reading_windows', []):
            for span in window['spans']:
                a, b = span['start'], span['end']
                if not (1 <= a <= b <= len(lines)) or span['text'] != '\n'.join(lines[a-1:b]):
                    errors.append('evidence reading window differs from final body')
        refs = re.findall(r'\bL(\d+)(?:\s*[–—-]\s*(?:L)?(\d+))?', row.get('evidence', ''))
        if not refs or any(not (1 <= int(a) <= int(b or a) <= len(lines)) for a,b in refs):
            errors.append('missing or out-of-range reading line evidence')
        measured = counter.count(final) if counter else measured_tokens
        if measured is not None and measured != int(row['tokens']):
            errors.append('measured final tokens differ from review')
    except (OSError, ValueError, TypeError, KeyError, UnicodeError, AttributeError) as exc:
        errors.append(f'invalid evidence: {type(exc).__name__}: {exc}')
    return errors


def validate_reviews(manifest, reviews, counter=None):
    by_path = {str(Path(r['clean_path']).resolve()): r for r in manifest}
    expected = set(by_path)
    seen = set()
    errors = []
    if len(expected) != len(manifest):
        errors.append('manifest has duplicate resolved clean_path')
    for n, row in enumerate(reviews, 2):
        key = str(Path(row.get('clean_path', '')).resolve())
        if key in seen:
            errors.append(f'line {n}: duplicate clean_path')
        seen.add(key)
        if key in by_path:
            errors.extend(f'line {n}: {error}' for error in validate_review(row, by_path[key], counter))
    if seen != expected:
        errors.append(f'coverage mismatch: missing {len(expected-seen)}, extra {len(seen-expected)}')
    return errors


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--manifest', required=True)
    parser.add_argument('--tokenizer')
    parser.add_argument('--output')
    parser.add_argument('--reviews')
    args = parser.parse_args()
    rows = read_rows(args.manifest)
    if args.reviews:
        counter = CounterTokens(args.tokenizer) if args.tokenizer else None
        errors = validate_reviews(rows, read_rows(args.reviews), counter)
        print(json.dumps(dict(rows=len(rows), errors=errors), ensure_ascii=False))
        return int(bool(errors))
    if not args.tokenizer or not args.output:
        parser.error('--tokenizer and --output required to prepare evidence')
    out = Path(args.output)
    out.mkdir(parents=True, exist_ok=True)
    counter = CounterTokens(args.tokenizer)
    observations = []
    for n, row in enumerate(rows, 1):
        try:
            result = observe(row, counter)
            observations.append(result)
            (out / f'{n:03}.json').write_text(json.dumps(result, ensure_ascii=False, indent=2) + '\n')
        except Exception as exc:
            observations.append(dict(**row, error=f'{type(exc).__name__}: {exc}'))
    (out / 'observations.json').write_text(json.dumps(observations, ensure_ascii=False, indent=2) + '\n')
    readable = [r for r in observations if 'error' not in r]
    (out / 'overlaps.json').write_text(json.dumps(literal_overlaps(readable), ensure_ascii=False, indent=2) + '\n')
    print(json.dumps(dict(rows=len(rows), errors=sum('error' in r for r in observations))))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
