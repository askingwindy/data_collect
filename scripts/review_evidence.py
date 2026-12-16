#!/usr/bin/env python3
"""Offline per-object observations. No quality/license decisions or retention claims."""
import argparse
import ast
import bisect
import csv
import difflib
import io
import json
import re
import sys
import time
import tokenize
import warnings
from collections import Counter, defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from datacollect import text as text_rules
from datacollect.screening import physical_lines, ranges
from datacollect.store import ROOT, WORK

LICENSES = {
    'Apache-2.0': r'Apache License(?:,?\s+Version)?\s*2|apache\.org/licenses/LICENSE-2\.0|SPDX-License-Identifier:\s*Apache-2\.0',
    'MIT-style': r'Permission is hereby granted, free of charge|\bMIT License\b|SPDX-License-Identifier:\s*MIT\b',
    'BSD-style': r'Redistribution and use in source and binary forms|BSD[- ](?:[23][ -]Clause|style)|SPDX-License-Identifier:\s*BSD-',
    'LGPL-family': r'GNU (?:Lesser|Library) General Public License|SPDX-License-Identifier:\s*LGPL-',
    'GPL-family': r'GNU General Public License|SPDX-License-Identifier:\s*GPL-',
    'PSF/Python': r'PYTHON SOFTWARE FOUNDATION LICENSE|PSF LICENSE|Python-2\.0',
    'PostgreSQL': r'PostgreSQL License',
    'MPL-family': r'Mozilla Public License|SPDX-License-Identifier:\s*MPL-',
    'public-domain-claim': r'\bpublic domain\b|SPDX-License-Identifier:\s*(?:CC0|Unlicense)',
}
NOTICE = {
    'copyright': r'\bcopyright\b|©',
    'attribution': r'\b(?:authors?|written by|contributed by|developed by)\b|@author\b',
    'external_derivation': r'\b(?:derived from|derives from|adapted from|ported from|copied from|borrowed from|based on)\b',
    'license_file_reference': r'\b(?:licen[cs]e|copying)(?:\.\w+)?\s+(?:file|agreement)\b|see\s+(?:the\s+)?licen[cs]e',
    'SPDX_marker': r'SPDX-License-Identifier\s*:',
}
C_TOKENS = re.compile(r'(?P<comment>/\*[\s\S]*?\*/|//[^\n]*)|(?P<string>"(?:\\[\s\S]|[^"\\])*"|\'(?:\\[\s\S]|[^\'\\])*\'|`[^`]*`)')
CALL = re.compile(r'\b([A-Za-z_$][\w$]*(?:\s*(?:\.|->|::)\s*[A-Za-z_$][\w$]*)*)\s*\(')
CONTROLS = {'if', 'for', 'while', 'switch', 'catch', 'sizeof', 'typeof', 'alignof', 'return', 'with', 'select', 'func', 'function'}


def load(path):
    return json.loads(Path(path).read_text(encoding='utf-8'))


def offsets(text):
    return [0] + [m.end() for m in re.finditer('\n', text)]


def line_at(starts, position):
    return bisect.bisect_right(starts, position)


def context_scan(text, language):
    """Mask comments/strings, preserve every LF and code offset; never evaluate tokens."""
    starts = offsets(text)
    regions, pieces, previous = [], [], 0
    error = None
    if language == 'Python':
        tokens = []
        try:
            for token in tokenize.generate_tokens(io.StringIO(text).readline):
                if token.type in (tokenize.COMMENT, tokenize.STRING):
                    a = starts[token.start[0] - 1] + token.start[1]
                    b = starts[token.end[0] - 1] + token.end[1]
                    tokens.append((a, b, 'comment' if token.type == tokenize.COMMENT else 'string'))
        except (tokenize.TokenError, IndentationError, SyntaxError) as exc:
            error = type(exc).__name__
    else:
        tokens = [(m.start(), m.end(), m.lastgroup) for m in C_TOKENS.finditer(text)]
    for a, b, kind in tokens:
        pieces.extend((text[previous:a], re.sub(r'[^\n]', ' ', text[a:b])))
        region = dict(start=line_at(starts, a), end=line_at(starts, max(a, b - 1)), kind=kind,
                      start_offset=a, end_offset=b)
        if regions and kind == 'comment' and regions[-1]['kind'] == kind and region['start'] <= regions[-1]['end'] + 1:
            regions[-1]['end'] = max(regions[-1]['end'], region['end'])
            regions[-1]['end_offset'] = b
        else:
            regions.append(region)
        previous = b
    pieces.append(text[previous:])
    return ''.join(pieces), regions, error


def contexts_for(regions, start, end):
    result = {r['kind'] for r in regions if r['start'] <= end and r['end'] >= start}
    return sorted(result) if result else ['code_or_unclassified']


def span_contexts(regions, masked, start, end):
    kinds = {r['kind'] for r in regions if r['start_offset'] < max(end, start + 1) and r['end_offset'] > start}
    if masked is not None and masked[start:end].strip():
        kinds.add('code')
    return sorted(kinds) if kinds else ['code_or_unclassified']


def notices(text):
    lines = physical_lines(text)
    found = {kind: [] for kind in NOTICE}
    families = defaultdict(list)
    for n, line in enumerate(lines, 1):
        for kind, pattern in NOTICE.items():
            if re.search(pattern, line, re.I):
                found[kind].append(n)
        for family, pattern in LICENSES.items():
            if re.search(pattern, line, re.I):
                families[family].append(n)
    return dict(markers={k: dict(count=len(v), line_ranges=ranges(v)) for k, v in found.items()},
                license_families={k: dict(count=len(v), line_ranges=ranges(v)) for k, v in families.items()},
                interpretation='Literal notices/references only; may be quotes or embedded third-party terms, not a license determination')


def privacy(text, regions):
    starts = offsets(text)
    found = []
    patterns = [(name, getattr(text_rules, name)) for name in ('EMAIL', 'CONTACT', 'SPACED_CONTACT', 'DOTTED_CONTACT', 'LABELLED', 'SOCIAL_LITERAL') if hasattr(text_rules, name)]
    patterns += [('unlabelled_mobile_candidate', re.compile(r'(?<![\w.])(?:\+?86[ -]?)?1[3-9]\d{9}(?![\w.])')),
                 ('numeric_identity_candidate', re.compile(r'(?<![\w.])[1-9]\d{5}(?:19|20)\d{9}[\dXx](?![\w.])')),
                 ('account_URL_reference_not_person_determination', re.compile(r'https?://(?:github|gitlab)\.com/[^/\s\"<>]+'))]
    for category, pattern in patterns:
        positions = []
        context_counts = Counter()
        for match in pattern.finditer(text):
            if 'value' in match.groupdict() and (match['value'] or '').startswith('ANON_'):
                continue
            at = match.start('user') if 'user' in match.groupdict() else match.start('value') if 'value' in match.groupdict() else match.start()
            positions.append(line_at(starts, at))
            context_counts.update(span_contexts(regions, None, at, at + 1))
        if positions:
            found.append(dict(category=category, occurrences=len(positions), line_ranges=ranges(positions),
                              contexts=dict(context_counts)))
    return dict(candidates=found, total_candidate_occurrences=sum(r['occurrences'] for r in found),
                limitations='No confirmed identities; numeric literals/examples and organization URLs can be false positives. No personal values or URLs are emitted.')


def changed_ranges(raw_text, final_text):
    left, right = physical_lines(raw_text), physical_lines(final_text)
    if len(left) == len(right):
        return [dict(raw=[a, b], final=[a, b], operation='replace') for a, b in ranges(n for n, (x, y) in enumerate(zip(left, right), 1) if x != y)]
    return [dict(raw=[a + 1, b] if a < b else None, final=[c + 1, d] if c < d else None, operation=tag)
            for tag, a, b, c, d in difflib.SequenceMatcher(None, left, right, autojunk=False).get_opcodes() if tag != 'equal']


def change_evidence(raw_text, final_text, raw_regions, final_regions, raw_notice, raw_masked=None, final_masked=None):
    changes = changed_ranges(raw_text, final_text)
    raw_lines, final_lines = physical_lines(raw_text), physical_lines(final_text)
    raw_starts, final_starts = offsets(raw_text), offsets(final_text)
    notice_positions = [n for entry in list(raw_notice['markers'].values()) + list(raw_notice['license_families'].values())
                        for a, b in entry['line_ranges'] for n in range(a, b + 1)]
    for change in changes:
        a, b = change['raw'] or [0, 0]
        c, d = change['final'] or [0, 0]
        raw_fragment = '\n'.join(raw_lines[a - 1:b]) if a else ''
        final_fragment = '\n'.join(final_lines[c - 1:d]) if c else ''
        spans = []
        if a and c and b - a == d - c:
            for left_line, right_line in zip(range(a, b + 1), range(c, d + 1)):
                left, right = raw_lines[left_line - 1], final_lines[right_line - 1]
                first = 0
                while first < min(len(left), len(right)) and left[first] == right[first]:
                    first += 1
                left_stop, right_stop = len(left), len(right)
                while left_stop > first and right_stop > first and left[left_stop - 1] == right[right_stop - 1]:
                    left_stop -= 1
                    right_stop -= 1
                spans.append(dict(raw_line=left_line, final_line=right_line,
                                  raw_columns_zero_based=[first, left_stop], final_columns_zero_based=[first, right_stop],
                                  raw_contexts=span_contexts(raw_regions, raw_masked, raw_starts[left_line - 1] + first, raw_starts[left_line - 1] + left_stop),
                                  final_contexts=span_contexts(final_regions, final_masked, final_starts[right_line - 1] + first, final_starts[right_line - 1] + right_stop)))
        region_notices = [n for region in raw_regions if region['start'] <= b and region['end'] >= a
                          for n in notice_positions if region['start'] <= n <= region['end']]
        change.update(raw_contexts=sorted({k for span in spans for k in span['raw_contexts']}) if spans else contexts_for(raw_regions, a, b) if a else [],
                      final_contexts=sorted({k for span in spans for k in span['final_contexts']}) if spans else contexts_for(final_regions, c, d) if c else [],
                      character_spans=spans,
                      intersects_license_or_attribution=any(a <= n <= b for n in notice_positions),
                      inside_notice_comment_or_string_block=bool(region_notices),
                      nearby_notice_lines=sorted(n for n in notice_positions if a - 3 <= n <= b + 3),
                      new_anonymization_markers=len(re.findall(r'ANON_[A-Z_]+_\d+', final_fragment)) - len(re.findall(r'ANON_[A-Z_]+_\d+', raw_fragment)),
                      raw_contact_kinds=[p['category'] for p in privacy(raw_fragment, [])['candidates']],
                      final_contact_kinds=[p['category'] for p in privacy(final_fragment, [])['candidates']],
                      interpretation='Review attribution/rights, link semantics and code-string use; classification does not establish harmlessness')
    return changes


def python_logic(text):
    functions, calls, branches = [], [], []
    try:
        with warnings.catch_warnings():
            warnings.simplefilter('ignore', SyntaxWarning)
            tree = ast.parse(text)
    except (SyntaxError, ValueError, RecursionError) as exc:
        return dict(method='Python AST parse without execution', error_type=type(exc).__name__, functions=[], calls=[], branches=[])

    class Visitor(ast.NodeVisitor):
        def __init__(self):
            self.scope, self.owner = [], None

        def visit_ClassDef(self, node):
            self.scope.append(node.name)
            self.generic_visit(node)
            self.scope.pop()

        def function(self, node):
            index = len(functions)
            functions.append(dict(name='.'.join(self.scope + [node.name]), simple_name=node.name,
                                  line=node.lineno, end_line=node.end_lineno, kind=type(node).__name__))
            previous = self.owner
            self.owner = index
            self.scope.append(node.name)
            for child in node.body:
                self.visit(child)
            self.scope.pop()
            self.owner = previous

        visit_FunctionDef = function
        visit_AsyncFunctionDef = function

        def visit_Call(self, node):
            def symbol(value):
                if isinstance(value, ast.Name):
                    return value.id
                if isinstance(value, ast.Attribute):
                    prefix = symbol(value.value)
                    return (prefix + '.' if prefix else '') + value.attr
                return ''
            calls.append(dict(line=node.lineno, target=symbol(node.func) or 'dynamic_target_unresolved', owner=self.owner))
            self.generic_visit(node)

        def generic_visit(self, node):
            if isinstance(node, (ast.If, ast.For, ast.AsyncFor, ast.While, ast.Try, ast.ExceptHandler, ast.Match)):
                branches.append(dict(line=node.lineno, kind=type(node).__name__, owner=self.owner))
            super().generic_visit(node)

    Visitor().visit(tree)
    return dict(method='Python AST named definitions/calls/control flow, no execution', functions=functions, calls=calls, branches=branches)


def compiled_logic(masked, language):
    starts = offsets(masked)
    if language == 'Go':
        signature = r'\bfunc\s+(?:\([^)]*\)\s*)?(?P<name>\w+)\s*(?:\[[^\]]*\]\s*)?\([^;{}]*\)[^;{}]*\{'
    elif language == 'TypeScript':
        signature = r'(?m)^[ \t]*(?:(?:export|declare|async|public|private|protected|static|override|get|set)\s+)*(?:function\s+)?(?P<name>[A-Za-z_$][\w$]*)\s*(?:<[^;{}]*?>\s*)?\([^;{}]*\)\s*(?::[^;{}=]+)?\s*\{'
    else:
        signature = r'(?m)^[ \t]*(?:[A-Za-z_$][\w$.*&:<>?,\[\]]*[ \t\n]+)+(?P<name>[A-Za-z_$][\w$]*)\s*\([^;{}]*\)\s*(?:throws\s+[\w., ]+)?\s*\{'
    brace_ends, stack = {}, []
    for match in re.finditer(r'[{}]', masked):
        if match.group() == '{':
            stack.append(match.start())
        elif stack:
            brace_ends[stack.pop()] = match.start()
    functions = []
    declaration_offsets = set()
    for match in re.finditer(signature, masked):
        name = match['name']
        if name in CONTROLS:
            continue
        body = match.end() - 1
        if body not in brace_ends:
            continue
        declaration_offsets.add(match.start('name'))
        functions.append(dict(name=name, simple_name=name, line=line_at(starts, match.start('name')),
                              end_line=line_at(starts, brace_ends[body]), body_start=body, body_end=brace_ends[body],
                              kind='named_definition_with_matched_body_braces'))
    functions.sort(key=lambda f: f['body_start'])

    def owners(events):
        opened, active = 0, []
        for position, event in events:
            while opened < len(functions) and functions[opened]['body_start'] <= position:
                while active and functions[active[-1]]['body_end'] < functions[opened]['body_start']:
                    active.pop()
                active.append(opened)
                opened += 1
            while active and functions[active[-1]]['body_end'] < position:
                active.pop()
            event['owner'] = active[-1] if active else None
            event['line'] = line_at(starts, position)
            yield event
    calls = []
    for match in CALL.finditer(masked):
        target = re.sub(r'\s+', '', match[1])
        if target in CONTROLS or match.start(1) in declaration_offsets:
            continue
        calls.append((match.start(), dict(target=target)))
    branches = [(m.start(), dict(kind=m.group())) for m in re.finditer(r'\b(?:if|else|for|while|switch|case|select|catch|try)\b', masked)]
    return dict(method=f'{language} comment/string-masked signatures with balanced body braces; not typechecked',
                functions=functions, calls=list(owners(calls)), branches=list(owners(branches)),
                limitations='Macros, anonymous/arrow functions, complex generic signatures and template/regex literals may be missed; static target names do not prove runtime dispatch')


def logic_evidence(text, language, masked):
    result = python_logic(text) if language == 'Python' else compiled_logic(masked, language)
    functions, calls, branches = result['functions'], result['calls'], result['branches']
    by_owner = defaultdict(lambda: dict(calls=[], branches=[]))
    for call in calls:
        by_owner[call['owner']]['calls'].append(call)
    for branch in branches:
        by_owner[branch['owner']]['branches'].append(branch)
    examples = []
    used = set()
    total = max(1, len(physical_lines(text)))
    # Choose spread reading starts with both calls and branches, not a depth score.
    for third in range(3):
        available = [(n, f) for n, f in enumerate(functions) if by_owner[n]['calls'] and by_owner[n]['branches'] and n not in used]
        if not available:
            break
        index, function = min(available, key=lambda pair: abs(pair[1]['line'] - total * (third + 0.5) / 3))
        used.add(index)
        examples.append(dict(function=function['name'], definition=[function['line'], function['end_line']],
                             calls=by_owner[index]['calls'][:5], branches=by_owner[index]['branches'][:5],
                             note='Reading locations only; unverified dispatch/depth'))
    definitions = defaultdict(list)
    for function in functions:
        definitions[function['simple_name']].append(function['line'])
    for example in examples:
        for call in example['calls']:
            call['same_file_name_candidate_definitions'] = definitions.get(re.split(r'\.|::|->', call['target'])[-1], [])
    for function in functions:
        function.pop('body_start', None)
        function.pop('body_end', None)
    result.update(function_definition_count=None if result.get('error_type') else len(functions),
                  static_call_count=len(calls), control_flow_count=len(branches), reading_examples=examples,
                  conclusions='No execution, semantic correctness, sufficient depth or independent quality conclusion')
    return result


def screening_index(directory):
    directory = Path(directory)
    quality = {r['ref']: r for r in load(directory / 'quality.json')}
    overlap = load(directory / 'overlap.json')
    links = defaultdict(list)
    for n, pair in enumerate(overlap.get('pairs', [])):
        for side, other in [('left', 'right'), ('right', 'left')]:
            links[pair[side]].append(dict(pair_index=n, other_ref=pair[other], relation=pair['relation'],
                                         own_same_ranges=pair[f'{side}_same_ranges'],
                                         other_same_ranges=pair[f'{other}_same_ranges'],
                                         matched_own_lines=pair[f'matched_{side}_lines']))
    for key in ('exact_groups', 'common_context_groups', 'evidence_groups'):
        for n, group in enumerate(overlap.get(key, [])):
            for ref in group['members']:
                links[ref].append(dict(group_type=key, group_index=n, size=group['size'], relation=group['relation']))
    return quality, links


def origin_index(summary):
    objects, rights = {}, {}
    for project in summary.get('projects', []):
        right = project.get('rights', {})
        entry = {k: right.get(k) for k in ('native_key', 'local_exists', 'exact_bytes_equal', 'complete_member_read', 'member_occurrences')}
        path = Path(right.get('local_path') or '')
        if right.get('local_path'):
            path = path if path.is_absolute() else ROOT / path
            if path.is_file():
                entry['textual_notices'] = notices(path.read_bytes().decode('utf-8', errors='replace'))
        rights[project['project']] = entry
        for record in project.get('records', []):
            objects[record['item_id']] = {k: record.get(k) for k in ('member_occurrences', 'member_is_regular', 'member_bytes', 'bytes_read', 'local_bytes', 'complete_member_read', 'exact_bytes_equal')}
    return objects, rights


def current_paths(path):
    result = {}
    with Path(path).open(encoding='utf-8', newline='') as stream:
        for row in csv.DictReader(stream, delimiter='\t'):
            item_id = int(row['item_id'])
            target = Path(row['text_location'])
            target = target if target.is_absolute() else ROOT / target
            if item_id in result and result[item_id] != target:
                raise ValueError('Conflicting authoritative current paths')
            result[item_id] = target
    return result


def observe(obj, preview_row, audit, origin, rights, screening, prior_logic, raw_path, final_path):
    item_id = int(obj['id'].split('-')[-1])
    final, language = obj['text'], obj['meta']['primary_language']
    masked, final_regions, final_context_error = context_scan(final, language)
    observation = dict(item_id=item_id, preview_row=preview_row, source_project=audit.get('project'),
                       native_key=audit.get('native_key'), language=language, token_count=obj['meta']['token_count'],
                       integrity=dict(raw_exists=raw_path.is_file(), audit_record_present=bool(audit),
                                      audit_token_count_matches_preview=audit.get('recomputed_tokens') == obj['meta']['token_count'],
                                      final_bytes=len(final.encode()), final_LF_count=final.count('\n')),
                       changes=[], privacy=privacy(final, final_regions), file_notices=notices(final),
                       project_rights_file_evidence=rights, existing_origin_evidence=origin,
                       logic=logic_evidence(final, language, masked), prior_logic_evidence=prior_logic,
                       final_context_error=final_context_error, review_conclusion=None, observations_only=True)
    evidence = observation['integrity']
    evidence['authoritative_current_path_available'] = final_path is not None
    evidence['final_file_exists'] = final_path is not None and final_path.is_file()
    evidence['final_file_exactly_equals_preview'] = final_path.read_bytes() == final.encode() if evidence['final_file_exists'] else None
    if raw_path.is_file():
        raw = raw_path.read_bytes()
        evidence.update(raw_bytes=len(raw), raw_byte_count_matches_audit=len(raw) == audit.get('expected_bytes'),
                        raw_bytes_exactly_equal_final=raw == final.encode(), BOM_removed=raw.startswith(b'\xef\xbb\xbf'),
                        raw_CRLF_count=raw.count(b'\r\n'), raw_bare_CR_count=raw.count(b'\r') - raw.count(b'\r\n'))
        try:
            normalized = raw.decode('utf-8-sig').replace('\r\n', '\n').replace('\r', '\n')
            evidence['normalized_raw_exactly_equals_final'] = normalized == final
            raw_masked, raw_regions, error = context_scan(normalized, language)
            observation['raw_context_error'] = error
            raw_notice = notices(normalized)
            observation['raw_file_notices'] = raw_notice
            observation['changes'] = change_evidence(normalized, final, raw_regions, final_regions, raw_notice, raw_masked, masked)
            evidence['changed_raw_lines'] = sum(b - a + 1 for c in observation['changes'] if c['raw'] for a, b in [c['raw']])
            evidence['changed_final_lines'] = sum(b - a + 1 for c in observation['changes'] if c['final'] for a, b in [c['final']])
            try:
                cleaned, note = text_rules.clean(raw)
                evidence['clean_raw_exactly_equals_final'] = cleaned == final
                evidence['current_cleaning_categories'] = note.get('anonymized_unique_values', {})
            except (ValueError, UnicodeError) as exc:
                evidence['clean_raw_exactly_equals_final'] = None
                evidence['cleaning_error_type'] = type(exc).__name__
        except UnicodeError as exc:
            evidence['raw_decode_error_type'] = type(exc).__name__
    observation['screening'] = {}
    ref = f'item:{item_id}'
    for name, (quality, links) in screening.items():
        row = quality.get(ref)
        observation['screening'][name] = dict(present=row is not None,
                                             counts=row.get('counts') if row else None,
                                             findings=row.get('findings', []) if row else [], overlap=links.get(ref, []))
    file_families = set(observation['file_notices']['license_families'])
    project_families = set((rights or {}).get('textual_notices', {}).get('license_families', {}))
    observation['license_family_difference_hint'] = sorted(file_families - project_families) if project_families else None
    return observation


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--preview', type=Path, default=WORK / 'scale/preview/data/part-000001.jsonl')
    parser.add_argument('--audit', type=Path, default=WORK / 'scale/acquisition/audit.json')
    parser.add_argument('--origin', type=Path, default=WORK / 'scale/review/origin/summary.json')
    parser.add_argument('--prior-logic', type=Path, default=WORK / 'scale/review/logic/evidence.json')
    parser.add_argument('--raw-directory', type=Path, default=WORK / 'raw')
    parser.add_argument('--current-paths', type=Path, default=WORK / 'net/review/current-paths.tsv',
                        help='Read-only export of item_id/text_location; old work/text paths are not authoritative')
    parser.add_argument('--output', type=Path, default=WORK / 'net/evidence')
    parser.add_argument('--expected-records', type=int, default=251)
    args = parser.parse_args()
    started = time.perf_counter()
    audit = {r['item_id']: r for r in load(args.audit)['objects']}
    origins, rights = origin_index(load(args.origin))
    paths = current_paths(args.current_paths)
    prior = {r['item_id']: dict(input_record_exists=True,
                               changed_ranges=[{k: c.get(k) for k in ('raw_start', 'raw_end', 'final_start', 'final_end')}
                                               for c in r.get('changes', [])],
                               prior_exact_text_equal=r.get('exact_text_equal')) for r in load(args.prior_logic).get('records', [])}
    screening = {name: screening_index(WORK / 'scale' / f'{name}-screening') for name in ('core', 'combined')}
    args.output.mkdir(parents=True, exist_ok=True)
    (args.output / 'items').mkdir(exist_ok=True)
    rows, errors, seen = [], [], set()
    with args.preview.open(encoding='utf-8') as stream:
        for number, line in enumerate(stream, 1):
            try:
                obj = json.loads(line)
                if not re.fullmatch(r'dc-\d+', obj['id']):
                    raise ValueError('Invalid ID')
                item_id = int(obj['id'].split('-')[-1])
                if item_id in seen:
                    raise ValueError('Repeated ID')
                seen.add(item_id)
                source = audit.get(item_id, {})
                observation = observe(obj, number, source, origins.get(item_id), rights.get(source.get('project')),
                                      screening, prior.get(item_id), args.raw_directory / f'{item_id}.txt', paths.get(item_id))
                (args.output / 'items' / f'{item_id}.json').write_text(json.dumps(observation, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
                integrity, logic = observation['integrity'], observation['logic']
                rows.append(dict(item_id=item_id, preview_row=number, source_project=source.get('project'), native_key=source.get('native_key'),
                                 language=observation['language'], token_count=observation['token_count'],
                                 raw_exists=integrity['raw_exists'], raw_byte_count_matches_audit=integrity.get('raw_byte_count_matches_audit'),
                                 normalized_raw_equals_final=integrity.get('normalized_raw_exactly_equals_final'),
                                 clean_raw_equals_final=integrity.get('clean_raw_exactly_equals_final'),
                                 stored_final_equals_preview=integrity['final_file_exactly_equals_preview'],
                                 changed_hunks=len(observation['changes']), changed_final_lines=integrity.get('changed_final_lines'),
                                 changes_in_notice_blocks=sum(c['inside_notice_comment_or_string_block'] for c in observation['changes']),
                                 changes_in_code_or_unclassified=sum(any(k in ('code', 'code_or_unclassified') for k in c['raw_contexts'] + c['final_contexts']) for c in observation['changes']),
                                 changes_in_strings=sum('string' in c['raw_contexts'] + c['final_contexts'] for c in observation['changes']),
                                 changes_in_comments=sum('comment' in c['raw_contexts'] + c['final_contexts'] for c in observation['changes']),
                                 privacy_candidate_occurrences=observation['privacy']['total_candidate_occurrences'],
                                 license_families=';'.join(observation['file_notices']['license_families']),
                                 project_rights_evidence_present=observation['project_rights_file_evidence'] is not None,
                                 project_rights_archive_exact_equal=(observation['project_rights_file_evidence'] or {}).get('exact_bytes_equal'),
                                 license_family_difference_hint=';'.join(observation['license_family_difference_hint'] or []),
                                 origin_exact_bytes_equal=(observation['existing_origin_evidence'] or {}).get('exact_bytes_equal'),
                                 prior_logic_record_present=observation['prior_logic_evidence'] is not None,
                                 function_definitions=logic['function_definition_count'], static_calls=logic['static_call_count'], branches=logic['control_flow_count'],
                                 logic_analysis_error=logic.get('error_type'), reading_examples=len(logic['reading_examples']),
                                 core_rule_hits=len(observation['screening']['core']['findings']), combined_rule_hits=len(observation['screening']['combined']['findings']),
                                 core_overlap_references=len(observation['screening']['core']['overlap']), combined_overlap_references=len(observation['screening']['combined']['overlap']),
                                 detail_file=f'items/{item_id}.json', review_conclusion=''))
                if number % 25 == 0:
                    print(json.dumps({'preview_rows_read': number, 'evidence_records': len(rows)}), flush=True)
            except Exception as exc:
                errors.append(dict(preview_row=number, error_type=type(exc).__name__))
    if rows:
        with (args.output / 'observations.csv').open('w', encoding='utf-8', newline='') as stream:
            writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)
    summary = dict(scope='evidence_only_no_review_decisions', expected_records=args.expected_records,
                   preview_rows=number if 'number' in locals() else 0, unique_preview_ids=len(seen), evidence_records=len(rows),
                   matches_expected_coverage=len(rows) == args.expected_records and not errors,
                   raw_files_found=sum(r['raw_exists'] for r in rows), clean_raw_matches=sum(r['clean_raw_equals_final'] is True for r in rows),
                   stored_final_matches=sum(r['stored_final_equals_preview'] is True for r in rows),
                   current_text_path_source='read-only item_id/text_location TSV, no fallback to old work/text',
                   unchanged_after_normalization=sum(r['normalized_raw_equals_final'] is True for r in rows),
                   changed_records=sum(r['changed_hunks'] > 0 for r in rows), changed_final_lines=sum(r['changed_final_lines'] or 0 for r in rows),
                   changed_notice_block_records=sum(r['changes_in_notice_blocks'] > 0 for r in rows),
                   changed_code_or_unclassified_records=sum(r['changes_in_code_or_unclassified'] > 0 for r in rows),
                   changed_string_records=sum(r['changes_in_strings'] > 0 for r in rows),
                   changed_comment_records=sum(r['changes_in_comments'] > 0 for r in rows),
                   existing_independent_origin_exact_records=sum(r['origin_exact_bytes_equal'] is True for r in rows),
                   prior_logic_evidence_records=sum(r['prior_logic_record_present'] for r in rows),
                   privacy_candidate_records=sum(r['privacy_candidate_occurrences'] > 0 for r in rows),
                   language_counts=dict(Counter(r['language'] for r in rows)),
                   definition_analysis_errors=sum(r['logic_analysis_error'] is not None for r in rows),
                   errors=errors, elapsed_s=time.perf_counter() - started, network_requests=0, database_connections=0,
                   originals_executed=False, review_decisions_generated=False, net_retention_rate=None,
                   limitations=['Evidence counts/line matches do not establish source rights, code depth, privacy compliance or acceptance',
                                'Masked non-Python signatures/calls are static reading candidates; macros/complex/anonymous forms can be missed',
                                'Privacy candidate counts include examples, code constants and organization account references',
                                'License family matches can be quotations or third-party notices; independent per-ID review is required'])
    (args.output / 'summary.json').write_text(json.dumps(summary, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    (args.output / 'README.md').write_text('# 逐件只读复核证据\n\nobservations.csv 为索引，items/N.json 为全文核对、变化上下文、残留线索、许可/归属位置、静态函数调用与分支及已有筛查引用。\n\n不附原文或个人信息；代码符号仅供按行阅读。所有输入只读，不联网、不连接DB、不执行原件，不输出通过/拒绝或净留存率。summary.json 核对覆盖与不确定性。\n\n复跑：.venv/bin/python scripts/review_evidence.py\n', encoding='utf-8')
    print(json.dumps(summary, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
