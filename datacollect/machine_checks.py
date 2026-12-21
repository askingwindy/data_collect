"""Read-only, per-source quality evidence for native code. No release or customer sign-off."""
from hashlib import sha256
import json
from pathlib import PurePosixPath
import re

from .selection import checked_boundary
from .source_filter import DOCUMENTS, language_for, path_reason
from .pipeline import screen
from .screening import Candidate, inspect_quality
from .text import context_scan, find_pii_candidates, length_status


def _scope(row, rights, data, paths):
    proof = checked_boundary(row, rights)
    witness = proof['license_path']
    if (row['expected_bytes'] <= 0 or proof.get('received_bytes') != row['expected_bytes']
            or not re.fullmatch(r'(?:licen[cs]es?|copying)(?:[._-][^/]*)?', witness, re.I)
            or not re.fullmatch('[0-9a-f]{40}', proof['sha'])):
        return None
    notices = {f['path']: f.get('text') for f in data.get('licenses', [])}
    for path in proof.get('license_paths', [witness]):
        if path == witness:
            continue
        folder = str(PurePosixPath(path).parent)
        if folder != '.' and not any(p.startswith(folder + '/') for p in paths):
            # Without an inventory binding we cannot verify even an apparent scope mismatch.
            if path not in notices:
                return 'multiple'
            continue
        body = notices.get(path)
        if body and body.strip() == rights.decode('utf-8-sig').strip():
            continue
        if (body and re.match(r'(?i)^notice(?:[-._]|$)', PurePosixPath(path).name)
                and not _conflicting_terms(body, _family(rights), prose=True)
                and not _RESTRICTION.search(body)):
            continue
        return 'multiple'
    return 'root'


# Complete, whitespace-folded, lower-case grant texts. The MIT/BSD attribution preamble
# is checked separately. Unknown edits, exceptions and appended grants stay pending.
# MIT (standard / webpack punctuation), BSD-3 (SciPy / PHP), Apache (JAX / TiDB appendix).
_TERMS = {
    '56959050891f7b737ac4e803051170c7197f02df73d80bd9a78d968e305bf558': 'MIT',
    '5dea8f4a0be8c5c7e0394ee2e39f37bea931431924ee635bb50411c59045223c': 'MIT',
    '44aca940e68f81e4afc7821c4d6e720a3b81db685e24d72c63dbe2c78aafe2e3': 'BSD-3-Clause',
    'e67a28b98bc45809b4963df778c62512492386503bfb2d148039abcf2d3525a7': 'BSD-3-Clause',
    '948703bcf1cb4a2dafd21676dd01e40a58fe21bd9b425c000b9070eccb441092': 'Apache-2.0',
    '00ba6706c5869521a92da29aadc5e24300fd19b07c3151c433314059a2003aa1': 'Apache-2.0',
}
_RESTRICTION = re.compile(
    r'\b(?:proprietary|confidential|non[- ]?commercial|non[- ]?free|no redistribution|'
    r'not for (?:commercial use|redistribution|sale)|(?:internal|academic|research) use only|'
    r'do not (?:distribute|redistribute)|(?:re)?distribution (?:is )?(?:strictly )?prohibited)\b', re.I)


def _family(rights):
    try:
        declaration = rights.decode('utf-8-sig').strip().lower()
    except UnicodeDecodeError:
        return None
    start = re.search(r'(?m)^[ \t]*(?:permission is hereby granted|redistribution and use in source)', declaration)
    if start:
        prefix = declaration[:start.start()].strip()
        lines = [line.strip() for line in prefix.splitlines() if line.strip()]
        if lines and re.fullmatch(r'(?:the )?(?:mit|bsd 3-clause) license(?: \(mit\))?', lines[0]):
            lines.pop(0)
        if (_RESTRICTION.search(prefix) or not lines or not lines[0].startswith('copyright')
                or any(not re.fullmatch(r'copyright\s+(?:\(c\)|©)?[\s\d,–-]*[a-z.]{2,}.*|all rights reserved\.?',
                                        line) for line in lines)):
            return None
        declaration = declaration[start.start():]
    normalized = ' '.join(declaration.split())
    return _TERMS.get(sha256(normalized.encode()).hexdigest())


def _conflicting_terms(text, family, *, prose=False):
    # Include embedded notices beyond the file header, e.g. a second component's grant.
    lines = [line.strip().lstrip('#/*- ').rstrip(' */') for line in text.splitlines()]
    for line in lines:
        declaration = re.match(r'(?i)^(?:released|distributed|licensed) under\s+(?:the\s+)?(.*)', line)
        if declaration:
            allowed = {'MIT': r'MIT(?: licen[cs]e)?', 'BSD-3-Clause': r'BSD[- ]3-clause(?: licen[cs]e)?',
                       'Apache-2.0': r'Apache(?:[- ]2\.0| licen[cs]e,? version 2\.0)'}
            if not family or not re.fullmatch(allowed[family], declaration[1].rstrip('.'), re.I):
                return True
        if re.match(r'(?i)^(?:permission to use, copy|permission is hereby granted|'
                    r'redistribution and use in source|keep this notice in all copies|'
                    r'see licen[cs]es?/[^\s]+|gnu (?:lesser |affero )?general public license|'
                    r'mozilla public license)\b', line):
            return True
        if not prose and re.fullmatch(r'(?i)[al]?gpl(?:v?\d(?:\.\d)?)?', line):
            return True
    for expression in re.findall(r'(?im)SPDX-License-Identifier:[ \t]*([^\n]*)', text):
        if expression.rstrip(' \t*/').lower() != family.lower():
            return True
    patterns = {'MIT': r'mit licen[cs]e', 'BSD-3-Clause': r'bsd[- ](?:3-clause|style|licen[cs]e)',
                'Apache-2.0': r'apache(?: license|[- ]2\.0)(?:,? version 2\.0)?'}
    return any(name != family and any(re.fullmatch(pattern, line, re.I) for line in lines)
               for name, pattern in patterns.items())



_GENERATED = re.compile(
    r'(?im)^[\s/*#!-]*(?:@generated\b|(?:auto[- ]?)?generated (?:by|from|file)\b|do not edit\b|'
    r'a bison parser\b)|\b(?:webpackBootstrap|webpackUniversalModuleDefinition)\b')
_BUNDLED = re.compile(r'(^|/)(?:pcre2lib|3rdparty|third_party|speedscope-[^/]+|'
                      r'(?:lib|libs|libraries)/[\w.-]+-(?:\d+(?:\.\d+)+|[0-9a-f]{7,}))(/|$)')
_PROHIBITED = re.compile(
    r'(?i)\b(?:credential stealer|ransomware payload|steal passwords|keylogger|cryptojack(?:er|ing)|'
    r'reverse shell|pornography|online casino|hate speech|fuck(?:ing|er)?|bullshit)\b|'
    r'挖矿木马|窃取密码|非法入侵|勒索软件|淫秽色情|网络赌博|恐怖主义|贩毒|内部涉密|内部机密')
_CONTACT = re.compile(
    r'(?i)\b(?:author|contact|thanks|credit|maintainer|written by|copyright)\b[^\n]{0,100}(?<!\w)@[\w-]+|'
    r'\b[\w.+-]+[ \t]+(?:\[at\]|\(at\)|at)[ \t]+[\w.-]+(?:[ \t]+dot[ \t]+|\.)'
    r'(?:com|org|net|edu|io|cn)\b|https?://(?:www\.)?(?:twitter\.com|x\.com|t\.me)/[\w-]+')
_HANDLE = re.compile(r'(?i)(?<![\w\x60])@(?!param\b|returns?\b|throws?\b|todo\b|type\b|see\b|'
                     r'link\b|flow\b|license\b|author\b|example\b|deprecated\b|override\b)[a-z][\w-]+')
_FLOW = re.compile(r'\b(?:if|for|while|switch|match|catch|except|try)\b')
_CALL = re.compile(r'\b([a-zA-Z_]\w*)\s*\(')


def _depth(masked):
    # Raw thirds keep large static regions visible, even when strings/comments are masked.
    cuts = [len(masked) * i // 3 for i in range(4)]
    flow = [len(_FLOW.findall(masked[a:b])) for a, b in zip(cuts, cuts[1:])]
    calls = {name for name in _CALL.findall(masked) if not _FLOW.fullmatch(name)}
    lines = [re.sub(r'\d+', '0', line.strip()) for line in masked.splitlines() if re.search('[a-zA-Z_]', line)]
    return dict(flow_by_third=flow, call_names=len(calls), code_lines=len(lines), distinct_lines=len(set(lines)))


def assess(row, text, rights, note, raw):
    """Assess one cleaned original. The caller verifies body identity and global duplication."""
    reasons = []
    data = json.loads(raw)
    included = {part['path'] for part in note['assembly']['parts'] if part['role'] in ('file', 'post-file')}
    files = [f for f in data['files'] if f['path'] in included]
    patch_rounds = {part['path'] for part in note['assembly']['parts'] if part['role'] == 'patch'}
    omitted = {(part.get('role'), part.get('path')) for part in note['assembly'].get('omitted_parts', [])
               if isinstance(part, dict)}
    deletes = {f['path'] for f in data['files'] if f.get('status') == 'removed'}
    patches = [(p['path'], '\n'.join(line[1:] for line in p['diff'].splitlines()
                if line.startswith(('-', '+')) and not line.startswith(('--- ', '+++ '))))
               for c in data.get('commits', []) if c['sha'] in patch_rounds
               for p in c['patches'] if p['path'] in included | deletes and p.get('diff')
               and ('patch', p['path']) not in omitted]
    paths = included | {path for path, _ in patches}
    try:
        scope = _scope(row, rights, data, paths)
    except (TypeError, ValueError, KeyError, AttributeError):
        scope = None
    if not scope:
        reasons.append('source_or_license_boundary')
    if scope == 'multiple':
        reasons.append('additional_license_review')
    family = _family(rights)
    payloads = [(f['path'], f['text']) for f in files] + patches
    if not family:
        reasons.append('license_unconfirmed')
    elif any(_conflicting_terms(body, family, prose=language_for(path) in DOCUMENTS)
             for path, body in payloads if body.strip() != rights.decode('utf-8-sig').strip()):
        reasons.append('license_conflict')
    elif family == 'Apache-2.0':
        notices = [f['text'] for f in data.get('licenses', []) if f.get('text')
                   and re.match(r'(?i)^notice(?:[-._]|$)', PurePosixPath(f['path']).name)
                   and (str(PurePosixPath(f['path']).parent) == '.' or any(
                       path.startswith(str(PurePosixPath(f['path']).parent) + '/') for path in paths))]
        attribution = (r'(?im)^[ \t]*(?:[#/*-][ \t]*)*copyright[ \t]+'
                       r'(?![^\n]*\[(?:yyyy|name of copyright owner)\])[^\n]*\w')
        root_grant = rights.decode('utf-8-sig').strip()
        if not any(body.strip() != root_grant and re.search(attribution, body)
                   for body in notices + [body for _, body in payloads]):
            reasons.append('attribution_missing')
    if (_RESTRICTION.search(text) or _PROHIBITED.search(text)
            or screen(row, text, rights, check_generated=False)):
        reasons.append('restricted_or_prohibited')
    if (note.get('semantic_change_review_required') is not False
            or any(e.get('context') not in {'comment', 'prose'} for e in note['anonymization_events'])):
        reasons.append('anonymization_review')
    fields = ('project', 'channel', 'native_key', 'url', 'domain', 'type', 'primary_language', 'author')
    privacy = (find_pii_candidates(text) or _CONTACT.search(text)
               or any(find_pii_candidates(row.get(k)) or _CONTACT.search(row.get(k) or '') for k in fields)
               or (row.get('author') or '').startswith('@'))
    # Run lexical checks only on retained source files, never on Markdown wrappers or patch syntax.
    code = []
    for file in files:
        path, content = file['path'], file['text']
        language = language_for(path)
        if _BUNDLED.search(path.lower()) or path_reason(path) == 'dependency':
            reasons.append('unconfirmed_origin_or_third_party')
        if path_reason(path) or _GENERATED.search(content[:8192]):
            reasons.append('generated_or_bundled')
        if not language or language in DOCUMENTS:
            continue
        masked, regions, error = context_scan(content, language)
        if any(_HANDLE.search(content, r['start_offset'], r['end_offset'])
               for r in regions if r['kind'] == 'comment'):
            privacy = True
        if error or any(masked.count(a) != masked.count(b) for a, b in ('()', '[]', '{}')):
            reasons.append('uncertain_code_structure')
        code.append(masked)
    if privacy:
        reasons.append('privacy_signal')
    if length_status(row['token_count'] or 0) != 'pending_review':
        reasons.append('below_token_floor')
    quality = inspect_quality(Candidate(str(row['item_id']), text))
    reasons.extend(finding['rule'] for finding in quality['findings'])
    metrics = _depth('\n'.join(code))
    metrics['retained_files'] = len(files)
    metrics['code_files'] = len(code)
    if code:
        enough = (min(metrics['flow_by_third']) and metrics['call_names'] >= 4 and metrics['distinct_lines'] >= 20
                  and metrics['distinct_lines'] * 10 >= metrics['code_lines'])
    else:
        # Document-only records and deleted files carry prose/change evidence, not runnable post-file code.
        evidence = [body for path, body in payloads if language_for(path) in DOCUMENTS or path in deletes]
        units = [' '.join(u.split()) for body in evidence
                 for u in re.split(r'\n|(?<=[。！？.!?])\s+', body)
                 if len(re.findall(r'[^\W\d_]', u)) >= 8]
        metrics['evidence_units'] = len(units)
        metrics['distinct_evidence_units'] = len(set(units))
        enough = len(set(units)) >= 3 and 10 * len(set(units)) >= len(units)
    if not enough:
        reasons.append('insufficient_logic_or_repetition')
    return dict(passed=not reasons, reasons=list(dict.fromkeys(reasons)), license_family=family,
                license_scope=scope, metrics=metrics)
