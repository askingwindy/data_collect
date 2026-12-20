"""Read-only, per-source quality evidence for native code. No release or customer sign-off."""
from hashlib import sha256
from pathlib import PurePosixPath
import re
from urllib.parse import unquote, urlsplit

from .discovery import HINTS, LANGUAGES, LICENSE
from .generated import generated_header
from .license_evidence import member_scope
from .origins import archive_source, reused_boundary
from .pair_triage import source_context
from .pipeline import screen, validate_origin
from .screening import Candidate, inspect_quality
from .text import context_scan, find_pii_candidates, length_status


def _scope(row, rights):
    """Bind the saved witness to this file and commit, including both effective URLs."""
    origin = validate_origin(row)
    proof = reused_boundary(row, origin)
    if (row['expected_bytes'] <= 0 or proof.get('received_bytes') != row['expected_bytes']
            or proof.get('rights_url') != row['rights_url'] or proof.get('rights_bytes') != len(rights)
            or not row['rights_location'] or proof.get('rights_location') != row['rights_location']):
        return None
    if origin == 'archive':
        url, key, witness = archive_source(row)
        if proof.get('final_url') != url or proof.get('rights_member') != witness:
            return None
    elif origin == 'github_raw':
        key = row['native_key']
        base = '/' + row['project'] + '/'
        path = unquote(urlsplit(row['url']).path)
        commit = path[len(base):].partition('/')[0]
        source = urlsplit(row['rights_url'])
        prefix = base + 'blob/' + commit + '/'
        material = unquote(source.path)
        if (not re.fullmatch('[0-9a-f]{40}', commit) or path != base + commit + '/' + key
                or not material.startswith(prefix) or source.query or source.fragment
                or proof.get('final_url') != row['url'] or proof.get('rights_reference_url') != row['rights_url']
                or proof.get('rights_final_url') != row['rights_url'].replace(
                    'https://github.com/', 'https://raw.githubusercontent.com/', 1).replace('/blob/', '/', 1)):
            return None
        witness = material[len(prefix):]
    else:
        return None
    if key == witness or not LICENSE.fullmatch(PurePosixPath(witness).name):
        return None
    return member_scope(key, witness)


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


def _conflicting_terms(text, family):
    # Include embedded notices beyond the file header, e.g. a second component's grant.
    if re.search(r'(?i)\b(?:[al]?gpl(?:v?\d(?:\.\d)?)?|gnu (?:lesser |affero )?general public license|'
                 r'mozilla public license|permission to use, copy|permission is hereby granted|'
                 r'redistribution and use in source|(?<!/)licen[cs]es?/[\w-]+-licen[cs]e|'
                 r'keep this notice in all copies|licen[cs]e issues)\b', text):
        return True
    for expression in re.findall(r'(?im)SPDX-License-Identifier:[ \t]*([^\n]*)', text):
        if expression.rstrip(' \t*/').lower() != family.lower():
            return True
    patterns = {'MIT': r'\bmit licen[cs]e\b', 'BSD-3-Clause': r'\bbsd[- ](?:3-clause|style|licen[cs]e)\b',
                'Apache-2.0': r'\bapache(?: license|[- ]2\.0)\b'}
    return any(name != family and re.search(pattern, text, re.I) for name, pattern in patterns.items())


_GENERATED = re.compile(
    r'(?im)^[\s/*#!-]*(?:@generated\b|(?:auto[- ]?)?generated (?:by|from|file)\b|do not edit\b|'
    r'a bison parser\b)|\b(?:webpackBootstrap|webpackUniversalModuleDefinition)\b')
_EXTRA_TEST = re.compile(r'(^|/)(?:autotests?|unittests?|testserverclient|examples?|notebooks?)/')
_TEST_CODE = re.compile(r'(?m)^\s*(?:#\[(?:(?:\w+::)?test|cfg\(test\))\]|@Test\b|\[(?:Fact|Theory)\]|'
                        r'(?:async )?def test_\w+\s*\(|func Test[A-Z]\w*\s*\(|TEST(?:_F|_P)?\s*\()')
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


def assess(row, text, rights, note):
    """Assess one cleaned original. The caller verifies body identity and global duplication."""
    reasons = []
    try:
        scope = _scope(row, rights)
    except (TypeError, ValueError, KeyError, AttributeError):
        scope = None
    if not scope:
        reasons.append('source_or_license_boundary')
    family = _family(rights)
    if not family:
        reasons.append('license_unconfirmed')
    elif _conflicting_terms(text, family):
        reasons.append('license_conflict')
    elif family == 'Apache-2.0' and not re.search(r'(?i)\bcopyright\b.+\w', text[:4096]):
        reasons.append('attribution_missing')
    if (_RESTRICTION.search(text[:4096]) or _PROHIBITED.search(text)
            or screen(row, text, rights, check_generated=False)):
        reasons.append('restricted_or_prohibited')
    if (note.get('semantic_change_review_required') is not False
            or any(e['line'] <= 30 or e['context'] != 'comment' for e in note['anonymization_events'])):
        reasons.append('anonymization_review')
    fields = ('project', 'channel', 'native_key', 'url', 'domain', 'type', 'primary_language', 'author')
    language = row['primary_language']
    masked, regions, error = context_scan(text, language)
    if (find_pii_candidates(text) or _CONTACT.search(text)
            or any(_HANDLE.search(text, r['start_offset'], r['end_offset'])
                   for r in regions if r['kind'] == 'comment')
            or any(find_pii_candidates(row.get(k)) or _CONTACT.search(row.get(k) or '') for k in fields)
            or (row.get('author') or '').startswith('@')):
        reasons.append('privacy_signal')
    path = row['native_key'].lower()
    if not source_context([row])['trusted'] or _BUNDLED.search(path):
        reasons.append('unconfirmed_origin_or_third_party')
    if (HINTS['generated'].search(path) or HINTS['static_asset'].search(path)
            or _GENERATED.search(text[:8192]) or generated_header(path, text)):
        reasons.append('generated_or_bundled')
    if LANGUAGES.get(PurePosixPath(row['native_key']).suffix) != language or HINTS['header'].search(path):
        reasons.append('language_or_header_review')
    if length_status(row['token_count'] or 0) != 'pending_review':
        reasons.append('below_token_floor')
    quality = inspect_quality(Candidate(str(row['item_id']), text))
    reasons.extend(finding['rule'] for finding in quality['findings'])
    if error or any(masked.count(a) != masked.count(b) for a, b in ('()', '[]', '{}')):
        reasons.append('uncertain_code_structure')
    if (HINTS['test'].search(path) or _EXTRA_TEST.search(path) or re.search(r'Tests?/', row['native_key'])
            or _TEST_CODE.search(masked)):
        reasons.append('test_or_example')
    metrics = _depth(masked)
    if (not min(metrics['flow_by_third']) or metrics['call_names'] < 4 or metrics['distinct_lines'] < 20
            or metrics['distinct_lines'] * 10 < metrics['code_lines']):
        reasons.append('insufficient_logic_or_repetition')
    return dict(passed=not reasons, reasons=reasons, license_family=family, license_scope=scope, metrics=metrics)
