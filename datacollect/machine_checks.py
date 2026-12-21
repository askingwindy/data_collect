"""Read-only, per-source quality evidence for native code. No release or customer sign-off."""
from collections import Counter
from hashlib import sha256
import json
from pathlib import PurePosixPath
import re

from .git_material import patch_ancestors
from .selection import checked_boundary
from .source_filter import DOCUMENTS, Mentions, clean_prose, language_for, normalize, path_reason
from .pipeline import screen
from .screening import Candidate, inspect_quality
from .text import context_scan, find_pii_candidates, length_status


def _scope(row, rights, data, paths, retained, proof):
    witness = proof['license_path']
    if (row['expected_bytes'] <= 0 or proof.get('received_bytes') != row['expected_bytes']
            or not re.fullmatch(r'(?:licen[cs]es?|copying)(?:[._-][^/]*)?', witness, re.I)
            or not re.fullmatch('[0-9a-f]{40}', proof['sha'])):
        return None
    notices = {f['path']: f.get('text') for f in data.get('licenses', [])}
    checks = []
    for path in proof.get('license_paths', [witness]):
        if path == witness:
            continue
        folder = str(PurePosixPath(path).parent)
        if folder != '.' and not any(p.startswith(folder + '/') for p in paths):
            # Without an inventory binding we cannot verify even an apparent scope mismatch.
            if path not in notices:
                return 'multiple'
            continue
        checks.append((path, notices.get(path)))
    if data.get('patch_licenses'):
        ancestors = patch_ancestors(data['commits'], retained)
        for entry in data['patch_licenses']:
            folder = str(PurePosixPath(entry['path']).parent)
            if any(folder in ancestors.get(sha, ()) for sha in entry['revisions']):
                checks.append((entry['path'], entry.get('text')))
    root = rights.decode('utf-8-sig').strip()
    family = _family(rights)
    for path, body in checks:
        if body and body.strip() == root:
            continue
        if family == 'Apache-2.0' and body and _apache_template(body) == _apache_template(root):
            continue
        if (body and re.match(r'(?i)^notice(?:[-._]|$)', PurePosixPath(path).name)
                and family and not _conflicting_terms(body, family, prose=True)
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
    '40cd9e1cc6e0b36048b8e1ecd816aec250f0e86350edc8954333e85de55f55c8': 'BSD-3-Clause',
    '948703bcf1cb4a2dafd21676dd01e40a58fe21bd9b425c000b9070eccb441092': 'Apache-2.0',
    '00ba6706c5869521a92da29aadc5e24300fd19b07c3151c433314059a2003aa1': 'Apache-2.0',
}
_RESTRICTION = re.compile(
    r'\b(?:proprietary|confidential|non[- ]?commercial|non[- ]?free|no redistribution|'
    r'not for (?:commercial use|redistribution|sale)|(?:internal|academic|research) use only|'
    r'do not (?:distribute|redistribute)|(?:re)?distribution (?:is )?(?:strictly )?prohibited)\b', re.I)


def _apache_template(body):
    # Only the two illustrative bracket pairs in the Apache appendix vary.
    return (' '.join(body.lower().split()).replace('brackets "{}"', 'brackets "[]"')
            .replace('copyright {yyyy} {name of copyright owner}', 'copyright [yyyy] [name of copyright owner]'))


def _copyright(line):
    # Do not discard a free-form sentence as part of the holder's name.
    line = re.sub(r' \(https?://[\w.-]+/[\w./-]+\)', '', line)
    if re.search(r'\.\s|\b(?:except|unless|only|under|for|licen[cs]\w*|terms?|conditions?|must|shall|'
                 r'may|not|no|use[sd]?|restrict\w*|grant\w*|permission\w*|(?:re)?distribut\w*|commercial|'
                 r'sale|prohibit\w*|forbid\w*|requir\w*|fees?|payments?|[al]?gpl\w*|bsd|apache|mit)\b', line):
        return False
    return re.fullmatch(r'copyright\s+(?:(?:\(c\)|©)\s*)?(?:\d{4}(?:[-–](?:\d{4}|present))?[, ]+)?'
                        r"[a-z][\w'./-]*(?:,? [\w'./-]+)*", line) is not None


def _family(rights):
    try:
        declaration = rights.decode('utf-8-sig').strip().lower()
    except UnicodeDecodeError:
        return None
    start = re.search(r'(?m)^[ \t]*(?:permission is hereby granted|redistribution and use in source)', declaration)
    if start:
        prefix = declaration[:start.start()].strip()
        lines = [line.strip() for line in prefix.splitlines() if line.strip()]
        expected = 'MIT' if start[0].strip().startswith('permission') else 'BSD-3-Clause'
        title = r'(?:the )?mit license(?: \(mit\))?' if expected == 'MIT' else r'(?:the )?bsd 3-clause license'
        if lines and re.fullmatch(title, lines[0]):
            lines.pop(0)
        elif lines and re.fullmatch(title, lines[-1]):
            lines.pop()
        if lines and re.fullmatch(r'all rights reserved\.?', lines[-1]):
            lines.pop()
        if _RESTRICTION.search(prefix) or not lines or not all(map(_copyright, lines)):
            return None
        declaration = declaration[start.start():]
    normalized = _apache_template(declaration)
    family = _TERMS.get(sha256(normalized.encode()).hexdigest())
    if not family and normalized.startswith('redistribution and use in source'):
        # BSD clause 3 names a project. Parameterize just that one name, then match the entire grant.
        standard = re.sub(r'3\. neither the name of [a-z][a-z0-9_-]* nor the names of its contributors',
                          '3. neither the name of <name> nor the names of its contributors', normalized)
        family = _TERMS.get(sha256(standard.encode()).hexdigest())
    return family


def _conflicting_terms(text, family, *, prose=False, root_license=None):
    # Include embedded notices beyond the file header, e.g. a second component's grant.
    lines = [line.strip().lstrip('#/*- ').rstrip(' */') for line in text.splitlines()]
    for line in lines:
        if family == 'Apache-2.0' and line in (
                'Licensed under the Apache License, Version 2.0 (the "License");',
                'distributed under the License is distributed on an "AS IS" BASIS,'):
            continue
        declaration = re.match(r'(?i)^(?:released|distributed|licensed) under\s+(?:the\s+)?(.*)', line)
        if declaration:
            allowed = {'MIT': r'MIT(?: licen[cs]e)?', 'BSD-3-Clause': r'BSD[- ]3-clause(?: licen[cs]e)?',
                       'Apache-2.0': r'Apache(?:[- ]2\.0| licen[cs]e,? version 2\.0)'}
            label = declaration[1].rstrip('.')
            link = re.fullmatch(r'\[([^\[\]]+)\]\((?:\./)?([^()/\s]+)\)', label)
            if link and link[2] == root_license:
                label = link[1]
            if not family or not re.fullmatch(allowed[family], label, re.I):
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
_ORIGIN = re.compile(
    r'(?i)\bported\s+from\b|'
    r'\b(?:copied|adapted|derived|taken|borrowed)\s+from\b[^\n]{0,140}'
    r'(?:https?://|[\w.-]+/[\w.-]+|\bsource:|\b(?:library|repository|package|project|stdlib)\b)|'
    r'\b(?:code|implementation|function|methods?)\s+(?:was |is )?(?:copied|adapted|taken) from\b')
_KEY_MARKER = re.compile(r'-----(BEGIN|END) ((?:[A-Z0-9]+ )*PRIVATE KEY)-----')
_PROFILE = re.compile(r'https?://(?:www\.)?github\.com/[a-z0-9-]+/?(?=[\s)>\]#?,，。]|\.(?:\s|$)|$)', re.I)
_CREDIT = re.compile(r'(?i)\b(?:authors?|maintainers?|contributors?|written by|created by|authored by|'
                     r'thanks|credits?|acknowledg(?:e)?ments?|copyright)\b|版权|作者|贡献|致谢|感谢|最初由|编写')
_PROHIBITED = re.compile(
    r'(?i)\b(?:credential stealer|ransomware payload|steal passwords|keylogger|cryptojack(?:er|ing)|'
    r'reverse shell|pornography|online casino|hate speech|fuck(?:ing|er)?|bullshit)\b|'
    r'挖矿木马|窃取密码|非法入侵|勒索软件|淫秽色情|网络赌博|恐怖主义|贩毒|内部涉密|内部机密')
_CONTACT = re.compile(
    r'(?i)\b[\w.+-]+[ \t]+(?:\[at\]|\(at\)|at)[ \t]+[\w.-]+(?:[ \t]+dot[ \t]+|\.)'
    r'(?:com|org|net|edu|io|cn)\b|https?://(?:www\.)?(?:twitter\.com|x\.com|t\.me)/[\w-]+')
_ATTRIBUTED = re.compile(r'(?i)\b(?:author|contact|thanks|credit|maintainer|written by|copyright)\b'
                         r'[^\n]{0,100}(?<!\w)@(?!ANON_USER_[1-9]\d*\b)[\w-]+')
_HANDLE = re.compile(r'(?i)(?<![\w\x60])@(?!param\b|returns?\b|throws?\b|todo\b|type\b|see\b|'
                     r'link\b|flow\b|license\b|author\b|example\b|deprecated\b|override\b)[a-z][\w-]+')
_FLOW = re.compile(r'\b(?:if|for|while|switch|match|catch|except|try)\b')
_CALL = re.compile(r'\b([a-zA-Z_]\w*)\s*\(')


def _private_key_block(text):
    labels = set()
    for marker in _KEY_MARKER.finditer(text):
        if marker[1] == 'BEGIN':
            labels.add(marker[2])
        elif marker[2] in labels:
            return True
    return False


def _credited_profile(body):
    if not _PROFILE.search(body):
        return False
    credits = False
    for line in body.splitlines():
        if re.match(r'^#{1,6}\s', line):
            credits = bool(_CREDIT.search(line))
        if (credits or _CREDIT.search(line)) and _PROFILE.search(line):
            return True
    return False


def _external_comment(path, body):
    language = language_for(path)
    if not language or language in DOCUMENTS or not _ORIGIN.search(body):
        return False
    # A string literal can quote these phrases without asserting the origin of this source.
    _, regions, _ = context_scan(body, language)
    return any(_ORIGIN.search(body, r['start_offset'], r['end_offset'])
               for r in regions if r['kind'] == 'comment')


def _depth(masked):
    # Raw thirds keep large static regions visible, even when strings/comments are masked.
    cuts = [len(masked) * i // 3 for i in range(4)]
    flow = [len(_FLOW.findall(masked[a:b])) for a, b in zip(cuts, cuts[1:])]
    calls = {name for name in _CALL.findall(masked) if not _FLOW.fullmatch(name)}
    lines = [re.sub(r'\d+', '0', line.strip()) for line in masked.splitlines() if re.search('[a-zA-Z_]', line)]
    return dict(flow_by_third=flow, call_names=len(calls), code_lines=len(lines), distinct_lines=len(set(lines)))


def _residual_mentions(text, note, project, documents):
    # Check the actual final prose, not the unredacted original or the surrounding code fence.
    spans = note.get('document_spans', [])
    if note.get('mention_review_required') or len(spans) != documents:
        return True
    mentions, cursor = Mentions(project), 0
    for begin, end in spans:
        if not cursor <= begin < end <= len(text) or _ATTRIBUTED.search(text, cursor, begin):
            return True
        body = text[begin:end]
        if _credited_profile(body) or mentions.document(body) != body or mentions.review_required:
            return True
        cursor = end
    return bool(_ATTRIBUTED.search(text, cursor))


def _patch_body(diff, *, context):
    """Include unchanged lines for rights checks only. File headers are never evidence."""
    prefixes = ('-', '+', ' ') if context else ('-', '+')
    lines, in_hunk = [], False
    for line in diff.splitlines():
        if line.startswith('@@'):
            in_hunk = True
        elif line.startswith(prefixes) and (in_hunk or not line.startswith(('--- ', '+++ '))):
            lines.append(line[1:])
    return '\n'.join(lines)


def _review_hunks(data, retained, included):
    """Mirror the inline review rendering rules, including ungrouped discussion."""
    if not data.get('review_comments'):
        return
    skipped = {f['path'] for f in data['files'] if f.get('status') != 'removed'} - included
    filtered = {(c['sha'], p['path']) for c in data['commits'] for p in c['patches']} - retained
    for comment in data['review_comments']:
        path, hunk = comment['path'], comment.get('diff_hunk')
        sha = (comment.get('originalCommit') or {}).get('oid')
        if (not hunk or path in skipped or path_reason(path) or (sha, path) in filtered
                or not clean_prose(comment['body'], discussion=True).strip()):
            continue
        # A review can quote lines absent from the commit diff, including unchanged context.
        body = re.sub(r'(?m)^(?:@@ .*? @@ ?|[+ -])', '', normalize(hunk))
        yield sha, path, body


def assess(row, text, rights, note, raw):
    """Assess one cleaned original. The caller verifies body identity and global duplication."""
    reasons = []
    data = json.loads(raw)
    included = {part['path'] for part in note['assembly']['parts'] if part['role'] in ('file', 'post-file')}
    files = [f for f in data['files'] if f['path'] in included]
    rounds = {p['path']: p['n'] for p in note['assembly']['parts'] if p['role'] == 'patch'}
    retained = set(map(tuple, note.get('retained_patches', [])))
    deletes = {f['path'] for f in data['files'] if f.get('status') == 'removed'}
    # HEAD has no record of temporary or reverted paths. Context lines are delivered too.
    patches = [(p['path'], p['diff']) for c in data.get('commits', []) for p in c['patches']
               if (c['sha'], p['path']) in retained and p.get('diff')]
    if len(patches) != len(retained) or Counter(sha for sha, path in retained) != rounds:
        reasons.append('source_or_license_boundary')
    hunks = list(_review_hunks(data, retained, included))
    paths = included | {path for path, _ in patches} | {path for _, path, _ in hunks}
    # A roster can contain hundreds of personal names without any email or handle.
    # Retain attribution intact for review instead of editing or dropping the file.
    if any(re.fullmatch(r'(?:authors|contributors|maintainers|credits)(?:\.(?:md|rst|txt))?',
                        PurePosixPath(path).name, re.I) for path in paths):
        reasons.append('contributor_roster')
    try:
        proof = checked_boundary(row, rights)
        scope = _scope(row, rights, data, paths, retained, proof)
    except (TypeError, ValueError, KeyError, AttributeError):
        scope = None
    if scope == 'root' and any((sha, path) not in retained for sha, path, _ in hunks):
        # The root grant alone cannot establish the scope of an unbound revision or path.
        scope = None
    if not scope:
        reasons.append('source_or_license_boundary')
    if scope == 'multiple':
        reasons.append('additional_license_review')
    witness = proof['license_path'] if scope == 'root' else None
    family = _family(rights)
    payloads = [(f['path'], f['text']) for f in files]
    payloads.extend((path, _patch_body(diff, context=True)) for path, diff in patches)
    payloads.extend((path, body) for _, path, body in hunks)
    if _private_key_block(text):
        reasons.append('private_key_block')
    if any(_external_comment(path, body) for path, body in payloads):
        reasons.append('unconfirmed_origin_or_third_party')
    if not family:
        reasons.append('license_unconfirmed')
    elif any(_conflicting_terms(body, family, prose=language_for(path) in DOCUMENTS,
                                root_license=witness if '/' not in path and language_for(path) == 'Markdown' else None)
             for path, body in payloads if body.strip() != rights.decode('utf-8-sig').strip()):
        reasons.append('license_conflict')
    elif family == 'Apache-2.0':
        notices = [f['text'] for f in data.get('licenses', []) if f.get('text')
                   and re.match(r'(?i)^notice(?:[-._]|$)', PurePosixPath(f['path']).name)
                   and (str(PurePosixPath(f['path']).parent) == '.' or any(
                       path.startswith(str(PurePosixPath(f['path']).parent) + '/') for path in paths))]
        attribution = (r'(?im)^[ \t]*(?:[#/*-][ \t]*)*copyright[ \t]+'
                       r'(?![^\n]*[\[{](?:yyyy|name of copyright owner)[\]}])[^\n]*\w')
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
               or _credited_profile(rights.decode('utf-8-sig', errors='replace'))
               or _residual_mentions(text, note, row['project'], sum(language_for(p) in DOCUMENTS for p in included))
               or any(find_pii_candidates(row.get(k)) or _CONTACT.search(row.get(k) or '')
                      or _ATTRIBUTED.search(row.get(k) or '') for k in fields)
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
        evidence = [f['text'] for f in files if language_for(f['path']) in DOCUMENTS]
        evidence.extend(_patch_body(diff, context=False) for path, diff in patches
                        if language_for(path) in DOCUMENTS or path in deletes)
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
