"""Read-only, per-source quality evidence for native code. No release or customer sign-off."""
from collections import Counter
from hashlib import sha1, sha256
import json
from pathlib import PurePosixPath
import re
import tomllib

from .git_material import LICENSE
from .repository_licenses import GRANTS
from .selection import checked_boundary
from .source_filter import DOCUMENTS, Mentions, clean_prose, language_for, normalize, path_reason
from .pipeline import screen
from .text import context_scan, find_pii_candidates, length_status, unexplained_replacement


def _blob(body):
    return sha1(f'blob {len(body)}\0'.encode() + body).hexdigest()


def _scope(row, rights, data, paths, proof, grant, approved):
    witness = proof['license_path']
    if (row['expected_bytes'] <= 0 or proof.get('received_bytes') != row['expected_bytes']
            or not re.fullmatch(r'(?:licen[cs]es?|copying)(?:[._-][^/]*)?', witness, re.I)
            or not re.fullmatch('[0-9a-f]{40}', proof['sha']) or data['sha'] != proof['sha']
            or data['project'].lower() != row['project'].lower()):
        return None
    entries = data.get('licenses', [])
    inventory = {f['path']: f.get('text') for f in entries}
    if len(inventory) != len(entries) or list(inventory) != proof.get('license_paths', []):
        return 'multiple'
    if (entries or grant) and (not inventory.get(witness) or inventory[witness].encode() != rights):
        return None
    # Even filtered and deleted patches remain evidence of a change to the terms.
    for commit in data.get('commits', []):
        for patch in commit['patches']:
            path = patch['path']
            if LICENSE.fullmatch(PurePosixPath(path).name):
                expected = grant and grant.blobs.get(path)
                if (not expected or patch.get('after') != expected or patch.get('before') != expected):
                    return 'multiple'
    folders = {str(parent) for path in paths for parent in PurePosixPath(path).parents}
    if grant:
        if witness != grant.root:
            return 'multiple'
        for path, oid in grant.blobs.items():
            if path in inventory or str(PurePosixPath(path).parent) in folders:
                body = inventory.get(path)
                if not body or _blob(body.encode()) != oid:
                    return 'multiple'
                approved[path] = body
    root = rights.decode('utf-8-sig').strip()
    dual = (not grant and witness in ('LICENSE-MIT', 'LICENSE-APACHE') and _dual_license(data, inventory))
    if dual:
        approved.update({p: body for p, body in inventory.items() if p in ('LICENSE-MIT', 'LICENSE-APACHE')})
    for path, body in inventory.items():
        if path in approved or path == witness or str(PurePosixPath(path).parent) not in folders:
            continue
        if not body:
            return 'multiple'
        if body.strip() == root or _apache_template(body) == _apache_template(root):
            continue
        if (not grant and re.fullmatch(r'(?i)notice(?:[-._].*)?', PurePosixPath(path).name)
                and _copyright(body.strip().lower()) and not _RESTRICTION.search(body)):
            continue
        return 'multiple'
    return 'root'


# Fallback for new repositories only. Complete, whitespace-folded, lower-case grant texts.
# The MIT/BSD attribution preamble is checked separately. Unknown edits stay pending.
# MIT (standard / webpack punctuation), BSD-3 (SciPy / PHP), Apache (JAX / TiDB appendix).
_TERMS = {
    # SPDX complete grant texts: https://spdx.org/licenses/BSD-2-Clause and /ISC
    'a63ef1112ebbd402f4b08567180951af8e947e407c24ee835882c6ffa65195d0': 'BSD-2-Clause',
    'a2a686418bbdbf37f28aaf01ff3aef45cfe077a641470465923c8c23fcbe08f9': 'ISC',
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
    line = re.sub(r' \(https?://[\w.-]+/[\w./-]+\)', '', line).rstrip('.')
    if re.search(r'\.\s|\b(?:except|unless|only|under|for|licen[cs]\w*|terms?|conditions?|must|shall|'
                 r'may|not|no|use[sd]?|restrict\w*|grant\w*|permission\w*|(?:re)?distribut\w*|commercial|'
                 r'sale|prohibit\w*|forbid\w*|requir\w*|fees?|payments?|[al]?gpl\w*|bsd|apache|mit)\b', line):
        return False
    return re.fullmatch(r'copyright\s+(?:(?:\(c\)|©)\s*)?(?:\d{4}(?:[-–](?:\d{4}|present))?[, ]+)?'
                        r"[a-z][\w'./-]*(?:,? [\w'./-]+)*", line) is not None


def _family(rights):
    declared = None
    try:
        original = rights.decode('utf-8-sig').strip()
    except UnicodeDecodeError:
        return None
    declaration = original.lower()
    start = re.search(r'(?m)^[ \t]*(?:permission is hereby granted|permission to use, copy|redistribution and use in source)', declaration)
    if start:
        prefix = declaration[:start.start()].strip()
        lines = [line.strip() for line in prefix.splitlines() if line.strip()]
        title = (r'(?:the )?mit license(?: \(mit\))?|isc license|'
                 r'(?:the )?bsd [23]-clause (?:"simplified" |"new" or "revised" )?license')
        if lines and re.fullmatch(title, lines[0]):
            declared = lines.pop(0)
        elif lines and re.fullmatch(title, lines[-1]):
            declared = lines.pop()
        if lines and re.fullmatch(r'all rights reserved\.?', lines[-1]):
            lines.pop()
        # A corporate attribution can use "YEAR to present" and end in
        # "Inc. and individual contributors." Only normalize the whole form
        # for classification. Do not remove arbitrary sentences after a period.
        lines = [re.sub(r'^(copyright (?:\(c\) )?\d{4}) to (present (?:[a-z][\w-]* )+inc)\.'
                        r'( and individual contributors\.)$', r'\1-\2\3', line) for line in lines]
        if _RESTRICTION.search(prefix) or not lines or not all(map(_copyright, lines)):
            return None
        declaration = declaration[start.start():]
    normalized = _apache_template(declaration)
    family = _TERMS.get(sha256(normalized.encode()).hexdigest())
    if not family and not start and 'APPENDIX: How to apply the Apache License to your work.' in original:
        # A filled example is not independent attribution. Keep actual holders distinct
        # in _scope, and check the complete grant after restoring just the example.
        holder = re.search(r'(?m)^[ \t]*(Copyright (?:19|20)[0-9]{2} [A-Z][a-z]+ [A-Z][a-z]+)[ \t]*\r?$',
                           original)
        if holder and _copyright(holder[1].lower()) and not _RESTRICTION.search(holder[1]):
            template = (original[:holder.start(1)] + 'Copyright [yyyy] [name of copyright owner]'
                        + original[holder.end(1):])
            if _TERMS.get(sha256(_apache_template(template).encode()).hexdigest()) == 'Apache-2.0':
                family = 'Apache-2.0'
    if not family and normalized.startswith('redistribution and use in source'):
        # BSD clause 3 names a project. Parameterize just that one name, then match the entire grant.
        standard = re.sub(r'3\. neither the name of [a-z][a-z0-9_-]* nor the names of its contributors',
                          '3. neither the name of <name> nor the names of its contributors', normalized)
        # The serial comma in the first two clauses is the only difference
        # in this form. The entire remaining grant must still match.
        standard = standard.replace('the above copyright notice, this list of conditions, and the following disclaimer',
                                    'the above copyright notice, this list of conditions and the following disclaimer')
        family = _TERMS.get(sha256(standard.encode()).hexdigest())
    if family and declared:
        named = ('MIT' if 'mit' in declared else 'ISC' if 'isc' in declared else
                 'BSD-2-Clause' if '2-clause' in declared else 'BSD-3-Clause')
        if named != family:
            return None
    return family


def _dual_license(data, inventory):
    """Two complete grants plus an explicit root package OR declaration."""
    if (_family((inventory.get('LICENSE-MIT') or '').encode()) != 'MIT'
            or _family((inventory.get('LICENSE-APACHE') or '').encode()) != 'Apache-2.0'):
        return False
    manifest = next((f.get('text') for f in data['files'] if f['path'] == 'Cargo.toml'), None)
    try:
        expression = tomllib.loads(manifest or '').get('package', {}).get('license', '')
    except tomllib.TOMLDecodeError:
        return False
    return expression in ('MIT OR Apache-2.0', 'Apache-2.0 OR MIT')


def _conflicting_terms(text, family, *, prose=False, root_license=None):
    families = family.split(' OR ') if family else []
    # Include embedded notices beyond the file header, e.g. a second component's grant.
    lines = [line.strip().lstrip('#/*- ').rstrip(' */') for line in text.splitlines()]
    for line in lines:
        if 'Apache-2.0' in families and line in (
                'Licensed under the Apache License, Version 2.0 (the "License");',
                'distributed under the License is distributed on an "AS IS" BASIS,'):
            continue
        declaration = re.match(r'(?i)^(?:released|distributed|licensed) under\s+(?:the\s+)?(.*)', line)
        if declaration:
            allowed = {'MIT': r'MIT(?: licen[cs]e)?', 'BSD-3-Clause': r'BSD[- ]3-clause(?: licen[cs]e)?',
                       'BSD-2-Clause': r'BSD[- ]2-clause(?: licen[cs]e)?', 'ISC': r'ISC(?: licen[cs]e)?',
                       'Apache-2.0': r'Apache(?:[- ]2\.0| licen[cs]e,? version 2\.0)'}
            label = declaration[1].rstrip('.')
            link = re.fullmatch(r'\[([^\[\]]+)\]\((?:\./)?([^()/\s]+)\)', label)
            if link and link[2] == root_license:
                label = link[1]
            if not families or not any(re.fullmatch(allowed[f], label, re.I) for f in families):
                return True
        if re.match(r'(?i)^(?:permission to use, copy|permission is hereby granted|'
                    r'redistribution and use in source|keep this notice in all copies|'
                    r'see licen[cs]es?/[^\s]+|gnu (?:lesser |affero )?general public license|'
                    r'mozilla public license)\b', line):
            return True
        if not prose and re.fullmatch(r'(?i)[al]?gpl(?:v?\d(?:\.\d)?)?', line):
            return True
    for expression in re.findall(r'(?im)SPDX-License-Identifier:[ \t]*([^\n]*)', text):
        choices = expression.rstrip(' \t*/').lower().split(' or ')
        if not choices or any(choice not in [f.lower() for f in families] for choice in choices):
            return True
    patterns = {'MIT': r'mit licen[cs]e', 'BSD-3-Clause': r'bsd[- ](?:3-clause|style|licen[cs]e)',
                'BSD-2-Clause': r'bsd[- ]2-clause(?: licen[cs]e)?', 'ISC': r'isc licen[cs]e',
                'Apache-2.0': r'apache(?: license|[- ]2\.0)(?:,? version 2\.0)?'}
    return any(name not in families and any(re.fullmatch(pattern, line, re.I) for line in lines)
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
_PROFILE = re.compile(r'https?://(?:www\.)?(?:github|gitlab)\.com/[\w-]+/?(?=[\s)>\]#?,，。]|\.(?:\s|$)|$)', re.I)
_CREDIT = re.compile(r'(?i)\b(?:authors?|maintainers?|contributors?|written by|created by|authored by|'
                     r'thanks|credits?|acknowledg(?:e)?ments?|copyright)\b|版权|作者|贡献|致谢|感谢|最初由|编写')
_PROHIBITED = re.compile(
    r'(?i)\b(?:credential stealer|ransomware payload|steal passwords|keylogger|cryptojack(?:er|ing)|'
    r'reverse shell|pornography|online casino|hate speech|fuck(?:ing|er)?|bullshit)\b|'
    r'挖矿木马|窃取密码|非法入侵|勒索软件|淫秽色情|网络赌博|恐怖主义|贩毒|内部涉密|内部机密')
_CONTACT = re.compile(
    r'(?i)\b[\w.+-]+[ \t]+(?:\[at\]|\(at\)|at)[ \t]+[\w.-]+(?:[ \t]+dot[ \t]+|\.)'
    r'(?:com|org|net|edu|io|cn)\b|https?://(?:www\.)?(?:twitter\.com|x\.com|t\.me|linkedin\.com/in)/[\w-]+|'
    r'(?:\b(?:contact|author|maintainer|written by|created by|authored by|personal website)\b|个人主页|联系方式|作者)'
    r'[^\n]{0,80}?https?://(?!(?:www\.)?(?:github|gitlab)\.com/[\w.-]+/[\w.-]+)[\w.-]+\.[a-z]{2,}')
_ATTRIBUTED = re.compile(r'(?i)\b(?:author|contact|thanks|credit|maintainer|written by|copyright)\b'
                         r'[^\n]{0,100}(?<!\w)@(?!ANON_USER_[1-9]\d*\b)[\w-]+')
_COMMENT_ACCOUNT = re.compile(r'(?m)^[+ -]?[ \t]*(?:#|//|/\*|\* |-- |<!--)[ \t]*@[\w-]+[^\n]*')
_DOC_REFERENCE = re.compile(
    r'(?m)(?:created by recording rules\]\(|author\. More info: )'
    r'(?P<url>https://(?P<site>[a-z0-9-]+)\.[a-z]{2,}/docs/[-a-z0-9_/]+#[-a-z0-9_]+)(?=\)\.?$|",?$)')
_PROJECT_SITE = re.compile(r'site at ((?:[a-z0-9-]+\.){2,}[a-z]{2,})(?= )')


def _text_contact(text, project):
    """Require supporting syntax in the final body. Metadata stays on the stricter check."""
    for hit in _CONTACT.finditer(text):
        start = hit.start()
        prefix = text[text.rfind('\n', 0, start) + 1:start]
        ref = _DOC_REFERENCE.match(text, start)
        if ref and ref['site'] in project.lower().split('/') and not _CONTACT.search(ref['url']):
            # The full Markdown link names the rules that produced a metric.
            if (ref[0].startswith('created by') and text[ref.end()] == ')' and '/rules/' in ref['url']
                    and re.fullmatch(r'\[[A-Za-z ]+metrics ', prefix)):
                continue
            # A generic role ends a sentence. The following field links to a shared docs anchor.
            if (ref[0].startswith('author.') and text[ref.end()] == '"' and '/docs/concepts/' in ref['url']
                    and re.search(r'\bby a [a-z]+ $', prefix) and text.count(ref['url']) > 1):
                continue
        # The literal hostname must also occur as a Markdown link to a section of this site.
        site = _PROJECT_SITE.match(text, start)
        if (site and re.fullmatch(r'The [A-Za-z0-9-]+ project ', prefix)
                and re.search(r'\]\(https://' + re.escape(site[1]) + r'/[a-z-]+/\)', text)):
            continue
        return True
    return False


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


def _padding(body):
    """Count exact repeated blocks or one repeated line even with a short title."""
    stripped = body.strip()
    if not stripped:
        return len(body)
    block = stripped + ('\n' if '\n' in stripped else '')
    if (block + block).find(block, 1) * 3 <= len(block):
        return len(body)
    lines = Counter(line.strip() for line in stripped.splitlines() if line.strip())
    return max((len(line) * (n - 1) for line, n in lines.items() if n >= 3), default=0)


def _residual_mentions(text, note, project, documents):
    # Check the actual final prose, not the unredacted original or the surrounding code fence.
    spans = note.get('document_spans', [])
    if note.get('mention_review_required') or len(spans) != len(documents):
        return True
    mentions, cursor = Mentions(project), 0
    for match in _COMMENT_ACCOUNT.finditer(text):
        if mentions.document(match[0]) != match[0] or mentions.review_required:
            return True
    for (begin, end), language in zip(spans, documents):
        if not cursor <= begin < end <= len(text) or _ATTRIBUTED.search(text, cursor, begin):
            return True
        body = text[begin:end]
        if _credited_profile(body) or mentions.document(body, language=language) != body or mentions.review_required:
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
    # HEAD has no record of temporary or reverted paths. Context lines are delivered too.
    patches = [(p['path'], p['diff']) for c in data.get('commits', []) for p in c['patches']
               if (c['sha'], p['path']) in retained and p.get('diff')]
    if len(patches) != len(retained) or Counter(sha for sha, path in retained) != rounds:
        reasons.append('source_or_license_boundary')
    hunks = list(_review_hunks(data, retained, included))
    paths = included | {path for path, _ in patches} | {path for _, path, _ in hunks}
    grant = GRANTS.get(row['project'].lower())
    approved = {}
    try:
        proof = checked_boundary(row, rights)
        scope = _scope(row, rights, data, paths, proof, grant, approved)
    except (TypeError, ValueError, KeyError, AttributeError):
        scope = None
    if not scope:
        reasons.append('source_or_license_boundary')
    if scope == 'multiple':
        reasons.append('additional_license_review')
    witness = proof['license_path'] if scope == 'root' else None
    family = (grant.family if scope == 'root' else None) if grant else _family(rights)
    if scope == 'root' and {'LICENSE-MIT', 'LICENSE-APACHE'} <= approved.keys():
        family = 'Apache-2.0 OR MIT'
    payloads = [(f['path'], f['text']) for f in files if approved.get(f['path']) != f['text']]
    payloads.extend((path, _patch_body(diff, context=True)) for path, diff in patches)
    payloads.extend((path, body) for _, path, body in hunks)
    if any(LICENSE.fullmatch(PurePosixPath(path).name) for _, path, _ in hunks):
        reasons.append('additional_license_review')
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
    fields = ('project', 'channel', 'native_key', 'url', 'domain', 'type', 'primary_language', 'author')
    documents = [lang for path in sorted(included) if (lang := language_for(path)) in DOCUMENTS]
    privacy = (find_pii_candidates(text) or _text_contact(text, row['project'])
               or _residual_mentions(text, note, row['project'], documents)
               or any(find_pii_candidates(row.get(k)) or _CONTACT.search(row.get(k) or '')
                      or _ATTRIBUTED.search(row.get(k) or '') for k in fields)
               or (row.get('author') or '').startswith('@'))
    for file in files:
        path, content = file['path'], file['text']
        if _BUNDLED.search(path.lower()) or path_reason(path) == 'dependency':
            reasons.append('unconfirmed_origin_or_third_party')
        if path_reason(path) or _GENERATED.search(content[:8192]):
            reasons.append('generated_or_bundled')
    if privacy:
        reasons.append('privacy_signal')
    if length_status(row['token_count'] or 0) != 'pending_review':
        reasons.append('below_token_floor')
    if (not text.strip() or '\0' in text or not text.endswith('\n')
            or (files and not re.fullmatch(r'`{3,}', text.rsplit('\n', 2)[-2]))
            or unexplained_replacement(text, row['primary_language'])):
        reasons.append('invalid_or_truncated_text')
    material = [f['text'] for f in files] or [_patch_body(diff, context=False) for _, diff in patches]
    if not material or sum(map(_padding, material)) > .8 * sum(map(len, material)):
        reasons.append('repeated_padding')
    metrics = dict(retained_files=len(files), review_hunks=len(hunks),
                   discussion_hunks=sum((sha, path) not in retained for sha, path, _ in hunks))
    return dict(passed=not reasons, reasons=list(dict.fromkeys(reasons)), license_family=family,
                license_scope=scope, metrics=metrics,
                license_reference=grant.commit if grant and scope == 'root' else None,
                license_attachments=sorted(approved) if scope == 'root' else [])
