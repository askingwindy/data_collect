"""Read-only, per-source quality evidence for native code. No release or customer sign-off."""
from collections import Counter
from hashlib import sha1, sha256
import json
from pathlib import PurePosixPath
import re
import tomllib

from .assembly import review_hunk_allowed
from .git_material import LICENSE
from .repository_licenses import (GRANTS, LICENSE_SOURCE, PROHIBITED_LICENSE_NAME, canonical_spdx,
                                  evaluate_spdx, license_hint, scan_license)
from .selection import checked_boundary
from .source_filter import (DOCUMENTS, Mentions, clean_prose, find_residual_author_names,
                            language_for, normalize, path_reason)
from .pipeline import screen
from .text import EMAIL, context_scan, find_pii_candidates, length_status, unexplained_replacement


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
    if any(f.get('blob') and f.get('text') and _blob(f['text'].encode()) != f['blob'] for f in entries):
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
        if grant.family == 'Apache-2.0 OR MIT' and not _dual_license(data, inventory, grant.cargo_manifests):
            return 'multiple'
    root = rights.decode('utf-8-sig').strip()
    dual = (not grant and witness in ('LICENSE-MIT', 'LICENSE-APACHE') and _dual_license(data, inventory))
    if dual:
        approved.update({p: body for p, body in inventory.items() if p in ('LICENSE-MIT', 'LICENSE-APACHE')})
    for path, body in inventory.items():
        if path in approved or path == witness or str(PurePosixPath(path).parent) not in folders:
            continue
        if not body:
            return 'multiple'
        if path in LICENSE_SOURCE and _blob(body.encode()) == LICENSE_SOURCE[path]:
            continue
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
_NO_TRAIN = re.compile(
    r'(?i)(?:\bno[- ]?(?:ai|ml|llm|foundation[- ]?model|model)[- ]?training\b|'
    r'\b(?:ai|ml|llm|model)[- ]?training[- ]?(?:is[- ]?)?(?:prohibited|forbidden|not[- ]?(?:allowed|permitted))\b|'
    r'\b(?:prohibit(?:s|ed)?|forbid(?:s|den)?|do not permit|not (?:allowed|permitted|authorized|licensed)|'
    r'may not be used|shall not be used|must not be used|cannot be used)\b[^\n.]{0,80}'
    r'(?:\b(?:train(?:ing)?|fine[- ]?tun(?:e|ing))\b[^\n.]{0,40}\b(?:ai|ml|llm|artificial intelligence|machine learning|neural|foundation|language|models?|systems?)\b|'
    r'\b(?:ai|ml|llm|artificial intelligence|machine learning|neural|foundation|language)(?:\s+models?)?\s+(?:train(?:ing)?|fine[- ]?tun(?:e|ing))\b)|'
    r'(?:禁止|不得|严禁|不允许)(?:将(?:本|此)?(?:项目|代码|软件|仓库|内容|数据)?)?'
    r'(?:用于)?.{0,12}(?:人工智能|AI|大?模型|语言模型|机器学习|深度学习)(?:的)?(?:训练|微调|预训练|学习)|'
    r'(?:禁止|不得|严禁|不允许)(?:AI|人工智能|大?模型|模型)(?:训练|微调))')
_EXAMPLE_LINE = re.compile(
    r'(?i)(?:\b(?:for example|e\.g\.|such as|unlike|compared? (?:with|to)|instead of|versus|vs\.?|'
    r'reject(?:ed)? (?:if|when)|detect(?:s|ing)?|fixture|mock)\b|例如|示例|举例|对照|比如|不同于)')
_LICENSE_DECL = re.compile(
    r'(?i)^(?:(?:released|distributed|licensed)\s+under\s+(?:the\s+)?|licen[cs]e\s*[:：]\s*)(.*)')
_NO_LICENSE = re.compile(
    r'(?i)\b(?:no license granted|without any license|all rights reserved\.?\s+no permission|'
    r'not licensed for use|no permission is granted)\b|无明确授权|未授权|禁止使用和分发')
_INLINE_CODE = re.compile(r'`+[^`\n]+`+')


def _apache_template(body):
    # Only the two illustrative bracket pairs in the Apache appendix vary.
    return (' '.join(body.lower().split()).replace('brackets "{}"', 'brackets "[]"')
            .replace('copyright {yyyy} {name of copyright owner}', 'copyright [yyyy] [name of copyright owner]'))


def _strip_copyright_contact(line):
    # Remove only valid inline emails or URL references while leaving holder text intact.
    cleaned = re.sub(r' \(https?://[\w.-]+/[\w./-]+\)', '', line)
    cleaned = re.sub(r'\s*<\s*' + EMAIL.pattern + r'\s*>', '', cleaned)
    cleaned = re.sub(r'(?<!\w)' + EMAIL.pattern, '', cleaned)
    return cleaned.strip().rstrip('.')


def _copyright(line):
    # Do not discard a free-form sentence as part of the holder's name.
    line = _strip_copyright_contact(line)
    if re.search(r'\.\s|\b(?:except|unless|only|under|for|licen[cs]\w*|terms?|conditions?|must|shall|'
                 r'may|not|no|use[sd]?|restrict\w*|grant\w*|permission\w*|(?:re)?distribut\w*|commercial|'
                 r'sale|prohibit\w*|forbid\w*|requir\w*|fees?|payments?|[al]?gpl\w*|bsd|apache|mit)\b|'
                 r'禁止|商业|付费|仅限|不得|限制|协议|条款|许可', line):
        return False
    # Allow ASCII, accented Latin, and CJK copyright holder names; require an explicit holder after prefix.
    return re.fullmatch(
        r'(?:copyright|版权所有)\s+(?:(?:\(c\)|©)\s*)?(?:\d{4}(?:[-–](?:\d{4}|present))?[, ]+)?'
        r"(?:[a-z\u00c0-\u024f\u4e00-\u9fff][\w\u00c0-\u024f\u4e00-\u9fff'./-]*)"
        r"(?:,? [\w\u00c0-\u024f\u4e00-\u9fff'./-]+)*",
        line,
        re.I,
    ) is not None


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
        holder = re.search(
            r'(?m)^[ \t]*(Copyright (?:19|20)[0-9]{2} [^\r\n]+?)[ \t]*\r?$',
            original,
        )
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


def _dual_license(data, inventory, manifests=None):
    """Two complete grants plus an explicit root package OR declaration."""
    if (_family((inventory.get('LICENSE-MIT') or '').encode()) != 'MIT'
            or _family((inventory.get('LICENSE-APACHE') or '').encode()) != 'Apache-2.0'):
        return False
    cargo = next((f for f in data['files'] if f['path'] == 'Cargo.toml'), None)
    known = (manifests or {}).get(data.get('sha'))
    if cargo is None:
        # Only unchanged files can be absent from a PR's net inventory.
        return bool(known and data.get('kind') == 'pr' and not any(
            p['path'] == 'Cargo.toml' for c in data.get('commits', []) for p in c['patches']))
    manifest = cargo.get('text')
    if not manifest or cargo.get('status') == 'removed':
        return False
    blob = _blob(manifest.encode())
    if (known and blob != known) or cargo.get('blob', blob) != blob:
        return False
    try:
        root = tomllib.loads(manifest)
        workspace_terms = root.get('workspace', {}).get('package', {})
        package_terms = root.get('package', {})
        workspace = workspace_terms.get('license')
        package = package_terms.get('license')
    except (tomllib.TOMLDecodeError, AttributeError):
        return False
    if 'license-file' in workspace_terms or 'license-file' in package_terms:
        return False
    if package == {'workspace': True}:
        package = workspace
    if 'package' in root and not package:
        return False
    declared = [x for x in (package, workspace) if x is not None]
    return bool(declared) and all(x in ('MIT OR Apache-2.0', 'Apache-2.0 OR MIT') for x in declared)


def _cargo_conflict(text, family):
    """Check explicit package terms in retained manifests, never fragments of a diff."""
    repo_families = [f.strip() for f in family.split(' OR ') if f.strip()]
    try:
        manifest = tomllib.loads(text)
        for package in (manifest.get('package', {}), manifest.get('workspace', {}).get('package', {})):
            if 'license-file' in package:
                return 'conflict'
            terms = package.get('license')
            if terms is None or terms == {'workspace': True}:
                continue
            if not isinstance(terms, str):
                return 'conflict'
            ev = evaluate_spdx(terms, repo_families=repo_families)
            if ev['status'] == 'block':
                return 'prohibited'
            if ev['status'] != 'allow':
                return 'conflict'
            if ' OR ' in terms.upper():
                if not any(choice.lower() in {f.lower() for f in repo_families} for choice in ev['all_ids']):
                    return 'conflict'
            elif not set(map(str.lower, ev['all_ids'])) <= {f.lower() for f in repo_families}:
                return 'conflict'
    except (tomllib.TOMLDecodeError, AttributeError, TypeError):
        return 'conflict'
    return None


def _active_lines(text, *, prose=False, path=None):
    """Yield lines that carry declarations (skipping fenced code examples and code string literals)."""
    scan = text
    language = language_for(path) if path else None
    if not prose and language and language not in DOCUMENTS:
        _, regions, error = context_scan(text, language)
        if not error and regions:
            # Scan comments only; string literals in source code can quote policy phrases.
            scan = '\n'.join(text[r['start_offset']:r['end_offset']] for r in regions if r['kind'] == 'comment')
    in_fence = False
    for raw in scan.splitlines():
        stripped = raw.strip()
        if prose and re.match(r'^(`{3,}|~{3,})', stripped):
            in_fence = not in_fence
            continue
        if in_fence:
            continue
        if _EXAMPLE_LINE.search(raw):
            continue
        cleaned = _INLINE_CODE.sub('', raw) if prose else raw
        yield cleaned.strip().lstrip('#/*- ').rstrip(' */')


def _no_train_hit(path, body):
    if not _NO_TRAIN.search(body):
        return False
    prose = bool(path) and (language_for(path) in DOCUMENTS or bool(LICENSE.fullmatch(PurePosixPath(path).name)))
    return any(_NO_TRAIN.search(line) for line in _active_lines(body, prose=prose, path=path))


def _license_findings(path, text, family, *, prose=False, root_license=None):
    families = [f.strip() for f in (family.split(' OR ') if family else []) if f.strip()]
    family_keys = {f.lower() for f in families}
    conflict, prohibited, selected = False, [], []
    lines = list(_active_lines(text, prose=prose, path=path))
    for line in lines:
        if not line:
            continue
        if 'Apache-2.0' in families and line in (
                'Licensed under the Apache License, Version 2.0 (the "License");',
                'distributed under the License is distributed on an "AS IS" BASIS,'):
            continue
        spdx_match = re.search(r'(?i)SPDX-License-Identifier:[ \t]*([^\n]*)', line)
        if spdx_match:
            expr = spdx_match[1].rstrip(' \t*/').strip()
            ev = evaluate_spdx(expr, repo_families=families)
            if ev['status'] == 'block':
                prohibited.extend(ev['blocked'] or [expr])
                conflict = True
            elif ev['status'] == 'defer':
                conflict = True
            elif ' OR ' in expr.upper():
                matching = [opt for opt in ev['all_ids'] if opt.lower() in family_keys]
                if matching:
                    selected.append(matching[0])
                elif families:
                    conflict = True
                else:
                    selected.extend(ev['selected'])
            else:
                if families and not ({x.lower() for x in ev['selected']} <= family_keys):
                    conflict = True
                else:
                    selected.extend(ev['selected'])
            continue
        declaration = _LICENSE_DECL.match(line)
        if declaration:
            label = declaration[1].rstrip('.').strip()
            link = re.fullmatch(r'\[([^\[\]]+)\]\((?:\./)?([^()/\s]+)\)', label)
            if link and link[2] == root_license:
                label = link[1]
            # Bare "license:" inside prose/yaml without a real license expression is ignored only when ambiguous.
            is_ordinary_colon = bool(re.match(r'(?i)^licen[cs]e\s*[:：]', line))
            if PROHIBITED_LICENSE_NAME.search(label):
                prohibited.append(canonical_spdx(label))
                conflict = True
                continue
            ev = evaluate_spdx(label, repo_families=families)
            if ev['status'] == 'block':
                prohibited.extend(ev['blocked'] or [label])
                conflict = True
                continue
            if is_ordinary_colon:
                # For plain `License:` headers check known license names / expressions.
                norm = canonical_spdx(label)
                if ev['status'] == 'allow':
                    if families and not any(opt.lower() in family_keys for opt in ev['selected']):
                        conflict = True
                    else:
                        selected.extend(opt for opt in ev['selected'] if opt.lower() in family_keys or not families)
                elif norm.lower() in family_keys:
                    continue
                elif re.search(r'(?i)\b(?:gpl|lgpl|agpl|mpl|bsd|apache|mit|isc|proprietary|sspl|busl|elastic)\b', label):
                    conflict = True
                continue
            allowed = {'MIT': r'MIT(?: licen[cs]e)?', 'BSD-3-Clause': r'BSD[- ]3-clause(?: licen[cs]e)?',
                       'BSD-2-Clause': r'BSD[- ]2-clause(?: licen[cs]e)?', 'ISC': r'ISC(?: licen[cs]e)?',
                       'Apache-2.0': r'Apache(?:[- ]2\.0| licen[cs]e,? version 2\.0)'}
            if not families or not any(re.fullmatch(allowed[f], label, re.I) for f in families if f in allowed):
                if ev['status'] == 'allow' and any(opt.lower() in family_keys for opt in ev['selected']) and ' OR ' in label.upper():
                    selected.extend(opt for opt in ev['selected'] if opt.lower() in family_keys)
                else:
                    conflict = True
            continue
        if re.match(r'(?i)^(?:permission to use, copy|permission is hereby granted|'
                    r'redistribution and use in source|keep this notice in all copies|'
                    r'see licen[cs]es?/[^\s]+|gnu (?:lesser |affero )?general public license|'
                    r'mozilla public license)\b', line):
            conflict = True
        if not prose and re.fullmatch(r'(?i)[al]?gpl(?:v?\d(?:\.\d)?)?', line):
            conflict = True
    patterns = {'MIT': r'mit licen[cs]e', 'BSD-3-Clause': r'bsd[- ](?:3-clause|style|licen[cs]e)',
                'BSD-2-Clause': r'bsd[- ]2-clause(?: licen[cs]e)?', 'ISC': r'isc licen[cs]e',
                'Apache-2.0': r'apache(?: license|[- ]2\.0)(?:,? version 2\.0)?'}
    if any(name not in families and any(re.fullmatch(pattern, line, re.I) for line in lines)
           for name, pattern in patterns.items()):
        conflict = True
    return dict(conflict=conflict, prohibited=list(dict.fromkeys(prohibited)),
                selected=list(dict.fromkeys(selected)))


def _conflicting_terms(text, family, *, prose=False, root_license=None):
    return _license_findings(None, text, family, prose=prose, root_license=root_license)['conflict']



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


def _generated_file(path, content):
    """Distinguish editing instructions about other files from generator headers."""
    for hit in _GENERATED.finditer(content[:8192]):
        if path.lower().endswith('.md') and hit[0].strip(' \t\r\n/*#!-').lower() == 'do not edit':
            tail = content[hit.end():].partition('\n')[0]
            if re.fullmatch(r' [\w -]+ (?:markdown|Markdown) files directly\. The CLI preserves [\w ,.-]+\.', tail):
                continue
            if (PurePosixPath(path).name.lower() == 'pull_request_template.md'
                    and re.match(r' or recreate \x60[\w./-]+\.md\x60\.\*\* Release notes are generated from merged PRs\b',
                                 tail)):
                continue
        return True
    return False


def _restricted_content(text):
    for hit in _RESTRICTION.finditer(text):
        # A documented application of capture protection, not a distribution condition.
        if (hit[0] == 'Confidential' and text.startswith(' documents\n', hit.end())
                and re.search(r'\*\*Use cases:\*\*\n\n(?:- [\w -]+\n){1,8}- $',
                              text[max(0, hit.start()-300):hit.start()])
                and 'screen capture' in text[max(0, hit.start()-2000):hit.start()].lower()):
            continue
        return True
    return False


def _text_contact(text, project):
    """Require supporting syntax in the final body. Metadata stays on the stricter check."""
    for hit in _CONTACT.finditer(text):
        start = hit.start()
        prefix = text[text.rfind('\n', 0, start) + 1:start]
        if hit[0].endswith('/intent'):
            from .source_filter import anonymous_share, share_links
            end = text.find('\n', start)
            line = prefix + text[start:end if end != -1 else len(text)]
            if any(link.start('url') == len(prefix) and anonymous_share(link['url'])
                   for link in share_links(line)):
                continue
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
    labels = {}
    for marker in _KEY_MARKER.finditer(text):
        if marker[1] == 'BEGIN':
            labels[marker[2]] = marker.end()
        elif marker[2] in labels:
            body = text[labels[marker[2]]:marker.start()]
            # A real key body already masked to equal-length x's has no secret material left.
            stripped = re.sub(r'[\s\\n]+', '', body)
            if stripped and re.fullmatch(r'x{40,}', stripped):
                labels.pop(marker[2], None)
                continue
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


_SIBLING_CODE = re.compile(
    r'\s*//\s*(?:note:\s*)?code adapted from ([a-zA-Z]\w*)\.cpp \([\w +.-]+\) '
    r'and ([a-zA-Z]\w*)\.cpp \([\w +.-]+\)\s*')


def _same_module(path, comment, sources):
    """Require corroborating implementation and common declarations in this sample."""
    part = PurePosixPath(path)
    match = _SIBLING_CODE.fullmatch(comment)
    if not sources or not match or part.suffix != '.cpp' or path not in sources:
        return False
    names = {part.stem, *match.groups()}
    if len(names) != 3 or not any(str(part.with_name(name + '.cpp')) in sources for name in match.groups()):
        return False
    for filename, header in sources.items():
        file = PurePosixPath(filename)
        if file.parent != part.parent or file.suffix not in ('.h', '.hpp'):
            continue
        decls = re.findall(r'(?m)^\s*(?:struct|class) +(\w+) *: *public +(\w+) *\{', header)
        for symbol, base in decls:
            if symbol.endswith('_' + part.stem):
                prefix = symbol[:-len(part.stem)]
                if all((prefix + name, base) in decls for name in names):
                    return True
    return False


def _external_comment(path, body, sources=None):
    language = language_for(path)
    if not language or language in DOCUMENTS or not _ORIGIN.search(body):
        return False
    # A string literal can quote these phrases without asserting the origin of this source.
    _, regions, _ = context_scan(body, language)
    for r in regions:
        start, end = r['start_offset'], r['end_offset']
        if r['kind'] != 'comment' or not _ORIGIN.search(body, start, end):
            continue
        comment = body[start:end]
        if (path.endswith('.rs') and re.fullmatch(
                r'/// Derived from the repository after every sync; rebuilt when it\s*/// disagrees\.',
                comment.strip()) and re.match(r'\s*#\[derive\([\w, ]+\)\]\s*(?:pub )?struct \w+', body[end:end+512])):
            continue
        if _same_module(path, comment, sources):
            continue
        return True
    return False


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
        if (_credited_profile(body) or mentions.document(body, language=language) != body
                or mentions.review_required or find_residual_author_names(body)):
            return True
        cursor = end
    if _ATTRIBUTED.search(text, cursor):
        return True
    for part in (note.get('assembly') or {}).get('parts') or []:
        if part.get('desc') and find_residual_author_names(part['desc']):
            return True
    return False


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
    filtered = {p['path'] for c in data['commits'] for p in c['patches']
                if (c['sha'], p['path']) not in retained}
    for comment in data['review_comments']:
        path, hunk = comment['path'], comment.get('diff_hunk')
        sha = (comment.get('originalCommit') or {}).get('oid')
        if (not hunk or not review_hunk_allowed(path, skipped, filtered, matched=(sha, path) in retained)
                or not clean_prose(comment['body'], discussion=True).strip()):
            continue
        # A review can quote lines absent from the commit diff, including unchanged context.
        body = re.sub(r'(?m)^(?:@@ .*? @@ ?|[+ -])', '', normalize(hunk))
        yield sha, path, body


def assess(row, text, rights, note, raw, *, scancode_runner=None, scancode_cache=None):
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
    family = grant.family if grant and scope == 'root' else _family(rights)
    if scope == 'root' and {'LICENSE-MIT', 'LICENSE-APACHE'} <= approved.keys():
        family = 'Apache-2.0 OR MIT'
    scancode_info = None
    rights_text = rights.decode('utf-8-sig', errors='ignore')
    if _NO_TRAIN.search(rights_text):
        reasons.append('no_training_clause')
    if PROHIBITED_LICENSE_NAME.search(rights_text) or (
            not family and re.fullmatch(r'(?is)\s*(?:copyright[^\n]*\n\s*)*all rights reserved\.?\s*', rights_text)):
        reasons.append('prohibited_license')
    elif _NO_LICENSE.search(rights_text):
        reasons.append('no_license_grant')
    payloads = [(f['path'], f['text']) for f in files if approved.get(f['path']) != f['text']]
    payloads.extend((path, _patch_body(diff, context=True)) for path, diff in patches)
    payloads.extend((path, body) for _, path, body in hunks)
    if any(LICENSE.fullmatch(PurePosixPath(path).name) for _, path, _ in hunks):
        reasons.append('additional_license_review')
    if _private_key_block(text):
        reasons.append('private_key_block')
    sources = {f['path']: f['text'] for f in files}
    if any(_external_comment(path, body, sources) for path, body in payloads):
        reasons.append('unconfirmed_origin_or_third_party')
    if any(_no_train_hit(path, body) for path, body in payloads):
        reasons.append('no_training_clause')
    grant_blocks = 0
    selected_options = []
    if not family:
        grant_blocks = len(re.findall(rb'(?im)^[ \t]*permission is hereby granted\b', rights))
        if grant_blocks > 1:
            reasons.append('license_unconfirmed')
            reasons.append('additional_license_review')
        elif rights.strip() and not _RESTRICTION.search(rights_text) and 'prohibited_license' not in reasons and 'no_license_grant' not in reasons:
            scancode_info = scan_license(rights, cache_dir=scancode_cache, runner=scancode_runner)
            if scancode_info['status'] == 'allow':
                family = scancode_info['evaluation']['normalized']
                selected_options.extend(scancode_info['evaluation']['selected'])
            elif scancode_info['status'] == 'block':
                reasons.append('prohibited_license')
            elif scancode_info['status'] == 'no_license':
                reasons.append('no_license_grant')
            else:
                reasons.append('license_unconfirmed')
        else:
            reasons.append('license_unconfirmed')
    if family:
        root_stripped = rights.decode('utf-8-sig', errors='ignore').strip()
        for path, body in sources.items():
            if PurePosixPath(path).name == 'Cargo.toml':
                cargo_issue = _cargo_conflict(body, family)
                if cargo_issue == 'prohibited':
                    reasons.append('prohibited_license')
                    reasons.append('license_conflict')
                elif cargo_issue == 'conflict':
                    reasons.append('license_conflict')
        for path, body in payloads:
            if body.strip() == root_stripped:
                continue
            findings = _license_findings(
                path, body, family, prose=language_for(path) in DOCUMENTS,
                root_license=witness if '/' not in path and language_for(path) == 'Markdown' else None,
            )
            if findings['prohibited']:
                reasons.append('prohibited_license')
            if findings['conflict']:
                reasons.append('license_conflict')
            selected_options.extend(findings['selected'])
        if 'license_conflict' not in reasons and 'prohibited_license' not in reasons and family == 'Apache-2.0':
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
    if (_restricted_content(text) or _PROHIBITED.search(text)
            or screen(row, text, rights, check_generated=False)):
        reasons.append('restricted_or_prohibited')
    if note.get('context_review_required'):
        reasons.append('missing_key_context_review')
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
        if path_reason(path) or _generated_file(path, content):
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
    if row.get('kind') == 'pr' and len(files) < 2:
        metrics['single_or_zero_post_file_review'] = True
    if scancode_info is not None:
        metrics['scancode'] = {k: scancode_info.get(k) for k in ('status', 'expression', 'reason') if scancode_info.get(k) is not None}
    if selected_options:
        metrics['selected_license_options'] = list(dict.fromkeys(selected_options))
    if grant_blocks > 1:
        metrics['permission_blocks_for_review'] = grant_blocks
    if 'repository_spdx' in data:
        metrics['repository_spdx'] = data['repository_spdx']
        metrics['license_hint'] = license_hint(data['repository_spdx'])
        if metrics['license_hint'] == 'block':
            reasons.append('repository_license_review')
    reference = grant.commit if grant and scope == 'root' else None
    if family == 'Apache-2.0 OR MIT':
        reference = data['sha']
        cargo = next((f for f in data['files'] if f['path'] == 'Cargo.toml'), None)
        metrics['cargo_blob'] = (_blob(cargo['text'].encode()) if cargo else grant.cargo_manifests[reference])
    if scope == 'root' and approved:
        metrics['license_blobs'] = {p: _blob(body.encode()) for p, body in approved.items()}
    unique_reasons = list(dict.fromkeys(reasons))
    reject_triggers = {'no_training_clause', 'prohibited_license', 'no_license_grant', 'restricted_or_prohibited'}
    disposition = 'pass' if not unique_reasons else ('reject' if reject_triggers.intersection(unique_reasons) else 'review')
    return dict(passed=not unique_reasons, disposition=disposition, reasons=unique_reasons, license_family=family,
                license_scope=scope, metrics=metrics,
                license_reference=reference,
                license_attachments=sorted(approved) if scope == 'root' else [])
