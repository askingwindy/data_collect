"""Read-only, per-source quality evidence for native code. No release or customer sign-off."""
from collections import Counter
from collections.abc import Mapping
from itertools import chain
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha1, sha256
import json
import os
import posixpath
from pathlib import PurePosixPath
import re
import shlex
import tomllib
from urllib.parse import urlsplit

from .assembly import review_hunk_allowed
from .git_material import LICENSE, license_catalog, license_file
from .repository_licenses import (GRANTS, LICENSE_SOURCE, PROHIBITED_LICENSE_NAME, canonical_spdx,
                                  allowed_spdx_options, evaluate_spdx, license_hint, scan_component, scan_license)
from .selection import checked_boundary
from .source_filter import (DOCUMENTS, Mentions, _is_person_name, clean_prose,
                            find_residual_author_names, language_for, language_needs_text,
                            normalize, path_reason, social_url_safe, _URL_TOKEN)
from .pipeline import screen
from .text import EMAIL, anonymize, context_scan, find_pii_candidates, length_status, unexplained_replacement


def _blob(body):
    return sha1(f'blob {len(body)}\0'.encode() + body).hexdigest()


_GRANT_NAME = re.compile(r'(?:licen[cs]es?|copying)(?:[._-][^/]*)?', re.I)
_TEST_FIXTURE_DIR = re.compile(r'(?i)(?:^|/)(?:testdata|fixtures?|__fixtures__|test_data|test-data|mocks?|__mocks__)(?:/|$)')
_TEST_FIXTURE_EXT = ('.prototext', '.json', '.yaml', '.yml', '.xml', '.csv', '.txt')
_STANDARD_NOTICE = re.compile(r'(?i)^notice(?:\.(?:md|txt))?$')
_STANDARD_NOTICE_ATTR = re.compile(
    r'(?i)\b(?:copyright|apache(?:\s+software\s+foundation)?|includes\s+software\s+developed|'
    r'this\s+product\s+includes|portions\s+copyright|the\s+following\s+components)\b'
)
_NOTICE_DISALLOWED = re.compile(
    r'(?i)\b(?:licensed\s+under|released\s+under|spdx-license-identifier|'
    r'additional\s+(?:licen[cs]e\s+)?terms|other\s+terms|modified\s+terms|'
    r'permission\s+is\s+hereby\s+granted|permission\s+to\s+use,\s*copy|'
    r'redistribution\s+and\s+use\s+in\s+source|gnu\s+(?:lesser\s+|affero\s+)?general\s+public\s+license)\b'
)
_NON_LICENSE_CODE_SUFFIXES = frozenset({
    '.js', '.jsx', '.ts', '.tsx', '.mjs', '.cjs', '.vue', '.svelte',
    '.css', '.scss', '.less', '.yml', '.yaml', '.feature',
    '.py', '.go', '.java', '.kt', '.rb', '.php', '.cs', '.swift',
    '.c', '.h', '.cpp', '.hpp', '.sh', '.rs',
})
_NON_LICENSE_EXTRA_TERMS = re.compile(r'(?i)\b(?:other|additional)\s+terms\b')


def _is_sphinx_root_license_include(path, body, witness, family=None):
    """Recognize a Sphinx .rst stub that simply includes the already-verified root license file."""
    if not path or not body or not witness or not path.lower().endswith('.rst'):
        return False
    if (_RESTRICTION.search(body) or _training_clause(body)
            or _NO_LICENSE.search(body) or _NON_LICENSE_EXTRA_TERMS.search(body)):
        return False
    includes = re.findall(r'(?m)^[ \t]*\.\.[ \t]+(?:literal)?include::[ \t]+([^\s]+)[ \t]*$', body)
    if not includes:
        return False
    parent = posixpath.dirname(path)
    resolved = [posixpath.normpath(posixpath.join(parent, target)) for target in includes]
    if not all(target == witness for target in resolved):
        return False
    # Remaining lines must be only headings/underlines/blank lines or a short intro sentence with no extra terms.
    remaining = re.sub(r'(?m)^[ \t]*\.\.[ \t]+(?:literal)?include::[ \t]+[^\n]+$', '', body)
    remaining = re.sub(r'(?m)^[ \t]+:language:[ \t]+text[ \t]*$', '', remaining)
    non_blank = [ln.strip() for ln in remaining.splitlines() if ln.strip() and not re.fullmatch(r'[=\-~^#*_`+.]+', ln.strip())]
    if len(non_blank) > 6 or sum(len(ln) for ln in non_blank) > 400:
        return False
    if not all(re.fullmatch(r'(?i)(?:the\s+)?(?:licen[cs]e|licensing|copyright)(?:\s+(?:information|notice|terms))?', ln)
               or (re.search(r'(?i)\s+licen[cs]e$', ln) and family and
                   canonical_spdx(re.sub(r'(?i)\s+licen[cs]e$', '', ln)).lower()
                   in {f.lower() for f in _declared_families(family)})
               for ln in non_blank):
        return False
    return not _conflicting_terms('\n'.join(non_blank), None, prose=True)


def _sphinx_renamed_license_patch(patch, body, renames, family=None):
    """Prove that a documentation stub only follows a same-commit license rename."""
    path, diff = patch['path'], patch.get('diff', '')
    if not isinstance(body, str) or _blob(body.encode()) != patch.get('after'):
        return False
    changed = [line[1:].strip() for line in diff.splitlines()
               if line[:1] in ('+', '-') and not line.startswith(('+++', '---'))]
    if not changed or any(not re.fullmatch(r'\.\. (?:literal)?include:: \S+|:language: text', line)
                          for line in changed if line):
        return False
    hunks = list(re.finditer(r'(?m)^@@ -\d+(?:,\d+)? \+(\d+)(?:,\d+)? @@[^\n]*\n', diff))
    if not hunks:
        return False
    old_lines = body.splitlines(keepends=True)
    for i in range(len(hunks) - 1, -1, -1):
        hunk = hunks[i]
        fragment = diff[hunk.end():hunks[i + 1].start() if i + 1 < len(hunks) else len(diff)]
        old, new = [], []
        prior = None
        for line in fragment.splitlines(keepends=True):
            if line.startswith('\\ No newline at end of file'):
                for lines in ([old] if prior == '-' else [new] if prior == '+' else [old, new]):
                    if lines:
                        lines[-1] = lines[-1].removesuffix('\n')
                continue
            if line[:1] not in (' ', '-', '+'):
                return False
            prior = line[0]
            if prior in (' ', '-'):
                old.append(line[1:])
            if prior in (' ', '+'):
                new.append(line[1:])
        start = max(0, int(hunk[1]) - 1)
        if old_lines[start:start + len(new)] != new:
            return False
        old_lines[start:start + len(new)] = old
    previous = ''.join(old_lines)
    return bool(_blob(previous.encode()) == patch.get('before') and any(
        _is_sphinx_root_license_include(path, previous, old, family)
        and _is_sphinx_root_license_include(path, body, new, family) for old, new in renames))


def _is_non_license_code_file(path, body, paths, root_family):
    """Skip source/UI/workflow/test files swept only because their filename contains license/copyright/notice."""
    if not path or '/' not in path or not body:
        return False
    suffix = PurePosixPath(path).suffix.lower()
    if suffix not in _NON_LICENSE_CODE_SUFFIXES:
        return False
    if suffix == '.rs':
        # Rust modules such as copying.rs can describe garbage collection.
        # Require an included implementation and leave any legal notice for review.
        if (path not in paths or license_catalog(path)
                or not re.search(r'(?m)^[ \t]*(?:pub(?:\(\w+\))?\s+)?(?:unsafe\s+)?'
                                 r'(?:fn\s+\w+\s*[(<]|(?:struct|impl)\b[^;\n]*\{)', body)
                or re.search(r'(?i)\b(?:SPDX|licen[cs]\w*|copyright|permissions?|grants?|rights|terms|'
                             r'redistribution|notices?|obligations?|conditions?|restrictions?)\b', body)):
            return False
    lower_path = path.lower()
    in_code_or_workflow = (
        path in paths
        or lower_path.startswith('.github/workflows/')
        or '/test/' in f'/{lower_path}/'
        or '/tests/' in f'/{lower_path}/'
    )
    if not in_code_or_workflow:
        return False
    if (_RESTRICTION.search(body) or _training_clause(body)
            or _NO_LICENSE.search(body) or _NON_LICENSE_EXTRA_TERMS.search(body)):
        return False
    if re.search(r'(?i)\b(?:permission is hereby granted|permission to use, copy|redistribution and use in source)\b', body):
        return False
    findings = _license_findings(path, body, root_family)
    return not findings['conflict'] and not findings['prohibited']


def _is_standard_notice_body(path, body):
    if not _STANDARD_NOTICE.fullmatch(PurePosixPath(path).name):
        return False
    if (not body or not _STANDARD_NOTICE_ATTR.search(body)
            or re.search(r'(?i)[\[{](?:yyyy|name of copyright owner)[\]}]', body)
            or _RESTRICTION.search(body)
            or _training_clause(body)
            or _NO_LICENSE.search(body)):
        return False
    # Strip verbatim standard Apache-2.0 source boilerplate when included in NOTICE
    # (standard ASF NOTICE convention) before checking for conflicting license grants.
    check_body = _APACHE_SOURCE_NOTICE.sub('', body)
    if _NOTICE_DISALLOWED.search(check_body):
        return False
    return True


def _is_test_fixture_path(path):
    if not path or license_catalog(path):
        return False
    lower = path.lower()
    if lower.endswith('.prototext'):
        return True
    return bool(_TEST_FIXTURE_DIR.search(lower) and lower.endswith(_TEST_FIXTURE_EXT))


def _is_legal_or_readme_path(path):
    if not path:
        return False
    p = PurePosixPath(path)
    name = p.name.lower()
    if license_file(path) or re.fullmatch(r'(?:notice|copying|rights|terms|licen[cs]e)(?:[._-].*)?', name):
        return True
    if p.stem.lower() == 'readme':
        return True
    return False


def _header_zone(body, limit=2048):
    """Extract only the leading comment/header block at the top of a source file."""
    if not body:
        return ''
    chunk = body[:limit]
    lines = chunk.splitlines(keepends=True)
    header = []
    in_block = False
    for line in lines:
        stripped = line.strip()
        if not stripped:
            header.append(line)
            continue
        if in_block:
            header.append(line)
            if '*/' in stripped or '-->' in stripped or '"""' in stripped or "'''" in stripped:
                in_block = False
            continue
        if stripped.startswith(('#', '//', '--', ';', '/*', '<!--', '*', '"""', "'''")):
            header.append(line)
            if ((stripped.startswith('/*') and '*/' not in stripped[2:])
                    or (stripped.startswith('<!--') and '-->' not in stripped[4:])
                    or (stripped.startswith('"""') and stripped.count('"""') == 1)
                    or (stripped.startswith("'''") and stripped.count("'''") == 1)):
                in_block = True
            continue
        break
    return ''.join(header)


def _license_restricted(body):
    # This standard GPL sentence denies relicensing, rather than introducing
    # a proprietary-use restriction. Other appended terms stay visible.
    cleaned = re.sub(r'(?i)does not permit incorporating your program into proprietary programs', '', body)
    return _restricted_content(cleaned)


def _confirmed_scan_options(info):
    if not isinstance(info, dict) or info.get('status') != 'allow':
        return []
    evaluation = info.get('evaluation')
    if (not isinstance(evaluation, dict) or evaluation.get('status') != 'allow'
            or not allowed_spdx_options(evaluation.get('selected'))):
        return []
    return evaluation['selected']


def _scope(row, rights, data, paths, proof, grant, approved, additional=None, diagnostics=None):
    def issue(code, path=None, result='multiple'):
        if diagnostics is not None:
            entry = dict(reason=code)
            if path is not None:
                entry['path'] = _diagnostic_path(path)
            if entry not in diagnostics:
                diagnostics.append(entry)
        return result

    witness = proof['license_path']
    if (row['expected_bytes'] <= 0 or proof.get('received_bytes') != row['expected_bytes']
            or not _GRANT_NAME.fullmatch(witness)
            or not re.fullmatch('[0-9a-f]{40}', proof['sha']) or data['sha'] != proof['sha']
            or data['project'].lower() != row['project'].lower()):
        return issue('root_boundary_mismatch', result=None)
    entries = data.get('licenses', [])
    inventory = {}
    for entry in entries:
        if entry.get('mode') not in (None, '100644', '100755', '120000'):
            return issue('license_mode_invalid', entry.get('path'))
        body = entry.get('text')
        if entry.get('mode') == '120000':
            target, resolved = entry.get('link_target'), entry.get('resolved', {})
            if (not isinstance(target, str) or target.startswith('/')
                    or _blob(target.encode()) != entry.get('blob')
                    or resolved.get('sha') != data['sha']
                    or resolved.get('mode') not in ('100644', '100755')
                    or resolved.get('path') != posixpath.normpath(posixpath.join(posixpath.dirname(entry['path']), target))
                    or resolved.get('path') == '..' or resolved.get('path', '').startswith('../')
                    or not resolved.get('text')
                    or _blob(resolved['text'].encode()) != resolved.get('blob')):
                return issue('symlink_target_invalid', entry.get('path'))
            body = resolved['text']
        inventory[entry['path']] = body
    if len(inventory) != len(entries) or list(inventory) != proof.get('license_paths', []):
        return issue('license_paths_mismatch')
    if any(f.get('mode') != '120000' and f.get('blob') and f.get('text')
           and _blob(f['text'].encode()) != f['blob'] for f in entries):
        return issue('license_blob_mismatch')
    if (entries or grant) and (not inventory.get(witness) or inventory[witness].encode() != rights):
        return issue('root_license_body_mismatch', witness, result=None)
    # Catalog names such as LICENSES/MIT.txt may occur only in the fixed
    # tree. Verify the actual blob independently of the root witness list.
    catalog = []
    for item in data.get('files', ()):
        path = item['path']
        if not license_catalog(path) or path in inventory or item.get('status') == 'removed':
            continue
        body = item.get('text')
        if (item.get('mode') not in ('100644', '100755') or not body
                or item.get('blob') != _blob(body.encode())):
            return issue('unresolved_license_body', path)
        inventory[path] = body
        catalog.append(item)
    # Even filtered and deleted patches remain evidence of a change to the terms.
    for commit in data.get('commits', []):
        license_patches = [p for p in commit['patches']
                           if license_file(p['path'])
                           and not _is_test_fixture_path(p['path'])
                           and not _STANDARD_NOTICE.fullmatch(PurePosixPath(p['path']).name)]
        unchanged_renames, renames = set(), []
        for removed in license_patches:
            if removed.get('status') != 'removed' or removed.get('after') != '0' * 40:
                continue
            for added in license_patches:
                if id(added) in unchanged_renames:
                    continue
                path = added['path']
                body = inventory.get(path)
                expected = grant.blobs.get(path) if grant else (_blob(rights) if path == witness else None)
                if (added.get('status') == 'added' and added.get('before') == '0' * 40
                        and removed['path'] != path
                        and PurePosixPath(removed['path']).parent == PurePosixPath(path).parent
                        and expected and removed.get('before') == added.get('after') == expected
                        and isinstance(body, str) and _blob(body.encode()) == expected
                        and (path == witness or (grant and path in grant.blobs))):
                    unchanged_renames.update((id(removed), id(added)))
                    renames.append((removed['path'], path))
                    break
        for patch in commit['patches']:
            path = patch['path']
            if license_file(path):
                if _is_test_fixture_path(path) or _STANDARD_NOTICE.fullmatch(PurePosixPath(path).name):
                    continue
                if id(patch) in unchanged_renames:
                    continue
                if _sphinx_renamed_license_patch(patch, inventory.get(path), renames, grant.family if grant else _family(rights)):
                    continue
                expected = grant and grant.blobs.get(path)
                if (not expected or patch.get('after') != expected or patch.get('before') != expected):
                    return issue('patch_touched_license', path)
    folders = {str(parent) for path in paths for parent in PurePosixPath(path).parents}
    if grant:
        if witness != grant.root:
            return issue('grant_root_mismatch', witness)
        for path, oid in grant.blobs.items():
            if path in inventory or str(PurePosixPath(path).parent) in folders:
                body = inventory.get(path)
                if not body or _blob(body.encode()) != oid:
                    return issue('unresolved_license_body', path)
                approved[path] = body
        if grant.family == 'Apache-2.0 OR MIT' and not _dual_license(data, inventory, grant.cargo_manifests):
            return issue('dual_license_unconfirmed')
    root = rights.decode('utf-8-sig').strip()
    dual = (not grant and witness in ('LICENSE-MIT', 'LICENSE-APACHE') and _dual_license(data, inventory))
    if dual:
        approved.update({p: body for p, body in inventory.items() if p in ('LICENSE-MIT', 'LICENSE-APACHE')})
    unresolved = False
    for entry in [*entries, *catalog]:
        path = entry['path']
        body = inventory[path]
        in_catalog = license_catalog(path)
        if path in approved or path == witness or (str(PurePosixPath(path).parent) not in folders and not in_catalog):
            continue
        if not body:
            unresolved = True
            issue('unresolved_license_body', path)
            continue
        if path in LICENSE_SOURCE and _blob(body.encode()) == LICENSE_SOURCE[path]:
            continue
        if body.strip() == root or _apache_template(body) == _apache_template(root):
            if entry.get('mode') == '120000':
                approved[path] = body
            continue
        # A fixed-commit, complete standard grant may independently cover a
        # module with its own holder/year. Keep that actual notice as an
        # attachment; a matching family name alone is never enough evidence.
        root_family = _family(rights)
        if (entry.get('mode') in ('100644', '100755')
                and entry.get('blob') == _blob(body.encode())
                and root_family and _family(body.encode()) == root_family
                and (root_family != 'Apache-2.0' or
                     _apache_attribution_relation(root, body) in ('same', 'different'))):
            approved[path] = body
            continue
        if dual and body in (inventory.get('LICENSE-MIT'), inventory.get('LICENSE-APACHE')):
            approved[path] = body
            continue
        if (not grant and re.fullmatch(r'(?i)notice(?:[-._].*)?', PurePosixPath(path).name)
                and (_copyright(body.strip().lower()) or _is_standard_notice_body(path, body))
                and not _NOTICE_DISALLOWED.search(body)
                and not _RESTRICTION.search(body)
                and not _training_clause(body)
                and not _NO_LICENSE.search(body)):
            continue
        if _is_test_fixture_path(path):
            continue
        if (_is_sphinx_root_license_include(path, body, witness, grant.family if grant else root_family)
                and any(e['path'] == witness and e.get('mode') in (None, '100644', '100755')
                        and e.get('blob') in (None, _blob(rights)) for e in entries)):
            continue
        if not in_catalog and not grant and _is_non_license_code_file(path, body, paths, root_family):
            continue
        unresolved = True
        issue('additional_license_body', path)
        if additional is not None:
            additional[path] = body
    return 'multiple' if unresolved else 'root'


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
    r'do not (?:distribute|redistribute)|(?:re)?distribution (?:is )?(?:strictly )?prohibited|'
    r'not (?:designed,?\s+)?licensed(?:\s+or intended)? for[^.]{0,240}nuclear)\b', re.I)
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
_TRAIN_VERB = r'(?:train(?:ing|ed)?|pre[- ]?train(?:ing|ed)?|fine[- ]?tun(?:e[ds]?|ing))'
_TRAIN_TARGET = r'(?:artificial intelligence|machine learning|AI|ML|LLMs?|neural|foundation|language|models?)'
_TRAIN_ACTION = (r'(?:' + _TRAIN_VERB + r'\b[^.!?\n]{0,70}\b' + _TRAIN_TARGET
                 + r'|' + _TRAIN_TARGET + r'\b[^.!?\n]{0,45}\b' + _TRAIN_VERB
                 + r'|(?:training|pre[- ]?training|fine[- ]?tuning)\s+(?:data|datasets?|corpus|corpora))')
_NO_TRAIN_VARIANTS = re.compile(
    r'(?i)(?:\b(?:do\s+not|must\s+not|shall\s+not|may\s+not|cannot|can\s+not|'
    r'not\s+(?:permitted|allowed|authorized|licensed)|prohibit(?:s|ed)?|forbid(?:s|den)?|'
    r'not\s+to\s+be\s+used|not\s+for)\b[^.!?\n]{0,180}\b' + _TRAIN_ACTION + r'\b|'
    r'\bno\s+' + _TRAIN_ACTION + r'\b|'
    r'\b' + _TRAIN_ACTION + r'\b[^.!?\n]{0,100}\b(?:is\s+)?(?:prohibited|forbidden|'
    r'not\s+(?:permitted|allowed|authorized)|must\s+not|may\s+not)\b|'
    r'\b' + _TRAIN_TARGET + r'\b[^.!?\n]{0,60}\b(?:must|may|shall|can)\s+not\b'
    r'[^.!?\n]{0,40}\b' + _TRAIN_VERB + r'\b|'
    r'(?:禁止|不得|严禁|不允许|不可|不能|未经许可不得)[^。！？\n]{0,100}'
    r'(?:训练|微调|预训练)[^。！？\n]{0,35}(?:模型|人工智能|机器学习|AI|LLM)|'
    r'(?:用于|用作|供)[^。！？\n]{0,50}(?:模型|人工智能|机器学习|AI|LLM)[^。！？\n]{0,25}'
    r'(?:训练|微调|预训练)[^。！？\n]{0,35}(?:禁止|不允许|不可|不予授权))')


def _training_clause(text):
    text = ' '.join(text.split())
    return bool(_NO_TRAIN.search(text) or _NO_TRAIN_VARIANTS.search(text))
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
    # HTTP and HTTPS on the exact official Apache URLs denote the same text.
    body = re.sub(r'https://www\.apache\.org/licenses/(?:LICENSE-2\.0)?(?=\s|$)',
                  lambda m: m[0].replace('https:', 'http:', 1), body, flags=re.I)
    return (' '.join(body.lower().split()).replace('brackets "{}"', 'brackets "[]"')
            .replace('copyright {yyyy} {name of copyright owner}', 'copyright [yyyy] [name of copyright owner]'))


_APACHE_HOLDER = re.compile(r'(?m)^[ \t]*(Copyright(?::(?= +\d{4}\b))? [^\r\n]+?)[ \t]*\r?$')


def _apache_holder(line):
    return _copyright(line.lower().replace('copyright: ', 'copyright ', 1))


def _apache_attribution_relation(root, component):
    """Describe complete standard Apache copies for review; never establish scope."""
    statements = []
    for body in (root, component):
        _, marker, appendix = body.partition('APPENDIX: How to apply the Apache License to your work.')
        if not marker:
            return 'unconfirmed'
        # Standard clauses and appendix instructions also contain "copyright".
        # Use the same standalone, capitalized slot as the complete-template recognizer.
        lines = [' '.join(match[1].split()) for match in _APACHE_HOLDER.finditer(appendix)]
        if not lines or any(re.search(r'(?i)[\[{](?:yyyy|name of copyright owner)[\]}]', line)
                            for line in lines):
            return 'template_or_missing'
        if not all(_apache_holder(line) for line in lines):
            return 'unconfirmed'
        statements.append(lines)
    # Fold whitespace only: years, holder spelling/case and punctuation remain evidence.
    return 'same' if statements[0] == statements[1] else 'different'


def _strip_copyright_contact(line):
    # Remove only valid inline emails or URL references while leaving holder text intact.
    cleaned = re.sub(r' \(https?://[\w.-]+/[\w./-]+\)', '', line)
    cleaned = re.sub(r'\s*<\s*' + EMAIL.pattern + r'\s*>', '', cleaned)
    cleaned = re.sub(r'(?<!\w)' + EMAIL.pattern, '', cleaned)
    # Markdown holder names and angle-bracket website references are attribution
    # formatting only. Keep the linked name for the normal holder checks.
    cleaned = re.sub(r'\[([^\[\]\n]+)\]\(https?://[\w.-]+/[\w./-]*\)', r'\1', cleaned)
    cleaned = re.sub(r',?\s*<(?:https?://)?(?:www\.)?[a-z0-9-]+(?:\.[a-z0-9-]+)+/?>', '', cleaned)
    return cleaned.strip().rstrip('.')


def _copyright(line):
    # Do not discard a free-form sentence as part of the holder's name.
    line = _strip_copyright_contact(line)
    if not _RESTRICTION.search(line):
        line = re.sub(r'(?:\.?[ \t]+all rights reserved\.?)$', '', line, flags=re.I).strip()
    line = re.sub(r'\b(inc|ltd|corp|co)\.(?=\s+and\b|$)', r'\1', line, flags=re.I)
    # A single-letter initial between name tokens is attribution punctuation.
    line = re.sub(r'(?i)(?<![\w.])([a-z])\.(?= +[a-z\u00c0-\u024f])', r'\1', line)
    if re.search(r'\.\s|\b(?:except|unless|only|under|for|licen[cs]\w*|terms?|conditions?|must|shall|'
                 r'may|not|no|use[sd]?|restrict\w*|grant\w*|permission\w*|(?:re)?distribut\w*|commercial|'
                 r'sale|additional|extra|obligations?|apply|private|prohibit\w*|forbid\w*|requir\w*|fees?|payments?|[al]?gpl\w*|bsd|apache|mit)\b|'
                 r'禁止|商业|付费|仅限|不得|限制|协议|条款|许可', line):
        return False
    # Allow ASCII, accented Latin, and CJK copyright holder names; require an explicit holder after prefix.
    return re.fullmatch(
        r'(?:copyright|版权所有)\s+(?:(?:\(c\)|©)\s*)?'
        r'(?:\d{4}(?:[ \t]*(?:-|–|to|,)[ \t]*(?:\d{4}|present|now))*[, ]+)?'
        r'(?:by[ \t]+)?'
        r"(?:[a-z\u00c0-\u024f\u4e00-\u9fff][\w\u00c0-\u024f\u4e00-\u9fff'./-]*)"
        r"(?:,? (?:[\w\u00c0-\u024f\u4e00-\u9fff'./-]+|\([a-z\u00c0-\u024f\u4e00-\u9fff]+\)))*",
        line,
        re.I,
    ) is not None


_ORGANIZATION_NAME = re.compile(
    r"(?:Ministry|Department|Agency|Bureau|Office|Council|University|Institute|Association) of "
    r"[A-Z][A-Za-z]*(?: (?:[A-Z][A-Za-z]*|and|the)){0,2}"
    r"|[A-Z][A-Za-z]*(?: [A-Z][A-Za-z]*){0,2} "
    r"(?:Foundation|Corporation|Company|University|Institute|Association|Council|Organization|Organisation)")
# These clause words are not covered by _copyright's existing restriction check.
_ORGANIZATION_CLAUSE = re.compile(r'(?i)\b(?:additional|extra|legal|purposes?|rights?|private|is|are|has|have|'
                                  r'owns?|retains?|keeps?)\b')


def _mit_organization_qualifier(line):
    """Normalize only a terminal, title-style institutional name for MIT matching."""
    match = re.fullmatch(r'(.+) \(([^()]+)\)', line)
    if not match:
        return line
    holder, organization = match.groups()
    if (not _ORGANIZATION_NAME.fullmatch(organization)
            or _ORGANIZATION_CLAUSE.search(organization)):
        return line
    normalized = holder + ' ' + organization
    # Every name word stays visible to the existing restriction/holder checks.
    return normalized if _copyright(normalized.lower()) else line


def _family(rights):
    declared = None
    try:
        original = rights.decode('utf-8-sig').strip()
    except UnicodeDecodeError:
        return None
    declaration = original.lower()
    start = re.search(r'(?im)^[ \t]*(?:permission is hereby granted|permission to use, copy|redistribution and use in source)', original)
    if start:
        prefix = original[:start.start()].strip()
        grant_text = original[start.start():].lower()
        lines = [line.strip() for line in prefix.splitlines() if line.strip()]
        if grant_text.startswith('permission is hereby granted'):
            lines = [_mit_organization_qualifier(line) for line in lines]
        lines = [line.lower() for line in lines]
        title = (r'\((?:the )?mit license\)|(?:the )?mit license(?: \(mit\))?|isc license|'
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
        declaration = grant_text
        if declaration.startswith('redistribution and use in source'):
            # Unordered BSD clauses carry exactly the same obligations. Number
            # only actual list items; the complete grant still has to match.
            number = iter(range(1, len(declaration.splitlines()) + 1))
            declaration = re.sub(r'(?m)^[ \t]*[*-] ', lambda m: f'{next(number)}. ', declaration)
    normalized = _apache_template(declaration)
    family = _TERMS.get(sha256(normalized.encode()).hexdigest())
    if not family and not start and 'APPENDIX: How to apply the Apache License to your work.' in original:
        # A filled example is not independent attribution. Keep actual holders distinct
        # in _scope, and check the complete grant after restoring just the example.
        holder = _APACHE_HOLDER.search(original)
        if holder and _apache_holder(holder[1]) and not _RESTRICTION.search(holder[1]):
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


def _manifest_evidence(data):
    records = data.get('license_manifests', [])
    paths = set()
    for record in records:
        if (record['path'] in paths or PurePosixPath(record['path']).name != 'Cargo.toml'
                or record.get('sha') != data['sha'] or record.get('mode') not in ('100644', '100755')
                or not record.get('text') or _blob(record['text'].encode()) != record.get('blob')):
            raise ValueError('Invalid fixed-tree manifest evidence')
        paths.add(record['path'])
    return records


def _normalize_cargo_license(terms):
    """Normalize Cargo's legacy slash-separated OR syntax (e.g. MIT/Apache-2.0, Unlicense/MIT)."""
    if not isinstance(terms, str):
        return terms
    stripped = terms.strip()
    if '/' in stripped and not re.search(r'[\s()]', stripped):
        parts = stripped.split('/')
        if len(parts) >= 2 and all(re.fullmatch(r'[A-Za-z0-9._+-]+', p) for p in parts):
            return ' OR '.join(parts)
    return stripped


def _dual_license(data, inventory, manifests=None):
    """Two complete grants plus an explicit root package OR declaration."""
    if (_family((inventory.get('LICENSE-MIT') or '').encode()) != 'MIT'
            or _family((inventory.get('LICENSE-APACHE') or '').encode()) != 'Apache-2.0'):
        return False
    try:
        evidence = _manifest_evidence(data)
    except (KeyError, TypeError, ValueError):
        return False
    cargo = next((f for f in data['files'] if f['path'] == 'Cargo.toml'), None)
    fixed = next((f for f in evidence if f['path'] == 'Cargo.toml'), None)
    if fixed and cargo and fixed['text'] != cargo.get('text'):
        return False
    cargo = fixed or cargo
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
    declared = [_normalize_cargo_license(x) for x in (package, workspace) if x is not None]
    if not declared or not all(x in ('MIT OR Apache-2.0', 'Apache-2.0 OR MIT') for x in declared):
        return False
    parsed = {}
    for record in evidence:
        try:
            parsed[record['path']] = tomllib.loads(record['text'])
        except (tomllib.TOMLDecodeError, AttributeError):
            return False
    for path, manifest in parsed.items():
        package = manifest.get('package', {})
        if package and (not package.get('license') or 'license-file' in package):
            return False
        if package.get('license') == {'workspace': True}:
            for parent in PurePosixPath(path).parents:
                ancestor = parsed.get(str(parent / 'Cargo.toml'), {})
                if 'workspace' in ancestor:
                    terms = ancestor['workspace'].get('package', {})
                    if not terms.get('license') or 'license-file' in terms:
                        return False
                    break
            else:
                return False
    return True


def _declared_families(family):
    # The family is already verified root evidence. Preserve WITH obligations
    # while exposing both AND obligations and available OR alternatives.
    return list(dict.fromkeys(canonical_spdx(part.strip(' ()')) for part in
                              re.split(r'\s+(?:AND|OR)\s+', family or '', flags=re.I)
                              if part.strip(' ()')))


def _cargo_conflict(text, family, selected=None):
    """Check explicit package terms in retained manifests, never fragments of a diff."""
    repo_families = _declared_families(family)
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
            ev = evaluate_spdx(canonical_spdx(_normalize_cargo_license(terms)), repo_families=repo_families)
            if ev['status'] == 'block':
                return 'prohibited'
            if ev['status'] != 'allow':
                return 'conflict'
            if selected is not None:
                selected.extend(option for option in ev['selected'] if option not in selected)
            if not allowed_spdx_options(ev['selected']):
                return 'conflict'
    except (tomllib.TOMLDecodeError, AttributeError, TypeError):
        return 'conflict'
    return None


def _active_lines(text, *, prose=False, path=None):
    """Yield lines that carry declarations (skipping fenced code examples and code string literals)."""
    scan = text
    language = language_for(path) if path else None
    if not prose and language and language not in DOCUMENTS:
        _, regions, error = context_scan(text, language, include_masked=False)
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
        # Skip a line only when an example marker introduces the line itself.
        # "No AI training. For example, ..." and "This is not a fixture; ..."
        # still carry an operative restriction before the marker.
        example = _EXAMPLE_LINE.search(raw)
        if example and not re.search(r'[A-Za-z0-9\u4e00-\u9fff]', raw[:example.start()]):
            continue
        cleaned = _INLINE_CODE.sub('', raw) if prose else raw
        yield cleaned.strip().lstrip('#/*- ').rstrip(' */')


def _no_train_hit(path, body):
    if not _training_clause(' '.join(body.split())):
        return False
    prose = bool(path) and (language_for(path) in DOCUMENTS or bool(LICENSE.fullmatch(PurePosixPath(path).name)))
    lines = list(_active_lines(body, prose=prose, path=path))
    # Comment/prose wrapping must not split an operative declaration. Do not
    # bridge paragraph boundaries, examples or complete sentence terminators.
    return any(_training_clause(' '.join(lines[i:i + 3])) for i in range(len(lines)))


_WRAPPED_DUAL_GRANT = re.compile(
    r'Licensed under the Apache License, Version 2\.0 <LICENSE-APACHE or '
    r'https?://www\.apache\.org/licenses/LICENSE-2\.0> or the MIT license '
    r'<LICENSE-MIT or https?://opensource\.org/licenses/MIT>, at your '
    r'option\. This file may not be copied, modified, or distributed '
    r'except according to those terms\.')
_APACHE_SOURCE_NOTICE = re.compile(
    r'(?m)^[ \t]*' + r'\s+'.join(map(re.escape, (
        'Licensed under the Apache License, Version 2.0 (the "License"); '
        'you may not use this file except in compliance with the License. '
        'You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0 '
        'Unless required by applicable law or agreed to in writing, software '
        'distributed under the License is distributed on an "AS IS" BASIS, '
        'WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. '
        'See the License for the specific language governing permissions and limitations under the License.'
    ).split())).replace('http://', 'https?://').replace(r'"\);', r'"+[)"];?').replace('BASIS,', 'BASIS,?') + r'[ \t]*$')
_SPDX_LINE = re.compile(r'(?i)SPDX-License-Identifier:[ \t]*([^\n]*)')
_ORDINARY_COLON_DECL = re.compile(r'(?i)^licen[cs]e\s*[:：]')
_CONFLICT_LINE = re.compile(
    r'(?i)^(?:permission to use, copy|permission is hereby granted|'
    r'additional (?:licen[cs]e )?terms|'
    r'redistribution and use in source|keep this notice in all copies|'
    r'see licen[cs]es?/[^\s]+|gnu (?:lesser |affero )?general public license|'
    r'mozilla public license)\b')
_BARE_GPL_LINE = re.compile(r'(?i)[al]?gpl(?:v?\d(?:\.\d)?)?')
_FAMILY_LINE_PATTERNS = (
    ('MIT', re.compile(r'mit licen[cs]e', re.I)),
    ('BSD-3-Clause', re.compile(r'bsd[- ](?:3-clause|style|licen[cs]e)', re.I)),
    ('BSD-2-Clause', re.compile(r'bsd[- ]2-clause(?: licen[cs]e)?', re.I)),
    ('ISC', re.compile(r'isc licen[cs]e', re.I)),
    ('Apache-2.0', re.compile(r'apache(?: license|[- ]2\.0)(?:,? version 2\.0)?', re.I)),
)
_LICENSE_FINDING_HINTS = (
    'license', 'licence', 'permission', 'redistribution', 'keep this notice',
    'spdx-license-identifier', 'mit', 'bsd', 'isc', 'apache', 'gpl',
)
_RESTRICTION_HINTS = (
    'proprietary', 'confidential', 'commercial', 'non-free', 'non free', 'nonfree',
    'distribut', 'use only', 'not for sale', 'nuclear',
)


def _github_root_license_reference(target, root_license, root_link):
    """A web link may describe a separately verified fixed-commit root grant."""
    if not root_license or not root_link:
        return False
    project, sha = root_link
    match = re.fullmatch(r'https://github\.com/([\w.-]+/[\w.-]+)/blob/([^/]+)/([^/?#]+)', target)
    return bool(match and match[1].lower() == project.lower() and match[3] == root_license
                and match[2] in ('master', 'main', sha))


def _license_findings(path, text, family, *, prose=False, root_license=None, root_link=None):
    lowered = text.lower()
    if not (any(h in lowered for h in _LICENSE_FINDING_HINTS)
            or ('under' in lowered and ('released' in lowered or 'distributed' in lowered))):
        return dict(conflict=False, prohibited=[], selected=[])
    families = _declared_families(family)
    conflict, prohibited, selected = False, [], []

    def declaration_result(expr):
        nonlocal conflict
        ev = evaluate_spdx(canonical_spdx(expr), repo_families=families)
        if ev['status'] == 'block':
            prohibited.extend(ev['blocked'] or [expr])
            conflict = True
        elif ev['status'] != 'allow':
            conflict = True
            # An unparsed restrictive statement remains prohibited. A valid OR
            # expression has already selected its usable branch above.
            if not ev['all_ids'] and PROHIBITED_LICENSE_NAME.search(expr):
                prohibited.append(canonical_spdx(expr))
        else:
            # selected contains one legal OR branch, including every obligation
            # in that branch's AND clauses. all_ids also contains unusable arms.
            selected.extend(ev['selected'])
            if families and not allowed_spdx_options(ev['selected']):
                conflict = True

    # Only an entire standard comment (plus ordinary copyright lines) qualifies.
    # Additional or unknown text in that comment keeps the existing scan path.
    compatible_root = allowed_spdx_options(families)
    if family == 'Apache-2.0' or compatible_root:
        def standard_apache_comment(match):
            if 'Licensed under the Apache License' not in match[0]:
                return match[0]
            content = _active_lines(match[0], prose=prose, path=path)
            notice = '\n'.join(line for line in content if line and not _copyright(line))
            return '' if _APACHE_SOURCE_NOTICE.fullmatch(notice) else match[0]
        text = re.sub(r'(?ms)^[ \t]*/\*.*?\*/', standard_apache_comment, text)
    lines = list(_active_lines(text, prose=prose, path=path))
    # Consume only a complete standard notice, across source-comment wrapping.
    # Stop exactly at its final sentence so adjacent declarations remain active.
    if family == 'Apache-2.0' or compatible_root:
        for begin, line in enumerate(lines):
            if not line.startswith('Licensed under the Apache License'):
                continue
            for end in range(begin + 1, len(lines) + 1):
                if _APACHE_SOURCE_NOTICE.fullmatch(' '.join(lines[begin:end])):
                    lines[begin:end] = [''] * (end - begin)
                    break
    # A common Rust source header wraps an explicit OR grant over five lines.
    # Consume only that complete form, leaving adjacent provenance and additional
    # declarations visible to the other checks.
    for i in range(len(lines) - 4):
        if lines[i].startswith('Licensed under the Apache') and _WRAPPED_DUAL_GRANT.fullmatch(' '.join(lines[i:i + 5])):
            matching = [name for name in families if name in ('Apache-2.0', 'MIT')]
            if matching:
                selected.append(matching[0])
                lines[i:i + 5] = [''] * 5
            else:
                conflict = True
    for line in lines:
        if not line:
            continue
        if 'Apache-2.0' in families and line in (
                'Licensed under the Apache License, Version 2.0 (the "License");',
                'distributed under the License is distributed on an "AS IS" BASIS,'):
            continue
        spdx_match = _SPDX_LINE.search(line)
        if spdx_match:
            expr = spdx_match[1].rstrip(' \t*/').strip()
            declaration_result(expr)
            continue
        declaration = _LICENSE_DECL.match(line)
        if declaration:
            label = declaration[1].rstrip('.').strip()
            link = re.fullmatch(r'\[([^\[\]]+)\]\((?:\./)?([^()/\s]+)\)', label)
            if link and link[2] == root_license:
                label = link[1]
                linked_choice = evaluate_spdx(canonical_spdx(label), repo_families=families)
                if linked_choice['status'] == 'allow' and not set(linked_choice['selected']) <= set(families):
                    conflict = True
            else:
                linked = re.fullmatch(r'\[([^\[\]]+)\]\(([^()\s]+)\)', label)
                if linked and _github_root_license_reference(linked[2], root_license, root_link):
                    label = linked[1]
                    linked_choice = evaluate_spdx(canonical_spdx(label), repo_families=families)
                    if linked_choice['status'] == 'allow' and not set(linked_choice['selected']) <= set(families):
                        conflict = True
            # A bare empty section heading or struct/protobuf object opener (`license: {`)
            # is not a license identifier. Every nonempty explicit declaration still needs review.
            is_ordinary_colon = bool(_ORDINARY_COLON_DECL.match(line))
            if is_ordinary_colon and label in ('', '{', '[', '""', "''", 'null', 'None'):
                continue
            # Single whitelisted permissive SPDX with trailing reference URL in a verified repo
            # (e.g. `License: MIT (https://raw.githubusercontent.com/.../LICENSE)`).
            if families and not label.startswith('['):
                url_suffix = re.fullmatch(
                    r'(?i)([A-Za-z0-9._ +-]+?)[ \t]+\(https?://[^\s()]+/licen[cs]e[^\s()]*\)',
                    label,
                )
                if url_suffix and allowed_spdx_options([canonical_spdx(url_suffix[1])]):
                    label = url_suffix[1]
            if label or not is_ordinary_colon:
                declaration_result(label)
            continue
        if _CONFLICT_LINE.match(line):
            conflict = True
        if not prose and _BARE_GPL_LINE.fullmatch(line):
            conflict = True
    if any(name not in families and not allowed_spdx_options([name])
           and any(pattern.fullmatch(line) for line in lines)
           for name, pattern in _FAMILY_LINE_PATTERNS):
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
_COPIED_SYMBOL = re.compile(r'(?i)\bcopied from\s+(\w+)::\w+')
_DATA_ORIGIN = re.compile(
    r'(?i)\b(?:test (?:cases|data|fixtures)|fixtures|datasets?)\s+from[ \t]*(?:\.{3}|:)?[ \t]*'
    r'(?:\r?\n[ \t]*(?:\#|//|\*)[ \t]*)?'
    r'https?://(?:www\.)?(?:github|gitlab)\.com/(?P<repo>[\w.-]+/[\w.-]+)/'
    r'(?:-/)?(?:blob|raw)/[^\s]+')
_KEY_MARKER = re.compile(r'-----(BEGIN|END) ((?:[A-Z0-9]+ )*PRIVATE KEY)-----')
_PROFILE = re.compile(r'https?://(?:www\.)?(?:github|gitlab)\.com/[\w-]+/?(?=[\s)>\]#?,，。]|\.(?:\s|$)|$)', re.I)
_CREDIT = re.compile(r'(?i)\b(?:authors?|maintainers?|contributors?|written by|created by|authored by|'
                     r'thanks|credits?|acknowledg(?:e)?ments?|copyright)\b|版权|作者|贡献|致谢|感谢|最初由|编写')
_PROHIBITED = re.compile(
    r'(?i)\b(?:credential stealer|ransomware payload|steal passwords|keylogger|cryptojack(?:er|ing)|'
    r'pornography|online casino|hate speech)\b|'
    r'挖矿木马|窃取密码|非法入侵|勒索软件|淫秽色情|网络赌博|恐怖主义|贩毒|内部涉密|内部机密')
_CONTACT = re.compile(
    r'(?i)\b[\w.+-]+[ \t]+(?:\[at\]|\(at\)|at)[ \t]+[\w.-]+(?:[ \t]+dot[ \t]+|\.)'
    r'(?:com|org|net|edu|io|cn)\b|https?://(?:www\.)?(?:twitter\.com|x\.com|t\.me|linkedin\.com/in)/[\w-]+|'
    r'(?:\b(?:contact|author|maintainer|written by|created by|authored by|personal website)\b(?![=])|个人主页|联系方式|作者)'
    r'(?:[^\n<>]|<(?:ANON_EMAIL_[1-9]\d*|x{6,}|[^<>\s]+@[^<>\s]+)>){0,80}?(?:<a\b[^>\n]*href=[\"\']|<)?https?://(?!(?:www\.)?(?:github|gitlab)\.com/[\w.-]+/[\w.-]+)[\w.-]+\.[a-z]{2,}')
_ATTRIBUTED = re.compile(r'(?i)\b(?:author|contact|thanks|credit|maintainer|written by|copyright)\b'
                         r'[^\n]{0,100}(?<![\w}$])@(?!ANON_USER_[1-9]\d*\b)[\w-]+')
_BARE_AT_PROSE_WORDS = frozenset("""
found available hosted located contacted documented records published running served
deployed listed stored defined maintained built created seen read view shown described
explained detailed reported discussed tracked filed submitted released downloaded
installed fetched mirrored archived licensed educator instructor developer engineer
researcher professor student speaker working works live online here more info docs
documentation guide spec source code repo repository website homepage page pages
portal blog forum wiki issues bugs help support security license licenses terms policy
copyright packages registry mirror mirrors server endpoint api sdk cli app tool project
library framework module plugin theme demo example examples sample samples test tests
benchmark benchmarks report reports stats status dashboard metrics logs trace traces
file files image images video videos audio data dataset datasets model models paper
papers article articles book books course courses talk talks slides notes changelog
releases downloads updates news announcement announcements community chat channel group
list mailing archives check look visit go browse explore search find get try use start
join follow subscribe register signup login sign feed feeds apt deb rpm ppa cdn
""".split())
_BARE_AT_CONTACT_RE = re.compile(
    r'(?i)([\w.+-]+)[ \t]+at[ \t]+([\w.-]+\.(?:com|org|net|edu|io|cn))'
)
_COMMENT_ACCOUNT = re.compile(r'(?m)^[+ -]?[ \t]*(?:#|//|/\*|\* |-- |<!--)[ \t]*@[\w-]+[^\n]*')
_TEMPLATE_DECORATOR = re.compile(
    r'(?m)^([+-][ \t]+# )@(?:app\.template_|bp\.add_template_)(?:filter|test|global)'
    r'\n\1def [A-Za-z_]\w*\(\):$')
_DOC_REFERENCE = re.compile(
    r'(?m)(?:created by recording rules\]\(|author\. More info: )'
    r'(?P<url>https://(?P<site>[a-z0-9-]+)\.[a-z]{2,}/docs/[-a-z0-9_/]+#[-a-z0-9_]+)(?=\)\.?$|",?$)')
_PROJECT_SITE = re.compile(r'site at ((?:[a-z0-9-]+\.){2,}[a-z]{2,})(?= )')
_BOT_ATTRIBUTION = re.compile(
    r'(?i)(?:written|created|authored)[ \t]+by[ \t]+'
    r'\[(?P<label>[A-Za-z0-9_ .:-]{1,60}(?:\[bot\]|\b(?:bot|ci|action|agent)\b)[A-Za-z0-9_ .:-]{0,30}'
    r'|(?P<vendor>[\w-]+) (?P<tool>(?:bug|review|code|build)bot))\]'
    r'\((?P<url>https?://(?!(?:www\.)?(?:twitter\.com|x\.com|t\.me|linkedin\.com)\b)'
    r'[a-z0-9-]+(?:\.[a-z0-9-]+)+(?:/[^\s()<>]*)?)\)'
)
_MANIFEST_AUTHOR_STR = re.compile(
    r'author"[ \t]*:[ \t]*"(?P<holder>[^"<>()\n]{1,60}?)'
    r'[ \t]+<(?:ANON_EMAIL_[1-9]\d*|x{6,})>'
    r'[ \t]+\((?P<url>https?://(?:www\.)?(?P<host>[a-z0-9-]+(?:\.[a-z0-9-]+)+)/?)\)"'
)
_ORG_HOLDER_RE = re.compile(
    r'(?i)\b(?:inc|ltd|llc|corp|gmbh|foundation|technologies|technology|labs|studio|'
    r'team|project|contributors|company|organization|organisation|systems|software)\b|'
    r'公司|团队|基金会|社区'
)
_MULTI_PART_SLD = frozenset({'co', 'com', 'org', 'net', 'gov', 'edu', 'ac'})


def _norm_slug(value: str) -> str:
    return re.sub(r'[^a-z0-9]+', '', value.lower())


def _registrable_label(host: str) -> str:
    labels = [p for p in host.lower().split('.') if p]
    if len(labels) >= 3 and labels[-2] in _MULTI_PART_SLD and len(labels[-1]) == 2:
        return labels[-3]
    return labels[-2] if len(labels) >= 2 else (labels[0] if labels else '')


def _manifest_org_author_ok(text: str, start: int, prefix: str, project: str) -> bool:
    if not prefix.rstrip(' \t').endswith('"'):
        return False
    m = _MANIFEST_AUTHOR_STR.match(text, start)
    if not m or _CONTACT.search(m['url']):
        return False
    host = m['host'].lower()
    labels = host.split('.')
    expected = 3 if labels[-2] in _MULTI_PART_SLD and len(labels[-1]) == 2 else 2
    if len(labels) != expected:
        return False
    if re.search(r'(?:^|\.)(?:github|gitlab|twitter|x|linkedin)\.com$|^t\.me$', host):
        return False
    holder = m['holder'].strip()
    if not holder or _is_person_name(holder):
        return False
    owner, _, repo = project.lower().partition('/')
    owner_slug, repo_slug = _norm_slug(owner), _norm_slug(repo)
    holder_slug = _norm_slug(holder)
    site_slug = _norm_slug(_registrable_label(host))
    if not site_slug or site_slug not in {owner_slug, repo_slug}:
        return False
    if _ORG_HOLDER_RE.search(holder):
        return True
    # Project/product name in a non-eponymous repository (e.g., "Payload" in payloadcms/payload).
    return bool(repo_slug and owner_slug != repo_slug and holder_slug == repo_slug)


def _generated_file(path, content):
    """Distinguish editing instructions about other files from generator headers."""
    for hit in _GENERATED.finditer(content[:8192]):
        if path.lower().endswith('.md') and hit[0].strip(' \t\r\n/*#!-').lower() == 'do not edit':
            tail = content[hit.end():].partition('\n')[0]
            if re.match(r' [\w -]+ [Mm]arkdown files directly\.', tail):
                continue
            target = re.match(r' or recreate \x60([\w./-]+\.md)\x60\.', tail)
            if target and PurePosixPath(target[1]).name.lower() != PurePosixPath(path).name.lower():
                continue
        return True
    return False


def _restricted_content(text):
    lowered = text.lower()
    if not any(h in lowered for h in _RESTRICTION_HINTS):
        return False
    for hit in _RESTRICTION.finditer(text):
        # A private API argument and an HTTP status annotation describe the
        # interface, not the terms for using the source. Inspect other hits too.
        start = text.rfind('\n', 0, hit.start()) + 1
        end = text.find('\n', hit.end())
        line = text[start:end if end != -1 else len(text)]
        if hit[0].lower() == 'confidential':
            # Confirm technical meaning locally. Unknown confidentiality notices
            # retain review rather than relying on an ever-growing list of
            # company/label spellings to recognize actual source restrictions.
            restrictive = re.search(
                r'(?i)\b(?:copyright|proprietary|source\s+code|this\s+(?:source|code|software|file)|'
                r'information\s+of|internal\s+(?:use\s+)?only|not\s+for\s+(?:re)?distribution|'
                r'do\s+not\s+(?:re)?distribute)\b', line)
            technology = (
                re.search(r'(?i)\bconfidential\s+computing\b', line)
                or (re.search(r'(?i)\bconfidential\s+clients?\b', line)
                    and re.search(r'(?i)\boauth|openid|client\s+authentication\b', line))
                or re.search(r'(?i)\b(?:mark|label|flag|classify)\b[^.\n]{0,60}'
                             r'\b(?:documents?|data|records?)\b[^.\n]{0,35}\bas\s+confidential\b', line)
                or re.fullmatch(r'\s*confidential\s*=\s*(?:request\.[A-Za-z_]\w*\(\)|true|false|True|False);?\s*', line)
            )
            if technology and not restrictive:
                continue
        if re.fullmatch(r'[+-]?[ \t]*:param _\w+: Do not use\. For internal use only\.(?: Use)?', line):
            continue
        if re.fullmatch(r'[+-]?[ \t]*[1-5]\d\d: "[A-Za-z ]+",\s*# proprietary MS extension', line):
            continue
        if (hit[0].lower() == 'proprietary'
                and re.match(r'proprietary (?:DNS |(?:[A-Z][a-z]+(?:-[A-Z][a-z]+)? )?'
                             r'[A-Z][A-Z0-9-]{1,15}(?: \([A-Z][A-Z0-9-]{1,15}\))? )?record types?\b',
                             text[hit.start():end if end != -1 else len(text)])
                and re.search(r'(?i)\b(?:DNS|CNAME|ALIAS|ANAME|RRtypes?)\b', line)
                and not re.search(r'(?i)\b(?:licen[cs]e|terms|copyright|confidential|'
                                  r'not for|only|must|shall|restrict\w*|redistribut\w*|permission)\b', line)):
            continue
        # A documented application of capture protection, not a distribution condition.
        if (hit[0] == 'Confidential' and text.startswith(' documents\n', hit.end())
                and re.search(r'\*\*Use cases:\*\*\n\n(?:- [\w -]+\n){1,8}- $',
                              text[max(0, hit.start()-300):hit.start()])
                and 'screen capture' in text[max(0, hit.start()-2000):hit.start()].lower()):
            continue
        return True
    return False



_SUPPORT_LINK = re.compile(r'\[contact (?P<brand>[A-Za-z0-9][A-Za-z0-9 -]{0,60}) support\]'
                           r'\((?P<url>https://[^\s()<>]+)\)', re.I)


def _organization_support_link(line, offset, project, owner_type):
    if (owner_type != 'Organization' or _CREDIT.search(line)
            or re.search(r'(?i)\b(?:employee|staff|personal|person)\b', line)
            or find_pii_candidates(line) or '@' in line or 'ANON_EMAIL_' in line
            or len(re.findall(r'https?://', line)) != 1):
        return False
    link = _SUPPORT_LINK.search(line)
    if not link or link.start() + 1 < offset:
        return False
    owner = _norm_slug(project.split('/')[0])
    if any(_norm_slug(name) != owner and _is_person_name(name) for name in re.findall(
            r'\b[A-Z][a-z]+(?: [A-Z][a-z]+){1,2}\b', line[:link.start()] + line[link.end():])):
        return False
    try:
        url = urlsplit(link['url'])
        host = (url.hostname or '').lower()
    except ValueError:
        return False
    labels = host.split('.')
    root_labels = 3 if len(labels) > 2 and labels[-2] in _MULTI_PART_SLD and len(labels[-1]) == 2 else 2
    prefix = labels[:-root_labels]
    return bool(owner and _norm_slug(link['brand']) == owner and _norm_slug(_registrable_label(host)) == owner
                and prefix in ([], ['www'], ['support'], ['help'])
                and not re.search(r'(?:^|\.)(?:github|gitlab|twitter|x|linkedin)\.com$|^t\.me$', host)
                and url.netloc.lower() == host
                and not (url.username or url.password or url.query or url.fragment)
                and re.fullmatch(r'/(?:support|help)(?:/s)?/?', url.path))


def _technical_host_contact(text, hit, prefix, line):
    """Recognize one shell status hit, corroborated by the next fetch command."""
    status = re.fullmatch(
        r'(?P<action>reindex|index|publish|download|upload|fetch|install|resolve|deploy) at '
        r'(?P<host>[a-z0-9-]+(?:\.[a-z0-9-]+)+)', hit[0], re.I)
    if (not status or _CREDIT.search(line) or re.search(
            r'(?i)\b(?:contact|personal|e[- ]?mail|mail)\b|联系|署名|作者|邮箱|邮件', line)
            or not re.fullmatch(
                r'[+ -]?[ \t]*(?:echo|printf)[ \t]+["\'](?:[A-Za-z][A-Za-z -]*[ \t]+)?'
                r'(?:modules?|packages?|artifacts?|registry|cache|index)[ \t]+', prefix)
            or text[hit.end():hit.end() + 1] not in ('"', "'")):
        return False
    end = text.find('\n', hit.end())
    if end == -1:
        return False
    next_end = text.find('\n', end + 1)
    command = text[end + 1:next_end if next_end != -1 else len(text)]
    if not re.match(r'[+ -]?[ \t]*(?:curl|wget)\b', command):
        return False
    try:
        words = shlex.shlex(re.sub(r'^[+ -]?[ \t]*', '', command), posix=True, punctuation_chars=';&|')
        words.whitespace_split = True
        for word in words:
            if word in (';', '&&', '||', '|', '&'):
                break
            if word.startswith('https://' + status['host'].lower() + '/'):
                return True
    except ValueError:
        pass
    return False


def _organization_attribution_link(text, start, project, owner_type):
    """Bounded organization roles with a matching root site and fixed evidence."""
    end = text.find('\n', start)
    line = text[text.rfind('\n', 0, start) + 1:end if end >= 0 else len(text)]
    prefix = line[:start - (text.rfind('\n', 0, start) + 1)]
    hit = next((m for m in _URL_TOKEN.finditer(line) if m.end() > len(prefix)), None)
    if not hit:
        return False
    try:
        url = urlsplit(hit[0].rstrip(')>.,'))
    except ValueError:
        return False
    host = (url.hostname or '').lower()
    if (url.path not in ('', '/', '/contact', '/contact/', '/support', '/support/')
            or url.query or url.fragment or url.username or url.password):
        return False
    root = _norm_slug(_registrable_label(host))
    owner = _norm_slug(project.split('/')[0])
    if (owner_type == 'Organization' and root == owner and url.path.rstrip('/') in {'/contact', '/support'}
            and re.search(r'(?i)\bcontact(?: details)?\b', line[:hit.start()])
            and not re.search(r'(?i)\b(?:personal|employee|staff|my|me)\b', line)):
        return True
    role = re.search(r'(?i)\b(?:maintainer|author)["\']?\s*[:：]\s*["\']?'
                     r'(?P<holder>[A-Za-z][A-Za-z .-]{1,70}?)[ \t]+<?$', line[:hit.start()])
    if role and owner_type == 'Organization' and _ORG_HOLDER_RE.search(role['holder']):
        words = role['holder'].strip().split()
        base = _norm_slug(' '.join(w for w in words if not _ORG_HOLDER_RE.fullmatch(w)
                                   and w.lower() not in {'working', 'group'}))
        identity_evidence = (base == owner or root == owner
                             or re.search(r'(?im)^[^\n]*\bcopyright\b[^\n]*\b'
                                          + re.escape(role['holder'].strip()) + r'\b', text))
        return bool(identity_evidence and base and root in {base, base + words[-1][0].lower()})
    branded = re.search(r'(?i)\b(?:created|written|authored) by[ \t]+\[(?P<brand>[A-Za-z][A-Za-z0-9-]+)\]\($', line[:hit.start()])
    if branded and owner_type == 'Organization' and _norm_slug(branded['brand']) == root:
        return bool(re.search(r'(?im)^[^\n]*\bcopyright\b[^\n]*\b' + re.escape(branded['brand']) + r'\b', text))
    return False


_TRACKER_QUEUE = re.compile(
    r'\s*\.\. _"(?i:waiting for|awaiting|needs?)(?: the)? (?i:author|maintainer)(?: response| feedback)?" '
    r'(?:queue|status):[ \t]+https://(?:code|issues|bugs|tracker)\.(?P<site>[a-z0-9-]+)\.[a-z]{2,}'
    r'/(?:query|issues?)/?\?(?P<query>[a-zA-Z0-9_+=&.-]+)\s*')
_MASKED_ORG_SITE = re.compile(
    r'(?i:written by|authored by|created by)[ \t]+ANON_USER_[1-9]\d*,[ \t]+'
    r'\[(?P<brand>[A-Za-z][A-Za-z0-9-]{2,})[ \t]+'
    r'(?i:Consultants|Consulting|Technologies|Foundation|Software|Systems|Labs|Corp|Inc|LLC|Ltd)\.?\]'
    r'\(https://(?:www\.)?(?P<site>[a-z0-9-]+)\.(?:com|org|net|io|edu)/?\)')


def _technical_credit_link(line, offset, project):
    """Recognize just the matched queue target or an anonymized corporate byline."""
    if '@' in line or find_pii_candidates(line):
        return False
    queue = _TRACKER_QUEUE.fullmatch(line)
    if queue:
        # Only filter parameters, never a user/account query or a profile route.
        return (any(len(part) >= 3 and queue['site'].startswith(part) for part in project.lower().split('/'))
                and all(field in {'desc=1', 'desc=0'} or field.split('=', 1)[0] in {
                    'status', 'stage', 'has_patch', 'needs_better_patch', 'needs_docs', 'needs_tests',
                    'component', 'order', 'group', 'or', 'resolution', 'type', 'priority', 'milestone'}
                        for field in queue['query'].split('&')))
    org = _MASKED_ORG_SITE.match(line, offset)
    if not org or re.search(r'(?i)\b(?:personal|my|his|her|their|author[’\x27]s)\s+'
                            r'(?:home\s?page|web\s?site|site|blog|profile|portfolio)\b|个人(?:网站|主页|博客)', line):
        return False
    brand = _norm_slug(org['brand'])
    if not re.fullmatch(re.escape(brand) + r'(?:-?(?:tools|optimization|technologies|consultants|consulting|'
                        r'foundation|software|systems|labs|corp|inc|llc|ltd))?', org['site']):
        return False
    # A later personal site must not inherit this exemption. Allow a separate
    # publication citation only when it points directly to a document.
    for link in _URL_TOKEN.finditer(line, org.end()):
        if not re.fullmatch(r'https://[a-z0-9.-]+/[A-Za-z0-9_./%-]+\.pdf', link[0].rstrip(').,')):
            return False
    return org['site'] not in {'github', 'gitlab', 'twitter', 'linkedin', 'facebook', 'instagram', 'telegram'}


def _text_contact(text, project, *, owner_type=None):
    """Require supporting syntax in the final body. Metadata stays on the stricter check."""
    # Inspect full social destinations independently from role-word regexes.
    # This includes regional profile hosts, mixed query targets and bare URLs.
    for link in _URL_TOKEN.finditer(text):
        try:
            host = (urlsplit(link[0]).hostname or '').lower().removeprefix('www.')
        except ValueError:
            continue
        if (host in {'twitter.com', 'mobile.twitter.com', 'x.com', 't.me', 'telegram.me', 'linkedin.com'}
                or re.fullmatch(r'[a-z]{2}\.linkedin\.com', host)) and not social_url_safe(link[0]):
            return True
    for hit in _CONTACT.finditer(text):
        start = hit.start()
        prefix = text[text.rfind('\n', 0, start) + 1:start]
        end = text.find('\n', hit.end())
        line = prefix + text[start:end if end != -1 else len(text)]
        # Match the complete URL at this hit, never a nearby URL from another
        # HTML attribute or link. Profiles and follow targets remain blocking
        # until the actual account segment has an explicit anonymous alias.
        link = next((m for m in _URL_TOKEN.finditer(text, start, end if end != -1 else len(text))
                     if m.start() <= hit.end()), None)
        if link and social_url_safe(link[0]):
            continue
        if link:
            destination = link[0].rstrip(').,;]')
            # A raw file locator is technical provenance, including a template
            # generator's Created-by footer. A single-segment profile is not.
            if (re.fullmatch(r'https?://raw\.githubusercontent\.com/[\w.-]+/[\w.-]+/[^/\s]+/.+', destination)
                    and re.search(r'(?i)\bcreated by[ \t]+$', prefix + text[start:link.start()])):
                continue
            # Uncomputed object fields are code expressions rather than contact
            # values; another concrete URL on the same line still gets its turn.
            if (re.fullmatch(r'https?://github\.com/\$\{author\.github\}', destination)
                    and re.search(r'\$\{author\.name\}', line)
                    and re.search(r'author\.github[ \t]*\?', line)):
                continue
        if (_organization_attribution_link(text, start, project, owner_type)
                or (link and _technical_credit_link(line, len(prefix), project))):
            continue
        if re.fullmatch(r'author\.(?:name|github)\b[^<>]*<a href=[\"\']https?://github\.com/\$\{author\.github\}', hit[0]):
            continue
        if _technical_host_contact(text, hit, prefix, line):
            continue
        bare_at = _BARE_AT_CONTACT_RE.fullmatch(hit[0])
        if bare_at and not re.search(r'(?i)\b(?:contact|e-?mail|mail)\s*[:：]', prefix):
            word, host = bare_at[1].lower(), bare_at[2].lower()
            # Inline reST labels can wrap before the explicit target.
            # Verify the link and its host, not just the word before "at".
            if (word in {'overview', 'documentation', 'reference', 'guide', 'faq'}
                    and prefix.endswith('`') and not _CREDIT.search(prefix)
                    and not re.search(r'(?i)\b(?:contact|mail|e-mail|personal)\b', prefix)
                    and re.match(r'[ \t]*(?:\n[ \t]*)?<https?://(?:www\.)?' + re.escape(host)
                                 + r'/[A-Za-z0-9_./#-]*>`_{1,2}(?!\w)', text[hit.end():hit.end() + 512], re.I)):
                continue
            if (host.startswith('_') or text[hit.end():hit.end() + 1] == '/'
                    or word in _BARE_AT_PROSE_WORDS
                    or (word.lstrip('_') in _BARE_AT_PROSE_WORDS
                        and re.fullmatch(r'[ \t]*\.\. [ \t]*', prefix)
                        and re.match(r':[ \t]+https?://(?:www\.)?' + re.escape(host) + r'(?=/|$)',
                                     line[len(prefix) + len(hit[0]):], re.I))):
                continue
        if link:
            dest_clean = link[0].rstrip(').,;]')
            try:
                parsed_dest = urlsplit(dest_clean)
                dest_host = (parsed_dest.hostname or '').lower().removeprefix('www.')
            except ValueError:
                parsed_dest, dest_host = None, ''
            if (parsed_dest and dest_host
                    and dest_host not in {'twitter.com', 'mobile.twitter.com', 'x.com', 't.me', 'telegram.me', 'linkedin.com'}
                    and not re.fullmatch(r'[a-z]{2}\.linkedin\.com', dest_host)
                    and not (parsed_dest.username or parsed_dest.password or parsed_dest.query)):
                dest_path = parsed_dest.path.rstrip('/').lower()
                # Non-personal security vulnerability disclosure endpoints (e.g. Tidelift security contact).
                if (dest_path in {'/security', '/.well-known/security.txt', '/security/advisories', '/security-policy'}
                        and '@' not in line and not find_pii_candidates(line)
                        and not any(_is_person_name(n) for n in re.findall(r'\b[A-Z][a-z]+(?: [A-Z][a-z]+){1,2}\b', line))):
                    continue
                # Team/organization product root homepage (e.g. "created by the team behind [Next.js](https://nextjs.org)").
                if (dest_path == ''
                        and '@' not in line and not find_pii_candidates(line)
                        and re.search(
                            r'(?i)\b(?:created|built|maintained|developed|made|sponsored|backed)\s+by\s+'
                            r'(?:the\s+)?(?:team|maintainers|developers|folks|engineers|organization|company|community)\b',
                            line[:link.start() - (start - len(prefix))],
                        )
                        and not any(_is_person_name(n) for n in re.findall(
                            r'\b[A-Z][a-z]+(?: [A-Z][a-z]+){1,2}\b',
                            line[:link.start() - (start - len(prefix))],
                        ))):
                    continue
        if _organization_support_link(line, len(prefix), project, owner_type):
            continue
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
        bot = _BOT_ATTRIBUTION.match(text, start)
        if (bot and not _CONTACT.search(bot['url'])
                and not re.search(r'/(?:~|@|users?/|u/|in/|profiles?/)', bot['url'], re.I)):
            if bot['vendor']:
                # A title-cased product label requires independent URL evidence.
                host = bot['url'].split('/')[2]
                if (_registrable_label(host) == bot['vendor'].lower()
                        and bot['tool'].lower() in bot['url'].lower().split('/', 3)[-1]):
                    continue
            elif not _is_person_name(bot['label']):
                continue
        if _manifest_org_author_ok(text, start, prefix, project):
            continue
        return True
    return False


_PLACEHOLDER_KEY_BODY = re.compile(
    r'(?is)^[\s\\n"\'`+,]*(?:\.{2,}|<[^>\n]{1,64}>|redacted|placeholder|example(?:[_ -]?key)?|'
    r'your[_ -]?(?:private[_ -]?)?key(?:[_ -]?here)?|secret[_ -]?key|x{8,})[\s\\n"\'`+,]*$'
)


_NON_PEM_CODE_RE = re.compile(r'(?:\b(?:def|func|function|class|return|import|const|let|var|if|for|while)\s|[;{}])')


def _private_key_block(text):
    labels = {}
    for marker in _KEY_MARKER.finditer(text):
        if marker[1] == 'BEGIN':
            labels[marker[2]] = marker.end()
        elif marker[2] in labels:
            body = text[labels[marker[2]]:marker.start()]
            labels.pop(marker[2], None)
            # A key body already masked to equal-length x's has no secret material left.
            stripped = re.sub(r'[\s\\n]+', '', body)
            if not stripped or re.fullmatch(r'x{8,}', stripped):
                continue
            if _PLACEHOLDER_KEY_BODY.fullmatch(body):
                continue
            # Two separate parser string constants spanning regular code are not a key block.
            if _NON_PEM_CODE_RE.search(body) and not re.search(r'[A-Za-z0-9+/]{40,}={0,2}', body):
                continue
            b64_chars = re.sub(r'[^A-Za-z0-9+/=]', '', body)
            if len(b64_chars) < 40:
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
    for filename in sources:
        file = PurePosixPath(filename)
        if file.parent != part.parent or file.suffix not in ('.h', '.hpp'):
            continue
        header = sources[filename]
        decls = re.findall(r'(?m)^\s*(?:struct|class) +(\w+) *: *public +(\w+) *\{', header)
        for symbol, base in decls:
            if symbol.endswith('_' + part.stem):
                prefix = symbol[:-len(part.stem)]
                if all((prefix + name, base) in decls for name in names):
                    return True
    return False


def _external_comment(path, body, sources=None, *, project=None):
    language = language_for(path)
    if (not language or language in DOCUMENTS
            or not (_ORIGIN.search(body) or _DATA_ORIGIN.search(body) or _COPIED_SYMBOL.search(body))):
        return False
    # A string literal can quote these phrases without asserting the origin of this source.
    _, regions, _ = context_scan(body, language, include_masked=False)
    for r in regions:
        start, end = r['start_offset'], r['end_offset']
        if r['kind'] != 'comment':
            continue
        comment = body[start:end]
        # An explicit test-data origin plus a foreign repository file is more
        # than a reference link. Adjacent comment lines form one assertion.
        if any(match['repo'].lower() != (project or '').lower()
               for match in _DATA_ORIGIN.finditer(comment)):
            return True
        # A copied method of an imported Rust type has a separate source
        # even when another component in this repository has a complete grant.
        if path.endswith('.rs'):
            source = (sources or {}).get(path, body)
            for symbol in _COPIED_SYMBOL.findall(comment):
                if re.search(r'(?m)^\s*use (?!crate::|self::|super::)\w+::[^;\n]*\b'
                             + re.escape(symbol) + r'\b', source):
                    return True
        if not _ORIGIN.search(comment):
            continue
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


def _residual_mentions(text, note, project, documents, data=None):
    # Check the actual final prose, not the unredacted original or the surrounding code fence.
    spans = note.get('document_spans', [])
    if len(spans) != len(documents):
        return True
    if note.get('unresolved_identity_reviews'):
        return True
    mentions, cursor = Mentions(project), 0
    if data is not None:
        mentions.learn_sources(data)
    # Review hunks and full patches are actual final-body material too. A
    # historical unresolved marker cannot substitute for scanning these spans.
    patch_spans = note.get('patch_spans', [])
    patch_paths = note.get('patch_source_paths', [None] * len(patch_spans))
    if len(patch_paths) != len(patch_spans):
        return True
    for (begin, end), source_path in zip(patch_spans, patch_paths):
        if not 0 <= begin < end <= len(text):
            return True
        body = text[begin:end]
        headers = list(re.finditer(r'(?m)^diff --git a/(.+) b/(.+)$', body))
        if headers:
            pieces = [(header[2], body[header.start():headers[i+1].start() if i+1 < len(headers) else len(body)])
                      for i, header in enumerate(headers)]
        else:
            path = source_path or ''
            if not path and data is not None:
                paths = {p['path'] for c in data.get('commits', []) for p in c['patches']}
                if len(paths) == 1:
                    path = next(iter(paths))
            pieces = [(path, body)]
        for path, fragment in pieces:
            # A prior anonymizer can consume a diff prefix as part of a contact.
            # Keep hunk headers; classify every other surviving line independently.
            probe = '\n'.join(line if line[:1] in '+- ' or line.startswith(('@@', 'diff '))
                              else '+' + line for line in fragment.splitlines())
            if mentions.patch(path, probe) != probe or mentions.review_required:
                return True
    code_spans = note.get('code_spans', [])
    code_paths = note.get('code_source_paths', [None] * len(code_spans))
    if len(code_paths) != len(code_spans):
        return True
    for match in _COMMENT_ACCOUNT.finditer(text):
        if (any(begin <= match.start() < end for begin, end, _ in code_spans)
                or any(begin <= match.start() < end for begin, end in chain(spans, patch_spans))):
            continue
        # A commented Python example must include its function on the same diff side.
        if _TEMPLATE_DECORATOR.match(text, match.start()):
            continue
        line = match[0]
        # A fenced GraphQL file may have no recognized source language,
        # so its comments reach this fallback without the file's lexer.
        pragma = re.fullmatch(r'[ \t]*#[ \t]*@((?:no)?(?:prettier|format))[ \t]*', line)
        if (pragma and pragma[1] not in mentions.participants
                and re.search(r'(?m)^`{3,}(?:graphql|gql)[ \t]*\n\Z',
                              text[max(0, match.start() - 80):match.start()])
                and re.match(r'\s*(?:query|mutation|subscription)\s+\w+\s*[({]',
                             text[match.end():match.end() + 256])):
            continue
        if mentions.document(line) != line or mentions.review_required:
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
    for (begin, end, language), path in zip(code_spans, code_paths):
        if not 0 <= begin < end <= len(text):
            return True
        body = text[begin:end]
        if (mentions.code(body, language, path=path) != body or mentions.review_required
                or find_residual_author_names(body, code_language=language)):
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


_GRANT_PHRASE_RE = re.compile(
    r'(?i)\b(?:permission is hereby granted|permission to use, copy|redistribution and use in source)\b'
)
_SINGLE_STYLE_COMMENT_RE = re.compile(
    r'(?ms)^[ \t]*/\*.*?\*/|(?:^[ \t]*//[^\n]*(?:\n|$))+|(?:^[ \t]*#(?!!?\[)[^\n]*(?:\n|$))+'
)
_HEADER_BRIDGED_COMMENT_RE = re.compile(
    r'(?ms)^(?:(?:[ \t]*//[^\n]*(?:\n|$)|[ \t]*\n(?=[ \t]*//))+|'
    r'(?:[ \t]*#(?!!?\[)[^\n]*(?:\n|$)|[ \t]*\n(?=[ \t]*#(?!!?\[)))+)'
)


def _grant_comment(body):
    """One complete, bounded grant in a file. Retain the rest for independent checks."""
    for match in _SINGLE_STYLE_COMMENT_RE.finditer(body):
        comment = match[0]
        if not _GRANT_PHRASE_RE.search(comment):
            continue
        # Some shell comment runs have multiple sections separated by horizontal rules.
        for block in re.split(r'(?m)^[ \t]*(?:#|//)[ \t]*-{8,}[ \t]*$', comment):
            if re.search(r'(?i)\bcopyright\b', block) and _GRANT_PHRASE_RE.search(block):
                return block.strip('\n')
    # Fallback for paragraph-spaced file-header license comments (e.g. blank lines between
    # copyright and MIT permission paragraphs in Rust/Go/C++ headers).
    header_match = _HEADER_BRIDGED_COMMENT_RE.match(body)
    if header_match:
        header = header_match[0].strip('\n')
        if re.search(r'(?i)\bcopyright\b', header) and _GRANT_PHRASE_RE.search(header):
            return header


def _known_reference_without_grant(path, body, family):
    """This known MIT URL is a reference; scanning the entire code cannot grant it."""
    language = language_for(path)
    if not language or language in DOCUMENTS:
        return False
    lines = list(_active_lines(body, path=path))
    reference = re.compile(r'(?i)^Distributed under the MIT License '
                           r'\(https?://opensource\.org/licenses/MIT/?\)\.?$')
    if not any(reference.fullmatch(line) for line in lines):
        return False
    # Every other declaration, including unknown SPDX/custom terms, still goes
    # through the existing scanner path. This never clears the original conflict.
    remaining = '\n'.join(line for line in lines if not reference.fullmatch(line))
    findings = _license_findings(None, remaining, family)
    return not findings['conflict'] and not findings['prohibited']


def _notice_retained(block, text, path):
    if block in text:
        return True
    from .cleaning import clean_text
    block = clean_text(block).rstrip('\n')
    if block in text:
        return True
    # Use the same contact masks as the delivered code. Alias numbers are
    # local to a sample; do not discard names, years or any operative terms.
    masked = anonymize(block, language_for(path), equal_length=True)[0]
    if masked in text:
        return True
    aliases = anonymize(block, language_for(path))[0]
    if aliases == block:
        return False
    number = re.compile(r'\b(ANON_[A-Z_]+)_\d+\b')
    return number.sub(r'\1', aliases) in number.sub(r'\1', text)


def _root_declaration(body):
    # Only a complete, explicit licensing statement can select an alternative.
    # A title, a repository hint or a reference inside another grant cannot.
    match = re.fullmatch(r'(?i)(?:SPDX-License-Identifier:\s*|licen[cs]e\s*:\s*|'
                         r'licensed under (?:the )?)([^\n]+)', body.strip())
    if match:
        return evaluate_spdx(canonical_spdx(match[1]))
    if '\n' not in body.strip() and re.fullmatch(r'[\w.()+\- \t]+', body.strip()) and re.search(
            r'\s(?:AND|OR)\s', body, re.I):
        return evaluate_spdx(body)


def _prohibited_terms(body, declaration):
    # A blocked alternative plus an unknown one still needs evidence.
    if declaration and declaration['all_ids']:
        return declaration['status'] == 'block'
    return bool(PROHIBITED_LICENSE_NAME.search(body))


def _short_str(value, limit=120):
    text = str(value)
    return text if len(text) <= limit else text[:limit - 3] + '...'


def _diagnostic_path(path):
    """A diagnostic never needs a private path to identify its failure class."""
    return '[private_path]' if find_pii_candidates(path) else _short_str(path)


class _RepoSources(Mapping):
    """Preserve source insertion order while reading only the requested file."""
    def __init__(self, files):
        self.entries = {f['path']: (False, f) for f in files}

    def __len__(self):
        return len(self.entries)

    def __iter__(self):
        return iter(self.entries)

    def __contains__(self, path):
        return path in self.entries

    def __getitem__(self, path):
        literal, value = self.entries[path]
        return value if literal else value['text']

    def __setitem__(self, path, value):
        self.entries[path] = True, value


class _RepoPayloads:
    """Reiterable original payloads; approval membership is frozen at construction."""
    def __init__(self, files, approved, extras):
        self.files = [f for f in files if f['path'] not in approved or approved[f['path']] != f['text']]
        self.extras = extras

    def __iter__(self):
        for f in self.files:
            yield f['path'], f['text']
        yield from self.extras

    def __getitem__(self, index):
        if index < len(self.files):
            f = self.files[index]
            return f['path'], f['text']
        return self.extras[index - len(self.files)]


def assess(row, text, rights, note, raw, *, parsed=None, scancode_runner=None, scancode_cache=None,
           scan_window=None):
    """Assess one cleaned original. The caller verifies body identity and global duplication."""
    reasons = []
    diag_conflict_paths = []
    diag_origin_items = []
    diag_generated_items = []
    apache_attribution = None
    data = parsed if parsed is not None else json.loads(raw)
    stream_repo = row.get('kind') == 'repo'
    included = {part['path'] for part in note['assembly']['parts'] if part['role'] in ('file', 'post-file')}
    files = [f for f in data['files'] if f['path'] in included]
    from .repo_policy import grouped
    from .engineering import documentation_only_pr, repository_evidence
    engineering = None
    if data.get('kind') == 'repo':
        observed = repository_evidence(files)
        if grouped() or observed['reason'] == 'non_engineering_learning_collection':
            engineering = observed
            if not engineering['passed']:
                reasons.append(engineering['reason'])
    elif grouped() and documentation_only_pr(data):
        reasons.append('documentation_only_pr')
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
    approved, additional, scope_diagnostics = {}, {}, []
    try:
        proof = checked_boundary(row, rights)
        # Pinned GRANTS shortcuts apply only when the candidate's fixed-commit root
        # matches that pinned root path and blob. Earlier/later commits of the same repo
        # (e.g. LICENSE.rst or older copyright year) fall through to standard fixed-commit checks.
        if grant and (proof.get('license_path') != grant.root or _blob(rights) != grant.blobs.get(grant.root)):
            grant = None
        scope = _scope(row, rights, data, paths, proof, grant, approved, additional, scope_diagnostics)
    except (TypeError, ValueError, KeyError, AttributeError):
        scope = None
        scope_diagnostics.append(dict(reason='malformed_license_evidence'))
    if not scope:
        reasons.append('source_or_license_boundary')
    root_template_family = None if grant and scope == 'root' else _family(rights)
    family = grant.family if grant and scope == 'root' else root_template_family
    if scope == 'root' and {'LICENSE-MIT', 'LICENSE-APACHE'} <= approved.keys():
        family = 'Apache-2.0 OR MIT'
    scancode_info = None
    selected_options, supplemental = [], []
    scan_options = dict(cache_dir=scancode_cache, runner=scancode_runner)
    if scan_window is not None:
        scan_options.update(scan_window=scan_window, project=row['project'])
    rights_text = rights.decode('utf-8-sig', errors='ignore')
    declaration = _root_declaration(rights_text) if not family else None
    if _training_clause(rights_text):
        reasons.append('no_training_clause')
    if declaration and declaration['status'] == 'allow':
        family = declaration['normalized']
        selected_options.extend(declaration['selected'])
    elif _prohibited_terms(rights_text, declaration) or (
            not family and re.fullmatch(r'(?is)\s*(?:copyright[^\n]*\n\s*)*all rights reserved\.?\s*', rights_text)):
        reasons.append('prohibited_license')
    elif _NO_LICENSE.search(rights_text):
        reasons.append('no_license_grant')
    if stream_repo:
        extras = [(path, _patch_body(diff, context=True)) for path, diff in patches]
        extras.extend((path, body) for _, path, body in hunks)
        payloads = _RepoPayloads(files, approved, extras)
    else:
        payloads = [(f['path'], f['text']) for f in files if approved.get(f['path']) != f['text']]
        payloads.extend((path, _patch_body(diff, context=True)) for path, diff in patches)
        payloads.extend((path, body) for _, path, body in hunks)
    review_hunk_lic_paths = sorted({
        _diagnostic_path(path) for _, path, body in hunks
        if license_file(path)
        and not _is_test_fixture_path(path)
        and not _is_standard_notice_body(path, body)
    })[:5]
    if review_hunk_lic_paths:
        reasons.append('additional_license_review')
    private_key_hit = _private_key_block(text)
    if private_key_hit:
        reasons.append('private_key_block')
    sources = _RepoSources(files) if stream_repo else {f['path']: f['text'] for f in files}
    try:
        for manifest in _manifest_evidence(data):
            if manifest['path'] in sources and sources[manifest['path']] != manifest['text']:
                reasons.append('source_or_license_boundary')
            if _no_train_hit(manifest['path'], manifest['text']):
                reasons.append('no_training_clause')
            sources[manifest['path']] = manifest['text']
    except (KeyError, TypeError, ValueError):
        reasons.append('source_or_license_boundary')
    # Check no-training clauses in legal/license/README files (full body),
    # all code comments in source files (_active_lines already skips string literals
    # and examples), and the leading header zone of non-legal documentation files
    # (avoiding false positives on ML framework training guides under docs/).
    # Do not block whole repos/PRs for open-source provenance comments like
    # "adapted/ported/derived from" (per-file vendor/third_party exclusion is in assembly.py).
    for path, body in payloads:
        if _is_legal_or_readme_path(path) or language_for(path) not in DOCUMENTS:
            if _no_train_hit(path, body):
                reasons.append('no_training_clause')
                break
        elif _no_train_hit(path, _header_zone(body)):
            reasons.append('no_training_clause')
            break
    grant_blocks = len(re.findall(rb'(?im)^[ \t]*permission is hereby granted\b', rights))
    if not family and not {'prohibited_license', 'no_license_grant', 'no_training_clause'}.intersection(reasons):
        if rights.strip():
            scancode_info = scan_license(rights, **scan_options)
        if scancode_info and scancode_info['status'] == 'block':
            reasons.append('prohibited_license')
        elif _confirmed_scan_options(scancode_info) and grant_blocks <= 1:
            family = scancode_info['evaluation']['normalized']
            selected_options.extend(scancode_info['evaluation']['selected'])
        else:
            reasons.append('license_unconfirmed')
        if grant_blocks > 1:
            reasons.append('additional_license_review')

    if family:
        selected_options.extend(evaluate_spdx(family)['selected'])

    # An explicit root OR can select one full grant supplied separately.
    # Match the complete template, including identical attribution in every
    # relevant copy. Repeat scope validation to keep missing evidence on hold.
    choice = scancode_info.get('evaluation') if scancode_info else declaration
    if (scope == 'multiple' and not grant and additional and family and choice
            and len(set(choice.get('all_ids', ()))) > 1 and choice['selected'] == [family]
            and len(set(additional.values())) == 1
            and sum('/' not in path for path in additional) == 1
            and all(_GRANT_NAME.fullmatch(PurePosixPath(p).name) for p in additional)):
        body = next(iter(additional.values())).encode()
        blob = _blob(body)
        copies = (f for f in data['licenses'] if f['path'] in additional)
        if (_family(body) == family
                and all(f.get('blob') == blob and f.get('mode') in ('100644', '100755') for f in copies)
                and _scope(row, rights, data, paths, proof, grant, dict(additional)) == 'root'):
            approved.update(additional)
            scope = 'root'
    if scope == 'multiple':
        reasons.append('additional_license_review')
    witness = proof['license_path'] if scope == 'root' else None

    # Also reuse duplicate components within this assessment. Collection may
    # supply a short cross-PR window; independent assessments retry failures.
    component_results = {}

    def component_result(raw_bytes):
        key = sha256(raw_bytes).digest() if stream_repo else raw_bytes
        if key not in component_results:
            component_results[key] = scan_component(raw_bytes, **scan_options)
        return component_results[key]

    def scan_extra(path, body):
        info = component_result(body.encode())
        supplemental.append(dict(path=_diagnostic_path(path), **{k: info[k] for k in (
            'status', 'expression', 'reason', 'sha256', 'matched_grants') if info.get(k) is not None}))
        options = _confirmed_scan_options(info)
        if options:
            supplemental[-1]['selected_options'] = list(options)
            selected_options.extend(options)
        if info['status'] == 'block':
            reasons.append('prohibited_license')
        return info

    # Pre-compute per-payload license findings once so multi-component items
    # can pre-warm independent single-file ScanCode calls in parallel when
    # talking to a shared --scancode-server socket.
    additional_to_scan = []
    # Reuse this item's complete-template matches across paths and the evidence pass.
    additional_templates = {}
    for body in additional.values():
        if body in additional_templates:
            continue
        additional_templates[body] = _family(body.encode())
        if not additional_templates[body]:
            additional_to_scan.append(body.encode())
    payload_plan = []
    payload_to_scan = []
    # A moving web ref is not authorization evidence. Require the complete
    # standard root grant independently in this item's fixed Git file first.
    # With licenses present, _scope already matched its root entry to rights.
    root_link = None
    if scope == 'root' and data.get('licenses') and root_template_family and '/' not in witness:
        if any(f['path'] == witness and f.get('mode') in ('100644', '100755')
               and isinstance(f.get('text'), str) and f['text'].encode() == rights
               and f.get('blob') == _blob(rights) for f in data['files']):
            root_link = (data['project'], data['sha'])
    for payload_index, (path, body) in enumerate(payloads):
        if body.strip() == rights_text.strip() or approved.get(path) == body:
            continue
        language = language_for(path)
        options = dict(prose=language in DOCUMENTS,
                       root_license=witness if '/' not in path and language == 'Markdown' else None,
                       root_link=root_link if '/' not in path and language == 'Markdown' else None)
        no_lic = bool(_NO_LICENSE.search(body) and any(
            _NO_LICENSE.search(line) for line in _active_lines(body, prose=options['prose'], path=path)))
        findings = _license_findings(path, body, family, **options)
        if _is_test_fixture_path(path):
            # Fixture examples may differ from the root grant. Explicitly
            # prohibited declarations still apply to the included object.
            if findings['prohibited']:
                reasons.append('prohibited_license')
            continue
        block = None
        needs_scan = False
        scan_target = None
        if findings['conflict'] and not findings['prohibited']:
            # Fragments, removed lines and partial review hunks cannot prove a grant.
            block = _grant_comment(body) if sources.get(path) == body else None
            if block or not _known_reference_without_grant(path, body, family):
                needs_scan = True
                scan_target = block or body
                if not stream_repo:
                    payload_to_scan.append(scan_target.encode())
        payload_plan.append((path, payload_index if stream_repo else body, options, no_lic, findings, block,
                             needs_scan, block if stream_repo else scan_target))
    if not stream_repo and scancode_runner is None and os.getenv('DATACOLLECT_SCANCODE_SOCKET'):
        try:
            max_workers = max(1, min(8, int(os.getenv('DATACOLLECT_SCANCODE_CONCURRENCY', '2'))))
        except ValueError:
            max_workers = 2
        if max_workers > 1:
            unique_targets = list(dict.fromkeys(additional_to_scan + payload_to_scan))
            if len(unique_targets) > 1:
                with ThreadPoolExecutor(max_workers=min(max_workers, len(unique_targets))) as pool:
                    results = pool.map(lambda raw_bytes: scan_component(raw_bytes, **scan_options), unique_targets)
                    component_results.update(zip(unique_targets, results))

    identified = {}
    apache_attribution_reviews = Counter()
    auto_approved_additional = []
    all_additional_ok = bool(additional)
    license_entries = {e['path']: e for e in data.get('licenses', []) if isinstance(e, dict) and e.get('path')}
    for path, body in additional.items():
        if _training_clause(body):
            reasons.append('no_training_clause')
            all_additional_ok = False
        if _NO_LICENSE.search(body):
            reasons.append('no_license_grant')
            all_additional_ok = False
        if _license_restricted(body):
            reasons.append('restricted_or_prohibited')
            all_additional_ok = False
        extra = _root_declaration(body)
        if _prohibited_terms(body, extra):
            reasons.append('prohibited_license')
            all_additional_ok = False
        entry = license_entries.get(path)
        mode_ok = entry is None or entry.get('mode') in (None, '100644', '100755')
        blob_ok = entry is None or not entry.get('blob') or entry.get('blob') == _blob(body.encode())
        # Recognizing a complete standard grant or whitelisted ScanCode expression
        # with valid file mode/blob and no prohibited/no-training/no-license clauses allows auto-approval.
        if known := additional_templates[body]:
            identified[_diagnostic_path(path)] = dict(expression=known, sha256=sha256(body.encode()).hexdigest())
            selected_options.extend(evaluate_spdx(known)['selected'])
            apache_rel = None
            if known == root_template_family == 'Apache-2.0':
                apache_rel = _apache_attribution_relation(rights_text, body)
                apache_attribution_reviews[apache_rel] += 1
            if (family and allowed_spdx_options([known]) and mode_ok and blob_ok and apache_rel != 'template_or_missing'
                    and not _prohibited_terms(body, extra)
                    and not _training_clause(body)
                    and not _NO_LICENSE.search(body)
                    and not _license_restricted(body)):
                auto_approved_additional.append(path)
            else:
                all_additional_ok = False
        else:
            info = scan_extra(path, body)
            if (_confirmed_scan_options(info) and mode_ok and blob_ok
                    and not _prohibited_terms(body, extra)
                    and not _training_clause(body)
                    and not _NO_LICENSE.search(body)
                    and not _license_restricted(body)):
                auto_approved_additional.append(path)
            else:
                all_additional_ok = False
    scope_only_additional = all(d.get('reason') == 'additional_license_body' for d in scope_diagnostics)
    if (all_additional_ok and auto_approved_additional and scope_only_additional
            and 'additional_license_review' in reasons
            and not {'prohibited_license', 'no_license_grant', 'no_training_clause'}.intersection(reasons)
            and not review_hunk_lic_paths and grant_blocks <= 1
            and scope == 'multiple'):
        approved.update({p: additional[p] for p in auto_approved_additional})
        scope = 'root'
        reasons = [r for r in reasons if r != 'additional_license_review']
    for path in sources:
        if PurePosixPath(path).name == 'Cargo.toml':
            body = sources[path]
            cargo_issue = _cargo_conflict(body, family, selected_options)
            if cargo_issue == 'prohibited':
                reasons.append('prohibited_license')
            if cargo_issue:
                reasons.append('license_conflict')
                short_path = _diagnostic_path(path)
                if len(diag_conflict_paths) < 5 and short_path not in diag_conflict_paths:
                    diag_conflict_paths.append(short_path)
    for path, body, options, no_lic, findings, block, needs_scan, scan_target in payload_plan:
        if stream_repo:
            body = payloads[body][1]
            scan_target = block or body
        if approved.get(path) == body:
            continue
        if no_lic:
            reasons.append('no_license_grant')
        if needs_scan:
            info = scan_extra(path, scan_target)
            if block and _confirmed_scan_options(info) and _notice_retained(block, text, path):
                selected_options.extend(info['evaluation']['selected'])
                findings = _license_findings(path, body.replace(block, '', 1), family, **options)
        if findings['prohibited']:
            reasons.append('prohibited_license')
        if findings['conflict']:
            reasons.append('license_conflict')
            short_path = _diagnostic_path(path)
            if len(diag_conflict_paths) < 5 and short_path not in diag_conflict_paths:
                diag_conflict_paths.append(short_path)
        selected_options.extend(findings['selected'])
    if family:
        if 'license_conflict' not in reasons and 'prohibited_license' not in reasons and family == 'Apache-2.0':
            notices = [f['text'] for f in data.get('licenses', []) if f.get('text')
                       and re.match(r'(?i)^notice(?:[-._]|$)', PurePosixPath(f['path']).name)
                       and (str(PurePosixPath(f['path']).parent) == '.' or any(
                           path.startswith(str(PurePosixPath(f['path']).parent) + '/') for path in paths))]
            attribution = (r'(?im)^[ \t]*(?:[#/*-][ \t]*)*copyright[ \t]+'
                           r'(?![^\n]*[\[{](?:yyyy|name of copyright owner)[\]}])[^\n]*\w')
            root_grant = rights.decode('utf-8-sig').strip()
            # The whitelist requires a verified applicable grant, not creation of
            # a copyright statement absent from the source. Existing statements
            # and NOTICE evidence remain subject to scope, retention and privacy checks.
            apache_attribution = dict(notice_count=len(notices), independent_copyright=any(
                body.strip() != root_grant and re.search(attribution, body)
                for body in chain(notices, (body for _, body in payloads))))
    # Scope _restricted_content to legal/README files (stripping standard GPL
    # "proprietary programs" wording so GPL grants are never misclassified) and
    # leading header zones of source/doc files (catching header-level
    # "Non-commercial use only" / "Proprietary" while avoiding mid-file false hits).
    legal_restricted = (
        _license_restricted(rights_text)
        or any(_license_restricted(body) for body in additional.values())
        or any(
            _restricted_content(body if _is_legal_or_readme_path(path) else _header_zone(body))
            for path, body in payloads
            if body.strip() != rights_text.strip() and approved.get(path) != body
        )
    )
    if (legal_restricted or _PROHIBITED.search(text)
            or screen(row, text, rights, check_generated=False)):
        reasons.append('restricted_or_prohibited')
    is_repo = row.get('kind') == 'repo'
    observed_missing_key_context = False
    observed_redaction_risk = None
    if note.get('context_review_required'):
        if is_repo:
            observed_missing_key_context = True
        else:
            reasons.append('missing_key_context_review')
    redaction_flags = [key for key in ('numeric_fixture_review_required',
                                       'anonymization_mapping_review_required',
                                       'identity_semantic_review_required',
                                       'reference_mask_semantic_review_required') if note.get(key)]
    if redaction_flags:
        if is_repo:
            observed_redaction_risk = redaction_flags
        else:
            reasons.append('redaction_semantic_risk')
    fields = ('project', 'channel', 'native_key', 'url', 'domain', 'type', 'primary_language', 'author')
    documents = [lang for path in sorted(included)
                 if (lang := language_for(path, sources.get(path) if language_needs_text(path) else None)) in DOCUMENTS]
    text_pii_cats = find_pii_candidates(text)
    contact_text_hit = bool(_text_contact(text, row['project'], owner_type=data.get('owner_type')))
    residual_mentions_hit = bool(_residual_mentions(text, note, row['project'], documents, data))
    pii_field_names = []
    field_pii_cats = set()
    for k in fields:
        val = row.get(k)
        cats = find_pii_candidates(val)
        if cats or _CONTACT.search(val or '') or _ATTRIBUTED.search(val or ''):
            pii_field_names.append(k)
            field_pii_cats.update(cats)
    author_at_hit = bool((row.get('author') or '').startswith('@'))
    privacy = bool(text_pii_cats or contact_text_hit or residual_mentions_hit or pii_field_names or author_at_hit)
    for file in files:
        path, content = file['path'], file['text']
        reason = path_reason(path)
        if _BUNDLED.search(path.lower()) or reason == 'dependency':
            reasons.append('unconfirmed_origin_or_third_party')
            if len(diag_origin_items) < 5:
                diag_origin_items.append({'path': _diagnostic_path(path), 'tag': 'bundled_or_dependency'})
        gen_hit = bool(reason) or _generated_file(path, content)
        if gen_hit:
            reasons.append('generated_or_bundled')
            if len(diag_generated_items) < 5:
                diag_generated_items.append({
                    'path': _diagnostic_path(path),
                    'reason': _short_str(reason or 'generated_header'),
                })
    if privacy:
        reasons.append('privacy_signal')
    if length_status(row['token_count'] or 0) != 'pending_review':
        reasons.append('below_token_floor')
    if (not text.strip() or '\0' in text or not text.endswith('\n')
            or (files and not re.fullmatch(r'`{3,}', text.rsplit('\n', 2)[-2]))
            or unexplained_replacement(text, row['primary_language'])):
        reasons.append('invalid_or_truncated_text')
    if stream_repo:
        material = ((f['text'] for f in files) if files else
                    (_patch_body(diff, context=False) for _, diff in patches))
        material_count, material_padding, material_chars = 0, 0, 0
        for body in material:
            material_count += 1
            material_padding += _padding(body)
            material_chars += len(body)
        repeated_padding = not material_count or material_padding > .8 * material_chars
    else:
        material = [f['text'] for f in files] or [_patch_body(diff, context=False) for _, diff in patches]
        repeated_padding = not material or sum(map(_padding, material)) > .8 * sum(map(len, material))
    if repeated_padding:
        reasons.append('repeated_padding')
    metrics = dict(retained_files=len(files), review_hunks=len(hunks),
                   discussion_hunks=sum((sha, path) not in retained for sha, path, _ in hunks))
    if engineering is not None:
        metrics['engineering'] = {key: engineering[key] for key in ('passed', 'reason')}
    if auto_approved_additional and scope == 'root':
        metrics['auto_approved_additional_licenses'] = [_diagnostic_path(p) for p in sorted(auto_approved_additional)[:20]]
    if observed_missing_key_context:
        metrics['observed_missing_key_context'] = True
    if observed_redaction_risk:
        metrics['observed_redaction_semantic_risk'] = observed_redaction_risk
    if apache_attribution is not None:
        metrics['apache_attribution'] = apache_attribution
    if row.get('kind') == 'pr' and len(files) < 2:
        metrics['single_or_zero_post_file_review'] = True
    if scancode_info is not None:
        metrics['scancode'] = {k: scancode_info.get(k) for k in (
            'status', 'expression', 'reason', 'sha256', 'matched_grants') if scancode_info.get(k) is not None}
    if identified:
        metrics['component_templates'] = identified
    if supplemental:
        metrics['scancode_components'] = supplemental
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
        cargo = next((f for f in data.get('license_manifests', []) if f['path'] == 'Cargo.toml'), cargo)
        cargo_blob = (_blob(cargo['text'].encode()) if cargo and cargo.get('text') else
                      (grant.cargo_manifests.get(reference) if grant else None))
        if cargo_blob:
            metrics['cargo_blob'] = cargo_blob
        if data.get('license_manifests'):
            metrics['license_manifest_blobs'] = {f['path']: f['blob'] for f in data['license_manifests']}
    if scope == 'root' and approved:
        metrics['license_blobs'] = {p: _blob(body.encode()) for p, body in approved.items()}
    unique_reasons = list(dict.fromkeys(reasons))
    reject_triggers = {'no_training_clause', 'prohibited_license', 'no_license_grant', 'restricted_or_prohibited',
                       'documentation_only_pr', 'non_engineering_documentation_only',
                       'non_engineering_learning_or_experiments', 'non_engineering_examples_only',
                       'non_engineering_learning_collection', 'non_engineering_data_or_config_only'}
    disposition = 'pass' if not unique_reasons else ('reject' if reject_triggers.intersection(unique_reasons) else 'review')
    result = dict(passed=not unique_reasons, disposition=disposition, reasons=unique_reasons, license_family=family,
                  license_scope=scope, metrics=metrics,
                  license_reference=reference,
                  license_attachments=sorted(approved) if scope == 'root' else [])
    if unique_reasons:
        diagnostics = {}
        if 'additional_license_review' in unique_reasons:
            entry = {}
            if scope_diagnostics:
                entry['scope_issues'] = scope_diagnostics[:20]
            if additional:
                entry['additional_paths'] = [_diagnostic_path(p) for p in sorted(additional)[:5]]
            if review_hunk_lic_paths:
                entry['review_hunk_paths'] = review_hunk_lic_paths[:5]
            if grant_blocks > 1:
                entry['grant_blocks'] = grant_blocks
            if apache_attribution_reviews:
                entry['standard_apache_attribution'] = dict(apache_attribution_reviews)
            if entry:
                diagnostics['additional_license_review'] = entry
        if 'source_or_license_boundary' in unique_reasons and scope_diagnostics:
            diagnostics['source_or_license_boundary'] = scope_diagnostics[:20]
        unavailable = ([dict(scope='root', **{key: scancode_info[key]
                        for key in ('status', 'reason') if key in scancode_info})]
                       if scancode_info and scancode_info.get('status') == 'unavailable' else [])
        unavailable.extend(dict(scope='component', path=_diagnostic_path(entry['path']),
                                **{key: entry[key] for key in ('status', 'reason') if key in entry})
                           for entry in supplemental if entry.get('status') == 'unavailable')
        if unavailable:
            diagnostics['scancode_unavailable'] = dict(count=len(unavailable), items=unavailable[:20])
        if 'license_conflict' in unique_reasons and diag_conflict_paths:
            diagnostics['license_conflict'] = diag_conflict_paths[:5]
        if 'license_unconfirmed' in unique_reasons and scancode_info is not None:
            sc_diag = {}
            for k in ('status', 'expression', 'reason'):
                val = scancode_info.get(k)
                if val is not None:
                    sc_diag[k] = _short_str(val) if isinstance(val, str) else val
            if sc_diag:
                diagnostics['license_unconfirmed'] = sc_diag
        if 'unconfirmed_origin_or_third_party' in unique_reasons and diag_origin_items:
            diagnostics['unconfirmed_origin_or_third_party'] = diag_origin_items[:5]
        if 'generated_or_bundled' in unique_reasons and diag_generated_items:
            diagnostics['generated_or_bundled'] = diag_generated_items[:5]
        if 'privacy_signal' in unique_reasons:
            p_diag = dict(
                pii_text=bool(text_pii_cats),
                contact_text=contact_text_hit,
                residual_mentions=residual_mentions_hit,
                pii_fields=bool(pii_field_names),
                author_at=author_at_hit,
            )
            if note.get('unresolved_identity_reviews'):
                p_diag['identity_reviews'] = note['unresolved_identity_reviews']
            if text_pii_cats:
                p_diag['pii_categories'] = sorted(_short_str(c) for c in text_pii_cats)[:5]
            if pii_field_names:
                p_diag['field_names'] = pii_field_names[:5]
            if field_pii_cats:
                p_diag['field_categories'] = sorted(_short_str(c) for c in field_pii_cats)[:5]
            diagnostics['privacy_signal'] = p_diag
        if 'redaction_semantic_risk' in unique_reasons:
            diagnostics['redaction_semantic_risk'] = [key for key in (
                'numeric_fixture_review_required', 'anonymization_mapping_review_required',
                'identity_semantic_review_required', 'reference_mask_semantic_review_required') if note.get(key)]
        if 'private_key_block' in unique_reasons and private_key_hit:
            diagnostics['private_key_block'] = True
        if diagnostics:
            result['diagnostics'] = diagnostics
    if row['kind'] in ('repo', 'pr'):
        from .reference import collection_issues
        compatibility = collection_issues(dict(text=text, meta=dict(note, primary_language=row['primary_language'])))
        if compatibility:
            # Keep passed/reasons as the quality result; this is a separate
            # export target limitation, never a new procurement rejection.
            result['reference_delivery_issues'] = compatibility
    return result
