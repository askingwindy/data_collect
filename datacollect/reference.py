"""Shared customer checks. The supplied pack and Qwen tokenizer stay outside Git."""
from functools import lru_cache
from importlib import import_module
from importlib.util import module_from_spec, spec_from_file_location
import os
import re
from pathlib import Path
import sys


_XML_VALUE_ELEMENT = re.compile(
    r'<(email|key|name|password|token|ip_address)>(?=[^<]*</\1\s*>)', re.I)
_TEMPLATE_INCLUDE = re.compile(r'\{%-?\s*include\s+([^%]+)%\}')
_WORKFLOW_EXPRESSION = re.compile(
    r'(?<![${])\$\{\{\s*(?:env|github|matrix|secrets|steps|inputs|vars)'
    r'(?:\.[A-Za-z_][A-Za-z_0-9]*)+\s*\}\}(?!\})')
_WORKFLOW_COMMENT = re.compile(r'''("(?:\\.|[^"\\])*"|'(?:''|[^'])*')|(?<!\S)#''')


def _placeholder_scan(text):
    """Distinguish source syntax from missing-content markers, without editing it."""
    text = _XML_VALUE_ELEMENT.sub(lambda m: '[' + m[0][1:-1] + ']', text)
    if 'todo' not in text:
        return text
    lines = []
    for line in text.splitlines(keepends=True):
        # Lower-case todo is a conventional task-list data field/identifier.
        # Comments and upper-case TODO/FIXME walls still use the original rule.
        if 'todo' not in line:
            lines.append(line)
            continue
        comment = re.search(r'//|/\*|#', line)
        code = line[:comment.start()] if comment else line
        if re.search(r'[{}\[\]();=]|\.\w', code):
            line = re.sub(r'\btodo\b', 'task', code) + line[len(code):]
        lines.append(line)
    return ''.join(lines)


def _workflow_expression_scan(text):
    lines = []
    for line in text.splitlines(keepends=True):
        prefix = 1 if line[:1] in ('+', '-') else 0
        comment = next((m for m in _WORKFLOW_COMMENT.finditer(line[prefix:]) if m[1] is None), None)
        end = prefix + comment.start() if comment else len(line)
        line = (_WORKFLOW_EXPRESSION.sub(lambda m: m[0].replace('{', '[').replace('}', ']'), line[:end])
                + line[end:])
        lines.append(line)
    return ''.join(lines)


def _placeholder_issue(gate, text, workflow_spans=()):
    issue = gate.Q.placeholder_reject(text)
    # Only already-rejected candidates need the extra syntax-aware scan.
    if issue and issue.startswith('placeholder:'):
        scanned = _placeholder_scan(text)
        for begin, end in workflow_spans:
            if 0 <= begin < end <= len(scanned):
                scanned = scanned[:begin] + _workflow_expression_scan(scanned[begin:end]) + scanned[end:]
        return gate.Q.placeholder_reject(scanned)
    return issue


def workflow_source(path):
    """Only workflow YAML is executable engineering logic within .github."""
    return path.lower().startswith('.github/workflows/') and path.lower().endswith(('.yml', '.yaml'))


def file_issue(gate, path, text=None):
    """Apply supplied checks with narrow source-syntax corrections."""
    why = gate.file_reject(path)
    if why == 'dotdir:.github' and workflow_source(path):
        why = gate.file_reject(path[len('.github/'):])
    if why or text is None:
        return why
    scanned = text[:gate.JUDGE_SCAN]
    for check in (gate.Q.garbled_reject, gate.Q.encoded_blob_reject,
                  gate.Q.placeholder_reject, gate.Q.minified_reject, gate.Q.density_reject):
        why = _placeholder_issue(gate, scanned, [(0, len(scanned))] if workflow_source(path) else ()) if check is gate.Q.placeholder_reject else check(scanned)
        if why:
            return why


def template_include_context(files, *, max_unresolved=4):
    """Native template directives require their literal target's retained evidence."""
    import posixpath
    if sum(len(_TEMPLATE_INCLUDE.findall(body)) for body, _ in files.values()) <= max_unresolved:
        return []
    missing = []
    for path, (body, _) in files.items():
        for match in _TEMPLATE_INCLUDE.finditer(body):
            tokens = match[1].strip().split()
            token = tokens[0].strip('\"\'') if tokens else ''
            parent = posixpath.dirname(path)
            targets = {token, posixpath.normpath(posixpath.join(parent, token)),
                       posixpath.normpath(posixpath.join(parent, '_includes', token)),
                       posixpath.join('_includes', token)}
            if not any(target in files and files[target][0].strip() for target in targets):
                missing.append(dict(path=path, target=token, why='template_include_evidence_missing'))
    return missing


@lru_cache(maxsize=1)
def _load():
    # Load relative imports in a private namespace, without shadowing pipeline.py.
    root = os.environ['DATACOLLECT_REFERENCE_PACK']
    tokenizer = os.getenv('QWEN_TOKENIZER', '')
    if not Path(tokenizer).is_file():
        raise ValueError('Set QWEN_TOKENIZER to the local tokenizer JSON')
    location = Path(root).resolve() / 'pipeline' / '__init__.py'
    if not location.is_file():
        raise ValueError('DATACOLLECT_REFERENCE_PACK must point to the supplied pr_pack or repo_pack')
    spec = spec_from_file_location('_native_checks', location)
    package = module_from_spec(spec)
    sys.modules[spec.name] = package
    spec.loader.exec_module(package)
    gate = import_module(spec.name + '.gate')
    if Path(gate.__file__).resolve().parent != location.parent:
        raise ValueError('Use a new process when changing the supplied checking package')
    gate.C.ctrl_tokens()
    return root, tokenizer, gate


def checks():
    root = os.getenv('DATACOLLECT_REFERENCE_PACK')
    if root:
        # The supplied modules cache both the tokenizer and its control tokens.
        loaded, tokenizer, gate = _load()
        if (root, os.getenv('QWEN_TOKENIZER', '')) != (loaded, tokenizer):
            raise ValueError('Use a new process when changing the reference pack or tokenizer')
        return gate


def record_issue(gate, text, meta, part_sizes, size, *, workflow_spans=()):
    """Hard content checks; file counts and statistical shape are observations."""
    if size > gate.MAX_RECORD_BYTES:
        return 'record_too_big'
    if size < 32000:
        return 'bytes<token_min'
    quality = gate.Q
    language = meta['primary_language']
    issue = quality.data_table_reject(language)
    if issue:
        return issue
    scanned = text[:gate.JUDGE_SCAN]
    for check in (quality.garbled_reject, quality.encoded_blob_reject,
                  quality.placeholder_reject, quality.fragmented_reject,
                  quality.minified_reject, quality.prose_corpus_reject):
        issue = _placeholder_issue(gate, scanned, [(a, min(b, len(scanned))) for a,b in workflow_spans
                                                if a < len(scanned)]) if check is quality.placeholder_reject else check(scanned)
        if issue:
            return issue
    if gate.LANGS.is_doc_format(language) and (issue := quality.link_list_reject(scanned)):
        return issue
    # A native template statement is source, not proof of failed snippet expansion.
    # Its target evidence is checked in assembly and missing evidence stays pending.
    return quality.unresolved_include_reject(_TEMPLATE_INCLUDE.sub('', scanned)) or None


def review_signals(gate, text, meta, part_sizes):
    """Retain unsupported numeric heuristics for internal review, not rejection."""
    count = len(part_sizes)
    signals = []
    if count < 2:
        signals.append('few_post_files' if meta['assembly']['method'] == 'pull-request' else 'few_repo_files')
    for issue in (gate.Q.density_reject(text), gate.observe_shape(text, part_sizes),
                  gate.sampled_density_reject(text, min_bpt_sampled=gate.MIN_BPT_SAMPLED,
                                             over_bytes=gate.SAMPLE_OVER, slice_bytes=gate.SAMPLE_SLICE)):
        if issue and issue not in signals:
            signals.append(issue)
    return signals


def post_issue(gate, record, *, min_tok=32000):
    """Use the same language vocabulary as collection and independent verification."""
    from .source_filter import CONFIG_FORMATS, LANGUAGES
    meta, text = record['meta'], record['text']
    if (meta.get('token_count') or 0) < min_tok:
        return 'token<min'
    language = meta.get('primary_language') or ''
    if language not in LANGUAGES | CONFIG_FORMATS:
        return 'unknown_lang:' + (language or '?')
    if gate.NZ.residual_noise(text, gate.NZ.profile_for_meta(meta)):
        return 'noise'


def density_signal(text, tokens, *, threshold=2.5):
    if tokens and len(text.encode('utf-8')) / tokens < threshold:
        return dict(bytes_per_token=len(text.encode('utf-8')) / tokens, threshold=threshold)


def reservation_issues(gate, record):
    """Target compatibility only: reproduce lt_qc's deterministic shape/language inputs.

    Do not use this to change collection or machine-review dispositions. The
    original external scripts still run on the finished delivery copy.
    """
    text, meta = record['text'], record['meta']
    assembly = meta.get('assembly') or {}
    kind = {'module-level': 'module', 'repo-level': 'repo', 'pull-request': 'repo'}.get(
        assembly.get('method'), 'single')
    count = len(assembly.get('parts') or []) or 1
    # Exact lt_qc._parts_sizes semantics, including its intentional PR exclusion.
    marks = list(re.finditer(r'(?m)^## (?:文件|模块): .*$', text))
    sizes = ([len(text[m.end():marks[i+1].start() if i+1 < len(marks) else len(text)].encode('utf-8', 'replace'))
              for i, m in enumerate(marks)] if len(marks) >= 2 else [])
    issues = []
    for rule, detail in (
            ('reference_shape', gate.Q.density_shape_reject(text, sizes)),
            ('reference_content', gate.Q.record_reject(text[:8 * 1024 * 1024], kind,
                                                     n_files=count, lang=meta.get('primary_language') or ''))):
        if detail:
            category = detail.split(':', 1)[0]
            code = {'low_entropy': 'reference_low_entropy', 'low_density': 'reference_low_density',
                    'part_dominant': 'reference_part_dominant', 'fragmented_parts': 'reference_fragmented_parts',
                    'thin_logic': 'reference_thin_logic'}.get(category, rule)
            issues.append(dict(reason_code=code, detail=detail))
    if not gate.LANGS.is_known(meta.get('primary_language') or ''):
        issues.append(dict(reason_code='reference_unknown_language', detail=meta.get('primary_language') or '?'))
    return issues


def measured(meta, text, *, deduplicated):
    gate = checks()
    return gate.NZ.cleaning_status(text, gate.NZ.profile_for_meta(meta), deduplicated=deduplicated)


def mask(value, gate):
    """Preserve technical filenames such as icon@2x.png, including in blob URLs."""
    from .text import EMAIL, _artifact_path
    masked = gate.C.mask_pii(value)
    if masked == value or '@' not in value:
        return masked
    parts, start = [], 0
    for match in EMAIL.finditer(value):
        if _artifact_path(value, match):
            parts.extend((masked[start:match.start()], match.group()))
            start = match.end()
    return ''.join(parts) + masked[start:]
