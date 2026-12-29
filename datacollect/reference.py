"""Shared customer checks. The supplied pack and Qwen tokenizer stay outside Git."""
from functools import lru_cache
from importlib import import_module
from importlib.util import module_from_spec, spec_from_file_location
import os
import re
from pathlib import Path
import ast
import sys


_XML_VALUE_ELEMENT = re.compile(
    r'<(email|key|name|password|token|ip_address)>(?=[^<]*</\1\s*>)', re.I)
_TEMPLATE_INCLUDE = re.compile(r'\{%-?\s*include\s+([^%]+)%\}')
_WORKFLOW_EXPRESSION = re.compile(
    r'(?<![${])\$\{\{\s*(?:env|github|matrix|secrets|steps|inputs|vars|needs|strategy|job|runner)'
    r'(?:\.[A-Za-z_][A-Za-z_0-9]*)+\s*\}\}(?!\})')
_WORKFLOW_COMMENT = re.compile(r'''("(?:\\.|[^"\\])*"|'(?:''|[^'])*')|(?<!\S)#''')
_JS_BINDING = re.compile(r'\{\{\s*[A-Za-z_][\w.]*\s*\}\}')
_JS_FENCE = re.compile(r'(?ms)^(`{3,})(?:[cm]?js|jsx|[cm]?ts|tsx|javascript|typescript)\n(.*?)\n\1(?=\n|$)')


def _native_js_template_scan(text):
    """Recognize bound source data and input/expected template test literals."""
    from .text import context_scan
    exported_object = bool(re.search(r'\bexport\s+(?:const|let|var)\s+\w+\s*=\s*\{', text))
    objects = set(re.findall(r'\b(?:const|let|var)\s+(\w+)\s*=\s*\{', text))
    exports = {name for match in re.finditer(r'\bexport\s*\{([^}\n]+)\}', text)
               for name in re.findall(r'\b\w+\b', match[1])}
    exported_object = exported_object or bool(objects & exports)
    template_test = (bool(re.search(r'\b(?:expect|assert)\w*\s*\(', text)) and
                     bool(re.search(r'\.(?:to[A-Z]\w*|equals?|deepEqual)\s*\(', text)))
    if not exported_object and not template_test:
        return text
    _, regions, _ = context_scan(text, 'JavaScript', include_masked=False)
    pieces, previous = [], 0
    for region in regions:
        if region['kind'] != 'string':
            continue
        begin, end = region['start_offset'], region['end_offset']
        literal = text[begin:end]
        if not _JS_BINDING.search(literal):
            continue
        # Exported object values need a literal property binding. A stray
        # declaration beside a wall cannot exempt unbound string statements.
        prefix = text[max(0, begin-256):begin]
        property_value = bool(re.search(r'''(?:\b[A-Za-z_$][\w$]*|["'][\w.-]+["'])\s*:\s*$''', prefix))
        if not template_test and not property_value:
            continue
        pieces.extend((text[previous:begin], _JS_BINDING.sub(
            lambda m: m[0].replace('{', '[').replace('}', ']'), literal)))
        previous = end
    return ''.join(pieces) + text[previous:]


def _python_template_test_ranges(text):
    """Require rendering and assertions in the same actual Python test scope."""
    try:
        tree = ast.parse(text)
    except (SyntaxError, ValueError, RecursionError):
        return []
    ranges = []
    for test in ast.walk(tree):
        if not isinstance(test, (ast.FunctionDef, ast.AsyncFunctionDef)) or not test.name.startswith('test'):
            continue
        nodes = list(ast.walk(test))
        calls = [node.func.id if isinstance(node.func, ast.Name) else node.func.attr
                 for node in nodes if isinstance(node, ast.Call)
                 and isinstance(node.func, (ast.Name, ast.Attribute))]
        if (any(name in {'render_template', 'render_template_string', 'stream_template',
                         'stream_template_string', 'Template', 'from_string'} for name in calls)
                and (any(isinstance(node, ast.Assert) for node in nodes)
                     or any(name.startswith('assert') for name in calls))):
            ranges.append((test.lineno, test.end_lineno))
    return ranges


def _native_placeholder_scan(text, path):
    """Neutralize verified type/template syntax only in the checking copy."""
    from .text import context_scan
    lower = path.lower()
    binding = lambda m: m[0].replace('{', '[').replace('}', ']')
    if lower.endswith(('.ts', '.tsx', '.mts', '.cts')):
        code, _, _ = context_scan(text, 'TypeScript')
        # A type argument is attached to a type/call name, outside literals
        # and comments. A standalone <NAME> wall has no such binding.
        spans = [(m.start(), m.end()) for m in re.finditer(
            r'(?<=[\w$])<(?:Name|Key|Token|Email|Password|IP_Address)>', code, re.I)]
        for begin, end in reversed(spans):
            text = text[:begin] + text[begin:end].replace('<', '[').replace('>', ']') + text[end:]
    template_path = 'templates' in Path(lower).parts
    if template_path and (re.search(r'\{%[+-]?\s*(?:extends|block|if|for|macro|include|autoescape)\b', text)
                          or re.search(r'<[A-Za-z][^>]*>', text)):
        text = _JS_BINDING.sub(binding, text)
    if (lower.endswith('.py') and (Path(lower).name.startswith('test_')
            or set(Path(lower).parts[:-1]) & {'test', 'tests', 'testsuite'})):
        test_ranges = _python_template_test_ranges(text)
        _, regions, _ = context_scan(text, 'Python', include_masked=False)
        for region in reversed(regions):
            line = text.count('\n', 0, region['start_offset']) + 1
            if region['kind'] == 'string' and any(start <= line <= end for start, end in test_ranges):
                begin, end = region['start_offset'], region['end_offset']
                text = text[:begin] + _JS_BINDING.sub(binding, text[begin:end]) + text[end:]
    return text


def _placeholder_scan(text, *, javascript=False, path=''):
    """Distinguish source syntax from missing-content markers, without editing it."""
    text = _native_placeholder_scan(text, path)
    text = _JS_FENCE.sub(lambda m: m[1] + m[0][len(m[1]):m[0].index('\n')+1]
                        + _native_js_template_scan(m[2]) + '\n' + m[1], text)
    if javascript:
        text = _native_js_template_scan(text)
    text = _XML_VALUE_ELEMENT.sub(lambda m: '[' + m[0][1:-1] + ']', text)
    # A method named hack and task-list fields are executable identifiers.
    text = re.sub(r'(?i)(?<=\.)hack(?=\s*\()', 'work', text)
    # Bindings embedded in a real element or a source string are native syntax;
    # an unbound wall consisting only of {{ name }} remains a placeholder wall.
    binding = re.compile(r'\{\{\s*[A-Za-z_][\w.]*\s*\}\}')
    source_lines = text.splitlines(keepends=True)
    task_line = re.compile(r'(?i)\b(?:TODO|FIXME|HACK|XXX)\b')
    task_lines = sum(bool(task_line.search(line)) for line in source_lines)
    implemented_lines = sum(
        not re.match(r'\s*(?://|/\*|\*|#|--)', line)
        and ('(' in line or bool(re.search(r'\b(?:return|throw)\b', line)))
        and not task_line.search(line) for line in source_lines)
    # A declaration or one return beside a TODO wall is not implemented context.
    # Correct the task-marker heuristic only when actual source supports it.
    has_implementation = implemented_lines > 0 and implemented_lines >= task_lines
    lines = []
    for line in source_lines:
        if binding.search(line) and (re.search(r'<[A-Za-z][^>]*>|\b(?:const|let|var)\s+\w+\s*=|'
                                              r'\b(?:expect|assert|render|compile|parse)\s*\(', line)
                                     or re.search(r'''["'][\w.-]+["']\s*:\s*["'][^"']*\S\s+\{\{''', line)):
            line = binding.sub(lambda m: m[0].replace('{', '[').replace('}', ']'), line)
        if has_implementation:
            # Ordinary TODO commentary does not make an implemented module empty.
            # Comment-only walls and literal TODO data still meet the original rule.
            comment = re.search(r'//|/\*|#|--|^\s*\*(?!\*)', line)
            if comment:
                line = line[:comment.start()] + re.sub(r'(?i)\b(?:TODO|FIXME|HACK|XXX)\b',
                                                       lambda m: 'n' * len(m[0]), line[comment.start():])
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


def _generation_prose_scan(text):
    """Mask only runtime HTTP-generation prose and syntactic @generated imports.

    Source/file generation declarations and ambiguous mentions remain visible.
    Replacing matches preserves offsets for workflow context checks.
    """
    marker = re.compile(r'auto-?generated|automatically generated|generated automatically|'
                        r'this file is generated|this is a generated file|@generated|'
                        r'code generated[^\n]{0,120}?do not edit|'
                        r'generated by[^\n]{0,120}?do not (?:edit|modify)', re.I)
    target = r'(?:HTTP[ \t]+)?(?:OPTIONS(?:[ \t]+requests?)?|responses?|headers?)'
    runtime = re.compile(r'(?:' + target + r'[^.;\n]{0,70}?(?:auto-?generated|automatically generated|generated automatically)'
                         r'|(?:auto-?generated|automatically generated|generated automatically)[ \t]+(?:an?[ \t]+)?' + target + r')', re.I)
    def replace(match):
        start = text.rfind('\n', 0, match.start()) + 1
        stop = text.find('\n', match.end())
        line = text[start:stop if stop >= 0 else len(text)]
        source_declaration = re.search(r'\b(?:source|code|file|do not edit|do not modify)\b', line, re.I)
        import_ref = (match[0].lower() == '@generated' and any(
            start + hit.start('marker') == match.start()
            for hit in re.finditer(r'\b(?:import|from|require)\b[^\n]*?[\"\'](?P<marker>@generated)(?:/|[\"\'])', line)))
        runtime_hit = any(start + hit.start() <= match.start() and match.end() <= start + hit.end()
                          for hit in runtime.finditer(line))
        if import_ref or (not source_declaration and runtime_hit):
            return ' ' * len(match[0])
        return match[0]
    return marker.sub(replace, text)


def _placeholder_issue(gate, text, workflow_spans=(), *, javascript=False, path=''):
    issue = gate.Q.placeholder_reject(text)
    # Only already-rejected candidates need the extra syntax-aware scan.
    if issue and (issue.startswith('placeholder:') or issue == 'autogen_marker'):
        scanned = _placeholder_scan(text, javascript=javascript, path=path)
        for begin, end in workflow_spans:
            if 0 <= begin < end <= len(scanned):
                scanned = scanned[:begin] + _workflow_expression_scan(scanned[begin:end]) + scanned[end:]
        issue = gate.Q.placeholder_reject(_generation_prose_scan(scanned))
        return issue
    return issue


def workflow_source(path):
    """Only workflow YAML is executable engineering logic within .github."""
    return path.lower().startswith('.github/workflows/') and path.lower().endswith(('.yml', '.yaml'))


def ci_script_source(path):
    """Native CI implementations remain eligible for source/body inspection."""
    lower = path.lower()
    return ((lower.startswith('.github/scripts/') and lower.endswith('.sh'))
            or (lower.startswith('.ci/') and lower.endswith(
                ('.sh', '.bash', '.zsh', '.js', '.mjs', '.cjs', '.py', '.ps1'))))


def file_issue(gate, path, text=None):
    """Apply supplied checks with narrow source-syntax corrections."""
    why = gate.file_reject(path)
    if why == 'dotdir:.github' and (workflow_source(path) or ci_script_source(path)):
        why = gate.file_reject(path[len('.github/'):])
    if why == 'dotdir:.ci' and ci_script_source(path):
        why = gate.file_reject(path[len('.ci/'):])
    if why == 'dotdir:.template.config' and path.lower().endswith(('.json', '.jsonc', '.yml', '.yaml')):
        why = gate.file_reject(path.replace('.template.config/', 'template-config/', 1))
    if why == 'vendored:build':
        from .source_filter import CONFIG_FORMATS, DOCUMENTS, language_for
        language = language_for(path)
        if language and (language not in DOCUMENTS or language in CONFIG_FORMATS):
            why = gate.file_reject('/'.join('build-source' if p.lower() == 'build' else p
                                           for p in path.split('/')))
    if why or text is None:
        return why
    if ci_script_source(path) and not any(line.strip() and not line.lstrip().startswith(('#', '//', '/*', '*'))
                                        for line in text.splitlines()):
        return 'empty'
    scanned = text
    from .source_filter import language_for
    javascript = language_for(path, text) in {'JavaScript', 'TypeScript'}
    for check in (gate.Q.garbled_reject, gate.Q.encoded_blob_reject,
                  gate.Q.placeholder_reject, gate.Q.minified_reject):
        why = _placeholder_issue(gate, scanned, [(0, len(scanned))] if workflow_source(path) else (),
                                 javascript=javascript, path=path) if check is gate.Q.placeholder_reject else check(scanned)
        if why == 'garbled:replacement_char':
            from .source_filter import language_for
            from .text import unexplained_replacement
            if not unexplained_replacement(scanned, language_for(path)):
                why = None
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


def record_issues(gate, text, meta, part_sizes, size, *, workflow_spans=()):
    """Hard content checks; file counts and statistical shape are observations."""
    issues = []
    if meta.get('assembly', {}).get('method') != 'repo-level' and size > gate.MAX_RECORD_BYTES:
        issues.append('record_too_big')
    if size < 32000:
        issues.append('bytes<token_min')
    quality = gate.Q
    language = meta.get('primary_language') or ''
    issue = quality.data_table_reject(language)
    if issue:
        issues.append(issue)
    scanned = text
    for check in (quality.garbled_reject, quality.encoded_blob_reject,
                  quality.minified_reject, quality.prose_corpus_reject):
        issue = check(scanned)
        if issue == 'garbled:replacement_char':
            from .text import unexplained_replacement
            if not unexplained_replacement(scanned, language):
                issue = None
        if issue:
            issues.append(issue)
    if gate.LANGS.is_doc_format(language) and (issue := quality.link_list_reject(scanned)):
        issues.append(issue)
    return list(dict.fromkeys(issues))


def record_issue(gate, text, meta, part_sizes, size, *, workflow_spans=()):
    issues = record_issues(gate, text, meta, part_sizes, size, workflow_spans=workflow_spans)
    return issues[0] if issues else None


def review_signals(gate, text, meta, part_sizes, *, workflow_spans=()):
    """Retain unsupported numeric heuristics for internal review, not rejection."""
    count = len(part_sizes)
    signals = []
    if count < 2:
        signals.append('few_post_files' if (meta.get('assembly') or {}).get('method') == 'pull-request' else 'few_repo_files')
    placeholder = _placeholder_issue(
        gate, text, [(a, min(b, len(text))) for a, b in workflow_spans if a < len(text)])
    unresolved = gate.Q.unresolved_include_reject(_TEMPLATE_INCLUDE.sub('', text))
    for issue in (gate.Q.fragmented_reject(text), gate.Q.density_reject(text), gate.observe_shape(text, part_sizes),
                  gate.sampled_density_reject(text, min_bpt_sampled=gate.MIN_BPT_SAMPLED,
                                             over_bytes=gate.SAMPLE_OVER, slice_bytes=gate.SAMPLE_SLICE),
                  placeholder, unresolved):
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
    if noise_issues(gate, text, meta):
        return 'noise'


def noise_issues(gate, text, meta, *, hits=None, profile=None):
    """Keep supplied noise checks, correcting only the repo image-count cutoff."""
    from .cleaning import image_placeholder_heavy
    profile = profile or gate.NZ.profile_for_meta(meta)
    if hits is None:
        hits = gate.NZ.residual_noise(text, profile)
    if (((meta.get('assembly') or {}).get('method') == 'repo-level')
            and isinstance(hits, dict) and 'image_placeholder_heavy' in hits
            and not image_placeholder_heavy(text, meta, profile, count=hits['image_placeholder_heavy'])):
        hits = {key: value for key, value in hits.items() if key != 'image_placeholder_heavy'}
    return hits


def density_signal(text, tokens, *, threshold=2.5, size=None):
    if not tokens:
        return None
    from .text import _utf8_size
    size = _utf8_size(text) if size is None else size
    if size / tokens < threshold:
        return dict(bytes_per_token=size / tokens, threshold=threshold)


def finished_source_spans(record):
    """Read native outer fences from the finished rendering, retaining their path."""
    text, meta = record['text'], record['meta']
    paths = {p.get('path') for p in (meta.get('assembly') or {}).get('parts', [])
             if p.get('role') in ('file', 'post-file')}
    position, path = 0, None
    line_re = re.compile(r'(?m)^.*(?:\n|$)')
    while position < len(text):
        line = line_re.match(text, position)
        value = line[0].rstrip('\r\n')
        heading = re.fullmatch(r'(?:## 文件: |### )(.+)', value)
        if value.startswith('#'):
            path = heading[1] if heading and heading[1] in paths else None
        opening = re.fullmatch(r'(`{3,}|~{3,})([^`]*)', value)
        if opening:
            closing = re.compile(r'(?m)^' + re.escape(opening[1][0]) + '{' + str(len(opening[1])) + r',}[ \t]*$')
            close = closing.search(text, line.end())
            if close:
                begin, end = line.end(), close.start()
                yield path, begin, end, opening[2].strip()
                position = close.end()
                if position < len(text) and text[position] == '\n':
                    position += 1
                path = None
                continue
        position = line.end()


def finished_workflow_spans(record):
    text = record['text']
    spans = []
    for path, begin, end, language in finished_source_spans(record):
        if path and workflow_source(path):
            spans.append((begin, end))
        elif language == 'diff':
            headers = list(re.finditer(r'(?m)^diff --git a/(.+) b/(.+)$', text[begin:end]))
            for index, header in enumerate(headers):
                if header[1] == header[2] and workflow_source(header[2]):
                    stop = headers[index + 1].start() if index + 1 < len(headers) else end - begin
                    spans.append((begin + header.start(), begin + stop))
    return spans


_DIAGNOSTIC_ISSUE = re.compile(
    r'(?:low_entropy:(?:[0-9]+(?:\.[0-9]+)?|\.[0-9]+)'
    r'|low_density:unique_lines=(?:[0-9]+(?:\.[0-9]+)?|\.[0-9]+)'
    r'|part_dominant:[0-9]+%|fragmented_parts:[0-9]+/[0-9]+'
    r'|fragmented:lines<[0-9]+|thin_logic:(?:files|defs)<[0-9]+'
    r'|unresolved_include:[^\s]+'
    r'|placeholder:[0-9]+个/[0-9]+(?:\.[0-9]+)?每KB)')


def diagnostic_issue(detail):
    """Only recognized numeric measurements are observations, never new rules."""
    return isinstance(detail, str) and bool(_DIAGNOSTIC_ISSUE.fullmatch(detail))


def explained_issue(gate, text, detail, *, workflow_spans=(), language=None):
    """Only explicit observations and reproduced source-syntax corrections differ."""
    if diagnostic_issue(detail):
        return True
    if detail == 'garbled:replacement_char':
        from .text import unexplained_replacement
        return not unexplained_replacement(text, language)
    return (isinstance(detail, str)
            and (detail.startswith('placeholder:') or detail == 'autogen_marker')
            and not _placeholder_issue(gate, text, workflow_spans))


def collection_issues(record, gate=None):
    """Reference-only export incompatibility, separate from procurement quality.

    Keep the original language and image syntax. In reference mode these two
    known late export failures defer an item before grouped selection.
    """
    meta, text = record['meta'], record['text']
    method = (meta.get('assembly') or {}).get('method')
    if method not in ('repo-level', 'pull-request'):
        return []
    gate = checks() if gate is None else gate
    if gate is None:
        return []
    issues = []
    original = gate.NZ.residual_noise(text, gate.NZ.profile_for_meta(meta)) if method == 'repo-level' else {}
    if (isinstance(original, dict) and 'image_placeholder_heavy' in original
            and not noise_issues(gate, text, meta, hits=original).get('image_placeholder_heavy')):
        issues.append(dict(reason_code='reference_image_placeholder_heavy', blocking=True,
                           detail=f"image_placeholder_heavy:{original['image_placeholder_heavy']};"
                           f"characters:{len(text)};density_limit:{max(1, len(text) // 4000)}"))
    if not gate.LANGS.is_known(meta.get('primary_language') or ''):
        issues.append(dict(reason_code='reference_unknown_language', blocking=True,
                           detail=meta.get('primary_language') or '?'))
    return issues


def reservation_issues(gate, record):
    """Keep reference observations distinct from substantive delivery failures.

    The external record check returns its first match. Run the corrected content
    checks as well so a numeric observation cannot hide a later content defect.
    Existing callers still receive a list of reason/detail dictionaries.
    """
    from .text import _utf8_size
    text, meta = record['text'], record['meta']
    assembly = meta.get('assembly') or {}
    kind = {'module-level': 'module', 'repo-level': 'repo', 'pull-request': 'repo'}.get(
        assembly.get('method'), 'single')
    count = len(assembly.get('parts') or []) or 1
    marks = list(re.finditer(r'(?m)^## (?:文件|模块): .*$', text))
    sizes = ([_utf8_size(text[m.end():marks[i+1].start() if i+1 < len(marks) else len(text)], errors='replace')
              for i, m in enumerate(marks)] if len(marks) >= 2 else [])
    issues = []

    def add(detail, fallback, *, blocking):
        if not detail:
            return
        category = detail.split(':', 1)[0]
        code = {'low_entropy': 'reference_low_entropy', 'low_density': 'reference_low_density',
                'part_dominant': 'reference_part_dominant', 'fragmented_parts': 'reference_fragmented_parts',
                'fragmented': 'reference_fragmented', 'thin_logic': 'reference_thin_logic',
                'unresolved_include': 'reference_unresolved_include',
                'placeholder': 'reference_placeholder'}.get(category, fallback)
        finding = dict(reason_code=code, detail=detail, blocking=blocking)
        if finding not in issues:
            issues.append(finding)

    compatibility = collection_issues(record, gate)
    issues.extend(issue for issue in compatibility if issue['reason_code'] != 'reference_unknown_language')
    shape = gate.Q.density_shape_reject(text, sizes)
    add(shape, 'reference_shape', blocking=not diagnostic_issue(shape))
    original = gate.Q.record_reject(text[:8 * 1024 * 1024], kind,
                                   n_files=count, lang=meta.get('primary_language') or '')
    workflow_spans = finished_workflow_spans(record)
    corrected = record_issues(gate, text, meta, sizes, _utf8_size(text),
                              workflow_spans=workflow_spans)
    # Explain only the corresponding known syntax correction. Unknown/new
    # external content errors retain their blocking default.
    add(original, 'reference_content', blocking=not explained_issue(
        gate, text, original, workflow_spans=workflow_spans, language=meta.get('primary_language')))
    for detail in corrected:
        add(detail, 'reference_content', blocking=not diagnostic_issue(detail))
    # Generated declarations need actual path/header context, even when an
    # ordinary @generated mention was explained by the corrected text check.
    from .source_filter import content_reason
    for path, begin, end, _ in finished_source_spans(record):
        if path and content_reason(path, text[begin:end]) == 'generated':
            add('generated:' + path, 'reference_content', blocking=True)
    issues.extend(issue for issue in compatibility if issue['reason_code'] == 'reference_unknown_language')
    if assembly.get('method') not in ('repo-level', 'pull-request') and not gate.LANGS.is_known(meta.get('primary_language') or ''):
        add(meta.get('primary_language') or '?', 'reference_unknown_language', blocking=True)
    return issues


def measured(meta, text, *, deduplicated):
    gate = checks()
    profile = gate.NZ.profile_for_meta(meta)
    return dict(deduplicated=bool(deduplicated),
                denoised=not noise_issues(gate, text, meta, profile=profile),
                format_normalized=not gate.NZ.format_issues(text, profile))


def mask(value, gate, *, language=None):
    """Preserve technical filenames such as icon@2x.png, including in blob URLs."""
    from .text import EMAIL, _artifact_path, context_scan, technical_annotation_email
    masked = gate.C.mask_pii(value)
    if masked == value:
        return masked
    protected = []
    # The upstream obfuscated-email regex accepts mismatched brackets and a
    # dotted member as a domain. Protect only a proven executable at expression.
    if language and hasattr(gate.C, '_EMAIL_OBF'):
        code, _, _ = context_scan(value, language)
        for match in gate.C._EMAIL_OBF.finditer(value):
            snippet = code[match.start():match.end()]
            begin = code.rfind('\n', 0, match.start()) + 1
            line = code[begin:code.find('\n', match.end()) if '\n' in code[match.end():] else len(code)]
            if (re.search(r'\b\w+\s*<\s*at\s*\)\s*\w+(?:\.\w+)+', snippet)
                    or (re.search(r'\bif\s*\(\s*at\s*\)\s*\w+(?:\.\w+)+', snippet)
                        and re.search(r'\bif\s*\(', line))):
                protected.append((match.start(), match.end()))
    if '@' in value:
        protected.extend((match.start(), match.end()) for match in EMAIL.finditer(value)
                         if _artifact_path(value, match) or technical_annotation_email(value, match))
    parts, start = [], 0
    for begin, end in sorted(protected):
        if begin >= start:
            parts.extend((masked[start:begin], value[begin:end]))
            start = end
    return ''.join(parts) + masked[start:]
