"""Load one supplier package per process and parse rendered spans."""
from functools import lru_cache
from importlib import import_module
from importlib.util import module_from_spec, spec_from_file_location
import os
import re
from pathlib import Path
import sys


_SYSTEMD_TEMPLATE = re.compile(
    r'(?<![\w.+@-])[\w.+-]+@\.(?:service|socket|target|timer|path|mount|automount|device|slice|scope|swap)'
    r'(?:\.(?:in|j2|jinja2?|tmpl|go-template))?(?![\w.+-])', re.ASCII)


def workflow_source(path):
    """Only workflow YAML is executable engineering logic within .github."""
    return path.lower().startswith('.github/workflows/') and path.lower().endswith(('.yml', '.yaml'))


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


def mask(value, gate, *, language=None):
    """Preserve technical filenames such as icon@2x.png, including in blob URLs."""
    from .text import EMAIL, _artifact_path, context_scan, technical_annotation_email, find_pii_candidates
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
    if '@.' in value:
        protected.extend((match.start(), match.end()) for match in _SYSTEMD_TEMPLATE.finditer(value)
                         if not (find_pii_candidates(match[0]) - {'email'}))
    parts, start = [], 0
    for begin, end in sorted(protected):
        if begin >= start:
            parts.extend((masked[start:begin], value[begin:end]))
            start = end
    return ''.join(parts) + masked[start:]
