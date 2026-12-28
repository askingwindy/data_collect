"""Rebuild one GitHub repository or merged pull request from its retained material."""
from collections import Counter, defaultdict
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from hashlib import sha256
import ast
import json
import io
import posixpath
from pathlib import Path, PurePosixPath
import tempfile
import re
from urllib.parse import quote

from . import reference
from .cleaning import (clean_text, format_issues, measure_cleaning_status, neutralize_all,
                       neutralize_ctrl, profile_for_meta, residual_noise)
from .source_filter import (DOCUMENTS, PR_FILE_LIMIT, Mentions, clean_prose, content_reason,
                            language_for, normalize, path_reason, translation)
from .text import _utf8_size, anonymize, context_scan, find_pii_candidates, unexplained_replacement


_DOMAIN_RULES = {
    'Developer Tooling': r'coding assistant|code assistant|coding agent|copilot|developer tool|code editor|linter|debugger',
    'OS Kernel': r'linux kernel|operating system kernel|torvalds/linux|freebsd',
    'Embedded / Firmware': r'embedded|firmware|microcontroller|rtos|arduino',
    'AI Framework': r'agent framework|agent runtime|machine learning|deep learning|pytorch|tensorflow|llm|neural network',
    'Database': r'database|storage engine|key.value store|sqlite|mysql|postgres|redis|rocksdb',
    'Network Protocol': r'network protocol|http[23]?|tcp|quic|grpc|dns|websocket',
    'Distributed System': r'distributed|kubernetes|message queue|kafka|cluster scheduling',
    'Data Serialization': r'seriali[sz]ation|protobuf|json parser|yaml parser',
    'Programming Language Design': r'language (?:design|specification|semantics)',
    'Compiler / Language Toolchain': r'compiler|transpiler|toolchain|llvm|gcc',
    'Cryptography / Security': r'security|cryptograph\w*|encryption|authentication|openssl',
    'Web Framework': r'web framework|frontend framework|react|angular|vue|django|flask',
    'Compression / Codec': r'compress\w*|codec|zlib|zstd',
    'Graphics / Multimedia': r'graphics|rendering|multimedia|audio|video|ffmpeg|opengl',
    'Build & DevOps': r'build system|devops|deployment|ci/cd|cmake|docker|terraform',
    'Scientific Computing': r'scientific computing|numerical|numpy|scipy|linear algebra',
}
DOMAINS = set(_DOMAIN_RULES) | {'General Library', 'Other'}
TYPES = {'软件工程全生命周期长文档', '底层系统分析文本', '大型框架完整源码长文件', '开源项目源码长文件', '开源项目完整迭代记录'}
_MAJOR = {'torvalds/linux', 'kubernetes/kubernetes', 'pytorch/pytorch', 'tensorflow/tensorflow',
          'facebook/react', 'vuejs/core', 'angular/angular', 'postgres/postgres', 'redis/redis',
          'rust-lang/rust', 'golang/go', 'python/cpython', 'llvm/llvm-project', 'apache/kafka'}
_PROJECT = re.compile(r'[a-zA-Z0-9-]+/[a-zA-Z0-9._-]+')
_OID = re.compile(r'[a-f0-9]{40}')


class AssemblyRejected(ValueError):
    """Complete materials are ineligible under the content and filtering rules."""

    def __init__(self, message, *, reason_code=None, diagnostics=None):
        super().__init__(message)
        self.reason_code = reason_code
        self.diagnostics = diagnostics or {}


class BodyBelowTokenMinimum(AssemblyRejected):
    """The fully rendered UTF-8 body cannot reach the token minimum."""

    def __init__(self, body_bytes):
        super().__init__('Reference quality: bytes<token_min')
        self.body_bytes = body_bytes


class MissingPRFile(ValueError):
    """A non-deleted patch is absent from the platform's net change list."""


def _manifest_hints(data):
    """Extract lightweight description/keywords from root build manifests when GraphQL metadata is absent."""
    hints = []
    for f in data.get('files') or ():
        path = f.get('path') or ''
        if '/' in path or path not in {'Cargo.toml', 'pyproject.toml', 'package.json'}:
            continue
        body = (f.get('text') or '')[:8192]
        if not body:
            continue
        if path == 'Cargo.toml' or path == 'pyproject.toml':
            for m in re.finditer(r'(?m)^\s*(?:description|keywords)\s*=\s*(.+)$', body):
                hints.append(m.group(1))
        elif path == 'package.json':
            try:
                pkg = json.loads(body)
                if isinstance(pkg, dict):
                    hints.append(str(pkg.get('description') or ''))
                    if isinstance(pkg.get('keywords'), list):
                        hints.append(' '.join(str(x) for x in pkg['keywords']))
            except ValueError:
                pass
    return ' '.join(hints)


def _domain(data, row):
    for value in (row.get('domain'), data.get('domain')):
        if value in DOMAINS:
            return value
    if data['kind'] == 'pr':
        # An individual PR can change any README, including the project README.
        # Only use repository evidence frozen at collection, never the changed files.
        proof = row.get('boundary_note') or {}
        if isinstance(proof, str):
            proof = json.loads(proof)
        inherited = proof.get('repo_label', {}).get('domain')
        if inherited in DOMAINS:
            return inherited
        readme = (data.get('repository_readme') or {}).get('excerpt', '')
        manifests = ''
    else:
        readme = next((body[:4096] for f in data['files']
                       if '/' not in f['path'] and PurePosixPath(f['path']).stem.lower() == 'readme'
                       and (body := f.get('text'))), '')
        manifests = _manifest_hints(data)
    metadata = ((data.get('description') or '') + ' ' + ' '.join(data.get('topics') or [])).lower().replace('-', ' ').replace('_', ' ')
    for hints in (data['project'], metadata, manifests):
        for name, pattern in _DOMAIN_RULES.items():
            if hints and re.search(r'\b(?:' + pattern + r')\b', hints.lower().replace('-', ' ').replace('_', ' ')):
                return name
    # Repository metadata identifies terminal components before incidental README
    # references to videos or LLMs. Keep existing strong classifications above.
    if re.search(r'\bshell prompt\b|\bprompt for (?:any |the |your )?shell\b', metadata):
        return 'Developer Tooling'
    if re.search(r'\btui\b|\bterminal user interfaces?\b|\b(?:library|framework)\b.*\bterminal\b|'
                 r'\bterminal\b.*\b(?:library|framework)\b', metadata):
        return 'General Library'
    for name, pattern in _DOMAIN_RULES.items():
        if readme and re.search(r'\b(?:' + pattern + r')\b', readme.lower().replace('-', ' ').replace('_', ' ')):
            return name
    return 'General Library'


def _type(data, domain, language):
    if data['kind'] == 'pr':
        return '开源项目完整迭代记录'
    if language in DOCUMENTS:
        return '软件工程全生命周期长文档'
    if domain in {'OS Kernel', 'Embedded / Firmware'}:
        return '底层系统分析文本'
    if data.get('major') is True or (data.get('major') is None and data['project'].lower() in _MAJOR):
        return '大型框架完整源码长文件'
    return '开源项目源码长文件'


def _time(value):
    parsed = datetime.fromisoformat(value)
    return parsed.astimezone(timezone.utc) if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def _day(value):
    return _time(value).date().isoformat() if value else None


def _relative_path(path):
    if not path or any(p in ('', '.', '..') for p in path.split('/')) or re.search(r'[\x00-\x1f]', path):
        raise ValueError('Missing or invalid relative file path')
    return path


def _path(path):
    _relative_path(path)
    # npm/patch-package filenames contain @scope@version and look like an
    # email to the generic detector.  Only those numeric version tokens are
    # ignored, and only under a patches/ directory ending in .patch.
    check_path = path
    if 'patches' in path.split('/') and path.endswith('.patch'):
        check_path = re.sub(r'@[A-Za-z0-9_.-]+@\d[A-Za-z0-9_.+-]*', '', path)
    if categories := find_pii_candidates(check_path):
        raise AssemblyRejected('Private file path cannot be represented by a public source URL',
                               reason_code='private_file_path',
                               diagnostics={'privacy_signal': {'stage': 'file_path',
                                                              'pii_categories': sorted(categories)}})
    return path


def _fence(value, ext=''):
    ticks = '`' * (1 + max((len(s) for s in re.findall(r'`{3,}', value)), default=2))
    return ticks + ext + '\n' + value + ('' if value.endswith('\n') else '\n') + ticks


@dataclass(frozen=True)
class _AnonymizationPart:
    text: str
    language: str | None = None
    fence: str | None = None
    prose: bool = False
    workflow_paths: tuple = ()
    source_path: str | None = None


def _prose_part(text, original=None):
    # HTML or Markdown code may lose its delimiters during prose cleanup.
    plain = not re.search(r"`|~~~|<(?:code|pre)\b|::|(?m:^[ \t]*\||^(?: {4}|\t))",
                          text if original is None else original)
    return _AnonymizationPart(text, 'Markdown', prose=plain)


def _assembly_staging():
    from .store import runtime_work
    staging = runtime_work() / 'assembly-staging'
    staging.mkdir(parents=True, exist_ok=True)
    return staging


def _anonymize_parts(lines, aliases):
    gate = reference.checks()
    events, document_spans, code_spans, workflow_spans = [], [], [], []
    # Only the current file is rendered in memory. Full-body checks below still
    # need one string, materialized once after all parts have been written.
    if isinstance(lines, list):
        output = io.StringIO(newline="")
    else:
        output = tempfile.TemporaryFile(mode="w+", encoding="utf-8", newline="", dir=_assembly_staging())
    with output:
        return _anonymize_to(output, lines, aliases, gate, events, document_spans, code_spans, workflow_spans)


def _anonymize_to(output, lines, aliases, gate, events, document_spans, code_spans, workflow_spans):
    offset, position, note = 0, 0, None
    patch_spans, patch_source_paths, code_source_paths = [], [], []
    for line in lines:
        part = line if isinstance(line, _AnonymizationPart) else _AnonymizationPart(line)
        if not part.text:
            continue
        language = 'Diff' if part.fence == 'diff' else part.language
        original = part.text
        if gate:
            original = gate.C.neutralize_ctrl(gate.C.clean(original).rstrip('\n'))
        else:
            original = neutralize_ctrl(clean_text(original).rstrip('\n'))
        value, note = anonymize(original, language, aliases=aliases, plain_prose=part.prose,
                                equal_length=bool(gate))
        if gate:
            masked = reference.mask(value, gate, language=language)
            if masked != value:
                _, regions, error = context_scan(value, language) if language else ('', [], None)
                fence_prefix = _fence(value, part.fence).index('\n') + 1 if part.fence is not None else 0
                # Preserve exact changed offsets without retaining any PII excerpt.
                for change in re.finditer(r'[^\x00]+', ''.join('\x00' if a == b else 'x'
                                                              for a, b in zip(value, masked))):
                    begin, end = change.span()
                    region = next((r for r in regions if r['start_offset'] <= begin
                                   and r['end_offset'] >= end), None)
                    context = (region['kind'] if region else 'uncertain' if error or language == 'Diff'
                               else 'code' if language and language not in DOCUMENTS else 'prose')
                    first = offset + 1 + (part.fence is not None)
                    events.append(dict(line=first + value.count('\n', 0, begin),
                                       end_line=first + value.count('\n', 0, end),
                                       start_offset=position + fence_prefix + begin,
                                       end_offset=position + fence_prefix + end,
                                       category='reference_mask', context=context, source_language=language,
                                       numeric_redaction=value[begin:end].isdigit(), percent_encoded=False))
                value = masked
        start = offset + (part.fence is not None)
        for event in note['anonymization_events']:
            events.append(dict(event, line=event['line'] + start, end_line=event['end_line'] + start,
                               source_language=language))
        rendered = value if part.fence is None else _fence(value, part.fence)
        if part.fence == 'diff':
            begin = position + rendered.index('\n') + 1
            patch_spans.append([begin, begin + len(value)])
            patch_source_paths.append(part.source_path)
        if part.workflow_paths and part.fence is not None:
            begin = position + rendered.index('\n') + 1
            if part.fence == 'diff':
                headers = list(re.finditer(r'(?m)^diff --git a/(.+) b/(.+)$', value))
                for i, header in enumerate(headers):
                    if header[1] == header[2] and header[2] in part.workflow_paths:
                        end = headers[i + 1].start() if i + 1 < len(headers) else len(value)
                        workflow_spans.append([begin + header.start(), begin + end])
            else:
                workflow_spans.append([begin, begin + len(value)])
        if part.fence is not None and part.language in DOCUMENTS:
            begin = position + rendered.index('\n') + 1
            document_spans.append([begin, begin + len(value)])
        elif part.fence is not None and part.fence != 'diff' and part.language:
            begin = position + rendered.index('\n') + 1
            code_spans.append([begin, begin + len(value), part.language])
            code_source_paths.append(part.source_path)
        if position:
            output.write("\n\n")
        output.write(rendered)
        position += len(rendered) + 2
        offset += rendered.count('\n') + 2
    output.write('\n')
    output.seek(0)
    rendered = output.read()
    if '\x00' in rendered:
        raise ValueError('Invalid character in prose')
    note.update(document_spans=document_spans, code_spans=code_spans, patch_spans=patch_spans,
                code_source_paths=code_source_paths, patch_source_paths=patch_source_paths,
                _workflow_spans=workflow_spans, anonymization_events=events, semantic_change_review_required=any(
        event['context'] == 'string' or (event['category'] == 'reference_mask'
                                       and event['context'] in {'code', 'uncertain'}) for event in events))
    numeric_categories = {'phone', 'bank_card', 'cn_id', 'labelled_identifier'}
    # Redacting an executable number can invalidate a validity assertion or an
    # encoded expected payload. Do not infer safety from the masked end text.
    note['numeric_fixture_review_required'] = any(
        (event['category'] in numeric_categories or event.get('numeric_redaction'))
        and event['context'] in {'string', 'code', 'uncertain'}
        and event.get('source_language') and event.get('source_language') not in DOCUMENTS
        for event in events)
    note['reference_mask_semantic_review_required'] = any(
        event['category'] == 'reference_mask' and event['context'] in {'code', 'string', 'uncertain'}
        and event.get('source_language') and event.get('source_language') not in DOCUMENTS
        for event in events)
    unchanged_values = []
    for (category, identity) in aliases:
        if category not in numeric_categories:
            continue
        digits = re.sub(r'\D', '', identity)
        if len(digits) < 7:
            continue
        occurrences = len(re.findall(r'(?<!\d)' + re.escape(digits) + r'(?!\d)', rendered))
        if occurrences:
            unchanged_values.append(dict(category=category, unchanged_occurrences=occurrences))
    note['anonymization_mapping_review_required'] = bool(unchanged_values)
    if unchanged_values:
        note['anonymization_mapping_diagnostics'] = unchanged_values
    return rendered, note


def _source(data, row):
    kind, project, sha = data['kind'], data['project'], data['sha']
    if (kind not in ('repo', 'pr') or row['channel'] != 'GitHub' or kind != row['kind']
            or project.lower() != row['project'].lower() or not _PROJECT.fullmatch(project)
            or not _OID.fullmatch(sha)):
        raise ValueError('Material differs from registered source')
    base = 'https://github.com/' + project
    if kind == 'repo':
        key, url = 'repo', f'{base}/tree/{sha}'
    else:
        if type(data['number']) is not int or data['number'] <= 0:
            raise ValueError('Invalid PR number')
        key = f"pull/{data['number']}"
        url = f'{base}/{key}'
    proof = row.get('boundary_note') or {}
    if isinstance(proof, str):
        proof = json.loads(proof)
    if (row['native_key'] != key or (row.get('url') and row['url'].lower() != url.lower())
            or proof.get('file_count', len(data['files'])) != len(data['files'])
            or proof.get('commit_count', len(data.get('commits', []))) != len(data.get('commits', []))
            or proof.get('sha', sha) != sha or data.get('complete') is False):
        raise ValueError('Material does not match registered native key or fixed commit')
    return url, proof.get('upstream_restore')


class _SpoolFiles(Mapping):
    """Keep cleaned repository bodies on disk, retaining only their inventory."""
    def __init__(self, directory):
        self.directory, self.records = Path(directory), {}
        self.byte_sizes = []

    def __iter__(self):
        return iter(self.records)

    def __len__(self):
        return len(self.records)

    def __getitem__(self, path):
        target, record = self.records[path]
        with target.open(encoding='utf-8', newline='') as stream:
            return stream.read(), record

    def add(self, path, body, record):
        target = self.directory / str(len(self.records))
        with target.open('w', encoding='utf-8', newline='') as stream:
            stream.write(body)
        self.records[path] = target, record
        self.byte_sizes.append(_utf8_size(body))

    def metadata(self):
        return (record for _, record in self.records.values())


def _files(data, spool=None):
    """Filter before rendering, keeping the source byte denominator independent of cleanup."""
    gate = reference.checks()
    pr = data['kind'] == 'pr'
    included = _SpoolFiles(spool) if spool is not None else {}
    skipped, sizes, languages, stats, digests = {}, {}, Counter(), Counter(), set()
    for f in sorted(data['files'], key=lambda item: item['path'].encode()):
        path = _relative_path(f['path'])
        if path in sizes or f.get('sha', data['sha']) != data['sha']:
            raise ValueError('Duplicate path or different source commit')
        if pr and f.get('status') == 'removed':
            sizes[path] = 0
            continue
        raw = f.get('text')
        n = len(raw.encode()) if raw is not None else None
        size = sizes[path] = f.get('size', n)
        if (type(size) is not int or size < 0 or (n is not None and size != n)
                or (n is None and not f.get('why'))):
            raise ValueError('Missing file or inconsistent original length')
        language = language_for(path, raw)
        reason = path_reason(path, pr=pr) or f.get('why')
        if gate and not reason:
            reason = reference.file_issue(gate, path) or reference.file_issue(gate, path, gate.C.clean(raw))
        if pr and size > PR_FILE_LIMIT:
            reason = 'oversize'
        if not reason:
            body = normalize(raw)
            language = language_for(path, body)
            reason = content_reason(path, body)
            if language in DOCUMENTS - {'HTML', 'Jupyter Notebook'}:
                body = clean_prose(body, language=language)
            if not body.strip():
                reason = 'empty'
            if size > 8192:
                digest = sha256(body.encode()).digest()
                if not reason and digest in digests:
                    reason = 'duplicate'
                if not reason:
                    digests.add(digest)
        if reason:
            if f.get('required') or reason in {'missing', 'incomplete', 'truncated', 'fetch_failed'}:
                raise ValueError('Missing key file context')
            skipped[path] = reason
            continue
        _path(path)
        if pr and not _OID.fullmatch(f['blob']):
            raise ValueError('Missing post-file blob')
        if spool is None:
            included[path] = (body, f)
        else:
            included.add(path, body, f)
        if language:
            languages[language] += size
        if language == 'SQL' and re.search(r'(?im)^\s*(?:create|alter|drop)\s+(?:table|schema|view|index)\b', body):
            stats['ddl'] += 1
        elif language in DOCUMENTS:
            stats['documents'] += 1
        elif re.search(r'(?:^|[/_.-])(?:tests?|specs?|testing)(?:[/_.-]|$)', path.lower()):
            stats['tests'] += 1
        else:
            stats['other'] += 1
    language = max(languages, key=lambda name: (languages[name], name), default='Text')
    return included, skipped, sizes, language, dict(stats)


def _write_files(lines, files, parts, mentions, *, base=None):
    lines.extend(_file_lines(files, parts, mentions, base=base))


def _file_lines(files, parts, mentions, *, base=None):
    for path, (body, f) in files.items():
        if base:
            parts.append(dict(role='file', path=path, url=base + quote(path)))
            yield '## 文件: ' + path
        else:
            parts.append(dict(role='post-file', path=path, blob=f['blob']))
            yield '### ' + path
        ext = PurePosixPath(path).suffix[1:]
        language = language_for(path, body)
        if (mentions.participants and PurePosixPath(path).stem.lower() in ('authors', 'contributors')
                and any(line.strip().lower() in mentions.participants for line in body.splitlines())):
            # A bare credit can be both a real name and a login. Preserve attribution for review.
            mentions.review_required = True
            mentions.unresolved_identity_reviews.add('bare_participant_attribution')
        if language in DOCUMENTS:
            body = mentions.document(body, language=language)
        else:
            body = mentions.code(body, language, path=path)
        plain = language in {'Markdown', 'Text'} and _prose_part(body, f['text']).prose
        yield _AnonymizationPart(body, language, ext if re.fullmatch(r'[\w+-]+', ext) else '', plain,
                                 (path,) if reference.workflow_source(path) else (), path)


def _repo(data, url, files, skipped, sizes, mentions):
    if not files:
        raise AssemblyRejected('No eligible repository files')
    project, sha = data['project'], data['sha']
    owner, repo = project.split('/')
    parts, total = [], sum(sizes.values())
    kept = sum(sizes[p] for p in files)
    assets = sum(sizes[p] for p, why in skipped.items() if why == 'asset')
    directory = repo + '/\n' + '\n'.join('    ' + p for p in files)
    def lines():
        yield '# 仓库: ' + project
        yield '## 目录结构（深度优先遍历顺序，即下文各文件的顺序）'
        yield _fence(directory)
        yield from _file_lines(files, parts, mentions, base=f'https://github.com/{project}/blob/{sha}/')
        fields['author'] = (owner if data.get('owner_type') == 'Organization' else mentions.author(owner)) + ' Contributors'
    assembly = dict(method='repo-level', description='按完整相对路径的 UTF-8 字节升序列出目录和文件全文。',
                    order='depth-first', files_included=len(files), parts=parts,
                    coverage=kept/total, coverage_text=kept/(total-assets), asset_bytes=assets,
                    omitted_total=len(skipped), omitted_counts=dict(Counter(skipped.values())))
    unknown_sizes = sum(f.get('size_known') is False for f in data['files'])
    if unknown_sizes:
        assembly['description'] += f'字节覆盖率仅统计已知大小的文件；{unknown_sizes} 项省略文件大小未知。'
    if skipped:
        assembly.update(omitted_parts=list(skipped)[:2000])
        assembly['description'] += f'按文件筛选规则省略 {len(skipped)} 项。'
        if len(skipped) > 2000:
            assembly['omitted_listed'] = 2000
    records = files.metadata() if isinstance(files, _SpoolFiles) else (f for _, f in files.values())
    dates = [_day(f.get('first_date')) for f in records]
    earliest = min(dates) if all(dates) else None
    public_date = earliest if data.get('public_date_verified') is True else None
    fields = dict(source=f'GitHub: {project} ({sha[:12]}) 仓库级序列', url=url, assembly=assembly,
                  public_date=public_date, author=None)
    return lines(), fields


def change_kind(status, diff):
    if status in {'added', 'removed', 'deleted'} or '\n--- /dev/null' in diff or '\n+++ /dev/null' in diff:
        return 'one_sided'
    plus, minus, hunk = [], [], False
    for line in diff.split('\n'):
        if line.startswith('@@'):
            hunk = True
        elif hunk and line.startswith('+'):
            plus.append(line[1:])
        elif hunk and line.startswith('-'):
            minus.append(line[1:])
    count = max(len(plus), len(minus))
    if not count:
        return 'no_diff'
    if ''.join(''.join(plus).split()) == ''.join(''.join(minus).split()):
        return 'whitespace'
    return 'tiny' if count <= 2 else 'substantive'


_BOT_AUTHORS = frozenset({
    'dependabot', 'dependabot[bot]', 'dependabot-preview', 'dependabot-preview[bot]',
    'renovate', 'renovate[bot]', 'github-actions', 'github-actions[bot]',
    'pyup-bot', 'depfu', 'depfu[bot]', 'snyk-bot', 'greenkeeper', 'greenkeeper[bot]',
    'mergify', 'mergify[bot]', 'release-please', 'release-please[bot]',
    'pre-commit-ci', 'pre-commit-ci[bot]', 'allcontributors', 'allcontributors[bot]',
    'crowdin-bot', 'codecov', 'codecov[bot]',
})
_BOT_AUTHOR_RE = re.compile(r'(?:\[bot\]$|(?:^|[-_])(?:ro)?bot$)', re.I)
_HOUSEKEEPING_BASENAMES = frozenset({
    '.gitignore', '.gitattributes', '.dockerignore', '.npmignore', '.eslintignore',
    '.prettierignore', '.editorconfig', '.mailmap', '.all-contributorsrc',
    '.pre-commit-config.yaml', '.pre-commit-config.yml', '.codespellrc',
    '.typos.toml', '_typos.toml', 'codeowners',
})
_HOUSEKEEPING_PREFIXES = ('.github/', '.circleci/')
_HOUSEKEEPING_EXACT = frozenset({
    '.gitlab-ci.yml', '.travis.yml', '.markdownlint.json', '.markdownlint.yaml',
    '.markdownlint.yml', '.yamllint', '.yamllint.yml', '.yamllint.yaml',
})
_BADGE_LINE = re.compile(
    r'^\s*(?:\[!\[[^\]]*\]\([^)]+\)\]\([^)]+\)|!\[[^\]]*\]\([^)]*shields\.io[^)]*\)|'
    r'<a\b[^>]*>\s*<img\b[^>]*shields\.io[^>]*>\s*</a>|<img\b[^>]*shields\.io[^>]*>)\s*$',
    re.I,
)
_RELEASE_BASENAMES = frozenset({
    'pyproject.toml', 'cargo.toml', 'cargo.lock', 'package.json', 'package-lock.json',
    'yarn.lock', 'pnpm-lock.yaml', 'go.mod', 'go.sum', 'setup.py', 'setup.cfg',
    'pipfile', 'pipfile.lock', 'poetry.lock', 'uv.lock', 'gemfile', 'gemfile.lock',
    'pom.xml', 'build.gradle', 'build.gradle.kts', 'composer.json', 'composer.lock',
    'version', 'version.txt', 'version.py', 'version.go', 'version.rs', 'version.json',
    '__version__.py', '_version.py', 'flake.lock', 'mix.exs', 'mix.lock',
    'pubspec.yaml', 'pubspec.lock',
})
_CHANGELOG_STEM = re.compile(r'^(?:changelog|changes|history|releases|news)(?:[._-].*)?$', re.I)
_REQUIREMENTS_FILE = re.compile(r'^requirements(?:[._-].*)?\.txt$', re.I)
_RELEASE_TITLE = re.compile(
    r'^(?:'
    r'(?:chore|build|ci)?(?:\([^)]+\))?:?\s*(?:release|bump|prepare(?:\s+for)?)\s+(?:version\s+)?v?\d+\.\d+(?:\.\d+)?(?:[-+][\w.]+)?'
    r'|(?:chore|build)\(release\):\s*.*'
    r'|release\s+v?\d+\.\d+(?:\.\d+)?(?:[-+][\w.]+)?'
    r'|bump\s+version(?:\s+(?:to|from)\s+v?\d[\w.+-]*)*'
    r'|v?\d+\.\d+\.\d+(?:[-+][\w.]+)?'
    r'|(?:build|chore)\(deps(?:-dev)?\):\s*bump\s+.+\s+from\s+\S+\s+to\s+\S+(?:\s+in\s+.+)?'
    r'|bump\s+\S+\s+from\s+\S+\s+to\s+\S+(?:\s+in\s+.+)?'
    r'|(?:更新|升级|修改|发布)\s*版本(?:号)?(?:\s*(?:至|到|为)?\s*v?\d[\w.+-]*)?'
    r'|版本(?:号)?\s*(?:更新|升级|发布)(?:\s*v?\d[\w.+-]*)?'
    r')$',
    re.I,
)
_BOT_BUMP_TITLE = re.compile(
    r'^(?:(?:(?:build|chore|ci)\(deps(?:-dev)?\):\s*)?bump\s+.+\s+from\s+\S+\s+to\s+\S+(?:\s+in\s+.+)?'
    r'|\[pre-commit\.ci\]\s+auto\s+fixes.*'
    r'|(?:chore|style|ci)(?:\([^)]+\))?:\s*(?:auto[- ]?format|pre-commit\s+autoupdate).*)$',
    re.I,
)
_TRIVIAL_MIXED_GUARD = re.compile(
    r'\+|\b(?:regression|bugfix|feature|impl|support|completions?|refactor|perf|crash|panic|'
    r'security|cve|vulnerability|memory|leak|race|deadlock)\b'
    r'|(?:重构|新功能|新增功能|特性|性能优化|修复\s*bug|崩溃|死锁|内存泄漏|安全漏洞)',
    re.I,
)
_TRIVIAL_COMMENT_TITLE = re.compile(
    r'^(?:[^\w\s]+\s*)*(?:'
    r'(?:(?:docs|chore|style|cleanup)(?:\([^)]+\))?:\s*)?'
    r'(?:fix|correct|remove|clean(?:\s*up)?|update|resolve|address|align)\s+'
    r'(?:a\s+|some\s+|few\s+|minor\s+|various\s+|the\s+|more\s+)?'
    r'(?:(?:function|method|doc)\s+)?(?:comments?|formatting|whitespace)'
    r'(?:\s+(?:in|to|across|for|from|of|with)\s+[\w./ -]+)?'
    r'|(?:修复|修正|更新|清理|整理|对齐|修改)(?:部分|一些|若干)?(?:代码|函数|文档)?(?:注释|格式|空白|缩进)'
    r')\s*$',
    re.I,
)
_TRIVIAL_TYPO_TITLE = re.compile(
    r'^(?:[^\w\s]+\s*)*(?:'
    r'(?:(?:docs|chore|style|cleanup)(?:\([^)]+\))?:\s*)?(?:'
    r'(?:fix|correct|remove|clean(?:\s*up)?|update|resolve|address)\s+'
    r'(?:a\s+|some\s+|few\s+|minor\s+|various\s+|the\s+|more\s+)?'
    r'(?:typos?|spelling(?:\s+(?:errors?|mistakes?|issues?))?|misspellings?|'
    r'dead\s+links?|broken\s+links?|comment\s+typos?|doc(?:s|umentation)?\s+typos?|grammars?)'
    r'(?:\s+(?:in|to|across|for|from|of)\s+[\w./ -]+)?'
    r'|(?:typos?|dead\s+links?|broken\s+links?)(?:\s+(?:fix|fixes|cleanup))?)'
    r'|(?:修复|修正|更正|修改|清理|删除)(?:部分|一些|若干)?(?:文档|注释|代码)?(?:错别字|拼写错误|笔误|死链|失效链接|无效链接)'
    r')\s*$',
    re.I,
)
_TRIVIAL_FORMAT_TITLE = re.compile(
    r'^(?:[^\w\s]+\s*)*(?:'
    r'(?:(?:style|chore|format|lint)(?:\([^)]+\))?:\s*)?(?:'
    r'(?:run|apply|fix|auto[- ]?)?\s*(?:prettier|gofmt|goimports|rustfmt|cargo\s+fmt|clang-format|black|isort|ruff\s+format|eslint\s+--fix|yapf|autopep8|ktlint|spotless)'
    r'|(?:re)?format(?:\s+(?:code|files?|sources?|with\s+[\w.-]+))?'
    r'|(?:code\s+)?(?:formatting|style\s+(?:fix|cleanup)|lint\s+fix(?:es)?))'
    r'|(?:代码格式化|格式化代码|统一代码风格|格式整理)'
    r')\s*$',
    re.I,
)
_TRIVIAL_BADGE_TITLE = re.compile(
    r'^(?:[^\w\s]+\s*)*(?:(?:docs|chore|ci)(?:\([^)]+\))?:\s*)?'
    r'(?:(?:add|update|fix|remove|replace)\s+(?:readme\s+)?badges?|(?:更新|修复|添加|删除)\s*(?:readme\s*)?徽章)\s*$',
    re.I,
)
_FORMAT_PUNCT_RE = re.compile(r'[\s;,"\'`]+')
_COMMENT_LINE = re.compile(
    r'^\s*(?:///?!?|#(?![\[!]|(?:include|define|undef|ifdef|ifndef|if|elif|else|endif|'
    r'pragma|error|warning|line|region|endregion)\b)|/\*|\*|\*/|--|<!--|;;|%|REM\b)',
    re.I,
)


def _is_bot_author(author_key):
    return bool(author_key) and (author_key in _BOT_AUTHORS or bool(_BOT_AUTHOR_RE.search(author_key)))


def _is_housekeeping_file(path):
    lower = path.lower()
    if reference.workflow_source(path):
        return False
    if lower.startswith(_HOUSEKEEPING_PREFIXES) or lower in _HOUSEKEEPING_EXACT:
        return True
    name = PurePosixPath(lower).name
    return name in _HOUSEKEEPING_BASENAMES


def _is_release_or_dep_file(path):
    if _is_housekeeping_file(path):
        return True
    name = PurePosixPath(path).name.lower()
    return (name in _RELEASE_BASENAMES
            or bool(_CHANGELOG_STEM.match(name))
            or bool(_REQUIREMENTS_FILE.match(name))
            or name.endswith(('.gemspec', '.1')))


def _diff_changed_lines(diff):
    plus, minus, hunk = [], [], False
    for line in diff.split('\n'):
        if line.startswith('@@'):
            hunk = True
        elif hunk and line.startswith('+') and not line.startswith('+++ '):
            plus.append(line[1:])
        elif hunk and line.startswith('-') and not line.startswith('--- '):
            minus.append(line[1:])
    return plus, minus


def _is_doc_or_typo_config(path):
    name = PurePosixPath(path).name.lower()
    return (language_for(path) in DOCUMENTS
            or bool(_CHANGELOG_STEM.match(name))
            or name == '_typos.toml')


def _is_comment_only_diff(diff):
    plus, minus = _diff_changed_lines(diff)
    changed = [line for line in plus + minus if line.strip()]
    return all(_COMMENT_LINE.match(line) for line in changed)


def _is_format_only_diff(diff, path=None):
    """Reject formatting only with a syntax-aware proof, never stripped text."""
    plus, minus = _diff_changed_lines(diff)
    if not plus and not minus:
        return True
    if plus == minus:
        return True
    # A diff is not the whole source. Multiple hunks and indented fragments
    # cannot prove equivalence without their surrounding scopes.
    language = language_for(path or '')
    if sum(line.startswith('@@') for line in diff.splitlines()) != 1:
        return False
    if language != 'Python':
        if language not in {'JavaScript', 'TypeScript', 'C', 'C++', 'Java', 'C#', 'Rust', 'Go', 'Groovy', 'Kotlin'}:
            return False
        # Keep line boundaries (ASI), literal bytes, and greedy operator tokens.
        # Template/regex/JSX/preprocessor syntax needs a real parser, so abstain.
        def signature(lines):
            result = []
            token = re.compile(r"(?:\"(?:\\.|[^\"\\])*\"|'(?:\\.|[^'\\])*'|[\w$]+|"
                               r"===|!==|>>>|>>=|<<=|=>|==|!=|<=|>=|&&|\|\||\+\+|--|\+=|-=|\*=|"
                               r"\*\*|\?\?|\?\.|<<|>>|::|->|[^\s])")
            for line in lines:
                if any(mark in line for mark in ('`', '/', '#', '<', '\"\"\"', chr(39) * 3)):
                    return None
                values = token.findall(line)
                # Java/C# annotation-like strings and Rust raw strings can
                # change meaning across whitespace. Do not classify those.
                if re.search(r'''(?:[$@]|\b(?:r|b|br|rb))\s*["']''', line):
                    return None
                result.append(values)
            return result
        before, after = signature(minus), signature(plus)
        return before is not None and before == after
    try:
        before = ast.parse('\n'.join(minus))
        after = ast.parse('\n'.join(plus))
    except (SyntaxError, ValueError):
        return False
    return ast.dump(before, include_attributes=False) == ast.dump(after, include_attributes=False)


def _is_badge_only_diff(diff):
    plus, minus = _diff_changed_lines(diff)
    changed = [line for line in plus + minus if line.strip()]
    return bool(changed) and all(_BADGE_LINE.match(line) for line in changed)


def _is_minor_typo_diff(diff):
    """Spelling similarity cannot distinguish identifier or literal changes."""
    return _is_comment_only_diff(diff)


def trivial_pr_reason(title, author, patches, changes):
    """Return a canonical rejection tag for invalid/trivial PR changes, or None.

    `patches` is an iterable of `(path, diff)` pairs for all retained diffs.
    Never rejects solely on small diff size (`tiny`).
    """
    patch_list = list(patches)
    if patch_list and changes and set(changes) <= {'no_diff', 'whitespace'} and all(
            _is_format_only_diff(diff, path) for path, diff in patch_list):
        return 'trivial_whitespace_or_empty'

    title_text = (title or '').strip()
    author_key = (author or '').strip().lower()
    paths = [path for path, _ in patch_list]

    if reason := bot_pr_reason(title_text, author_key, paths):
        return reason

    if paths and all(_is_housekeeping_file(p) for p in paths):
        return 'ci_or_housekeeping_only'

    if patch_list and all(_is_housekeeping_file(p) or (
            reference.workflow_source(p) and _workflow_maintenance_diff(d)) for p, d in patch_list):
        return 'ci_or_housekeeping_only'

    if _RELEASE_TITLE.match(title_text) and paths and all(_is_release_or_dep_file(p) for p in paths):
        return 'release_or_bump_only'

    if title_text and not _TRIVIAL_MIXED_GUARD.search(title_text):
        if _TRIVIAL_BADGE_TITLE.match(title_text) and patch_list and all(
                _is_housekeeping_file(p) or _is_badge_only_diff(d) for p, d in patch_list):
            return 'ci_or_housekeeping_only'
        if _TRIVIAL_FORMAT_TITLE.match(title_text) and patch_list and all(
                _is_format_only_diff(d, p) for p, d in patch_list):
            return 'trivial_format_only'
        if _TRIVIAL_COMMENT_TITLE.match(title_text):
            if patch_list and all(_is_doc_or_typo_config(p) or _is_comment_only_diff(d) for p, d in patch_list):
                return 'trivial_typo_or_comment'
        elif _TRIVIAL_TYPO_TITLE.match(title_text):
            if patch_list and all(_is_doc_or_typo_config(p) or _is_minor_typo_diff(d) for p, d in patch_list):
                return 'trivial_typo_or_comment'

    return None


def bot_pr_reason(title, author, paths=()):
    """The same author plus title/path rule at inventory, details and assembly."""
    if _is_bot_author((author or '').strip().lower()) and (
            (paths and all(_is_release_or_dep_file(p) for p in paths))
            or _BOT_BUMP_TITLE.match((title or '').strip())):
        return 'bot_dependency_or_release'


def _workflow_maintenance_diff(diff):
    plus, minus = _diff_changed_lines(diff)
    if not plus and not minus:
        return False
    # Version-ref refreshes and comment/whitespace edits do not add workflow logic.
    def values(lines):
        return [re.sub(r'(?<!\w)v\d+(?:\.\d+)*(?!\w)', 'VERSION', line.strip())
                for line in lines if line.strip() and not line.lstrip().startswith('#')]
    return values(plus) == values(minus)


def patch_inventory(data):
    initial, latest = {}, {}
    for commit in data['commits']:
        for patch in commit['patches']:
            initial.setdefault(patch['path'], patch.get('before'))
            latest[patch['path']] = patch
    final = {f['path'] for f in data['files']}
    missing = {path: p.get('after') for path, p in latest.items()
               if path not in final and p.get('status') not in ('removed', 'deleted')
               and not p.get('merge_parent_sync') and not (initial[path] and initial[path] == p.get('after'))}
    return latest, missing


def _check_restore(data, missing, proof):
    merges = [c for c in data['commits'] if c.get('second_parent')]
    if not merges or not proof:
        raise MissingPRFile('Missing PR file at HEAD')
    base = proof['base']
    merged_base = (_OID.fullmatch(proof.get('merge_sha') or '')
                   and proof['merge_sha'] == data.get('merge_sha'))
    restored = proof['restored']
    if (not _OID.fullmatch(base) or (not merged_base and base != merges[-1]['second_parent'])
            or proof['head'] != data['sha']
            or proof['changes'] != {f['path']: f['status'] for f in data['files']}
            or set(restored) != set(missing)
            or any(not _OID.fullmatch(oid or '') or restored[path]['blob'] != oid
                   or restored[path]['mode'] not in ('100644', '100755') for path, oid in missing.items())):
        raise ValueError('Restored path evidence disagrees with PR')


def _rounds(data, files, skipped, omissions, restore):
    rounds, changes, paths, filtered = {}, Counter(), set(), set()
    if not data['commits'] or data['commits'][-1]['sha'] != data['sha']:
        raise ValueError('Missing PR head commit')
    final = {f['path']: f for f in data['files']}
    for commit in data['commits']:
        sha = commit['sha']
        if not _OID.fullmatch(sha) or sha in rounds:
            raise ValueError('Duplicate or invalid commit')
        patches = rounds[sha] = {}
        seen = set()
        for patch in commit['patches']:
            # A verified import from the other parent is internal evidence only.
            # Any rendered path, including a review on this import, still uses _path.
            sync = patch.get('merge_parent_sync')
            imported = bool(sync and sync == commit.get('second_parent') and _OID.fullmatch(sync))
            path = _relative_path(patch['path']) if imported else _path(patch['path'])
            if path in seen:
                raise ValueError('Duplicate file patch within a commit')
            seen.add(path)
            if sync:
                if path in final or not _OID.fullmatch(sync) or patch.get('diff'):
                    raise ValueError('Invalid imported merge path evidence')
                filtered.add(path)
                continue
            paths.add(path)
            diff = normalize(patch.get('diff') or '')
            why = skipped.get(path) or path_reason(path, pr=True) or patch.get('why')
            if not why and (gate := reference.checks()):
                why = reference.file_issue(gate, path)
            if (patch.get('size') or 0) > PR_FILE_LIMIT:
                why = 'oversize'
            if not why:
                payload = '\n'.join(line[1:] for line in diff.split('\n')
                                    if line.startswith(('+', '-', ' ')) and not line.startswith(('+++ ', '--- ')))
                why = content_reason(path, payload, patch=True)
            if why:
                omissions.append(dict(role='patch', path=path, why=why))
                filtered.add(path)
                continue
            if not diff.strip() or '\ndiff --git ' in diff:
                raise ValueError('Missing or combined file diff')
            patches[path] = diff
            changes[change_kind(patch.get('status'), diff)] += 1
    # A file added then removed, or a reverted change, need not appear in PR.files.
    latest, missing = patch_inventory(data)
    # For a merged branch tip, the last diff against its first parent may be
    # the entire PR. An earlier change on the second parent can be discarded
    # by conflict resolution without showing up in that first-parent diff.
    tip = data['commits'][-1]
    complete_merge = (len(data['commits']) >= 2 and data.get('merge_sha') == tip['sha']
                      and tip.get('second_parent') == data['commits'][-2]['sha']
                      and _OID.fullmatch(tip.get('parent') or '')
                      and tip['parent'] != tip['second_parent']
                      and {p['path'] for p in tip['patches']} == set(final))
    if missing and not complete_merge:
        _check_restore(data, missing, restore)
    for path, patch in latest.items():
        removed = patch.get('status') in ('removed', 'deleted')
        item = final.get(path)
        if item and (removed != (item.get('status') == 'removed') or (
                not removed and patch.get('after') and patch['after'] != item.get('blob'))):
            raise ValueError('Patch and HEAD inventory disagree')
    if paths and all(translation(p) for p in paths):
        raise AssemblyRejected('Translation-only PR')
    if paths and not final:
        raise AssemblyRejected('Trivial PR change (empty_net_change): net file changes are empty')
    if paths and not any(rounds.values()):
        raise AssemblyRejected('No eligible PR file diffs')
    if not any(rounds.values()) or not set(final).issubset(paths):
        raise ValueError('Missing key PR change context')
    retained_pairs = [(path, diff) for patches in rounds.values() for path, diff in patches.items()]
    trivial = trivial_pr_reason(data.get('title'), data.get('author'), retained_pairs, changes)
    if trivial:
        raise AssemblyRejected(f'Trivial PR change ({trivial}): {data.get("title") or ""}')
    return rounds, dict(changes), filtered


def review_hunk_allowed(path, skipped, filtered, *, matched):
    """For a path with filtered rounds, quote only a known retained patch."""
    if path in skipped or (path in filtered and not matched) or path_reason(path, pr=True):
        return False
    gate = reference.checks()
    return not (gate and reference.file_issue(gate, path))


_BENIGN_OMISSION = frozenset({
    'asset', 'binary', 'lock', 'dependency', 'distribution', 'generated', 'translation_data',
    'minified', 'repetition', 'empty', 'duplicate', 'symlink', 'submodule',
})


def _repo_key_omissions(data, files, skipped, sizes):
    """Flag omitted native implementation referenced by retained repository text.

    External dependencies, reproducible generated output and non-text assets
    remain valid omissions. A local import is evidence for review, not proof
    that every omitted file must be restored.
    """
    candidates = {}
    for entry in data['files']:
        path = entry['path']
        why = skipped.get(path)
        if not why or why in _BENIGN_OMISSION or path_reason(path):
            continue
        if why.startswith(('boilerplate:', 'data_table:', 'generated_', 'bundled_', 'credential_')):
            continue
        language = language_for(path)
        if language or reference.workflow_source(path):
            candidates[path] = dict(path=path, why=why, size=sizes.get(path, 0))
    if not candidates:
        return []
    evidence = {}
    extensions = ('', '.js', '.ts', '.tsx', '.jsx', '.mjs', '.cjs', '.lua', '.py', '.go',
                  '.json', '.sh', '/index.js', '/index.ts', '/__init__.py')
    for source, (body, _) in files.items():
        if language_for(source, body) in DOCUMENTS - {'HTML'}:
            continue
        read_targets = {m[1] for m in re.finditer(
            r'''(?:\b(?:open|readFile(?:Sync)?|read_text|read_to_string|require)\s*\(\s*|\bfrom\s+|\binclude\s+)[rbu]?["']([\w@./-]+)["']''',
            body)}
        # Literal local paths and imports only. Never infer an external package
        # missing merely from the presence of an import statement.
        tokens = {(m[0], False) for m in re.finditer(r'''[^\s"'`<>{}()\[\],;:=]+''', body)
                  if '/' in m[0] and re.fullmatch(r'[\w@./-]+', m[0])}
        tokens.update((m[1], True) for m in re.finditer(
            r'''\brequire\s*\(\s*["']([\w.-]+)["']''', body))
        for token, module_import in tokens:
            roots = {token, posixpath.normpath(posixpath.join(posixpath.dirname(source), token))}
            if module_import:
                module = token.replace('.', '/')
                roots.update((module, 'lua/' + module))
            for root in roots:
                for suffix in extensions:
                    target = root + suffix
                    if target in candidates and target != source:
                        if language_for(target) in DOCUMENTS and token not in read_targets:
                            continue
                        evidence.setdefault(target, set()).add(source)
    for path in candidates:
        if '.template.config' in PurePosixPath(path).parts:
            evidence.setdefault(path, set()).add('native_template_configuration')
    return [dict(candidates[path], referenced_by=sorted(sources))
            for path, sources in sorted(evidence.items())]


def _check_omitted_context(data, files, skipped, sizes, omitted, rounds):
    """Distinguish benign asset/deletion omissions from omitted core source/patch context."""
    title_lower = (data.get('title') or '').lower()
    body_lower = (data.get('body') or '').lower()
    omitted_patches = {entry['path']: entry for entry in omitted if entry.get('role') == 'patch' and 'path' in entry}
    # Deleted/reverted paths have no HEAD file and therefore never enter
    # skipped. Their filtered patch still belongs to the context inventory.
    omissions = dict(skipped)
    context_sizes = dict(sizes)
    for path, entry in omitted_patches.items():
        if path not in files:
            omissions.setdefault(path, entry['why'])
        context_sizes[path] = max(context_sizes.get(path, 0), entry.get('size') or 0)
    for commit in data.get('commits', []):
        for patch in commit['patches']:
            path = patch['path']
            if path in omitted_patches:
                context_sizes[path] = max(context_sizes.get(path, 0), patch.get('size') or
                                          len((patch.get('diff') or '').encode()))
    key_candidates = []
    confirmed = []
    non_benign_total = sum(
        context_sizes.get(path, 0) for path in context_sizes
        if omissions.get(path) not in _BENIGN_OMISSION and not path_reason(path, pr=True)
    )
    retained_patches = any(rounds.values())
    for path, why in omissions.items():
        if why in _BENIGN_OMISSION or path_reason(path, pr=True):
            continue
        if path not in omitted_patches:
            continue
        base = PurePosixPath(path).name.lower()
        in_title = (path.lower() in title_lower) or (len(base) >= 4 and bool(re.search(r'(?<![\w.-])' + re.escape(base) + r'(?![\w.-])', title_lower)))
        in_body = path.lower() in body_lower
        share = context_sizes.get(path, 0) / non_benign_total if non_benign_total else 0
        if in_title or (not files and not retained_patches):
            confirmed.append(path)
        elif in_body or share >= 0.5:
            key_candidates.append(dict(path=path, why=why, size=context_sizes.get(path, 0), byte_share=round(share, 4)))
    if confirmed:
        raise AssemblyRejected('Missing key PR context: ' + ', '.join(sorted(confirmed)))
    return key_candidates


def _pr(data, url, files, skipped, sizes, mentions, restore):
    number, project = data['number'], data['project']
    key = f'pull/{number}'
    if (not data.get('merged_at') or data.get('merged') is False
            or (data.get('created_at') and _time(data['created_at']) > _time(data['merged_at']))):
        raise ValueError('Expected merged PR with verified dates')
    omitted = list(data.get('omitted_parts') or [])
    if any(o.get('critical') or o['role'] in ('commits', 'files') for o in omitted):
        raise ValueError('Missing critical PR context')
    omitted.extend(dict(role='post-file', path=p, why=why) for p, why in skipped.items())
    # Public PR omission records retain real paths, including pre-existing
    # source omissions and post-files that never enter a retained patch.
    for entry in omitted:
        if 'path' in entry:
            _path(entry['path'])
    rounds, changes, filtered = _rounds(data, files, skipped, omitted, restore)
    key_omissions = _check_omitted_context(data, files, skipped, sizes, omitted, rounds)
    # A reviewer may appear in a bot's summary before their own review. Do not
    # preallocate aliases here: keep numbering in the original rendering order.
    participants = mentions.participants = {item['author'].lower() for group in (
        [data], data['comments'], data['reviews'], data['review_comments'], data['issues'],
        *(issue['comments'] for issue in data['issues'])) for item in group if item.get('author')}

    def prose(body):
        result = mentions.document(clean_prose(body, discussion=True),
                                   participants=participants)
        if unexplained_replacement(result):
            raise ValueError('Invalid encoding in PR text')
        return result

    def comments(entries, heading=None):
        for c in sorted(entries, key=lambda item: _time(item['created_at'])):
            body = clean_prose(c['body'], discussion=True)
            if not body.strip():
                continue
            by = mentions.author(c.get('author'))
            body = mentions.document(body, participants=participants)
            if unexplained_replacement(body):
                raise ValueError('Invalid encoding in PR comment')
            if heading:
                lines.append(heading)
                heading = None
            lines.append('---\n' + (f'**{by}** ' if by else '') + f"({_day(c['created_at'])}):")
            if 'path' in c:
                path = _path(c['path'])
                lines.append(f'（针对 {path}）')
                if c.get('diff_hunk') and review_hunk_allowed(
                        path, skipped, filtered, matched=path in rounds.get(c['oid'], ())):
                    lines.append(_AnonymizationPart(mentions.patch(path, normalize(c['diff_hunk'])),
                                                    fence='diff', source_path=path))
            lines.append(_prose_part(body, c['body']))

    pr_author = mentions.author(data.get('author'))
    title = prose(data['title']).strip()
    if not title or '\n' in title:
        raise ValueError('Missing PR title')
    lines = [_prose_part(f'# PR: {project}#{number} — {title}', data['title'])]
    parts, seen_issues = [], set()
    reviews = [c.get('id') for field in ('comments','reviews','review_comments') for c in data[field] if c.get('id')]
    if len(reviews) != len(set(reviews)):
        raise ValueError('Duplicate PR comment or review')
    if data['issues']:
        lines.append('## 关联 Issue')
    for issue in data['issues']:
        repo, n = issue.get('project', project), issue['number']
        if (not _PROJECT.fullmatch(repo) or type(n) is not int or n < 1 or (repo, n) in seen_issues
                or not issue['title'].strip() or not any(
                    (data.get('pr_id') and (event.get('closer') or {}).get('id') == data['pr_id']) or
                    (data.get('merge_sha') and (event.get('closer') or {}).get('oid') == data['merge_sha'])
                    for event in issue.get('closure', []))):
            raise ValueError('Invalid or duplicate linked issue')
        seen_issues.add((repo, n))
        target = f'https://github.com/{repo}/issues/{n}'
        part = dict(role='linked-issue', path=f'issue/{n}', url=target)
        if issue['comments']:
            part['n'] = len(issue['comments'])
        parts.append(part)
        lines.extend([_prose_part(f"### Issue #{n} — {prose(issue['title'])}", issue['title']),
                      _prose_part(prose(issue['body']), issue['body'])])
        comments(issue['comments'])
    lines.extend(['## 变更说明', _prose_part(prose(data['body']), data['body'])])
    parts.append(dict(role='pr-body', path=key, url=url))
    grouped = defaultdict(list)
    grouped[None].extend(data['comments'])
    for field, role, suffix, ref in (('comments', 'discussion', 'comments', None),
                                     ('reviews', 'review', 'reviews', 'commit'),
                                     ('review_comments', 'review-comment', 'review-comments', 'originalCommit')):
        if data[field]:
            parts.append(dict(role=role, path=f'{key}/{suffix}', n=len(data[field])))
        if not ref:
            continue
        for review in data[field]:
            oid = (review.get(ref) or {}).get('oid')
            retained = rounds.get(oid)
            if field == 'review_comments' and review['path'] not in (retained or {}):
                retained = False
            grouped[oid if retained else None].append(dict(review, oid=oid))
    comments(grouped[None], '## 评审讨论')
    lines.append('## 变更轮次')
    for i, c in enumerate(data['commits'], 1):
        oid = c['sha']
        message = prose(c['message'])
        subject, _, rest = message.partition('\n')
        lines.append(_prose_part(f'### 第 {i} 轮' + (' — ' + subject if subject else ''), c['message']))
        lines.append(_prose_part(rest, c['message']))
        parts.append(dict(role='commit', path=oid, desc=subject or None))
        if rounds[oid]:
            patches = [mentions.patch(path, diff) for path, diff in rounds[oid].items()]
            parts.append(dict(role='patch', path=oid, n=len(patches)))
            lines.append(_AnonymizationPart('\n'.join(diff.rstrip('\n') for diff in patches), fence='diff',
                         workflow_paths=tuple(path for path in rounds[oid] if reference.workflow_source(path))))
        comments(grouped[oid], '#### 本轮评审')
    if files:
        lines.append('## 变更后的文件')
        _write_files(lines, files, parts, mentions)
    assembly = dict(method='pull-request', description='按问题、说明、讨论、提交及对应评审、末次变更文件组织。',
                    merged_date=_day(data['merged_at']), parts=parts, change_kinds=changes)
    if omitted:
        assembly.update(omitted_parts=omitted)
        assembly['description'] += f'省略 {len(omitted)} 项，原因逐项列于 omitted_parts。'
    return lines, dict(retained_patches=[[sha, path] for sha, paths in rounds.items() for path in paths],
                       source=f'GitHub PR: {project}#{number}', url=url, author=pr_author, assembly=assembly,
                       public_date=_day(data.get('created_at')) if data.get('public_date_verified') is True else None,
                       _key_omissions=key_omissions)


def _build(row, data):
    if data['kind'] == 'repo':
        with tempfile.TemporaryDirectory(prefix='datacollect-repo-clean-', dir=_assembly_staging()) as spool:
            return _build_material(row, data, spool=spool)
    return _build_material(row, data)


def _build_material(row, data, *, spool=None):
    url, restore = _source(data, row)
    files, skipped, sizes, language, stats = _files(data, spool=spool)
    from .repo_policy import grouped
    from .engineering import documentation_only_pr, repository_evidence
    if data['kind'] == 'repo':
        engineering = repository_evidence(files.metadata() if isinstance(files, _SpoolFiles)
                                          else (f for _, f in files.values()),
                                          body_for=lambda path: files[path][0])
        if (not engineering['passed'] and
                (grouped() or engineering['reason'] == 'non_engineering_learning_collection')):
            raise AssemblyRejected('Repository engineering boundary: ' + engineering['reason'])
    elif grouped() and documentation_only_pr(data):
        raise AssemblyRejected('Documentation-only PR')
    mentions, aliases = Mentions(data['project']), {}
    mentions.learn_sources(data)
    if data['kind'] == 'repo':
        lines, fields = _repo(data, url, files, skipped, sizes, mentions)
        fields['retained_patches'] = []
        key_omissions = _repo_key_omissions(data, files, skipped, sizes)
    else:
        lines, fields = _pr(data, url, files, skipped, sizes, mentions, restore)
        key_omissions = fields.pop('_key_omissions', [])
    domain = _domain(data, row)
    fields.update(domain=domain, type=_type(data, domain, language), primary_language=language,
                  is_truncated=bool(fields['assembly'].get('omitted_parts')), file_stats=stats)

    text, note = _anonymize_parts(lines, aliases)
    # Public omission metadata must not reveal a path that was never included
    # in the body. The ordinal refers to the fixed original's UTF-8 path order;
    # filtering, licensing and key-context checks above still use real paths.
    if data['kind'] == 'repo':
        all_paths = sorted((f['path'] for f in data['files']), key=lambda path: path.encode())
        reserved = set(all_paths)
        rights_paths = {entry.get('path') for entry in (*data.get('licenses', ()),
                                                      *data.get('license_manifests', ()))}
        rights_paths.update((entry.get('resolved') or {}).get('path')
                            for entry in data.get('licenses', ()))
        replacements, omissions = {}, []
        for index, path in enumerate(all_paths, 1):
            if path not in skipped:
                continue
            try:
                _path(path)
            except AssemblyRejected as exc:
                if path in rights_paths or any(item['path'] == path for item in key_omissions):
                    raise
                alias = f'ANON_OMITTED_PATH_{index}'
                while alias in reserved:
                    alias = '_' + alias
                reserved.add(alias)
                replacements[path] = alias
                omissions.append(dict(source_file_index=index, public_path=alias,
                                      pii_categories=exc.diagnostics['privacy_signal']['pii_categories']))
        if replacements:
            fields['assembly']['omitted_parts'] = [replacements.get(path, path)
                                                    for path in fields['assembly']['omitted_parts']]
            note['anonymized_omitted_paths'] = omissions
    workflow_spans = note.pop('_workflow_spans', ())
    gate = reference.checks()
    for part in fields['assembly']['parts']:
        if part.get('desc'):
            desc = mentions.document(part['desc'], participants=mentions.participants)
            part['desc'] = anonymize(desc, aliases=aliases, plain_prose=True, equal_length=bool(gate))[0]
    if gate:
        if include_context := reference.template_include_context(
                files, max_unresolved=gate.Q.MAX_UNRESOLVED_INCLUDE):
            note['context_review_required'] = True
            note['template_include_context'] = include_context
        fields = gate.C._map_str(gate.C.neutralize_all(fields), lambda value: reference.mask(value, gate))
        part_sizes = (files.byte_sizes if isinstance(files, _SpoolFiles)
                      else [_utf8_size(body) for body, _ in files.values()])
        text_bytes = _utf8_size(text)
        issue = reference.record_issue(gate, text, fields, part_sizes, text_bytes,
                                       workflow_spans=workflow_spans)
        if issue:
            if issue == 'bytes<token_min':
                raise BodyBelowTokenMinimum(text_bytes)
            raise AssemblyRejected('Reference quality: ' + issue)
        if signals := reference.review_signals(gate, text, fields, part_sizes):
            note['observed_reference_signals'] = signals
        note['cleaning_status'] = reference.measured(fields, text, deduplicated=False)
        if not note['cleaning_status']['format_normalized'] or not note['cleaning_status']['denoised']:
            profile = gate.NZ.profile_for_meta(fields)
            raise AssemblyRejected('Reference noise or format', reason_code='reference_noise_or_format',
                                   diagnostics={'residual_noise': reference.noise_issues(gate, text, fields),
                                                'format_issues': gate.NZ.format_issues(text, profile)})
    else:
        fields = neutralize_all(fields)
        note['cleaning_status'] = measure_cleaning_status(fields, text, deduplicated=False)
        if not note['cleaning_status']['format_normalized'] or not note['cleaning_status']['denoised']:
            profile = profile_for_meta(fields)
            raise AssemblyRejected('Cleaning status after normalization is not clean',
                                   reason_code='reference_noise_or_format',
                                   diagnostics={'residual_noise': residual_noise(text, profile, meta=fields),
                                                'format_issues': format_issues(text, profile)})
    text_pii = find_pii_candidates(text)
    field_pii = find_pii_candidates(json.dumps(fields, ensure_ascii=False))
    if text_pii or field_pii:
        raise AssemblyRejected('Residual personal information in text or metadata', reason_code='privacy_signal',
                               diagnostics={'privacy_signal': {'stage': 'assembled_body',
                                                              'pii_categories': sorted(text_pii | field_pii),
                                                              'pii_text': bool(text_pii),
                                                              'pii_fields': bool(field_pii)}})
    # This flag records that any reference mask ran, including prose/comments.
    # Executable code/string/uncertain changes are separately gated by
    # reference_mask_semantic_review_required; do not turn all masks into holds.
    note.update(fields, denoising='Per-file filtering and mail/web cleanup outside source blocks',
                anonymized_users=len(set(mentions.users.values())), mention_review_required=mentions.review_required,
                identity_semantic_review_required=getattr(mentions, 'semantic_review_required', False),
                unresolved_identity_reviews=sorted(mentions.unresolved_identity_reviews),
                reference_mask_review_required=any(event['category'] == 'reference_mask'
                                                  for event in note['anonymization_events']))
    if key_omissions:
        note['context_review_required'] = True
        note['omitted_key_candidates'] = key_omissions
    if data['kind'] == 'pr' and len(files) < 2:
        note['single_or_zero_post_file_review'] = True
    return text, note


def build_parsed(row, data):
    """Build from an already-decoded GitHub material dict to avoid duplicate JSON parsing."""
    try:
        return _build(row, data)
    except (KeyError, TypeError, AttributeError, IndexError) as exc:
        raise ValueError(f'Incomplete or malformed GitHub material ({type(exc).__name__})') from exc


def build(row, raw: bytes):
    """Return final text and reproducible processing evidence. Count tokens on this text only."""
    return build_parsed(row, json.loads(raw.decode('utf-8')))
