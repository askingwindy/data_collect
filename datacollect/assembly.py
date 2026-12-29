"""Rebuild one GitHub repository or merged pull request from its retained material."""
from collections import Counter, defaultdict
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import io
from pathlib import Path, PurePosixPath
import tempfile
import re
from urllib.parse import quote

from . import pr_checks, reference, repo_checks
from .cleaning import clean_text, neutralize_ctrl
from .errors import AssemblyRejected
from .source_filter import DOCUMENTS, Mentions, clean_prose, language_for, normalize
from .text import _utf8_size, anonymize, context_scan, unexplained_replacement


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


def _created_day(value):
    """Use the platform creation date only when it is a valid ISO calendar value."""
    if not isinstance(value, str) or not re.match(r'^\d{4}-\d{2}-\d{2}(?:T|$)', value):
        return None
    try:
        return _day(value)
    except (ValueError, TypeError, OverflowError):
        return None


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


_DATA_URI_BLOB = re.compile(r'data:[A-Za-z0-9.+-]+/[A-Za-z0-9.+-]+(?:;[A-Za-z0-9=.+-]+)*;base64,[A-Za-z0-9+/=]{80,}')
_LONG_BASE64_LINE = re.compile(r'(?m)^[ \t]*[A-Za-z0-9+/]{512,}={0,2}[ \t]*$')


def _strip_encoded_blobs(text):
    """Replace embedded base64 data-URIs and raw base64 walls in prose/comments."""
    if not text or (';base64,' not in text and len(text) < 512):
        return text
    text = _DATA_URI_BLOB.sub('[encoded data omitted]', text)
    if len(text) >= 512:
        text = _LONG_BASE64_LINE.sub('[encoded data omitted]', text)
    return text


def _files(data, spool=None):
    """Filter before rendering, keeping the source byte denominator independent of cleanup."""
    gate = reference.checks()
    pr = data['kind'] == 'pr'
    rules = pr_checks if pr else repo_checks
    included = _SpoolFiles(spool) if spool is not None else {}
    skipped, sizes, languages, stats, digests = {}, {}, Counter(), Counter(), set()
    for f in sorted(data['files'], key=lambda item: item['path'].encode()):
        path = rules._relative_path(f['path'])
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
        reason, body, language = rules.filter_file(f, path, raw, size, digests, gate)
        if reason:
            skipped[path] = reason
            continue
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


def _pr(data, url, files, skipped, sizes, mentions, restore):
    number, project = data['number'], data['project']
    key = f'pull/{number}'
    if (not data.get('merged_at') or data.get('merged') is False
            or (data.get('created_at') and _time(data['created_at']) > _time(data['merged_at']))):
        raise ValueError('Expected merged PR with verified dates')
    pr_checks.check_native_changes(data)
    omitted = list(data.get('omitted_parts') or [])
    if any(o.get('critical') or o['role'] in ('commits', 'files') for o in omitted):
        raise ValueError('Missing critical PR context')
    omitted.extend(dict(role='post-file', path=p, why=why) for p, why in skipped.items())
    # Public PR omission records retain real paths, including pre-existing
    # source omissions and post-files that never enter a retained patch.
    # Omitted private_file_path entries are anonymized rather than failing the PR.
    for index, entry in enumerate(omitted, 1):
        if 'path' in entry:
            try:
                pr_checks._path(entry['path'])
            except AssemblyRejected as exc:
                if exc.reason_code != 'private_file_path':
                    raise
                entry['path'] = f'ANON_OMITTED_PATH_{index}'
    rounds, changes, filtered = pr_checks._rounds(data, files, skipped, omitted, restore)
    key_omissions = pr_checks.check_omitted_context(data, files, skipped, sizes, omitted, rounds)
    # A reviewer may appear in a bot's summary before their own review. Do not
    # preallocate aliases here: keep numbering in the original rendering order.
    participants = mentions.participants = {item['author'].lower() for group in (
        [data], data['comments'], data['reviews'], data['review_comments'], data['issues'],
        *(issue['comments'] for issue in data['issues'])) for item in group if item.get('author')}

    def prose(body):
        result = mentions.document(_strip_encoded_blobs(clean_prose(body, discussion=True)),
                                   participants=participants)
        if unexplained_replacement(result):
            raise ValueError('Invalid encoding in PR text')
        return result

    def comments(entries, heading=None):
        for c in sorted(entries, key=lambda item: _time(item['created_at'])):
            body = _strip_encoded_blobs(clean_prose(c['body'], discussion=True))
            state = review_states.get(c.get('id'))
            if not body.strip() and state:
                body = '（评审结论：' + state + '）'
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
                path = pr_checks._path(c['path'])
                lines.append(f'（针对 {path}）')
                if c.get('diff_hunk') and pr_checks.review_hunk_allowed(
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
    review_states = {c['id']: c['state'] for c in data['reviews'] if c.get('id')
                     and c.get('state') in {'APPROVED', 'CHANGES_REQUESTED', 'COMMENTED', 'DISMISSED'}}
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
                       public_date=_created_day(data.get('created_at')),
                       _key_omissions=key_omissions)


def _build(row, data):
    if data['kind'] == 'repo':
        with tempfile.TemporaryDirectory(prefix='datacollect-repo-clean-', dir=_assembly_staging()) as spool:
            return _build_material(row, data, spool=spool)
    return _build_material(row, data)


def _build_material(row, data, *, spool=None):
    url, restore = _source(data, row)
    files, skipped, sizes, language, stats = _files(data, spool=spool)
    if data['kind'] == 'repo':
        rules = repo_checks
        records = files.metadata() if isinstance(files, _SpoolFiles) else (f for _, f in files.values())
        rules.check_engineering(records, body_for=lambda path: files[path][0])
    else:
        rules = pr_checks
        rules.check_engineering(data)
    mentions, aliases = Mentions(data['project']), {}
    mentions.learn_sources(data)
    if data['kind'] == 'repo':
        lines, fields = _repo(data, url, files, skipped, sizes, mentions)
        fields['retained_patches'] = []
        key_omissions = repo_checks.key_omissions(data, files, skipped, sizes)
    else:
        lines, fields = _pr(data, url, files, skipped, sizes, mentions, restore)
        key_omissions = fields.pop('_key_omissions', [])
    domain = _domain(data, row)
    fields.update(domain=domain, type=_type(data, domain, language), primary_language=language,
                  is_truncated=bool(fields['assembly'].get('omitted_parts')), file_stats=stats)

    text, note = _anonymize_parts(lines, aliases)
    if data['kind'] == 'pr':
        pr_checks.check_history(text, fields)
    # Public omission metadata must not reveal a path that was never included
    # in the body. The ordinal refers to the fixed original's UTF-8 path order;
    # filtering, licensing and key-context checks above still use real paths.
    if data['kind'] == 'repo':
        repo_checks.mask_omitted_paths(data, skipped, key_omissions, fields, note)
    workflow_spans = note.pop('_workflow_spans', ())
    gate = reference.checks()
    for part in fields['assembly']['parts']:
        if part.get('desc'):
            desc = mentions.document(part['desc'], participants=mentions.participants)
            part['desc'] = anonymize(desc, aliases=aliases, plain_prose=True, equal_length=bool(gate))[0]
    fields = rules.check_assembled(gate, fields, text, note, files, workflow_spans)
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
