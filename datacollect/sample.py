"""Customer record construction and decoded JSON checks independent of the ledger."""
from datetime import date
import json
import re
from urllib.parse import quote

from . import assembly, reference, pr_checks, repo_checks
from .source_filter import CONFIG_FORMATS, LANGUAGES
from .text import find_pii_candidates, utf8_digest


META_FIELDS = ('source', 'domain', 'primary_language', 'token_count', 'type', 'public_date',
               'url', 'author', 'vuln_related', 'is_truncated', 'cleaning_status', 'assembly')
_PROJECT = r'[A-Za-z0-9-]+/[A-Za-z0-9_.-]+'
_SHA = r'[0-9a-f]{40}'


FILE_CATEGORIES = ('documents', 'tests', 'ddl', 'other')


def file_counts(note):
    """Count file occurrences, excluding patches and other non-file assembly roles."""
    stats = note.get('file_stats')
    manifest = note.get('assembly')
    parts = manifest.get('parts') if isinstance(manifest, dict) else None
    if (not isinstance(stats, dict) or not stats.keys() <= set(FILE_CATEGORIES)
            or any(type(n) is not int or n < 0 for n in stats.values())
            or not isinstance(parts, list) or not parts or not all(isinstance(p, dict) for p in parts)
            or sum(stats.values()) != sum(p.get('role') in ('file', 'post-file') for p in parts)):
        raise ValueError('Missing or inconsistent file category evidence')
    return {name: stats.get(name, 0) for name in FILE_CATEGORIES}


def _require(valid, field):
    if not valid:
        raise ValueError('Invalid ' + field)


def _string(value):
    return isinstance(value, str) and value.strip() and value.strip().lower() != 'null'


def _positive(value):
    return type(value) is int and value > 0


def _date(value):
    return isinstance(value, str) and date.fromisoformat(value).isoformat() == value


def _path(value):
    return (_string(value) and not any(char in value for char in '\n\r\0')
            and not set(value.split('/')).intersection(('', '.', '..')))


def _pairs(pairs):
    result = dict(pairs)
    _require(len(result) == len(pairs), 'duplicate JSON key')
    return result


def decode(line):
    return json.loads(line, object_pairs_hook=_pairs)


def _repo(meta, a, text, omitted):
    fields = {'method', 'description', 'order', 'files_included', 'parts', 'coverage',
              'coverage_text', 'asset_bytes', 'omitted_total', 'omitted_counts'}
    _require(fields <= a.keys() <= fields | {'omitted_parts', 'omitted_listed'}, 'repo fields')
    parts = a['parts']
    _require(a['order'] == 'depth-first' and _positive(a['files_included'])
             and a['files_included'] == len(parts), 'repo order or count')
    match = re.fullmatch(rf'GitHub: ({_PROJECT}) \(([0-9a-f]{{12}})\) 仓库级序列', meta['source'])
    _require(match, 'repo source')
    project, prefix = match.groups()
    base = f'https://github.com/{project}'
    url = parts[0].get('url')
    pin = _string(url) and re.fullmatch(rf'{re.escape(base)}/blob/({_SHA})/.+', url)
    _require(pin and pin[1].startswith(prefix) and meta['url'] == f'{base}/tree/{pin[1]}', 'repo commit')
    _require(meta['author'] is None or meta['author'] == project.split('/')[0] + ' Contributors'
             or bool(re.fullmatch(r'ANON_USER_[1-9][0-9]* Contributors', meta['author'])), 'repo author')
    _require(text.startswith(f'# 仓库: {project}\n'), 'repo title')
    previous = ''
    cursor = 0
    for part in parts:
        path = part.get('path')
        _require(_path(path) and path > previous and part == dict(role='file', path=path,
                 url=f'{base}/blob/{pin[1]}/{quote(path)}'), 'file order or URL')
        cursor = text.find(f'\n## 文件: {path}\n', cursor)
        _require(cursor >= 0, 'file heading')
        previous = path
    counts, total = a['omitted_counts'], a['omitted_total']
    _require(type(total) is int and total >= 0 and isinstance(counts, dict)
             and all(_string(k) and _positive(v) for k, v in counts.items())
             and sum(counts.values()) == total and len(omitted) == min(total, 2000)
             and all(_path(x) for x in omitted) and len(set(omitted)) == len(omitted)
             and not set(omitted).intersection(p['path'] for p in parts), 'repo omissions')
    if total > 2000 or 'omitted_listed' in a:
        _require(type(a.get('omitted_listed')) is int and a['omitted_listed'] == len(omitted), 'omitted_listed')
    _require(type(a['asset_bytes']) is int and a['asset_bytes'] >= 0
             and all(type(a[k]) in (int, float) and 0 <= a[k] <= 1 for k in ('coverage', 'coverage_text'))
             and a['coverage'] <= a['coverage_text'], 'repo coverage')


def _pr(meta, a, text, omitted):
    fields = {'method', 'description', 'merged_date', 'parts', 'change_kinds'}
    _require(fields <= a.keys() <= fields | {'omitted_parts'}, 'PR fields')
    _require(_date(a['merged_date']) and (not meta['public_date'] or meta['public_date'] <= a['merged_date']),
             'PR merge date')
    match = re.fullmatch(rf'GitHub PR: ({_PROJECT})#([1-9][0-9]*)', meta['source'])
    _require(match, 'PR source')
    project, number = match.groups()
    key = 'pull/' + number
    _require(meta['url'] == f'https://github.com/{project}/{key}' and
             text.startswith(f'# PR: {project}#{number} — '), 'PR URL or title')
    _require(meta['type'] == '开源项目完整迭代记录', 'PR type')
    changes = a['change_kinds']
    _require(isinstance(changes, dict) and changes.keys() <=
             {'one_sided', 'no_diff', 'whitespace', 'tiny', 'substantive'}
             and all(_positive(v) for v in changes.values()), 'change_kinds')
    for entry in omitted:
        _require(isinstance(entry, dict) and {'role', 'why'} <= entry.keys() <= {'role', 'why', 'path'}
                 and _string(entry['role']) and _string(entry['why'])
                 and ('path' not in entry or _path(entry['path'])), 'PR omission')
    discussion = {'discussion': 'comments', 'review': 'reviews', 'review-comment': 'review-comments'}
    commits, issues = set(), set()
    previous = last_file = previous_path = ''
    stage = patches = 0
    for part in a['parts']:
        role, path = part.get('role'), part.get('path')
        _require(_string(role) and _path(path), 'PR part')
        if role == 'linked-issue':
            link = re.fullmatch(r'issue/([1-9][0-9]*)', path)
            _require(not stage and link and _string(part.get('url'))
                     and re.fullmatch(rf'https://github.com/{_PROJECT}/issues/{link[1]}', part['url'])
                     and part['url'] not in issues and part.keys() <= {'role', 'path', 'url', 'n'}
                     and ('n' not in part or _positive(part['n'])), 'linked issue')
            issues.add(part['url'])
        elif role == 'pr-body':
            _require(not stage and part == dict(role=role, path=key, url=meta['url']), 'PR body')
            stage = 1
        elif role in discussion:
            index = list(discussion).index(role) + 2
            _require(0 < stage < index and path == key + '/' + discussion[role]
                     and set(part) == {'role', 'path', 'n'} and _positive(part['n']), role)
            stage = index
        elif role == 'commit':
            _require(0 < stage <= 5 and re.fullmatch(_SHA, path) and path not in commits
                     and part.keys() <= {'role', 'path', 'desc'}
                     and (part.get('desc') is None or _string(part['desc'])), 'commit')
            commits.add(path)
            stage = 5
        elif role == 'patch':
            _require(previous == 'commit' and path == previous_path and set(part) == {'role', 'path', 'n'}
                     and _positive(part['n']), 'patch')
            patches += part['n']
        elif role == 'post-file':
            _require(stage >= 5 and path > last_file and set(part) == {'role', 'path', 'blob'}
                     and _string(part['blob']) and re.fullmatch(_SHA, part['blob']), 'post-file')
            last_file, stage = path, 6
        else:
            raise ValueError('Unknown PR role')
        previous, previous_path = role, path
    _require(commits and patches == sum(changes.values()) and patches > 0, 'PR changes')


def validate_assembly(meta, text):
    """Shared two-line contract, usable without a database, tokenizer or reference pack."""
    a = meta['assembly']
    _require(isinstance(a, dict) and _string(a.get('description')) and isinstance(a.get('parts'), list)
             and a['parts'] and all(isinstance(p, dict) for p in a['parts']), 'assembly')
    omitted = a.get('omitted_parts', [])
    _require(isinstance(omitted, list) and meta['is_truncated'] is bool(omitted), 'truncation')
    if a.get('method') == 'repo-level':
        _repo(meta, a, text, omitted)
    elif a.get('method') == 'pull-request':
        _pr(meta, a, text, omitted)
        history = pr_checks.pr_history_evidence(dict(text=text, meta=meta))
        _require(not history or not history['rejected'], 'history_without_engineering_change')
        test_data = pr_checks.pr_test_data_evidence(dict(text=text, meta=meta))
        _require(not test_data or not test_data['rejected'], 'PR test_data_or_download_index')
    else:
        raise ValueError('Invalid assembly method')


def _privacy(value):
    if isinstance(value, str):
        _require(not find_pii_candidates(value), 'residual personal information')
    elif isinstance(value, list):
        for child in value:
            _privacy(child)
    elif isinstance(value, dict):
        for key, child in value.items():
            _privacy(key)
            _privacy(child)


def validate_sample(obj, formal=False, *, check_privacy=True, check_limits=True):
    _require(isinstance(obj, dict) and set(obj) == {'id', 'text', 'meta'}
             and isinstance(obj['text'], str) and obj['text'].strip(), 'top-level fields or text')
    digest, size = utf8_digest(obj['text'])
    _require(obj['id'] == digest.hex(), 'text hash')
    meta = obj['meta']
    _require(isinstance(meta, dict) and tuple(meta) == META_FIELDS, 'metadata keys or order')
    for field, allowed in (('domain', assembly.DOMAINS), ('primary_language', LANGUAGES | CONFIG_FORMATS),
                           ('type', assembly.TYPES)):
        valid = _string(meta[field]) and meta[field] in allowed
        if not valid and field == 'primary_language' and (gate := reference.checks()):
            valid = _string(meta[field]) and gate.LANGS.is_known(meta[field])
        _require(valid, field)
    _require(_string(meta['source']) and _positive(meta['token_count']) and meta['token_count'] >= 32000,
             'source or token count')
    _require(meta['public_date'] is None or _date(meta['public_date']), 'public date')
    _require(meta['author'] is None or _string(meta['author']), 'author')
    _require(meta['vuln_related'] is None or type(meta['vuln_related']) is bool, 'vulnerability')
    status = meta['cleaning_status']
    _require(status == dict(deduplicated=formal, denoised=formal, format_normalized=True)
             and all(type(v) is bool for v in status.values()), 'cleaning status')
    validate_assembly(meta, obj['text'])
    if check_limits:
        rules = repo_checks if meta['assembly']['method'] == 'repo-level' else pr_checks
        reason = rules.limit_reason(size, meta['token_count'])
        if reason:
            raise ValueError(reason)
    if check_privacy:
        _privacy(obj)
    return obj


def sample(row, text):
    note = decode(row['processing_note'])
    evidence = decode(row.get('metadata_note') or '{}')
    vuln = row.get('vuln_related')
    if vuln is not None:
        _require(isinstance(evidence, dict) and _string(evidence.get('reviewer')) and _string(evidence.get('basis'))
                 and type(vuln) in (bool, int) and vuln in (0, 1), 'unverified vulnerability decision')
        vuln = bool(vuln)
    values = dict(note, token_count=row['token_count'], vuln_related=vuln,
                  cleaning_status=dict(deduplicated=False, denoised=False, format_normalized=True))
    _require(all(k in values for k in META_FIELDS), 'missing assembled metadata')
    return {'id': utf8_digest(text)[0].hex(), 'text': text,
            'meta': {k: values[k] for k in META_FIELDS}}
