"""Discover native GitHub files at one pinned commit. No approval or task claims."""
import csv
import filecmp
import json
import os
import re
import subprocess
import tarfile
import time
import zlib
from collections import Counter, defaultdict
from pathlib import Path, PurePosixPath
from urllib.error import HTTPError
from urllib.parse import quote

from . import http_client
from .generated import GENERATED_PATH
from .license_evidence import RIGHTS_NAME
from .origins import (BoundedTarStream, CountedArchiveStream,
                      MAX_MEMBER_BYTES, MAX_RIGHTS_BYTES, path_parts)
from .pipeline import FIELDS, manifest, register_manifest, validate_origin, write_once
from .store import Store

LANGUAGES = {'.py': 'Python', '.go': 'Go', '.rs': 'Rust', '.java': 'Java',
             '.js': 'JavaScript', '.jsx': 'JavaScript', '.mjs': 'JavaScript',
             '.ts': 'TypeScript', '.tsx': 'TypeScript', '.cs': 'C#', '.scala': 'Scala',
             '.c': 'C', '.h': 'C', '.cc': 'C++', '.cpp': 'C++', '.cxx': 'C++',
             '.hpp': 'C++', '.hh': 'C++', '.hxx': 'C++', '.C': 'C++'}
LIMITS = {'main': 8, 'small': 2, 'large': 1}
HINTS = {
    'test': re.compile(r'(^|[/_.-])(tests?|testing|testdata|fixtures?|specs?|benchmarks?)([/_.-]|$)|tests?\.\w+$'),
    'vendor': re.compile(r'(^|/)(vendor|third[_-]?party|node_modules|deps|external|vendored)/'),
    'generated': GENERATED_PATH,
    # Hint on distributed browser scripts, not every source file under e.g. Unity's Assets/.
    'static_asset': re.compile(r'(?:^|/)(?:(?:_?static|assets|public/js|ace-builds)/.+|'
                               r'dist/plotly(?:-basic|-cartesian|-finance|-geo(?:-assets)?|-gl[23]d|-map)?|'
                               r'swagger-ui/swagger-ui(?:-es-bundle(?:-core)?|-bundle|-standalone-preset)?|'
                               r'ace/(?:ace|(?:mode|worker|theme|ext|keybinding)-[^/]+))\.m?js$'),
    'header': re.compile(r'\.h(h|pp|xx)?$'),
}
LICENSE = re.compile(r'^(?:licen[cs]es?|copying)(?:[._-].*)?$', re.I)


def _pin(folder, project, supplied, stats):
    pin = folder / 'commit.txt'
    if pin.exists():
        value = pin.read_text().strip()
        if supplied and supplied != value:
            raise ValueError('Commit differs from the pinned project; review explicitly')
    elif supplied:
        value = supplied
    else:
        stats['git_lookups'] += 1
        git_env = dict(os.environ, GIT_TERMINAL_PROMPT='0')
        git_env.pop('DATACOLLECT_GITHUB_TOKEN', None)
        response = subprocess.run(['git', 'ls-remote', '--exit-code', f'https://github.com/{project}.git', 'HEAD'],
                                  env=git_env, timeout=45,
                                  check=True, capture_output=True, text=True)
        heads = re.findall(r'^([a-f0-9]{40})\tHEAD$', response.stdout, re.M)
        if len(heads) != 1:
            raise ValueError('Expected a single HEAD reference')
        value = heads[0]
    if not re.fullmatch('[0-9a-f]{40}', value):
        raise ValueError('Missing or invalid GitHub commit')
    if not pin.exists():
        write_once(pin, (value + '\n').encode())
    return value


def _archive_url(project, commit):
    return f'https://codeload.github.com/{project}/tar.gz/{commit}'


def _archive_tree(response, root):
    decoded = BoundedTarStream(CountedArchiveStream(response))
    entries = []
    try:
        with tarfile.open(fileobj=decoded, mode='r|', bufsize=512) as archive:
            for member in archive:
                parts = path_parts(member.name)
                if parts[0] != root:
                    raise ValueError('Archive root differs from pinned repository')
                if member.isfile() or member.issym():
                    entries.append(dict(path='/'.join(parts[1:]), size=member.size, type='blob',
                                        mode='100644' if member.isfile() else '120000'))
                archive.members.clear()
            decoded.finish_tar()
    finally:
        decoded.stream.close()
    return dict(tree=entries, truncated=False)


def _directory(folder, stats):
    project, commit, source = stats['project'], stats['commit'], stats['tree_source']
    cache = folder / f'{source}.json'
    stats['cached'] = cache.exists()
    if cache.exists():
        inventory = json.loads(cache.read_bytes())
        if (inventory['project'], inventory['commit']) != (project, commit):
            raise ValueError('Cached inventory is for a different project or commit')
        return inventory
    if source == 'archive':
        root = project.split('/')[1] + '-' + commit
        data = http_client.get_stream(_archive_url(project, commit), lambda stream: _archive_tree(stream, root))
    else:
        url = f'https://api.github.com/repos/{project}/git/trees/{commit}?recursive=1'
        data = json.loads(http_client.get_bytes(url))
    if type(data['truncated']) is not bool or not isinstance(data['tree'], list):
        raise ValueError('Incomplete GitHub tree response')
    blobs = {}
    for entry in data['tree']:
        if entry['type'] != 'blob':
            continue
        path = entry['path']
        if not isinstance(path, str) or not path or path in blobs:
            raise ValueError('Missing or duplicate path in directory')
        size = entry.get('size')
        if type(size) is not int or size < 0:
            raise ValueError('Missing or invalid byte length in directory')
        blobs[path] = (size, entry['mode'] in ('100644', '100755'))
    inventory = dict(project=project, commit=commit, truncated=data['truncated'], blobs=blobs)
    write_once(cache, json.dumps(inventory, ensure_ascii=False).encode())
    return inventory


def _rights(blobs):
    by_parent = defaultdict(list)
    for path, (size, regular) in blobs.items():
        parent, _, name = path.rpartition('/')
        if regular and RIGHTS_NAME.fullmatch(name):
            by_parent[parent].append(path)
    for paths in by_parent.values():
        paths.sort(key=lambda p: (len(p), p))
    return by_parent


def _witness(path, by_parent, blobs):
    materials = [p for parent in PurePosixPath(path).parents
                 for p in by_parent.get('' if parent == PurePosixPath('.') else str(parent), ())]
    # NOTICE, PATENTS and copyright notices are evidence only, never stand-ins for a licence.
    witness = next((p for p in materials if LICENSE.fullmatch(p.rpartition('/')[2])), None)
    if witness and not 0 < blobs[witness][0] <= MAX_RIGHTS_BYTES:
        return None, materials
    return witness, materials


def _candidate(project, path, size, regular, truncated, by_parent, blobs):
    band = 'below' if size < 64000 else 'small' if size < 128000 else 'main' if size < 512000 else 'large'
    suffix = os.path.splitext(path)[1]
    language = LANGUAGES.get(suffix, LANGUAGES.get(suffix.lower(), ''))
    lower = path.lower()
    row = dict(project=project, native_key=path, expected_bytes=size, primary_language=language,
               band=band, flags=[flag for flag, pattern in HINTS.items() if language and pattern.search(lower)])
    if truncated:
        row['reason'] = 'truncated'
    elif not regular:
        row['reason'] = 'not_regular'
    elif not language:
        row['reason'] = 'unsupported_language'
    elif band == 'below':
        row['reason'] = 'under_minimum'
    elif size > MAX_MEMBER_BYTES:
        row['reason'] = 'oversize'
    else:
        row['witness'], row['materials'] = _witness(path, by_parent, blobs)
        try:
            path_parts(path)
            if len(path.encode()) > 2048:
                raise ValueError('Too long')
            if row['witness']:
                path_parts(row['witness'])
            row['reason'] = 'limit' if row['witness'] else 'no_license'
        except ValueError:
            row['reason'] = 'invalid_path'
    return row


def _manifest_row(stats, item):
    project, commit = stats['project'], stats['commit']
    path, licence = quote(item['native_key']), quote(item['witness'])
    if stats['transport'] == 'archive':
        base = _archive_url(project, commit) + '#'
        url, rights = base + path, base + licence
    else:
        url = f'https://raw.githubusercontent.com/{project}/{commit}/{path}'
        rights = f'https://github.com/{project}/blob/{commit}/{licence}'
    row = dict(channel='GitHub', project=project, kind='code', native_key=item['native_key'],
               url=url, rights_url=rights, domain=stats['domain'], primary_language=item['primary_language'],
               type='完整源码', expected_bytes=item['expected_bytes'])
    validate_origin(row)
    return row


def _auto_transport(stats, count, selected_bytes):
    """Estimate compressed transfer cost per pinned commit, after filtering and quotas."""
    if stats.get('tree_source') == 'archive':
        return 'archive'  # Exported members can differ from Git blobs.
    size = stats.get('blob_bytes')
    if (stats.get('tree_source') != 'api' or count < 3 or not isinstance(size, int)
            or size <= 0 or stats.get('archive_unavailable')):
        return 'raw'
    # Observed compressed/blob ratio at p70 was 0.33. Budget up to 1 MiB per
    # avoided raw request. Leave room below the actual 64 MiB stream limit.
    estimate = (size + 2) // 3
    if estimate > 48 * 1024**2 or estimate > selected_bytes + (count - 1) * 1024**2:
        return 'raw'
    # Dense groups can amortize an export across subsequent local cache hits.
    if size > 48 * 1024**2 and (count < 12 or selected_bytes * (16 if count >= 64 else 8) < size):
        return 'raw'
    return 'archive'


def apply_batch_transport(targets):
    """Bind the final scheduled subset, never the unfiltered inventory, to one pinned transport."""
    counts, volumes = Counter(), Counter()
    for row, obj in targets:
        if row['channel'] == 'GitHub':
            key = row['project'], obj['commit']
            counts[key] += 1
            volumes[key] += int(row['expected_bytes'])
    for row, obj in targets:
        if row['channel'] != 'GitHub':
            continue
        key = row['project'], obj['commit']
        transport = _auto_transport(obj, counts[key], volumes[key])
        project = dict(project=row['project'], commit=obj['commit'], domain=row['domain'], transport=transport)
        bound = _manifest_row(project, obj)
        if any(str(bound[k]) != str(row[k]) for k in FIELDS if k not in ('url', 'rights_url')):
            raise ValueError('Scheduled object differs from its pinned inventory')
        if row['url'] != bound['url'] or row['rights_url'] != bound['rights_url']:
            previous = _manifest_row(dict(project, transport='raw' if transport == 'archive' else 'archive'), obj)
            if row['url'] != previous['url'] or row['rights_url'] != previous['rights_url']:
                raise ValueError('Scheduled source or licence differs from the fixed commit')
        row.update(bound)
        obj['transport'] = transport


def transport_change(before, after, evidence):
    """Reconstruct both locators from a single commit and licence witness for reconciliation."""
    try:
        archive_tree = evidence['tree_source'] == 'archive'
        if (evidence['tree_source'] not in ('archive', 'api')
                or not re.fullmatch('[a-f0-9]{40}', evidence['commit'])):
            return False
        project = dict(project=before['project'], domain=before['domain'], commit=evidence['commit'])
        obj = dict(before, witness=evidence['witness'])
        raw = _manifest_row(dict(project, transport='raw'), obj)
        archive = _manifest_row(dict(project, transport='archive'), obj)
        old, new = (raw, archive) if archive_tree else (archive, raw)
        return (all(str(old[k]) == str(before[k]) and str(new[k]) == str(after[k]) for k in FIELDS)
                and all(str(evidence[k]) == str(before[k]) for k in ('project', 'native_key', 'expected_bytes'))
                and all(evidence[k] == new[k] and evidence['previous_' + k] == old[k]
                        for k in ('url', 'rights_url')))
    except (KeyError, TypeError, ValueError):
        return False


def history_keys(paths):
    """Read previous selected locators, never interpret directory discovery as download proof."""
    found = set()
    for path in paths:
        path = Path(path)
        path = path / 'objects.jsonl' if path.is_dir() else path
        report = json.loads(path.with_name('discovery.json').read_text())
        commits = {r['project']: r['commit'] for r in report['projects'] if r.get('commit')}
        with path.open(encoding='utf-8') as stream:
            for line in stream:
                row = json.loads(line)
                if row.get('reason') != 'selected' or row.get('channel', 'GitHub') != 'GitHub':
                    continue
                commit = row.get('commit') or commits.get(row['project'])
                if not re.fullmatch('[a-f0-9]{40}', commit or ''):
                    raise ValueError('Historical selected object lacks a fixed commit')
                found.add((row['project'].casefold(), commit, row['native_key']))
    return found


def select_band(group, band, limit, strategy='baseline', hinted_controls=1):
    """Keep baseline order or reserve explicit hinted controls within the same byte band."""
    ordered = sorted(group, key=lambda row: (len(row['flags']),
                     row['expected_bytes'] * (1 if band == 'large' else -1), row['native_key']))
    if strategy == 'baseline':
        return ordered[:limit]
    if strategy != 'clean_controls' or type(hinted_controls) is not int or hinted_controls < 0:
        raise ValueError('Invalid discovery selection strategy or control count')
    clean = [r for r in ordered if not r['flags']]
    hinted = [r for r in ordered if r['flags']]
    controls = min(hinted_controls, len(hinted), max(0, limit - 1))
    # Hinted objects never consume all positions; no padding if clean supply is insufficient.
    return clean[:max(0, limit-controls)] + hinted[:controls]


def _select(stats, inventory, limits, objects, strategy='baseline', hinted_controls=1, excluded_keys=()):
    blobs = inventory['blobs']
    truncated = inventory['truncated']
    by_parent = _rights(blobs)
    groups = defaultdict(list)
    excluded = Counter()
    stats.update(blobs=len(blobs), blob_bytes=sum(size for size, _ in blobs.values()),
                 declarations=sorted(path for paths in by_parent.values() for path in paths))
    for path, (size, regular) in blobs.items():
        item = _candidate(stats['project'], path, size, regular, truncated, by_parent, blobs)
        if strategy != 'baseline' or excluded_keys:
            item['commit'] = stats['commit']
        if (stats['project'].casefold(), stats['commit'], path) in excluded_keys:
            item['reason'] = 'historical_selected'
        if item['reason'] == 'limit':
            groups[item['band']].append(item)
        else:
            excluded[item['reason']] += 1
            objects.write(json.dumps(item, ensure_ascii=False) + '\n')
    chosen = []
    for band in LIMITS:
        group = groups[band]
        group.sort(key=lambda row: (len(row['flags']), row['expected_bytes'] * (1 if band == 'large' else -1),
                                    row['native_key']))
        picked = {r['native_key'] for r in select_band(group, band, limits[band], strategy, hinted_controls)}
        for index, item in enumerate(group):
            if item['native_key'] in picked:
                chosen.append(item)
                item['reason'] = 'selected'
                if strategy != 'baseline':
                    item['selection_role'] = 'hinted_control' if item['flags'] else 'clean_priority'
            else:
                excluded['limit'] += 1
            objects.write(json.dumps(item, ensure_ascii=False) + '\n')
    if stats['transport'] == 'auto':
        stats['transport'] = _auto_transport(stats, len(chosen), sum(x['expected_bytes'] for x in chosen))
        stats['auto_transport'] = True
    stats.update(selected=len(chosen), excluded=dict(excluded),
                 status='truncated' if truncated else 'complete',
                 reason='truncated' if truncated else '' if chosen else 'zero_selected')
    return [_manifest_row(stats, item) for item in chosen]


def _scan(row, folder, stats, limits, objects, seen, strategy='baseline', hinted_controls=1, excluded_keys=()):
    project = stats['project']
    if not re.fullmatch(r'[\w.-]+/[\w.-]+', project, re.ASCII):
        raise ValueError('Expected GitHub owner/repository')
    path_parts(project)
    if not stats['domain'] or len(stats['domain']) > 255 or None in row:
        raise ValueError('Invalid project domain or extra CSV columns')
    if stats['tree_source'] not in ('api', 'archive') or stats['transport'] not in ('auto', 'raw', 'archive'):
        raise ValueError('Invalid tree_source or transport')
    supplied = (row.get('commit') or '').strip().lower()
    key = project.casefold()
    if key in seen:
        first = seen[key]
        stats.update(project=first['project'], commit=first['commit'], status='duplicate')
        if first['domain'] != stats['domain'] or supplied and supplied != first['commit']:
            stats['reason'] = 'conflicting_upstream_metadata'
        else:
            stats['reason'] = 'duplicate_upstream'
        return []
    stats['commit'] = _pin(folder / key, project, supplied, stats)
    seen[key] = stats
    inventory = _directory(folder / key, stats)
    return _select(stats, inventory, limits, objects, strategy, hinted_controls, excluded_keys)


def _write_report(path, result):
    temporary = path.with_suffix('.json.partial')
    temporary.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding='utf-8')
    temporary.replace(path)


def _publish(output, result):
    """A failed rescan must never replace the scope of already registered objects."""
    report, retry = output / 'discovery.json', output / 'rescan.json'
    outputs = [(output / name, output / (name + '.partial')) for name in ('objects.jsonl', 'manifest.csv')]
    if report.exists():
        previous = json.loads(report.read_bytes())
        keys = ('input_project', 'project', 'domain', 'commit', 'status', 'tree_source', 'transport')
        def scope(record):
            return [tuple(p[k] for k in keys) for p in record['projects']]
        same = (scope(previous) == scope(result) and previous['limits'] == result['limits']
                and all(path.exists() and filecmp.cmp(path, temp, shallow=False) for path, temp in outputs))
        if same or previous['registered']:
            for _, temp in outputs:
                temp.unlink()
            _write_report(retry, result)
            if not same:
                raise ValueError('Registered batch differs from rescan; original evidence retained. See rescan.json')
            return retry if previous['registered'] else report
        # Correcting one upstream must not erase the cost of other cached inventories.
        def inventory_key(project):
            return project['project'], project['commit'], project['tree_source']
        costs = {inventory_key(p): p for p in previous['projects'] if p['status'] in ('complete', 'truncated')}
        for project in result['projects']:
            old = costs.get(inventory_key(project))
            if project['cached'] and project['status'] in ('complete', 'truncated') and old:
                for field in ('requests', 'bytes_in', 'git_lookups'):
                    project[field] = old[field]
    for path, temp in outputs:
        temp.replace(path)
    _write_report(report, result)
    return report


def discover(projects, output, *, transport=None, tree_source='api', limits=None, register=False,
             strategy='baseline', hinted_controls=1, history_objects=()):
    """Finish and validate the whole manifest before requesting any MySQL writes."""
    if strategy not in ('baseline', 'clean_controls') or type(hinted_controls) is not int or hinted_controls < 0:
        raise ValueError('Invalid strategy or hinted control count')
    excluded_keys = history_keys(history_objects)
    limits = LIMITS if limits is None else limits
    if limits.keys() != LIMITS.keys() or any(type(n) is not int or n < 0 for n in limits.values()):
        raise ValueError('Each sample limit must be a non-negative integer')
    output = Path(output)
    output.mkdir(parents=True, exist_ok=True)
    result = dict(projects=[], limits=limits, register_errors=[], ids=[], registered=False,
                  strategy=strategy, hinted_controls=hinted_controls, historical_selected=len(excluded_keys))
    rows, seen = [], {}
    with Path(projects).open(encoding='utf-8-sig', newline='') as stream, \
            (output / 'objects.jsonl.partial').open('w', encoding='utf-8') as objects:
        reader = csv.DictReader(stream)
        if not {'project', 'domain'} <= set(reader.fieldnames or ()):
            raise ValueError('Project CSV requires project,domain')
        for row in reader:
            original = (row['project'] or '').strip()
            source = (row.get('tree_source') or '').strip() or tree_source
            default_transport = 'archive' if source == 'archive' else 'raw'
            stats = dict(input_project=original, project=(row.get('upstream') or '').strip() or original,
                         domain=(row['domain'] or '').strip(), commit='', status='error', reason='',
                         tree_source=source, transport=(row.get('transport') or '').strip() or transport or default_transport,
                         blobs=0, selected=0, excluded={}, git_lookups=0, cached=False)
            start, before = time.monotonic(), http_client.stats(local=True)
            try:
                rows.extend(_scan(row, output / 'trees', stats, limits, objects, seen, strategy, hinted_controls, excluded_keys))
            except (OSError, ValueError, TypeError, KeyError, EOFError, zlib.error, tarfile.TarError,
                    subprocess.SubprocessError) as exc:
                stats.update(status='error', reason=f'{type(exc).__name__}: {exc}'[:500])
                if isinstance(exc, HTTPError):
                    if exc.code == 301:
                        stats['reason'] = ('HTTP 301: redirect not followed. Verify the canonical GitHub '
                                           'owner/repository, set the upstream CSV column and retry the pinned commit.')
                    exc.close()
            after = http_client.stats(local=True)
            stats.update(seconds=round(time.monotonic() - start, 3), requests=after['requests'] - before['requests'],
                         bytes_in=after['bytes_in'] - before['bytes_in'])
            result['projects'].append(stats)
    path = output / 'manifest.csv'
    temporary = output / 'manifest.csv.partial'
    with temporary.open('w', newline='', encoding='utf-8') as stream:
        writer = csv.DictWriter(stream, fieldnames=FIELDS)
        writer.writeheader()
        writer.writerows(rows)
    manifest(temporary)
    report = _publish(output, result)
    if register:
        store = Store()
        try:
            api_archives = {_archive_url(p['project'], p['commit']) for p in result['projects']
                            if p.get('auto_transport') and p['tree_source'] == 'api' and p['transport'] == 'archive'}
            result['ids'], result['register_errors'] = register_manifest(store, path, api_archives=api_archives)
            result['registered'] = True
            # Registration after a dry run keeps the original tree request counters.
            recorded = json.loads(report.read_bytes())
            recorded.update(ids=result['ids'], register_errors=result['register_errors'], registered=True)
            _write_report(report, recorded)
        finally:
            store.close()
    return result
