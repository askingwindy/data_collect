"""GitHub repository and merged pull request inventory and source collection."""
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import time
from http.client import IncompleteRead
from urllib.error import HTTPError, URLError
from urllib.parse import quote
from urllib.request import Request

import urllib3

from . import github_auth, http_client, reference
from .http_client import Opener, graphql_throttled, record_graphql, server_delay, stats
from .search_plan import NON_ENGINEERING, PROHIBITED
from .source_filter import DOCUMENTS, PR_FILE_LIMIT, language_for, path_reason

SHA = re.compile('[0-9a-f]{40}')
FIELDS = ['channel', 'project', 'kind', 'native_key', 'url', 'rights_url', 'domain',
          'primary_language', 'type', 'expected_bytes']


def project_name(name):
    if not re.fullmatch(r'[A-Za-z0-9-]+/[A-Za-z0-9._-]+', name) or name.split('/')[1] in ('.', '..'):
        raise ValueError('Expected GitHub owner/repository')
    return name.lower()


def candidate(project, sha=None, number=None):
    project = project_name(project)
    if number is None:
        if not SHA.fullmatch(sha or ''):
            raise ValueError('Expected a complete repository commit')
        kind, key, path = 'repo', 'repo', 'tree/' + sha
    else:
        if type(number) is not int or number <= 0:
            raise ValueError('Expected a positive GitHub PR number')
        kind, key, path = 'pr', f'pull/{number}', f'pull/{number}'
    return dict.fromkeys(FIELDS) | dict(channel='GitHub', project=project, kind=kind, native_key=key,
                                         url=f'https://github.com/{project}/{path}')


def normalize(row):
    url = row.get('url') or ''
    match = re.fullmatch(r'pull/([1-9][0-9]*)', row.get('native_key') or '')
    expected = candidate(row.get('project') or '', url.rsplit('/', 1)[-1],
                         int(match[1]) if match else None)
    if (any(row.get(k) != expected[k] for k in ('channel', 'kind', 'native_key'))
            or url.lower() != expected['url']):
        raise ValueError('Expected GitHub repository tree or numbered pull request')
    return dict(row, project=expected['project'], url=expected['url'])


def license_url(project, sha, path):
    if not SHA.fullmatch(sha) or not path or any(p in ('', '.', '..') for p in path.split('/')):
        raise ValueError('Invalid pinned license')
    return f'https://github.com/{project}/blob/{sha}/{quote(path)}'


def graphql(query, *, partial_aliases=(), repo_aliases=(), **variables):
    if not github_auth.has_credentials():
        raise ValueError('GitHub GraphQL requires DATACOLLECT_GITHUB_TOKEN or DATACOLLECT_GITHUB_TOKENS_FILE')
    query = query.replace('{', '{rateLimit{cost remaining resetAt} ', 1)
    request = Request('https://api.github.com/graphql', json.dumps(
        dict(query=query, variables=variables)).encode())
    with Opener(None).open(request, timeout=60) as response:
        data = response.read()
        headers = response.headers
        if headers.get('Content-Range') or int(headers.get('Content-Length', len(data))) != len(data):
            raise IncompleteRead(b'')
    reply = json.loads(data)
    result = reply.get('data') or {}
    limit = result.get('rateLimit')
    record_graphql(limit)
    if reply.get('errors'):
        errors = reply['errors']
        exhausted = headers.get('X-RateLimit-Remaining') == '0' or (limit or {}).get('remaining') == 0
        if (headers.get('Retry-After')
                or any(e.get('type') == 'RATE_LIMITED' or
                       'rate limit' in str(e.get('message', '')).lower() for e in errors)):
            raise graphql_throttled(request.full_url, headers, primary_exhausted=exhausted)
        # Trust siblings only if every error is scoped to a known repo or PR. Discard
        # the entire affected alias, even when GitHub returned partial fields.
        for error in errors:
            path = error.get('path') or []
            if path and path[0] in repo_aliases:
                result.pop(path[0], None)
                continue
            if (len(path) < 2 or path[0] != 'repository' or path[1] not in partial_aliases
                    or not isinstance(result.get('repository'), dict)):
                if exhausted:
                    raise graphql_throttled(request.full_url, headers, primary_exhausted=True)
                raise ValueError('GitHub GraphQL partial response: ' + str(error.get('message'))[:300])
            result['repository'].pop(path[1], None)
    if not result:
        raise ValueError('GitHub GraphQL returned no data')
    return result


PAGE = 'totalCount pageInfo{hasNextPage endCursor}'
REPO = '''id nameWithOwner owner{__typename} isPrivate isFork isMirror isArchived description licenseInfo{spdxId}
defaultBranchRef{target{oid}} repositoryTopics(first:100){nodes{topic{name}}}'''
REPO_LIGHT = 'id nameWithOwner isPrivate isFork isMirror'
_REPO_META_CACHE = {}
_REPO_META_FIELDS = ('id', 'nameWithOwner', 'owner', 'isPrivate', 'isFork', 'isMirror', 'isArchived',
                     'description', 'licenseInfo', 'defaultBranchRef', 'repositoryTopics')


def _repo_metadata(repo):
    return {key: repo[key] for key in _REPO_META_FIELDS if key in repo}


def pr_slim_mode():
    return os.getenv('DATACOLLECT_PR_SLIM', '0') == '1'


def clear_repo_meta_cache():
    _REPO_META_CACHE.clear()


def _repo_meta_ttl():
    raw = os.getenv('DATACOLLECT_REPO_META_TTL', '86400').strip()
    return int(raw) if raw.isdecimal() else 86400


def _repo_meta_file(project, cache_dir):
    if not cache_dir:
        return None
    owner, name = project_name(project).split('/')
    return Path(cache_dir) / f'{owner}__{name}.json'


def _read_repo_meta(project, expected_id, cache_dir=None):
    ttl = _repo_meta_ttl()
    if ttl <= 0 or not expected_id:
        return None
    now = time.time()
    key = project_name(project)
    entry = _REPO_META_CACHE.get(key)
    if entry and entry['repo'].get('id') == expected_id and 0 <= now - entry['checked_at'] < ttl:
        return _repo_metadata(entry['repo'])
    path = _repo_meta_file(key, cache_dir)
    if path and path.is_file():
        try:
            loaded = json.loads(path.read_text(encoding='utf-8'))
            repo = _repo_metadata(loaded.get('repo') or {})
            checked_at = float(loaded.get('checked_at', 0))
            if repo.get('id') == expected_id and 'repositoryTopics' in repo and 0 <= now - checked_at < ttl:
                _REPO_META_CACHE[key] = dict(checked_at=checked_at, repo=repo)
                return repo
        except (OSError, ValueError, TypeError):
            pass
    return None


def _write_repo_meta(project, repo, cache_dir=None):
    if _repo_meta_ttl() <= 0 or not isinstance(repo, dict) or not repo.get('id') or 'repositoryTopics' not in repo:
        return
    key = project_name(project)
    entry = dict(checked_at=time.time(), repo=_repo_metadata(repo))
    _REPO_META_CACHE[key] = entry
    path = _repo_meta_file(key, cache_dir)
    if path:
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            tmp = path.with_name(f'.{path.name}.{os.getpid()}')
            tmp.write_text(json.dumps(entry, ensure_ascii=False), encoding='utf-8')
            tmp.replace(path)
        except OSError:
            pass


def public_project(repo, *, require_default_branch=True):
    if not repo or repo['isPrivate'] or repo['isFork'] or repo['isMirror'] or (require_default_branch and not repo.get('defaultBranchRef')):
        raise ValueError('Need original public GitHub repository with a default branch')
    name = project_name(repo['nameWithOwner'])
    if PROHIBITED.search(name):
        raise ValueError('Prohibited repository')
    return name


REPO_BATCH = 20
INVENTORY_TTL = 86400


def _inventory_ttl():
    raw = os.getenv('DATACOLLECT_INVENTORY_TTL', '').strip()
    return int(raw) if raw.isdecimal() else INVENTORY_TTL


def repository_page(projects):
    """Resolve public identity and default commit in one call for a bounded list of repositories."""
    if not 1 <= len(projects) <= REPO_BATCH:
        raise ValueError('Invalid repository page size')
    if len(projects) == 1:
        owner, name = project_name(projects[0]).split('/')
        result = graphql('query($o:String!, $n:String!){repository(owner:$o,name:$n){' + REPO + '}}',
                         o=owner, n=name)
        return {projects[0]: result['repository']}
    aliases = {}
    fields = []
    for i, project in enumerate(projects):
        owner, name = project_name(project).split('/')
        alias = f'r{i}'
        aliases[alias] = project
        fields.append(f'{alias}:repository(owner:{json.dumps(owner)},name:{json.dumps(name)}){{{REPO}}}')
    result = graphql('query{' + ' '.join(fields) + '}', repo_aliases=aliases)
    return {project: result.get(alias) for alias, project in aliases.items()}


class PullLimit(ValueError):
    """A local size limit or a terminal page that demonstrably lacks requested data."""
    def __init__(self, reason, detail):
        self.reason = reason
        super().__init__(f'{reason}: {detail}')


def _over_limit(pr):
    # Local collection limits, not an assertion about GraphQL server pagination.
    for label, count, cap in (('commits', (pr.get('commits') or {}).get('totalCount'), 250),
                              ('files', pr.get('changedFiles'), 3000)):
        if type(count) is int and count > cap:
            return f'{label} {count} > {cap}'


def _small_change(pr):
    """Unknown measurements, replacements and partial file lists always go to full collection."""
    try:
        comments, reviews, threads, issues, commits = (
            pr[k]['totalCount'] for k in ('comments', 'reviews', 'reviewThreads', 'closingIssuesReferences', 'commits'))
        n, added, removed = pr['changedFiles'], pr['additions'], pr['deletions']
        files = pr['files']['nodes']
        if (not all(type(v) is int and v >= 0 for v in (n, added, removed, comments, reviews, threads, issues, commits))
                or not 1 <= commits <= 4 or not 1 <= n <= 4 or added + removed > 200 or issues
                or comments + reviews + threads > 16 or len(pr['body'].encode()) > 4096
                or n != pr['files']['totalCount'] or n != len(files) or len({f['path'] for f in files}) != n
                or any(not isinstance(f['path'], str) or not f['path']
                       or f['changeType'] not in ('ADDED', 'MODIFIED', 'DELETED') for f in files)):
            return False
    except (KeyError, TypeError, AttributeError):
        return False
    return True


# These are independent object lookups, not paginated connections. Bound the
# number of aliases and the encoded field list for long or non-ASCII paths.
BLOB_BATCH = 200


def _blob_queries(expressions, extras=()):
    aliases, fields, length = {}, [], 0
    for optional, group in ((False, expressions), (True, extras)):
        if optional and (not fields or len(fields) == BLOB_BATCH):
            break  # Ordering hints can fill the last batch, never start another.
        for expr in group:
            lookup = f':object(expression:{json.dumps(expr)}){{... on Blob{{byteSize}}}}'
            alias = f'f{len(aliases)}'
            if fields and (len(fields) == BLOB_BATCH or length + len(alias) + len(lookup) > 32 * 1024):
                if optional:
                    if len(fields) == BLOB_BATCH:
                        break
                    continue
                yield aliases, ' '.join(fields)
                aliases, fields, length = {}, [], 0
                alias = 'f0'
            aliases[alias] = expr
            fields.append(alias + lookup)
            length += len(fields[-1]) + 1
    if fields:
        yield aliases, ' '.join(fields)


def _blob_sizes(project, expressions, extras=()):
    owner, name = project.split('/')
    sizes = {}
    for aliases, fields in _blob_queries(expressions, extras):
        try:
            result = graphql('query($o:String!,$n:String!){repository(owner:$o,name:$n){' + fields + '}}',
                             o=owner, n=name, partial_aliases=aliases)['repository']
        except HTTPError as error:
            if (error.code not in (408, 500, 502, 503, 504) or getattr(error, 'retry_after', None) is not None
                    or server_delay(error.headers) is not None):
                raise
            continue
        except (ValueError, ConnectionError, TimeoutError, IncompleteRead, URLError, urllib3.exceptions.HTTPError):
            # Missing optional sizes send only the affected PRs to full collection.
            continue
        for alias, expr in aliases.items():
            size = ((result or {}).get(alias) or {}).get('byteSize')
            if type(size) is int and size >= 0:
                sizes[expr] = size
    return sizes


def _signals(pr, sizes):
    """Only the first four file nodes are available during inventory."""
    gate = reference.checks()
    connection_data = pr.get('files')
    files = connection_data.get('nodes') if isinstance(connection_data, dict) else None
    if not isinstance(files, list):
        files = []
    paths, measured = [], {}
    for entry in files[:4]:
        path = entry.get('path') if isinstance(entry, dict) else None
        if (not isinstance(path, str) or not path or path in paths or path_reason(path, pr=True)
                or (gate and gate.file_reject(path))
                or entry.get('changeType') not in ('ADDED', 'MODIFIED', 'RENAMED')):
            continue
        size = sizes.get(pr['headRefOid'] + ':' + path)
        if size is not None:
            if size > PR_FILE_LIMIT:
                continue
            measured[path] = size
        paths.append(path)
    count = pr.get('changedFiles')
    return dict(paths=paths, path_bytes=measured, post_bytes=sum(measured.values()) if measured else None,
                sized_paths=len(measured),
                changedFiles=count if type(count) is int and count >= 0 else None)


def _priority(signal):
    # Three UTF-8 bytes per token is a scheduling heuristic, never a length check.
    if (signal['post_bytes'] or 0) >= 3 * 32_000:
        return 'large_post'
    if (signal['changedFiles'] or 0) > 4:
        return 'many_files'
    return 'other'


def _extra_paths(pulls, required):
    """One file per PR per round. Try recognized source files first in each round."""
    seen, choices = set(required), []
    for pr in pulls:
        paths = []
        for path in _signals(pr, {})['paths']:
            expr = pr['headRefOid'] + ':' + path
            if expr in seen:
                continue
            seen.add(expr)
            language = language_for(path)
            later = not language or language in DOCUMENTS or language in ('JSON', 'YAML', 'TOML', 'XML')
            paths.append((later, expr))
        for index, (later, expr) in enumerate(sorted(paths, key=lambda p: p[0])):
            choices.append((index, later, expr))
    for _, _, expr in sorted(choices, key=lambda p: p[:2]):
        yield expr


def prefilter(project, pulls, *, priorities=None, signals=None, fill_sizes=False):
    """Return per-number dispositions. Keep a stable 1% of likely short PRs in the real queue."""
    decisions, candidates, pending = {}, {}, {}
    for pr in pulls:
        n = pr['number']
        if detail := _over_limit(pr):
            decisions[n] = dict(reason='over_limit', detail=detail)
        elif _small_change(pr):
            candidates[n] = [pr['headRefOid'] + ':' + f['path'] for f in pr['files']['nodes']
                             if f['changeType'] != 'DELETED']
        if priorities is not None:
            pending[n] = pr
    required = list(dict.fromkeys(expr for group in candidates.values() for expr in group))
    if fill_sizes and priorities is not None:
        remaining = (pr for n, pr in pending.items() if n not in candidates and n not in decisions)
        sizes = _blob_sizes(project, required, _extra_paths(remaining, required))
    else:
        sizes = _blob_sizes(project, required)
    for n, group in candidates.items():
        if group and all(expr in sizes for expr in group) and (total := sum(sizes[e] for e in group)) <= 56_000:
            sampled = int(sha256(f'{project}#{n}'.encode()).hexdigest(), 16) % 100 == 0
            decisions[n] = dict(reason='audit' if sampled else 'likely_short', post_bytes=total)
    for n, pr in pending.items():
        if n in decisions and decisions[n]['reason'] != 'audit':
            continue
        signal = _signals(pr, sizes)
        priorities[n] = 'audit' if n in decisions else _priority(signal)
        if signals is not None:
            signals[n] = signal
    return decisions


PRIORITY_ORDER = ('audit', 'large_post', 'many_files', 'other')


def order_by_signals(numbers, priorities, signals, *, covered_paths=()):
    """Prefer fresh file bytes, including known collected paths. Never reject a PR."""
    seen = set(covered_paths)

    def rank(number):
        tier = priorities.get(number, 'other')
        signal = signals.get(number, {})
        count = signal.get('changedFiles') or 0
        # Each files page after the first consumes another request. An
        # unusually large nested diff may also tie up the rest of its batch.
        pages = 0 if tier == 'audit' else max(0, (count - 1) // 100)
        total = signal.get('post_bytes') or 0
        measured = signal.get('path_bytes', {})
        fresh = total - sum(size for path, size in measured.items() if path in seen)
        if tier == 'large_post' and fresh < total:
            tier = _priority(dict(post_bytes=fresh, changedFiles=count))
        repeated_unknown = not measured and not seen.isdisjoint(signal.get('paths', ()))
        return pages, PRIORITY_ORDER.index(tier), repeated_unknown, -fresh

    # At most 100 PRs, with at most four file hints each. Re-evaluate after
    # every pick so a small shared metadata file cannot hide a large new file.
    remaining, ordered = list(numbers), []
    while remaining:
        number = min(remaining, key=rank)
        remaining.remove(number)
        ordered.append(number)
        seen.update(signals.get(number, {}).get('paths', ()))
    return ordered


def inventory(project, cursor=None, line='both', *, errors=None, page_info=None, newest_first=False,
              repositories=None, prioritize=False, fill_sizes=False):
    """Enumerate one merged-PR page. The caller reconciles distinct numbers across pages."""
    owner, name = project_name(project).split('/')
    repo_fields = REPO if cursor is None else REPO_LIGHT
    page_size = 100
    query = '''query($o:String!, $n:String!, $after:String) {
      repository(owner:$o,name:$n){''' + repo_fields + '''
        pullRequests(states:[MERGED],first:''' + str(page_size) + ''',after:$after,orderBy:{field:CREATED_AT,direction:ASC}){
          ''' + PAGE + ''' nodes{number mergedAt headRefOid additions deletions changedFiles body
            comments{totalCount} reviews{totalCount} reviewThreads{totalCount} closingIssuesReferences{totalCount}
            commits{totalCount} files(first:4){totalCount nodes{path changeType}}}
        }
      }}'''
    if newest_first:
        query = query.replace('direction:ASC', 'direction:DESC')
    if repositories is not None:
        repo = repositories[project]
    elif line == 'repo':
        repo = repository_page([project])[project]
    else:
        lightweight_used = False
        # Retry only the failed page request, before screening or publishing any rows.
        for attempt in range(1, http_client.MAX_ATTEMPTS + 1):
            try:
                repo = graphql(query, o=owner, n=name, after=cursor)['repository']
                break
            except (OSError, IncompleteRead, urllib3.exceptions.HTTPError) as error:
                if isinstance(error, HTTPError) and not 500 <= error.code < 600:
                    raise
                delay = http_client.retry_delay(error, attempt)
                if delay is None or delay > http_client.MAX_WAIT:
                    raise
                if isinstance(error, HTTPError) and error.code in (502, 504):
                    # Drop the expensive file diff and halve page size (100 -> 50 -> 25),
                    # while keeping counts for sizing the batched detail query.
                    # A second timeout falls back to IDs only.
                    page_size = max(25, page_size // 2)
                    counts = '' if lightweight_used else ' '.join(key + '{totalCount}' for key in FIRST)
                    head = re.sub(
                        r'(pullRequests\([^)]*?first:)\d+',
                        rf'\g<1>{page_size}',
                        query[:query.index('nodes{number mergedAt')],
                        count=1,
                    )
                    query = head + 'nodes{number mergedAt headRefOid ' + counts + '}}}}'
                    lightweight_used = True
                http_client._wait(delay)
        if lightweight_used and page_info is not None:
            page_info['lightweight_page'] = True
    project = public_project(repo, require_default_branch=(cursor is None))
    if not isinstance(repo.get('id'), str) or not repo['id'].strip():
        raise ValueError('Missing GitHub repository identity')
    rows = []
    if line != 'pr' and not cursor:
        rows.append(candidate(project, repo['defaultBranchRef']['target']['oid']))
    if page_info is not None:
        page_info.update(project=project, repo_id=repo['id'], total=0)
        if rows:
            # Only the direct registration path receives this evidence. The public
            # manifest never carries a flag that would let it bypass source checks.
            page_info['repository'] = {k: v for k, v in repo.items() if k != 'pullRequests'}
    if line == 'repo':
        return rows, None
    page = repo['pullRequests']
    total = page['totalCount']
    if type(total) is not int or total < 0:
        raise ValueError('Invalid merged PR totalCount')
    if page_info is not None:
        page_info['total'] = total
    numbers = {}
    for pr in page['nodes']:
        if (not isinstance(pr, dict) or not pr.get('mergedAt') or not SHA.fullmatch(pr.get('headRefOid') or '')
                or type(pr.get('number')) is not int or pr['number'] < 1):
            if errors is None:
                raise ValueError('Unverified merged PR in inventory')
            errors.append(dict(project=project, number=pr.get('number') if isinstance(pr, dict) else None,
                               cursor=cursor, error='Unverified merged PR in inventory'))
            continue
        n = pr['number']
        if numbers.setdefault(n, pr) != pr:
            numbers[n] = None  # Conflicting evidence cannot support a skip.
    priorities = {} if prioritize else None
    signals = {} if prioritize and (fill_sizes or page_info is not None) else None
    decisions = prefilter(project, (pr for pr in numbers.values() if pr is not None),
                          priorities=priorities, signals=signals, fill_sizes=fill_sizes)
    if page_info is not None:
        page_info['decisions'] = {n: dict(info, head=numbers[n]['headRefOid']) for n, info in decisions.items()}
        # Retain discussion counts for the local Git screen as well as query
        # sizing. Collection still reads current totals, identities and cursors.
        page_info['pull_counts'] = {
            n: {key: pr[key]['totalCount'] for key in (*FIRST, 'comments', 'reviews')
                if isinstance(pr.get(key), dict) and type(pr[key].get('totalCount')) is int
                and pr[key]['totalCount'] >= 0}
               | ({'body_bytes': len(pr['body'].encode())} if isinstance(pr.get('body'), str) else {})
            for n, pr in numbers.items() if pr is not None
        }
    kept = [n for n in numbers if decisions.get(n, {}).get('reason') in (None, 'audit')]
    if prioritize:
        # Preserve original order within tiers and the very same candidate set.
        if fill_sizes:
            kept = order_by_signals(kept, priorities, signals)
        else:
            kept.sort(key=lambda n: PRIORITY_ORDER.index(priorities.get(n, 'other')))
        if page_info is not None:
            page_info['priorities'] = {n: priorities.get(n, 'other') for n in kept}
            page_info['signals'] = {n: signals[n] if n in signals else _signals({}, {}) for n in kept}
    rows.extend(candidate(project, number=number) for number in kept)
    # The stateful enumerator checks the entire cursor chain, including a
    # repeated current cursor, after receiving this page's verified rows.
    following = next_cursor(page, cursor if page_info is None else None)
    if page_info is None and not cursor and not following and len(numbers) != total:
        raise ValueError(f'Incomplete merged PR inventory: {len(numbers)} of {total}')
    return rows, following


def next_cursor(page, previous):
    info = page['pageInfo']
    if info['hasNextPage'] is False:
        return None
    cursor = info['endCursor']
    if (info['hasNextPage'] is not True or not isinstance(cursor, str) or not cursor
            or cursor == previous or not page['nodes']):
        raise ValueError('Incomplete GitHub pagination')
    return cursor


def search(query, cursor=None):
    page = graphql('''query($q:String!, $after:String){
      search(query:$q, type:REPOSITORY,first:100,after:$after){
        repositoryCount pageInfo{hasNextPage endCursor}
        nodes{... on Repository{''' + REPO + '''}}}}''',
        q=query + ' fork:false archived:false is:public sort:stars-desc', after=cursor)['search']
    names = []
    for repo in page['nodes']:
        if repo and not repo['isPrivate'] and not repo['isFork'] and not repo['isMirror'] and repo['defaultBranchRef']:
            name = project_name(repo['nameWithOwner'])
            if not (NON_ENGINEERING.search(name) or PROHIBITED.search(name)):
                names.append(name)
    return names, next_cursor(page, cursor), page['repositoryCount']


COMMENT = 'id author{login} createdAt body url'
CONNECTIONS = {
    'comments': COMMENT,
    'reviews': COMMENT + ' commit{oid} state submittedAt',
    'commits': 'commit{oid message}',
    'files': 'path changeType',
    'closingIssuesReferences': 'id number title body author{login} url repository{nameWithOwner isPrivate}',
    'reviewThreads': 'id comments(first:10){' + PAGE + ' nodes{' + COMMENT + ' path originalCommit{oid} diffHunk}}',
}
CLOSE = '... on ClosedEvent{id createdAt closer{... on PullRequest{id} ... on Commit{oid}}}'


def connection(field, body, after=False, *, first=100):
    args = f'first:{first}' + (',after:$after' if after else '')
    if field == 'timelineItems':
        args += ',itemTypes:[CLOSED_EVENT]'
    return f'{field}({args}){{{PAGE} nodes{{{body}}}}}'


PR_BATCH = 10
MAX_PR_BATCH = 10
SLIM_MAX_PR_BATCH = 20


def max_pr_batch():
    return SLIM_MAX_PR_BATCH if pr_slim_mode() else MAX_PR_BATCH


def pr_batch_size(rows=None):
    cap = max_pr_batch()
    value = os.getenv('DATACOLLECT_PR_BATCH', str(PR_BATCH))
    if not value.isdecimal() or not 1 <= int(value) <= cap:
        raise ValueError(f'DATACOLLECT_PR_BATCH must be 1..{cap}')
    if rows is not None and 'DATACOLLECT_PR_BATCH' not in os.environ:
        # The fixed-PR comparison saved points at ten only with inventory
        # counts. Missing counts retain the smaller five-PR detail request.
        for row in rows:
            try:
                hints = json.loads(row.get('boundary_note') or '{}').get('pull_counts') or {}
                complete = all(type(hints.get(key)) is int and hints[key] >= 0 for key in FIRST)
            except (ValueError, TypeError, AttributeError):
                complete = False
            if not complete:
                return 5
    return int(value)


# Commit parents come from verified Git objects. Commit nodes have no child
# connection; fill a page without spending nested connection budget.
FIRST = {'commits': 100, 'reviewThreads': 8, 'closingIssuesReferences': 1}
CHILDREN = {'commits': 0, 'reviewThreads': 1, 'closingIssuesReferences': 2}
ISSUE_DISCUSSION = ' ' + connection('timelineItems', CLOSE, first=4) + ' ' + connection('comments', COMMENT, first=32)
PULL_HEADER = '''{ id number title body author{login} createdAt closedAt
    state merged mergedAt mergeCommit{oid} headRefOid changedFiles '''


def nested_connections(sizes):
    return sum(sizes[key] * weight for key, weight in CHILDREN.items())


def first_pages(rows):
    """Spend spare child connections on the cheapest whole page savings first."""
    pages, expansions = [], []
    for index, row in enumerate(rows):
        hints = json.loads(row.get('boundary_note') or '{}').get('pull_counts') or {}
        sizes = {}
        for key, cap in FIRST.items():
            count = hints.get(key)
            if type(count) is not int or count < 0:
                count = cap
            if key == 'commits':
                count = max(1, count)
            sizes[key] = min(count, cap)
            # Later pages hold up to 100 items. For 118 commits, asking for
            # 18 on the first page saves one request, as would asking for 100.
            target = (count - 1) % 100 + 1 if count else 0
            if target > cap:
                expansions.append(((target - cap) * CHILDREN[key], index, key, target))
        pages.append(sizes)
    spare = len(pages) * nested_connections(FIRST) - sum(map(nested_connections, pages))
    for cost, index, key, target in sorted(expansions):
        if cost > spare:
            break
        pages[index][key] = target
        spare -= cost
    return pages


SLIM_FIRST = {'comments': 30, 'reviews': 25, 'reviewThreads': 15, 'closingIssuesReferences': 5}
SLIM_CONNECTIONS = {
    'comments': COMMENT,
    'reviews': COMMENT + ' commit{oid} state submittedAt',
    'closingIssuesReferences': 'id number title body author{login} url repository{nameWithOwner isPrivate}' + ISSUE_DISCUSSION,
    'reviewThreads': 'id comments(first:10){' + PAGE + ' nodes{' + COMMENT + ' path originalCommit{oid} diffHunk}}',
}
PULL_HEADER_SLIM = '''{ id number title body author{login} createdAt closedAt
    state merged mergedAt baseRefOid mergeCommit{oid} headRefOid changedFiles commits{totalCount} '''


def _pull_fields(sizes, *, slim=False):
    if slim:
        fields = [connection(key, body, first=SLIM_FIRST[key]) for key, body in SLIM_CONNECTIONS.items()]
        return PULL_HEADER_SLIM + ' '.join(fields) + '}'
    fields = []
    for key, body in CONNECTIONS.items():
        size = sizes.get(key, 100)
        # Even when inventory saw no children, request current IDs. New
        # discussions are fetched via pages() by ID, including closure events.
        if key == 'reviewThreads' and size == 0:
            body = 'id'
        if key == 'closingIssuesReferences' and size:
            body += ISSUE_DISCUSSION
        fields.append(connection(key, body, first=max(1, size)))
    return PULL_HEADER + ' '.join(fields) + '}'


def _repository(project, numbers, rows=(), *, cache_dir=None, slim=False):
    owner, name = project.split('/')
    aliases = [f'p{n}' for n in numbers] if len(numbers) > 1 else []
    expected_ids = set()
    for r in rows:
        note_id = json.loads(r.get('boundary_note') or '{}').get('repository_id')
        if note_id:
            expected_ids.add(note_id)
        elif r.get('github_repo_id'):
            expected_ids.add(r['github_repo_id'])
    cached = _read_repo_meta(project, next(iter(expected_ids)), cache_dir) if (numbers and len(expected_ids) == 1) else None
    repo_fields = REPO_LIGHT if cached else REPO
    fields = [repo_fields]
    for i, (number, sizes) in enumerate(zip(numbers, first_pages(rows), strict=True)):
        prefix = aliases[i] + ':' if aliases else ''
        fields.append(f'{prefix}pullRequest(number:{number})' + _pull_fields(sizes, slim=slim))
    query = 'query($o:String!, $n:String!){repository(owner:$o,name:$n){' + ' '.join(fields) + '}}'
    repo = graphql(query, o=owner, n=name, partial_aliases=aliases)['repository']
    if cached:
        if repo.get('id') == cached['id']:
            repo = dict(cached, **repo)
        else:
            # Identity changed relative to the inventory-pinned cache; drop stale cache
            # and let caller-side identity checks reject without an extra API call.
            _REPO_META_CACHE.pop(project_name(project), None)
            return repo
    if public_project(repo) != project:
        raise ValueError('Repository changed canonical name')
    if not cached and 'repositoryTopics' in repo:
        _write_repo_meta(project, repo, cache_dir)
    return repo


def _pull_request(row, repo, field):
    # A repository name and PR number can both be reused after a deletion.
    expected = json.loads(row.get('boundary_note') or '{}').get('repository_id')
    if expected is not None and repo.get('id') != expected:
        raise ValueError('Repository identity changed after inventory')
    return repo.get(field)


def prefetch_details(rows):
    """Prime only this worker's leased PRs. Attribute shared traffic once to the first row."""
    if len(rows) < 2:
        return
    project = rows[0]['project']
    numbers = []
    for row in rows:
        try:
            if (normalize(row)['kind'] != 'pr' or row['project'] != project
                    or row.get('raw_location') or row.get('rights_location')):
                return
        except (ValueError, TypeError):
            return  # Leave malformed rows to individual source validation.
        numbers.append(int(row['native_key'][5:]))
    if len(numbers) > max_pr_batch() or len(set(numbers)) != len(numbers):
        return
    before = stats(local=True)
    cache_dir = os.getenv('DATACOLLECT_REPO_META_DIR') or (
        Path(os.environ['DATACOLLECT_WORK_ROOT']) / 'repo-meta' if os.getenv('DATACOLLECT_WORK_ROOT') else None)
    try:
        repo = _repository(project, numbers, rows, cache_dir=cache_dir, slim=pr_slim_mode())
    except Exception as exc:
        # A transport error, unscoped error or throttle must not fan out into N retries.
        for row in rows:
            row['_detail_error'] = exc
    else:
        verified = []
        for row, number in zip(rows, numbers):
            try:
                pr = _pull_request(row, repo, f'p{number}')
            except ValueError as exc:
                row['_detail_error'] = exc
                continue
            verified.append(number)
            row['_batch_numbers'] = verified
            if isinstance(pr, dict) and type(pr.get('number')) is int and pr['number'] == number:
                row['_detail'] = (repo, pr)
            else:
                row['_detail_fallback'] = True
    finally:
        rows[0]['_traffic'] = {k: v - before[k] for k, v in stats(local=True).items()}


def pages(node, typename, field, body, counts):
    current = node.get(field)
    cursor, total, result, seen, cursors = None, None, [], set(), set()
    while True:
        if current is None:
            # Request only the remaining parent/comment connections. Counts
            # and cursors still come exclusively from the live responses.
            first = 100
            if total is not None and field in ('commits', 'reviewThreads'):
                first = min(first, total - len(result))
            query = ('query($id:ID!, $after:String){node(id:$id){id ... on ' + typename + '{'
                     + connection(field, body, True, first=first) + '}}}')
            following = graphql(query, id=node['id'], after=cursor)['node']
            if not following or following.get('id') != node['id']:
                raise ValueError(f'Mismatched GitHub {field} page identity')
            current = following[field]
        counts[field] = counts.get(field, 0) + 1
        observed = current.get('totalCount')
        if type(observed) is not int or observed < 0:
            raise ValueError(f'Invalid GitHub {field} totalCount')
        if total is None:
            total = observed
        elif observed != total:
            raise ValueError(f'GitHub {field} changed during collection')
        for item in current['nodes']:
            if not item:
                raise ValueError(f'Missing GitHub {field} evidence')
            identity = ((item['path'], item.get('changeType')) if field == 'files'
                        else item.get('id') or item['commit']['oid'])
            if identity in seen:
                raise ValueError(f'Duplicate GitHub {field} entry')
            seen.add(identity)
            result.append(item)
        cursor = next_cursor(current, cursor)
        if not cursor:
            if len(result) < total and field in ('files', 'commits'):
                raise PullLimit('platform_truncated', f'Incomplete {field}: {len(result)} of {total}')
            if len(result) != total:
                raise ValueError(f'Incomplete {field}: {len(result)} of {total}')
            return result
        if cursor in cursors or len(result) >= total:
            raise ValueError(f'Inconsistent GitHub {field} pagination')
        cursors.add(cursor)
        current = None


def discussion(item):
    entry = dict(id=item['id'], author=(item['author'] or {}).get('login'), body=item['body'],
                 created_at=item.get('submittedAt') or item['createdAt'], url=item['url'])
    if 'commit' in item:
        entry.update(commit=item['commit'], state=item['state'])
    if 'originalCommit' in item:
        entry.update(originalCommit=item['originalCommit'], path=item['path'], diff_hunk=item['diffHunk'])
    return entry


def changed_paths(entries, expected):
    """GitHub sometimes lists one type change as both DELETED and ADDED."""
    files, replacements = {}, []
    for entry in entries:
        path = entry['path']
        if path not in files:
            files[path] = entry
        elif {files[path]['changeType'], entry['changeType']} == {'DELETED', 'ADDED'}:
            files[path] = dict(path=path, changeType='MODIFIED')
            replacements.append(path)
        else:
            raise ValueError('Duplicate GitHub files entry')
    if len(files) != expected:
        raise ValueError('Missing PR HEAD commit or changed file evidence')
    return list(files.values()), replacements


def pull_material(pr, counts, *, git=None, slim=False):
    if not pr['merged'] or not pr['mergedAt'] or pr['state'] != 'MERGED':
        raise ValueError('PR is not verified as merged')
    if detail := _over_limit(pr):
        raise PullLimit('over_limit', detail)
    merge = (pr.get('mergeCommit') or {}).get('oid')
    if slim and ('files' not in pr or 'nodes' not in (pr.get('commits') or {})):
        from .git_material import ReconstructionMismatch
        parts = {k: pages(pr, 'PullRequest', k, v, counts)
                 for k, v in SLIM_CONNECTIONS.items()}
        expected_commits = (pr.get('commits') or {}).get('totalCount')
        try:
            if git is None:
                raise ReconstructionMismatch('No Git reader provided for slim PR reconstruction')
            commits, files_raw = git.reconstruct_pr(
                pr.get('baseRefOid'), pr['headRefOid'], merge, expected_commits, pr['changedFiles'])
            counts['_git_reconstruct'] = 'used'
        except ReconstructionMismatch as exc:
            counts['_git_reconstruct'] = 'fallback'
            counts['_git_reconstruct_reason'] = str(exc)[:200]
            node = {'id': pr['id']}
            commits = [item['commit'] for item in pages(node, 'PullRequest', 'commits', CONNECTIONS['commits'], counts)]
            files_raw = pages(node, 'PullRequest', 'files', CONNECTIONS['files'], counts)
    else:
        parts = {k: pages(pr, 'PullRequest', k, v, counts) for k, v in CONNECTIONS.items()}
        commits = [item['commit'] for item in parts['commits']]
        files_raw = parts['files']
    if not commits or commits[-1]['oid'] != pr['headRefOid']:
        raise ValueError('Missing PR HEAD commit or changed file evidence')
    files, replacements = changed_paths(files_raw, pr['changedFiles'])
    issues, inline = [], []
    for issue in parts['closingIssuesReferences']:
        if issue['repository']['isPrivate']:
            raise ValueError('Linked issue is not public')
        # A closing reference alone is only an intention. Require a matching closure event.
        events = pages(issue, 'Issue', 'timelineItems', CLOSE, counts)
        closed = [ev for ev in events if (ev['closer'] or {}).get('id') == pr['id'] or
                  (merge and (ev['closer'] or {}).get('oid') == merge)]
        if closed:
            comments = pages(issue, 'Issue', 'comments', COMMENT, counts)
            issues.append(dict(number=issue['number'], project=project_name(issue['repository']['nameWithOwner']),
                               title=issue['title'], body=issue['body'], author=(issue['author'] or {}).get('login'),
                               url=issue['url'], closure=closed, comments=list(map(discussion, comments))))
    for thread in parts['reviewThreads']:
        entries = pages(thread, 'PullRequestReviewThread', 'comments',
                        COMMENT + ' path originalCommit{oid} diffHunk', counts)
        inline.extend(map(discussion, entries))
    if len({c['id'] for c in inline}) != len(inline):
        raise ValueError('Duplicate inline review comment')
    material = dict(pr_id=pr['id'], sha=pr['headRefOid'], number=pr['number'], title=pr['title'], body=pr['body'],
                    created_at=pr['createdAt'], closed_at=pr['closedAt'], merged_at=pr['mergedAt'],
                    merge_sha=merge, author=(pr['author'] or {}).get('login'), issues=issues,
                    comments=list(map(discussion, parts['comments'])), reviews=list(map(discussion, parts['reviews'])),
                    review_comments=inline)
    if replacements:
        material['replaced_paths'] = replacements
    return material, commits, files


def _prefetch(store, row, git, number, head):
    # The current batch is leased. Nearby unclaimed PRs are hints only.
    if '_prefetch_ids' not in row or not row.get('source_id'):
        return
    if (git.root / 'HEAD').exists() and b' commit ' in git.git(
            'cat-file', '--batch-check', data=(head + '\n').encode()):
        return
    numbers = [number] + [n for n in row.get('_batch_numbers', ()) if n != number]
    nearby = store.prefetch_prs(row, row['_prefetch_ids'], limit=100 - len(numbers))
    numbers.extend(int(r['native_key'][5:]) for r in nearby if re.fullmatch(r'pull/[1-9]\d*', r['native_key']))
    if len(numbers) > 1:
        try:
            git.prefetch(numbers, head=head)
        except (ConnectionError, TimeoutError):
            # A missing remote ref must not disqualify other PRs. Read exact SHAs below.
            row['_prefetch_failed'] = True


def _repo_source(row):
    """Use only a fresh original-site inventory bound to this exact pinned repository."""
    saved = json.loads(row.get('boundary_note') or '{}').get('inventory')
    if saved and saved.get('mode') == 'ls-remote':
        if saved.get('project') != row['project'] or saved.get('sha') != row['url'].rsplit('/', 1)[-1]:
            raise ValueError('Repository ls-remote inventory differs from the registered identity or commit')
        repo = dict(id=None, nameWithOwner=row['project'], description=None,
                    repositoryTopics={'nodes': []}, _inventory_mode='ls-remote')
        return repo, saved['checked_at']
    if saved:
        repo = saved['repository']
        if (not repo.get('id') or public_project(repo) != row['project'] or
                repo['defaultBranchRef']['target']['oid'] != row['url'].rsplit('/', 1)[-1]):
            raise ValueError('Repository inventory differs from the registered identity or commit')
        if 0 <= time.time() - saved['checked_at'] < _inventory_ttl():
            return repo, saved['checked_at']
    repo = _repository(row['project'], [])
    if saved and repo.get('id') != saved['repository']['id']:
        raise ValueError('Repository identity changed after inventory')
    return repo, None


def _usage(before, after):
    requests = after['graphql_requests'] - before['graphql_requests']
    priced = after['graphql_priced'] - before['graphql_priced']
    return dict(graphql_cost=after['graphql_cost'] - before['graphql_cost'],
                graphql_requests=requests, graphql_unknown=max(0, requests - priced))


def collect(store, row):
    from .assembly import DOMAINS
    from .git_material import GitObjects, fetch_codeload_repo
    project, kind = row['project'], row['kind']
    if kind == 'pr':
        number = int(row['native_key'].split('/')[1])
    before = stats(local=True)
    for field, amount in row.pop('_traffic', {}).items():
        before[field] -= amount
    counts = {}
    git = GitObjects(store.work, project)
    cache_dir = os.getenv('DATACOLLECT_REPO_META_DIR') or (store.work / 'repo-meta' if store.work else None)
    try:
        if '_detail_error' in row:
            raise row.pop('_detail_error')
        checked_at = None
        if kind == 'repo':
            repo, checked_at = _repo_source(row)
        elif '_detail' in row:
            repo, pr = row.pop('_detail')
        else:
            repo = _repository(project, [number], [row], cache_dir=cache_dir, slim=pr_slim_mode())
            pr = _pull_request(row, repo, 'pullRequest')
        source = dict(kind=kind, project=project, description=repo['description'],
                      topics=[n['topic']['name'] for n in repo['repositoryTopics']['nodes']])
        owner_type = (repo.get('owner') or {}).get('__typename')
        if owner_type in ('Organization', 'User'):
            source['owner_type'] = owner_type
        if repo.get('_inventory_mode') == 'ls-remote':
            source['github_api_metadata'] = False
        if 'licenseInfo' in repo:
            source['repository_spdx'] = (repo['licenseInfo'] or {}).get('spdxId')
        if kind == 'pr':
            if not pr or type(pr.get('number')) is not int or pr['number'] != number:
                raise ValueError('Unexpected pull request identity')
            detail, commits, files = pull_material(pr, counts, git=git, slim=pr_slim_mode())
            source.update(detail)
            _prefetch(store, row, git, number, detail['sha'])
        else:
            source['sha'] = row['url'].rsplit('/', 1)[-1]
            commits, files = [], None
        if row.get('domain') in DOMAINS:
            source['domain'] = row['domain']
        elif row.get('_repo_label'):
            source['domain'] = row['_repo_label']['domain']
        reconstruct_state = counts.pop('_git_reconstruct', None)
        reconstruct_reason = counts.pop('_git_reconstruct_reason', None)
        codeload_bytes = None
        root_commit = None
        if kind == 'repo' and os.getenv('DATACOLLECT_REPO_TRANSPORT', 'git') == 'codeload':
            loaded = fetch_codeload_repo(store.work, project, source['sha'])
            codeload_bytes = loaded['compressed_bytes']
            source.update(files=loaded['files'], licenses=loaded['licenses'],
                          first_date_basis=loaded['first_date_basis'])
        else:
            git.read(source, commits, files)
            if kind == 'repo':
                candidate_root = git.root_commit(source['sha'])
                if (isinstance(candidate_root, str) and len(candidate_root) == 40
                        and all(c in '0123456789abcdef' for c in candidate_root.lower())):
                    root_commit = candidate_root.lower()
                    source['root_commit_sha'] = root_commit
        if row.get('source_id') and (repo.get('id') or root_commit):
            store.set_source_identity(row['source_id'], github_repo_id=repo.get('id'),
                                      root_commit_sha=root_commit)
        witness = source['licenses'][0]
        rights = witness['text'].encode()
        raw = json.dumps(source, ensure_ascii=False, separators=(',', ':')).encode()
        retrieval = ('git ls-remote and fixed Git objects' if repo.get('_inventory_mode') == 'ls-remote'
                     else 'GitHub GraphQL and fixed Git objects')
        if codeload_bytes is not None:
            retrieval = ('git ls-remote and codeload archive' if repo.get('_inventory_mode') == 'ls-remote'
                         else 'GitHub GraphQL and codeload archive')
        proof = dict(sha=source['sha'], license_path=witness['path'], license_paths=[l['path'] for l in source['licenses']],
                     pages=counts, file_count=len(source['files']), commit_count=len(commits), git_fetches=git.fetches,
                     **_usage(before, stats(local=True)), retrieval=retrieval)
        if source.get('license_manifests'):
            proof['license_manifest_blobs'] = {m['path']: m['blob'] for m in source['license_manifests']}
        if codeload_bytes is not None:
            proof['codeload_compressed_bytes'] = codeload_bytes
        if reconstruct_state == 'used':
            proof['git_reconstruct'] = True
        elif reconstruct_state == 'fallback':
            proof['git_reconstruct_fallback'] = True
            proof['git_reconstruct_reason'] = reconstruct_reason
        if root_commit:
            proof['root_commit_sha'] = root_commit
        if checked_at is not None:
            proof.update(retrieval=retrieval.replace('GitHub GraphQL', 'GitHub inventory'),
                         repository_id=repo['id'], inventory_checked_at=checked_at)
        if row.get('_prefetch_failed'):
            proof['prefetch_failed'] = True
        if row.get('_detail_fallback'):
            proof['graphql_fallback'] = True
        if kind == 'pr':
            proof['repository_id'] = repo['id']
            proof.update({key: source[key] for key in ('merged_at', 'created_at', 'closed_at', 'merge_sha')})
        else:
            proof['first_date_basis'] = source['first_date_basis']
        return raw, rights, proof
    finally:
        after = stats(local=True)
        store.record_traffic(row, after['requests'] - before['requests'] + git.fetches,
                             after['bytes_in'] - before['bytes_in'], usage=_usage(before, after))
