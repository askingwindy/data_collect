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
from .source_filter import DOCUMENTS, language_for
from .pr_checks import PR_FILE_LIMIT, PR_COMMIT_LIMIT, PR_CHANGED_FILE_LIMIT
from . import pr_checks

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
                    failure = ValueError('GitHub GraphQL partial response: ' + str(error.get('message'))[:300])
                    failure.graphql_error_types = {entry.get('type') for entry in errors}
                    raise failure
                result['repository'].pop(path[1], None)
                if error.get('type') in {'FORBIDDEN', 'NOT_FOUND'}:
                    failure = ValueError('GitHub PR detail unavailable: ' + str(error.get('type')))
                    failure.graphql_error_types = {error.get('type')}
                    result['repository'].setdefault('_pull_errors', {})[path[1]] = failure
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
    if repo and any(repo.get(flag) is True for flag in ('isPrivate', 'isFork', 'isMirror')):
        from .errors import SourceRejected
        raise SourceRejected('non_original_repository', 'Need original public GitHub repository; private, fork or mirror excluded')
    if not repo or repo['isPrivate'] or repo['isFork'] or repo['isMirror'] or (require_default_branch and not repo.get('defaultBranchRef')):
        raise ValueError('Need original public GitHub repository with a default branch')
    name = project_name(repo['nameWithOwner'])
    if PROHIBITED.search(name.split('/', 1)[-1]):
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
    from .repo_policy import grouped
    repo_fields = REPO + (' stargazerCount diskUsage mergedInventory:pullRequests(states:[MERGED]){totalCount}' if grouped() else '')
    if len(projects) == 1:
        owner, name = project_name(projects[0]).split('/')
        result = graphql('query($o:String!, $n:String!){repository(owner:$o,name:$n){' + repo_fields + '}}',
                         o=owner, n=name)
        return {projects[0]: result['repository']}
    aliases = {}
    fields = []
    for i, project in enumerate(projects):
        owner, name = project_name(project).split('/')
        alias = f'r{i}'
        aliases[alias] = project
        fields.append(f'{alias}:repository(owner:{json.dumps(owner)},name:{json.dumps(name)}){{{repo_fields}}}')
    result = graphql('query{' + ' '.join(fields) + '}', repo_aliases=aliases)
    return {project: result.get(alias) for alias, project in aliases.items()}


class PullLimit(ValueError):
    """A local size limit or a terminal page that demonstrably lacks requested data."""
    def __init__(self, reason, detail):
        self.reason = reason
        super().__init__(f'{reason}: {detail}')


class LocalGitRejected(ValueError):
    def __init__(self, verdict):
        self.verdict = verdict
        super().__init__(verdict['reason'])


def _over_limit(pr):
    # Local collection limits, not an assertion about GraphQL server pagination.
    commits = pr.get('commits')
    for label, count, cap in (('commits', commits.get('totalCount') if isinstance(commits, dict) else None, PR_COMMIT_LIMIT),
                              ('files', pr.get('changedFiles'), PR_CHANGED_FILE_LIMIT)):
        if type(count) is int and count > cap:
            return f'local resource limit: {label} {count} > {cap}'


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
        if (not isinstance(path, str) or not path or path in paths or pr_checks.path_reason(path)
                or (gate and pr_checks.file_issue(gate, path))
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
    size = signal.get('post_bytes')
    if type(size) is int and size >= 3 * 32_000:
        return 'large_post'
    count, commits = signal.get('changedFiles'), signal.get('commits')
    if type(count) is int and count >= 5:
        return 'many_files'
    if type(commits) is int and commits >= 2:
        return 'multi_commit'
    # The two observed counts are a weak yield signal only when both are
    # positive integers. Missing, zero, negative and boolean values stay unknown.
    if type(count) is int and 0 < count < 5 and type(commits) is int and commits == 1:
        return 'low_signal'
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


PRIORITY_ORDER = ('audit', 'large_post', 'many_files', 'multi_commit', 'other', 'low_signal')


def order_by_signals(numbers, priorities, signals, *, covered_paths=()):
    """Prefer fresh file bytes, including known collected paths. Never reject a PR."""
    seen = set(covered_paths)

    def rank(number):
        tier = priorities.get(number, 'other')
        signal = signals.get(number, {})
        count = signal.get('changedFiles')
        count = count if type(count) is int and count > 0 else 0
        # Each files page after the first consumes another request. An
        # unusually large nested diff may also tie up the rest of its batch.
        pages = 0 if tier == 'audit' else max(0, (count - 1) // 100)
        total = signal.get('post_bytes') or 0
        measured = signal.get('path_bytes', {})
        fresh = total - sum(size for path, size in measured.items() if path in seen)
        if tier == 'large_post' and fresh < total:
            tier = _priority(dict(signal, post_bytes=fresh, changedFiles=count))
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
        max_attempts = max(http_client.MAX_ATTEMPTS, http_client.MAX_SSL_EOF_ATTEMPTS)
        for attempt in range(1, max_attempts + 1):
            try:
                repo = graphql(query, o=owner, n=name, after=cursor)['repository']
                break
            except (OSError, IncompleteRead, urllib3.exceptions.HTTPError) as error:
                if isinstance(error, HTTPError) and not 500 <= error.code < 600:
                    raise
                delay = http_client.retry_delay(error, attempt)
                if delay is None or delay > http_client.MAX_WAIT or attempt >= max_attempts:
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


class RefillUnavailable(ValueError):
    """The verified repository is unavailable for automatic PR replenishment."""


_LIST_BOT_AUTHORS = frozenset({
    'dependabot', 'dependabot[bot]', 'dependabot-preview', 'dependabot-preview[bot]',
    'renovate', 'renovate[bot]', 'github-actions', 'github-actions[bot]',
    'pre-commit-ci', 'pre-commit-ci[bot]', 'depfu', 'depfu[bot]',
    'greenkeeper', 'greenkeeper[bot]', 'snyk-bot', 'pyup-bot',
})
_LIST_BOT_BUMP_RE = re.compile(
    r'^(?:(?:chore|build|ci)\(deps(?:-dev)?\)|(?:deps?|update|upgrade|bump|auto[- ]?update|pre-commit)\b)'
    r'.*(?:lock|dep(?:s|endenc\w*)?|version|action|hook|package|\bv?\d+\.\d+)',
    re.IGNORECASE,
)


def _list_bot_trivial_reason(pr, author):
    if not isinstance(author, str) or author.strip().lower() not in _LIST_BOT_AUTHORS:
        return None
    title = pr.get('title')
    if not isinstance(title, str) or not _LIST_BOT_BUMP_RE.search(title.strip()):
        return None
    # Require zero discussion and small diff before list-level rejection.
    for key in ('comments', 'reviews', 'reviewThreads', 'closingIssuesReferences'):
        node = pr.get(key)
        if not isinstance(node, dict) or type(node.get('totalCount')) is not int or node['totalCount'] != 0:
            return None
    changed = pr.get('changedFiles')
    adds = pr.get('additions')
    dels = pr.get('deletions')
    if (type(changed) is int and 0 <= changed <= 4
            and type(adds) is int and type(dels) is int and adds >= 0 and dels >= 0 and adds + dels <= 100):
        return 'bot_dependency_or_release'
    return None


def _iso_utc(value):
    if not isinstance(value, str) or not value:
        return None
    from datetime import datetime
    return datetime.fromisoformat(value.replace('Z', '+00:00'))


def merged_pr_page(project, cursor=None, *, repository_id=None, direction='DESC', request_info=None, merged_before=None,
                   cached_screen=None):
    """Read a merged-PR page, optionally checking only existing local material."""
    if direction not in ('DESC', 'ASC'):
        raise ValueError('PR replenishment requires direction DESC or ASC')
    from .scheduling import settings as schedule_settings
    page_size = schedule_settings()['page_size']
    fields = REPO_LIGHT + ' pullRequests(states:[MERGED],first:' + str(page_size) + ''',after:$after,
      orderBy:{field:CREATED_AT,direction:''' + direction + '}){' + PAGE + '''
      nodes{number title author{login} mergedAt createdAt headRefOid additions deletions changedFiles body
        commits{totalCount} comments{totalCount} reviews{totalCount}
        reviewThreads{totalCount} closingIssuesReferences{totalCount}}}'''
    if repository_id:
        query = 'query($id:ID!,$after:String){node(id:$id){... on Repository{' + fields + '}}}'
        variables, key = dict(id=repository_id, after=cursor), 'node'
    else:
        owner, name = project_name(project).split('/')
        query = 'query($o:String!,$n:String!,$after:String){repository(owner:$o,name:$n){' + fields + '}}'
        variables, key = dict(o=owner, n=name, after=cursor), 'repository'
    # Retry the same cursor only; publication happens after full page validation.
    max_attempts = max(http_client.MAX_ATTEMPTS, http_client.MAX_SSL_EOF_ATTEMPTS)
    for attempt in range(1, max_attempts + 1):
        if request_info is not None:
            request_info['page_attempts'] = attempt
        try:
            repo = graphql(query, **variables)[key]
            break
        except ValueError as error:
            if getattr(error, 'graphql_error_types', set()) & {'NOT_FOUND', 'FORBIDDEN'}:
                raise RefillUnavailable(str(error)) from error
            raise
        except (OSError, IncompleteRead, urllib3.exceptions.HTTPError) as error:
            if isinstance(error, HTTPError) and not 500 <= error.code < 600:
                raise
            delay = http_client.retry_delay(error, attempt)
            if delay is None or delay > http_client.MAX_WAIT or attempt >= max_attempts:
                raise
            http_client._wait(delay)
    try:
        canonical = public_project(repo, require_default_branch=False)
    except ValueError as error:
        raise RefillUnavailable(str(error)) from error
    found_id = repo.get('id')
    if (not isinstance(found_id, str) or not found_id.strip()
            or (repository_id and found_id != repository_id)):
        raise RefillUnavailable('Merged PR inventory repository identity changed')
    page = repo.get('pullRequests')
    if (not isinstance(page, dict) or type(page.get('totalCount')) is not int
            or page['totalCount'] < 0 or not isinstance(page.get('nodes'), list)
            or len(page['nodes']) > page_size or len(page['nodes']) > page['totalCount']):
        raise ValueError('Invalid merged PR inventory page')
    following = next_cursor(page, cursor)
    end_cursor = page['pageInfo'].get('endCursor')
    if end_cursor is not None and (not isinstance(end_cursor, str) or not end_cursor):
        raise ValueError('Invalid merged PR inventory cursor')
    rows, seen, after_cutoff, cached_pairs = [], {}, 0, []
    raw_bounds = []
    cutoff_dt = _iso_utc(merged_before) if merged_before is not None else None
    for pr in page['nodes']:
        if (not isinstance(pr, dict) or type(pr.get('number')) is not int or pr['number'] < 1
                or not isinstance(pr.get('mergedAt'), str) or not pr['mergedAt']
                or not SHA.fullmatch(pr.get('headRefOid') or '')):
            raise ValueError('Unverified merged PR in inventory')
        number = pr['number']
        if number in seen:
            if seen[number] != pr:
                raise ValueError('Conflicting merged PR inventory number')
            continue
        seen[number] = pr
        created_at = pr.get('createdAt') if isinstance(pr.get('createdAt'), str) and pr.get('createdAt') else None
        raw_bounds.append((created_at, number))
        counts = {key: pr[key]['totalCount'] for key in (*FIRST, 'comments', 'reviews')
                  if isinstance(pr.get(key), dict) and type(pr[key].get('totalCount')) is int
                  and pr[key]['totalCount'] >= 0}
        counts.update({key: pr[key] for key in ('additions', 'deletions', 'changedFiles')
                       if type(pr.get(key)) is int and pr[key] >= 0})
        counts['source'] = 'graphql'
        if type(pr.get('changedFiles')) is int and pr['changedFiles'] >= 0:
            counts['changed_files'] = pr['changedFiles']
        if isinstance(pr.get('body'), str):
            counts['body_bytes'] = len(pr['body'].encode('utf-8'))
        row = dict(candidate(canonical, number=number), _repository_id=found_id,
                   _head_sha=pr['headRefOid'], _pull_counts=counts, _merged_at=pr['mergedAt'])
        if created_at is not None:
            row['_created_at'] = created_at
        if cutoff_dt is not None:
            if _iso_utc(pr['mergedAt']) > cutoff_dt:
                after_cutoff += 1
                continue
        if detail := _over_limit(pr):
            row['_refill_rejection'] = dict(reason_code='over_limit', reason='over_limit: ' + detail)
        else:
            author = pr.get('author')
            author = author.get('login') if isinstance(author, dict) else None
            if isinstance(pr.get('title'), str) and isinstance(author, str) and (
                    reason := _list_bot_trivial_reason(pr, author)):
                row['_refill_rejection'] = dict(reason_code='trivial_pr_change',
                    reason=f'Trivial PR change ({reason})', stage='inventory',
                    evidence='bot_bump_zero_discussion_small_change')
        rows.append(row)
        if cached_screen is not None and '_refill_rejection' not in row:
            cached_pairs.append((row, pr))
    if cached_pairs:
        try:
            rejections = cached_screen(cached_pairs)
        except Exception:
            rejections = {}  # An optional local optimization cannot lose a page.
        for row, pr in cached_pairs:
            if isinstance(rejections, dict) and isinstance(rejections.get(pr['number']), dict):
                row['_refill_rejection'] = rejections[pr['number']]
    if cursor is None and following is None and len(seen) != page['totalCount']:
        raise ValueError('Incomplete merged PR inventory first page')
    created_values = [(dt, raw) for raw, _ in raw_bounds if raw is not None and (dt := _iso_utc(raw)) is not None]
    min_created_at = min(created_values, key=lambda pair: pair[0])[1] if created_values else None
    max_created_at = max(created_values, key=lambda pair: pair[0])[1] if created_values else None
    boundary = dict(
        first_created_at=raw_bounds[0][0] if raw_bounds else None,
        first_number=raw_bounds[0][1] if raw_bounds else None,
        last_created_at=raw_bounds[-1][0] if raw_bounds else None,
        last_number=raw_bounds[-1][1] if raw_bounds else None,
        min_created_at=min_created_at,
        max_created_at=max_created_at,
    )
    asc_cutoff_reached = False
    exhausted = following is None
    next_cur = end_cursor if following is None else following
    # Because createdAt <= mergedAt on GitHub, once ASC sees a page whose
    # minimum createdAt is strictly past merged_before, no later ASC page can
    # contain any PR merged on or before merged_before.
    if (direction == 'ASC' and cutoff_dt is not None and created_values
            and len(created_values) == len(raw_bounds)
            and min(dt for dt, _ in created_values) > cutoff_dt):
        asc_cutoff_reached = True
        exhausted = True
        next_cur = None
        boundary['asc_cutoff_reached'] = True
    return dict(rows=rows, project=canonical, repo_id=found_id, total=page['totalCount'], after_cutoff=after_cutoff,
                next_cursor=next_cur, exhausted=exhausted, direction=direction,
                boundary=boundary, asc_cutoff_reached=asc_cutoff_reached)


def cached_pr_eligible(pr):
    """Only complete, current, tiny single-commit inventory boundaries qualify."""
    if not isinstance(pr, dict):
        return False
    return (type(pr.get('number')) is int and pr['number'] > 0
            and isinstance(pr.get('headRefOid'), str) and bool(SHA.fullmatch(pr['headRefOid']))
            and type(pr.get('changedFiles')) is int and 1 <= pr['changedFiles'] <= 4
            and isinstance(pr.get('title'), str) and bool(pr['title'].strip())
            and isinstance(pr.get('body'), str) and isinstance(pr.get('mergedAt'), str) and bool(pr['mergedAt'])
            and 'author' in pr and (pr['author'] is None or isinstance(pr['author'], dict)
                and isinstance(pr['author'].get('login'), str) and bool(pr['author']['login']))
            and isinstance(pr.get('commits'), dict) and type(pr['commits'].get('totalCount')) is int
            and pr['commits']['totalCount'] == 1
            and all(isinstance(pr.get(k), dict) and type(pr[k].get('totalCount')) is int
                    and pr[k]['totalCount'] == 0 for k in
                    ('comments', 'reviews', 'reviewThreads', 'closingIssuesReferences')))


def cached_pr_rejections(work, pairs):
    """Use one current list response and a warm grouped cache, without fetching."""
    from .errors import BodyBelowTokenMinimum
    from .assembly import build_parsed
    from .git_material import GitObjects
    from .repo_policy import grouped

    if not grouped() or not pairs:
        return {}
    project = pairs[0][0]['project']
    git = GitObjects(work, project)
    git.select_pr_cache()
    if not (git.root / 'HEAD').exists():
        return {}
    eligible = [(row, pr) for row, pr in pairs
                if row.get('project') == project and cached_pr_eligible(pr)]
    # A single SSD probe handles the cold majority; no per-missing-PR subprocess.
    local = git._local_commits([pr.get('headRefOid') for _, pr in eligible])
    rejections = {}
    for row, pr in eligible:
        head = pr.get('headRefOid')
        if head not in local:
            continue
        try:
            source = git.cached_pr_source(pr)
            if source is None:
                continue
            try:
                text, _ = build_parsed(row, source)
                body_bytes = len(text.encode('utf-8'))
            except BodyBelowTokenMinimum as exc:
                body_bytes = exc.body_bytes
            if body_bytes >= 32000:
                continue
            rejections[pr['number']] = dict(
                reason_code='token_short', stage='inventory', evidence='cached_pr_body',
                reason='Final assembled PR body below 32000 UTF-8 bytes (cached inventory)',
                body_bytes=body_bytes, head_sha=head, repository_id=row['_repository_id'],
                commit_count=1, discussion_counts={k: 0 for k in
                    ('comments', 'reviews', 'reviewThreads', 'closingIssuesReferences')})
        except (ValueError, OSError, KeyError, TypeError, IndexError, StopIteration):
            continue
    return rejections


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
        q=query + ' fork:false is:public sort:stars-desc', after=cursor)['search']
    names = []
    for repo in page['nodes']:
        if repo and not repo['isPrivate'] and not repo['isFork'] and not repo['isMirror'] and repo['defaultBranchRef']:
            name = project_name(repo['nameWithOwner'])
            if not (NON_ENGINEERING.search(name.split('/', 1)[-1]) or PROHIBITED.search(name.split('/', 1)[-1])):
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
    from .repo_policy import grouped
    default = SLIM_MAX_PR_BATCH if grouped() and pr_slim_mode() else PR_BATCH
    value = os.getenv('DATACOLLECT_PR_BATCH', str(default))
    if not value.isdecimal() or not 1 <= int(value) <= cap:
        raise ValueError(f'DATACOLLECT_PR_BATCH must be 1..{cap}')
    size = int(value)
    if rows is not None and 'DATACOLLECT_PR_BATCH' not in os.environ:
        if pr_slim_mode():
            return _slim_prefix_size(rows, size, automatic=True)
        if any(not _complete_pull_counts(_pull_hints(row)) for row in rows[:size]):
            return 5
    return size


# Commit parents come from verified Git objects. Commit nodes have no child
# connection; fill a page without spending nested connection budget.
FIRST = {'commits': 100, 'reviewThreads': 8, 'closingIssuesReferences': 1}
CHILDREN = {'commits': 0, 'reviewThreads': 1, 'closingIssuesReferences': 2}
ISSUE_DISCUSSION = ' ' + connection('timelineItems', CLOSE, first=4) + ' ' + connection('comments', COMMENT, first=32)
PULL_HEADER = '''{ id number title body author{login} createdAt closedAt
    state merged mergedAt mergeCommit{oid} headRefOid changedFiles '''


def nested_connections(sizes):
    return sum(sizes[key] * weight for key, weight in CHILDREN.items())


def first_pages(rows, *, slim=False):
    """Spend spare child connections on the cheapest whole page savings first."""
    if slim:
        return _slim_first_pages(list(rows))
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


# Use the existing nested-connection budget; additional threads/issues still
# pass through pages(), including their comments and closure events.
SLIM_FIRST = {'comments': 30, 'reviews': 25, 'reviewThreads': 6, 'closingIssuesReferences': 1}
SLIM_CONNECTIONS = {
    'comments': COMMENT,
    'reviews': COMMENT + ' commit{oid} state submittedAt',
    'closingIssuesReferences': 'id number title body author{login} url repository{nameWithOwner isPrivate}' + ISSUE_DISCUSSION,
    'reviewThreads': 'id comments(first:10){' + PAGE + ' nodes{' + COMMENT + ' path originalCommit{oid} diffHunk}}',
}
PULL_HEADER_SLIM = '''{ id number title body author{login} createdAt closedAt
    state merged mergedAt baseRefOid mergeCommit{oid} headRefOid changedFiles '''

# GitHub rounds requested connection work into points. Keep a shared detail
# query below the 1.5-point rounding boundary, including repository topics.
SLIM_CONNECTION_BUDGET = 149


def _pull_hints(row):
    try:
        hints = json.loads(row.get('boundary_note') or '{}').get('pull_counts')
        return hints if isinstance(hints, dict) else {}
    except (ValueError, TypeError, AttributeError):
        return {}


def _complete_pull_counts(hints):
    return all(type(hints.get(key)) is int and hints[key] >= 0 for key in FIRST)


def _slim_base_pages(hints):
    pages = []
    for counts in hints:
        sizes = dict(commits=100, files=100)
        for key, default in SLIM_FIRST.items():
            count = counts.get(key)
            known = type(count) is int and count >= 0
            sizes[key] = min(count, default) if known else default
            if key in ('comments', 'reviews'):
                sizes[key] = max(default, min(count, 100)) if known else default
        pages.append(sizes)
    return pages


def _slim_connections(pages):
    # Six direct PR connections; zero hints still request a current ID but
    # omit its child connections. pages() subsequently hydrates any new IDs.
    return 1 + sum(6 + sizes['reviewThreads'] + 2 * sizes['closingIssuesReferences']
                   for sizes in pages)


def _slim_prefix_size(rows, cap, *, automatic=False):
    hints = [_pull_hints(row) for row in rows[:cap]]
    if any(not _complete_pull_counts(counts) for counts in hints):
        # Unknown inventory retains the measured five-item automatic path.
        # Explicit/leased batches remain shared: splitting twenty unknowns
        # into four requests would cost more than one larger request.
        return min(cap, 5) if automatic else cap
    pages = _slim_base_pages(hints)
    total, size = 1, 0
    for counts, page in zip(hints, pages):
        preferred = dict(page)
        for key in ('reviewThreads', 'closingIssuesReferences'):
            count = counts.get(key)
            if type(count) is int and count > page[key]:
                preferred[key] = max(page[key], (count - 1) % 100 + 1)
        work = _slim_connections([preferred]) - 1
        if work + 1 > SLIM_CONNECTION_BUDGET:
            work = _slim_connections([page]) - 1
        if size and total + work > SLIM_CONNECTION_BUDGET:
            break
        total += work
        size += 1
    return max(1, size)


def _slim_first_pages(rows):
    hints = [_pull_hints(row) for row in rows]
    pages = _slim_base_pages(hints)
    spare = SLIM_CONNECTION_BUDGET - _slim_connections(pages)
    expansions = []
    for index, (counts, sizes) in enumerate(zip(hints, pages)):
        for key in ('reviewThreads', 'closingIssuesReferences'):
            count = counts.get(key)
            if type(count) is not int or count <= sizes[key]:
                continue
            # The remainder saves exactly one later 100-item page, without
            # paying for larger first pages that cannot remove a request.
            target = (count - 1) % 100 + 1
            cost = (target - sizes[key]) * CHILDREN[key]
            if cost > 0:
                expansions.append((cost, index, key, target))
    for cost, index, key, target in sorted(expansions):
        if cost > spare:
            break
        pages[index][key] = target
        spare -= cost
    return pages


def slim_detail_connections(rows):
    """Connection-work estimate for the exact Slim first-screen plan."""
    return _slim_connections(first_pages(rows, slim=True))


def _pull_fields(sizes, *, slim=False):
    if slim:
        fields = []
        for key, body in SLIM_CONNECTIONS.items():
            size = sizes.get(key, SLIM_FIRST[key])
            if key == 'reviewThreads' and size == 0:
                body = 'id'
            if key == 'closingIssuesReferences' and size == 0:
                body = CONNECTIONS[key]
            fields.append(connection(key, body, first=max(1, size)))
        fields.extend(connection(key, CONNECTIONS[key], first=max(1, sizes.get(key, 100)))
                      for key in ('commits', 'files'))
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
        expected_ids.update(value for value in (
            note_id, r.get('_registry_github_repo_id'), r.get('github_repo_id')) if value)
    cached = _read_repo_meta(project, next(iter(expected_ids)), cache_dir) if (numbers and len(expected_ids) == 1) else None
    repo_fields = REPO_LIGHT if cached else REPO
    fields = [repo_fields]
    for i, (number, sizes) in enumerate(zip(numbers, first_pages(rows, slim=slim), strict=True)):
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
    if field in repo.get('_pull_errors', {}):
        raise repo['_pull_errors'][field]
    return repo.get(field)


def _smaller_detail_batch(error):
    """Only capacity/transport failures justify splitting a shared detail request."""
    if isinstance(error, HTTPError):
        return error.code in (408, 413, 500, 502, 503, 504) and not (error.headers or {}).get('Retry-After')
    types = getattr(error, 'graphql_error_types', set())
    if types & {'FORBIDDEN', 'NOT_FOUND', 'RATE_LIMITED'}:
        return False
    if types & {'MAX_NODE_LIMIT_EXCEEDED', 'INTERNAL', 'SERVICE_UNAVAILABLE', 'TIMEOUT'}:
        return True
    if isinstance(error, ValueError) and str(error).startswith('GitHub GraphQL partial response:'):
        return bool(re.search(r'timeout|timed out|response.{0,40}(?:too large|exceed)|'
                              r'(?:maximum|exceeded).{0,30}(?:nodes|size)', str(error), re.I))
    return isinstance(error, (TimeoutError, ConnectionError, IncompleteRead, URLError,
                              urllib3.exceptions.HTTPError, json.JSONDecodeError))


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
    started = time.perf_counter()
    # Once reduced, keep later siblings at that size. No per-item retry fan-out:
    # 20/15 -> 10 -> 5, then preserve the error on every affected leased row.
    size = len(rows)
    offset = 0
    try:
        while offset < len(rows):
            remaining = rows[offset:offset + size]
            planned = _slim_prefix_size(remaining, size) if pr_slim_mode() else size
            group = rows[offset:offset + planned]
            group_numbers = numbers[offset:offset + planned]
            try:
                repo = _repository(project, group_numbers, group, cache_dir=cache_dir, slim=pr_slim_mode())
            except Exception as exc:
                if len(group) > 5 and _smaller_detail_batch(exc):
                    size = 10 if len(group) > 10 else 5
                    continue
                for row in group:
                    row['_detail_error'] = exc
                offset += len(group)
                if not _smaller_detail_batch(exc):
                    # Permission, throttle and unclassified failures do not start
                    # more requests for the remaining members of this batch.
                    for row in rows[offset:]:
                        row['_detail_error'] = exc
                    break
                continue
            verified = []
            for row, number in zip(group, group_numbers):
                try:
                    pr = _pull_request(row, repo, f'p{number}' if len(group) > 1 else 'pullRequest')
                except ValueError as exc:
                    row['_detail_error'] = exc
                    continue
                verified.append(number)
                row['_batch_numbers'] = verified
                if isinstance(pr, dict) and type(pr.get('number')) is int and pr['number'] == number:
                    row['_detail'] = (repo, pr)
                else:
                    row['_detail_fallback'] = True
            offset += len(group)
    finally:
        rows[0]['_traffic'] = {k: v - before[k] for k, v in stats(local=True).items()}
        rows[0]['_detail_elapsed_s'] = time.perf_counter() - started


def _live_prescreen_row(row, repo, pr):
    """Use only complete, current first-screen evidence; never overwrite inventory."""
    try:
        if (row.get('kind') != 'pr' or row.get('raw_location') or row.get('rights_location')
                or public_project(repo) != row['project'] or not repo.get('id')
                or type(pr.get('number')) is not int or row['native_key'] != f"pull/{pr['number']}"
                or not pr.get('id') or pr.get('merged') is not True or pr.get('state') != 'MERGED'
                or not pr.get('mergedAt') or not isinstance(pr.get('body'), str)
                or not all(isinstance(pr.get(k), str) and SHA.fullmatch(pr[k])
                           for k in ('baseRefOid', 'headRefOid'))
                or type(pr.get('changedFiles')) is not int or pr['changedFiles'] < 0
                or type(pr['commits']['totalCount']) is not int or pr['commits']['totalCount'] != 1):
            return None
        expected = json.loads(row.get('boundary_note') or '{}').get('repository_id')
        if expected is not None and expected != repo['id']:
            return None
        counts = dict(source='graphql', commits=1, changed_files=pr['changedFiles'],
                      body_bytes=len(pr['body'].encode('utf-8')))
        for key in ('comments', 'reviews', 'reviewThreads', 'closingIssuesReferences'):
            page = pr[key]
            if (type(page['totalCount']) is not int or page['totalCount'] != 0
                    or page['nodes'] != [] or page['pageInfo']['hasNextPage'] is not False):
                return None
            counts[key] = 0
    except (ValueError, TypeError, KeyError, AttributeError):
        return None
    return dict(row, boundary_note=json.dumps(dict(base_sha=pr['baseRefOid'], head_sha=pr['headRefOid'],
                                                 pull_counts=counts)))


def detail_rejection(row, repo, pr):
    """Reuse existing final decisions only with verified, complete live evidence."""
    from .pr_checks import _is_housekeeping_file
    try:
        if (row.get('kind') != 'pr' or row.get('raw_location') or row.get('rights_location')
                or public_project(repo) != row['project'] or not repo.get('id')
                or type(pr.get('number')) is not int or row['native_key'] != f"pull/{pr['number']}"
                or not pr.get('id') or pr.get('merged') is not True or pr.get('state') != 'MERGED'
                or not pr.get('mergedAt')):
            return None
        expected = json.loads(row.get('boundary_note') or '{}').get('repository_id')
        if expected is not None and expected != repo['id']:
            return None
        if normalize(row)['project'] != row['project']:
            return None
        registered = row.get('_registry_github_repo_id')
        if registered is not None and registered != repo['id']:
            return None
        if detail := _over_limit(pr):
            return dict(reject=True, stage='details_metadata', reason_code='over_limit',
                        reason='over_limit: ' + detail)
        commits, page = pr.get('commits') or {}, pr.get('files') or {}
        commit_nodes, nodes = commits.get('nodes'), page.get('nodes')
        if (type(commits.get('totalCount')) is not int or commits['totalCount'] != 1
                or not isinstance(commit_nodes, list) or len(commit_nodes) != 1
                or (commits.get('pageInfo') or {}).get('hasNextPage') is not False
                or not all(isinstance(pr.get(key), str) and SHA.fullmatch(pr[key])
                           for key in ('baseRefOid', 'headRefOid'))
                or (commit_nodes[0].get('commit') or {}).get('oid') != pr['headRefOid']
                or type(pr.get('changedFiles')) is not int or pr['changedFiles'] <= 0
                or type(page.get('totalCount')) is not int or page['totalCount'] != pr['changedFiles']
                or not isinstance(nodes, list) or len(nodes) != pr['changedFiles']
                or (page.get('pageInfo') or {}).get('hasNextPage') is not False
                or any(not isinstance(f, dict) or not isinstance(f.get('path'), str)
                       or not f['path'] or '\\' in f['path']
                       or any(ord(c) < 32 or ord(c) == 127 for c in f['path'])
                       or any(part in ('', '.', '..') for part in f['path'].split('/'))
                       # GitHub omits the previous path on renamed/copied entries.
                       # Git must inspect both sides before classifying those.
                       or f.get('changeType') not in ('ADDED', 'CHANGED', 'DELETED', 'MODIFIED')
                       for f in nodes)):
            return None
        verified, _ = changed_paths(nodes, pr['changedFiles'])
        paths = [f['path'] for f in verified]
        from .pr_checks import documentation_path
        from .repo_policy import grouped
        relevant = [p for p in paths if not pr_checks.path_reason(p)]
        if grouped() and relevant and all(documentation_path(p) for p in relevant):
            return dict(reject=True, stage='details_metadata', reason_code='documentation_only_pr',
                        reason='Documentation-only PR', evidence='complete_single_commit_paths')
        if not relevant:
            return dict(reject=True, stage='details_metadata', reason_code='no_eligible_pr_file_diffs',
                        reason='No eligible PR file diffs', evidence='complete_single_commit_paths')
        reason = 'ci_or_housekeeping_only' if paths and all(_is_housekeeping_file(p) for p in paths) else None
        if reason:
            return dict(reject=True, stage='details_metadata', reason_code='trivial_pr_change',
                        reason=f'Trivial PR change ({reason})',
                        evidence='complete_single_commit_paths')
    except (ValueError, TypeError, KeyError, AttributeError):
        return None


def prescreen_metadata(store, rows):
    """Run metadata-only decisions before any peer Git warmup."""
    for row in rows:
        detail = row.get('_detail')
        if (row.get('_detail_error') or '_detail_prescreen' in row
                or not isinstance(detail, tuple) or len(detail) != 2):
            continue
        if verdict := detail_rejection(row, *detail):
            store.check_fetch_owner(row)
            row['_detail_prescreen'] = verdict
    rejected = {int(row['native_key'][5:]) for row in rows
                if row.get('_detail_prescreen', {}).get('reject') is True
                and re.fullmatch(r'pull/[1-9][0-9]*', str(row.get('native_key') or ''))}
    if rejected:
        for row in rows:
            if '_batch_numbers' in row:
                row['_batch_numbers'] = [n for n in row['_batch_numbers'] if n not in rejected]


def prescreen_details(store, rows, *, git=None):
    """Check fresh leased details in memory, sharing the existing Git cache."""
    from .git_material import GitObjects
    from .store import TaskOwnershipError
    started = time.perf_counter()
    prescreen_metadata(store, rows)
    if os.getenv('DATACOLLECT_LOCAL_GIT_PRESCREEN', '0') != '1':
        return
    originals, inputs, examined = [], [], []
    for row in rows:
        if '_detail_prescreen' in row or row.get('_detail_error'):
            continue
        detail = row.get('_detail')
        if not isinstance(detail, tuple) or len(detail) != 2:
            continue
        row['_detail_prescreen'] = dict(stage='after_details', applicable=False)
        examined.append(row)
        fresh = _live_prescreen_row(row, *detail)
        if fresh and (not inputs or fresh['project'] == inputs[0]['project']):
            try:
                store.check_fetch_owner(row)
            except TaskOwnershipError:
                continue
            row['_detail_prescreen'] = dict(stage='after_details', applicable=True, reject=False, incomplete=True)
            originals.append(row)
            inputs.append(fresh)
    if not inputs:
        if examined:
            store.record_traffic(examined[0], 0, 0, usage=dict(
                graphql_cost=0, graphql_requests=0, graphql_unknown=0,
                local_git_after_candidates=len(examined), local_git_after_eligible=0,
                local_git_after_checked=0, local_git_after_rejected=0, bytes_complete=True,
                elapsed_s=time.perf_counter() - started if git is None else 0))
        return
    owned_reader = git is None
    git = git or GitObjects(store.work, inputs[0]['project'])
    verdicts = {}
    try:
        # Single-commit reconstruction already uses depth five. Avoid a shallow
        # first fetch followed immediately by a second fetch to deepen it.
        verdicts = git.prescreen_pr_batch(inputs, fetch_depth=5, housekeeping_only=True)
        for row in originals:
            number = int(row['native_key'][5:])
            row['_detail_prescreen'] = dict(stage='after_details', applicable=True,
                                           **verdicts.get(number, dict(reject=False, incomplete=True)))
    except (ConnectionError, TimeoutError, ValueError, OSError):
        pass
    finally:
        store.record_traffic(
            originals[0], git.fetches if owned_reader else 0, 0,
            usage=dict(graphql_cost=0, graphql_requests=0, graphql_unknown=0,
                       local_git_after_candidates=len(examined), local_git_after_eligible=len(inputs),
                       local_git_after_checked=len(verdicts),
                       local_git_after_rejected=sum(v.get('reject') is True for v in verdicts.values()),
                       git_fetches=git.fetches if owned_reader else 0,
                       bytes_complete=not owned_reader or git.fetches == 0,
                       elapsed_s=time.perf_counter() - started if owned_reader else 0),
        )


def _page_walk(node, field, counts):
    current = node.get(field)
    cursor, total, result, seen, cursors = None, None, [], set(), set()
    while True:
        if current is None:
            # Request only the remaining parent/comment connections. Counts
            # and cursors still come exclusively from the live responses.
            first = 100
            if total is not None and field in ('commits', 'reviewThreads'):
                first = min(first, total - len(result))
            current = yield cursor, first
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


def pages(node, typename, field, body, counts):
    walk = _page_walk(node, field, counts)
    try:
        request = next(walk)
        while True:
            cursor, first = request
            query = ('query($id:ID!, $after:String){node(id:$id){id ... on ' + typename + '{'
                     + connection(field, body, True, first=first) + '}}}')
            following = graphql(query, id=node['id'], after=cursor)['node']
            if not following or following.get('id') != node['id']:
                raise ValueError(f'Mismatched GitHub {field} page identity')
            request = walk.send(following[field])
    except StopIteration as done:
        return done.value


def _fallback_flat_pages(pr, counts):
    """Reuse checked first pages; combine only currently missing flat pages."""
    walks, pending, results = {}, {}, {}
    for field in ('commits', 'files'):
        # Older slim responses carried only a commit count. A count is not
        # a page, so obtain that connection's first page in the fallback.
        initial = pr.get(field)
        node = {field: initial} if isinstance(initial, dict) and 'nodes' in initial else {}
        walks[field] = _page_walk(node, field, counts)
        try:
            pending[field] = next(walks[field])
        except StopIteration as done:
            results[field] = done.value
    verify = True
    while pending:
        variables, declarations, fields = {'id': pr['id']}, ['$id:ID!'], []
        for field, (cursor, first) in pending.items():
            variable = field + 'After'
            declarations.append('$' + variable + ':String')
            variables[variable] = cursor
            fields.append(connection(field, CONNECTIONS[field], True, first=first).replace(
                'after:$after', 'after:$' + variable))
        if verify:
            fields.insert(0, 'headRefOid changedFiles')
            fields.extend(field + '{totalCount}' for field in ('commits', 'files') if field not in pending)
        query = ('query(' + ','.join(declarations) + '){node(id:$id){id ... on PullRequest{'
                 + ' '.join(fields) + '}}}')
        node = graphql(query, **variables)['node']
        if not node or node.get('id') != pr['id']:
            raise ValueError('Mismatched GitHub PR fallback identity')
        if verify:
            if (node.get('headRefOid') != pr['headRefOid'] or node.get('changedFiles') != pr['changedFiles']
                    or (node.get('commits') or {}).get('totalCount') != (pr.get('commits') or {}).get('totalCount')):
                raise ValueError('GitHub PR changed during fallback collection')
            previous_files = pr.get('files') or {}
            if ('nodes' in previous_files
                    and (node.get('files') or {}).get('totalCount') != previous_files.get('totalCount')):
                raise ValueError('GitHub files changed during fallback collection')
            verify = False
        for field in list(pending):
            try:
                pending[field] = walks[field].send(node[field])
            except StopIteration as done:
                results[field] = done.value
                del pending[field]
    return [item['commit'] for item in results['commits']], results['files']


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
    flat_complete = all(
        'nodes' in (pr.get(key) or {})
        and (pr[key].get('pageInfo') or {}).get('hasNextPage') is False
        for key in ('commits', 'files'))
    if slim and not flat_complete:
        from .git_material import ReconstructionMismatch
        parts = {k: pages(pr, 'PullRequest', k, v, counts)
                 for k, v in SLIM_CONNECTIONS.items()}
        expected_commits = (pr.get('commits') or {}).get('totalCount')
        try:
            if git is None:
                raise ReconstructionMismatch('No Git reader provided for slim PR reconstruction')
            commits, files_raw = git.reconstruct_pr(
                pr.get('baseRefOid'), pr['headRefOid'], merge, expected_commits, pr['changedFiles'],
                first_commit=next((node.get('commit', {}).get('oid')
                                   for node in pr.get('commits', {}).get('nodes', [])), None))
            counts['_git_reconstruct'] = 'used'
        except ReconstructionMismatch as exc:
            counts['_git_reconstruct'] = 'fallback'
            counts['_git_reconstruct_reason'] = str(exc)[:200]
            commits, files_raw = _fallback_flat_pages(pr, counts)
    else:
        bodies = SLIM_CONNECTIONS if slim else CONNECTIONS
        parts = {k: pages(pr, 'PullRequest', k, v, counts) for k, v in bodies.items()}
        commits = [item['commit'] for item in pages(
            pr, 'PullRequest', 'commits', CONNECTIONS['commits'], counts)] if slim else [
                item['commit'] for item in parts['commits']]
        files_raw = pages(pr, 'PullRequest', 'files', CONNECTIONS['files'], counts) if slim else parts['files']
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
    git.select_pr_cache()
    if (git.root / 'HEAD').exists() and b' commit ' in git.git(
            'cat-file', '--batch-check', data=(head + '\n').encode()):
        return
    numbers = [number] + [n for n in row.get('_batch_numbers', ()) if n != number]
    nearby = store.prefetch_prs(row, row['_prefetch_ids'], limit=100 - len(numbers))
    numbers.extend(int(r['native_key'][5:]) for r in nearby if re.fullmatch(r'pull/[1-9]\d*', r['native_key']))
    if len(numbers) > 1:
        try:
            store.check_fetch_owner(row)
            git.prefetch(numbers, head=head)
        except (ConnectionError, TimeoutError):
            # A missing remote ref must not disqualify other PRs. Read exact SHAs below.
            row['_prefetch_failed'] = True


def _repo_source(row):
    """Use only a fresh original-site inventory bound to this exact pinned repository."""
    saved = json.loads(row.get('boundary_note') or '{}').get('inventory')
    expected = row.get('_registry_github_repo_id')

    def checked(repo):
        if expected and repo.get('id') and repo['id'] != expected:
            raise ValueError('Repository inventory differs from the registered source identity')
        return repo

    if saved and saved.get('repository'):
        checked(saved['repository'])
    if saved and saved.get('mode') == 'ls-remote':
        if saved.get('project') != row['project'] or saved.get('sha') != row['url'].rsplit('/', 1)[-1]:
            raise ValueError('Repository ls-remote inventory differs from the registered identity or commit')
        from .repo_policy import grouped
        if grouped():
            # ls-remote cannot establish fork/mirror/public provenance. Retain
            # the pinned commit but obtain current original-site metadata.
            return checked(_repository(row['project'], [])), None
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
    repo = checked(_repository(row['project'], []))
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
    from .git_material import GitObjects, fetch_codeload_repo, prescreen_repo_cost
    store.check_fetch_owner(row)
    prescreen_repo_cost(row)
    project, kind = row['project'], row['kind']
    if kind == 'pr':
        number = int(row['native_key'].split('/')[1])
    started = time.perf_counter()
    shared_elapsed = row.pop('_detail_elapsed_s', 0)
    before = stats(local=True)
    for field, amount in row.pop('_traffic', {}).items():
        before[field] -= amount
    counts = {}
    git = GitObjects(store.work, project)
    repo = None
    staged_raw = None
    staging_owners = []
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
        expected = row.get('_registry_github_repo_id')
        if expected and repo.get('id') != expected and repo.get('_inventory_mode') != 'ls-remote':
            raise ValueError('Repository response differs from the registered source identity')
        from .repo_policy import grouped
        if grouped():
            public_project(repo)
        source = dict(kind=kind, project=project, description=repo['description'],
                      topics=[n['topic']['name'] for n in repo['repositoryTopics']['nodes']])
        owner_type = (repo.get('owner') or {}).get('__typename')
        if owner_type in ('Organization', 'User'):
            source['owner_type'] = owner_type
        if repo.get('_inventory_mode') == 'ls-remote':
            source['github_api_metadata'] = False
        if 'licenseInfo' in repo:
            source['repository_spdx'] = (repo['licenseInfo'] or {}).get('spdxId')
            if grouped():
                from .repository_licenses import license_hint
                if license_hint(source['repository_spdx']) == 'block':
                    from .errors import SourceRejected
                    raise SourceRejected('repository_license_review', 'Repository license hint is blocked; fixed root license remains required')
        if kind == 'pr':
            if not pr or type(pr.get('number')) is not int or pr['number'] != number:
                raise ValueError('Unexpected pull request identity')
            if '_detail_prescreen' not in row:
                current = dict(row, _detail=(repo, pr))
                prescreen_metadata(store, [current])
                prescreen_details(store, [current], git=git)
                if '_detail_prescreen' in current:
                    row['_detail_prescreen'] = current['_detail_prescreen']
            if row.get('_detail_prescreen', {}).get('reject') is True:
                raise LocalGitRejected(row['_detail_prescreen'])
            store.check_fetch_owner(row)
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
        archive_fallback = None
        root_commit = None
        identity = None
        store.check_fetch_owner(row)
        if kind == 'repo' and os.getenv('DATACOLLECT_REPO_TRANSPORT',
                                      'codeload' if grouped() else
                                      'selective' if os.getenv('DATACOLLECT_MODE') == 'prod' else 'git') == 'codeload':
            from .repo_stream import ArchiveTreeMismatch
            try:
                loaded = fetch_codeload_repo(store.work, project, source['sha'], git=git, staged=True)
            except ArchiveTreeMismatch as exc:
                # export-ignore/export-subst and incomplete archives cannot
                # replace immutable Git content. Retry the complete same tree.
                archive_fallback = str(exc)
                from .repo_stream import read_git_repo
                staging_owners.append(read_git_repo(git, source))
            else:
                if loaded.get('_staging') is not None:
                    staging_owners.append(loaded['_staging'])
                codeload_bytes = loaded['compressed_bytes']
                source.update(files=loaded['files'], licenses=loaded['licenses'],
                              first_date_basis=loaded['first_date_basis'])
            if grouped():
                git.select_repo_cache()
                git.ensure([source['sha']])
                identity = git.source_identity(source['sha'])
                source['source_identity'] = identity
                root_commit = identity.get('root_commit_sha')
                if root_commit:
                    source['root_commit_sha'] = root_commit
        else:
            if kind == 'repo':
                from .repo_stream import read_git_repo
                staging_owners.append(read_git_repo(git, source))
                if grouped():
                    identity = git.source_identity(source['sha'])
                    source['source_identity'] = identity
                candidate_root = identity.get('root_commit_sha') if identity else git.root_commit(source['sha'])
                if (isinstance(candidate_root, str) and len(candidate_root) == 40
                        and all(c in '0123456789abcdef' for c in candidate_root.lower())):
                    root_commit = candidate_root.lower()
                    source['root_commit_sha'] = root_commit
            else:
                git.read(source, commits, files)
        if grouped() and kind == 'repo':
            from .repo_checks import repository_evidence
            source['engineering_evidence'] = repository_evidence(source['files'])
            if not source['engineering_evidence']['passed']:
                from .errors import SourceRejected
                raise SourceRejected(source['engineering_evidence']['reason'], 'Repository engineering boundary: ' + source['engineering_evidence']['reason'])
        if row.get('source_id') and (identity or root_commit or (repo.get('id') and not expected)):
            store.set_source_identity(row['source_id'], github_repo_id=repo.get('id'),
                                      root_commit_sha=root_commit, **({'source_identity': identity} if identity else {}))
        witness = source['licenses'][0]
        rights = witness['text'].encode()
        retrieval = ('git ls-remote and fixed Git objects' if repo.get('_inventory_mode') == 'ls-remote'
                     else 'GitHub GraphQL and fixed Git objects')
        if codeload_bytes is not None:
            retrieval = ('git ls-remote and codeload archive' if repo.get('_inventory_mode') == 'ls-remote'
                         else 'GitHub GraphQL and codeload archive')
        proof = dict(sha=source['sha'], license_path=witness['path'], license_paths=[l['path'] for l in source['licenses']],
                     pages=counts, file_count=len(source['files']), commit_count=len(commits), git_fetches=git.fetches,
                     **_usage(before, stats(local=True)), retrieval=retrieval)
        if '_detail_prescreen' in row:
            proof['local_git_prescreen'] = row['_detail_prescreen']
        if source.get('license_manifests'):
            proof['license_manifest_blobs'] = {m['path']: m['blob'] for m in source['license_manifests']}
        if codeload_bytes is not None:
            proof['codeload_compressed_bytes'] = codeload_bytes
        if archive_fallback:
            proof['codeload_git_fallback'] = archive_fallback
        if reconstruct_state == 'used':
            proof['git_reconstruct'] = True
        elif reconstruct_state == 'fallback':
            proof['git_reconstruct_fallback'] = True
            proof['git_reconstruct_reason'] = reconstruct_reason
        if identity:
            proof['source_identity'] = identity
        if source.get('engineering_evidence'):
            proof['engineering_evidence'] = source['engineering_evidence']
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
        if kind == 'repo':
            from .repo_stream import stage_source
            staged_raw = stage_source(source, store.work, owners=staging_owners)
            if row.get('_stream_repo_raw'):
                raw = staged_raw
            else:
                raw = staged_raw.path.read_bytes()
                staged_raw.close()
                staged_raw = None
        else:
            raw = json.dumps(source, ensure_ascii=False, separators=(',', ':')).encode()
        return raw, rights, proof
    except BaseException:
        if staged_raw is not None:
            staged_raw.close()
        for owner in staging_owners:
            owner.cleanup()
        raise
    finally:
        after = stats(local=True)
        try:
            store.record_traffic(row, after['requests'] - before['requests'] + git.fetches,
                                 after['bytes_in'] - before['bytes_in'], usage=dict(
                                     _usage(before, after), elapsed_s=time.perf_counter() - started + shared_elapsed,
                                     git_fetches=git.fetches, bytes_complete=git.fetches == 0
                                     and (repo or {}).get('_inventory_mode') != 'ls-remote'))
        except BaseException:
            if staged_raw is not None:
                staged_raw.close()
            for owner in staging_owners:
                owner.cleanup()
            raise
