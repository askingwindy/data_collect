"""GitHub repository and merged pull request inventory and source collection."""
from hashlib import sha256
import json
import os
import re
from http.client import IncompleteRead
from urllib.error import HTTPError, URLError
from urllib.parse import quote
from urllib.request import Request

import urllib3

from .http_client import Opener, graphql_throttled, record_graphql, server_delay, stats
from .search_plan import NON_ENGINEERING, PROHIBITED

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


def graphql(query, *, partial_aliases=(), **variables):
    if not os.getenv('DATACOLLECT_GITHUB_TOKEN'):
        raise ValueError('GitHub GraphQL requires DATACOLLECT_GITHUB_TOKEN')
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
        if (headers.get('X-RateLimit-Remaining') == '0' or headers.get('Retry-After')
                or (limit or {}).get('remaining') == 0
                or any(e.get('type') == 'RATE_LIMITED' or
                       'rate limit' in str(e.get('message', '')).lower() for e in errors)):
            raise graphql_throttled(request.full_url, headers)
        # Trust siblings only if every error is scoped to a known PR. Discard
        # the entire affected alias, even when GitHub returned partial fields.
        for error in errors:
            path = error.get('path') or []
            if (len(path) < 2 or path[0] != 'repository' or path[1] not in partial_aliases
                    or not isinstance(result.get('repository'), dict)):
                raise ValueError('GitHub GraphQL partial response: ' + str(error.get('message'))[:300])
            result['repository'].pop(path[1], None)
    if not result:
        raise ValueError('GitHub GraphQL returned no data')
    return result


PAGE = 'totalCount pageInfo{hasNextPage endCursor}'
REPO = '''id nameWithOwner isPrivate isFork isMirror isArchived description
defaultBranchRef{target{oid}} repositoryTopics(first:100){nodes{topic{name}}}'''


def public_project(repo):
    if not repo or repo['isPrivate'] or repo['isFork'] or repo['isMirror'] or not repo['defaultBranchRef']:
        raise ValueError('Need original public GitHub repository with a default branch')
    name = project_name(repo['nameWithOwner'])
    if PROHIBITED.search(name):
        raise ValueError('Prohibited repository')
    return name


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


def _blob_sizes(project, expressions):
    owner, name = project.split('/')
    sizes = {}
    for offset in range(0, len(expressions), 100):
        group = expressions[offset:offset + 100]
        fields = ' '.join(f'f{i}:object(expression:{json.dumps(expr)}){{... on Blob{{byteSize}}}}'
                          for i, expr in enumerate(group))
        try:
            result = graphql('query($o:String!,$n:String!){repository(owner:$o,name:$n){' + fields + '}}',
                             o=owner, n=name)['repository']
        except HTTPError as error:
            if (error.code not in (408, 500, 502, 503, 504) or getattr(error, 'retry_after', None) is not None
                    or server_delay(error.headers) is not None):
                raise
            continue
        except (ValueError, ConnectionError, TimeoutError, IncompleteRead, URLError, urllib3.exceptions.HTTPError):
            # Missing optional sizes send only the affected PRs to full collection.
            continue
        for i, expr in enumerate(group):
            size = ((result or {}).get(f'f{i}') or {}).get('byteSize')
            if type(size) is int and size >= 0:
                sizes[expr] = size
    return sizes


def prefilter(project, pulls):
    """Return per-number dispositions. Keep a stable 1% of likely short PRs in the real queue."""
    decisions, candidates = {}, {}
    for pr in pulls:
        n = pr['number']
        if detail := _over_limit(pr):
            decisions[n] = dict(reason='over_limit', detail=detail)
        elif _small_change(pr):
            candidates[n] = [pr['headRefOid'] + ':' + f['path'] for f in pr['files']['nodes']
                             if f['changeType'] != 'DELETED']
    sizes = _blob_sizes(project, list(dict.fromkeys(expr for group in candidates.values() for expr in group)))
    for n, group in candidates.items():
        if group and all(expr in sizes for expr in group) and (total := sum(sizes[e] for e in group)) <= 56_000:
            sampled = int(sha256(f'{project}#{n}'.encode()).hexdigest(), 16) % 100 == 0
            decisions[n] = dict(reason='audit' if sampled else 'likely_short', post_bytes=total)
    return decisions


def inventory(project, cursor=None, line='both', *, errors=None, page_info=None, newest_first=False):
    """Enumerate one merged-PR page. The caller reconciles distinct numbers across pages."""
    owner, name = project_name(project).split('/')
    query = '''query($o:String!, $n:String!, $after:String) {
      repository(owner:$o,name:$n){''' + REPO + '''
        pullRequests(states:[MERGED],first:100,after:$after,orderBy:{field:CREATED_AT,direction:ASC}){
          ''' + PAGE + ''' nodes{number mergedAt headRefOid additions deletions changedFiles body
            comments{totalCount} reviews{totalCount} reviewThreads{totalCount} closingIssuesReferences{totalCount}
            commits{totalCount} files(first:4){totalCount nodes{path changeType}}}
        }
      }}'''
    if newest_first:
        query = query.replace('direction:ASC', 'direction:DESC')
    if line == 'repo':
        repo = graphql('query($o:String!, $n:String!){repository(owner:$o,name:$n){' + REPO + '}}',
                       o=owner, n=name)['repository']
    else:
        repo = graphql(query, o=owner, n=name, after=cursor)['repository']
    project = public_project(repo)
    if not isinstance(repo.get('id'), str) or not repo['id'].strip():
        raise ValueError('Missing GitHub repository identity')
    rows = []
    if line != 'pr' and not cursor:
        rows.append(candidate(project, repo['defaultBranchRef']['target']['oid']))
    if page_info is not None:
        page_info.update(project=project, repo_id=repo['id'], total=0)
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
    decisions = prefilter(project, (pr for pr in numbers.values() if pr is not None))
    if page_info is not None:
        page_info['decisions'] = {n: dict(info, head=numbers[n]['headRefOid']) for n, info in decisions.items()}
    for number in numbers:
        if decisions.get(number, {}).get('reason') in (None, 'audit'):
            rows.append(candidate(project, number=number))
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
    'commits': 'commit{oid message parents(first:1){nodes{oid}}}',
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


PR_BATCH = 5
# These connections contain child connections per commit, thread and issue.
# Keep the common case in one query. Continuations below still use pages of 100.
FIRST = {'commits': 12, 'reviewThreads': 8, 'closingIssuesReferences': 1}
ISSUE_DISCUSSION = ' ' + connection('timelineItems', CLOSE, first=4) + ' ' + connection('comments', COMMENT, first=32)
PULL_FIELDS = '''{ id number title body author{login} createdAt closedAt
    state merged mergedAt mergeCommit{oid} headRefOid changedFiles ''' + ' '.join(
        connection(k, v + (ISSUE_DISCUSSION if k == 'closingIssuesReferences' else ''), first=FIRST.get(k, 100))
        for k, v in CONNECTIONS.items()) + '}'


def _repository(project, numbers):
    owner, name = project.split('/')
    aliases = [f'p{n}' for n in numbers] if len(numbers) > 1 else []
    fields = [REPO]
    for i, number in enumerate(numbers):
        prefix = aliases[i] + ':' if aliases else ''
        fields.append(f'{prefix}pullRequest(number:{number})' + PULL_FIELDS)
    query = 'query($o:String!, $n:String!){repository(owner:$o,name:$n){' + ' '.join(fields) + '}}'
    repo = graphql(query, o=owner, n=name, partial_aliases=aliases)['repository']
    if public_project(repo) != project:
        raise ValueError('Repository changed canonical name')
    return repo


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
    if len(numbers) > PR_BATCH or len(set(numbers)) != len(numbers):
        return
    before = stats(local=True)
    try:
        repo = _repository(project, numbers)
    except Exception as exc:
        # A transport error, unscoped error or throttle must not fan out into N retries.
        for row in rows:
            row['_detail_error'] = exc
    else:
        for row, number in zip(rows, numbers):
            row['_batch_numbers'] = numbers
            pr = repo.get(f'p{number}')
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
            query = ('query($id:ID!, $after:String){node(id:$id){id ... on ' + typename + '{'
                     + connection(field, body, True) + '}}}')
            following = graphql(query, id=node['id'], after=cursor)['node']
            if not following or following.get('id') != node['id']:
                raise ValueError(f'Mismatched GitHub {field} page identity')
            current = following[field]
        counts[field] = counts.get(field, 0) + 1
        if total is None:
            total = current['totalCount']
        if type(current['totalCount']) is not int or total < 0 or current['totalCount'] != total:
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


def pull_material(pr, counts):
    if not pr['merged'] or not pr['mergedAt'] or pr['state'] != 'MERGED':
        raise ValueError('PR is not verified as merged')
    if detail := _over_limit(pr):
        raise PullLimit('over_limit', detail)
    parts = {k: pages(pr, 'PullRequest', k, v, counts) for k, v in CONNECTIONS.items()}
    commits = [item['commit'] for item in parts['commits']]
    if not commits or commits[-1]['oid'] != pr['headRefOid']:
        raise ValueError('Missing PR HEAD commit or changed file evidence')
    files, replacements = changed_paths(parts['files'], pr['changedFiles'])
    issues, inline = [], []
    merge = (pr.get('mergeCommit') or {}).get('oid')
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


def collect(store, row):
    from .assembly import DOMAINS
    from .git_material import GitObjects
    project, kind = row['project'], row['kind']
    if kind == 'pr':
        number = int(row['native_key'].split('/')[1])
    before = stats(local=True)
    for field, amount in row.pop('_traffic', {}).items():
        before[field] -= amount
    counts = {}
    git = GitObjects(store.work, project)
    try:
        if '_detail_error' in row:
            raise row.pop('_detail_error')
        if '_detail' in row:
            repo, pr = row.pop('_detail')
        else:
            repo = _repository(project, [number] if kind == 'pr' else [])
            pr = repo.get('pullRequest')
        source = dict(kind=kind, project=project, description=repo['description'],
                      topics=[n['topic']['name'] for n in repo['repositoryTopics']['nodes']])
        if kind == 'pr':
            if not pr or type(pr.get('number')) is not int or pr['number'] != number:
                raise ValueError('Unexpected pull request identity')
            detail, commits, files = pull_material(pr, counts)
            source.update(detail)
            _prefetch(store, row, git, number, detail['sha'])
        else:
            source['sha'] = row['url'].rsplit('/', 1)[-1]
            commits, files = [], None
        if row.get('domain') in DOMAINS:
            source['domain'] = row['domain']
        elif row.get('_repo_label'):
            source['domain'] = row['_repo_label']['domain']
        git.read(source, commits, files)
        witness = source['licenses'][0]
        rights = witness['text'].encode()
        raw = json.dumps(source, ensure_ascii=False, separators=(',', ':')).encode()
        proof = dict(sha=source['sha'], license_path=witness['path'], license_paths=[l['path'] for l in source['licenses']],
                     pages=counts, file_count=len(source['files']), commit_count=len(commits), git_fetches=git.fetches,
                     graphql_cost=stats(local=True)['graphql_cost'] - before['graphql_cost'],
                     retrieval='GitHub GraphQL and fixed Git objects')
        if row.get('_prefetch_failed'):
            proof['prefetch_failed'] = True
        if row.get('_detail_fallback'):
            proof['graphql_fallback'] = True
        if kind == 'pr':
            proof.update({key: source[key] for key in ('merged_at', 'created_at', 'closed_at', 'merge_sha')})
        else:
            proof['first_date_basis'] = source['first_date_basis']
        return raw, rights, proof
    finally:
        after = stats(local=True)
        store.record_traffic(row, after['requests'] - before['requests'] + git.fetches,
                             after['bytes_in'] - before['bytes_in'])
