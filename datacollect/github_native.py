"""GitHub repository and merged pull request inventory and source collection."""
import json
import os
import re
from http.client import IncompleteRead
from urllib.parse import quote
from urllib.request import Request

from .http_client import Opener, graphql_throttled, stats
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


def graphql(query, **variables):
    if not os.getenv('DATACOLLECT_GITHUB_TOKEN'):
        raise ValueError('GitHub GraphQL requires DATACOLLECT_GITHUB_TOKEN')
    request = Request('https://api.github.com/graphql', json.dumps(
        dict(query=query, variables=variables)).encode())
    with Opener(None).open(request, timeout=60) as response:
        data = response.read()
        headers = response.headers
        if headers.get('Content-Range') or int(headers.get('Content-Length', len(data))) != len(data):
            raise IncompleteRead(b'')
    reply = json.loads(data)
    if reply.get('errors'):
        errors = reply['errors']
        if (headers.get('X-RateLimit-Remaining') == '0' or headers.get('Retry-After')
                or any(e.get('type') == 'RATE_LIMITED' or
                       'secondary rate limit' in str(e.get('message', '')).lower() for e in errors)):
            raise graphql_throttled(request.full_url, headers)
        raise ValueError('GitHub GraphQL partial response: ' + str(errors[0].get('message'))[:300])
    if not reply.get('data'):
        raise ValueError('GitHub GraphQL returned no data')
    return reply['data']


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


def inventory(project, cursor=None, line='both', *, errors=None, page_info=None, newest_first=False):
    """Enumerate one merged-PR page. The caller reconciles distinct numbers across pages."""
    owner, name = project_name(project).split('/')
    query = '''query($o:String!, $n:String!, $after:String) {
      repository(owner:$o,name:$n){''' + REPO + '''
        pullRequests(states:[MERGED],first:100,after:$after,orderBy:{field:CREATED_AT,direction:ASC}){
          ''' + PAGE + ''' nodes{number mergedAt headRefOid}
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
    numbers = set()
    for pr in page['nodes']:
        if (not isinstance(pr, dict) or not pr.get('mergedAt') or not SHA.fullmatch(pr.get('headRefOid') or '')
                or type(pr.get('number')) is not int or pr['number'] < 1):
            if errors is None:
                raise ValueError('Unverified merged PR in inventory')
            errors.append(dict(project=project, number=pr.get('number') if isinstance(pr, dict) else None,
                               cursor=cursor, error='Unverified merged PR in inventory'))
            continue
        if pr['number'] not in numbers:
            numbers.add(pr['number'])
            rows.append(candidate(project, number=pr['number']))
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


def connection(field, body, after=False):
    args = 'first:100' + (',after:$after' if after else '')
    if field == 'timelineItems':
        args += ',itemTypes:[CLOSED_EVENT]'
    return f'{field}({args}){{{PAGE} nodes{{{body}}}}}'


def pages(node, typename, field, body, counts):
    current = node.get(field)
    cursor, total, result, seen = None, None, [], set()
    while True:
        if current is None:
            query = ('query($id:ID!, $after:String){node(id:$id){... on ' + typename + '{'
                     + connection(field, body, True) + '}}}')
            current = graphql(query, id=node['id'], after=cursor)['node'][field]
        counts[field] = counts.get(field, 0) + 1
        if total is None:
            total = current['totalCount']
        if current['totalCount'] != total:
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
            if len(result) != total:
                raise ValueError(f'Incomplete {field}: {len(result)} of {total}')
            return result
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


def collect(store, row):
    from .assembly import DOMAINS
    from .git_material import GitObjects
    project, kind = row['project'], row['kind']
    owner, name = project.split('/')
    query = REPO
    if kind == 'pr':
        number = int(row['native_key'].split('/')[1])
        query += f' pullRequest(number:{number})' + '''{ id number title body author{login} createdAt closedAt
            state merged mergedAt mergeCommit{oid} headRefOid changedFiles ''' + ' '.join(
                connection(k, v) for k, v in CONNECTIONS.items()) + '}'
    before = stats(local=True)
    counts = {}
    git = GitObjects(store.work, project)
    try:
        repo = graphql('query($o:String!, $n:String!){repository(owner:$o,name:$n){' + query + '}}',
                       o=owner, n=name)['repository']
        if public_project(repo) != project:
            raise ValueError('Repository changed canonical name')
        source = dict(kind=kind, project=project, description=repo['description'],
                      topics=[n['topic']['name'] for n in repo['repositoryTopics']['nodes']])
        if kind == 'pr':
            detail, commits, files = pull_material(repo['pullRequest'], counts)
            if detail['number'] != number:
                raise ValueError('Unexpected pull request identity')
            source.update(detail)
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
                     retrieval='GitHub GraphQL and fixed Git objects')
        if kind == 'pr':
            proof.update({key: source[key] for key in ('merged_at', 'created_at', 'closed_at', 'merge_sha')})
        else:
            proof['first_date_basis'] = source['first_date_basis']
        return raw, rights, proof
    finally:
        after = stats(local=True)
        store.execute('UPDATE data_collection_attempt SET requests=%s, bytes_in=%s WHERE attempt_id=%s',
                      (after['requests'] - before['requests'] + git.fetches,
                       after['bytes_in'] - before['bytes_in'], row['attempt_id']))
