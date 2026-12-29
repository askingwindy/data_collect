"""Extract identifiers from a single GH Archive hour. Never use archive text as source material."""
from collections import Counter, defaultdict
import gzip
import json

from .assembly import _BOT_BUMP_TITLE, _is_bot_author
from .github_native import SHA, candidate, project_name
from .http_client import get_stream
from .search_plan import NON_ENGINEERING, PROHIBITED
from .source_filter import PR_COMMIT_LIMIT, PR_CHANGED_FILE_LIMIT

_DEP_CI_BOTS = frozenset({
    'dependabot[bot]', 'dependabot-preview[bot]', 'renovate[bot]', 'renovate-bot',
    'pre-commit-ci[bot]', 'snyk-bot', 'pyup-bot', 'greenkeeper[bot]',
})


def _object(value):
    if isinstance(value, dict):
        return value
    raise ValueError('Expected an event object')


def _pull_counts(pr, event):
    # Preserve each API's real count semantics; list lengths are not totals.
    counts = {key: pr[key] for key in ('commits', 'changed_files', 'changedFiles', 'comments',
                                      'review_comments', 'additions', 'deletions')
              if type(pr.get(key)) is int and pr[key] >= 0}
    if isinstance(pr.get('body'), str):
        try:
            counts['body_bytes'] = len(pr['body'].encode('utf-8'))
        except UnicodeEncodeError:
            pass  # Malformed text cannot prove a byte count, but the lead survives.
    for key in ('commits', 'files', 'comments', 'reviews', 'reviewThreads', 'closingIssuesReferences'):
        connection = pr.get(key)
        if (isinstance(connection, dict) and type(connection.get('totalCount')) is int
                and connection['totalCount'] >= 0):
            counts[key] = connection['totalCount']
    if counts:
        # Merge-time archive evidence is historical, even if the body/count is zero.
        counts['source'] = 'gharchive'
        if isinstance(event.get('created_at'), str):
            counts['observed_at'] = event['created_at']
        if isinstance(pr.get('updated_at'), str):
            counts['updated_at'] = pr['updated_at']
    return counts


def _lead(event, counts, whitelist=None, filter_invalid=False, pr_meta=None):
    kind = event.get('type')
    if kind not in ('PullRequestEvent', 'PushEvent', 'CreateEvent', 'ReleaseEvent'):
        return
    if event.get('public') is not True:
        counts['not_public'] += 1
        return
    repo = _object(event.get('repo'))
    if not isinstance(repo.get('name'), str):
        raise ValueError('Missing repository name')
    project = project_name(repo['name'])
    if whitelist is not None and project not in whitelist:
        counts['not_in_whitelist'] += 1
        return
    repo_name = project.split('/', 1)[-1]
    if (PROHIBITED.search(repo_name) or NON_ENGINEERING.search(repo_name)
            or repo.get('private') or repo.get('fork') or repo.get('mirror_url')):
        counts['excluded'] += 1
        return
    if kind != 'PullRequestEvent':
        return project, None

    payload = _object(event.get('payload'))
    action = payload.get('action')
    if action not in ('merged', 'closed'):
        return
    pr = _object(payload.get('pull_request') or {})
    # The activity API can emit an explicit merged action with a minimal payload.
    # A close alone is insufficient. Never interpret an absent field as a zero.
    if pr.get('merged') is False:
        counts['not_merged'] += 1
        return
    if action == 'closed' and pr.get('merged') is not True:
        counts['unverified_closed'] += 1
        return
    base_ref = _object(pr.get('base') or {})
    base = _object(base_ref.get('repo') or {})
    if base.get('private') or base.get('fork') or base.get('mirror_url'):
        counts['excluded'] += 1
        return
    if filter_invalid and any(k in pr for k in ('commits', 'changed_files', 'user', 'title')):
        # Only filter full historical payloads (2015-2025H1). Never reject slim
        # 2025H2-2026 payloads where pr only has base/head/id/number/url.
        if ((type(pr.get('commits')) is int and pr['commits'] > PR_COMMIT_LIMIT)
                or (type(pr.get('changed_files')) is int and pr['changed_files'] > PR_CHANGED_FILE_LIMIT)):
            counts['over_limit'] += 1
            return
        # Inspect pr.user.login only (NEVER event.actor, because merge-bots merge human PRs).
        user = pr.get('user')
        author_raw = user.get('login') if isinstance(user, dict) else None
        author_low = author_raw.strip().lower() if isinstance(author_raw, str) else ''
        title = pr.get('title') if isinstance(pr.get('title'), str) else ''
        if author_low and _is_bot_author(author_low) and (
                author_low in _DEP_CI_BOTS or bool(_BOT_BUMP_TITLE.match(title))):
            counts['bot_pr'] += 1
            return
    # NEVER filter on small additions + deletions alone: a 1-line edit to a
    # 150 KB file is still a valid >=32K token long-text PR.
    number = payload.get('number') if payload.get('number') is not None else pr.get('number')
    if (type(number) is not int or number <= 0 or
            (pr.get('number') is not None and pr['number'] != number)):
        raise ValueError('Missing or conflicting pull request number')
    if pr_meta is not None:
        base_sha = base_ref.get('sha')
        head_ref = pr.get('head')
        head_sha = head_ref.get('sha') if isinstance(head_ref, dict) else None
        info = {}
        # REST review_comments never substitutes for complete review/thread/issue counts.
        measures = _pull_counts(pr, event)
        if measures:
            info['pull_counts'] = measures
        if (isinstance(base_sha, str) and SHA.fullmatch(base_sha)
                and isinstance(head_sha, str) and SHA.fullmatch(head_sha)):
            info.update(base_sha=base_sha, head_sha=head_sha)
        if info:
            pr_meta[(project, number)] = info
    # Even a one-line edit can include a long post-file. Size, bot status and
    # issue evidence are incomplete here, so leave eligibility to native collection.
    return project, number


def scan_hour(stream, on_error, whitelist=None, filter_invalid=False, pr_meta=None):
    """Finish gzip/CRC validation before publishing any candidates for this hour."""
    projects, pulls, counts = set(), defaultdict(set), Counter()
    with gzip.GzipFile(fileobj=stream, mode='rb') as source:
        for line, raw in enumerate(source, 1):
            counts['events'] += 1
            try:
                lead = _lead(_object(json.loads(raw)), counts,
                             whitelist=whitelist, filter_invalid=filter_invalid, pr_meta=pr_meta)
            except (ValueError, RecursionError) as exc:
                counts['invalid'] += 1
                on_error(line, str(exc))
                continue
            if lead:
                project, number = lead
                projects.add(project)
                if number is not None:
                    if number in pulls[project]:
                        counts['duplicates'] += 1
                    pulls[project].add(number)
    if not counts['events']:
        raise ValueError('Empty GH Archive hour')
    counts['projects'] = len(projects)
    counts['pr'] = sum(map(len, pulls.values()))
    return projects, pulls, counts


def read_hour(hour, path, on_error, whitelist=None, filter_invalid=False, pr_meta=None):
    if path is None:
        return get_stream(
            f'https://data.gharchive.org/{hour}.json.gz',
            lambda response: scan_hour(response, on_error,
                                       whitelist=whitelist, filter_invalid=filter_invalid, pr_meta=pr_meta))
    with path.open('rb') as stream:
        return scan_hour(stream, on_error, whitelist=whitelist, filter_invalid=filter_invalid, pr_meta=pr_meta)


def pr_rows(pulls, meta=None):
    """Keep adjacent same-repository IDs together for batched collection."""
    for project in sorted(pulls):
        for number in sorted(pulls[project]):
            row = candidate(project, number=number)
            if meta is not None:
                info = meta.get((project, number))
                if info:
                    if info.get('pull_counts'):
                        row['_pull_counts'] = info['pull_counts']
                    if info.get('base_sha'):
                        row['_base_sha'] = info['base_sha']
                    if info.get('head_sha'):
                        row['_head_sha'] = info['head_sha']
            yield row
