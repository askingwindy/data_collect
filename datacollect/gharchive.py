"""Extract identifiers from a single GH Archive hour. Never use archive text as source material."""
from collections import Counter, defaultdict
import gzip
import json

from .github_native import candidate, project_name
from .http_client import get_stream
from .search_plan import NON_ENGINEERING, PROHIBITED


def _object(value):
    if isinstance(value, dict):
        return value
    raise ValueError('Expected an event object')


def _lead(event, counts):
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
    if (PROHIBITED.search(project) or NON_ENGINEERING.search(project)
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
    number = payload.get('number') if payload.get('number') is not None else pr.get('number')
    if (type(number) is not int or number <= 0 or
            (pr.get('number') is not None and pr['number'] != number)):
        raise ValueError('Missing or conflicting pull request number')
    # Even a one-line edit can include a long post-file. Size, bot status and
    # issue evidence are incomplete here, so leave eligibility to native collection.
    return project, number


def scan_hour(stream, on_error):
    """Finish gzip/CRC validation before publishing any candidates for this hour."""
    projects, pulls, counts = set(), defaultdict(set), Counter()
    with gzip.GzipFile(fileobj=stream, mode='rb') as source:
        for line, raw in enumerate(source, 1):
            counts['events'] += 1
            try:
                lead = _lead(_object(json.loads(raw)), counts)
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


def read_hour(hour, path, on_error):
    if path is None:
        return get_stream(f'https://data.gharchive.org/{hour}.json.gz',
                          lambda response: scan_hour(response, on_error))
    with path.open('rb') as stream:
        return scan_hour(stream, on_error)


def pr_rows(pulls):
    """Keep adjacent same-repository IDs together for batched collection."""
    for project in sorted(pulls):
        for number in sorted(pulls[project]):
            yield candidate(project, number=number)
