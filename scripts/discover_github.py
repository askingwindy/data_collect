"""Inventory original GitHub repos and merged PRs. A page commits before its cursor advances."""
import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import csv
import json
import os
from contextlib import closing, nullcontext
from pathlib import Path
import sys
import threading
import time

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datacollect.assembly import DOMAINS
from datacollect.github_native import (FIELDS, REPO_BATCH, REPO_LIGHT, candidate, graphql, inventory,
                                        next_cursor, order_by_signals, project_name, public_project, repository_page, search)
from datacollect.http_client import MAX_WAIT, HostDeferred, github_wait, stats
from datacollect.pipeline import _manifest_rows, register_rows
from datacollect.search_plan import RANGES
from datacollect.store import Store
from scripts.catalog_projects import load_catalogs


def projects(path, labels):
    with path.open(encoding='utf-8-sig', newline='') as stream:
        column = None
        for row in csv.reader(stream):
            if not row or not row[0].strip():
                continue
            if row[0].strip() == 'project':
                column = row.index('domain') if 'domain' in row else None
                continue
            project = row[0].strip()
            if column is not None and column < len(row) and row[column].strip() in DOMAINS:
                labels.setdefault(project.lower(), row[column].strip())
            yield project


def save(path, state):
    if path:
        path.parent.mkdir(parents=True, exist_ok=True)
        temp = path.with_name(f'.{path.name}.{os.getpid()}')
        temp.write_text(json.dumps(state), encoding='utf-8')
        temp.replace(path)


def check_graphql():
    # Short pacing intervals are handled by the HTTP client. A long cooldown
    # applies to all remaining searches and projects, without advancing them.
    delay = github_wait('graphql')
    if delay > MAX_WAIT:
        raise HostDeferred('https://api.github.com/graphql', delay)


def trial_starts(projects, args, errors, stop):
    """Page through identities only. Never publish or checkpoint the skipped prefix."""
    active = {name: dict(visited=[], numbers=set()) for name in projects}
    direction = 'DESC' if args.newest_first else 'ASC'
    for _ in range(1, args.pr_trial_page):
        if not active or (stop is not None and stop.is_set()):
            break
        check_graphql()
        aliases = {f'r{i}': name for i, name in enumerate(active)}
        fields = []
        for alias, name in aliases.items():
            owner, repo = name.split('/')
            cursor = json.dumps(active[name].get('cursor'))
            fields.append(f'{alias}:repository(owner:"{owner}",name:"{repo}"){{{REPO_LIGHT} '
                          'defaultBranchRef{target{oid}} pullRequests(states:[MERGED],first:100,'
                          f'after:{cursor},orderBy:{{field:CREATED_AT,direction:{direction}}})'
                          '{pageInfo{hasNextPage endCursor} nodes{number}}}')
        response = graphql('query{' + ' '.join(fields) + '}', repo_aliases=aliases)
        for alias, name in aliases.items():
            try:
                repo = response.get(alias)
                project = public_project(repo)
                info = active[name]
                if (not repo.get('id') or info.get('repo_id', repo['id']) != repo['id']
                        or info.get('project', project) != project):
                    raise ValueError('Repository identity changed during trial')
                after = next_cursor(repo['pullRequests'], info.get('cursor'))
                if not after:
                    del active[name]
                    print(json.dumps(dict(project=project, trial=True, trial_page=args.pr_trial_page,
                                          page_unavailable=True, selected=0, complete=False)), flush=True)
                    continue
                if after in info['visited']:
                    raise ValueError('GitHub trial cursor cycle')
                for node in repo['pullRequests']['nodes']:
                    number = node['number']
                    if type(number) is not int or number < 1:
                        raise ValueError('Invalid PR number in trial prefix')
                    info['numbers'].add(number)
                info.update(project=project, repo_id=repo['id'], cursor=after)
                info['visited'].append(after)
            except (ValueError, KeyError, TypeError, AttributeError) as exc:
                active.pop(name, None)
                errors.append(dict(project=name, error=str(exc)[:500]))
    return active


def register_page(store, rows, errors):
    """Report only successfully acknowledged identities; failed peers stay eligible to retry."""
    if not rows or store is None:
        return rows
    # Include the observed facts in the same Repo registration transaction as
    # fixed-commit election. Manifest rows and PR-only pages keep their format.
    registrations = []
    for row in rows:
        if row.get('kind') == 'repo':
            repo = (row.get('_repo_inventory') or {}).get('repository') or {}
            observed = dict(stars=repo.get('stargazerCount'), disk_kb=repo.get('diskUsage'),
                            merged_prs=(repo.get('mergedInventory') or {}).get('totalCount'))
            row = dict(row, _mining_facts={key: value for key, value in observed.items()
                                           if type(value) is int and value >= 0})
        registrations.append(row)
    ids, failed = register_rows(store, registrations)
    if failed:
        for index, error in failed.items():
            row = rows[index]
            errors.append(dict(project=row['project'], native_key=row['native_key'], error=error))
        rows = [row for i, row in enumerate(rows) if i not in failed]
        ids = [item for i, item in enumerate(ids) if i not in failed]
        if not rows:
            return []
    if (not isinstance(ids, (tuple, list)) or len(ids) != len(rows)
            or any(type(item) is not int or item <= 0 for item in ids) or len(set(ids)) != len(rows)):
        errors.append(dict(project=rows[0]['project'], error='Incomplete or conflicting GitHub registration results'))
        return []
    return rows


def collected_paths(store, project, signals):
    """Bounded scheduling hints from actual selected text; no raw or text reads.

    Only measured large files on this page matter. The source/status/item index
    bounds history before JSON expansion; rejected or merely inventoried pages
    cannot occupy a path. Missing older evidence only loses a ranking hint.
    """
    paths = sorted({path for signal in signals.values()
                    for path, size in signal.get('path_bytes', {}).items()
                    if size >= 32_000})
    if store is None or not paths:
        return set()
    rows = store.query("""
        WITH target AS (
          SELECT source_id FROM data_source_registry WHERE channel=%s AND project=%s
        ), recent_ids AS (
          (SELECT item_id FROM data_candidate FORCE INDEX (source_queue)
           WHERE source_id=(SELECT source_id FROM target) AND status='selected'
           ORDER BY item_id DESC LIMIT 128)
          UNION ALL
          (SELECT item_id FROM data_candidate FORCE INDEX (source_queue)
           WHERE source_id=(SELECT source_id FROM target) AND status='pending_review'
           ORDER BY item_id DESC LIMIT 128)
          ORDER BY item_id DESC LIMIT 128
        )
        SELECT DISTINCT part.path FROM recent_ids
        JOIN data_candidate recent FORCE INDEX (PRIMARY) USING (item_id)
        JOIN JSON_TABLE(COALESCE(recent.processing_note,JSON_OBJECT()), '$.assembly.parts[*]'
          COLUMNS(role VARCHAR(32) PATH '$.role',path VARCHAR(2048) PATH '$.path')) part
        JOIN JSON_TABLE(%s, '$[*]' COLUMNS(path VARCHAR(2048) PATH '$')) hint
          ON BINARY part.path=BINARY hint.path
        WHERE recent.text_id IS NOT NULL
          AND ((recent.kind='pr' AND part.role='post-file')
               OR (recent.kind='repo' AND part.role='file'))
    """, ('GitHub', project_name(project), json.dumps(paths)))
    return {row['path'] for row in rows}


def prefer_uncollected(store, page, rows):
    if not (covered := collected_paths(store, page['project'], page.get('signals', {}))):
        return rows
    pulls = {int(row['native_key'][5:]): row for row in rows if row['kind'] == 'pr'}
    order = order_by_signals(pulls, page.get('priorities', {}), page.get('signals', {}),
                             covered_paths=covered)
    return [row for row in rows if row['kind'] != 'pr'] + [pulls[n] for n in order]


def append_manifest(path, rows, seen):
    if not path or not rows:
        return 0
    initial = len(seen)
    with path.open('a', newline='', encoding='utf-8') as stream:
        writer = csv.DictWriter(stream, FIELDS)
        if not stream.tell():
            writer.writeheader()
        for row in rows:
            key = row['project'], row['native_key']
            if key not in seen:
                writer.writerow({k: row[k] for k in FIELDS})
                seen.add(key)
        stream.flush()
        os.fsync(stream.fileno())
    return len(seen) - initial


def discover_repos_zero_api(pending, args, store, labels, state, seen, totals, errors, stop=None):
    """Zero-GraphQL repo discovery via git ls-remote --symref."""
    from datacollect.git_material import resolve_default_head
    progress, cursors = state['progress'], state['cursors']
    verified = {}
    if getattr(args, 'verify_original', False):
        for cursor in range(0, len(pending), REPO_BATCH):
            group = pending[cursor:cursor + REPO_BATCH]
            try:
                pages = repository_page(group)
            except Exception as exc:
                for name in group:
                    errors.append(dict(project=name, error=f'verify-original: {str(exc)[:500]}', cursor=None))
                continue
            for name in group:
                repo = pages.get(name)
                try:
                    public_project(repo)
                    verified[name] = repo
                except (TypeError, KeyError, ValueError) as exc:
                    errors.append(dict(project=name, error=f'verify-original: {str(exc)[:500]}', cursor=None))
    for index, name in enumerate(pending):
        if stop is not None and stop.is_set():
            return pending[index:]
        cursors[name] = ''
        if getattr(args, 'verify_original', False) and name not in verified:
            progress[name] = dict(project=name, repo_id=None, sha=None, mode='ls-remote', total=0, distinct=0,
                                  complete=False, fork_verified=False)
            save(args.state, state)
            continue
        try:
            info = resolve_default_head(name)
            checked_at = time.time()
            row = candidate(info['project'], sha=info['sha'])
            row['domain'] = labels.get(name)
            page = verified.get(name)
            row['_repo_inventory'] = dict(
                mode='ls-remote', project=info['project'], sha=info['sha'],
                default_branch=info['default_branch'], checked_at=checked_at,
            )
            if page:
                row['github_repo_id'] = page['id']
                row['_repo_inventory']['github_repo_id'] = page['id']
                row['_repo_inventory']['fork_verified'] = True
            else:
                row['_fork_unverified'] = True
                row['_repo_inventory']['fork_unverified'] = True
            saved = register_page(store, [row], errors)
            complete = bool(saved)
            totals['repo'] += len(saved)
            totals['registered'] += len(saved) if store else 0
            totals['manifest_new'] += append_manifest(args.manifest, [row], seen)
            totals['pages'] += 1
            progress[name] = dict(project=info['project'], repo_id=None, sha=info['sha'],
                                  mode='ls-remote', total=0, distinct=0, complete=complete)
            cursors[name] = None if complete else ''
            print(json.dumps(dict(project=name, page_rows=1, next_cursor=cursors[name], total=0,
                                  distinct=0, complete=complete, decisions={}, mode='ls-remote')), flush=True)
        except Exception as exc:
            errors.append(dict(project=name, error=str(exc)[:500], cursor=None))
        save(args.state, state)
    return []


def discover_repos(pending, args, store, labels, state, seen, totals, errors, deferred, stop=None):
    """One metadata request, registration transaction and checkpoint per repository page."""
    progress, cursors = state['progress'], state['cursors']
    for start in range(0, len(pending), REPO_BATCH):
        if stop is not None and stop.is_set():
            return pending[start:]
        group = pending[start:start + REPO_BATCH]
        try:
            check_graphql()
            checked_at = time.time()
            repos = repository_page(group)
        except HostDeferred as exc:
            deferred.update(retry_after=exc.retry_after)
            return pending[start:]
        except Exception as exc:
            # Keep the entire page pending without repeating the shared failure.
            for name in group:
                cursors[name] = ''
                errors.append(dict(project=name, error=str(exc)[:500], cursor=None))
            save(args.state, state)
            continue
        unique, verified = {}, {}
        for name in group:
            cursors[name] = ''
            try:
                page = {}
                rows, _ = inventory(name, line='repo', page_info=page, repositories=repos)
                prior = progress.get(name, {}).get('repo_id')
                if prior and prior != page['repo_id']:
                    raise ValueError(f"GitHub repository identity changed from {prior} to {page['repo_id']}")
                row, = rows
                row['domain'] = labels.get(name)
                row['github_repo_id'] = page['repo_id']
                row['_repo_inventory'] = dict(repository=page['repository'], checked_at=checked_at,
                                              github_repo_id=page['repo_id'])
                project = row['project']
                first = unique.setdefault(project, row)
                if (first['url'] != row['url'] or
                        first['_repo_inventory']['repository']['id'] != page['repo_id']):
                    raise ValueError('Conflicting canonical repository in inventory')
                verified[name] = dict(project=project, repo_id=page['repo_id'], total=0, distinct=0)
            except (ValueError, TypeError, AttributeError, KeyError) as exc:
                errors.append(dict(project=name, error=str(exc)[:500], cursor=None))
        rows = list(unique.values())
        saved = register_page(store, rows, errors)
        acknowledged = {r['project'] for r in saved}
        totals['repo'] += len(saved)
        totals['registered'] += len(saved) if store else 0
        totals['manifest_new'] += append_manifest(args.manifest, rows, seen)
        totals['pages'] += 1
        for name, evidence in verified.items():
            complete = evidence['project'] in acknowledged
            progress[name] = dict(evidence, complete=complete)
            cursors[name] = None if complete else ''
            print(json.dumps(dict(project=name, page_rows=1, next_cursor=cursors[name], total=0,
                                  distinct=0, complete=complete, decisions={})), flush=True)
        save(args.state, state)
    return []


from datacollect.repo_policy import grouped_command


@grouped_command
def main(argv=None, *, stop=None):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument('--project', action='append', default=[], help='owner/repo, repeatable')
    parser.add_argument('--projects-file', type=Path, action='append', default=[], help='One project per line or project-first CSV with optional domain')
    parser.add_argument('--catalog', type=Path, action='append', default=[], help='Local Homebrew or Debian index')
    parser.add_argument('--search', action='append', default=[], help='GitHub repository search terms')
    parser.add_argument('--search-ranges', action='store_true', help='Use built-in topic/language and size ranges')
    parser.add_argument('--search-pages', type=int, default=1, help='1 to 10 pages per query')
    parser.add_argument('--line', choices=['repo', 'pr', 'both'], default='both')
    parser.add_argument('--newest-first', action='store_true', help='Order merged PRs by creation time descending')
    parser.add_argument('--prioritize', action='store_true',
                        help='Within each PR page, register audit samples and likely long changes first')
    parser.add_argument('--fill-sizes', action='store_true',
                        help='Use remaining space in the final size query for PR ranking, requires --prioritize')
    parser.add_argument('--pages', type=int, help='Maximum PR pages per project per run')
    parser.add_argument('--pr-per-project', type=int, help='One-shot trial: select at most N prioritized PRs from one page per project (1..100); no cursor state')
    parser.add_argument('--pr-trial-page', type=int,
                        help='One-based merged PR page for a bounded --pr-per-project trial')
    parser.add_argument('--manifest', type=Path, help='Append discovery rows to this CSV')
    parser.add_argument('--register', action='store_true', help='Publish pages directly to the configured MySQL queue')
    parser.add_argument('--refresh', action='store_true', help='Restart inventory for previously completed repositories')
    parser.add_argument('--zero-api', action='store_true', help='Use git ls-remote --symref for --line repo (0 GraphQL cost)')
    parser.add_argument('--verify-original', action='store_true', help='With --zero-api, verify public original identity via batched repository_page (1 point per 20)')
    parser.add_argument('--workers', type=int, default=1, help='Concurrent repository inventory workers (default 1; shares DATACOLLECT_HTTP_PACE_DIR)')
    parser.add_argument('--shard-ids', default='', help='Comma-separated collection shard ids assigned to new sources (default 1)')
    parser.add_argument('--state', type=Path, help='Resume unfinished PR pages using this local cursor file')
    args = parser.parse_args(argv)
    from datacollect.repo_policy import grouped
    arguments = sys.argv[1:] if argv is None else argv
    if grouped() and not any(value == '--line' or value.startswith('--line=') for value in arguments):
        args.line = 'repo'
    if args.workers < 1:
        parser.error('--workers must be >= 1')
    if args.shard_ids:
        try:
            shard_values = [int(x) for x in args.shard_ids.split(',') if x.strip()]
        except ValueError:
            parser.error('--shard-ids must be comma-separated positive integers')
        if not shard_values or any(x < 1 or x > 65535 for x in shard_values):
            parser.error('--shard-ids must be comma-separated positive integers')
        os.environ['DATACOLLECT_SHARD_IDS'] = ','.join(str(x) for x in shard_values)
    if not (args.register or args.manifest):
        parser.error('Use --register or --manifest')
    if not 1 <= args.search_pages <= 10 or (args.pages is not None and args.pages <= 0):
        parser.error('Expected a positive page limit and 1..10 search pages')
    if args.pr_trial_page is not None and (args.pr_trial_page < 1 or args.pr_per_project is None):
        parser.error('--pr-trial-page must be positive and requires --pr-per-project')
    args.pr_trial_page = args.pr_trial_page or 1
    if args.pr_per_project is not None:
        if not 1 <= args.pr_per_project <= 100:
            parser.error('--pr-per-project must be between 1 and 100')
        if args.line != 'pr' or args.pages != 1 or not args.prioritize or args.state or args.refresh:
            parser.error('--pr-per-project requires --line pr --pages 1 --prioritize without --state or --refresh')
    if not (args.project or args.projects_file or args.catalog or args.search or args.search_ranges):
        parser.error('Specify a repository list, catalog or search')
    if args.state and args.state == args.manifest:
        parser.error('Use different paths for --state and --manifest')
    state = json.loads(args.state.read_text()) if args.state and args.state.exists() else {}
    scope = dict(line=args.line, manifest=str(args.manifest.resolve()) if args.manifest else None,
                 register=args.register, database=os.getenv('DATACOLLECT_DB_NAME') if args.register else None)
    if args.register:
        socket = os.getenv('DATACOLLECT_DB_SOCKET')
        scope['mode'] = os.getenv('DATACOLLECT_MODE', 'dev')
        scope['endpoint'] = (dict(socket=socket) if socket else
                             dict(host=os.getenv('DATACOLLECT_DB_HOST'),
                                  port=int(os.getenv('DATACOLLECT_DB_PORT', '3306'))))
    if args.newest_first:
        scope['newest_first'] = True
    if args.fill_sizes:
        if not args.prioritize:
            parser.error('--fill-sizes requires --prioritize')
        scope['fill_sizes'] = True
    if args.prioritize:
        if args.line == 'repo':
            parser.error('--prioritize needs PR inventory')
        scope['prioritize'] = True
    if args.zero_api:
        if args.line != 'repo' or args.search or args.search_ranges:
            parser.error('--zero-api requires --line repo without GitHub search')
        scope['zero_api'] = True
    if state.setdefault('scope', scope) != scope:
        parser.error('Discovery cursor belongs to another output scope')
    cursors = state.setdefault('cursors', {})
    progress = state.setdefault('progress', {})
    labels = {}
    names = list(args.project)
    errors = []
    for path in args.projects_file:
        try:
            names.extend(projects(path, labels))
        except (OSError, ValueError, csv.Error) as exc:
            errors.append(dict(path=str(path), error=str(exc)))
    catalog, issues = load_catalogs(args.catalog)
    errors.extend(issues)
    names.extend(r['project'] for r in catalog)
    if args.search_ranges:
        args.search.extend(q for q, _ in RANGES)
    deferred = {}
    for index, q in enumerate(args.search):
        if stop is not None and stop.is_set():
            break
        cursor = None
        try:
            for _ in range(args.search_pages):
                if stop is not None and stop.is_set():
                    break
                check_graphql()
                found, cursor, count = search(q, cursor)
                names.extend(found)
                print(json.dumps(dict(query=q, repository_count=count, page_projects=len(found),
                                      search_limit=1000)), flush=True)
                if cursor is None:
                    break
        except HostDeferred as exc:
            deferred.update(retry_after=exc.retry_after, pending_searches=len(args.search) - index)
            break
        except Exception as exc:
            errors.append(dict(query=q, error=str(exc)))
    unique = {}
    for name in names:
        try:
            unique[project_name(name)] = None
        except ValueError as exc:
            errors.append(dict(project=name, error=str(exc)))
    seen = set()
    if args.manifest:
        args.manifest.parent.mkdir(parents=True, exist_ok=True)
        if args.manifest.exists() and args.manifest.stat().st_size:
            seen.update((row['project'], row['native_key']) for _, row in _manifest_rows(args.manifest))
    totals = dict(repo=0, pr=0, registered=0, manifest_new=0, pages=0, likely_short=0, audit=0, over_limit=0)
    if args.pr_per_project is not None:
        totals['prefix_duplicate_rows'] = 0
    pending = [name for name in unique if args.refresh or cursors.get(name) is not None
               or not (progress.get(name, {}).get('complete')
                       and (progress[name].get('repo_id') or progress[name].get('mode') == 'ls-remote'))]
    if args.register and pending and not deferred and not args.zero_api and not (stop is not None and stop.is_set()):
        try:
            check_graphql()
        except HostDeferred as exc:
            deferred.update(retry_after=exc.retry_after)
    with closing(Store()) if args.register and pending and not deferred and not (stop is not None and stop.is_set()) else nullcontext() as store:
        if args.line == 'repo' and not deferred:
            if args.zero_api:
                pending = discover_repos_zero_api(pending, args, store, labels, state, seen, totals, errors, stop)
            else:
                pending = discover_repos(pending, args, store, labels, state, seen, totals, errors, deferred, stop)
        starts = {}
        state_lock = threading.Lock()
        deferred_event = threading.Event()
        deferred_pending = []

        if args.pr_trial_page > 1 and args.workers > 1:
            for start_idx in range(0, len(pending), REPO_BATCH):
                if deferred_event.is_set() or (stop is not None and stop.is_set()):
                    break
                group = pending[start_idx:start_idx + REPO_BATCH]
                try:
                    starts.update(trial_starts(group, args, errors, stop))
                except HostDeferred as exc:
                    deferred.update(retry_after=exc.retry_after)
                    deferred_event.set()
                    pending = pending[start_idx:]
                    break
                except Exception as exc:
                    errors.extend(dict(project=p, error=str(exc)[:500]) for p in group)

        def run_project(name, worker_store, checkpoint_starts):
            with state_lock:
                if deferred_event.is_set() or (stop is not None and stop.is_set()):
                    deferred_pending.append(name)
                    return
                checkpoint = checkpoint_starts.get(name) or progress.get(name, {})
                if not checkpoint.get('repo_id'):
                    checkpoint = {}
                cursor = checkpoint.get('cursor') if name in checkpoint_starts else (
                    cursors.get(name) if checkpoint and not checkpoint.get('complete') else None)
            cursor = cursor or None
            # Only a continuation cursor carries coverage from preceding pages.
            # A fresh pass may reuse acknowledgements, but must see every PR again.
            previous = checkpoint if cursor else {}
            numbers = set(previous.get('numbers', ()))
            published = set(checkpoint.get('published', ()))
            dispositions = {int(n): decision for n, decision in previous.get('decisions', {}).items()}
            repo_saved = checkpoint.get('repo_saved', False)
            dirty = previous.get('dirty', False)
            visited = set(previous.get('visited', ()))
            try:
                pages = 0
                while True:
                    if deferred_event.is_set() or (stop is not None and stop.is_set()):
                        if deferred_event.is_set():
                            with state_lock:
                                deferred_pending.append(name)
                        return
                    check_graphql()
                    checked_at = time.time()
                    page = {}
                    local_errors = []
                    rows, following = inventory(name, cursor, args.line, errors=local_errors, page_info=page,
                                                newest_first=args.newest_first, prioritize=args.prioritize,
                                                **({'fill_sizes': True} if args.fill_sizes else {}))
                    if local_errors:
                        with state_lock:
                            errors.extend(local_errors)
                    if checkpoint and checkpoint['repo_id'] != page['repo_id']:
                        # A deleted and re-created owner/name is a different repository.
                        # Keep the original binding so a retry cannot mix the two.
                        raise ValueError(f"GitHub repository identity changed from {checkpoint['repo_id']} "
                                         f"to {page['repo_id']}")
                    if checkpoint and checkpoint['project'] != page['project']:
                        # A rename changes the native key. Previous acknowledgements
                        # must not suppress registration in the new repository.
                        numbers.clear()
                        published.clear()
                        dispositions.clear()
                        repo_saved = False
                        if cursor:
                            with state_lock:
                                cursors[name] = ''
                                progress.pop(name, None)
                                save(args.state, state)
                            raise ValueError('Canonical repository changed during inventory')
                    if args.prioritize:
                        # Re-read selected evidence per page so a completed preceding
                        # collection can contribute, without counting uncollected hints.
                        try:
                            rows = prefer_uncollected(worker_store, page, rows)
                        except Exception as exc:
                            # An optional scheduling hint must not prevent publication.
                            print(json.dumps(dict(project=name, ranking_warning=str(exc)[:500])), file=sys.stderr)
                    if cursor:
                        visited.add(cursor)
                    if following and following in visited:
                        if args.pr_per_project is not None:
                            raise ValueError('GitHub trial cursor cycle')
                        # Keep this page's good rows but reconcile from the beginning.
                        with state_lock:
                            errors.append(dict(project=name, error='GitHub cursor cycle', cursor=following))
                        local_errors.append(dict(project=name, error='GitHub cursor cycle', cursor=following))
                        following = None
                    decisions = page.get('decisions', {})
                    for number in sorted(decisions.keys() & dispositions.keys()):
                        prior, current_decision = dispositions[number], decisions[number]
                        if prior != current_decision and 'audit' not in (prior['reason'], current_decision['reason']):
                            # Conflicting skip evidence across pages requires a full read.
                            rows.append(candidate(page['project'], number=number))
                            del decisions[number]
                    # Both trial and full registration use the same source evidence.
                    for row in rows:
                        if name in labels:
                            row['domain'] = labels[name]
                        row['github_repo_id'] = page['repo_id']
                        if worker_store is None:
                            continue
                        if row['kind'] == 'repo' and page.get('repository'):
                            row['_repo_inventory'] = dict(repository=page['repository'], checked_at=checked_at)
                        elif row['kind'] == 'pr':
                            row['_repository_id'] = page['repo_id']
                            counts = page.get('pull_counts', {}).get(int(row['native_key'][5:]))
                            if counts:
                                row['_pull_counts'] = counts
                    if args.pr_per_project is not None:
                        # A moving page boundary can return a prefix PR again.
                        # Count each overlap once, including audits present in both lists.
                        repeated = numbers & (decisions.keys() | {int(r['native_key'][5:]) for r in rows})
                        if repeated:
                            rows = [r for r in rows if int(r['native_key'][5:]) not in repeated]
                            decisions = {n: d for n, d in decisions.items() if n not in repeated}
                        selected = rows[:args.pr_per_project]
                        reg_errors = []
                        saved = register_page(worker_store, selected, reg_errors)
                        selected_numbers = {int(r['native_key'][5:]) for r in selected}
                        with state_lock:
                            errors.extend(reg_errors)
                            totals['prefix_duplicate_rows'] += len(repeated)
                            totals['pr'] += len(saved)
                            totals['registered'] += len(saved) if worker_store else 0
                            totals['manifest_new'] += append_manifest(args.manifest, saved, seen)
                            totals['pages'] += 1
                            for reason in ('likely_short', 'over_limit'):
                                totals[reason] += sum(d['reason'] == reason for d in decisions.values())
                            totals['audit'] += sum(n in selected_numbers for n, d in decisions.items()
                                                   if d['reason'] == 'audit')
                            print(json.dumps(dict(project=page['project'], repo_id=page['repo_id'],
                                                  trial=True, trial_page=args.pr_trial_page, limit=args.pr_per_project,
                                                  lightweight_page=page.get('lightweight_page', False),
                                                  prefix_duplicate_rows=len(repeated),
                                                  eligible_page_rows=len(rows), selected=len(selected),
                                                  acknowledged=len(saved), omitted_page_rows=len(rows)-len(selected),
                                                  source_total=page['total'], more_pages=bool(following),
                                                  complete=False, next_cursor=None,
                                                  selected_keys=[r['native_key'] for r in selected],
                                                  priorities={n: p for n, p in page.get('priorities', {}).items()
                                                              if n in selected_numbers},
                                                  decisions=decisions)), flush=True)
                        break
                    current = {int(r['native_key'][5:]) for r in rows if r['kind'] == 'pr'}
                    for number in current:
                        prior = dispositions.pop(number, None)
                        if prior and prior['reason'] != 'audit':
                            numbers.discard(number)
                    for number, decision in decisions.items():
                        if number not in numbers and number not in published:
                            with state_lock:
                                totals[decision['reason']] += 1
                        elif number not in current:
                            prior = dispositions.get(number)
                            if not prior or prior['reason'] == 'audit':
                                continue  # Already published. A later skip cannot undo that.
                        dispositions[number] = decision
                    needed = current - numbers - published
                    unpublished = [r for r in rows if (not repo_saved if r['kind'] == 'repo' else
                                   int(r['native_key'][5:]) in needed)]
                    reg_errors = []
                    saved = register_page(worker_store, unpublished, reg_errors)
                    if reg_errors:
                        with state_lock:
                            errors.extend(reg_errors)
                        local_errors.extend(reg_errors)
                    with state_lock:
                        if worker_store:
                            totals['registered'] += len(saved)
                        totals['manifest_new'] += append_manifest(args.manifest, rows, seen)
                        for row in saved:
                            totals[row['kind']] += 1
                    for row in saved:
                        if row['kind'] == 'repo':
                            repo_saved = True
                        else:
                            numbers.add(int(row['native_key'][5:]))
                    numbers.update(decisions.keys() - current, current & published)
                    dirty |= bool(local_errors)
                    pages += 1
                    total = page['total']
                    previous_total = checkpoint.get('total')
                    if cursor and previous_total is not None and total < previous_total:
                        dirty = True
                        with state_lock:
                            errors.append(dict(project=name, error='Merged PR total decreased during enumeration',
                                               previous_total=previous_total, total=total))
                    complete = (not following and not dirty and len(numbers) == total
                                and (args.line == 'pr' or repo_saved))
                    checkpoint = dict(project=page['project'], repo_id=page['repo_id'], total=total,
                                      distinct=len(numbers), complete=complete)
                    cursor = following
                    if not following and not complete:
                        with state_lock:
                            errors.append(dict(project=name, error='Incomplete merged PR inventory or registration',
                                               total=total, distinct=len(numbers), repo_saved=repo_saved))
                        cursor = ''
                        skipped = {n for n, d in dispositions.items() if d['reason'] != 'audit'}
                        published.update(numbers - skipped)
                        dispositions.clear()
                        numbers.clear()
                        dirty = False
                    if dispositions:
                        checkpoint['decisions'] = dispositions
                    if not complete:
                        checkpoint.update(numbers=sorted(numbers), repo_saved=repo_saved, dirty=dirty)
                        if cursor:
                            checkpoint['visited'] = sorted(visited)
                        if published:
                            checkpoint['published'] = sorted(published)
                    with state_lock:
                        totals['pages'] += 1
                        progress[name] = checkpoint
                        cursors[name] = cursor
                        save(args.state, state)
                        print(json.dumps(dict(project=name, page_rows=len(rows), next_cursor=cursor, total=total,
                                              previous_total=previous_total, distinct=checkpoint['distinct'],
                                              complete=complete, decisions=decisions,
                                              **({'priorities': page['priorities']} if args.prioritize else {}))), flush=True)
                    if not cursor or pages == args.pages:
                        break
            except HostDeferred as exc:
                with state_lock:
                    if not deferred:
                        deferred.update(retry_after=exc.retry_after)
                    deferred_event.set()
                    deferred_pending.append(name)
            except Exception as exc:
                with state_lock:
                    if not cursor and (not checkpoint or checkpoint.get('complete')):
                        cursors[name] = ''
                        if checkpoint:
                            progress[name] = dict(project=checkpoint['project'], repo_id=checkpoint['repo_id'],
                                                  complete=False, distinct=0)
                        else:
                            progress.pop(name, None)
                        save(args.state, state)
                    errors.append(dict(project=name, error=str(exc)[:500], cursor=cursor))

        if args.workers == 1:
            for index, name in enumerate(pending):
                if deferred or (stop is not None and stop.is_set()):
                    break
                if args.pr_trial_page > 1:
                    if index % REPO_BATCH == 0:
                        group = pending[index:index + REPO_BATCH]
                        try:
                            starts = trial_starts(group, args, errors, stop)
                        except HostDeferred as exc:
                            deferred.update(retry_after=exc.retry_after)
                            pending = pending[index:]
                            break
                        except Exception as exc:
                            starts = {}
                            errors.extend(dict(project=p, error=str(exc)[:500]) for p in group)
                    if name not in starts:
                        continue
                run_project(name, store, starts)
                if deferred_event.is_set():
                    pending = pending[index:]
                    break
        elif not deferred_event.is_set():
            eligible = [name for name in pending if args.pr_trial_page == 1 or name in starts]
            def _worker_task(name):
                if args.register:
                    with closing(Store()) as worker_store:
                        run_project(name, worker_store, starts)
                else:
                    run_project(name, None, starts)
            with ThreadPoolExecutor(max_workers=min(args.workers, max(1, len(eligible)))) as pool:
                futures = [pool.submit(_worker_task, name) for name in eligible]
                for future in as_completed(futures):
                    future.result()
            if deferred_event.is_set() and deferred_pending:
                pending = deferred_pending
    report = dict(discovered=totals, errors=errors, traffic=stats())
    if args.pr_per_project is not None:
        report['trial'] = dict(pr_per_project=args.pr_per_project, trial_page=args.pr_trial_page, pages_per_project=1,
                               complete=False, cursor_saved=False)
    stopped = stop is not None and stop.is_set()
    if stopped:
        report['stopped'] = True
    if deferred:
        report['deferred'] = dict(deferred, resource='graphql', pending_projects=len(pending),
                                  first_project=pending[0] if pending else None)
    print(json.dumps(report, ensure_ascii=False))
    return int(bool(errors or deferred or stopped))


if __name__ == '__main__':
    raise SystemExit(main())
