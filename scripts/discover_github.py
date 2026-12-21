"""Inventory original GitHub repos and merged PRs. A page commits before its cursor advances."""
import argparse
import csv
import json
import os
from contextlib import closing, nullcontext
from pathlib import Path
import sys
import time

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datacollect.assembly import DOMAINS
from datacollect.github_native import FIELDS, REPO_BATCH, candidate, inventory, project_name, repository_page, search
from datacollect.http_client import MAX_WAIT, HostDeferred, github_wait, stats
from datacollect.pipeline import manifest, register_rows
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


def register_page(store, rows, errors):
    """Report only successfully acknowledged identities; failed peers stay eligible to retry."""
    if not rows or store is None:
        return rows
    ids, failed = register_rows(store, rows)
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


def discover_repos_zero_api(pending, args, store, labels, state, seen, totals, errors):
    """Zero-GraphQL repo discovery via git ls-remote --symref."""
    from datacollect.git_material import resolve_default_head
    progress, cursors = state['progress'], state['cursors']
    for name in pending:
        cursors[name] = ''
        try:
            info = resolve_default_head(name)
            checked_at = time.time()
            row = candidate(info['project'], sha=info['sha'])
            row['domain'] = labels.get(name)
            row['_repo_inventory'] = dict(
                mode='ls-remote', project=info['project'], sha=info['sha'],
                default_branch=info['default_branch'], checked_at=checked_at,
            )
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


def discover_repos(pending, args, store, labels, state, seen, totals, errors, deferred):
    """One metadata request, registration transaction and checkpoint per repository page."""
    progress, cursors = state['progress'], state['cursors']
    for start in range(0, len(pending), REPO_BATCH):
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
                row['_repo_inventory'] = dict(repository=page['repository'], checked_at=checked_at)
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


def main(argv=None):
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
    parser.add_argument('--manifest', type=Path, help='Append discovery rows to this CSV')
    parser.add_argument('--register', action='store_true', help='Publish pages directly to the configured MySQL queue')
    parser.add_argument('--refresh', action='store_true', help='Restart inventory for previously completed repositories')
    parser.add_argument('--zero-api', action='store_true', help='Use git ls-remote --symref for --line repo (0 GraphQL cost)')
    parser.add_argument('--state', type=Path, help='Resume unfinished PR pages using this local cursor file')
    args = parser.parse_args(argv)
    if not (args.register or args.manifest):
        parser.error('Use --register or --manifest')
    if not 1 <= args.search_pages <= 10 or (args.pages is not None and args.pages <= 0):
        parser.error('Expected a positive page limit and 1..10 search pages')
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
        cursor = None
        try:
            for _ in range(args.search_pages):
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
            seen.update((row['project'], row['native_key']) for row in manifest(args.manifest))
    totals = dict(repo=0, pr=0, registered=0, manifest_new=0, pages=0, likely_short=0, audit=0, over_limit=0)
    pending = [name for name in unique if args.refresh or cursors.get(name) is not None
               or not (progress.get(name, {}).get('complete')
                       and (progress[name].get('repo_id') or progress[name].get('mode') == 'ls-remote'))]
    if args.register and pending and not deferred and not args.zero_api:
        try:
            check_graphql()
        except HostDeferred as exc:
            deferred.update(retry_after=exc.retry_after)
    with closing(Store()) if args.register and pending and not deferred else nullcontext() as store:
        if args.line == 'repo' and not deferred:
            if args.zero_api:
                pending = discover_repos_zero_api(pending, args, store, labels, state, seen, totals, errors)
            else:
                pending = discover_repos(pending, args, store, labels, state, seen, totals, errors, deferred)
        for index, name in enumerate(pending):
            if deferred:
                break
            # Resume only if the count evidence is bound to a GitHub repository.
            checkpoint = progress.get(name, {})
            if not checkpoint.get('repo_id'):
                checkpoint = {}
            cursor = cursors.get(name) if checkpoint and not checkpoint.get('complete') else None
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
                    check_graphql()
                    checked_at = time.time()
                    page = {}
                    before = len(errors)
                    rows, following = inventory(name, cursor, args.line, errors=errors, page_info=page,
                                                newest_first=args.newest_first, prioritize=args.prioritize,
                                                **({'fill_sizes': True} if args.fill_sizes else {}))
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
                            cursors[name] = ''
                            progress.pop(name, None)
                            save(args.state, state)
                            raise ValueError('Canonical repository changed during inventory')
                    if cursor:
                        visited.add(cursor)
                    if following and following in visited:
                        # Keep this page's good rows but reconcile from the beginning.
                        errors.append(dict(project=name, error='GitHub cursor cycle', cursor=following))
                        following = None
                    decisions = page.get('decisions', {})
                    for number in sorted(decisions.keys() & dispositions.keys()):
                        prior, current_decision = dispositions[number], decisions[number]
                        if prior != current_decision and 'audit' not in (prior['reason'], current_decision['reason']):
                            # Conflicting skip evidence across pages requires a full read.
                            rows.append(candidate(page['project'], number=number))
                            del decisions[number]
                    if name in labels:
                        for row in rows:
                            row['domain'] = labels[name]
                    current = {int(r['native_key'][5:]) for r in rows if r['kind'] == 'pr'}
                    # A reconciliation pass must see the numbers again, but a successful
                    # registration in a preceding pass need not be submitted a second time.
                    # A skipped identity counts towards source coverage, never publication.
                    # If an overlapping page now needs a previously skipped PR,
                    # count it again only after successful publication.
                    for number in current:
                        prior = dispositions.pop(number, None)
                        if prior and prior['reason'] != 'audit':
                            numbers.discard(number)
                    for number, decision in decisions.items():
                        if number not in numbers and number not in published:
                            totals[decision['reason']] += 1
                        elif number not in current:
                            prior = dispositions.get(number)
                            if not prior or prior['reason'] == 'audit':
                                continue  # Already published. A later skip cannot undo that.
                        dispositions[number] = decision
                    needed = current - numbers - published
                    unpublished = [r for r in rows if (not repo_saved if r['kind'] == 'repo' else
                                   int(r['native_key'][5:]) in needed)]
                    if store:
                        for row in unpublished:
                            if row['kind'] == 'repo' and page.get('repository'):
                                row['_repo_inventory'] = dict(repository=page['repository'], checked_at=checked_at)
                            elif row['kind'] == 'pr':
                                row['_repository_id'] = page['repo_id']
                                counts = page.get('pull_counts', {}).get(int(row['native_key'][5:]))
                                if counts:
                                    row['_pull_counts'] = counts
                    saved = register_page(store, unpublished, errors)
                    if store:
                        totals['registered'] += len(saved)
                    totals['manifest_new'] += append_manifest(args.manifest, rows, seen)
                    for row in saved:
                        totals[row['kind']] += 1
                        if row['kind'] == 'repo':
                            repo_saved = True
                        else:
                            numbers.add(int(row['native_key'][5:]))
                    numbers.update(decisions.keys() - current, current & published)
                    dirty |= len(errors) > before
                    pages += 1
                    totals['pages'] += 1
                    total = page['total']
                    previous_total = checkpoint.get('total')
                    if cursor and previous_total is not None and total < previous_total:
                        # An already counted number may have disappeared. A matching
                        # count alone cannot prove which IDs remain on this pass.
                        dirty = True
                        errors.append(dict(project=name, error='Merged PR total decreased during enumeration',
                                           previous_total=previous_total, total=total))
                    # Reconcile against the latest total, not a stale first page. A
                    # growing list can finish normally if all new numbers were seen.
                    complete = (not following and not dirty and len(numbers) == total
                                and (args.line == 'pr' or repo_saved))
                    checkpoint = dict(project=page['project'], repo_id=page['repo_id'], total=total,
                                      distinct=len(numbers), complete=complete)
                    cursor = following
                    if not following and not complete:
                        errors.append(dict(project=name, error='Incomplete merged PR inventory or registration',
                                           total=total, distinct=len(numbers), repo_saved=repo_saved))
                        # Start a fresh enumeration on the next invocation. Repeated
                        # pages are idempotent and cannot inflate the verified count.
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
                # Another worker can exhaust the quota after our initial check,
                # including between the inventory page and its blob-size query.
                deferred.update(retry_after=exc.retry_after)
                pending = pending[index:]
                break
            except Exception as exc:
                if not cursor and (not checkpoint or checkpoint.get('complete')):
                    cursors[name] = ''
                    if checkpoint:
                        # Failed refresh: retry from page one, retaining the identity.
                        progress[name] = dict(project=checkpoint['project'], repo_id=checkpoint['repo_id'],
                                              complete=False, distinct=0)
                    else:
                        progress.pop(name, None)
                    save(args.state, state)
                errors.append(dict(project=name, error=str(exc)[:500], cursor=cursor))
    report = dict(discovered=totals, errors=errors, traffic=stats())
    if deferred:
        report['deferred'] = dict(deferred, resource='graphql', pending_projects=len(pending),
                                  first_project=pending[0] if pending else None)
    print(json.dumps(report, ensure_ascii=False))
    return int(bool(errors or deferred))


if __name__ == '__main__':
    raise SystemExit(main())
