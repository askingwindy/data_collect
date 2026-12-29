"""Rank local GH Archive leads for GitHub inventory or direct PR collection, without network or DB access.

Use repo-projects.csv and pr-projects.csv separately with discover_github --projects-file.
The alternative pr-manifest.csv skips inventory. Only explicit known manifests identify prior PR numbers.
"""
import argparse
from collections import Counter, defaultdict
import csv
from hashlib import sha256
from heapq import nsmallest
import json
from pathlib import Path
import sys

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datacollect.github_native import FIELDS, PR_BATCH, candidate, max_pr_batch, project_name
from datacollect.pipeline import _manifest_rows
from datacollect.search_plan import NON_ENGINEERING, PROHIBITED
from scripts.catalog_projects import ASSETS, load_catalogs
from scripts.discover_gharchive import write_csv


def history(path, kind, scopes):
    result = {}
    if path:
        with path.open(encoding='utf-8-sig', newline='') as source:
            for row in csv.DictReader(source):
                project = project_name(row['project'])
                scopes.add(row['scope'])
                registered, finished, reached, verified = (
                    int(row[k]) for k in ('registered', 'finished', 'reached_min', 'internal_verified'))
                if (row['kind'] != kind or row['scope'] not in ('real', 'simulation') or len(scopes) > 1
                        or project in result or not 0 <= verified <= reached <= finished <= registered):
                    raise ValueError(f'Inconsistent {kind} yield report at {project}')
                cost, unknown, unmetered = (int(row.get(k) or 0) for k in
                                            ('graphql_cost', 'graphql_unknown', 'unmetered_attempts'))
                if min(cost, unknown, unmetered) < 0:
                    raise ValueError(f'Negative traffic count at {project}')
                if registered:
                    result[project] = finished, reached, verified, cost, unknown, unmetered
    return result


def leads(folder, counts):
    """Keep only normalized identities. A repeated archive hour cannot raise a project's rank."""
    projects, pulls = set(), defaultdict(set)
    for path in sorted(folder.glob('*.projects.csv')):
        with path.open(encoding='utf-8-sig', newline='') as source:
            for line, row in enumerate(csv.DictReader(source), 2):
                try:
                    projects.add(project_name(row['project'] or ''))
                except ValueError as exc:
                    print(f'{path}:{line}: {exc}', file=sys.stderr)
                    counts['invalid'] += 1
    for path in sorted(folder.glob('*.pr.csv')):
        errors = []
        for line, row in _manifest_rows(path, errors):
            project, key = row['project'], row['native_key']
            if row['kind'] != 'pr':
                errors.append(dict(line=line, reason='Expected a PR lead'))
                continue
            projects.add(project)
            number = int(key[5:])
            if number in pulls[project]:
                counts['duplicate_pr'] += 1
            else:
                pulls[project].add(number)
        for error in errors:
            print(f"{path}:{error['line']}: {error['reason']}", file=sys.stderr)
        counts['invalid'] += len(errors)
    return projects, pulls


def prioritize(args):
    scopes, counts = set(), Counter(invalid=0, known_pr=0, duplicate_pr=0)
    pr = history(args.pr_yield, 'pr', scopes)
    repo = history(args.repo_yield, 'repo', scopes)
    projects, pulls = leads(args.leads_dir, counts)
    pool = projects | set(pr)
    # An upstream package is a second signal of engineering activity. It is
    # neither a licence check nor evidence of the size or quality of the text.
    upstream, errors = load_catalogs(args.catalog)
    for error in errors:
        print(f"{error['source']}: {error['reason']}", file=sys.stderr)
    licenses = {r['project'].lower(): r.get('spdx', '') for r in upstream}
    catalog = licenses.keys() & projects
    seen, taken = set(pr) | set(repo), set(repo)
    # Stream old manifests, keeping only matches in the current candidate pool.
    for path in args.known_manifest:
        for _, row in _manifest_rows(path):
            project = row['project']
            if project not in pool:
                continue
            seen.add(project)
            if row['kind'] == 'repo':
                taken.add(project)
            elif project in pulls and (number := int(row['native_key'][5:])) in pulls[project]:
                counts['known_pr'] += 1
                pulls[project].remove(number)
                if not pulls[project]:
                    del pulls[project]
    excluded = {p for p in pool if PROHIBITED.search(p.split('/', 1)[-1])
                or NON_ENGINEERING.search(p.split('/', 1)[-1])}
    for project in excluded:
        pulls.pop(project, None)
    report = dict(counts, archive_projects=len(projects), excluded_projects=len(excluded),
                  catalog_matches=len(catalog), catalog_errors=len(errors),
                  eligible_pr=sum(map(len, pulls.values())), pr_projects=len(pulls),
                  known_repo=len(pool & taken))

    def rank(project):
        # Only PRs have repeatable same-line output. One Repo already registered is never a new Repo.
        finished, reached, verified, cost, unknown, unmetered = pr.get(project, (0,) * 6)
        owner, name = project.split('/')
        # A package declaration is only a sorting hint. Always inspect the
        # actual repository licence, notices and applicable subdirectories.
        simple = licenses.get(project) in ('MIT', 'BSD-3-Clause')
        # One request per batch is a planning floor, not a measured cost.
        # Rank confirmed output first and defer a full zero-yield batch behind
        # untried projects. Unknown charges do not count as free successes.
        weight = max(1, finished, args.batch_size * (cost + unknown))
        return (-verified / weight, not verified and finished >= args.batch_size,
                bool(unknown or unmetered), -verified / (finished or 1),
                -reached / (finished or 1), project not in catalog, not simple,
                owner == name or bool(ASSETS.search(project)),
                -len(pulls.get(project, ())), -finished if reached else 0, project)

    def pick(pool, limit):
        # Draw before ranking, so even a singleton with no history can appear in a small trial.
        size = min(len(pool), limit)
        sample = nsmallest(size // 5, pool - seen, key=lambda p: sha256(f'{args.seed}/{p}'.encode()).digest())
        ranked = iter(nsmallest(size - len(sample), pool - set(sample), key=rank))
        for i in range(1, size + 1):
            if i % 5 == 0 and i // 5 <= len(sample):
                yield sample[i // 5 - 1], 'sample'
            else:
                name = next(ranked)
                if name in pr and pr[name][1]:
                    yield name, 'history'
                else:
                    yield name, 'catalog' if name in catalog else 'activity'

    output = args.output_dir
    output.mkdir(parents=True, exist_ok=True)
    if any((output / name).exists() for name in ('repo-projects.csv', 'pr-projects.csv', 'pr-manifest.csv')):
        raise ValueError('Choose a fresh output directory')
    for kind, inventory in [('repo', pool - taken - excluded), ('pr', (set(pulls) | set(pr)) - excluded)]:
        rows = []
        for name, basis in pick(inventory, args.projects):
            finished, reached, verified, cost, unknown, unmetered = pr.get(name, (None,) * 6)
            rows.append(dict(project=name, basis=basis, catalog_match=int(name in catalog),
                             catalog_license=licenses.get(name, ''),
                             archive_prs=len(pulls.get(name, ())),
                             pr_finished=finished, pr_reached_min=reached, pr_internal_verified=verified,
                             pr_graphql_cost=cost, pr_graphql_unknown=unknown, pr_unmetered_attempts=unmetered))
        write_csv(output / f'{kind}-projects.csv',
                  ['project', 'basis', 'catalog_match', 'catalog_license', 'archive_prs',
                   'pr_finished', 'pr_reached_min', 'pr_internal_verified', 'pr_graphql_cost',
                   'pr_graphql_unknown', 'pr_unmetered_attempts'], rows)
        report[kind + '_inventory'] = dict(available=len(inventory), selected=len(rows),
                                            unseen=sum(row['project'] not in seen for row in rows),
                                            basis=Counter(row['basis'] for row in rows))

    manifest, batches = [], 0
    for project, _ in pick(set(pulls), args.pr_limit):
        numbers = nsmallest(args.pr_limit - len(manifest), pulls[project])
        manifest.extend(candidate(project, number=n) for n in numbers)
        batches += (len(numbers) + args.batch_size - 1) // args.batch_size
        if len(manifest) == args.pr_limit:
            break
    write_csv(output / 'pr-manifest.csv', FIELDS, manifest)
    return dict(report, history_scope=next(iter(scopes), None), seed=args.seed, direct_pr=len(manifest),
                direct_catalog_pr=sum(row['project'] in catalog for row in manifest),
                direct_projects=len({row['project'] for row in manifest}),
                batch_size=args.batch_size, first_requests_planned=batches)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument('--leads-dir', type=Path, required=True, help='discover_gharchive --output-dir')
    parser.add_argument('--catalog', type=Path, action='append', default=[],
                        help='Prefer matching upstreams in local Sources.xz or formula.json (repeatable)')
    parser.add_argument('--pr-yield', type=Path, help='daily_status --project-yield pr CSV')
    parser.add_argument('--repo-yield', type=Path, help='daily_status --project-yield repo CSV')
    parser.add_argument('--known-manifest', type=Path, action='append', default=[], help='Already registered IDs, repeatable')
    parser.add_argument('--projects', type=int, default=20, help='Inventory budget per line, every fifth slot samples unseen projects')
    parser.add_argument('--pr-limit', type=int, default=100, help='Separate PR manifest budget')
    parser.add_argument('--batch-size', type=int, default=PR_BATCH, help='For first-request planning only')
    parser.add_argument('--seed', default='0')
    parser.add_argument('--output-dir', type=Path, required=True)
    args = parser.parse_args(argv)
    cap = max_pr_batch()
    if not args.leads_dir.is_dir() or min(args.projects, args.pr_limit) < 1 or not 1 <= args.batch_size <= cap:
        parser.error(f'Expected a leads directory, positive budgets and batch size 1..{cap}')
    try:
        print(json.dumps(prioritize(args)))
    except (OSError, KeyError, ValueError, csv.Error) as exc:
        parser.error(str(exc))


if __name__ == '__main__':
    main()
