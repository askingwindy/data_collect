"""Compare same-repository PR detail batches. Offline planning by default. No Git or MySQL."""
import argparse
from collections import Counter, defaultdict
from hashlib import sha256
import json
import os
from pathlib import Path
import sys
from time import monotonic
from urllib.error import HTTPError

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datacollect import github_native as gh, http_client as http

COUNT_FIELDS = (*gh.FIRST, 'comments', 'reviews', 'files', 'changed_files', 'changedFiles')


def inputs(args):
    if args.manifest:
        from datacollect.pipeline import manifest
        for row in manifest(args.manifest):
            if row['kind'] == 'pr':
                yield dict(project=row['project'], number=int(row['native_key'][5:]))
    elif args.choices:
        for path in args.choices:
            for row in json.loads(path.read_text(encoding='utf-8')):
                row = gh.normalize(row)
                if row['kind'] == 'pr':
                    counts = row.get('_pull_counts') or {}
                    yield dict(project=row['project'], number=int(row['native_key'][5:]),
                               **{key: counts[key] for key in COUNT_FIELDS if key in counts})
    else:
        with args.inventory.open(encoding='utf-8') as stream:
            for line in stream:
                yield json.loads(line)


def cohort(args):
    selected, unique = defaultdict(dict), 0
    for item in inputs(args):
        project = gh.project_name(item['project'])
        if args.project and project != args.project:
            continue
        number, head = item['number'], item.get('headRefOid')
        if type(number) is not int or number < 1 or (head is not None and not gh.SHA.fullmatch(head)):
            raise ValueError('Invalid PR number or pinned head')
        counts = {k: item[k] for k in COUNT_FIELDS
                  if type(item.get(k)) is int and item[k] >= 0}
        file_counts = {counts[k] for k in ('files', 'changed_files', 'changedFiles') if k in counts}
        if len(file_counts) > 1:
            raise ValueError('Conflicting changed file counts')
        for key in ('changed_files', 'changedFiles'):
            if key in counts:
                counts['files'] = counts.pop(key)
        unique += number not in selected[project]
        if selected[project].setdefault(number, (head, counts)) != (head, counts):
            raise ValueError(f'Conflicting inventory for {project}#{number}')
        if args.limit and unique >= args.limit:
            break
    if not selected:
        raise ValueError('No matching PRs')
    return selected


def digest(value):
    return sha256(json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def batches(selected, size, fixed):
    for project, items in selected.items():
        rows = []
        for number, (head, counts) in items.items():
            row = gh.candidate(project, number=number)
            hints = dict(counts)
            if 'files' in hints:
                hints['changed_files'] = hints.pop('files')
            if hints and not fixed:
                row['boundary_note'] = json.dumps(dict(pull_counts=hints))
            rows.append((number, head, row))
            if len(rows) == size:
                yield project, rows
                rows = []
        if rows:
            yield project, rows


def detail_groups(group, size):
    """Mirror prefetch's initial capacity groups; reactive retries need live data."""
    offset = 0
    while offset < len(group):
        count = (gh._slim_prefix_size([row for _, _, row in group[offset:]], size)
                 if gh.pr_slim_mode() else size)
        yield group[offset:offset + count]
        offset += count


def plan(selected, size, fixed):
    # Inventory describes top-level totals only; changedFiles is the files total.
    # Nested declarations below describe query shape, never the API's actual cost.
    first = hinted = nested = saved = connections = 0
    known, overflow = Counter(), Counter()
    for project, batch in batches(selected, size, fixed):
        for group in detail_groups(batch, size):
            first += 1
            rows = [row for _, _, row in group]
            pages = gh.first_pages(rows, slim=gh.pr_slim_mode())
            connections += (gh.slim_detail_connections(rows) if gh.pr_slim_mode()
                            else 1 + 6 * len(rows) + sum(map(gh.nested_connections, pages)))
            for (number, _, row), sizes in zip(group, pages, strict=True):
                counts = selected[project][number][1]
                hinted += 'boundary_note' in row
                nested += gh.nested_connections(sizes)
                known.update(counts.keys())
                for key, count in counts.items():
                    extra = (max(0, count - sizes.get(key, 100)) + 99) // 100
                    saved += (max(0, count - gh.FIRST.get(key, 100)) + 99) // 100 - extra
                    if extra:
                        overflow[key] += extra
    return dict(first_requests_planned=first, hinted=hinted, first_nested_connections=nested,
                first_connections_planned=connections,
                known_top_level_counts=sum(known.values()), known_counts_by_field=known,
                extra_top_level_pages_estimate=sum(overflow.values()) if known else None,
                avoided_top_level_pages_estimate=saved if known else None,
                extra_pages_by_field_estimate=overflow)


def detail(row, number, head, report):
    if '_detail_error' in row:
        raise row['_detail_error']
    if '_detail' in row:
        repo, pr = row['_detail']
    else:
        if row.get('_detail_fallback'):
            report['fallbacks'] += 1
        repo = gh._repository(row['project'], [number], [row], slim=gh.pr_slim_mode())
        pr = repo['pullRequest']
    if not pr or type(pr.get('number')) is not int or pr['number'] != number:
        raise ValueError('Unexpected PR identity')
    if head and pr.get('headRefOid') != head:
        report['changed_heads'].append(f"{row['project']}#{number}")
        raise ValueError('PR head changed')
    before = http.stats(local=True)
    try:
        material, commits, files = gh.pull_material(pr, {}, slim=gh.pr_slim_mode())
    finally:
        # Count actual follow-up queries, excluding connections embedded in the first page.
        pages = http.stats(local=True)['graphql_requests'] - before['graphql_requests']
        report['page_requests'] += pages
        report['paged_pr'] += int(pages > 0)
    return digest([repo['id'], repo['description'], repo['repositoryTopics']['nodes'], material, commits, files])


def measure(selected, size, fixed, report):
    if size > gh.max_pr_batch():
        raise ValueError('Requested batch exceeds current mode; enable DATACOLLECT_PR_SLIM=1 for 15/20')
    before, start = http.stats(local=True), monotonic()
    result, errors = {}, {}
    report.update(page_requests=0, paged_pr=0, fallbacks=0, changed_heads=[], stopped=None)
    for project, group in batches(selected, size, fixed):
        if http.github_wait('graphql') > http.MAX_WAIT:
            report['stopped'] = 'cooldown'
            break
        gh.prefetch_details([row for _, _, row in group])
        for number, head, row in group:
            key = f'{project}#{number}'
            try:
                result[key] = detail(row, number, head, report)
            except Exception as exc:
                # Do not log returned payloads, request headers or user text.
                if isinstance(exc, HTTPError):
                    errors[key] = f'HTTP {exc.code}'
                    exc.close()
                    if exc.code in (401, 403, 429):
                        report['stopped'] = errors[key]
                elif isinstance(exc, gh.PullLimit):
                    errors[key] = exc.reason
                else:
                    errors[key] = type(exc).__name__
                if report['stopped'] and '_detail_error' not in row:
                    break
        if report['stopped']:
            break
    after = http.stats(local=True)
    report.update(gh._usage(before, after), seconds=round(monotonic() - start, 3),
                  response_bytes=after['bytes_in'] - before['bytes_in'], ok=len(result), failed=len(errors),
                  unattempted=report['pr'] - len(result) - len(errors), errors=errors, detail_digest=digest(result))
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument('--inventory', type=Path, help='JSONL with project, number and optional headRefOid and counts')
    source.add_argument('--manifest', type=Path, help='Native CSV manifest, without count hints')
    source.add_argument('--choices', type=Path, nargs='+', help='Selected PR JSON arrays with _pull_counts')
    parser.add_argument('--project', type=gh.project_name, help='Filter before selecting the cohort')
    parser.add_argument('--limit', type=int, help='First N distinct PRs in file order')
    parser.add_argument('--batches', type=int, nargs='+', default=[5, 10, 15, 20])
    parser.add_argument('--fixed-baseline', action='store_true', help='Also measure a fixed first page at batch 5')
    parser.add_argument('--live', action='store_true', help='Explicitly enable read-only GitHub GraphQL requests')
    args = parser.parse_args(argv)
    if any(not 1 <= n <= gh.SLIM_MAX_PR_BATCH for n in args.batches) or args.limit is not None and args.limit < 1:
        parser.error('Expected positive limit and batch sizes from 1 to 20')
    if args.live and any(n > gh.max_pr_batch() for n in args.batches):
        parser.error('15/20 live detail batches require DATACOLLECT_PR_SLIM=1')
    if args.live and not gh.github_auth.has_credentials():
        parser.error('--live requires DATACOLLECT_GITHUB_TOKEN or DATACOLLECT_GITHUB_TOKENS_FILE')
    selected = cohort(args)
    ids = [(p, n, head) for p, items in selected.items() for n, (head, _) in items.items()]
    plans = [(5, True)] if args.fixed_baseline else []
    plans.extend((n, False) for n in dict.fromkeys(args.batches))
    reference, failed = None, False
    for size, fixed in plans:
        report = dict(mode='live' if args.live else 'offline', batch=size, fixed_first=fixed,
                      slim=gh.pr_slim_mode(), batch_supported=size <= gh.max_pr_batch(),
                      projects=len(selected), pr=len(ids), cohort_digest=digest(ids),
                      pinned_heads=sum(head is not None for _, _, head in ids), **plan(selected, size, fixed))
        if args.live:
            report['reference'] = reference is None
            result = measure(selected, size, fixed, report)
            if reference is None:
                reference = result
            else:
                common = reference.keys() & result.keys()
                changed = sorted(k for k in common if result[k] != reference[k])
                report.update(matched=len(common) - len(changed), different=changed, incomparable=len(ids) - len(common))
                failed |= report['matched'] != len(ids)
            failed |= report['ok'] != len(ids) or bool(report['graphql_unknown'])
        print(json.dumps(report), flush=True)
        if report.get('stopped'):
            return 1
    return int(failed)


if __name__ == '__main__':
    raise SystemExit(main())
