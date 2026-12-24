"""Stream UTC GH Archive hours into PR manifests, project lists or the existing MySQL queue."""
import argparse
from collections import Counter
from concurrent.futures import FIRST_COMPLETED, ProcessPoolExecutor, wait
from contextlib import closing, nullcontext
import csv
from datetime import datetime, timedelta
from itertools import islice
import json
import os
from pathlib import Path
import sys
import zlib

from pymysql import MySQLError

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datacollect.gharchive import pr_rows, read_hour
from datacollect.github_native import FIELDS
from datacollect.http_client import stats
from datacollect.store import Store
from scripts.discover_github import register_page, save

_WORKER_WHITELIST = None
_WORKER_FILTER_INVALID = False


def _init_worker(whitelist, filter_invalid):
    global _WORKER_WHITELIST, _WORKER_FILTER_INVALID
    _WORKER_WHITELIST = whitelist
    _WORKER_FILTER_INVALID = filter_invalid


def _fetch_hour_worker(hour, path_str):
    path = Path(path_str) if path_str else None
    errors = []
    pr_meta = {}
    try:
        projects, pulls, counts = read_hour(
            hour, path,
            lambda line, msg: errors.append((line, msg)),
            whitelist=_WORKER_WHITELIST,
            filter_invalid=_WORKER_FILTER_INVALID,
            pr_meta=pr_meta,
        )
        return dict(hour=hour, path_str=path_str, projects=projects,
                    pulls=dict(pulls), pr_meta=pr_meta, counts=counts, errors=errors, exc=None)
    except (OSError, EOFError, ValueError, zlib.error) as exc:
        return dict(hour=hour, path_str=path_str, projects=None,
                    pulls=None, pr_meta=None, counts=None, errors=errors,
                    exc=f'{type(exc).__name__}: {str(exc)[:300]}')


def load_db_whitelist(store):
    rows = store.query('SELECT LOWER(project) AS p FROM data_source_registry WHERE github_repo_id IS NOT NULL')
    return frozenset(r['p'] for r in rows if r.get('p'))


def hour_range(start, end, folder, reverse=False):
    if reverse:
        stamp = end
        while stamp >= start:
            path = folder / f'{stamp.date()}-{stamp.hour}.json.gz' if folder else None
            if path and stamp.hour < 10 and not path.exists():
                path = folder / stamp.strftime('%Y-%m-%d-%H.json.gz')
            yield stamp, path
            stamp -= timedelta(hours=1)
        return
    stamp = start
    while stamp <= end:
        path = folder / f'{stamp.date()}-{stamp.hour}.json.gz' if folder else None
        if path and stamp.hour < 10 and not path.exists():
            path = folder / stamp.strftime('%Y-%m-%d-%H.json.gz')
        yield stamp, path
        stamp += timedelta(hours=1)


def hours(args):
    reverse = bool(getattr(args, 'reverse', False))
    if args.local_dir and not args.local_dir.is_dir():
        raise ValueError('Expected a local directory of UTC hourly archives')
    if not args.start and not args.end and args.local_dir:
        files = {}
        for path in args.local_dir.glob('*.json.gz'):
            try:
                stamp = datetime.strptime(path.name, '%Y-%m-%d-%H.json.gz')
            except ValueError:
                continue
            if stamp in files:
                raise ValueError(f'Duplicate local archive hour: {stamp}')
            files[stamp] = path
        if not files:
            raise ValueError('No YYYY-MM-DD-H.json.gz files found')
        return sorted(files.items(), reverse=reverse)
    if not (args.start and args.end):
        raise ValueError('Supply both --from and --to or use --local-dir alone')
    start = datetime.strptime(args.start + ('-0' if len(args.start) == 10 else ''), '%Y-%m-%d-%H')
    end = datetime.strptime(args.end + ('-23' if len(args.end) == 10 else ''), '%Y-%m-%d-%H')
    if end < start:
        raise ValueError('--to precedes --from')
    return hour_range(start, end, args.local_dir, reverse=reverse)


def write_csv(path, columns, rows):
    temp = path.with_name(f'.{path.name}.{os.getpid()}')
    try:
        with temp.open('w', newline='', encoding='utf-8') as stream:
            writer = csv.DictWriter(stream, columns)
            writer.writeheader()
            writer.writerows(rows)
        temp.replace(path)
    finally:
        temp.unlink(missing_ok=True)


def report_error(hour, **issue):
    print(json.dumps(dict(hour=hour, **issue)), file=sys.stderr, flush=True)


def published(output, hour):
    for kind, fields in (('pr', FIELDS), ('projects', ['project'])):
        path = output / f'{hour}.{kind}.csv'
        if not path.is_file():
            return False
        with path.open('rb') as stream:
            if stream.readline(512).rstrip(b'\r\n') != ','.join(fields).encode():
                return False
    return True


def publish_parsed(hour, projects, pulls, counts, output, store, batch_size=100, pr_meta=None):
    if output:
        write_csv(output / f'{hour}.projects.csv', ['project'], (dict(project=p) for p in sorted(projects)))
        write_csv(output / f'{hour}.pr.csv', FIELDS, pr_rows(pulls))
    if store is not None:
        rows = pr_rows(pulls, meta=pr_meta)
        while batch := list(islice(rows, batch_size)):
            issues = []
            counts['acknowledged'] += len(register_page(store, batch, issues))
            for issue in issues:
                report_error(hour, **issue)
            counts['registration_errors'] += len(issues)
    return counts


def publish(hour, path, output, store, *, whitelist=None, filter_invalid=False, batch_size=100):
    pr_meta = {} if store is not None else None
    projects, pulls, counts = read_hour(
        hour, path, lambda line, msg: report_error(hour, line=line, error=msg),
        whitelist=whitelist, filter_invalid=filter_invalid, pr_meta=pr_meta,
    )
    return publish_parsed(hour, projects, pulls, counts, output, store, batch_size=batch_size, pr_meta=pr_meta)


def _record_hour_outcome(hour, path, date, bit, counts, done, state, state_path, totals):
    totals.update(counts)
    # A local file can be corrected. Re-fetching the same public
    # archive for an isolated bad record would replay all its peers.
    retry_bad_lines = counts['invalid'] and (path is not None or counts['invalid'] == counts['events'])
    complete = not (retry_bad_lines or counts['registration_errors'])
    if complete:
        if counts['invalid']:
            state.setdefault('excluded_lines', {})[hour] = counts['invalid']
        else:
            state.get('excluded_lines', {}).pop(hour, None)
        done[date] = done.get(date, 0) | bit
        save(state_path, state)
    totals['completed_hours' if complete else 'failed_hours'] += 1
    print(json.dumps(dict(hour=hour, complete=complete, **counts)), flush=True)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument('--local-dir', type=Path, help='Use YYYY-MM-DD-H.json.gz files without downloading')
    parser.add_argument('--from', dest='start', help='First UTC date or hour, YYYY-MM-DD[-H], inclusive')
    parser.add_argument('--to', dest='end', help='Last UTC date or hour, YYYY-MM-DD[-H], inclusive')
    parser.add_argument('--reverse', action='store_true', help='Process UTC hours in reverse chronological order (--to down to --from)')
    parser.add_argument('--workers', type=int, default=1, help='Concurrent worker processes for streaming/parsing hours (default 1)')
    parser.add_argument('--whitelist-db', action='store_true', help='Load verified compliant repo whitelist from MySQL data_source_registry')
    parser.add_argument('--filter-invalid', action='store_true', help='Drop over-limit and dependency/CI bot PRs on full historical payloads')
    parser.add_argument('--batch-size', type=int, default=None, help='MySQL registration batch size (default 500 with --whitelist-db, else 100)')
    parser.add_argument('--output-dir', type=Path, help='Write one .pr.csv and .projects.csv per UTC hour')
    parser.add_argument('--register', action='store_true', help='Register PR leads only, using MySQL business keys')
    parser.add_argument('--shard-ids', default='', help='Comma-separated collection shard ids assigned to new sources (default 1)')
    parser.add_argument('--state', type=Path, help='JSON checkpoint of successfully published hours')
    args = parser.parse_args(argv)
    if not (args.output_dir or args.register):
        parser.error('Use --output-dir or --register')
    if args.workers < 1:
        parser.error('--workers must be >= 1')
    batch_size = args.batch_size if args.batch_size is not None else (500 if args.whitelist_db else 100)
    if batch_size < 1:
        parser.error('--batch-size must be >= 1')
    if args.shard_ids:
        try:
            shard_values = [int(x) for x in args.shard_ids.split(',') if x.strip()]
        except ValueError:
            parser.error('--shard-ids must be comma-separated positive integers')
        if not shard_values or any(x < 1 or x > 65535 for x in shard_values):
            parser.error('--shard-ids must be comma-separated positive integers')
        os.environ['DATACOLLECT_SHARD_IDS'] = ','.join(str(x) for x in shard_values)
    try:
        inputs = hours(args)
    except ValueError as exc:
        parser.error(str(exc))
    if args.output_dir:
        args.output_dir.mkdir(parents=True, exist_ok=True)
    scope = dict(source=str(args.local_dir.resolve()) if args.local_dir else 'https://data.gharchive.org',
                 output=str(args.output_dir.resolve()) if args.output_dir else None)
    if args.register:
        scope['mysql'] = {k: os.getenv('DATACOLLECT_' + k)
                          for k in ('MODE', 'DB_NAME', 'DB_HOST', 'DB_PORT', 'DB_SOCKET')}
    if args.whitelist_db:
        scope['whitelist_db'] = True
    state = json.loads(args.state.read_text()) if args.state and args.state.exists() else dict(scope=scope)
    if state.get('scope') != scope:
        parser.error('Checkpoint belongs to another input or output scope')
    # Keep 24 completion bits per day and counts of excluded remote records.
    done = state.setdefault('days', {})
    totals = Counter()
    before = stats()
    need_store = bool(args.register or args.whitelist_db)
    with closing(Store()) if need_store else nullcontext() as store:
        reg_store = store if args.register else None
        whitelist = load_db_whitelist(store) if args.whitelist_db else None
        if args.workers <= 1:
            for stamp, path in inputs:
                date = str(stamp.date())
                hour = f'{date}-{stamp.hour}'
                bit = 1 << stamp.hour
                try:
                    if done.get(date, 0) & bit:
                        if not args.output_dir or published(args.output_dir, hour):
                            totals['skipped_hours'] += 1
                            excluded = state.get('excluded_lines', {}).get(hour)
                            if excluded:
                                totals['previously_excluded_lines'] += excluded
                            continue
                        done[date] &= ~bit
                        save(args.state, state)
                    counts = publish(hour, path, args.output_dir, reg_store,
                                     whitelist=whitelist, filter_invalid=args.filter_invalid,
                                     batch_size=batch_size)
                    _record_hour_outcome(hour, path, date, bit, counts, done, state, args.state, totals)
                except (OSError, EOFError, ValueError, zlib.error, MySQLError) as exc:
                    report_error(hour, error=f'{type(exc).__name__}: {str(exc)[:300]}')
                    totals['failed_hours'] += 1
        else:
            max_in_flight = max(2, 2 * args.workers)
            it = iter(inputs)
            exhausted = False
            in_flight = {}
            with ProcessPoolExecutor(
                max_workers=args.workers,
                initializer=_init_worker,
                initargs=(whitelist, args.filter_invalid),
            ) as executor:
                while in_flight or not exhausted:
                    while not exhausted and len(in_flight) < max_in_flight:
                        try:
                            stamp, path = next(it)
                        except StopIteration:
                            exhausted = True
                            break
                        date = str(stamp.date())
                        hour = f'{date}-{stamp.hour}'
                        bit = 1 << stamp.hour
                        if done.get(date, 0) & bit:
                            if not args.output_dir or published(args.output_dir, hour):
                                totals['skipped_hours'] += 1
                                excluded = state.get('excluded_lines', {}).get(hour)
                                if excluded:
                                    totals['previously_excluded_lines'] += excluded
                                continue
                            done[date] &= ~bit
                            save(args.state, state)
                        fut = executor.submit(_fetch_hour_worker, hour, str(path) if path is not None else None)
                        in_flight[fut] = (stamp, path, date, hour, bit)
                    if not in_flight:
                        break
                    finished, _ = wait(in_flight.keys(), return_when=FIRST_COMPLETED)
                    for fut in finished:
                        stamp, path, date, hour, bit = in_flight.pop(fut)
                        try:
                            res = fut.result()
                            for line, msg in res['errors']:
                                report_error(hour, line=line, error=msg)
                            if res['exc'] is not None:
                                report_error(hour, error=res['exc'])
                                totals['failed_hours'] += 1
                                continue
                            counts = publish_parsed(
                                hour, res['projects'], res['pulls'], res['counts'],
                                args.output_dir, reg_store, batch_size=batch_size,
                                pr_meta=res.get('pr_meta'),
                            )
                            _record_hour_outcome(hour, path, date, bit, counts, done, state, args.state, totals)
                        except (OSError, EOFError, ValueError, zlib.error, MySQLError) as exc:
                            report_error(hour, error=f'{type(exc).__name__}: {str(exc)[:300]}')
                            totals['failed_hours'] += 1
    traffic = {key: n - before.get(key, 0) for key, n in stats().items()}
    print(json.dumps(dict(hourly_totals=totals, traffic=traffic)))
    return int(bool(totals['failed_hours']))


if __name__ == '__main__':
    raise SystemExit(main())
