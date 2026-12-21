"""Replay recorded directory scan times offline, without a database or live requests."""
import argparse
from collections import deque
from datetime import datetime
from heapq import heapreplace
import json
from pathlib import Path
from statistics import median
from typing import NamedTuple


class Job(NamedTuple):
    source: str
    seconds: float
    api: int
    archive: int = 0


def replay(jobs, workers, coordinator, limit=4):
    """Backlogged directories, one second per host, serial archives and a shared search worker."""
    # Slots stay occupied until the coordinator picks up a completed scan.
    pool, slots = [0.] * workers, [0.] * limit
    api = archive = search = 0.
    pending, pages = deque(), deque()
    for job in jobs:
        if job.source == 'search':
            pages.append((len(pending), job))
        else:
            pending.append(job)
    total = len(pending)
    while pending or pages:
        # A search cooldown must not stall unrelated scans.
        if not pending or (pages and pages[0][0] <= total - len(pending)
                           and search <= max(slots[0], pool[0])):
            _, job = pages.popleft()
            start = max(pool[0], search)
        else:
            job = pending.popleft()
            start = max(pool[0], slots[0])
        # The log gives request counts, not retry timestamps. Keep retry delays in the
        # observed duration and reserve consecutive host slots for repeated requests.
        if job.api:
            start = max(start, api)
            api = start + job.api
        if job.source == 'archive':
            start = max(start, archive)
        finish = start + max(job.seconds, job.api - 1, job.archive - 1)
        if job.source == 'archive':
            archive = max(finish, start + job.archive)
        if job.source == 'search':
            search = finish + 10
        else:
            heapreplace(slots, finish + coordinator)
        heapreplace(pool, finish)
    return round(max(*pool, *slots), 3)


def timing(root, project, submitted, event):
    """Use worker timing when available. An overwritten retry receipt cannot date an earlier scan."""
    for row in event.get('scan_timings', []):
        if row['project'].casefold() == project:
            return row
    path = root / 'inventory' / project / 'discovery.json'
    try:
        if submitted <= path.stat().st_mtime <= event['end']:
            return json.loads(path.read_bytes())['projects'][0]
    except (OSError, ValueError, KeyError, TypeError, IndexError):
        pass


def trace(root, events):
    """Join only scans submitted and returned within the window, in submission order."""
    active, ordered = {}, []
    cursor = None
    omitted = 0
    for event in events:
        for name in event.get('scanned', []):
            key = name.casefold()
            if key not in active:
                continue
            pos, started = active.pop(key)
            row = timing(root, key, started, event)
            if not row or row.get('tree_source') not in ('archive', 'api'):
                omitted += 1
                continue
            mode, n = row['tree_source'], row['requests']
            prior = sum(x.get('requests', 0) for x in event['errors']
                        if x['source'].casefold() == key and x.get('tree_source') == 'api')
            if mode == 'archive' and prior and not event.get('scan_timings'):
                # A historical archive receipt excludes its preceding failed API time.
                omitted += 1
                continue
            api = min(prior, n) if mode == 'archive' else n
            # The simulated serial lane adds its own contention. Do not charge the
            # observed archive lock wait a second time.
            service = max(0., row['seconds'] - row.get('archive_wait_s', 0.))
            ordered[pos] = Job(mode, service, api, n-api)
        current = event.get('discovery', {}).get('search_cursor')
        if current is not None:
            if cursor is not None and current > cursor:
                ordered.append(Job('search', 1., 1))
            cursor = current
        for name in event.get('submitted', []):
            active[name.casefold()] = len(ordered), event['start']
            ordered.append(None)
    return [j for j in ordered if j is not None], omitted


def benchmark(root, events, limit=4):
    last = max((i for i, e in enumerate(events) if e.get('registered')), default=-1)
    if last < 0:
        raise ValueError('No registrations in this window')
    producing = events[:last+1]
    jobs, omitted = trace(root, producing)
    directories = [j for j in jobs if j.source != 'search']
    if not directories:
        raise ValueError('No matched scan timings through the last registration')
    coordinator = median(e['end'] - e['start'] for e in producing if e.get('submitted'))
    return dict(
        scope='Offline scan workload ending at last registration. Assumes continuously available leads. '
              'Cursor advances reserve one second each, with a ten-second search cooldown. '
              'Retains measured pacing and retries. Not a prediction of registrations or accepted samples.',
        registered=sum(e.get('registered', 0) for e in events),
        observed_active_seconds=round(events[last]['end'] - events[0]['start'], 3),
        observed_tail_seconds=round(events[-1]['end'] - events[last]['end'], 3),
        measured_scans=len(directories), omitted_scans=omitted,
        archive_scans=sum(j.source == 'archive' for j in directories),
        search_pages=len(jobs)-len(directories), coordinator_seconds=round(coordinator, 3),
        median_scan_seconds=median(j.seconds for j in directories), outstanding_limit=limit,
        replay_seconds={n: replay(jobs, n, coordinator, limit) for n in range(1, 5)})


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument('--feeder', type=Path, required=True)
    parser.add_argument('--start', type=datetime.fromisoformat, required=True)
    parser.add_argument('--end', type=datetime.fromisoformat, required=True)
    parser.add_argument('--project-limit', type=int, default=4)
    args = parser.parse_args()
    start, end = args.start.timestamp(), args.end.timestamp()
    if end <= start or args.project_limit < 1:
        parser.error('Require increasing timestamps and a positive project limit')
    with (args.feeder/'events.jsonl').open(encoding='utf-8') as stream:
        events = [e for e in map(json.loads, stream) if start <= e['start'] and e['end'] <= end]
    print(json.dumps(benchmark(args.feeder, events, args.project_limit), indent=2))


if __name__ == '__main__':
    main()
