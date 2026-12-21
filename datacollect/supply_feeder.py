"""Low-water refill for the existing native collection queue. No separate business ledger."""
import csv
import json
import multiprocessing
import os
import re
import signal
import time
from collections import Counter, deque
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from concurrent.futures.process import BrokenProcessPool
from contextlib import nullcontext
from pathlib import Path
from threading import Event, Lock
from urllib.parse import urlencode

from . import http_client, search_plan
from .discovery import HINTS, LANGUAGES, _archive_url, _auto_transport, _manifest_row, _write_report, apply_batch_transport, discover
from .pipeline import FIELDS, manifest, register_manifest


PROHIBITED = re.compile(
    r'(?:^|[-_./ ])(?:sqlmap|malware|exploit(?:s|db)?|ransomware|keylogger|botnet|shellcode|'
    r'backdoor|trojan|metasploit|cryptominer|remote-access-trojan|penetration-testing)(?:$|[-_./ ])', re.I)


def identity(row):
    channel = row['channel']
    project = row['project'].casefold().removesuffix('.git')
    if channel == 'GitHub' and project == 'facebook/react':
        project = 'react/react'
    return channel, project, row['native_key']


def history_keys(paths):
    """History is about native objects, including failed attempts, regardless of revision."""
    keys = set()
    for path in map(Path, paths):
        path = path / 'manifest.csv' if path.is_dir() else path
        with path.open(encoding='utf-8-sig', newline='') as stream:
            rows = csv.DictReader(stream)
            if not {'channel', 'project', 'native_key'} <= set(rows.fieldnames or ()):
                raise ValueError(f'Expected channel,project,native_key in {path}')
            for row in rows:
                if row['channel'] in ('GitHub', 'RFC Editor'):
                    if not row['project'] or not row['native_key']:
                        raise ValueError(f'Incomplete historical key in {path}:{rows.line_num}')
                    keys.add(identity(row))
    return keys


def inventory(directory, excluded, errors, *, min_bytes=100000, report=None):
    """Read pinned discovery outputs, retaining native source and licence paths."""
    directory = Path(directory)
    if report is None:
        report = json.loads((directory / 'discovery.json').read_bytes())
    projects = {p['project']: p for p in report['projects'] if p['status'] == 'complete'
                and not (p.get('origin') in ('search', 'catalog') and NON_ENGINEERING.search(p['project']))}
    rows = directory / 'eligible.jsonl'
    with (rows if rows.exists() else directory / 'objects.jsonl').open('rb') as stream:
        for line, raw in enumerate(stream, 1):
            try:
                obj = json.loads(raw)
                if (obj['reason'] != 'limit' or obj.get('channel', 'GitHub') != 'GitHub'
                        or obj['flags'] or obj['expected_bytes'] < min_bytes):
                    continue
                project = projects.get(obj['project'])
                if not project:
                    continue
                # Check the identity before building URLs for thousands of already registered files.
                key = identity(dict(obj, channel='GitHub'))
                if key in excluded:
                    continue
                if (obj.get('band') not in ('main', 'small', 'large') or type(obj['expected_bytes']) is not int
                        or not obj.get('primary_language') or not project.get('domain')
                        or not re.fullmatch('[0-9a-f]{40}', project['commit'])):
                    raise ValueError('Invalid inventory band, size, language, domain or commit')
                if PROHIBITED.search(obj['project'] + '/' + obj['native_key']):
                    errors.append(dict(source=obj['project'], line=line, reason='prohibited_source_or_path'))
                    continue
                # Apply new discovery hints even to previously inventoried rows with no flags.
                path = obj['native_key'].lower()
                if HINTS['static_asset'].search(path) or HINTS['generated'].search(path):
                    continue
                row = _manifest_row(dict(project, transport='raw'), obj)
                excluded.add(key)
                yield row, dict(obj, commit=project['commit'], channel='GitHub', reason='selected',
                                tree_source=project.get('tree_source'), blob_bytes=project.get('blob_bytes'),
                                spdx=project.get('spdx', ''))
            except (KeyError, TypeError, ValueError) as exc:
                errors.append(dict(source=str(directory), line=line, reason=str(exc)[:300]))


def rank_key(candidate, yields):
    row, obj = candidate
    rate = yields.get(identity(row)[1], 0)
    return (obj['band'] != 'main', -rate, -int(row['expected_bytes']), identity(row))


def schedule(targets, rates, outstanding, batch_size, max_per_project, max_raw_per_project, *,
             archives=(), deferred=None):
    """Limit total stock separately from raw registrations in this turn. Rotate by project."""
    groups, scopes = {}, {}
    for row, obj in sorted(targets, key=lambda item: rank_key(item, rates)):
        key = identity(row)[1]
        scope = (row['project'], obj['commit'], obj.get('tree_source'), obj.get('blob_bytes'),
                 bool(obj.get('archive_unavailable')))
        bucket = groups.setdefault(key, [])
        if ((max_per_project is None or len(bucket) < max_per_project - outstanding[key])
                and scopes.setdefault(key, scope) == scope):
            bucket.append((row, obj))

    def capacity(key, bucket):
        if not bucket:
            return 0
        size = sum(int(row['expected_bytes']) for row, _ in bucket)
        if _auto_transport(bucket[0][1], len(bucket), size) == 'archive':
            # Do not rescan the same archive while a previous bundle is still in flight.
            url = _archive_url(bucket[0][0]['project'], bucket[0][1]['commit'])
            return 0 if url in archives else len(bucket)
        # Consumption is independently round-robin (Store.claim_batch). Pending raw
        # tasks occupy stock but do not consume the next registration turn.
        return min(len(bucket), max_raw_per_project)

    available = {key: capacity(key, group) for key, group in groups.items()}
    turns = deque(sorted((key for key in groups if available[key]), key=outstanding.__getitem__))
    chosen, counts = [], Counter()
    while turns and len(chosen) < batch_size:
        key = turns.popleft()
        chosen.append((key, counts[key]))
        counts[key] += 1
        if counts[key] < available[key]:
            turns.append(key)
    # A short final slice may no longer justify an archive. Recheck the raw cap.
    limits = {key: capacity(key, groups[key][:n]) for key, n in counts.items()}
    selected = [groups[key][i] for key, i in chosen if i < limits[key]]
    if deferred is not None:
        totals = Counter(identity(row)[1] for row, _ in targets)
        causes = Counter()
        for key, total in totals.items():
            stock = total if max_per_project is None else min(total, max(0, max_per_project - outstanding[key]))
            causes['stock_limit'] += total - stock
            causes['other_scope'] += stock - len(groups[key])
            causes['archive_inflight' if not available[key] else 'raw_turn'] += len(groups[key]) - available[key]
            causes['batch_limit'] += available[key] - limits.get(key, 0)
        deferred.update({k: v for k, v in causes.items() if v})
    return selected


def write_targets(directory, targets):
    """Record exactly one fixed registration scope, readable by daily_status.py."""
    apply_batch_transport(targets)
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=False)
    projects = {}
    with (directory / 'manifest.csv').open('w', newline='', encoding='utf-8') as stream, \
            (directory / 'objects.jsonl').open('w', encoding='utf-8') as objects:
        writer = csv.DictWriter(stream, fieldnames=FIELDS)
        writer.writeheader()
        for row, obj in targets:
            writer.writerow(row)
            objects.write(json.dumps(obj, ensure_ascii=False) + '\n')
            project = projects.setdefault(row['project'], dict(project=row['project'], channel=row['channel'],
                commit=obj['commit'], domain=row['domain'], status='complete', blobs=0, selected=0))
            project['blobs'] += 1
            project['selected'] += 1
    manifest(directory / 'manifest.csv')
    api_archives = sorted({row['url'].split('#', 1)[0] for row, obj in targets
                           if obj.get('tree_source') == 'api' and obj.get('transport') == 'archive'})
    report = dict(projects=list(projects.values()), registered=False, ids=[], register_errors=[], api_archives=api_archives,
                  limits={'scope': 'Scheduled native files only; inventory scans reported separately'})
    _write_report(directory / 'discovery.json', report)
    return report


def ledger(store, domain_rates=None, language_counts=None, outstanding=None, oversized=None, archives=None):
    """Count each long exact body once, independent of pair review, screening or selection."""
    keys, credited = set(), set()
    tried, unique, domain_tried, domain_unique = Counter(), Counter(), Counter(), Counter()
    rows = store.query(
        'SELECT c.item_id,s.channel,s.project,c.native_key,c.attempts,c.text_id,c.domain,c.primary_language,'
        """c.status,t.token_count,CASE WHEN c.status IN ('queued','working')
           AND c.url LIKE 'https://codeload.github.com/%%' THEN SUBSTRING_INDEX(c.url,'#',1) END AS archive_url,
           CASE WHEN (c.attempts>1 OR (c.attempts=1 AND c.status='queued'))
           THEN (SELECT SUBSTRING_INDEX(JSON_UNQUOTE(JSON_EXTRACT(a.reason,'$.previous_url')),'#',1)
                 FROM data_review a WHERE a.item_id=c.item_id AND a.check_name='origin_transport'
                   AND a.result='queued' AND JSON_VALID(a.reason)
                   AND (LOCATE('exceeds the transport bound',a.reason)>0
                        OR LOCATE('Archive root does not match',a.reason)>0)
                 LIMIT 1) END AS oversized FROM data_candidate c
           JOIN data_source_registry s ON s.source_id=c.source_id """
        'LEFT JOIN data_text t ON t.text_id=c.text_id ORDER BY c.item_id')
    for row in rows:
        key = identity(row)
        keys.add(key)
        if outstanding is not None and row.get('status') in ('queued', 'working'):
            outstanding[key[1]] += 1
        if archives is not None and row.get('archive_url'):
            archives.add(row['archive_url'])
        if oversized is not None and row.get('oversized'):
            oversized.add(row['oversized'])
        if not row['attempts']:
            continue
        domain = row.get('domain')
        tried[key[1]] += 1
        domain_tried[domain] += 1
        text = row['text_id']
        if not text or text in credited or (row.get('token_count') or 0) < 32768:
            continue
        credited.add(text)
        unique[key[1]] += 1
        domain_unique[domain] += 1
        if language_counts is not None and row.get('primary_language'):
            language_counts[row['primary_language']] += 1
    if domain_rates is not None:
        domain_rates.update({d: domain_unique[d] / n for d, n in domain_tried.items() if d})
    return keys, {p: unique[p] / n for p, n in tried.items()}


NON_ENGINEERING = re.compile(
    r'(?:^|[-_./ ])(?:awesome|cheat[-_ ]?sheets?|tutorials?|bootcamp|interviews?|courses?|exercises?|'
    r'lessons?|learning|books?|roadmaps?|examples?|\d+[-_ ]?days|leetcode|homeworks?|coursework|'
    r'textbooks?|problem[-_ ]?sets?|(?:concepts?|problems?|assignments?)[-_. ]+(?:answers?|solutions?))'
    r'(?:$|[-_./ ])', re.I)


# Discovery hints affect scheduling only. Per-file evidence remains mandatory.
PREFERRED = {'MIT', 'APACHE-2.0', 'BSD-2-CLAUSE', 'BSD-3-CLAUSE', 'ISC', 'ZLIB', 'BSL-1.0'}


def license_priority(row):
    spdx = (row.get('spdx') or '').strip().upper()
    if spdx in PREFERRED:
        return 0
    return 2 if spdx.startswith(('GPL-', 'LGPL-', 'AGPL-')) else 1


def search_page(request):
    query = urlencode(dict(q=f'{request.query} is:public archived:false fork:false', sort='stars', order='desc',
                           per_page=search_plan.PAGE_SIZE, page=request.page))
    result = json.loads(http_client.get_bytes('https://api.github.com/search/repositories?' + query))
    if not isinstance(result, dict) or not isinstance(result.get('items'), list) or result.get('incomplete_results'):
        raise ValueError('Incomplete GitHub search response')
    projects = []
    for item in result['items']:
        if not isinstance(item, dict) or not isinstance(item.get('full_name'), str):
            continue
        name = item['full_name']
        topics = ' '.join(item.get('topics') or [])
        if (item.get('language') and item['language'] not in LANGUAGES.values()
                or PROHIBITED.search(name + ' ' + topics) or NON_ENGINEERING.search(name)
                or NON_ENGINEERING.search(topics)
                or any(item.get(k) for k in ('fork', 'archived', 'private', 'disabled', 'mirror_url'))):
            continue
        projects.append(dict(project=name, domain=request.domain, language=item.get('language') or '',
                             spdx=(item.get('license') or {}).get('spdx_id') or ''))
    # Page boundaries use the upstream item count before filtering.
    more = (len(result['items']) == search_plan.PAGE_SIZE and
            result.get('total_count', float('inf')) > request.page * search_plan.PAGE_SIZE)
    return search_plan.Page(projects, more)


def _refill_search(state, pool, relevant, errors, scans, diagnostics):
    now = time.time()
    request = scans.search_request if scans and scans.search else search_plan.next_request(state, now)
    if request is None:
        diagnostics['search_exhausted'] = True
        return
    diagnostics.update(search_query=request.query, search_page=request.page)
    try:
        page = scans.page(request) if scans else search_page(request)
        if page is None:
            return
        previous = len(pool)
        for row in page.projects:
            if relevant(row):
                current = pool.setdefault(row['project'].casefold(), row)
                current.update({k: row[k] for k in ('spdx', 'language') if row.get(k)})
        added = len(pool) - previous
        search_plan.completed(state, request, page.more, added, time.time())
        diagnostics.update(search_new=added, search_returned=len(page.projects))
    except (OSError, ValueError, KeyError, TypeError) as exc:
        search_plan.failed(state, request, exc, time.time())
        errors.append(dict(source='github_search', reason=str(exc)[:300], retry_at=state['retry_at']))


def new_projects(output, seeds, excluded, count, search, errors, *, continuous=False, domain_rates=None,
                 diagnostics=None, catalog=(), language_counts=None, scans=None):
    """Persist unscanned search hits and cooldown across polling cycles and restarts."""
    path = output / 'search.json'
    state = dict(cursor=0, pending=[], retry_at=0)
    if search and path.exists():
        try:
            state = json.loads(path.read_bytes())
            search_plan.validate(state)
        except (OSError, ValueError, TypeError, KeyError) as exc:
            # Preserve the caller's pending search leads for diagnosis. Other inputs can still run.
            search = False
            errors.append(dict(source=str(path), reason=str(exc)[:300]))
            if diagnostics is not None:
                diagnostics['search_unavailable'] = True
    def unused(row):
        p = row.get('project', '')
        return (isinstance(p, str) and re.fullmatch(r'[a-zA-Z0-9_-][a-zA-Z0-9_.-]*/[a-zA-Z0-9_.-]+', p)
                and p.split('/')[1] not in ('.', '..')
                and not PROHIBITED.search(p)
                and identity(dict(channel='GitHub', project=p, native_key=''))[1] not in excluded)
    curated = []
    if seeds:
        try:
            with Path(seeds).open(encoding='utf-8-sig', newline='') as stream:
                curated = [r for r in csv.DictReader(stream) if unused(r)]
        except (OSError, UnicodeError, csv.Error) as exc:
            errors.append(dict(source=str(seeds), reason=str(exc)[:300]))
    curated = list({r['project'].casefold(): r for r in curated}.values())
    if diagnostics is not None:
        diagnostics['unused_seeds'] = len(curated)
    def relevant(row):
        return unused(row) and not NON_ENGINEERING.search(row['project'])

    pool = {r['project'].casefold(): r for r in state['pending'] if relevant(r)} if search else {}
    reserve = max(24, 3 * count) if continuous else count
    if search:
        stats = diagnostics if diagnostics is not None else {}
        if ((scans and scans.search) or
                (len(pool) < 4 * reserve and sum(license_priority(r) < 2 for r in pool.values()) < reserve
                 and time.time() >= state['retry_at'])):
            _refill_search(state, pool, relevant, errors, scans, stats)
        state['pending'] = list(pool.values())
        _write_report(path, state)
        stats.update(search_pending=len(pool), search_cursor=state['cursor'], search_retry_at=state['retry_at'],
                     search_empty_pages=state.get('empty_pages', 0),
                     search_ranges=len(search_plan.RANGES),
                     search_cooling=sum(p.get('retry_at', 0) > time.time() for p in state.get('ranges', {}).values()))
    # Keep source hints even when a repository occurs on more than one list.
    # In-flight search hits must stay in search.json until their directory is published.
    active = {identity(dict(project=p, channel='GitHub', native_key=''))[1] for p in scans.jobs} if scans else set()
    available = {}
    for source, group in [('seed', curated), ('catalog', catalog), ('search', pool.values())]:
        for row in group:
            if source == 'catalog' and not relevant(row):
                continue
            key = identity(dict(channel='GitHub', project=row['project'], native_key=''))[1]
            if key in active:
                continue
            entry = available.setdefault(key, dict(row, origin=source))
            for field in ('spdx', 'language'):
                if row.get(field):
                    entry[field] = row[field]
    if diagnostics is not None:
        sources = Counter(r.get('catalog_source', 'catalog') for r in available.values() if r['origin']=='catalog')
        diagnostics['catalog_pending'] = sum(sources.values())
        diagnostics['catalog_sources'] = dict(sources)
        diagnostics['copyleft_last'] = sum(license_priority(r)==2 for r in available.values())
    # Soft quotas spread a round across domains and known languages. Reuse free places.
    selected, domains, languages = [], Counter(), Counter()
    lanes = ('seed', 'search', 'catalog', 'search')
    start = scans.lane if scans else 0
    for index in range(min(count, len(available))):
        lane = lanes[(start + index) % len(lanes)] if continuous else 'search'
        def priority(row):
            lang, domain = row.get('language'), row.get('domain')
            return (license_priority(row), domains[domain], languages[lang] if lang else 0,
                    row['origin'] != lane, (language_counts or {}).get(lang, 0),
                    -(domain_rates or {}).get(domain, 0))
        key = min(available, key=lambda k: priority(available[k]))
        row = available.pop(key)
        domains[row.get('domain')] += 1
        languages[row.get('language')] += 1
        selected.append(row)
    if scans:
        scans.lane = (start + len(selected)) % len(lanes)
    return selected


def scan(output, project, tree_source, errors, *, stop=None, timing=None):
    """One upstream per scan. A rate-limited tree can use its own public pinned archive."""
    folder = output / 'inventory' / project['project'].casefold()
    folder.mkdir(parents=True, exist_ok=True)
    report_path = folder / 'discovery.json'
    attempts = json.loads(report_path.read_bytes()).get('scan_attempts', 0) if report_path.is_file() else 0
    seeds = folder / 'project.csv'
    if not seeds.exists():
        with seeds.open('w', encoding='utf-8', newline='') as stream:
            writer = csv.DictWriter(stream, fieldnames=['project', 'domain', 'commit'], extrasaction='ignore')
            writer.writeheader()
            writer.writerow(project)
    sources = ['api', 'archive'] if tree_source == 'auto' else [tree_source]
    if tree_source == 'auto' and http_client.github_wait('core') > http_client.MAX_WAIT:
        sources = ['archive']
    report = None
    for source in sources:
        # API workers may both need archive fallback. Keep archive scans serial.
        waiting = time.monotonic() if source == 'archive' and timing is not None else None
        with _archive_scan if source == 'archive' else nullcontext():
            if waiting is not None:
                timing['archive_wait_s'] = round(time.monotonic() - waiting, 3)
            if stop and stop.is_set():
                break
            if timing is not None:
                timing['tree_source'] = source
            report = discover(seeds, folder, tree_source=source, transport='raw',
                              limits=dict(main=0, small=0, large=0))
        stats = report['projects'][0]
        if timing is not None:
            timing['tree_source'] = stats.get('tree_source', source)
        for field in ('spdx', 'language', 'origin', 'catalog_source'):
            if project.get(field):
                stats[field] = project[field]
        if stats['status'] == 'complete':
            _write_report(report_path, report)
            # Only these rows can supply later refills. Do not reread an entire tree each minute.
            temporary = folder / 'eligible.partial'
            with (folder / 'objects.jsonl').open(encoding='utf-8') as inp, temporary.open('w', encoding='utf-8') as out:
                for line in inp:
                    obj = json.loads(line)
                    if obj['reason'] == 'limit' and not obj['flags']:
                        out.write(line)
            temporary.replace(folder / 'eligible.jsonl')
            return folder
        errors.append(dict(source=stats['project'], tree_source=source, reason=stats['reason'],
                           requests=stats['requests'], bytes_in=stats['bytes_in']))
        if not stats.get('commit') or 'HTTP 301' in stats['reason']:
            break
    if report is None:
        return None
    # Keep failed pins and inputs. Make at most two additional attempts, spaced out.
    if _requires_tree_api(project):
        report['projects'][0]['requires_tree_api'] = True
    if stop and stop.is_set():
        report.update(scan_attempts=attempts, retry_at=time.time())
    else:
        report.update(scan_attempts=attempts+1, retry_at=time.time()+1800*(attempts+1))
    _write_report(report_path, report)
    return None


def _requires_tree_api(project):
    """A retry of the same pinned export cannot change its root or fit the same byte limit."""
    return project.get('requires_tree_api', False) or (
            project.get('tree_source') == 'archive' and project.get('status') == 'error'
            and ('exceeds the transport bound' in project.get('reason', '')
                 or 'Archive root differs from pinned repository' in project.get('reason', '')))


_archive_scan = Lock()
_process_stop = None


def _start_scanner(stop, archive_lock, counters):
    # The coordinator handles terminal interrupts and signals the pool at shutdown.
    global _archive_scan, _process_stop
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    _archive_scan, _process_stop = archive_lock, stop
    http_client.discovery_worker(stop, counters)


def _inspect(output, row, tree_source, stop):
    if stop is None:
        stop = _process_stop
    if stop and stop.is_set():
        return None
    errors, timing = [], dict(project=row['project'], tree_source=None)
    if _process_stop is not None:
        timing['pid'] = os.getpid()
    started, before = time.monotonic(), http_client.stats(local=True)
    try:
        folder = scan(output, row, 'api' if _requires_tree_api(row) else tree_source, errors,
                      stop=stop, timing=timing)
    except (OSError, ValueError, KeyError, TypeError) as exc:
        errors.append(dict(source=row['project'], reason=str(exc)[:300]))
        folder = None
    # Include pinning, retries and archive fallback, excluding time queued for a thread.
    timing.update(seconds=round(time.monotonic() - started, 3),
                  **{k: v - before[k] for k, v in http_client.stats(local=True).items()})
    return row, folder, errors, timing


def _record_scan(event, result):
    if not result:
        return
    row, folder, errors, timing = result
    event['scanned'].append(row['project'])
    event.setdefault('scan_timings', []).append(timing)
    event['errors'].extend(errors)
    if folder:
        event['completed_projects'] = event.get('completed_projects', 0) + 1
    return folder


class RollingScans:
    """Keep bounded directory reads alive across polls. Only the caller touches MySQL and search.json."""

    def __init__(self, workers, stop, *, processes=False):
        self.stop = stop
        self.processes = processes
        if processes:
            if not os.getenv('DATACOLLECT_HTTP_PACE_DIR'):
                raise ValueError('Process scans require a shared DATACOLLECT_HTTP_PACE_DIR')
            # Spawn without inheriting MySQL sockets or the coordinator's writer lock.
            ctx = multiprocessing.get_context('spawn')
            self.child_stop = ctx.Event()
            self.counters = ctx.Array('Q', 2)
            self.pool = ProcessPoolExecutor(max_workers=workers, mp_context=ctx, initializer=_start_scanner,
                                            initargs=(self.child_stop, ctx.Lock(), self.counters))
            # Keep search errors (HTTP headers and retries) local to the cursor owner.
            self.search_pool = ThreadPoolExecutor(max_workers=1, initializer=http_client.discovery_worker,
                                                  initargs=(stop,))
        else:
            self.pool = ThreadPoolExecutor(max_workers=workers, initializer=http_client.discovery_worker,
                                           initargs=(stop,))
            self.search_pool = self.pool
        self.jobs = {}
        self.lane = 0
        self.search = None
        self.search_request = None
        self.wake = Event()
        self.before = http_client.stats()

    def _submit(self, fn, *args, pool=None):
        future = (pool or self.pool).submit(fn, *args)
        future.add_done_callback(lambda _: self.wake.set())
        return future

    def page(self, request):
        if self.search is None:
            self.search_request = request
            self.search = self._submit(search_page, request, pool=self.search_pool)
        if self.search.done():
            future, self.search = self.search, None
            return future.result()

    def launch(self, output, projects, tree_source, event):
        event['submitted'] = []
        for row in projects:
            name = row['project'].casefold()
            if self.stop.is_set() or name in self.jobs:
                continue
            self.jobs[name] = self._submit(_inspect, output, row, tree_source, None if self.processes else self.stop)
            event['submitted'].append(row['project'])

    def collect(self, event, *, closing=False):
        self.wake.clear()
        for name, future in list(self.jobs.items()):
            if future.done():
                if not future.cancelled():
                    try:
                        _record_scan(event, future.result())
                    except BrokenProcessPool:
                        if not closing:
                            raise
                        event['errors'].append(dict(source=name, reason='Scan process exited unexpectedly'))
                    except Exception as exc:
                        event['errors'].append(dict(source=name, reason=f'{type(exc).__name__}: {exc}'[:300]))
                del self.jobs[name]

    def measure(self, event):
        # Include transfers while the coordinator slept or the ready queue was full.
        now = http_client.stats()
        if self.processes:
            requests, received = self.counters[:]
            now['requests'] += requests
            now['bytes_in'] += received
            event['scan_mode'] = 'process'
        event['network'] = {k: v - self.before[k] for k, v in now.items()}
        self.before = now
        event['scanning'] = sorted(self.jobs)
        event['search_inflight'] = self.search is not None and not self.search.done()

    def wait(self, seconds):
        deadline = time.monotonic() + seconds
        while not self.stop.is_set() and not self.wake.is_set():
            left = deadline - time.monotonic()
            if left <= 0:
                break
            self.wake.wait(min(.25, left))

    def close(self, *, broken=False):
        if self.processes:
            # A forcibly killed worker can leave shared synchronization primitives locked.
            if not broken:
                self.child_stop.set()
            self.search_pool.shutdown(wait=True, cancel_futures=True)
        self.pool.shutdown(wait=True, cancel_futures=True)
        event = dict(status='stopped', scanned=[], registered=0, errors=[])
        self.collect(event, closing=True)
        if broken:
            event['network_incomplete'] = True
        else:
            self.measure(event)
        return event


def register_batch(store, directory):
    """On interruption, replay the same manifest. Store.register reuses the original ID."""
    path = directory / 'discovery.json'
    report = json.loads(path.read_bytes())
    ids, errors = register_manifest(store, directory / 'manifest.csv', api_archives=report.get('api_archives', ()))
    report.update(registered=True, ids=ids, register_errors=errors)
    _write_report(path, report)
    return dict(batch=directory.name, registered=len(ids), register_errors=errors)


def feed(store, output, *, history=(), inventories=(), seeds=None, search=True, tree_source='auto',
         low_water=100, batch_size=100, project_limit=4, min_bytes=100000, continuous=False, stop=None,
         catalog=(), scan_workers=1, max_per_project=128, max_raw_per_project=12, scans=None,
         unbounded=False):
    """Inspect the live queue, then make at most one finite registration batch."""
    if min(low_water, batch_size, project_limit, min_bytes, scan_workers, max_per_project, max_raw_per_project) < 1:
        raise ValueError('Positive feed limits required')
    if unbounded:
        low_water = max_per_project = None
    output = Path(output)
    output.mkdir(parents=True, exist_ok=True)
    queued = store.query("SELECT COUNT(*) AS n FROM data_candidate WHERE status='queued' AND next_run_at<=NOW(6)")[0]['n']
    event = dict(queued=queued, low_water=low_water, unbounded=unbounded, registered=0, errors=[], scanned=[])
    if scans:
        scans.collect(event)
    if stop and stop.is_set():
        return dict(event, status='stopped')
    batches = output / 'batches'
    prior = sorted((p for p in batches.glob('*') if p.name.isdecimal()), key=lambda p: int(p.name))
    if prior and (prior[-1] / 'discovery.json').is_file():
        if not json.loads((prior[-1] / 'discovery.json').read_bytes())['registered']:
            return dict(event, status='resumed', **register_batch(store, prior[-1]))
    if low_water is not None and queued >= low_water:
        return dict(event, status='stocked')
    domain_rates, language_counts = {}, Counter()
    outstanding, oversized, archives = Counter(), set(), set()
    keys, rates = ledger(store, domain_rates, language_counts, outstanding, oversized, archives)
    keys.update(history_keys([*history, *inventories]))
    known = {p for channel, p, _ in keys if channel == 'GitHub'}
    targets = []

    def add(folder, report=None):
        try:
            for row, obj in inventory(folder, keys, event['errors'], min_bytes=min_bytes, report=report):
                if _archive_url(row['project'], obj['commit']) in oversized:
                    obj['archive_unavailable'] = True
                targets.append((row, obj))
        except (OSError, ValueError, KeyError, TypeError) as exc:
            event['errors'].append(dict(source=str(folder), reason=str(exc)[:300]))

    before = http_client.stats()
    for folder in inventories:
        add(folder)
    retry = []
    active = scans.jobs if scans else {}
    for report in sorted((output / 'inventory').glob('*/*/discovery.json')):
        folder = report.parent
        name = f'{folder.parent.name}/{folder.name}'
        if name in active:  # Its files may be between atomic publishes. Read after collect().
            continue
        known.add(identity(dict(project=name, channel='GitHub', native_key=''))[1])
        try:
            saved = json.loads(report.read_bytes())
            saved_project = saved['projects'][0]
            if not isinstance(saved_project['project'], str):
                raise ValueError('Invalid inventory project')
            if saved_project['status'] in ('truncated', 'duplicate'):
                continue
            if saved_project['status'] not in ('complete', 'error'):
                raise ValueError('Invalid inventory status')
        except (OSError, ValueError, KeyError, IndexError, TypeError) as exc:
            event['errors'].append(dict(source=str(report), reason=str(exc)[:300]))
            continue
        if (PROHIBITED.search(saved_project['project']) or
                (saved_project.get('origin') in ('search', 'catalog') and NON_ENGINEERING.search(saved_project['project']))):
            event['excluded_projects'] = event.get('excluded_projects', 0) + 1
            continue
        if (saved.get('scan_attempts', 3) < 3 and saved.get('retry_at', float('inf')) <= time.time()
                and saved['projects'][0]['status'] == 'error'):
            failed = saved['projects'][0]
            if _requires_tree_api(failed) and (tree_source == 'archive' or http_client.github_wait('core') > 1):
                event['deferred_to_api'] = event.get('deferred_to_api', 0) + 1
            else:
                retry.append(failed)
        if saved['projects'][0]['status'] == 'complete':
            add(folder, saved)

    def choose():
        event['deferred_by_reason'] = {}
        return schedule(targets, rates, outstanding, batch_size, max_per_project, max_raw_per_project,
                        archives=archives, deferred=event['deferred_by_reason'])

    # Submit only into free slots. Never wait for discovery before releasing local stock.
    room = project_limit - len(active)
    chosen = choose()
    # A ready batch that covers the shortage needs no new requests. Recheck MySQL
    # after registration, since another worker may drain it or a row may fail.
    need_more = len(chosen) < batch_size and (not scans or low_water is None or queued + len(chosen) < low_water)
    if room > 0 and need_more and not (stop and stop.is_set()):
        event['discovery'] = dict(tree_wait_seconds=round(http_client.github_wait('core'), 1))
        projects = retry[:1]
        if len(projects) < room:
            projects.extend(new_projects(output, seeds, known, room-len(projects), search, event['errors'],
                                         continuous=continuous, domain_rates=domain_rates,
                                         diagnostics=event['discovery'], catalog=catalog,
                                         language_counts=language_counts, scans=scans))
        # One coordinator owns the cursor, history and registration. Scans have disjoint directories.
        # Keep archive fallback serial during a long API cooldown.
        workers = min(scan_workers, len(projects)) or 1
        if tree_source == 'archive' or (tree_source == 'auto' and http_client.github_wait('core') > http_client.MAX_WAIT):
            workers = 1
        if scans:
            event['scan_workers'] = scan_workers
            scans.launch(output, projects, tree_source, event)
        else:
            # Bounded --once retains a single ordered, complete manifest.
            event['scan_workers'] = workers
            def inspect_project(row):
                return _inspect(output, row, tree_source, stop)

            def consume(results):
                for result in results:
                    folder = _record_scan(event, result)
                    if folder:
                        add(folder)
            if workers == 1:
                consume(map(inspect_project, projects))
            else:
                with ThreadPoolExecutor(max_workers=workers) as executor:
                    consume(executor.map(inspect_project, projects))
            if projects:
                chosen = choose()
    event['network'] = {k: v - before[k] for k, v in http_client.stats().items()}
    event['available'] = len(targets)
    if stop and stop.is_set():
        return dict(event, status='stopped')
    if not targets:
        if scans and (scans.jobs or scans.search):
            event['idle_reason'] = 'scanning'
        elif event['scanned']:
            event['idle_reason'] = 'no_new_files'
        elif event.get('discovery', {}).get('search_retry_at', 0) > time.time():
            event['idle_reason'] = 'search_wait'
        else:
            event['idle_reason'] = 'no_new_projects'
        return dict(event, status='empty')
    event['project_limits'] = dict(total=max_per_project, raw=max_raw_per_project)
    event['deferred_files'] = len(targets) - len(chosen)
    if not chosen:
        return dict(event, status='empty', idle_reason='project_capacity')
    event['project_counts'] = dict(Counter(identity(row)[1] for row, _ in chosen))
    event['source_unique_rates'] = {p: rates.get(p) for p in sorted({identity(row)[1] for row, _ in chosen})}
    number = max((int(p.name) for p in prior), default=0) + 1
    directory = batches / f'{number:06d}'
    write_targets(directory, chosen)
    event['transports'] = dict(Counter(o['transport'] for _, o in chosen))
    return dict(event, status='registered', **register_batch(store, directory))
