"""Discover, verify and register repositories for downstream collection.

GH Archive supplies repository-name hints only. Historical merged-PR counts are
sorting metadata; PR discovery and pagination belong to collection, never this
ordinary miner. Legacy CLI flags and existing state files remain readable.
"""
import argparse
from collections import Counter, defaultdict, deque
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor, as_completed, wait, FIRST_COMPLETED
from concurrent.futures.process import BrokenProcessPool
from copy import deepcopy
from contextlib import closing
import csv
from datetime import date, datetime, timedelta, timezone
import fcntl
from itertools import islice
import json
import multiprocessing
import os
from pathlib import Path
import re
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datacollect import github_auth, http_client, repo_origin
from datacollect.gharchive import read_hour
from datacollect.github_native import FIELDS, REPO_BATCH, candidate, graphql, public_project
from datacollect.http_client import HostDeferred, get_bytes
from datacollect.pipeline import register_rows
from datacollect.repository_licenses import ALLOWED_SPDX, canonical_spdx, evaluate_spdx, license_hint
from datacollect.search_plan import NON_ENGINEERING, PROHIBITED
from datacollect.store import Store
from scripts.catalog_projects import ASSETS
from scripts.import_repo_volume import merged_count, record_count, record_facts, save_repo_volumes
from scripts.discover_gharchive import archive_scope, save as save_archive

ROOT = Path(__file__).resolve().parents[1]
RESTRICTED_LIC_TERMS = (
    'business source', 'server side public', 'elastic license',
    'commons clause', 'functional source',
)
_REPO_EVIDENCE_FIELDS = (
    'id', 'nameWithOwner', 'owner', 'isPrivate', 'isFork', 'isMirror', 'isArchived',
    'description', 'licenseInfo', 'defaultBranchRef', 'repositoryTopics', 'languages',
)
SCREEN_REPO_FIELDS = (
    'id nameWithOwner owner{__typename} isPrivate isFork isMirror isArchived isDisabled '
    'description licenseInfo{spdxId name} defaultBranchRef{target{... on Commit{oid tree{oid}}}} '
    'repositoryTopics(first:100){nodes{topic{name}}} '
    'languages(first:10,orderBy:{field:SIZE,direction:DESC}){totalCount totalSize edges{size node{name}} pageInfo{hasNextPage}} '
    'stargazerCount diskUsage primaryLanguage{name} pullRequests(states:[MERGED]){totalCount}'
)
# Known GitHub Events API schema transition where `merged` was stripped -> 0 PRs.
GHARCHIVE_SKIP_RANGES = (
    (date(2025, 10, 8), date(2025, 11, 30)),
)
GHARCHIVE_SPARSE_PR_THRESHOLD = 100_000
GHARCHIVE_SPARSE_JUMP_DAYS = 28
GHARCHIVE_REFILL_TARGET_REPOS = 40_000

# Speedup B: GraphQL permissive-license adaptive-slice repository search.
SEARCH_REPO_FIELDS = (
    'id nameWithOwner owner{__typename} isPrivate isFork isMirror isArchived isDisabled '
    'description licenseInfo{spdxId name} defaultBranchRef{target{... on Commit{oid tree{oid}}}} '
    'repositoryTopics(first:20){nodes{topic{name}}} '
    'languages(first:10,orderBy:{field:SIZE,direction:DESC}){totalCount totalSize edges{size node{name}} pageInfo{hasNextPage}} '
    'stargazerCount diskUsage primaryLanguage{name} pullRequests(states:[MERGED]){totalCount}'
)
SEARCH_LICENSES = (
    'mit', 'apache-2.0', 'bsd-3-clause', 'bsd-2-clause', 'isc',
    'mpl-2.0', 'unlicense', '0bsd', 'zlib', 'cc0-1.0',
)
SEARCH_LICENSE_WINDOW_DAYS = {
    'mit': 14,
    'apache-2.0': 30,
    'bsd-3-clause': 90,
    'bsd-2-clause': 120,
    'mpl-2.0': 120,
    'isc': 180,
    'unlicense': 365,
    '0bsd': 365,
    'zlib': 365,
    'cc0-1.0': 365,
}
LEGACY_SEARCH_TIERS = (
    ('stars:>=20', 500),
    ('stars:10..19', 500),
    ('stars:5..9', 500),
    ('stars:2..4', 500),
    ('stars:1..1', 500),
)
SEARCH_TIERS = (('stars:>=100000', 0), ('stars:50000..99999', 0),
                ('stars:10000..49999', 0), ('stars:1000..9999', 0), ('stars:0..999', 0))
SEARCH_SPLIT_THRESHOLD = 950
SEARCH_MAX_PER_SLICE = 1000
SEARCH_MIN_DATE = date(2008, 1, 1)
SEARCH_SIZE_SUBBANDS = ('0..499', '500..1999', '2000..9999', '>=10000')


def parse_shard_ids(raw):
    vals = [int(x) for x in raw.split(',') if x.strip()]
    if not vals or any(x < 1 or x > 65535 for x in vals):
        raise ValueError('--shard-ids must be comma-separated integers in 1..65535')
    return tuple(vals)


def atomic_write_json(path, payload):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f'.{path.name}.{os.getpid()}')
    tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding='utf-8')
    tmp.replace(path)


_LOG_LOCK = threading.Lock()


def append_jsonl(path, payload):
    if isinstance(path, list):
        path.append(payload)
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    line = json.dumps(payload, ensure_ascii=False) + '\n'
    with _LOG_LOCK:
        with path.open('a', encoding='utf-8') as f:
            f.write(line)


def sleep_interruptible(seconds, stop_flag):
    deadline = time.monotonic() + max(0.0, seconds)
    while not stop_flag['stop']:
        rem = deadline - time.monotonic()
        if rem <= 0:
            break
        time.sleep(min(2.0, rem))


def retry_network(fn, stop_flag, *, attempts=3, base_delay=4.0, label='network', log_path=None):
    """Retry transient SSL / socket / URLError failures without retrying HostDeferred."""
    last_exc = None
    for idx in range(attempts):
        if stop_flag['stop']:
            raise KeyboardInterrupt('stopped')
        try:
            return fn()
        except HostDeferred:
            raise
        except Exception as exc:
            last_exc = exc
            if idx + 1 >= attempts:
                raise
            delay = base_delay * (2 ** idx)
            if log_path is not None:
                append_jsonl(log_path, dict(
                    at=time.time(), event='transient_retry', label=label,
                    attempt=idx + 1, sleep_s=delay,
                    error=f'{type(exc).__name__}: {str(exc)[:220]}',
                ))
            sleep_interruptible(delay, stop_flag)
    raise last_exc


def graphql_quota(stop_flag, log_path=None, *, quota_floor=0, probe_single=False):
    """Read shared quota; archive screening may probe an unknown single credential."""
    if stop_flag['stop']:
        raise KeyboardInterrupt('stopped')
    try:
        single = (bool(os.getenv('DATACOLLECT_GITHUB_TOKEN', '').strip())
                  and not os.getenv('DATACOLLECT_GITHUB_TOKENS_FILE', '').strip())
        if probe_single and single:
            # Archive screening keeps its ordinary transport. Carry its latest
            # in-process GraphQL observation into the same shared quota state.
            observed = http_client.graphql_quota()
            reset = observed.get('resetAt')
            try:
                reset_at = datetime.fromisoformat(reset).timestamp() if reset else None
            except (ValueError, TypeError):
                reset_at = None
            if type(observed.get('remaining')) is int and reset_at and reset_at > time.time():
                github_auth.observe_token_state('default', resource='graphql',
                    remaining=observed['remaining'], reset_at=reset_at)
        quota = github_auth.mining_quota(quota_floor=quota_floor)
        if probe_single and single and quota and quota['ready_tokens'] and quota['remaining'] is None:
            raw = retry_network(
                lambda: get_bytes('https://api.github.com/rate_limit'), stop_flag,
                attempts=2, base_delay=2.0, label='rate_limit', log_path=log_path,
            )
            observed = json.loads(raw)['resources']['graphql']
            github_auth.observe_token_state('default', resource='graphql',
                remaining=int(observed['remaining']), reset_at=float(observed['reset']))
            quota = github_auth.mining_quota(quota_floor=quota_floor)
        return quota
    except HostDeferred:
        raise
    except Exception as exc:
        if log_path is not None:
            append_jsonl(log_path, dict(at=time.time(), event='rate_limit_probe_skipped',
                                        error=f'{type(exc).__name__}: {str(exc)[:200]}'))
        return None


def _exclusion_key(record):
    """Cache evidence by ID; name-only historical evidence needs a fresh verdict."""
    reason = record.get('reason')
    if record.get('verdict') != 'exclude' or not reason or reason in ('low_volume', 'zero_merged_prs'):
        return None
    repo_id = record.get('repo_id') or record.get('github_repo_id') or record.get('_repository_id')
    if repo_id:
        return ('repository', repo_id, reason)
    name = str(record.get('project') or record.get('input') or '').lower()
    return ('legacy_name', name, reason) if name else None


def _cached_exclusion(cache, record):
    key = _exclusion_key(record)
    return bool(key and (key in cache or
                ('legacy_name', str(record.get('project') or record.get('input') or '').lower(),
                 record['reason']) in cache))


def load_screened(path, *, verdicts=None, ignore_low_volume=False, identities=False):
    done = set()
    if path.exists():
        with path.open(encoding='utf-8') as f:
            for line in f:
                if not line.strip():
                    continue
                try:
                    rec = json.loads(line)
                except ValueError:
                    continue
                # Only search's exclusion cache rechecks this withdrawn rule on
                # natural encounters. Archive queues retain their old exclusions.
                if ignore_low_volume and rec.get('reason') == 'low_volume':
                    continue
                if verdicts is not None and rec.get('verdict') not in verdicts:
                    continue
                if identities:
                    key = _exclusion_key(rec)
                    if key:
                        done.add(key)
                    continue
                for k in ('input', 'project'):
                    v = rec.get(k)
                    if isinstance(v, str) and v:
                        done.add(v.lower())
    return done


def _registered_exclusion(project, repo_id, exclusions):
    """A known platform ID takes precedence; a reused name never inherits its old exclusion."""
    if repo_id and ('id', repo_id) in (exclusions or {}):
        return exclusions['id', repo_id][1]
    previous = (exclusions or {}).get(('name', str(project or '').lower()))
    if previous and (not repo_id or not previous[0] or previous[0] == repo_id):
        return previous[1]
    return None


def _record_exclusion(record, exclusions):
    repo_id = record.get('_repository_id') or record.get('github_repo_id') or record.get('repo_id')
    return _registered_exclusion(record.get('project'), repo_id, exclusions)


def _explicit_exclusion_record(project, repo_id, reason):
    return dict(input=project, project=project, repo_id=repo_id, verdict='exclude',
                reason='source_explicitly_excluded', exclusion_reason=reason)


def load_registered(*, include_alias=True, registered_ids=None, registered_names=None,
                    excluded_sources=None):
    """Return (all_registered_lower, verified_with_gid_lower, total_sources, cand_summary)."""
    with closing(Store()) as s:
        rows = s.query("SELECT project, github_repo_id, "
                       "JSON_EXTRACT(repo_meta,'$.source_identity.excluded') AS explicitly_excluded, "
                       "JSON_UNQUOTE(JSON_EXTRACT(repo_meta,'$.source_identity.superseded_by')) AS superseded_by, "
                       "JSON_UNQUOTE(JSON_EXTRACT(repo_meta,'$.source_identity.exclusion_reason')) AS exclusion_reason "
                       "FROM data_source_registry")
        excluded = [r for r in rows if r.get('explicitly_excluded') in (True, 1, 'true')]
        if excluded_sources is not None:
            excluded_sources.clear()
            for row in excluded:
                repo_id = row.get('github_repo_id')
                reason = row.get('exclusion_reason') or 'source_explicitly_excluded'
                excluded_sources['name', row['project'].lower()] = (repo_id, reason)
                if repo_id:
                    excluded_sources['id', repo_id] = (repo_id, reason)
            if any(row.get('exclusion_reason') == 'repository_identity_mismatch' for row in excluded):
                excluded_sources.update(repo_origin.identity_exclusions(s))
        if registered_ids is not None:
            registered_ids.clear()
            registered_ids.update(r['github_repo_id'] for r in rows if r['github_repo_id'])
        if registered_names is not None:
            registered_names.clear()
            registered_names.update((r['project'].lower(), r.get('github_repo_id')) for r in rows)
        all_reg = {r['project'].lower() for r in rows}
        verified = {r['project'].lower() for r in rows if r['github_repo_id']
                    and r.get('explicitly_excluded') not in (True, 1, 'true')
                    and r.get('superseded_by') in (None, '', 'null', 'false', '0', False, 0)}
        cands = s.query('SELECT kind, status, COUNT(*) AS n FROM data_candidate GROUP BY kind, status')
        src_n = len(rows)
    if 'react/react' in all_reg:
        all_reg.add('facebook/react')
    if include_alias and 'react/react' in verified:
        verified.add('facebook/react')
    return all_reg, verified, src_n, cands


def load_queue(path):
    items = []
    if path.exists():
        with path.open(encoding='utf-8', newline='') as f:
            for r in csv.DictReader(f):
                p = (r.get('project') or '').strip()
                if p:
                    items.append(dict(project=p, archive_prs=int(r.get('archive_prs') or 0)))
    return items


def save_queue(path, items):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f'.{path.name}.{os.getpid()}')
    with tmp.open('w', newline='', encoding='utf-8') as f:
        w = csv.DictWriter(f, ['project', 'archive_prs'])
        w.writeheader()
        w.writerows(items)
    tmp.replace(path)


def seed_initial_queue(work_dir, queue_path, screened, registered):
    if queue_path.exists():
        return
    raw_pool = work_dir / 'ecosystem-pool-raw.csv'
    if not raw_pool.exists():
        return
    items = []
    seen = set(screened) | set(registered)
    with raw_pool.open(encoding='utf-8', newline='') as f:
        for r in csv.DictReader(f):
            p = (r.get('project') or '').strip()
            if p and p.lower() not in seen:
                seen.add(p.lower())
                items.append(dict(project=p, archive_prs=int(r.get('archive_prs') or 0)))
    save_queue(queue_path, items)


def find_unregistered_compliant(work_dir, screen_path, verified_with_gid):
    """Find kept explicit-ALLOWED_SPDX repos from screen log that lack github_repo_id in DB."""
    missing = []
    seen = set()
    if not screen_path.exists():
        return missing
    with screen_path.open(encoding='utf-8') as f:
        for line in f:
            if not line.strip():
                continue
            try:
                r = json.loads(line)
            except ValueError:
                continue
            if r.get('verdict') != 'keep' or not r.get('project'):
                continue
            spdx = (r.get('spdx') or '').strip()
            reason = str(r.get('reason') or '')
            if not spdx or spdx == 'NOASSERTION' or reason.startswith('catalog:'):
                continue
            if spdx.lower() not in ALLOWED_SPDX:
                continue
            low = r['project'].lower()
            if low not in verified_with_gid and low not in seen:
                seen.add(low)
                missing.append(dict(project=r['project'], input=r.get('input', r['project'])))
    return missing


_ACTIVE_CHILD = {'proc': None}


def _run_discover_subprocess(cmd, env, stop_flag, log_path, label):
    """Run discover_github.py with retry on transient SSL / EOF failures and SIGTERM forwarding."""
    last_out, last_err, last_rc = '', '', 1
    for attempt in range(3):
        if stop_flag['stop']:
            return None, last_rc, last_err
        proc = subprocess.Popen(
            cmd, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            start_new_session=True,
        )
        _ACTIVE_CHILD['proc'] = proc
        try:
            stdout, stderr = proc.communicate()
        finally:
            _ACTIVE_CHILD['proc'] = None
        last_out, last_err, last_rc = stdout, stderr, proc.returncode
        report = None
        for line in reversed(stdout.splitlines()):
            line = line.strip()
            if line.startswith('{') and '"discovered"' in line:
                try:
                    report = json.loads(line)
                    break
                except ValueError:
                    pass
        if report is not None:
            deferred = report.get('deferred')
            if deferred:
                raise HostDeferred('https://api.github.com/graphql', float(deferred.get('retry_after') or 300))
            errs = report.get('errors') or []
            ssl_err = any(
                'SSL' in str(e.get('error', '')) or 'EOF' in str(e.get('error', ''))
                or 'URLError' in str(e.get('error', '')) or 'RemoteDisconnected' in str(e.get('error', ''))
                for e in errs
            )
            if not ssl_err or attempt == 2:
                return report, proc.returncode, stderr
        if stop_flag['stop']:
            return report, proc.returncode, stderr
        # Transient crash/SSL error before report printed -> retry
        if attempt < 2:
            delay = 5.0 * (2 ** attempt)
            append_jsonl(log_path, dict(
                at=time.time(), event='subprocess_retry', label=label,
                attempt=attempt + 1, rc=proc.returncode, sleep_s=delay,
                stderr=(stderr or '')[:300],
            ))
            sleep_interruptible(delay, stop_flag)
    return None, last_rc, last_err


def _fetch_gharchive_hour(hour_key):
    """Spawn-safe worker: fetch and parse one UTC GH Archive hour without touching DB."""
    last_err = None
    for idx in range(3):
        try:
            projects, pulls, counts = read_hour(hour_key, None, lambda _line, _msg: None)
            hints = {p: sorted(nums) for p, nums in pulls.items()}
            for project in projects:
                hints.setdefault(project, [])
            return hour_key, hints, dict(counts), None
        except HostDeferred:
            raise
        except Exception as exc:
            last_err = f'{type(exc).__name__}: {str(exc)[:200]}'
            if idx + 1 < 3:
                time.sleep(3.0 * (2 ** idx))
    return hour_key, None, None, last_err


def _skip_backward(day: date) -> date:
    """Advance `day` backward past any known 0-PR GH Archive skip range."""
    ranges = sorted(GHARCHIVE_SKIP_RANGES, key=lambda r: r[1], reverse=True)
    for skip_start, skip_end in ranges:
        if skip_start <= day <= skip_end:
            day = skip_start - timedelta(days=1)
    return day


def _resolve_backfill_window(end_day: date, days: int) -> tuple[date, date]:
    """Resolve (start_day, end_day) while skipping known 0-PR GH Archive ranges."""
    end_day = _skip_backward(end_day)
    start_day = end_day - timedelta(days=max(1, int(days)) - 1)
    for skip_start, skip_end in sorted(GHARCHIVE_SKIP_RANGES, key=lambda r: r[1], reverse=True):
        if start_day <= skip_end < end_day:
            start_day = skip_end + timedelta(days=1)
            break
    return start_day, end_day


def _select_backfill_repos(new_pr_counts: Counter,
                           target_repos: int = GHARCHIVE_REFILL_TARGET_REPOS) -> list[dict]:
    """Keep multi-PR hints first, then other names up to target_repos."""
    ordered = new_pr_counts.most_common()
    new_repos = [dict(project=p, archive_prs=c) for p, c in ordered if c >= 2]
    if len(new_repos) < target_repos:
        for p, c in ordered:
            if c < 2:
                new_repos.append(dict(project=p, archive_prs=c))
                if len(new_repos) >= target_repos:
                    break
    return new_repos


def backfill_gharchive(work_dir, state_path, days, verified_with_gid, screened, shard_ids,
                       stop_flag, log_path, gharchive_workers=1):
    """Discover new repository names from archive events without registering PRs."""
    state = json.loads(state_path.read_text(encoding='utf-8')) if state_path.exists() else {}
    end_str = state.get('next_end_date', '2026-12-15')
    start_day, end_day = _resolve_backfill_window(date.fromisoformat(end_str), days)
    if start_day < date(2020, 1, 1):
        return [], 0, {}, dict(exhausted=True)

    hour_keys = []
    cur = end_day
    while cur >= start_day:
        for hr in range(23, -1, -1):
            hour_keys.append(f'{cur.isoformat()}-{hr}')
        cur -= timedelta(days=1)

    new_pr_counts = Counter()
    hours_ok, hours_err, total_events, total_prs = 0, 0, 0, 0

    def _consume_hour(hour_key, pulls, counts, err_msg):
        nonlocal hours_ok, hours_err, total_events, total_prs
        if err_msg is not None or pulls is None:
            hours_err += 1
            append_jsonl(log_path, dict(at=time.time(), event='gharchive_hour_error',
                                        hour=hour_key, error=str(err_msg or 'unknown')[:200]))
            return
        hours_ok += 1
        total_events += (counts or {}).get('events', 0)
        total_prs += (counts or {}).get('pr', 0)
        for proj, nums in pulls.items():
            low = proj.lower()
            if low not in verified_with_gid and low not in screened:
                repo_name = proj.split('/', 1)[-1]
                if PROHIBITED.search(repo_name) or NON_ENGINEERING.search(repo_name) or ASSETS.search(repo_name):
                    continue
                new_pr_counts[proj] += len(nums)

    workers = min(max(1, int(gharchive_workers)), 16)
    if workers <= 1 or len(hour_keys) <= 1:
        for hour_key in hour_keys:
            if stop_flag['stop']:
                break
            try:
                projects, pulls, counts = retry_network(
                    lambda hk=hour_key: read_hour(hk, None, lambda _line, _msg: None),
                    stop_flag, attempts=3, base_delay=3.0, label=f'gharchive:{hour_key}', log_path=log_path,
                )
                hints = dict(pulls)
                for project in projects:
                    hints.setdefault(project, [])
                _consume_hour(hour_key, hints, counts, None)
            except Exception as exc:
                _consume_hour(hour_key, None, None, f'{type(exc).__name__}: {str(exc)[:200]}')
    else:
        with ProcessPoolExecutor(max_workers=workers) as pool:
            pending = {}
            it = iter(hour_keys)
            # Keep bounded inflight futures so SIGTERM stops cleanly without queuing everything
            for hk in islice(it, workers * 2):
                pending[pool.submit(_fetch_gharchive_hour, hk)] = hk
            while pending:
                done_one = next(as_completed(list(pending)))
                hk = pending.pop(done_one)
                try:
                    hour_key, pulls, counts, err_msg = done_one.result()
                    _consume_hour(hour_key, pulls, counts, err_msg)
                except Exception as exc:
                    _consume_hour(hk, None, None, f'{type(exc).__name__}: {str(exc)[:200]}')
                if stop_flag['stop']:
                    for fut in list(pending):
                        fut.cancel()
                else:
                    nxt = next(it, None)
                    if nxt is not None:
                        pending[pool.submit(_fetch_gharchive_hour, nxt)] = nxt

    pr_ack = 0
    new_repos = _select_backfill_repos(new_pr_counts)
    sparse_jump = False
    if not stop_flag['stop'] and hours_ok > 0:
        next_end = start_day - timedelta(days=1)
        if (len(hour_keys) >= 72
                and hours_ok >= len(hour_keys) // 2
                and total_prs < GHARCHIVE_SPARSE_PR_THRESHOLD
                and len(new_repos) < 10_000):
            next_end = start_day - timedelta(days=1 + GHARCHIVE_SPARSE_JUMP_DAYS)
            sparse_jump = True
        next_end = _skip_backward(next_end)
        state['next_end_date'] = next_end.isoformat()
        state['completed_windows'] = state.get('completed_windows', 0) + 1
        state['last_window'] = f'{start_day.isoformat()}..{end_day.isoformat()}'
        atomic_write_json(state_path, state)

    summary = dict(
        window=f'{start_day.isoformat()}..{end_day.isoformat()}',
        hours_ok=hours_ok, hours_err=hours_err,
        events=total_events, archive_prs=total_prs,
        matched_existing_prs_ack=pr_ack,
        new_candidate_repos=len(new_repos),
        sparse_jump=sparse_jump,
    )
    return new_repos, pr_ack, {}, summary


class AsyncGhArchivePrefetcher:
    """Single-flight background thread running backfill_gharchive on frozen snapshots."""

    def __init__(self):
        self._lock = threading.Lock()
        self._done = threading.Event()
        self._done.set()
        self._thread = None
        self._result = None
        self._error = None
        self.exhausted = False

    def is_running(self):
        with self._lock:
            return self._thread is not None and self._thread.is_alive()

    def has_result(self):
        with self._lock:
            return self._result is not None or self._error is not None

    def start(self, *, work_dir, state_path, days, verified_with_gid, screened,
              shard_ids, stop_flag, log_path, gharchive_workers=1):
        with self._lock:
            if ((self._thread is not None and self._thread.is_alive())
                    or self._result is not None or self._error is not None):
                return False
            self._result = None
            self._error = None
            self._done.clear()
            verified_snap = frozenset(verified_with_gid)
            screened_snap = frozenset(screened)

            def _worker():
                try:
                    res = backfill_gharchive(
                        work_dir, state_path, days,
                        verified_snap, screened_snap, shard_ids,
                        stop_flag, log_path, gharchive_workers=gharchive_workers,
                    )
                    with self._lock:
                        self._result = res
                        if res[3].get('exhausted'):
                            self.exhausted = True
                except Exception as exc:
                    with self._lock:
                        self._error = exc
                finally:
                    self._done.set()

            t = threading.Thread(target=_worker, name='gharchive-prefetch', daemon=True)
            self._thread = t
            t.start()
            return True

    def pop_result(self):
        with self._lock:
            if self._result is None and self._error is None:
                return None, None
            res, err = self._result, self._error
            self._result = None
            self._error = None
            return res, err

    def wait(self, stop_flag, poll_s=0.5):
        while not stop_flag['stop']:
            if self._done.wait(timeout=poll_s):
                return True
        return self._done.is_set()

    def join(self, timeout=None):
        with self._lock:
            t = self._thread
        if t is not None:
            t.join(timeout=timeout)


def _harvest_prefetch(prefetcher, queue, queue_path, pr_map_cache, totals,
                      log_path, cycle, screened, all_reg):
    """Merge a completed background GH Archive prefetch result into main-loop state."""
    res, err = prefetcher.pop_result()
    if err is not None:
        append_jsonl(log_path, dict(
            at=time.time(), event='gharchive_prefetch_error', cycle=cycle,
            error=f'{type(err).__name__}: {str(err)[:300]}',
        ))
        return False
    if res is None:
        return False
    new_repos, pr_ack, new_pr_map, gh_summary = res
    pr_map_cache.update(new_pr_map)
    if not gh_summary.get('exhausted'):
        totals['gharchive_windows'] += 1
    totals['gharchive_matched_prs_ack'] += pr_ack
    existing_q = {r['project'].lower() for r in queue}
    skip = screened | all_reg
    added = 0
    for r in new_repos:
        low = r['project'].lower()
        if low not in existing_q and low not in skip:
            queue.append(r)
            existing_q.add(low)
            added += 1
    save_queue(queue_path, queue)
    append_jsonl(log_path, dict(
        at=time.time(), event='gharchive_backfill', cycle=cycle,
        async_prefetch=True, added_to_queue=added, **gh_summary,
    ))
    return True


def _fetch_screen_chunk(chunk, stop_flag, log_path):
    """Fetch one REPO_BATCH (<=20) GraphQL superset chunk for single-pass screen + register."""
    aliases = {f'r{j}': r['project'] for j, r in enumerate(chunk)}
    fields = []
    for alias, n in aliases.items():
        owner, repo = n.split('/')
        fields.append(
            f'{alias}:repository(owner:{json.dumps(owner)},name:{json.dumps(repo)}){{'
            f'{SCREEN_REPO_FIELDS}'
            '}'
        )
    query = 'query{' + ' '.join(fields) + '}'
    t0 = time.monotonic()
    checked_at = time.time()
    resp = retry_network(
        lambda q=query, a=aliases: graphql(q, repo_aliases=a),
        stop_flag, attempts=3, base_delay=4.0, label='screen_chunk', log_path=log_path,
    )
    return chunk, aliases, resp, checked_at, time.monotonic() - t0


_MANIFEST_SEEN = {}


def _append_repo_manifest(path, rows):
    if not path or not rows:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    key_path = str(path.resolve())
    seen = _MANIFEST_SEEN.get(key_path)
    if seen is None:
        seen = set()
        if path.exists() and path.stat().st_size:
            with path.open(encoding='utf-8', newline='') as f:
                for r in csv.DictReader(f):
                    if r.get('project') and r.get('native_key'):
                        seen.add((r['project'].lower(), r['native_key']))
        _MANIFEST_SEEN[key_path] = seen
    with path.open('a', newline='', encoding='utf-8') as f:
        w = csv.DictWriter(f, FIELDS)
        if not f.tell():
            w.writeheader()
        for row in rows:
            key = (row['project'].lower(), row['native_key'])
            if key not in seen:
                w.writerow({k: row.get(k) for k in FIELDS})
                seen.add(key)


def screen_batch(candidates, screen_path, interval, min_prs, min_stars, stop_flag, log_path,
                 screen_workers=1, screened_inputs=None, deferred_out=None,
                 exclusion_cache=None, registered_ids=None, facts_out=None, registered_names=None,
                 excluded_sources=None, checkpoint_kept=None):
    """Verify repos in REPO_BATCH (20) single-pass GraphQL calls with concurrent workers.

    Each kept record includes ``github_repo_id``, ``_repository_id`` and ``_repo_inventory``
    matching ``discover_github.py --line repo`` so callers can register directly without a
    second GraphQL pass. Only the main thread writes JSONL.
    """
    kept = []
    excluded = Counter()
    screened_n = 0
    batch_size = REPO_BATCH
    unique_candidates = {}
    for record in candidates:
        unique_candidates.setdefault(record['project'].lower(), record)
    candidates = list(unique_candidates.values())
    chunks = [candidates[i:i + batch_size] for i in range(0, len(candidates), batch_size)]
    workers = max(1, int(screen_workers))
    deferred_exc = None

    def _process_chunk(out, chunk, aliases, resp, checked_at):
        nonlocal screened_n
        kept_start = len(kept)
        meta = {r['project']: r for r in chunk}
        for alias, orig in aliases.items():
            r = resp.get(alias)
            src = meta[orig]
            if not r:
                rec = dict(input=orig, verdict='exclude', reason='not_found')
                excluded['not_found'] += 1
                jsonl_rec = rec
            else:
                rec, jsonl_rec, reason = evaluate_search_repo_node(
                    r, checked_at=checked_at, archive_prs=src.get('archive_prs', 0))
                for record in (rec, jsonl_rec):
                    record.update(input=orig, archive_prs_window=src.get('archive_prs', 0),
                                  discovery_source='gharchive')
                current_id = r.get('id')
                previous_id = (registered_names or {}).get(r['nameWithOwner'].lower())
                explicit_reason = _registered_exclusion(r['nameWithOwner'], current_id, excluded_sources)
                if explicit_reason:
                    rec = jsonl_rec = _explicit_exclusion_record(r['nameWithOwner'], current_id, explicit_reason)
                    rec['input'] = orig
                    reason = 'source_explicitly_excluded'
                    excluded[reason] += 1
                elif (previous_id and current_id and previous_id != current_id
                        and current_id not in (registered_ids or ())):
                    jsonl_rec.update(verdict='defer', reason='registered_name_identity_conflict')
                elif current_id and current_id in (registered_ids or ()):
                    jsonl_rec['verdict'] = 'known'
                    if facts_out is not None:
                        facts_out.append(dict(jsonl_rec))
                elif reason is None:
                    kept.append(rec)
                else:
                    excluded[reason] += 1
            cached = exclusion_cache is not None and _cached_exclusion(exclusion_cache, jsonl_rec)
            if not cached:
                out.write(json.dumps(jsonl_rec, ensure_ascii=False) + '\n')
            else:
                counter_key = reason if r else 'not_found'
                excluded[counter_key] -= 1
                if excluded[counter_key] == 0:
                    del excluded[counter_key]
            if exclusion_cache is not None:
                key = _exclusion_key(jsonl_rec)
                if key:
                    exclusion_cache.add(key)
            if not cached:
                screened_n += 1
            if screened_inputs is not None:
                screened_inputs.add(orig.lower())
                if rec.get('project'):
                    screened_inputs.add(rec['project'].lower())
        if checkpoint_kept is not None and len(kept) > kept_start:
            persisted = checkpoint_kept(kept[kept_start:])
            if persisted is not None:
                kept[kept_start:] = persisted
        out.flush()

    with screen_path.open('a', encoding='utf-8') as out:
        if workers <= 1 or len(chunks) <= 1:
            for chunk in chunks:
                if stop_flag['stop']:
                    break
                try:
                    c, aliases, resp, checked_at, elapsed = _fetch_screen_chunk(chunk, stop_flag, log_path)
                except HostDeferred as exc:
                    deferred_exc = exc
                    break
                _process_chunk(out, c, aliases, resp, checked_at)
                if workers <= 1 and elapsed < interval:
                    sleep_interruptible(interval - elapsed, stop_flag)
        else:
            chunk_iter = iter(chunks)
            with ThreadPoolExecutor(max_workers=workers) as pool:
                pending = {}
                for chunk in islice(chunk_iter, workers):
                    if stop_flag['stop']:
                        break
                    pending[pool.submit(_fetch_screen_chunk, chunk, stop_flag, log_path)] = chunk
                while pending:
                    fut = next(as_completed(list(pending)))
                    pending.pop(fut)
                    try:
                        c, aliases, resp, checked_at, _elapsed = fut.result()
                    except HostDeferred as exc:
                        if deferred_exc is None:
                            deferred_exc = exc
                        # Stop submitting new chunks; keep draining already-submitted futures
                        # so no completed chunk is lost.
                        continue
                    except Exception as exc:
                        append_jsonl(log_path, dict(at=time.time(), event='screen_chunk_error',
                                                    error=f'{type(exc).__name__}: {str(exc)[:300]}'))
                        continue
                    _process_chunk(out, c, aliases, resp, checked_at)
                    if deferred_exc is None and not stop_flag['stop']:
                        nxt = next(chunk_iter, None)
                        if nxt is not None:
                            pending[pool.submit(_fetch_screen_chunk, nxt, stop_flag, log_path)] = nxt

    if deferred_exc is not None:
        if deferred_out is not None:
            deferred_out['exc'] = deferred_exc
        else:
            raise deferred_exc
    return kept, excluded, screened_n


def build_search_query(slice_obj):
    """Build a repository slice, preserving exact qualifier order for legacy cursors."""
    tier_idx = int(slice_obj['tier'])
    stars_q, min_size = SEARCH_TIERS[tier_idx]
    stars_q = slice_obj.get('stars') or stars_q
    min_size = slice_obj.get('min_size', min_size)
    size_q = slice_obj.get('size') or (f'>={min_size}' if min_size else None)
    qualifiers = ['fork:false', stars_q,
                  f"created:{slice_obj['start']}..{slice_obj['end']}"]
    if slice_obj.get('license'):
        qualifiers.insert(0, f"license:{slice_obj['license']}")
    if size_q:
        qualifiers.insert(-1, f'size:{size_q}')
    if not slice_obj.get('legacy'):
        qualifiers.append('sort:stars-desc')
    return ' '.join(qualifiers)



def seed_tier_slices(tier_idx, end_day=None):
    """Seed broad high-star slices; split only slices near the search result cap."""
    if end_day is None:
        end_day = datetime.now(timezone.utc).date()
    return [dict(tier=int(tier_idx), stars=SEARCH_TIERS[tier_idx][0],
                 license=lic, start=SEARCH_MIN_DATE.isoformat(), end=end_day.isoformat(),
                 size=None, cursor=None, fetched=0)
            for lic in (None,)]


def split_search_slice(slice_obj, *, allow_time_split=True, observed_stars=None):
    """Split high stars first; equal-star slices use dates, sizes, then seconds."""
    start_s, end_s = slice_obj['start'], slice_obj['end']
    day_bounds = len(start_s) == len(end_s) == 10
    start_d, end_d = date.fromisoformat(start_s[:10]), date.fromisoformat(end_s[:10])
    base = dict(slice_obj, cursor=None, fetched=0, cursor_history=[])
    stars = (slice_obj.get('stars') or SEARCH_TIERS[int(slice_obj['tier'])][0]).removeprefix('stars:')
    min_size = slice_obj.get('min_size', SEARCH_TIERS[int(slice_obj['tier'])][1])
    size = slice_obj.get('size') or f'>={min_size}'
    for field, raw in (('stars', stars), ('size', size)):
        if field == 'size' and day_bounds and start_d < end_d and allow_time_split:
            mid = start_d + timedelta(days=(end_d - start_d).days // 2)
            return [dict(base, start=(mid + timedelta(days=1)).isoformat(), end=end_d.isoformat()),
                    dict(base, start=start_d.isoformat(), end=mid.isoformat())]
        if field == 'size' and not slice_obj.get('size'):
            bands = []
            for band in reversed(SEARCH_SIZE_SUBBANDS):
                low, high = ((int(band[2:]), None) if band.startswith('>=')
                             else tuple(map(int, band.split('..'))))
                low = max(low, min_size)
                if high is None or low <= high:
                    bands.append(f'>={low}' if high is None else f'{low}..{high}')
            return [dict(base, size=band) for band in bands]
        if raw.startswith('>='):
            # An open tail must not expand forever (>=N -> >=2N -> ...).
            # Once partitioned, its remaining crowding is handled by the next axis.
            low = int(raw[2:])
            if field in slice_obj.get('open_splits', ()):
                if field != 'stars' or observed_stars is None or observed_stars <= low:
                    continue
            high = max(low + 1, low * 2)
            if field == 'stars' and observed_stars is not None:
                # The sorted first page exposes the current actual maximum. Its
                # open child keeps that maximum first without imposing a ceiling.
                # A crowded equal-star high tail then uses the remaining axes.
                high = max(low + 1, observed_stars)
            bands = [f'>={high}', f'{low}..{high - 1}']
            base['open_splits'] = list(dict.fromkeys([*slice_obj.get('open_splits', ()), field]))
        elif '..' in raw:
            low, high = map(int, raw.split('..'))
            if low >= high:
                continue
            mid = (low + high) // 2
            bands = [f'{mid + 1}..{high}', f'{low}..{mid}']
        else:
            continue
        return [dict(base, **{field: 'stars:' + band if field == 'stars' else band}) for band in bands]
    if not allow_time_split:
        return None
    start_t = datetime.fromisoformat(start_s + 'T00:00:00+00:00' if day_bounds else start_s)
    end_t = datetime.fromisoformat(end_s + 'T23:59:59+00:00' if day_bounds else end_s)
    seconds = int((end_t - start_t).total_seconds())
    if seconds > 0:
        mid = start_t + timedelta(seconds=seconds // 2)
        stamp = lambda value: value.isoformat(timespec='seconds').replace('+00:00', 'Z')
        return [dict(base, start=stamp(mid + timedelta(seconds=1)), end=stamp(end_t)),
                dict(base, start=stamp(start_t), end=stamp(mid))]
    return None


def _search_star_bounds(sl):
    raw = (sl.get('stars') or SEARCH_TIERS[int(sl['tier'])][0]).removeprefix('stars:')
    if raw.startswith('>='):
        return int(raw[2:]), float('inf')
    if '..' in raw:
        return tuple(map(int, raw.split('..')))
    value = int(raw)
    return value, value


def _apply_search_star_floor(state, min_stars):
    """Park excluded query ranges without completing them or altering live cursors."""
    if not min_stars:
        return state
    for key in ('pending', 'priority_pending', 'remaining_pending'):
        if key not in state:
            continue
        active = []
        extra_parts = 0
        for index, sl in enumerate(state[key]):
            deferred_index = index + extra_parts
            low, high = _search_star_bounds(sl)
            if low >= min_stars:
                active.append(sl)
                continue
            reason = 'below_min_stars'
            if high >= min_stars:
                if sl.get('legacy'):
                    reason = 'legacy_crosses_min_stars'
                elif sl.get('cursor') is not None or sl.get('fetched') or sl.get('cursor_history'):
                    reason = 'cursor_crosses_min_stars'
                else:
                    upper = f'>={min_stars}' if high == float('inf') else f'{min_stars}..{high}'
                    active.append(dict(sl, stars='stars:' + upper))
                    sl = dict(sl, stars=f'stars:{low}..{min_stars - 1}')
                    deferred_index += 1
                    extra_parts += 1
            state.setdefault('star_floor_deferred', []).append(
                dict(queue=key, index=deferred_index, slice=sl, reason=reason))
        state[key] = active
    return state


def _prepare_search_star_floor(state, min_stars, end_day=None):
    """Reconsider parked ranges once per invocation, including a lowered floor."""
    if min_stars or 'min_stars' in state:
        state['min_stars'] = min_stars
    deferred = state.pop('star_floor_deferred', [])
    for record in sorted(deferred, key=lambda record: record['index']):
        state.setdefault(record['queue'], []).insert(record['index'], record['slice'])
    if deferred:
        state['exhausted'] = False
    return _advance_search_tiers_if_needed(state, min_stars=min_stars,
        end_day=end_day or (date.fromisoformat(state['end_day']) if state.get('end_day') else None))


def search_progress(state):
    """Use the same queue and coverage counts in every daemon phase."""
    return dict(search_pending_slices=sum(len(state.get(key) or ()) for key in
                                        ('pending', 'priority_pending', 'remaining_pending')),
                search_uncovered_slices=len(state.get('uncovered_slices') or ()),
                search_min_stars=int(state.get('min_stars') or 0),
                search_star_floor_deferred_slices=len(state.get('star_floor_deferred') or ()),
                search_star_floor_deferred_crossing_slices=sum(
                    record['reason'] != 'below_min_stars' for record in state.get('star_floor_deferred') or ()),
                search_star_floor_next_band=state.get('star_floor_next_band'),
                search_coverage_scope=dict(min_stars=int(state.get('min_stars') or 0),
                    license_scope=state.get('license_scope', 'unspecified'),
                    legacy_query_limits_preserved=bool(state.get('legacy_search')) or any(
                        sl.get('legacy') for key in ('pending', 'priority_pending', 'remaining_pending')
                        for sl in state.get(key) or ()) or any(
                        record['slice'].get('legacy') for record in state.get('star_floor_deferred') or ())),
                search_coverage_complete=bool(state.get('exhausted'))
                    and not state.get('uncovered_slices') and not state.get('star_floor_deferred')
                    and not state.get('min_stars'))


def _advance_search_tiers_if_needed(state, end_day=None, min_stars=0):
    state.pop('star_floor_next_band', None)
    _apply_search_star_floor(state, min_stars)
    if state.get('legacy_tail') and not state.get('pending'):
        state['exhausted'] = not bool(state.get('priority_pending'))
        return state
    tiers = LEGACY_SEARCH_TIERS if state.get('legacy_search') else SEARCH_TIERS
    while not state.get('pending'):
        next_tier = int(state.get('tier_idx', 0)) + 1
        if next_tier < len(tiers) and min_stars:
            _, high = _search_star_bounds(dict(tier=next_tier, stars=tiers[next_tier][0]))
            if high < min_stars:
                # Keep the frontier: lowering the floor will seed this band later.
                state['star_floor_next_band'] = tiers[next_tier][0]
                state['exhausted'] = not bool(state.get('priority_pending') or state.get('remaining_pending'))
                return state
        if next_tier >= len(tiers):
            if state.get('remaining_pending'):
                state['pending'] = state.pop('remaining_pending')
                state['legacy_tail'] = True
                _apply_search_star_floor(state, min_stars)
                if not state['pending']:
                    state['exhausted'] = not bool(state.get('priority_pending'))
                    return state
                break
            state['exhausted'] = not bool(state.get('priority_pending'))
            return state
        state['tier_idx'] = next_tier
        if state.get('legacy_search'):
            # Original query geometry/cursors remain valid after high-star supplementation.
            state['pending'] = _legacy_tier_slices(next_tier, end_day=end_day)
        else:
            state['pending'] = seed_tier_slices(next_tier, end_day=end_day)
        _apply_search_star_floor(state, min_stars)
    state['exhausted'] = False
    return state


def _legacy_tier_slices(tier_idx, end_day=None):
    end_day = end_day or datetime.now(timezone.utc).date()
    per_license = []
    for lic in SEARCH_LICENSES:
        slices = []
        cur = end_day
        while cur >= SEARCH_MIN_DATE:
            start = max(SEARCH_MIN_DATE, cur - timedelta(days=SEARCH_LICENSE_WINDOW_DAYS.get(lic, 90) - 1))
            slices.append(dict(tier=tier_idx, stars=LEGACY_SEARCH_TIERS[tier_idx][0], legacy=True,
                               license=lic, start=start.isoformat(), end=cur.isoformat(),
                               size=None, cursor=None, fetched=0, min_size=LEGACY_SEARCH_TIERS[tier_idx][1]))
            cur = start - timedelta(days=1)
        per_license.append(slices)
    return [slices[i] for i in range(max(map(len, per_license), default=0))
            for slices in per_license if i < len(slices)]


def load_repo_search_state(path, end_day=None, min_stars=0):
    if path.exists():
        try:
            st = json.loads(path.read_text(encoding='utf-8'))
            if isinstance(st, dict) and 'pending' in st and 'tier_idx' in st:
                if not st.get('star_bands'):
                    saved_end = end_day or datetime.now(timezone.utc).date()
                    st['legacy_search'] = True
                    for sl in st['pending']:
                        sl.update(stars=LEGACY_SEARCH_TIERS[int(sl['tier'])][0], legacy=True,
                                  min_size=LEGACY_SEARCH_TIERS[int(sl['tier'])][1])
                    st['priority_pending'] = [dict(sl, priority=True)
                        for tier in range(4) for sl in seed_tier_slices(tier, saved_end)]
                    st['remaining_pending'] = seed_tier_slices(4, saved_end)
                    st['star_bands'] = [tier[0] for tier in SEARCH_TIERS]
                    st['license_scope'] = 'source_policy'
                    st['priority_end_day'] = saved_end.isoformat()
                elif st.get('license_scope') != 'source_policy':
                    current_day = end_day or datetime.now(timezone.utc).date()
                    st['priority_pending'] = [dict(sl, priority=True) for tier in range(4)
                                              for sl in seed_tier_slices(tier, current_day)]
                    st['remaining_pending'] = seed_tier_slices(4, current_day)
                    st['license_scope'] = 'source_policy'
                    st['priority_end_day'] = current_day.isoformat()
                current_day = end_day or datetime.now(timezone.utc).date()
                covered = date.fromisoformat(st.get('priority_end_day') or st.get('end_day') or current_day.isoformat())
                if current_day > covered:
                    extra = [dict(sl, priority=True, start=(covered + timedelta(days=1)).isoformat())
                             for tier in range(len(SEARCH_TIERS))
                             for sl in seed_tier_slices(tier, current_day)]
                    st['priority_pending'] = sorted(st.get('priority_pending', []) + extra,
                                                    key=lambda sl: int(sl['tier']))
                    st['priority_end_day'] = current_day.isoformat()
                return _prepare_search_star_floor(st, min_stars, end_day=current_day)
        except (ValueError, OSError, KeyError, IndexError, TypeError) as exc:
            raise ValueError('Invalid repository-search checkpoint; file retained') from exc
        raise ValueError('Invalid repository-search checkpoint; file retained')
    if end_day is None:
        end_day = datetime.now(timezone.utc).date()
    st = dict(
        tier_idx=0,
        star_bands=[tier[0] for tier in SEARCH_TIERS],
        license_scope='source_policy',
        priority_end_day=end_day.isoformat(),
        end_day=end_day.isoformat(),
        pending=seed_tier_slices(0, end_day=end_day),
        completed_slices=0,
        split_slices=0,
        exhausted=False,
        updated_at=time.time(),
    )
    if min_stars:
        _prepare_search_star_floor(st, min_stars)
    atomic_write_json(path, st)
    return st


def save_repo_search_state(path, state):
    state['updated_at'] = time.time()
    atomic_write_json(path, state)


def _is_retryable_size_error(exc):
    if isinstance(exc, urllib.error.HTTPError) and exc.code in (502, 503, 504):
        return True
    if isinstance(exc, (TimeoutError, socket.timeout)):
        return True
    return 'timed out' in str(exc).lower()


def _search_rate_deferred(exc):
    """Keep every server deadline when transport exposes a throttle as HTTPError."""
    if not isinstance(exc, urllib.error.HTTPError):
        return None
    headers = {str(k).lower(): str(v) for k, v in (exc.headers or {}).items()}
    waits = []
    retry_after = getattr(exc, 'retry_after', None)
    if isinstance(retry_after, (int, float)) and retry_after >= 0:
        waits.append(retry_after)
    header_wait = http_client.server_delay(headers)
    if header_wait is not None:
        waits.append(header_wait)
    is_limit = exc.code == 429
    if exc.code == 403:
        is_limit = (retry_after is not None or header_wait is not None
                    or bool(getattr(exc, 'primary_exhausted', False)))
        if not is_limit:
            # Ordinary permission 403s must remain terminal. Some GitHub 403s
            # identify secondary throttles only in their JSON message.
            try:
                body = json.loads(exc.read(8192))
            except (ValueError, OSError, TypeError, AttributeError):
                body = {}
            entries = [body] if isinstance(body, dict) else []
            if entries and isinstance(body.get('errors'), list):
                entries.extend(body['errors'])
            messages = [str(exc.reason).lower()]
            messages.extend(str(e.get('message', '')).lower() for e in entries if isinstance(e, dict))
            is_limit = (any(e.get('type') == 'RATE_LIMITED' for e in entries if isinstance(e, dict))
                        or any('secondary rate limit' in msg or 'rate limit exceeded' in msg
                               for msg in messages))
    if not is_limit:
        return None
    deferred = HostDeferred(exc.url or 'https://api.github.com/graphql', max(waits) if waits else 60)
    deferred.no_request = bool(getattr(exc, 'no_request', False))
    deferred.primary_exhausted = bool(getattr(exc, 'primary_exhausted', False))
    return deferred


def _search_page_payload(response):
    """Missing connection fields are failed reads, never evidence of exhaustion."""
    payload = response.get('search') if isinstance(response, dict) else None
    if (not isinstance(payload, dict)
            or type(payload.get('repositoryCount')) is not int
            or payload['repositoryCount'] < 0
            or not isinstance(payload.get('nodes'), list)
            or any(not isinstance(node, dict) or not isinstance(node.get('nameWithOwner'), str)
                   or not node['nameWithOwner'] for node in payload['nodes'])
            or not isinstance(payload.get('pageInfo'), dict)
            or type(payload['pageInfo'].get('hasNextPage')) is not bool):
        raise ValueError('GitHub GraphQL returned malformed repository search data')
    return payload


def _search_graphql(query, **variables):
    """Retry an exhausted quota subject only when another subject is usable."""
    limits = http_client._mining_limits()
    floor = limits[0] if limits is not None else 0
    switched = 0
    while True:
        try:
            return graphql(query, **variables)
        except urllib.error.HTTPError as exc:
            headers = {str(k).lower(): str(v) for k, v in (exc.headers or {}).items()}
            if (isinstance(exc, HostDeferred) or not getattr(exc, 'primary_exhausted', False)
                    or headers.get('retry-after', '').strip()):
                raise
            quota = github_auth.mining_quota(quota_floor=floor)
            if (not quota or not quota['ready_tokens']
                    or switched >= max(0, quota['pool_size'] - 1)):
                raise
            # The HTTP layer has already recorded this subject's exhaustion;
            # selecting again uses another subject, with identical page inputs.
            switched += 1


def _fetch_search_page(query_str, cursor, page_size, stop_flag, log_path):
    """Fetch one search page; defer throttles and shrink only transient failures."""
    sizes = []
    cur = max(10, min(100, int(page_size)))
    while cur >= 10:
        if cur not in sizes:
            sizes.append(cur)
        if cur == 10:
            break
        cur = max(10, cur // 2)

    gql_query = (
        'query($q: String!, $first: Int!, $after: String) { '
        'search(query: $q, type: REPOSITORY, first: $first, after: $after) { '
        'repositoryCount pageInfo { hasNextPage endCursor } '
        f'nodes {{ ... on Repository {{ {SEARCH_REPO_FIELDS} }} }} '
        '} }'
    )
    last_exc = None
    page_started = time.monotonic()
    attempts = 0
    for idx, sz in enumerate(sizes):
        if stop_flag['stop']:
            raise KeyboardInterrupt('stopped')
        for attempt in range(2):
            if stop_flag['stop']:
                raise KeyboardInterrupt('stopped')
            t0 = time.monotonic()
            attempts += 1
            checked_at = time.time()
            try:
                resp = _search_graphql(gql_query, q=query_str, first=sz, after=cursor)
                payload = _search_page_payload(resp)
                if log_path is not None:
                    append_jsonl(log_path, dict(
                        at=time.time(), event='search_page', requested_size=page_size,
                        page_size=sz, attempts=attempts,
                        elapsed_s=round(time.monotonic() - page_started, 4),
                        attempt_elapsed_s=round(time.monotonic() - t0, 4),
                    ))
                return payload, checked_at, time.monotonic() - t0
            except http_client.MiningStopped as exc:
                raise KeyboardInterrupt('stopped') from exc
            except HostDeferred as exc:
                if log_path is not None:
                    append_jsonl(log_path, dict(
                        at=time.time(), event='search_page_failed', page_size=sz,
                        attempts=attempts, elapsed_s=round(time.monotonic() - page_started, 4),
                        deferred=True, retry_after=exc.retry_after,
                    ))
                raise
            except Exception as exc:
                deferred = _search_rate_deferred(exc)
                if deferred is not None:
                    if log_path is not None:
                        append_jsonl(log_path, dict(
                            at=time.time(), event='search_page_failed', page_size=sz,
                            attempts=attempts, elapsed_s=round(time.monotonic() - page_started, 4),
                            deferred=True, retry_after=deferred.retry_after,
                        ))
                    raise deferred from exc
                last_exc = exc
                retryable = (exc.code in (408, 500, 502, 503, 504)
                             if isinstance(exc, urllib.error.HTTPError)
                             else isinstance(exc, (OSError, ConnectionError, TimeoutError))
                             or http_client.retry_delay(exc, 1) is not None)
                if not retryable:
                    if log_path is not None:
                        append_jsonl(log_path, dict(
                            at=time.time(), event='search_page_failed', page_size=sz,
                            attempts=attempts, elapsed_s=round(time.monotonic() - page_started, 4),
                            error=f'{type(exc).__name__}: {str(exc)[:200]}',
                        ))
                    raise
                if (_is_retryable_size_error(exc)
                        or isinstance(exc, urllib.error.HTTPError) and exc.code == 500) and idx + 1 < len(sizes):
                    if log_path is not None:
                        append_jsonl(log_path, dict(
                            at=time.time(), event='search_page_halve',
                            from_size=sz, to_size=sizes[idx + 1],
                            elapsed_s=round(time.monotonic() - t0, 4),
                            error=f'{type(exc).__name__}: {str(exc)[:200]}',
                        ))
                    break
                if attempt + 1 < 2:
                    if log_path is not None:
                        append_jsonl(log_path, dict(
                            at=time.time(), event='transient_retry', label='search_page',
                            attempt=attempt + 1, sleep_s=4.0,
                            page_size=sz, elapsed_s=round(time.monotonic() - t0, 4),
                            error=f'{type(exc).__name__}: {str(exc)[:200]}',
                        ))
                    sleep_interruptible(4.0, stop_flag)
                else:
                    if idx + 1 < len(sizes):
                        break
                    if log_path is not None:
                        append_jsonl(log_path, dict(
                            at=time.time(), event='search_page_failed', page_size=sz,
                            attempts=attempts, elapsed_s=round(time.monotonic() - page_started, 4),
                            error=f'{type(exc).__name__}: {str(exc)[:200]}',
                        ))
                    raise last_exc
    raise last_exc


_DOCUMENT_LANGUAGES = {'Markdown', 'Text', 'reStructuredText', 'AsciiDoc', 'Org'}
_STUDY_TOPICS = {
    'learning': {'learning-resources', 'learn-to-code', 'study-guide', 'programming-exercises'},
    'interview': {'interview-questions', 'coding-interview', 'interview-preparation', 'technical-interview', 'leetcode'},
    'list': {'awesome-list', 'curated-list', 'curated-resources', 'resource-list'},
    'notes': {'study-notes', 'lecture-notes', 'programming-notes', 'personal-notes', 'learning-notes', 'research-notes'},
    'tutorial': {'tutorial', 'tutorials', 'programming-tutorials'},
    'roadmap': {'roadmap', 'learning-roadmap', 'developer-roadmap'},
    'cheatsheet': {'cheatsheet', 'cheatsheets', 'cheat-sheet', 'cheat-sheets'},
}
_STUDY_PURPOSE = {
    'list': re.compile(r'^(?:(?:a|an|the)\s+)?(?:(?:curated|ranked|comprehensive|awesome)\s+)?'
                       r'(?:list|collection|directory)\s+(?:of|for)\b', re.I),
    'notes': re.compile(r'^(?:(?:my|personal|handwritten)\s+)?(?:'
                        r'(?:study|lecture|research|programming|learning|course)\s+notes\b|'
                        r'notes\s+(?:for|on|from)\b|(?:学习|研究|课堂|课程|读书)笔记)', re.I),
    'learning': re.compile(r'^(?:(?:a|the)\s+)?(?:study\s+guide\s+(?:for|to)\b|'
                           r'(?:collection|list)\s+of\s+.{0,70}learning\s+resources\b|'
                           r'learning\s+resources\s+(?:for|on)\b)', re.I),
    'interview': re.compile(r'^(?:(?:a|the)\s+)?(?:'
                            r'(?:collection|list|bank)\s+of\s+.{0,60}interview\s+questions\b|'
                            r'(?:my\s+)?leetcode\s+(?:solutions|answers)\b|'
                            r'(?:coding|technical)\s+interview\s+(?:questions|answers)\b)', re.I),
    'tutorial': re.compile(r'^(?:(?:a|the)\s+)?(?:collection|list)\s+of\s+.{0,70}\btutorials\b', re.I),
    'roadmap': re.compile(r'^(?:(?:a|the)\s+)?learning\s+roadmap\s+for\b', re.I),
    'cheatsheet': re.compile(r'^(?:(?:a|the)\s+)?(?:collection|list)\s+of\s+.{0,70}\bcheat[- ]?sheets\b', re.I),
}


def _language_facts(repo):
    """Only a complete, internally consistent connection supports coarse rejection."""
    connection = repo.get('languages') or {}
    if not isinstance(connection, dict):
        connection = {}
    edges = connection.get('edges') or []
    sizes = {}
    valid = isinstance(edges, list) and bool(edges)
    for edge in edges if isinstance(edges, list) else ():
        name = ((edge.get('node') or {}).get('name') if isinstance(edge, dict) else None)
        size = merged_count(edge.get('size')) if isinstance(edge, dict) else None
        if not isinstance(name, str) or not name or size is None or name in sizes:
            valid = False
            continue
        sizes[name] = size
    total = merged_count(connection.get('totalSize'))
    count = merged_count(connection.get('totalCount'))
    complete = bool(valid and (connection.get('pageInfo') or {}).get('hasNextPage') is False
                    and count == len(sizes) and total is not None and total > 0
                    and sum(sizes.values()) == total)
    return dict(languages=sizes, language_bytes=total, languages_complete=complete)


def _topic_evidence(repo):
    """Specific educational/list topics need matching purpose, never a lone generic tag."""
    topics = {str((node.get('topic') or {}).get('name') or '').lower()
              for node in (repo.get('repositoryTopics') or {}).get('nodes') or ()
              if isinstance(node, dict)}
    description = (repo.get('description') or '').strip()
    description = re.sub(r'^(?:(?::[\w+-]+:)|[^\w\u4e00-\u9fff])+', '', description)
    for family, terms in _STUDY_TOPICS.items():
        matching = sorted(topics & terms)
        pattern = _STUDY_PURPOSE[family]
        match = pattern.search(description)
        if matching and match:
            return dict(topics=matching, purpose=match.group(0))
    return None


def evaluate_search_repo_node(r, *, min_size=500, checked_at=0.0, archive_prs=0, merged_conflict=False):
    """Apply source compliance; legacy min_size never rejects a discovered repo."""
    canon = r['nameWithOwner']
    spdx = (r.get('licenseInfo') or {}).get('spdxId') or ''
    lic_name = (r.get('licenseInfo') or {}).get('name') or ''
    lang = (r.get('primaryLanguage') or {}).get('name') or ''
    stars = merged_count(r.get('stargazerCount'))
    disk_kb = merged_count(r.get('diskUsage'))
    head_oid = ((r.get('defaultBranchRef') or {}).get('target') or {}).get('oid')
    tree_oid = ((((r.get('defaultBranchRef') or {}).get('target') or {}).get('tree') or {}).get('oid'))
    merged = merged_count((r.get('pullRequests') or {}).get('totalCount'))
    conflict = bool(merged_conflict or merged == 0 and (merged_count(archive_prs) or 0) > 0)
    if conflict:
        merged = None
    languages = _language_facts(r)
    rec = dict(
        input=canon, project=canon, repo_id=r.get('id'),
        stars=stars, disk_kb=disk_kb, lang=lang,
        spdx=spdx, license_name=lic_name,
        merged_prs=merged, merged_prs_known=merged is not None,
        merged_prs_conflict=conflict, checked_at=checked_at, **languages,
        discovery_commit_sha=head_oid, discovery_tree_sha=tree_oid,
        archive_prs_window=0, discovery_source='graphql_search',
    )
    hint = license_hint(spdx)
    restricted_name = any(k in lic_name.lower() for k in RESTRICTED_LIC_TERMS)
    # Preserve contradictory restricted-name evidence, while a name describing
    # an alternative of the same allowed OR expression is not a separate grant.
    if restricted_name and hint == 'allow':
        named = evaluate_spdx(canonical_spdx(lic_name))
        declared = evaluate_spdx(spdx)
        restricted_name = not (named['status'] == 'allow' or
            named['all_ids'] and set(map(str.lower, named['all_ids'])) <=
            set(map(str.lower, declared['all_ids'])))
    if r.get('isPrivate') or r.get('isFork') or r.get('isMirror') or not head_oid:
        rec.update(verdict='exclude', reason='not_original_public_or_empty')
        return rec, rec, 'not_original_public'
    if r.get('isDisabled'):
        rec.update(verdict='exclude', reason='archived_or_disabled')
        return rec, rec, 'archived_or_disabled'
    repo_name = canon.split('/', 1)[-1]
    if PROHIBITED.search(repo_name) or NON_ENGINEERING.search(repo_name) or ASSETS.search(repo_name):
        rec.update(verdict='exclude', reason='prohibited_or_non_engineering')
        return rec, rec, 'prohibited_or_non_engineering'
    if hint == 'block' or restricted_name:
        rec.update(verdict='exclude', reason=f'blocked_license:{spdx or lic_name}')
        return rec, rec, 'blocked_license'
    topic_evidence = _topic_evidence(r)
    if topic_evidence:
        rec.update(verdict='exclude', reason='non_engineering_topics', screen_evidence=topic_evidence)
        return rec, rec, 'non_engineering_topics'
    primary = (r.get('primaryLanguage') or {}).get('name')
    if (languages['languages_complete'] and set(languages['languages']) <= _DOCUMENT_LANGUAGES
            and (not primary or primary in _DOCUMENT_LANGUAGES)):
        rec.update(verdict='exclude', reason='pure_documentation')
        return rec, rec, 'pure_documentation'
    if merged == 0:
        rec.update(verdict='defer', reason='zero_merged_prs')
        return rec, rec, 'zero_merged_prs'
    repo_evidence = {k: v for k, v in r.items() if k in _REPO_EVIDENCE_FIELDS}
    rec.update(verdict='keep', reason=spdx if hint == 'allow' else
               f'license_requires_fixed_review:{spdx or "unknown"}')
    jsonl_rec = dict(rec)
    rec['github_repo_id'] = r.get('id')
    rec['_repository_id'] = r.get('id')
    rec['_repo_inventory'] = dict(
        repository=repo_evidence,
        checked_at=checked_at,
        github_repo_id=r.get('id'),
    )
    rec['_head_oid'] = head_oid
    return rec, jsonl_rec, None


_SEARCH_STOP_EVENT = None


class _SearchStopEvent:
    """A shared byte: a killed reader cannot strand a semaphore lock."""
    def __init__(self, context):
        self._flag = context.RawValue('b', 0)

    def is_set(self):
        return bool(self._flag.value)

    def set(self):
        self._flag.value = 1

    def clear(self):
        self._flag.value = 0


class _SearchStopFlag:
    """Read the parent's spawn-safe stop event through the existing flag API."""
    def __getitem__(self, key):
        if key != 'stop':
            raise KeyError(key)
        return _SEARCH_STOP_EVENT is not None and _SEARCH_STOP_EVENT.is_set()

    def get(self, key, default=None):
        return self[key] if key == 'stop' else default


def _init_search_process(stop_event):
    global _SEARCH_STOP_EVENT
    _SEARCH_STOP_EVENT = stop_event
    signal.signal(signal.SIGINT, signal.SIG_IGN)


def _search_request_counts(before):
    after = http_client.stats(local=True)
    requests = max(0, after['graphql_requests'] - before['graphql_requests'])
    priced = max(0, after['graphql_priced'] - before['graphql_priced'])
    return dict(requests=requests,
                points=max(0, after['graphql_cost'] - before['graphql_cost']),
                unknown_requests=max(0, requests - priced))


def _search_page_task(slice_obj, page_size, stop_flag, quota_floor):
    """One page per reservation; no child writes logs, checkpoints or the DB."""
    before = http_client.stats(local=True)
    events = []
    try:
        with http_client.mining_graphql_limits(
                quota_floor, stop_requested=lambda: stop_flag['stop']):
            result = _run_search_slice_turn(slice_obj, page_size, 1, stop_flag, events)
    except BaseException as exc:
        exc.search_request_stats = _search_request_counts(before)
        exc.search_events = events
        raise
    result['events'] = events
    result['request_stats'] = _search_request_counts(before)
    return result


def _search_process_page(slice_obj, page_size, quota_floor):
    """Exceptions crossing spawn contain only scalars, never HTTP file handles."""
    try:
        result = _search_page_task(slice_obj, page_size, _SearchStopFlag(), quota_floor)
        deferred = result.pop('deferred_exc', None)
        if deferred is not None:
            result['deferred'] = dict(url=str(deferred.url), retry_after=float(deferred.retry_after),
                                      until=time.time() + float(deferred.retry_after))
        return result
    except KeyboardInterrupt as exc:
        return dict(stopped=True, request_stats=getattr(exc, 'search_request_stats', {}),
                    events=getattr(exc, 'search_events', []))
    except Exception as exc:
        return dict(error=f'{type(exc).__name__}: {str(exc)[:300]}',
                    request_stats=getattr(exc, 'search_request_stats', {}),
                    events=getattr(exc, 'search_events', []))


class SearchProcessPool:
    """A lazy persistent spawn pool; only the coordinator owns business state."""
    def __init__(self, workers, quota_floor=300):
        if not 1 <= int(workers) <= 16:
            raise ValueError('search processes must be in 1..16')
        self.workers = int(workers)
        self.quota_floor = quota_floor
        self.context = multiprocessing.get_context('spawn')
        self.stop_event = _SearchStopEvent(self.context)
        self.executor = None

    def submit(self, slice_obj, page_size):
        if self.executor is None:
            self.executor = ProcessPoolExecutor(
                max_workers=self.workers, mp_context=self.context,
                initializer=_init_search_process, initargs=(self.stop_event,))
        return self.executor.submit(_search_process_page, slice_obj, page_size, self.quota_floor)

    def pause(self):
        self.stop_event.set()

    def resume(self):
        self.stop_event.clear()

    def invalidate(self):
        if self.executor is not None:
            self.executor.shutdown(wait=True, cancel_futures=True)
            self.executor = None

    def close(self):
        self.pause()
        self.invalidate()


def _run_search_slice_turn(slice_obj, page_size, max_pages, stop_flag, log_path):
    """Worker: fetch up to max_pages of one search slice, returning nodes + continuation slices."""
    cur = dict(slice_obj)
    cursor_history = list(cur.get('cursor_history') or ())
    if cur.get('cursor') is not None and cur['cursor'] not in cursor_history:
        cursor_history.append(cur['cursor'])
    query_str = build_search_query(cur)
    nodes_with_ts = []
    pages = 0
    was_split = False
    completed = False

    for _ in range(max_pages):
        if stop_flag['stop']:
            break
        try:
            payload, checked_at, _elapsed = _fetch_search_page(
                query_str, cur.get('cursor'), page_size, stop_flag, log_path,
            )
        except HostDeferred as exc:
            return dict(
                nodes=nodes_with_ts, pages=pages, next_slices=[cur],
                was_split=False, completed=False, deferred_exc=exc,
            )
        except Exception as exc:
            if not pages:
                raise
            # Direct callers can still request multi-page turns. Keep earlier
            # successful pages and retry only the unchanged failing cursor.
            return dict(nodes=nodes_with_ts, pages=pages, next_slices=[cur],
                        was_split=False, completed=False, deferred_exc=None,
                        error=f'{type(exc).__name__}: {str(exc)[:300]}')
        pages += 1
        raw_nodes = [n for n in (payload.get('nodes') or []) if isinstance(n, dict) and n.get('nameWithOwner')]
        for n in raw_nodes:
            nodes_with_ts.append((n, checked_at))
        repo_count = int(payload.get('repositoryCount') or 0)
        page_info = payload.get('pageInfo') or {}
        end_cursor = page_info.get('endCursor')
        if not raw_nodes and page_info.get('hasNextPage'):
            gap = dict(cur, repository_count=repo_count, returned_cursor=end_cursor,
                       reason='search_empty_page', query=query_str)
            return dict(nodes=nodes_with_ts, pages=pages, next_slices=[], was_split=False,
                        completed=False, deferred_exc=None, uncovered=gap)
        # On page 1 of a slice with >950 matches, keep page 1 nodes and split into disjoint sub-slices.
        if cur.get('cursor') is None and repo_count > SEARCH_SPLIT_THRESHOLD:
            subs = split_search_slice(cur, allow_time_split=repo_count > SEARCH_MAX_PER_SLICE,
                                      observed_stars=max((merged_count(n.get('stargazerCount')) or 0
                                                          for n in raw_nodes), default=None))
            if subs:
                was_split = True
                return dict(
                    nodes=nodes_with_ts, pages=pages, next_slices=subs,
                    was_split=True, completed=False, deferred_exc=None,
                )
            # At the smallest geometry 951..1000 remain fully pageable. Above
            # 1000, retain useful pages, then record the original uncovered slice.
        if ((raw_nodes and end_cursor in cursor_history)
                or (page_info.get('hasNextPage') and not end_cursor)):
            gap = dict(cur, repository_count=repo_count, returned_cursor=end_cursor,
                       reason='search_cursor_stalled', query=query_str)
            return dict(nodes=nodes_with_ts, pages=pages, next_slices=[], was_split=False,
                        completed=False, deferred_exc=None, uncovered=gap)
        cur['fetched'] = int(cur.get('fetched') or 0) + len(raw_nodes)
        has_next = bool(page_info.get('hasNextPage')) and bool(end_cursor)
        if not has_next or cur['fetched'] >= SEARCH_MAX_PER_SLICE or not raw_nodes:
            if repo_count > SEARCH_MAX_PER_SLICE:
                # Resume a legacy cursor against its unchanged query first. If it
                # reaches the cap, its children can start with fresh cursors.
                subs = split_search_slice(cur)
                if subs:
                    return dict(nodes=nodes_with_ts, pages=pages, next_slices=subs,
                                was_split=True, completed=False, deferred_exc=None)
                gap = dict(cur, cursor=end_cursor or cur.get('cursor'), repository_count=repo_count,
                           reason='search_result_cap', query=query_str)
                return dict(nodes=nodes_with_ts, pages=pages, next_slices=[], was_split=False,
                            completed=False, deferred_exc=None, uncovered=gap)
            completed = True
            return dict(
                nodes=nodes_with_ts, pages=pages, next_slices=[],
                was_split=False, completed=True, deferred_exc=None,
            )
        cur['cursor'] = end_cursor
        cursor_history.append(end_cursor)
        cur['cursor_history'] = list(cursor_history)

    return dict(
        nodes=nodes_with_ts, pages=pages, next_slices=[cur],
        was_split=was_split, completed=completed, deferred_exc=None,
    )


def _pending_registration_key(record):
    repo_id = record.get('_repository_id') or record.get('github_repo_id') or record.get('repo_id')
    return ('id', repo_id) if repo_id else ('name', str(record.get('project') or '').lower())


def _merge_pending_registration(*groups, preserve_commit=True):
    """Keep immutable identities once, retaining the first unresolved fixed commit."""
    records = {}
    for group in groups:
        for record in group:
            key = _pending_registration_key(record)
            previous = records.get(key)
            merged = dict(record)
            if previous is not None and preserve_commit:
                inventory = previous.get('_repo_inventory') or {}
                repository = inventory.get('repository') or {}
                head = (previous.get('_head_oid')
                        or (((repository.get('defaultBranchRef') or {}).get('target') or {}).get('oid')))
                if head:
                    merged['_head_oid'] = head
                    merged['project'] = previous['project']
                    if inventory:
                        merged['_repo_inventory'] = inventory
            records[key] = merged
    return sorted(records.values(), key=lambda row: (row.get('stars') is not None,
                  row.get('stars') or 0, row.get('merged_prs') or 0), reverse=True)


def _checkpoint_archive_registration(path, state, records):
    """Persist completed screen chunks before the archive queue can drop them."""
    pending = _merge_pending_registration(state.get('pending_registration') or [], records)
    updated = dict(state, pending_registration=pending)
    atomic_write_json(path, updated)
    state.update(updated)
    current = {_pending_registration_key(record) for record in records}
    return [record for record in pending if _pending_registration_key(record) in current]


def _search_star_priority(sl):
    """Compare actual star intervals across queues without changing queries/cursors."""
    low, high = _search_star_bounds(sl)
    # Old unsorted cursors finish unchanged after modern high-star supplementation.
    return bool(sl.get('legacy')), -high, -low


def search_repos_batch(state, state_path, screen_path, target_kept, page_size, screen_workers,
                       known_seen, stop_flag, log_path, *, max_pages_per_turn=3, max_pages_per_batch=200,
                       deferred_out=None, registered_projects=None, registered_ids=None, excluded_seen=None,
                       process_pool=None, quota_floor=0, min_stars=0, registered_names=None,
                       excluded_sources=None, parallel_slices=False):
    """Dispatch bounded single pages; the parent alone commits cursors and screening.

    A working copy keeps the last durable checkpoint intact on merge/write failure.
    In-flight slices block promotion to a lower star band, including legacy queues.
    """
    original_state = state
    state = deepcopy(state)
    _prepare_search_star_floor(state, min_stars)
    batch_excluded = set()
    kept, excluded = [], Counter()
    scanned_n = pages_done = skipped_known = peak_inflight = 0
    requests = points = unknown_requests = 0
    known_facts, seen_in_batch = {}, set()
    zero_ids = set()
    deferred_exc = None
    deferred_until = 0.0
    workers = process_pool.workers if process_pool is not None else max(1, int(screen_workers))
    end_day = date.fromisoformat(state['end_day']) if state.get('end_day') else None
    pending_futs = {}
    reserved = set()
    settled = set()
    broken_pool = False

    def _restore(sl, *, after_peers=False):
        key = 'priority_pending' if sl.get('priority') else 'pending'
        queue = state.setdefault(key, [])
        index = 0
        if after_peers:
            # A persistent ordinary page error must not starve independent slices
            # when only one worker is configured. Keep its exact query/cursor
            # behind its own band, ahead of any lower-star work.
            index = max((i + 1 for i, other in enumerate(queue)
                         if _search_star_priority(other) == _search_star_priority(sl)), default=0)
        queue.insert(index, sl)
        state['exhausted'] = False

    def _identity(sl):
        return build_search_query(sl), sl.get('cursor')

    def _pop_next_slice():
        # Never advance a band whose final slice is currently in flight.
        _apply_search_star_floor(state, min_stars)
        if not state.get('pending') and not pending_futs:
            _advance_search_tiers_if_needed(state, end_day=end_day, min_stars=min_stars)
        while True:
            choices = [(_search_star_priority(sl), key, i, sl)
                       for key in (('pending', 'priority_pending', 'remaining_pending') if min_stars
                                   else ('pending', 'priority_pending'))
                       for i, sl in enumerate(state.get(key) or ())]
            if not choices:
                return None
            # Stable ties retain historical work before new-day supplementation.
            band, key, index, sl = min(choices, key=lambda item: item[0])
            if pending_futs:
                if parallel_slices:
                    if any(bool(other.get('legacy')) != bool(sl.get('legacy'))
                           for other in pending_futs.values()):
                        return None
                elif any(_search_star_priority(other) != band
                         for other in pending_futs.values()):
                    return None
            state[key].pop(index)
            if _identity(sl) in reserved or _identity(sl) in settled:
                # Its existing owner will commit or requeue it exactly once.
                continue
            return sl

    def _count_stats(data):
        nonlocal requests, points, unknown_requests
        requests += int(data.get('requests', 0))
        points += int(data.get('points', 0))
        unknown_requests += int(data.get('unknown_requests', 0))

    def _defer(exc, until=None):
        nonlocal deferred_exc, deferred_until
        if isinstance(exc, HostDeferred):
            until = until or time.time() + float(exc.retry_after)
            if until >= deferred_until:
                deferred_until = until
                deferred_exc = HostDeferred(str(exc.url), max(0, until - time.time()))
        elif deferred_exc is None:
            deferred_exc = exc
        if process_pool is not None:
            process_pool.pause()

    def _consume_turn(out, sl, turn):
        nonlocal scanned_n, pages_done, skipped_known
        # Evaluate and write before moving the cursor. Any failure requeues this page.
        records, additions, exclusions, identities, facts = [], [], [], [], {}
        local_skipped = 0
        _, min_size = SEARCH_TIERS[int(sl['tier'])]
        positive_ids = {node.get('id') for node, _ in turn['nodes']
                        if (merged_count((node.get('pullRequests') or {}).get('totalCount')) or 0) > 0}
        for node, checked_at in turn['nodes']:
            low = node['nameWithOwner'].lower()
            repo_id = node.get('id')
            identity = repo_id or low
            if identity in zero_ids and merged_count((node.get('pullRequests') or {}).get('totalCount')) != 0:
                seen_in_batch.discard(identity)
                zero_ids.discard(identity)
            if identity in seen_in_batch or identity in identities:
                local_skipped += 1
                continue
            identities.append(identity)
            explicit_reason = _registered_exclusion(node['nameWithOwner'], repo_id, excluded_sources)
            if explicit_reason:
                logged = _explicit_exclusion_record(node['nameWithOwner'], repo_id, explicit_reason)
                if not _cached_exclusion(known_seen, logged):
                    records.append(logged)
                    batch_excluded.add(_exclusion_key(logged))
                local_skipped += 1
                continue
            name_known = low in (registered_projects or ())
            name_id = (registered_names or {}).get(low)
            name_conflict = bool(name_known and registered_names is not None and repo_id and name_id
                                 and repo_id != name_id and repo_id not in (registered_ids or ()))
            if name_conflict:
                _, logged, _ = evaluate_search_repo_node(node, checked_at=checked_at)
                logged.update(verdict='defer', reason='registered_name_identity_conflict')
                records.append(logged)
                local_skipped += 1
                continue
            if name_known or (repo_id and repo_id in (registered_ids or ())):
                local_skipped += 1
                _, logged, _ = evaluate_search_repo_node(node, checked_at=checked_at)
                logged['verdict'] = 'known'
                records.append(logged)
                facts[identity] = logged
                continue
            if low in known_seen:
                local_skipped += 1
                continue
            rec, logged, excl_key = evaluate_search_repo_node(
                node, min_size=min_size, checked_at=checked_at,
                merged_conflict=repo_id in positive_ids and
                merged_count((node.get('pullRequests') or {}).get('totalCount')) == 0)
            if _cached_exclusion(known_seen, logged):
                local_skipped += 1
                continue
            records.append(logged)
            if excl_key is None:
                additions.append((low, rec))
            else:
                exclusions.append((low, excl_key, _exclusion_key(logged)))
                if excl_key == 'zero_merged_prs':
                    zero_ids.add(identity)
        if turn.get('uncovered'):
            append_jsonl(log_path, dict(at=time.time(), event='search_uncovered_slice', slice=turn['uncovered']))
        out.write(''.join(json.dumps(row, ensure_ascii=False) + '\n' for row in records))
        out.flush()
        pages_done += turn['pages']
        state['split_slices'] = int(state.get('split_slices') or 0) + int(turn['was_split'])
        state['completed_slices'] = int(state.get('completed_slices') or 0) + int(turn['completed'])
        if turn.get('uncovered'):
            state.setdefault('uncovered_slices', []).append(turn['uncovered'])
        key = 'priority_pending' if sl.get('priority') else 'pending'
        state[key] = list(turn['next_slices']) + state.get(key, [])
        skipped_known += local_skipped
        scanned_n += len(additions) + len(exclusions)
        seen_in_batch.update(identities)
        known_facts.update(facts)
        kept.extend(rec for _, rec in additions)
        for low, reason, cache_key in exclusions:
            excluded[reason] += 1
            if cache_key:
                batch_excluded.add(cache_key)
        deferred = turn.get('deferred_exc')
        if deferred is not None:
            _defer(deferred)
        if turn.get('deferred'):
            data = turn['deferred']
            _defer(HostDeferred(data['url'], data['retry_after']), data.get('until'))

    owned_executor = ThreadPoolExecutor(max_workers=workers) if process_pool is None and workers > 1 else None
    if process_pool is not None and not stop_flag['stop']:
        process_pool.resume()
    try:
        with screen_path.open('a', encoding='utf-8') as out:
            while True:
                while (not stop_flag['stop'] and deferred_exc is None and len(kept) < target_kept
                       and pages_done + len(pending_futs) < max_pages_per_batch
                       and len(pending_futs) < workers):
                    sl = _pop_next_slice()
                    if sl is None:
                        break
                    try:
                        if process_pool is not None:
                            fut = process_pool.submit(sl, page_size)
                        elif owned_executor is not None:
                            fut = owned_executor.submit(_search_page_task, sl, page_size, stop_flag, quota_floor)
                        else:
                            from concurrent.futures import Future
                            fut = Future()
                            try:
                                fut.set_result(_search_page_task(sl, page_size, stop_flag, quota_floor))
                            except BaseException as exc:
                                fut.set_exception(exc)
                        pending_futs[fut] = sl
                        reserved.add(_identity(sl))
                        peak_inflight = max(peak_inflight, len(pending_futs))
                    except Exception as exc:
                        _restore(sl)
                        broken_pool = isinstance(exc, BrokenProcessPool)
                        _defer(exc)
                        break
                if not pending_futs:
                    break
                if stop_flag['stop'] and process_pool is not None:
                    process_pool.pause()
                done, _ = wait(pending_futs, timeout=0.1, return_when=FIRST_COMPLETED)
                # Harvest all already finished pages before dispatching anything else.
                for fut in done:
                    sl = pending_futs.pop(fut)
                    reserved.discard(_identity(sl))
                    try:
                        turn = fut.result()
                        _count_stats(turn.get('request_stats', {}))
                        for event in turn.get('events', ()):
                            append_jsonl(log_path, event)
                        if turn.get('stopped'):
                            _restore(sl)
                            continue
                        if turn.get('error') and 'nodes' not in turn:
                            raise RuntimeError(turn['error'])
                        _consume_turn(out, sl, turn)
                        settled.add(_identity(sl))
                        if turn.get('error'):
                            _defer(RuntimeError(turn['error']))
                    except KeyboardInterrupt as exc:
                        _count_stats(getattr(exc, 'search_request_stats', {}))
                        for event in getattr(exc, 'search_events', ()):
                            append_jsonl(log_path, event)
                        _restore(sl)
                        if not stop_flag['stop']:
                            _defer(RuntimeError('search page stopped'))
                    except Exception as exc:
                        _count_stats(getattr(exc, 'search_request_stats', {}))
                        for event in getattr(exc, 'search_events', ()):
                            append_jsonl(log_path, event)
                        _restore(sl, after_peers=not isinstance(exc, (BrokenProcessPool, HostDeferred))
                                 and not stop_flag['stop'])
                        broken_pool = broken_pool or isinstance(exc, BrokenProcessPool)
                        _defer(exc)
                        append_jsonl(log_path, dict(at=time.time(), event='search_slice_error',
                            slice=sl, error=f'{type(exc).__name__}: {str(exc)[:300]}'))
    finally:
        # On parent merge/log failure, drain and leave the old durable checkpoint intact.
        if pending_futs and process_pool is not None:
            process_pool.pause()
        if pending_futs:
            wait(pending_futs)
        if owned_executor is not None:
            owned_executor.shutdown(wait=True, cancel_futures=True)
        if broken_pool and process_pool is not None:
            process_pool.invalidate()

    _advance_search_tiers_if_needed(state, end_day=end_day, min_stars=min_stars)
    kept.sort(key=lambda row: (row.get('stars') is not None, row.get('stars') or 0,
                              row.get('merged_prs') is not None, row.get('merged_prs') or 0), reverse=True)
    state['pending_registration'] = _merge_pending_registration(state.get('pending_registration') or [], kept)
    current_keys = {_pending_registration_key(row) for row in kept}
    kept = [row for row in state['pending_registration'] if _pending_registration_key(row) in current_keys]
    state['pending_facts'] = _merge_pending_registration(
        state.get('pending_facts') or [], known_facts.values(), preserve_commit=False)
    save_repo_search_state(state_path, state)
    original_state.clear()
    original_state.update(state)
    known_seen.update(batch_excluded)
    if excluded_seen is not None:
        excluded_seen.update(batch_excluded)
    if deferred_exc is not None:
        if deferred_out is not None:
            deferred_out['exc'] = deferred_exc
        else:
            raise deferred_exc
    progress = search_progress(state)
    stats = dict(pages=pages_done, requests=requests, points=points, unknown_requests=unknown_requests,
        workers=workers, process_workers=workers if process_pool is not None else 0, peak_inflight=peak_inflight,
        skipped_known=skipped_known, tier=int(state.get('tier_idx', 0)),
        pending_slices=progress['search_pending_slices'],
        uncovered_slices=len(state.get('uncovered_slices') or ()),
        coverage_complete=progress['search_coverage_complete'],
        min_stars=progress['search_min_stars'],
        star_floor_deferred_slices=progress['search_star_floor_deferred_slices'],
        star_floor_deferred_crossing_slices=progress['search_star_floor_deferred_crossing_slices'],
        star_floor_next_band=progress['search_star_floor_next_band'],
        coverage_scope=progress['search_coverage_scope'],
        priority_pending_slices=len(state.get('priority_pending') or ()),
        star_bands=state.get('star_bands') or [tier[0] for tier in SEARCH_TIERS],
        completed_slices=int(state.get('completed_slices', 0)), exhausted=bool(state.get('exhausted', False)))
    return kept, excluded, scanned_n, stats


def _registered_sources_for_rows(store, rows):
    """Resolve this batch by immutable ID, retaining metadata and old names."""
    projects = sorted({row['project'].lower() for row in rows})
    repo_ids = sorted({row.get('_repository_id') or row.get('github_repo_id') or row.get('repo_id')
                       for row in rows} - {None, ''})
    if not projects:
        return {}
    where = 'project IN %s'
    args = ('GitHub', projects)
    if repo_ids:
        where = '(project IN %s OR github_repo_id IN %s)'
        args = ('GitHub', projects, repo_ids)
    registry = store.query(
        'SELECT source_id, project, github_repo_id, repo_meta FROM data_source_registry '
        'WHERE channel=%s AND ' + where, args,
    )
    by_name, by_id = defaultdict(list), defaultdict(list)
    for source in registry:
        meta = source.get('repo_meta') or {}
        if isinstance(meta, str):
            try:
                meta = json.loads(meta)
            except ValueError:
                meta = {}
        if isinstance(meta, dict) and (meta.get('source_identity') or {}).get('excluded') is True:
            continue
        by_name[source['project'].lower()].append(source)
        if source.get('github_repo_id'):
            by_id[source['github_repo_id']].append(source)
    sources = {}
    for row in rows:
        project = row['project'].lower()
        repo_id = row.get('_repository_id') or row.get('github_repo_id') or row.get('repo_id')
        matches = by_id.get(repo_id, ()) if repo_id else ()
        if len(matches) > 1:
            continue
        if not matches:
            matches = by_name.get(project, ())
            if len(matches) != 1 or (repo_id and matches[0].get('github_repo_id') not in (None, '', repo_id)):
                continue
        sources[project] = dict(matches[0])
    return sources


def register_screened_repos(work_dir, kept, shard_ids, pr_map, log_path, *, remaining_out=None,
                            registered_names=None, excluded_sources=None):
    """Register single-pass screened compliant repos directly into MySQL without re-querying GitHub."""
    actionable = []
    registered_repo_ids = set((registered_names or {}).values()) - {None, ''}
    for record in kept:
        repo_id = record.get('_repository_id') or record.get('github_repo_id') or record.get('repo_id')
        old_id = (registered_names or {}).get(str(record.get('project') or '').lower())
        explicit_reason = _record_exclusion(record, excluded_sources)
        if explicit_reason:
            append_jsonl(log_path, dict(at=time.time(), event='register_screened_deferred',
                **_explicit_exclusion_record(record.get('project'), repo_id, explicit_reason)))
            continue
        reason = ('zero_merged_prs' if record_count(record) == 0 else
                  'registered_name_identity_conflict' if old_id and repo_id and old_id != repo_id
                  and repo_id not in registered_repo_ids else None)
        if reason:
            append_jsonl(log_path, dict(at=time.time(), event='register_screened_deferred',
                                        project=record.get('project'), repo_id=repo_id, reason=reason))
        else:
            actionable.append(record)
    kept = _merge_pending_registration(actionable)
    if not kept:
        return 0, 0
    unique_rows = {}
    errors = {}
    for rec in kept:
        try:
            inv = rec.get('_repo_inventory') or {}
            repo_ev = inv.get('repository') or {}
            repo_id = rec.get('_repository_id') or rec.get('github_repo_id') or rec.get('repo_id')
            head_oid = (rec.get('_head_oid')
                        or (((repo_ev.get('defaultBranchRef') or {}).get('target') or {}).get('oid')))
            canon = public_project(repo_ev) if repo_ev else rec['project']
            row = candidate(canon, sha=head_oid)
            row['_mining_facts'] = {key: value for key, value in record_facts(rec).items() if value is not None}
            if repo_id:
                row['github_repo_id'] = repo_id
                row['_repository_id'] = repo_id
            if inv:
                row['_repo_inventory'] = inv
            first = unique_rows.setdefault(row['project'], row)
            if first['url'] != row['url'] or (
                    repo_id and first.get('_repository_id') and first['_repository_id'] != repo_id):
                raise ValueError('Conflicting canonical repository in single-pass batch')
        except (ValueError, TypeError, KeyError, AttributeError) as exc:
            errors[str(rec.get('project') or '').lower()] = str(exc)[:300]
            append_jsonl(log_path, dict(at=time.time(), event='register_screened_skip',
                                        project=rec.get('project'), error=str(exc)[:300]))
    rows = list(unique_rows.values())
    if not rows:
        if remaining_out is not None:
            remaining_out.extend(dict(rec, _registration_error=errors.get(
                str(rec.get('project') or '').lower(), 'No valid repository registration payload')) for rec in kept)
        return 0, 0

    registered_repos = 0
    pr_ack = 0
    with closing(Store()) as s:
        ids, failed = register_rows(s, rows, shard_ids=shard_ids)
        if failed:
            for idx, err in failed.items():
                errors[rows[idx]['project'].lower()] = str(err)[:300]
                append_jsonl(log_path, dict(at=time.time(), event='register_screened_failed',
                                            project=rows[idx]['project'], error=str(err)[:300]))
        ok_rows = [row for i, row in enumerate(rows) if i not in failed and ids[i]]
        registered_repos = len(ok_rows)
        if remaining_out is not None:
            successful = {row['project'].lower() for row in ok_rows}
            remaining_out.extend(dict(rec, _registration_error=errors.get(rec['project'].lower(),
                'Registration returned no candidate ID')) for rec in kept if rec['project'].lower() not in successful)
        # Ensure github_repo_id is populated on data_source_registry for every registered row (single batch lookup).
        if ok_rows:
            sources = _registered_sources_for_rows(s, ok_rows)
            for row in ok_rows:
                rid = row.get('_repository_id') or row.get('github_repo_id')
                source = sources.get(row['project'].lower())
                if rid and source and not source.get('github_repo_id'):
                    s.set_source_identity(source['source_id'], github_repo_id=rid)
                    source['github_repo_id'] = rid
            _append_repo_manifest(work_dir / 'daemon-repos.manifest.csv', ok_rows)
            save_repo_volumes(s, kept, sources)
    return registered_repos, pr_ack


def register_verified_repos(work_dir, kept, shard_ids, interval, pr_map, stop_flag, log_path):
    """Register newly verified repos via official discover_github.py --line repo with SSL retry.

    Legacy pr_map is accepted but never used to register PRs.
    """
    if not kept:
        return 0, 0
    tmp_csv = work_dir / f'.batch-repos-{os.getpid()}.csv'
    tmp_state = work_dir / f'.batch-repos-{os.getpid()}.state.json'
    manifest = work_dir / 'daemon-repos.manifest.csv'
    try:
        with tmp_csv.open('w', newline='', encoding='utf-8') as f:
            w = csv.DictWriter(f, ['project'])
            w.writeheader()
            for r in kept:
                w.writerow(dict(project=r['project']))
        env = dict(os.environ)
        env['DATACOLLECT_GRAPHQL_INTERVAL'] = str(interval)
        env['DATACOLLECT_HTTP_PACE_DIR'] = str(work_dir / 'pace')
        cmd = [
            sys.executable, str(ROOT / 'scripts' / 'discover_github.py'),
            '--projects-file', str(tmp_csv),
            '--line', 'repo', '--register',
            '--shard-ids', ','.join(str(x) for x in shard_ids),
            '--state', str(tmp_state),
            '--manifest', str(manifest),
        ]
        report, rc, stderr = _run_discover_subprocess(cmd, env, stop_flag, log_path, 'register_repos')
        registered_repos = int(((report or {}).get('discovered') or {}).get('registered', 0))
        if report is None:
            append_jsonl(log_path, dict(at=time.time(), event='register_repos_failed',
                                        count=len(kept), rc=rc, stderr=(stderr or '')[-300:]))
            return 0, 0

        # Re-query registry identity after the existing Repo-only discovery path.
        with closing(Store()) as s:
            sources = _registered_sources_for_rows(s, kept)
            save_repo_volumes(s, kept, sources)
        return registered_repos, 0
    finally:
        tmp_csv.unlink(missing_ok=True)
        tmp_state.unlink(missing_ok=True)


def _verified_repo_count(verified_with_gid):
    return len(verified_with_gid) - (
        1 if 'facebook/react' in verified_with_gid and 'react/react' in verified_with_gid else 0
    )


def select_mining_phase(verified_count, target_repos):
    """Legacy targets are progress markers, never permission to start PR mining."""
    return 'repo_target_reached' if target_repos > 0 and verified_count >= target_repos else 'repo_expand'


# Explicit historical-tool helpers remain for existing recovery tooling/tests.
# Ordinary mining below never calls these helpers or rewrites their state files.
def default_backfill_to(today_utc=None):
    base = today_utc if today_utc is not None else datetime.now(timezone.utc).date()
    return base - timedelta(days=1)


def next_backfill_chunk(cursor_end, backfill_from, chunk_days):
    """Return (chunk_start, chunk_end) walking backward, or None once exhausted."""
    if cursor_end < backfill_from:
        return None
    span = max(1, int(chunk_days))
    chunk_start = max(backfill_from, cursor_end - timedelta(days=span - 1))
    return chunk_start, cursor_end


def load_track1_cursor(cursor_path, backfill_from, backfill_to):
    if cursor_path.exists():
        data = json.loads(cursor_path.read_text(encoding='utf-8'))
        if not isinstance(data, dict) or not data.get('next_end_date'):
            raise ValueError('Invalid Track 1 cursor')
        return data
    return dict(
        backfill_from=backfill_from.isoformat(),
        backfill_to=backfill_to.isoformat(),
        next_end_date=backfill_to.isoformat(),
        completed_chunks=0,
        completed_hours=0,
        total_acknowledged=0,
        total_prs=0,
        exhausted=False,
        last_chunk=None,
        updated_at=time.time(),
    )


def prepare_track1(work_dir, cursor, projects, retry_failed=False, bounds=None):
    """Append new project names without changing slot numbers used by completed hours."""
    path = work_dir / 'track1-gharchive.state.json'
    names_path = work_dir / 'track1-projects.json'
    scope = archive_scope()
    if not path.exists() and (cursor.get('completed_hours') or names_path.exists()):
        raise ValueError('Missing Track 1 checkpoint; restore original before resuming')
    state = json.loads(path.read_text()) if path.exists() else dict(scope=scope, days={})
    if state.get('scope') != scope or not projects:
        raise ValueError('Track 1 scope changed or no verified projects')
    if 'track1' not in state:
        # Old cursors advanced over some gaps. Keep those out of ordinary scans.
        day = date.fromisoformat(cursor['next_end_date']) + timedelta(days=1)
        while day <= date.fromisoformat(cursor['backfill_to']):
            bits = state['days'].get(str(day), 0)
            for h in range(24):
                if not bits & (1 << h):
                    state.setdefault('failed', {})[f'{day}-{h}'] = dict(
                        deferred=True, error='Earlier cursor advanced without completion evidence')
            day += timedelta(days=1)
        legacy_hours = sum(bits.bit_count() for bits in state['days'].values())
        state['track1'] = dict(
            completed_hours=legacy_hours,
            total_acknowledged=cursor.get('total_acknowledged', 0),
            total_prs=cursor.get('total_prs', 0),
            legacy_hours=legacy_hours, legacy_cursor_hours=cursor.get('completed_hours', 0),
            rescanned_hours=0, legacy_recheck_ack=0, legacy_recheck_prs=0,
        )
        save_archive(path, state)
    if not names_path.exists() and state.get('coverage'):
        raise ValueError('Missing track1-projects.json; restore original project list')
    slots = json.loads(names_path.read_text()) if names_path.exists() else []
    if any(int(size) > len(slots) for size in state.get('coverage', {})):
        raise ValueError('Truncated Track 1 project list')
    active = [name if name in projects else None for name in slots]
    active.extend(sorted(projects.difference(slots)))
    if active != slots:
        save_archive(names_path, active)
    if retry_failed:
        for hour, failure in state.get('failed', {}).items():
            if bounds is None or str(bounds[0]) <= hour[:10] <= str(bounds[1]):
                failure.pop('deferred', None)
        save_archive(path, state)
    return state, len(active)


def track1_chunk(cursor, state, size, first, last, span, expand, rolling=False):
    """Reconcile even after a child or daemon exit between the two atomic writes."""
    cursor.update(state['track1'])
    cursor.update(backfill_from=str(first), backfill_to=str(last), project_slots=size)
    failed = state.get('failed', {})
    cursor['pending_acknowledged'] = sum(f.get('acknowledged', 0) for f in failed.values())
    cursor['pending_prs'] = sum(f.get('pr', 0) for f in failed.values())
    deferred = defaultdict(int)
    retry = defaultdict(int)
    for hour, failure in failed.items():
        day, h = hour.rsplit('-', 1)
        if rolling or failure.get('deferred'):
            deferred[day] |= 1 << int(h)
        else:
            retry[day] |= 1 << int(h)
    covered = state.get('coverage', {}).get(str(size), {})
    missing = partial = 0
    end = None
    day = last
    while day >= first:
        key = str(day)
        done = state['days'].get(key, 0)
        current = covered.get(key, 0)
        missing += (done & ~current).bit_count()
        holes = deferred[key]
        partial += holes.bit_count()
        satisfied = (current if expand else done) | holes
        if end is None and (retry[key] or satisfied != (1 << 24) - 1):
            end = day
        day -= timedelta(days=1)
    cursor.update(unconfirmed_hours=missing, deferred_hours=partial,
                  next_end_date=str(end or day), exhausted=end is None and not (partial or missing),
                  updated_at=time.time())
    if end and not rolling:
        # Keep the same window for its one retry even if its newest days just succeeded.
        for key in cursor.get('chunk_retries', {}):
            start, stop = map(date.fromisoformat, key.split('..'))
            if first <= start <= end <= stop <= last:
                cursor['next_end_date'] = str(stop)
                return start, stop
    return next_backfill_chunk(end or day, first, span)


def rolling_progress(cursor, state, size, first, last, span):
    """Close only fully accounted windows, even when older hours finished first."""
    window_end = min(last, date.fromisoformat(cursor.get('rolling_end_date', cursor['next_end_date'])))
    pending = track1_chunk(cursor, state, size, first, last, span, False, rolling=True)
    frontier = date.fromisoformat(cursor['next_end_date'])
    window_end = max(window_end, frontier)
    while window_end >= first:
        start, end = next_backfill_chunk(window_end, first, span)
        if frontier >= start:
            break
        key = f'{start}..{end}'
        failures = sum(str(start) <= h[:10] <= str(end) for h in state.get('failed', {}))
        if failures:
            gaps = cursor.setdefault('partial_chunks', [])
            if not any(item['chunk'] == key for item in gaps):
                gaps.append(dict(chunk=key, failed_hours=failures))
        else:
            cursor['completed_chunks'] += 1
        cursor.get('chunk_retries', {}).pop(key, None)
        window_end = start - timedelta(days=1)
    cursor['rolling_end_date'] = str(window_end)
    return next_backfill_chunk(window_end, first, span) if pending else None


def finish_rolling_scan(res, stopped):
    """An incomplete report must never be treated as exhaustion or retried as a week."""
    if stopped:
        return False
    expected = 24 * ((date.fromisoformat(res['to_date']) - date.fromisoformat(res['from_date'])).days + 1)
    accounted = sum(res[k] for k in ('completed_hours', 'skipped_hours', 'deferred_hours', 'failed_hours'))
    if res['outage'] or (res['failed_hours'] and not res['completed_hours']):
        res['pause_reason'] = 'all_hours_failed'
    elif accounted != expected or res['rc'] != int(bool(res['failed_hours'])):
        res['pause_reason'] = 'incomplete_child_report'
    return 'pause_reason' in res


def finish_track1_chunk(path, cursor, state, res, stopped):
    """Retry once. Hold systemic failures in place and defer only identified gaps."""
    first, last = date.fromisoformat(res['from_date']), date.fromisoformat(res['to_date'])
    key = f'{first}..{last}'
    retries = cursor.setdefault('chunk_retries', {})
    cursor['last_chunk'] = res
    if stopped:
        return False
    success = res['completed_hours'] + res['skipped_hours']
    failed = res['failed_hours']
    expected = 24 * ((last - first).days + 1)
    complete_report = (success + failed + res.get('deferred_hours', 0) == expected
                       and res['rc'] == int(bool(failed)))
    if complete_report and not failed:
        retries.pop(key, None)
        if not res.get('deferred_hours'):
            cursor['completed_chunks'] += 1
        return False
    if retries.get(key, 0) < 1:
        retries[key] = 1
        return False
    if not complete_report or not success:
        res['pause_reason'] = ('incomplete_child_report' if not complete_report else 'all_hours_failed')
        return True
    gaps = [hour for hour, failure in state.get('failed', {}).items()
            if not failure.get('deferred') and str(first) <= hour[:10] <= str(last)]
    if len(gaps) != failed:
        res['pause_reason'] = 'unaccounted_failed_hours'
        return True
    for hour in gaps:
        state['failed'][hour]['deferred'] = True
    save_archive(path, state)
    cursor.setdefault('partial_chunks', []).append(dict(chunk=key, failed_hours=failed))
    retries.pop(key, None)
    return False


def run_track1_backfill_chunk(work_dir, shard_ids, chunk_start, chunk_end, workers, stop_flag, log_path,
                              expand=False, rolling_days=0, progress=None):
    """Run a bounded window or stream one reverse scan across all remaining windows."""
    t0 = time.monotonic()
    state_path = work_dir / 'track1-gharchive.state.json'
    cmd = [
        sys.executable, str(ROOT / 'scripts' / 'discover_gharchive.py'),
        '--from', chunk_start.isoformat(),
        '--to', chunk_end.isoformat(),
        '--reverse', '--whitelist-db', '--filter-invalid', '--register',
        '--workers', str(max(1, int(workers))),
        '--shard-ids', ','.join(str(x) for x in shard_ids),
        '--state', str(state_path),
        '--coverage-projects', str(work_dir / 'track1-projects.json'),
    ]
    if expand:
        cmd.append('--expand-history')
    if rolling_days:
        cmd.extend(['--rolling-days', str(rolling_days)])
    env = dict(os.environ)
    env['DATACOLLECT_SHARD_IDS'] = ','.join(str(x) for x in shard_ids)
    env['DATACOLLECT_HTTP_PACE_DIR'] = str(work_dir / 'pace')

    proc = subprocess.Popen(
        cmd, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT if rolling_days else subprocess.PIPE, text=True,
        start_new_session=True,
    )
    _ACTIVE_CHILD['proc'] = proc
    try:
        # The stop signal could have arrived between Popen and publishing the child.
        if stop_flag.get('stop') and proc.poll() is None:
            os.killpg(proc.pid, signal.SIGTERM)
        if not rolling_days:
            stdout, stderr = proc.communicate()
        else:
            # Do not buffer years of per-hour output in communicate().
            stdout = ''
            tail = deque(maxlen=8)
            with proc.stdout:
                for line in proc.stdout:
                    try:
                        record = json.loads(line)
                    except ValueError:
                        tail.append(line[-1200:])
                        continue
                    if 'hourly_totals' in record:
                        stdout = line
                    elif 'rolling_window' in record:
                        append_jsonl(log_path, dict(at=time.time(), event='track1_window_opened', **record))
                    elif 'hour' in record:
                        if 'error' in record:
                            tail.append(line[-1200:])
                            append_jsonl(log_path, dict(at=time.time(), event='track1_hour_error', issue=record))
                        if 'complete' in record or set(record) == {'hour', 'error'}:
                            progress(record['hour'])
            proc.wait()
            stderr = ''.join(tail)
    except BaseException:
        if proc.poll() is None:
            os.killpg(proc.pid, signal.SIGTERM)
        proc.wait()
        raise
    finally:
        _ACTIVE_CHILD['proc'] = None

    elapsed_s = round(time.monotonic() - t0, 2)
    hourly_totals = {}
    for line in reversed((stdout or '').splitlines()):
        line = line.strip()
        if line.startswith('{') and '"hourly_totals"' in line:
            try:
                hourly_totals = json.loads(line).get('hourly_totals') or {}
                break
            except ValueError:
                pass
    completed_hours = int(hourly_totals.get('completed_hours', 0))
    failed_hours = int(hourly_totals.get('failed_hours', 0))
    skipped_hours = int(hourly_totals.get('skipped_hours', 0))
    acknowledged = int(hourly_totals.get('acknowledged', 0))
    pr_count = int(hourly_totals.get('pr', 0))
    for line in (() if rolling_days else (stderr or '').splitlines()):
        try:
            issue = json.loads(line)
        except ValueError:
            continue
        if isinstance(issue, dict) and issue.get('hour') and issue.get('error'):
            append_jsonl(log_path, dict(at=time.time(), event='track1_hour_error', issue=issue))
    return dict(
        from_date=chunk_start.isoformat(),
        to_date=chunk_end.isoformat(),
        completed_hours=completed_hours,
        failed_hours=failed_hours,
        skipped_hours=skipped_hours,
        acknowledged=acknowledged,
        pr=pr_count,
        over_limit=int(hourly_totals.get('over_limit', 0)),
        bot_pr=int(hourly_totals.get('bot_pr', 0)),
        not_in_whitelist=int(hourly_totals.get('not_in_whitelist', 0)),
        elapsed_s=elapsed_s,
        prs_per_hour=int(round(acknowledged * 3600 / elapsed_s)) if elapsed_s > 0 else 0,
        rc=proc.returncode,
        deferred_hours=int(hourly_totals.get('deferred_hours', 0)),
        **({'outage': bool(hourly_totals.get('outage'))} if rolling_days else {}),
        stderr_tail=(stderr or '')[-1200:] if proc.returncode or failed_hours else '',
    )


def check_status(work_dir):
    pid_path = work_dir / 'daemon.pid'
    status_path = work_dir / 'daemon.status.json'
    cursor_path = work_dir / 'track1-backfill-cursor.json'
    pid = None
    alive = False
    if pid_path.exists():
        try:
            pid = int(pid_path.read_text().strip())
            os.kill(pid, 0)
            alive = True
        except (ValueError, ProcessLookupError, PermissionError):
            alive = False
    status = json.loads(status_path.read_text(encoding='utf-8')) if status_path.exists() else {}
    track1_backfill = None
    if cursor_path.exists():
        try:
            track1_backfill = json.loads(cursor_path.read_text(encoding='utf-8'))
        except (ValueError, OSError):
            track1_backfill = None
    try:
        _, verified, src_n, cands = load_registered()
        with closing(Store()) as s:
            pr_repos = s.query("SELECT COUNT(DISTINCT source_id) AS n FROM data_candidate WHERE kind='pr'")[0]['n']
        db_info = dict(
            registered_repos=src_n,
            verified_with_gid=_verified_repo_count(verified),
            repos_with_pr_candidates=pr_repos,
            candidates=cands,
        )
    except Exception as exc:
        db_info = dict(error=str(exc))
    payload = dict(pid=pid, alive=alive, db=db_info, daemon=status)
    if track1_backfill is not None:
        payload['track1_backfill'] = track1_backfill
    print(json.dumps(payload, ensure_ascii=False, indent=2, default=str))


def stop_daemon(work_dir):
    pid_path = work_dir / 'daemon.pid'
    if not pid_path.exists():
        print(json.dumps(dict(stopped=False, reason='no_pid_file')))
        return 0
    pid = int(pid_path.read_text().strip())
    try:
        os.kill(pid, signal.SIGTERM)
    except ProcessLookupError:
        pid_path.unlink(missing_ok=True)
        print(json.dumps(dict(stopped=True, pid=pid, note='already_exited')))
        return 0
    for _ in range(150):
        time.sleep(0.5)
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            pid_path.unlink(missing_ok=True)
            print(json.dumps(dict(stopped=True, pid=pid)))
            return 0
    print(json.dumps(dict(stopped=False, pid=pid, reason='timeout_waiting_for_exit')))
    return 1


from datacollect.repo_policy import grouped_command


@grouped_command
def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument('--work-dir', type=Path, default=ROOT / 'work' / 'mining')
    parser.add_argument('--shard-ids', default='1', help='Target shard IDs (default 1)')
    parser.add_argument('--batch-screen', type=int, default=500, help='Repos to GraphQL-verify per cycle')
    parser.add_argument('--gharchive-days', type=int, default=3, help='Days per GH Archive backward backfill')
    parser.add_argument('--gharchive-every', type=int, default=0,
                        help='Also roll GH Archive every N cycles (0 = only when queue < batch-screen)')
    parser.add_argument('--prefetch-low-water', type=int, default=15000,
                        help='Trigger async background GH Archive refill when Track 2a queue drops below this count (0 disables async prefetch)')
    parser.add_argument('--repo-source', choices=('gharchive', 'search'), default='search',
                        help='Repository discovery: high-star-first GraphQL search (default) or explicit GH Archive hints')
    parser.add_argument('--search-page-size', type=int, default=50,
                        help='Repositories per GraphQL search page in --repo-source search mode (10..100, default 50)')
    parser.add_argument('--search-batch-kept', type=int, default=2000,
                        help='Target new compliant repos per cycle in --repo-source search mode (default 2000)')
    parser.add_argument('--min-prs', type=int, default=50, help='Legacy option, accepted but not used as a repository rejection rule')
    parser.add_argument('--min-stars', type=int, default=0,
                        help='Explicit repository-search star floor; lower slices stay resumable (default 0)')
    parser.add_argument('--mega-min-prs', type=int, default=500, help='Legacy option, accepted; this miner does not expand PRs')
    parser.add_argument('--pr-expand-repos', type=int, default=6, help='Legacy option, accepted; this miner does not expand PRs')
    parser.add_argument('--pr-pages', type=int, default=4, help='Legacy option, accepted; this miner does not expand PRs')
    parser.add_argument('--pr-workers', type=int, default=1, help='Legacy option, accepted; this miner does not expand PRs')
    parser.add_argument('--screen-workers', type=int, default=2, help='Concurrent GraphQL worker threads for Track 2a repo screening (default 2)')
    parser.add_argument('--search-processes', type=int, default=0,
                        help='Search-page child processes (1..16); 0 retains --screen-workers threads')
    parser.add_argument('--search-parallel-slices', action='store_true',
                        help='Allow concurrent dispatch across non-overlapping star ranges within modern or legacy queues')
    parser.add_argument('--interval', type=float, default=0.2, help='Serial GraphQL interval seconds')
    parser.add_argument('--quota-floor', type=int, default=300, help='Pause GraphQL when remaining points drop below this')
    parser.add_argument('--target-repos', type=int, default=0,
                        help='Stop after N verified repositories; never hands off to PR mining (0 = no target)')
    parser.add_argument('--gharchive-backfill-from', default='2015-01-01',
                        help='Legacy PR-backfill option, accepted but unused by Repo-only mining')
    parser.add_argument('--gharchive-backfill-to', default='',
                        help='Legacy PR-backfill option, accepted but unused by Repo-only mining')
    parser.add_argument('--gharchive-workers', type=int, default=6,
                        help='Worker processes for GH Archive repository-name discovery (default 6)')
    parser.add_argument('--gharchive-expand-history', action='store_true',
                        help='Legacy PR-backfill option, accepted; historical work is never reopened')
    parser.add_argument('--gharchive-retry-failed', action='store_true', help='Legacy PR-backfill option, accepted; historical work is never reopened')
    parser.add_argument('--gharchive-rolling', action='store_true',
                        help='Legacy PR-backfill option, accepted but unused by Repo-only mining')
    parser.add_argument('--gharchive-chunk-days', type=int, default=7,
                        help='Legacy PR-backfill option, accepted but unused by Repo-only mining')
    parser.add_argument('--once', action='store_true', help='Run one repository discovery cycle and exit')
    parser.add_argument('--status', action='store_true', help='Print live daemon and DB status')
    parser.add_argument('--stop', action='store_true', help='Stop the running daemon cleanly via SIGTERM')
    args = parser.parse_args(argv)

    work_dir = args.work_dir.resolve()
    work_dir.mkdir(parents=True, exist_ok=True)
    if args.status:
        check_status(work_dir)
        return 0
    if args.stop:
        return stop_daemon(work_dir)

    if args.target_repos < 0:
        parser.error('--target-repos must be >= 0')
    if args.gharchive_workers < 1:
        parser.error('--gharchive-workers must be >= 1')
    if not 0 <= args.search_processes <= 16:
        parser.error('--search-processes must be between 0 and 16')
    if args.search_processes and args.repo_source != 'search':
        parser.error('--search-processes requires --repo-source search')
    if args.search_parallel_slices and args.repo_source != 'search':
        parser.error('--search-parallel-slices requires --repo-source search')
    if args.quota_floor < 0:
        parser.error('--quota-floor must be >= 0')
    if args.min_stars < 0:
        parser.error('--min-stars must be >= 0')
    if args.min_stars and args.repo_source != 'search':
        parser.error('--min-stars requires --repo-source search')
    if args.screen_workers < 1:
        parser.error('--screen-workers must be >= 1')
    if args.gharchive_chunk_days < 1:
        parser.error('--gharchive-chunk-days must be >= 1')
    if not (10 <= args.search_page_size <= 100):
        parser.error('--search-page-size must be between 10 and 100')
    if args.search_batch_kept < 1:
        parser.error('--search-batch-kept must be >= 1')
    shard_ids = parse_shard_ids(args.shard_ids)
    os.environ['DATACOLLECT_SHARD_IDS'] = ','.join(str(x) for x in shard_ids)
    if not os.environ.get('DATACOLLECT_HTTP_PACE_DIR', '').strip():
        os.environ['DATACOLLECT_HTTP_PACE_DIR'] = str(work_dir / 'pace')
    Path(os.environ['DATACOLLECT_HTTP_PACE_DIR']).mkdir(parents=True, exist_ok=True)

    lock_path = work_dir / 'daemon.lock'
    lock_fd = lock_path.open('w')
    try:
        fcntl.flock(lock_fd.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        print(json.dumps(dict(error='daemon_already_running', lock=str(lock_path))), file=sys.stderr)
        return 2

    pid_path = work_dir / 'daemon.pid'
    status_path = work_dir / 'daemon.status.json'
    log_path = work_dir / 'daemon.jsonl'
    screen_path = work_dir / 'ecosystem-screen.jsonl'
    queue_path = work_dir / 'daemon-queue.csv'
    gh_state_path = work_dir / 'daemon-gharchive.state.json'
    search_state_path = work_dir / 'daemon-repo-search.state.json'
    archive_registration_path = work_dir / 'daemon-gharchive-registration.state.json'

    stop_flag = {'stop': False}
    search_pool = (SearchProcessPool(args.search_processes, args.quota_floor)
                   if args.search_processes else None)

    def _on_signal(signum, _frame):
        stop_flag['stop'] = True
        child = _ACTIVE_CHILD.get('proc')
        if child is not None and child.poll() is None:
            try:
                os.killpg(os.getpgid(child.pid), signal.SIGTERM)
            except OSError:
                try:
                    child.terminate()
                except OSError:
                    pass

    signal.signal(signal.SIGTERM, _on_signal)
    signal.signal(signal.SIGINT, _on_signal)

    pid_path.write_text(f'{os.getpid()}\n', encoding='utf-8')
    started_at = time.time()
    stop_reason = ''
    totals = Counter()
    pr_map_cache = {}
    cycle = 0
    prefetcher = AsyncGhArchivePrefetcher()
    mode_name = 'repo_only'
    search_state = None
    archive_registration = {}
    registered_ids = set()
    registered_names = {}
    excluded_sources = {}

    def write_status(phase, extra=None):
        payload = dict(
            pid=os.getpid(),
            phase=phase,
            mode=mode_name,
            shard_ids=list(shard_ids),
            started_at=started_at,
            updated_at=time.time(),
            cycles=cycle,
            totals=dict(totals),
            pending_registration=len((search_state if search_state is not None else
                                      archive_registration).get('pending_registration') or []),
        )
        if args.target_repos > 0:
            payload['target_repos'] = args.target_repos
        if extra:
            payload.update(extra)
        if search_state is not None:
            payload.update(search_progress(search_state))
        atomic_write_json(status_path, payload)

    try:
        screened = load_screened(screen_path, identities=True)
        search_screened = set(screened)
        all_reg, verified_with_gid, src_n, _ = load_registered(
            registered_ids=registered_ids, registered_names=registered_names, excluded_sources=excluded_sources)
        search_state = (load_repo_search_state(search_state_path, min_stars=args.min_stars)
                        if args.repo_source == 'search' else None)
        if args.repo_source == 'gharchive' and archive_registration_path.exists():
            archive_registration = json.loads(archive_registration_path.read_text(encoding='utf-8'))
        initial_archive_names = {str(record.get(key) or '').lower()
                                 for record in archive_registration.get('pending_registration') or []
                                 for key in ('project', 'input') if record.get(key)}
        seed_initial_queue(work_dir, queue_path, initial_archive_names, all_reg)
        if search_state is not None and (args.min_stars or search_state.get('star_floor_deferred')
                                         or 'min_stars' in search_state):
            _prepare_search_star_floor(search_state, args.min_stars)
            save_repo_search_state(search_state_path, search_state)
        write_status('started', dict(initial_db_repos=src_n, initial_screened=len(screened),
                                     repo_source=args.repo_source))
        append_jsonl(log_path, dict(at=time.time(), event='started', mode=mode_name,
                                    repo_source=args.repo_source,
                                    target_repos=args.target_repos,
                                    pid=os.getpid(), shard_ids=list(shard_ids),
                                    db_repos=src_n, screened=len(screened)))

        # Name deduplication is limited to this turn; historical exclusions are
        # reused only after a fresh ID and current reason have been established.
        while not stop_flag['stop']:
            cycle += 1
            cycle_t0 = time.monotonic()
            try:
                all_reg, verified_with_gid, src_n, _ = load_registered(
                    include_alias=False, registered_ids=registered_ids, registered_names=registered_names,
                    excluded_sources=excluded_sources)
                verified_count = _verified_repo_count(verified_with_gid)
                pending_facts = (search_state or {}).get('pending_facts') or []
                if pending_facts:
                    pending_facts = [record for record in pending_facts
                                     if not _record_exclusion(record, excluded_sources)]
                    if pending_facts:
                        with closing(Store()) as store:
                            save_repo_volumes(store, pending_facts, _registered_sources_for_rows(store, pending_facts))
                    search_state['pending_facts'] = []
                    save_repo_search_state(search_state_path, search_state)
                registration_state = search_state if search_state is not None else archive_registration
                pending_registration = registration_state.get('pending_registration') or []
                retried_archive_names = {str(record.get(key) or '').lower()
                                         for record in pending_registration
                                         for key in ('project', 'input') if record.get(key)}
                if pending_registration:
                    remaining = []
                    registered, _ = register_screened_repos(
                        work_dir, pending_registration, shard_ids, {}, log_path, remaining_out=remaining,
                        registered_names=registered_names, excluded_sources=excluded_sources)
                    registration_state['pending_registration'] = remaining
                    totals['registered_repos'] += registered
                    if search_state is not None:
                        save_repo_search_state(search_state_path, search_state)
                    else:
                        atomic_write_json(archive_registration_path, archive_registration)
                    if remaining:
                        append_jsonl(log_path, dict(at=time.time(), event='registration_pending',
                            count=len(remaining), projects=[rec['project'] for rec in remaining]))
                    all_reg, verified_with_gid, src_n, _ = load_registered(
                        include_alias=False, registered_ids=registered_ids, registered_names=registered_names,
                        excluded_sources=excluded_sources)
                    verified_count = _verified_repo_count(verified_with_gid)
                if select_mining_phase(verified_count, args.target_repos) == 'repo_target_reached':
                    stop_reason = 'repo_target_reached'
                    append_jsonl(log_path, dict(at=time.time(), event=stop_reason,
                                                verified_with_gid=verified_count,
                                                target_repos=args.target_repos))
                    break

                if 'react/react' in verified_with_gid:
                    verified_with_gid.add('facebook/react')
                if args.repo_source == 'search' and search_state is not None and search_state.get('exhausted'):
                    pending = search_state.get('pending_registration') or []
                    stop_reason = 'search_exhausted_with_pending_registration' if pending else 'search_exhausted'
                    if search_state.get('uncovered_slices'):
                        stop_reason = 'search_exhausted_with_uncovered_slices' + ('_and_pending_registration' if pending else '')
                    if search_state.get('star_floor_deferred') or search_state.get('star_floor_next_band'):
                        stop_reason = 'search_min_stars_reached' + ('_with_pending_registration' if pending else '')
                    append_jsonl(log_path, dict(at=time.time(), event=stop_reason,
                        pending_registration=len(pending), **search_progress(search_state)))
                    break
                # Track 2a Option B: Direct GraphQL permissive-license adaptive-slice search (zero GH Archive wait)
                if (args.repo_source == 'search'
                        and search_state is not None
                        and not search_state.get('exhausted')
                        and not stop_flag['stop']):
                    rl = graphql_quota(stop_flag, log_path, quota_floor=args.quota_floor)
                    if rl and (rl.get('ready_tokens') == 0 or (rl.get('remaining') is not None
                              and rl['remaining'] <= args.quota_floor)):
                        wait_s = max(30, float(rl.get('reset') or (time.time() + 45)) - time.time() + 15)
                        write_status('quota_cooldown', dict(
                            graphql_quota=rl, sleep_s=round(wait_s, 1),
                            repo_source='search', search_tier=search_state.get('tier_idx', 0),
                            db_repos=src_n, verified_with_gid=verified_count,
                        ))
                        append_jsonl(log_path, dict(
                            at=time.time(), event='quota_cooldown',
                            remaining=rl['remaining'], sleep_s=round(wait_s, 1),
                        ))
                        sleep_interruptible(wait_s, stop_flag)
                        continue

                    write_status('searching_repos', dict(
                        repo_source='search',
                        search_tier=search_state.get('tier_idx', 0),
                        search_page_size=args.search_page_size,
                        search_batch_kept=args.search_batch_kept,
                        screen_workers=args.screen_workers,
                        search_processes=args.search_processes,
                        search_parallel_slices=args.search_parallel_slices,
                        db_repos=src_n, verified_with_gid=verified_count,
                        graphql_remaining=rl['remaining'] if rl else None,
                    ))
                    retried_pending = list(search_state.get('pending_registration') or [])
                    known_seen = search_screened | all_reg | {rec['project'].lower() for rec in retried_pending}
                    deferred_out = {}
                    kept, excluded, screened_n, search_stats = search_repos_batch(
                        search_state, search_state_path, screen_path,
                        args.search_batch_kept, args.search_page_size, args.screen_workers,
                        known_seen, stop_flag, log_path, deferred_out=deferred_out,
                        registered_projects=all_reg, registered_ids=registered_ids, registered_names=registered_names,
                        excluded_sources=excluded_sources,
                        excluded_seen=search_screened, process_pool=search_pool, quota_floor=args.quota_floor,
                        min_stars=args.min_stars, parallel_slices=args.search_parallel_slices,
                    )
                    screened.update(search_screened)
                    totals['screened'] += screened_n
                    totals['kept_compliant'] += len(kept)
                    totals['search_pages'] += search_stats['pages']
                    totals['search_requests'] += search_stats.get('requests', 0)
                    totals['search_points'] += search_stats.get('points', 0)
                    totals['search_unknown_requests'] += search_stats.get('unknown_requests', 0)
                    totals['search_skipped_known'] += search_stats['skipped_known']
                    if search_state.get('pending_facts'):
                        with closing(Store()) as store:
                            facts = search_state['pending_facts']
                            save_repo_volumes(store, facts, _registered_sources_for_rows(store, facts))
                        search_state['pending_facts'] = []
                        save_repo_search_state(search_state_path, search_state)


                    reg_repos, reg_prs = 0, 0
                    if kept and not stop_flag['stop']:
                        write_status('registering_repos', dict(
                            repo_source='search', new_compliant_repos=len(kept),
                            search_tier=search_stats['tier'],
                            search_pending_slices=search_stats['pending_slices'],
                            db_repos=src_n, verified_with_gid=verified_count,
                        ))
                        remaining = []
                        reg_repos, reg_prs = register_screened_repos(
                            work_dir, kept, shard_ids, {}, log_path, remaining_out=remaining,
                            registered_names=registered_names, excluded_sources=excluded_sources,
                        )
                        totals['registered_repos'] += reg_repos
                        totals['registered_new_repo_prs'] += reg_prs
                        search_state['pending_registration'] = _merge_pending_registration(retried_pending, remaining)
                        save_repo_search_state(search_state_path, search_state)

                    _, _, src_n_after, cands_after = load_registered()
                    cycle_elapsed = round(time.monotonic() - cycle_t0, 2)
                    cycle_rec = dict(
                        at=time.time(), event='cycle_done', cycle=cycle,
                        repo_source='search',
                        cycle_elapsed_s=cycle_elapsed,
                        screened=screened_n, kept=len(kept),
                        registered_repos=reg_repos, registered_prs=reg_prs,
                        search_pages=search_stats['pages'],
                        search_requests=search_stats.get('requests', 0),
                        search_points=search_stats.get('points', 0),
                        search_unknown_requests=search_stats.get('unknown_requests', 0),
                        search_processes=args.search_processes,
                        search_parallel_slices=args.search_parallel_slices,
                        search_peak_inflight=search_stats.get('peak_inflight', 0),
                        search_skipped_known=search_stats['skipped_known'],
                        search_tier=search_stats['tier'],
                        search_pending_slices=search_stats['pending_slices'],
                        search_completed_slices=search_stats['completed_slices'],
                        excluded=dict(excluded),
                        db_repos=src_n_after,
                        db_candidates=cands_after,
                    )
                    append_jsonl(log_path, cycle_rec)
                    write_status('idle_between_cycles', dict(
                        repo_source='search',
                        search_tier=search_stats['tier'],
                        search_pending_slices=search_stats['pending_slices'],
                        db_repos=src_n_after,
                        db_candidates=cands_after,
                        last_cycle=cycle_rec,
                    ))
                    if deferred_out.get('exc') is not None:
                        raise deferred_out['exc']
                    if args.once:
                        break
                    sleep_interruptible(2.0, stop_flag)
                    continue

                archive_seen = set(retried_archive_names)
                queued_names = {}
                for record in load_queue(queue_path):
                    name = record['project'].lower()
                    if name not in archive_seen and name not in all_reg:
                        queued_names.setdefault(name, record)
                queue = list(queued_names.values())
                _harvest_prefetch(prefetcher, queue, queue_path, pr_map_cache,
                                  totals, log_path, cycle, archive_seen, all_reg)

                # Step 1: Roll historical GH Archive synchronously if queue is dry (or every N cycles),
                # otherwise kick off an async background prefetch when below the low-water mark.
                if len(queue) < args.batch_screen and not prefetcher.exhausted and not stop_flag['stop']:
                    if prefetcher.is_running() or prefetcher.has_result():
                        if prefetcher.is_running():
                            write_status('waiting_gharchive_prefetch', dict(
                                queue_remaining=len(queue), db_repos=src_n, verified_with_gid=verified_count,
                            ))
                            prefetcher.wait(stop_flag)
                        _harvest_prefetch(prefetcher, queue, queue_path, pr_map_cache,
                                          totals, log_path, cycle, archive_seen, all_reg)
                    else:
                        write_status('backfilling_gharchive', dict(queue_remaining=len(queue), db_repos=src_n,
                                                                   verified_with_gid=verified_count))
                        new_repos, pr_ack, new_pr_map, gh_summary = backfill_gharchive(
                            work_dir, gh_state_path, args.gharchive_days,
                            verified_with_gid, archive_seen, shard_ids, stop_flag, log_path,
                            gharchive_workers=args.gharchive_workers,
                        )
                        if gh_summary.get('exhausted'):
                            prefetcher.exhausted = True
                        else:
                            totals['gharchive_windows'] += 1
                        pr_map_cache.update(new_pr_map)
                        totals['gharchive_matched_prs_ack'] += pr_ack
                        existing_q = {r['project'].lower() for r in queue}
                        for r in new_repos:
                            if r['project'].lower() not in existing_q:
                                queue.append(r)
                                existing_q.add(r['project'].lower())
                        save_queue(queue_path, queue)
                        append_jsonl(log_path, dict(at=time.time(), event='gharchive_backfill', cycle=cycle, **gh_summary))
                elif (args.gharchive_every > 0 and cycle % args.gharchive_every == 0
                      and not prefetcher.is_running() and not prefetcher.has_result()
                      and not prefetcher.exhausted and not stop_flag['stop']):
                    write_status('backfilling_gharchive', dict(queue_remaining=len(queue), db_repos=src_n,
                                                               verified_with_gid=verified_count))
                    new_repos, pr_ack, new_pr_map, gh_summary = backfill_gharchive(
                        work_dir, gh_state_path, args.gharchive_days,
                        verified_with_gid, archive_seen, shard_ids, stop_flag, log_path,
                        gharchive_workers=args.gharchive_workers,
                    )
                    if gh_summary.get('exhausted'):
                        prefetcher.exhausted = True
                    else:
                        totals['gharchive_windows'] += 1
                    pr_map_cache.update(new_pr_map)
                    totals['gharchive_matched_prs_ack'] += pr_ack
                    existing_q = {r['project'].lower() for r in queue}
                    for r in new_repos:
                        if r['project'].lower() not in existing_q:
                            queue.append(r)
                            existing_q.add(r['project'].lower())
                    save_queue(queue_path, queue)
                    append_jsonl(log_path, dict(at=time.time(), event='gharchive_backfill', cycle=cycle, **gh_summary))
                elif (args.prefetch_low_water > 0 and not args.once and not stop_flag['stop']
                      and len(queue) < args.prefetch_low_water
                      and not prefetcher.is_running() and not prefetcher.has_result()
                      and not prefetcher.exhausted):
                    if prefetcher.start(
                        work_dir=work_dir, state_path=gh_state_path, days=args.gharchive_days,
                        verified_with_gid=verified_with_gid, screened=archive_seen,
                        shard_ids=shard_ids, stop_flag=stop_flag, log_path=log_path,
                        gharchive_workers=args.gharchive_workers,
                    ):
                        append_jsonl(log_path, dict(
                            at=time.time(), event='gharchive_prefetch_started', cycle=cycle,
                            queue_remaining=len(queue), low_water=args.prefetch_low_water,
                        ))

                if stop_flag['stop']:
                    break

                # Step 2: Check GitHub GraphQL quota before GraphQL work
                rl = graphql_quota(stop_flag, log_path, quota_floor=args.quota_floor, probe_single=True)
                if rl and (rl.get('ready_tokens') == 0 or (rl.get('remaining') is not None
                           and rl['remaining'] <= args.quota_floor)):
                    wait_s = max(30, float(rl.get('reset') or (time.time() + 45)) - time.time() + 15)
                    write_status('quota_cooldown', dict(graphql_quota=rl, sleep_s=round(wait_s, 1),
                                                        queue_remaining=len(queue), db_repos=src_n))
                    append_jsonl(log_path, dict(at=time.time(), event='quota_cooldown',
                                                remaining=rl['remaining'], sleep_s=round(wait_s, 1)))
                    sleep_interruptible(wait_s, stop_flag)
                    continue

                # Step 3: Track 2a - Screen & register next batch of new candidate repos
                screened_n, reg_repos, reg_prs = 0, 0, 0
                kept, excluded = [], Counter()
                remaining_queue = queue
                if queue and args.batch_screen > 0 and not stop_flag['stop']:
                    batch = queue[:args.batch_screen]
                    rest = queue[args.batch_screen:]
                    write_status('screening', dict(batch_size=len(batch), queue_remaining=len(rest),
                                                   screen_workers=args.screen_workers,
                                                   prefetch_active=prefetcher.is_running(),
                                                   db_repos=src_n, verified_with_gid=verified_count,
                                                   graphql_remaining=rl['remaining'] if rl else None))
                    screened_keys = set()
                    deferred_out = {}
                    known_facts = []
                    kept, excluded, screened_n = screen_batch(
                        batch, screen_path, args.interval, args.min_prs, args.min_stars, stop_flag, log_path,
                        screen_workers=args.screen_workers, screened_inputs=screened_keys,
                        deferred_out=deferred_out,
                        exclusion_cache=screened, registered_ids=registered_ids,
                        registered_names=registered_names, facts_out=known_facts, excluded_sources=excluded_sources,
                        checkpoint_kept=lambda records: _checkpoint_archive_registration(
                            archive_registration_path, archive_registration, records),
                    )
                    if known_facts:
                        with closing(Store()) as store:
                            save_repo_volumes(store, known_facts, _registered_sources_for_rows(store, known_facts))
                    remaining_queue = [r for r in batch if r['project'].lower() not in screened_keys] + rest
                    save_queue(queue_path, remaining_queue)
                    totals['screened'] += screened_n
                    totals['kept_compliant'] += len(kept)

                    if kept and not stop_flag['stop']:
                        write_status('registering_repos', dict(new_compliant_repos=len(kept),
                                                               queue_remaining=len(remaining_queue), db_repos=src_n))
                        remaining_registration = []
                        reg_repos, reg_prs = register_screened_repos(
                            work_dir, kept, shard_ids, pr_map_cache, log_path, registered_names=registered_names,
                            excluded_sources=excluded_sources, remaining_out=remaining_registration,
                        )
                        kept_ids = {_pending_registration_key(rec) for rec in kept}
                        unattempted = [rec for rec in archive_registration.get('pending_registration') or []
                                       if _pending_registration_key(rec) not in kept_ids]
                        archive_registration['pending_registration'] = _merge_pending_registration(
                            unattempted, remaining_registration)
                        atomic_write_json(archive_registration_path, archive_registration)
                        totals['registered_repos'] += reg_repos
                        totals['registered_new_repo_prs'] += reg_prs
                        for r in kept:
                            pr_map_cache.pop(r['project'].lower(), None)
                            pr_map_cache.pop(r['input'].lower(), None)
                    for k in screened_keys:
                        pr_map_cache.pop(k, None)
                    if deferred_out.get('exc') is not None:
                        raise deferred_out['exc']

                _, _, src_n_after, cands_after = load_registered()
                cycle_elapsed = round(time.monotonic() - cycle_t0, 2)
                cycle_rec = dict(
                    at=time.time(), event='cycle_done', cycle=cycle,
                    cycle_elapsed_s=cycle_elapsed,
                    screened=screened_n, kept=len(kept),
                    registered_repos=reg_repos, registered_prs=reg_prs,
                    excluded=dict(excluded),
                    queue_remaining=len(remaining_queue),
                    db_repos=src_n_after,
                    db_candidates=cands_after,
                )
                append_jsonl(log_path, cycle_rec)
                write_status('idle_between_cycles', dict(
                    queue_remaining=len(remaining_queue),
                    prefetch_active=prefetcher.is_running(),
                    db_repos=src_n_after,
                    db_candidates=cands_after,
                    last_cycle=cycle_rec,
                ))
                if args.once:
                    break
                sleep_interruptible(2.0, stop_flag)
            except HostDeferred as exc:
                wait_s = max(60.0, float(exc.retry_after) + 10.0)
                write_status('host_deferred', dict(sleep_s=round(wait_s, 1)))
                append_jsonl(log_path, dict(at=time.time(), event='host_deferred', sleep_s=round(wait_s, 1)))
                sleep_interruptible(wait_s, stop_flag)
            except KeyboardInterrupt:
                break
            except Exception as exc:
                append_jsonl(log_path, dict(at=time.time(), event='cycle_error',
                                            cycle=cycle, error=f'{type(exc).__name__}: {str(exc)[:400]}'))
                write_status('error_backoff', dict(error=f'{type(exc).__name__}: {str(exc)[:200]}'))
                sleep_interruptible(30.0, stop_flag)
    finally:
        stop_flag['stop'] = True
        if search_pool is not None:
            search_pool.close()
        prefetcher.join(timeout=30.0)
        write_status('stopped', dict(stop_reason=stop_reason))
        append_jsonl(log_path, dict(at=time.time(), event='stopped', pid=os.getpid(), totals=dict(totals)))
        pid_path.unlink(missing_ok=True)
        try:
            fcntl.flock(lock_fd.fileno(), fcntl.LOCK_UN)
        finally:
            lock_fd.close()
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
