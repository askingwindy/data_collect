"""Persistent background daemon for dual-track legal high-value GitHub mining.

Dual-track pipeline per cycle (strictly serial GitHub GraphQL, SSL-retry hardened):
  Track 1 (Horizontal Repo Expansion + Zero-API Historical GH Archive Backfill):
    - Roll backward through UTC GH Archive windows (zero GitHub API cost, in-memory
      streaming, per-hour SSL retry). Any merged PR belonging to an already-verified
      compliant repo (with ``github_repo_id``) is registered immediately into
      ``data_candidate(kind='pr', status='queued')``.
    - Batch-verify unscreened repos via serial GitHub GraphQL (25 repos/call, per-chunk
      SSL retry) for: original public non-fork non-mirror non-archived non-empty repo,
      explicit ``ALLOWED_SPDX`` license, and high-value volume bar.
    - Register newly verified compliant repos via ``discover_github.py --line repo
      --register --shard-ids <ids>`` (with automatic retry and startup reconciliation
      for any previously missed compliant repos).

  Track 2 (Vertical Mega-Repo Deep PR Pagination):
    - Interleave high-PR compliant repos (``merged_prs >= --mega-min-prs``) across
      programming languages so the PR candidate queue stays multi-language balanced.
    - Each cycle, paginate ``--pr-pages`` pages (100 merged PRs/page) for the next
      ``--pr-expand-repos`` unfinished mega-repos using ``discover_github.py --line pr
      --newest-first --prioritize --workers 1 --register --shard-ids <ids>``,
      checkpointed persistently in ``daemon-mega-pr.state.json``.
"""
import argparse
from collections import Counter, defaultdict, deque
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor, as_completed
from contextlib import closing
import csv
from datetime import date, datetime, timedelta, timezone
import fcntl
from itertools import islice
import json
import os
from pathlib import Path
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

from datacollect import github_auth
from datacollect.gharchive import read_hour
from datacollect.github_native import FIELDS, REPO_BATCH, candidate, graphql, public_project
from datacollect.http_client import HostDeferred, get_bytes
from datacollect.pipeline import register_rows
from datacollect.repository_licenses import ALLOWED_SPDX, BLOCKED_SPDX
from datacollect.search_plan import NON_ENGINEERING, PROHIBITED
from datacollect.store import Store
from scripts.catalog_projects import ASSETS
from scripts.discover_gharchive import archive_scope, save as save_archive

ROOT = Path(__file__).resolve().parents[1]
RESTRICTED_LIC_TERMS = (
    'business source', 'server side public', 'elastic license',
    'commons clause', 'functional source',
)
_REPO_EVIDENCE_FIELDS = (
    'id', 'nameWithOwner', 'owner', 'isPrivate', 'isFork', 'isMirror', 'isArchived',
    'description', 'licenseInfo', 'defaultBranchRef', 'repositoryTopics',
)
SCREEN_REPO_FIELDS = (
    'id nameWithOwner owner{__typename} isPrivate isFork isMirror isArchived isDisabled '
    'description licenseInfo{spdxId name} defaultBranchRef{target{oid}} '
    'repositoryTopics(first:100){nodes{topic{name}}} '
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
    'description licenseInfo{spdxId name} defaultBranchRef{target{oid}} '
    'repositoryTopics(first:20){nodes{topic{name}}} '
    'stargazerCount diskUsage primaryLanguage{name}'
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
SEARCH_TIERS = (
    ('stars:>=20', 500),
    ('stars:10..19', 500),
    ('stars:5..9', 500),
    ('stars:2..4', 500),
    ('stars:1..1', 500),
)
SEARCH_SPLIT_THRESHOLD = 950
SEARCH_MAX_PER_SLICE = 1000
SEARCH_MIN_DATE = date(2008, 1, 1)
SEARCH_SIZE_SUBBANDS = ('500..1999', '2000..9999', '>=10000')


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


def _token_pool_active():
    return bool(os.environ.get('DATACOLLECT_GITHUB_TOKENS_FILE', '').strip())


def graphql_quota(stop_flag, log_path=None):
    if _token_pool_active():
        try:
            entries = github_auth._load_entries()
        except Exception as exc:
            if log_path is not None:
                append_jsonl(log_path, dict(at=time.time(), event='rate_limit_probe_skipped',
                                            error=f'{type(exc).__name__}: {str(exc)[:200]}'))
            return None
        if not entries:
            return None
        now = time.time()
        total_remaining = 0
        ready_tokens = 0
        earliest_reset = None
        for entry in entries:
            st = github_auth.read_token_state(entry['id'], 'graphql')
            rem = int(st.get('remaining', 5000))
            reset_at = float(st.get('reset_at', 0.0) or 0.0)
            if reset_at and now >= reset_at and rem <= 50:
                rem = 5000
            until = max(float(st.get('cooldown_until', 0.0) or 0.0),
                        float(st.get('secondary_until', 0.0) or 0.0))
            if until > now:
                earliest_reset = until if earliest_reset is None else min(earliest_reset, until)
                continue
            ready_tokens += 1
            total_remaining += rem
            if reset_at > now:
                earliest_reset = reset_at if earliest_reset is None else min(earliest_reset, reset_at)
        return dict(
            remaining=total_remaining if ready_tokens else 0,
            ready_tokens=ready_tokens,
            pool_size=len(entries),
            reset=earliest_reset if earliest_reset is not None else now + 60.0,
        )
    token = os.environ.get('DATACOLLECT_GITHUB_TOKEN', '').strip()
    if not token:
        return None
    try:
        raw = retry_network(
            lambda: get_bytes('https://api.github.com/rate_limit'),
            stop_flag, attempts=2, base_delay=2.0, label='rate_limit', log_path=log_path,
        )
        return json.loads(raw)['resources']['graphql']
    except HostDeferred:
        raise
    except Exception as exc:
        if log_path is not None:
            append_jsonl(log_path, dict(at=time.time(), event='rate_limit_probe_skipped',
                                        error=f'{type(exc).__name__}: {str(exc)[:200]}'))
        return None


def load_screened(path):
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
                for k in ('input', 'project'):
                    v = rec.get(k)
                    if isinstance(v, str) and v:
                        done.add(v.lower())
    return done


def load_registered(*, include_alias=True):
    """Return (all_registered_lower, verified_with_gid_lower, total_sources, cand_summary)."""
    with closing(Store()) as s:
        rows = s.query('SELECT project, github_repo_id FROM data_source_registry')
        all_reg = {r['project'].lower() for r in rows}
        verified = {r['project'].lower() for r in rows if r['github_repo_id']}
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


def build_mega_pr_pool(work_dir, screen_path, verified_with_gid, min_prs):
    """Build a language-interleaved list of compliant registered repos with merged_prs >= min_prs."""
    repos = {}  # lower -> dict(project, lang, merged_prs, stars)

    flagship = work_dir / 'flagship-both.csv'
    if flagship.exists():
        with flagship.open(encoding='utf-8', newline='') as f:
            for r in csv.DictReader(f):
                p = (r.get('project') or '').strip()
                low = p.lower()
                if low == 'facebook/react':
                    low = 'react/react'
                if low not in verified_with_gid:
                    continue
                prs = int(r.get('merged_prs') or 0)
                if prs >= min_prs:
                    repos[low] = dict(
                        project='react/react' if low == 'react/react' else p,
                        lang=(r.get('primary_language') or 'Other').strip() or 'Other',
                        merged_prs=prs,
                        stars=int(r.get('stars') or 0),
                    )

    if screen_path.exists():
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
                p = r['project'].strip()
                low = p.lower()
                if low not in verified_with_gid or low in repos:
                    continue
                prs = int(r.get('merged_prs') or 0)
                if prs >= min_prs:
                    repos[low] = dict(
                        project=p,
                        lang=(r.get('lang') or 'Other').strip() or 'Other',
                        merged_prs=prs,
                        stars=int(r.get('stars') or 0),
                    )

    # Interleave across languages (highest merged_prs first within each language)
    by_lang = defaultdict(list)
    for info in repos.values():
        by_lang[info['lang']].append(info)
    queues = []
    for lang, items in sorted(by_lang.items(), key=lambda kv: (-len(kv[1]), kv[0])):
        items.sort(key=lambda x: (-x['merged_prs'], -x['stars'], x['project'].lower()))
        queues.append(deque(items))

    interleaved = []
    while queues:
        next_queues = []
        for q in queues:
            interleaved.append(q.popleft())
            if q:
                next_queues.append(q)
        queues = next_queues
    return interleaved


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


def expand_mega_prs(work_dir, screen_path, verified_with_gid, shard_ids, interval,
                    min_prs, repo_count, pages_per_repo, pr_workers, stop_flag, log_path):
    """Paginate deep merged PRs for the next batch of unfinished multi-language mega-repos."""
    t0 = time.monotonic()
    pool = build_mega_pr_pool(work_dir, screen_path, verified_with_gid, min_prs)
    if not pool:
        return dict(pool_size=0, picked=0, pr_registered=0, pages=0, elapsed_s=0.0)

    pr_state_path = work_dir / 'daemon-mega-pr.state.json'
    pr_manifest_path = work_dir / 'daemon-mega-pr.manifest.csv'
    rr_path = work_dir / 'daemon-pr-rr.json'

    completed = set()
    if pr_state_path.exists():
        try:
            st = json.loads(pr_state_path.read_text(encoding='utf-8'))
            for name, info in (st.get('progress') or {}).items():
                if info.get('complete'):
                    completed.add(name.lower())
        except ValueError:
            pass

    unfinished = [r for r in pool if r['project'].lower() not in completed]
    if not unfinished:
        return dict(pool_size=len(pool), unfinished=0, picked=0, pr_registered=0, pages=0, elapsed_s=0.0)

    rr = json.loads(rr_path.read_text(encoding='utf-8')) if rr_path.exists() else {}
    offset = int(rr.get('offset', 0)) % len(unfinished)
    ordered = unfinished[offset:] + unfinished[:offset]
    picked = ordered[:repo_count]

    tmp_csv = work_dir / f'.mega-pr-slice-{os.getpid()}.csv'
    try:
        with tmp_csv.open('w', newline='', encoding='utf-8') as f:
            w = csv.DictWriter(f, ['project'])
            w.writeheader()
            for r in picked:
                w.writerow(dict(project=r['project']))

        env = dict(os.environ)
        env['DATACOLLECT_GRAPHQL_INTERVAL'] = str(interval)
        env['DATACOLLECT_HTTP_PACE_DIR'] = str(work_dir / 'pace')
        cmd = [
            sys.executable, str(ROOT / 'scripts' / 'discover_github.py'),
            '--projects-file', str(tmp_csv),
            '--line', 'pr', '--newest-first', '--prioritize',
            '--pages', str(pages_per_repo),
            '--workers', str(pr_workers), '--register',
            '--shard-ids', ','.join(str(x) for x in shard_ids),
            '--state', str(pr_state_path),
            '--manifest', str(pr_manifest_path),
        ]
        try:
            report, rc, stderr = _run_discover_subprocess(cmd, env, stop_flag, log_path, 'mega_pr_expand')
        finally:
            # Always advance round-robin offset so a heavy repo hitting HostDeferred
            # rotates smoothly instead of hammering the same 6 repos back-to-back.
            rr['offset'] = (offset + len(picked)) % max(1, len(unfinished))
            rr['updated_at'] = time.time()
            atomic_write_json(rr_path, rr)
        elapsed_s = round(time.monotonic() - t0, 2)
        disc = (report or {}).get('discovered') or {}
        traffic = (report or {}).get('traffic') or {}
        errs = (report or {}).get('errors') or []
        pr_reg = int(disc.get('registered', 0))
        cost = int(traffic.get('graphql_cost', 0))
        return dict(
            pool_size=len(pool),
            unfinished=len(unfinished),
            picked=len(picked),
            projects=[r['project'] for r in picked],
            pr_registered=pr_reg,
            pages=int(disc.get('pages', 0)),
            likely_short=int(disc.get('likely_short', 0)),
            over_limit=int(disc.get('over_limit', 0)),
            graphql_cost=cost,
            elapsed_s=elapsed_s,
            prs_per_s=round(pr_reg / elapsed_s, 2) if elapsed_s > 0 else 0.0,
            prs_per_hour=int(round(pr_reg * 3600 / elapsed_s)) if elapsed_s > 0 else 0,
            pts_per_hour=int(round(cost * 3600 / elapsed_s)) if elapsed_s > 0 else 0,
            errors=len(errs),
            rc=rc,
            stderr_tail=(stderr or '')[-200:] if rc and not report else '',
        )
    finally:
        tmp_csv.unlink(missing_ok=True)


def _fetch_gharchive_hour(hour_key):
    """Spawn-safe worker: fetch and parse one UTC GH Archive hour without touching DB."""
    last_err = None
    for idx in range(3):
        try:
            _, pulls, counts = read_hour(hour_key, None, lambda _line, _msg: None)
            return hour_key, {p: sorted(nums) for p, nums in pulls.items()}, dict(counts), None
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
    """Keep all c>=2 repos first (most_common), then fill with c==1 up to target_repos."""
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
    """Stream N UTC days backward from GH Archive (0 GitHub API cost, concurrent workers)."""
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
    new_pr_numbers = defaultdict(set)
    matched_existing = {}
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
            if low in verified_with_gid:
                for n in nums:
                    matched_existing[(low, n)] = candidate(proj, number=n)
            elif low not in screened:
                if PROHIBITED.search(proj) or NON_ENGINEERING.search(proj) or ASSETS.search(proj):
                    continue
                new_pr_counts[proj] += len(nums)
                if len(new_pr_numbers[low]) < 200:
                    new_pr_numbers[low].update(nums)

    workers = min(max(1, int(gharchive_workers)), 16)
    if workers <= 1 or len(hour_keys) <= 1:
        for hour_key in hour_keys:
            if stop_flag['stop']:
                break
            try:
                _, pulls, counts = retry_network(
                    lambda hk=hour_key: read_hour(hk, None, lambda _line, _msg: None),
                    stop_flag, attempts=3, base_delay=3.0, label=f'gharchive:{hour_key}', log_path=log_path,
                )
                _consume_hour(hour_key, pulls, counts, None)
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
    if matched_existing and not stop_flag['stop']:
        rows = [matched_existing[k] for k in sorted(matched_existing)]
        with closing(Store()) as s:
            it = iter(rows)
            while batch := list(islice(it, 200)):
                ids, _ = register_rows(s, batch, shard_ids=shard_ids)
                pr_ack += sum(1 for x in ids if x)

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
    return new_repos, pr_ack, new_pr_numbers, summary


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
                 screen_workers=1, screened_inputs=None, deferred_out=None):
    """Verify repos in REPO_BATCH (20) single-pass GraphQL calls with concurrent workers.

    Each kept record includes ``github_repo_id``, ``_repository_id`` and ``_repo_inventory``
    matching ``discover_github.py --line repo`` so callers can register directly without a
    second GraphQL pass. Only the main thread writes JSONL.
    """
    kept = []
    excluded = Counter()
    screened_n = 0
    batch_size = REPO_BATCH
    chunks = [candidates[i:i + batch_size] for i in range(0, len(candidates), batch_size)]
    workers = max(1, int(screen_workers))
    deferred_exc = None

    def _process_chunk(out, chunk, aliases, resp, checked_at):
        nonlocal screened_n
        meta = {r['project']: r for r in chunk}
        for alias, orig in aliases.items():
            r = resp.get(alias)
            src = meta[orig]
            if not r:
                rec = dict(input=orig, verdict='exclude', reason='not_found')
                excluded['not_found'] += 1
                jsonl_rec = rec
            else:
                canon = r['nameWithOwner']
                spdx = (r.get('licenseInfo') or {}).get('spdxId') or ''
                lic_name = (r.get('licenseInfo') or {}).get('name') or ''
                merged = (r.get('pullRequests') or {}).get('totalCount') or 0
                lang = (r.get('primaryLanguage') or {}).get('name') or ''
                stars = r.get('stargazerCount') or 0
                disk_kb = r.get('diskUsage') or 0
                head_oid = ((r.get('defaultBranchRef') or {}).get('target') or {}).get('oid')
                rec = dict(
                    input=orig, project=canon, repo_id=r.get('id'),
                    stars=stars, disk_kb=disk_kb, lang=lang,
                    spdx=spdx, license_name=lic_name, merged_prs=merged,
                    archive_prs_window=src.get('archive_prs', 0),
                )
                low_spdx = spdx.lower().strip()
                if r['isPrivate'] or r['isFork'] or r['isMirror'] or not head_oid:
                    rec.update(verdict='exclude', reason='not_original_public_or_empty')
                    excluded['not_original_public'] += 1
                    jsonl_rec = rec
                elif r['isArchived'] or r['isDisabled']:
                    rec.update(verdict='exclude', reason='archived_or_disabled')
                    excluded['archived_or_disabled'] += 1
                    jsonl_rec = rec
                elif PROHIBITED.search(canon) or NON_ENGINEERING.search(canon) or ASSETS.search(canon):
                    rec.update(verdict='exclude', reason='prohibited_or_non_engineering')
                    excluded['prohibited_or_non_engineering'] += 1
                    jsonl_rec = rec
                elif low_spdx in BLOCKED_SPDX or any(k in lic_name.lower() for k in RESTRICTED_LIC_TERMS):
                    rec.update(verdict='exclude', reason=f'blocked_license:{spdx or lic_name}')
                    excluded['blocked_license'] += 1
                    jsonl_rec = rec
                elif low_spdx not in ALLOWED_SPDX:
                    rec.update(verdict='exclude', reason=f'unverified_license:{spdx or "none"}')
                    excluded['unverified_license'] += 1
                    jsonl_rec = rec
                elif merged >= min_prs or (stars >= min_stars and disk_kb >= 500):
                    repo_evidence = {k: v for k, v in r.items() if k in _REPO_EVIDENCE_FIELDS}
                    rec.update(verdict='keep', reason=spdx)
                    jsonl_rec = dict(rec)
                    # Attach single-pass registration payload on kept record only (not in JSONL).
                    rec['github_repo_id'] = r.get('id')
                    rec['_repository_id'] = r.get('id')
                    rec['_repo_inventory'] = dict(
                        repository=repo_evidence,
                        checked_at=checked_at,
                        github_repo_id=r.get('id'),
                    )
                    rec['_head_oid'] = head_oid
                    kept.append(rec)
                else:
                    rec.update(verdict='exclude', reason=f'low_volume:prs={merged},stars={stars}')
                    excluded['low_volume'] += 1
                    jsonl_rec = rec
            out.write(json.dumps(jsonl_rec, ensure_ascii=False) + '\n')
            screened_n += 1
            if screened_inputs is not None:
                screened_inputs.add(orig.lower())
                if rec.get('project'):
                    screened_inputs.add(rec['project'].lower())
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
    """Build GitHub Search qualifier string for a permissive-license repository slice."""
    tier_idx = int(slice_obj['tier'])
    stars_q, min_size = SEARCH_TIERS[tier_idx]
    size_q = slice_obj.get('size') or f'>={min_size}'
    return (
        f"license:{slice_obj['license']} fork:false archived:false "
        f"{stars_q} size:{size_q} created:{slice_obj['start']}..{slice_obj['end']}"
    )


def seed_tier_slices(tier_idx, end_day=None):
    """Generate newest-first date slices interleaved across SEARCH_LICENSES for a star tier."""
    if end_day is None:
        end_day = datetime.now(timezone.utc).date()
    per_license = []
    for lic in SEARCH_LICENSES:
        step = SEARCH_LICENSE_WINDOW_DAYS.get(lic, 90)
        slices = []
        cur_end = end_day
        while cur_end >= SEARCH_MIN_DATE:
            cur_start = max(SEARCH_MIN_DATE, cur_end - timedelta(days=step - 1))
            slices.append(dict(
                tier=int(tier_idx),
                license=lic,
                start=cur_start.isoformat(),
                end=cur_end.isoformat(),
                size=None,
                cursor=None,
                fetched=0,
            ))
            cur_end = cur_start - timedelta(days=1)
        per_license.append(slices)
    interleaved = []
    max_len = max((len(s) for s in per_license), default=0)
    for i in range(max_len):
        for s_list in per_license:
            if i < len(s_list):
                interleaved.append(s_list[i])
    return interleaved


def split_search_slice(slice_obj):
    """Split an over-950 search slice into disjoint sub-slices (date halves, then size bands)."""
    start_d = date.fromisoformat(slice_obj['start'])
    end_d = date.fromisoformat(slice_obj['end'])
    if start_d < end_d:
        mid = start_d + timedelta(days=(end_d - start_d).days // 2)
        base = dict(tier=int(slice_obj['tier']), license=slice_obj['license'],
                    size=slice_obj.get('size'), cursor=None, fetched=0)
        return [
            dict(base, start=(mid + timedelta(days=1)).isoformat(), end=end_d.isoformat()),
            dict(base, start=start_d.isoformat(), end=mid.isoformat()),
        ]
    if not slice_obj.get('size'):
        base = dict(tier=int(slice_obj['tier']), license=slice_obj['license'],
                    start=slice_obj['start'], end=slice_obj['end'], cursor=None, fetched=0)
        return [dict(base, size=band) for band in SEARCH_SIZE_SUBBANDS]
    return None


def _advance_search_tiers_if_needed(state, end_day=None):
    while not state.get('pending'):
        next_tier = int(state.get('tier_idx', 0)) + 1
        if next_tier >= len(SEARCH_TIERS):
            state['exhausted'] = True
            return state
        state['tier_idx'] = next_tier
        state['pending'] = seed_tier_slices(next_tier, end_day=end_day)
    state['exhausted'] = False
    return state


def load_repo_search_state(path, end_day=None):
    if path.exists():
        try:
            st = json.loads(path.read_text(encoding='utf-8'))
            if isinstance(st, dict) and 'pending' in st and 'tier_idx' in st:
                return _advance_search_tiers_if_needed(st, end_day=end_day)
        except (ValueError, OSError):
            pass
    if end_day is None:
        end_day = datetime.now(timezone.utc).date()
    st = dict(
        tier_idx=0,
        end_day=end_day.isoformat(),
        pending=seed_tier_slices(0, end_day=end_day),
        completed_slices=0,
        split_slices=0,
        exhausted=False,
        updated_at=time.time(),
    )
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


def _fetch_search_page(query_str, cursor, page_size, stop_flag, log_path):
    """Fetch one GraphQL repository search page with 502/504/timeout page-size halving."""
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
    for idx, sz in enumerate(sizes):
        if stop_flag['stop']:
            raise KeyboardInterrupt('stopped')
        for attempt in range(2):
            if stop_flag['stop']:
                raise KeyboardInterrupt('stopped')
            t0 = time.monotonic()
            checked_at = time.time()
            try:
                resp = graphql(gql_query, q=query_str, first=sz, after=cursor)
                return (resp.get('search') or {}), checked_at, time.monotonic() - t0
            except HostDeferred:
                raise
            except Exception as exc:
                last_exc = exc
                if _is_retryable_size_error(exc) and idx + 1 < len(sizes):
                    if log_path is not None:
                        append_jsonl(log_path, dict(
                            at=time.time(), event='search_page_halve',
                            from_size=sz, to_size=sizes[idx + 1],
                            error=f'{type(exc).__name__}: {str(exc)[:200]}',
                        ))
                    break
                if attempt + 1 < 2:
                    if log_path is not None:
                        append_jsonl(log_path, dict(
                            at=time.time(), event='transient_retry', label='search_page',
                            attempt=attempt + 1, sleep_s=4.0,
                            error=f'{type(exc).__name__}: {str(exc)[:200]}',
                        ))
                    sleep_interruptible(4.0, stop_flag)
                else:
                    if idx + 1 < len(sizes):
                        break
                    raise last_exc
    raise last_exc


def evaluate_search_repo_node(r, *, min_size=500, checked_at=0.0):
    """Evaluate a GraphQL search Repository node with identical compliance rules to screen_batch."""
    canon = r['nameWithOwner']
    spdx = (r.get('licenseInfo') or {}).get('spdxId') or ''
    lic_name = (r.get('licenseInfo') or {}).get('name') or ''
    lang = (r.get('primaryLanguage') or {}).get('name') or ''
    stars = r.get('stargazerCount') or 0
    disk_kb = r.get('diskUsage') or 0
    head_oid = ((r.get('defaultBranchRef') or {}).get('target') or {}).get('oid')
    rec = dict(
        input=canon, project=canon, repo_id=r.get('id'),
        stars=stars, disk_kb=disk_kb, lang=lang,
        spdx=spdx, license_name=lic_name, merged_prs=0,
        archive_prs_window=0, discovery_source='graphql_search',
    )
    low_spdx = spdx.lower().strip()
    if r.get('isPrivate') or r.get('isFork') or r.get('isMirror') or not head_oid:
        rec.update(verdict='exclude', reason='not_original_public_or_empty')
        return rec, rec, 'not_original_public'
    if r.get('isArchived') or r.get('isDisabled'):
        rec.update(verdict='exclude', reason='archived_or_disabled')
        return rec, rec, 'archived_or_disabled'
    if PROHIBITED.search(canon) or NON_ENGINEERING.search(canon) or ASSETS.search(canon):
        rec.update(verdict='exclude', reason='prohibited_or_non_engineering')
        return rec, rec, 'prohibited_or_non_engineering'
    if low_spdx in BLOCKED_SPDX or any(k in lic_name.lower() for k in RESTRICTED_LIC_TERMS):
        rec.update(verdict='exclude', reason=f'blocked_license:{spdx or lic_name}')
        return rec, rec, 'blocked_license'
    if low_spdx not in ALLOWED_SPDX:
        rec.update(verdict='exclude', reason=f'unverified_license:{spdx or "none"}')
        return rec, rec, 'unverified_license'
    if disk_kb < min_size:
        rec.update(verdict='exclude', reason=f'low_volume:disk_kb={disk_kb},stars={stars}')
        return rec, rec, 'low_volume'
    repo_evidence = {k: v for k, v in r.items() if k in _REPO_EVIDENCE_FIELDS}
    rec.update(verdict='keep', reason=spdx)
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


def _run_search_slice_turn(slice_obj, page_size, max_pages, stop_flag, log_path):
    """Worker: fetch up to max_pages of one search slice, returning nodes + continuation slices."""
    cur = dict(slice_obj)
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
        pages += 1
        raw_nodes = [n for n in (payload.get('nodes') or []) if isinstance(n, dict) and n.get('nameWithOwner')]
        for n in raw_nodes:
            nodes_with_ts.append((n, checked_at))
        repo_count = int(payload.get('repositoryCount') or 0)
        # On page 1 of a slice with >950 matches, keep page 1 nodes and split into disjoint sub-slices.
        if cur.get('cursor') is None and repo_count > SEARCH_SPLIT_THRESHOLD:
            subs = split_search_slice(cur)
            if subs:
                was_split = True
                return dict(
                    nodes=nodes_with_ts, pages=pages, next_slices=subs,
                    was_split=True, completed=False, deferred_exc=None,
                )
        cur['fetched'] = int(cur.get('fetched') or 0) + len(raw_nodes)
        page_info = payload.get('pageInfo') or {}
        end_cursor = page_info.get('endCursor')
        has_next = bool(page_info.get('hasNextPage')) and bool(end_cursor)
        if not has_next or cur['fetched'] >= SEARCH_MAX_PER_SLICE or not raw_nodes:
            completed = True
            return dict(
                nodes=nodes_with_ts, pages=pages, next_slices=[],
                was_split=False, completed=True, deferred_exc=None,
            )
        cur['cursor'] = end_cursor

    return dict(
        nodes=nodes_with_ts, pages=pages, next_slices=[cur],
        was_split=was_split, completed=completed, deferred_exc=None,
    )


def search_repos_batch(state, state_path, screen_path, target_kept, page_size, screen_workers,
                       known_seen, stop_flag, log_path, *, max_pages_per_turn=3, deferred_out=None):
    """Run concurrent GraphQL permissive-license search turns until target_kept new repos are found."""
    kept = []
    excluded = Counter()
    scanned_n = 0
    pages_done = 0
    skipped_known = 0
    deferred_exc = None
    workers = max(1, int(screen_workers))
    end_day = date.fromisoformat(state['end_day']) if state.get('end_day') else None

    def _consume_turn(out, slice_in, turn):
        nonlocal scanned_n, pages_done, skipped_known, deferred_exc
        pages_done += turn['pages']
        if turn['was_split']:
            state['split_slices'] = int(state.get('split_slices') or 0) + 1
        if turn['completed']:
            state['completed_slices'] = int(state.get('completed_slices') or 0) + 1
        if turn['next_slices']:
            # Put unfinished/split slices back at front so depth-first progress finishes slices promptly.
            state['pending'] = list(turn['next_slices']) + state['pending']
        if turn.get('deferred_exc') is not None and deferred_exc is None:
            deferred_exc = turn['deferred_exc']

        _, min_size = SEARCH_TIERS[int(slice_in['tier'])]
        for node, checked_at in turn['nodes']:
            low = node['nameWithOwner'].lower()
            if low in known_seen:
                skipped_known += 1
                continue
            known_seen.add(low)
            rec, jsonl_rec, excl_key = evaluate_search_repo_node(
                node, min_size=min_size, checked_at=checked_at,
            )
            out.write(json.dumps(jsonl_rec, ensure_ascii=False) + '\n')
            scanned_n += 1
            if excl_key is None:
                kept.append(rec)
            else:
                excluded[excl_key] += 1
        out.flush()

    def _pop_next_slice():
        _advance_search_tiers_if_needed(state, end_day=end_day)
        if not state['pending']:
            return None
        return state['pending'].pop(0)

    with screen_path.open('a', encoding='utf-8') as out:
        if workers <= 1:
            while len(kept) < target_kept and deferred_exc is None and not stop_flag['stop']:
                sl = _pop_next_slice()
                if sl is None:
                    break
                try:
                    turn = _run_search_slice_turn(sl, page_size, max_pages_per_turn, stop_flag, log_path)
                except KeyboardInterrupt:
                    state['pending'].insert(0, sl)
                    break
                except Exception as exc:
                    append_jsonl(log_path, dict(at=time.time(), event='search_slice_error',
                                                slice=sl, error=f'{type(exc).__name__}: {str(exc)[:300]}'))
                    state['pending'].append(sl)
                    continue
                _consume_turn(out, sl, turn)
        else:
            with ThreadPoolExecutor(max_workers=workers) as pool:
                pending_futs = {}
                for _ in range(workers):
                    if stop_flag['stop'] or len(kept) >= target_kept:
                        break
                    sl = _pop_next_slice()
                    if sl is None:
                        break
                    pending_futs[pool.submit(
                        _run_search_slice_turn, sl, page_size, max_pages_per_turn, stop_flag, log_path,
                    )] = sl
                while pending_futs:
                    fut = next(as_completed(list(pending_futs)))
                    sl = pending_futs.pop(fut)
                    try:
                        turn = fut.result()
                    except KeyboardInterrupt:
                        state['pending'].insert(0, sl)
                        continue
                    except Exception as exc:
                        append_jsonl(log_path, dict(at=time.time(), event='search_slice_error',
                                                    slice=sl, error=f'{type(exc).__name__}: {str(exc)[:300]}'))
                        state['pending'].append(sl)
                        continue
                    _consume_turn(out, sl, turn)
                    if deferred_exc is None and not stop_flag['stop'] and len(kept) < target_kept:
                        nxt = _pop_next_slice()
                        if nxt is not None:
                            pending_futs[pool.submit(
                                _run_search_slice_turn, nxt, page_size, max_pages_per_turn, stop_flag, log_path,
                            )] = nxt

    _advance_search_tiers_if_needed(state, end_day=end_day)
    save_repo_search_state(state_path, state)
    if deferred_exc is not None:
        if deferred_out is not None:
            deferred_out['exc'] = deferred_exc
        else:
            raise deferred_exc
    stats = dict(
        pages=pages_done,
        skipped_known=skipped_known,
        tier=int(state.get('tier_idx', 0)),
        pending_slices=len(state.get('pending') or ()),
        completed_slices=int(state.get('completed_slices', 0)),
        exhausted=bool(state.get('exhausted', False)),
    )
    return kept, excluded, scanned_n, stats


def register_screened_repos(work_dir, kept, shard_ids, pr_map, log_path):
    """Register single-pass screened compliant repos directly into MySQL without re-querying GitHub."""
    if not kept:
        return 0, 0
    unique_rows = {}
    for rec in kept:
        try:
            inv = rec.get('_repo_inventory') or {}
            repo_ev = inv.get('repository') or {}
            repo_id = rec.get('_repository_id') or rec.get('github_repo_id') or rec.get('repo_id')
            head_oid = (rec.get('_head_oid')
                        or (((repo_ev.get('defaultBranchRef') or {}).get('target') or {}).get('oid')))
            canon = public_project(repo_ev) if repo_ev else rec['project']
            row = candidate(canon, sha=head_oid)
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
            append_jsonl(log_path, dict(at=time.time(), event='register_screened_skip',
                                        project=rec.get('project'), error=str(exc)[:300]))
    rows = list(unique_rows.values())
    if not rows:
        return 0, 0

    registered_repos = 0
    pr_ack = 0
    with closing(Store()) as s:
        ids, failed = register_rows(s, rows, shard_ids=shard_ids)
        if failed:
            for idx, err in failed.items():
                append_jsonl(log_path, dict(at=time.time(), event='register_screened_failed',
                                            project=rows[idx]['project'], error=str(err)[:300]))
        ok_rows = [row for i, row in enumerate(rows) if i not in failed and ids[i]]
        registered_repos = len(ok_rows)
        # Ensure github_repo_id is populated on data_source_registry for every registered row (single batch lookup).
        if ok_rows:
            projs = [r['project'] for r in ok_rows]
            existing_src = {
                r['project'].lower(): (r['source_id'], r['github_repo_id'])
                for r in s.query(
                    'SELECT source_id, project, github_repo_id FROM data_source_registry '
                    'WHERE channel=%s AND project IN %s', ('GitHub', projs),
                )
            }
            for row in ok_rows:
                rid = row.get('_repository_id') or row.get('github_repo_id')
                info = existing_src.get(row['project'].lower())
                if rid and info and not info[1]:
                    s.set_source_identity(info[0], github_repo_id=rid)
            _append_repo_manifest(work_dir / 'daemon-repos.manifest.csv', ok_rows)

        # Attach matched PRs for confirmed repos with github_repo_id
        if pr_map and ok_rows:
            verified = set()
            projs = [r['project'] for r in ok_rows]
            for r in s.query('SELECT project, github_repo_id FROM data_source_registry '
                             'WHERE channel=%s AND project IN %s', ('GitHub', projs)):
                if r['github_repo_id']:
                    verified.add(r['project'].lower())
            matched_prs = []
            seen_pr = set()
            for rec in kept:
                low = (rec.get('project') or '').lower()
                if low not in verified:
                    continue
                orig_low = (rec.get('input') or low).lower()
                nums = pr_map.get(low) or pr_map.get(orig_low)
                if nums:
                    for n in sorted(nums):
                        key = (low, n)
                        if key not in seen_pr:
                            seen_pr.add(key)
                            matched_prs.append(candidate(low, number=n))
            it = iter(matched_prs)
            while batch := list(islice(it, 200)):
                p_ids, _ = register_rows(s, batch, shard_ids=shard_ids)
                pr_ack += sum(1 for x in p_ids if x)
    return registered_repos, pr_ack


def register_verified_repos(work_dir, kept, shard_ids, interval, pr_map, stop_flag, log_path):
    """Register newly verified repos via official discover_github.py --line repo with SSL retry.

    Only registers matched PRs for projects confirmed to have github_repo_id in DB.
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

        # Refresh verified set so we ONLY attach PRs to repos confirmed with github_repo_id
        _, verified_with_gid, _, _ = load_registered()
        matched_prs = []
        for r in kept:
            low = r['project'].lower()
            if low not in verified_with_gid:
                continue
            orig_low = r.get('input', r['project']).lower()
            nums = pr_map.get(low) or pr_map.get(orig_low)
            if nums:
                for n in sorted(nums):
                    matched_prs.append(candidate(r['project'], number=n))
        pr_ack = 0
        if matched_prs:
            with closing(Store()) as s:
                it = iter(matched_prs)
                while batch := list(islice(it, 200)):
                    ids, _ = register_rows(s, batch, shard_ids=shard_ids)
                    pr_ack += sum(1 for x in ids if x)
        return registered_repos, pr_ack
    finally:
        tmp_csv.unlink(missing_ok=True)
        tmp_state.unlink(missing_ok=True)


def _verified_repo_count(verified_with_gid):
    return len(verified_with_gid) - (
        1 if 'facebook/react' in verified_with_gid and 'react/react' in verified_with_gid else 0
    )


def select_mining_phase(verified_count, target_repos):
    """Select the active mining phase for the minimalist two-stage flow."""
    if target_repos > 0:
        return 'track2a_repo_expand' if verified_count < target_repos else 'track1_gharchive_backfill'
    return 'dual_track'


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


def track1_chunk(cursor, state, size, first, last, span, expand):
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
        if failure.get('deferred'):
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
    if end:
        # Keep the same window for its one retry even if its newest days just succeeded.
        for key in cursor.get('chunk_retries', {}):
            start, stop = map(date.fromisoformat, key.split('..'))
            if first <= start <= end <= stop <= last:
                cursor['next_end_date'] = str(stop)
                return start, stop
    return next_backfill_chunk(end or day, first, span)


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


def run_track1_backfill_chunk(work_dir, shard_ids, chunk_start, chunk_end, workers, stop_flag, log_path, expand=False):
    """Run one reverse multi-process whitelisted GH Archive chunk via discover_gharchive.py."""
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
    env = dict(os.environ)
    env['DATACOLLECT_SHARD_IDS'] = ','.join(str(x) for x in shard_ids)
    env['DATACOLLECT_HTTP_PACE_DIR'] = str(work_dir / 'pace')

    proc = subprocess.Popen(
        cmd, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        start_new_session=True,
    )
    _ACTIVE_CHILD['proc'] = proc
    try:
        stdout, stderr = proc.communicate()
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
    for line in (stderr or '').splitlines():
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
    for _ in range(90):
        time.sleep(0.5)
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            pid_path.unlink(missing_ok=True)
            print(json.dumps(dict(stopped=True, pid=pid)))
            return 0
    print(json.dumps(dict(stopped=False, pid=pid, reason='timeout_waiting_for_exit')))
    return 1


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
    parser.add_argument('--repo-source', choices=('gharchive', 'search'), default='gharchive',
                        help='Track 2a repo discovery source: gharchive (default) or GraphQL permissive-license search')
    parser.add_argument('--search-page-size', type=int, default=50,
                        help='Repositories per GraphQL search page in --repo-source search mode (10..100, default 50)')
    parser.add_argument('--search-batch-kept', type=int, default=2000,
                        help='Target new compliant repos per cycle in --repo-source search mode (default 2000)')
    parser.add_argument('--min-prs', type=int, default=50, help='Minimum historical merged PRs for high-value keep')
    parser.add_argument('--min-stars', type=int, default=500, help='Alternative star floor (with >=500KB disk)')
    parser.add_argument('--mega-min-prs', type=int, default=500, help='Historical merged PR floor for deep PR expansion')
    parser.add_argument('--pr-expand-repos', type=int, default=6, help='Mega-repos to deep-paginate PRs per cycle')
    parser.add_argument('--pr-pages', type=int, default=4, help='PR pages (100 PRs/page) per mega-repo per cycle')
    parser.add_argument('--pr-workers', type=int, default=1, help='GraphQL workers for mega-PR expansion (1 recommended per token)')
    parser.add_argument('--screen-workers', type=int, default=2, help='Concurrent GraphQL worker threads for Track 2a repo screening (default 2)')
    parser.add_argument('--interval', type=float, default=0.2, help='Serial GraphQL interval seconds')
    parser.add_argument('--quota-floor', type=int, default=300, help='Pause GraphQL when remaining points drop below this')
    parser.add_argument('--target-repos', type=int, default=0,
                        help='Two-stage mode: expand repo whitelist to N verified repos (Track 2a), then auto-handoff to reverse GH Archive backfill (Track 1)')
    parser.add_argument('--gharchive-backfill-from', default='2015-01-01',
                        help='Oldest UTC date (YYYY-MM-DD) for Track 1 reverse GH Archive backfill')
    parser.add_argument('--gharchive-backfill-to', default='',
                        help='Newest UTC date (YYYY-MM-DD) for Track 1 reverse GH Archive backfill (default: yesterday UTC)')
    parser.add_argument('--gharchive-workers', type=int, default=6,
                        help='Worker processes for Track 1 reverse GH Archive backfill (default 6)')
    parser.add_argument('--gharchive-expand-history', action='store_true',
                        help='Revisit earlier hours for added projects; recheck unbound legacy hours in range')
    parser.add_argument('--gharchive-retry-failed', action='store_true', help='Reopen deferred Track 1 hours once')
    parser.add_argument('--gharchive-chunk-days', type=int, default=7,
                        help='Days per Track 1 reverse GH Archive backfill chunk (default 7)')
    parser.add_argument('--once', action='store_true', help='Run one dual-track cycle and exit')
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
    if args.screen_workers < 1:
        parser.error('--screen-workers must be >= 1')
    if args.gharchive_chunk_days < 1:
        parser.error('--gharchive-chunk-days must be >= 1')
    if not (10 <= args.search_page_size <= 100):
        parser.error('--search-page-size must be between 10 and 100')
    if args.search_batch_kept < 1:
        parser.error('--search-batch-kept must be >= 1')
    try:
        backfill_from = date.fromisoformat(args.gharchive_backfill_from)
        backfill_to = (date.fromisoformat(args.gharchive_backfill_to)
                       if args.gharchive_backfill_to else default_backfill_to())
    except ValueError as exc:
        parser.error(f'Invalid --gharchive-backfill-* date: {exc}')
    if backfill_to < backfill_from:
        parser.error('--gharchive-backfill-to precedes --gharchive-backfill-from')

    shard_ids = parse_shard_ids(args.shard_ids)
    os.environ['DATACOLLECT_SHARD_IDS'] = ','.join(str(x) for x in shard_ids)
    os.environ.setdefault('DATACOLLECT_HTTP_PACE_DIR', str(work_dir / 'pace'))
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
    track1_cursor_path = work_dir / 'track1-backfill-cursor.json'

    stop_flag = {'stop': False}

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
    totals = Counter()
    pr_map_cache = {}
    cycle = 0
    prefetcher = AsyncGhArchivePrefetcher()
    mode_name = 'two_stage_track2a_then_track1' if args.target_repos > 0 else 'dual_track_repo_plus_mega_pr'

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
        )
        if args.target_repos > 0:
            payload['target_repos'] = args.target_repos
            if track1_cursor_path.exists():
                try:
                    payload['track1_backfill'] = json.loads(track1_cursor_path.read_text(encoding='utf-8'))
                except (ValueError, OSError):
                    pass
        if extra:
            payload.update(extra)
        atomic_write_json(status_path, payload)

    try:
        screened = load_screened(screen_path)
        all_reg, verified_with_gid, src_n, _ = load_registered()
        seed_initial_queue(work_dir, queue_path, screened, all_reg)
        search_state = (load_repo_search_state(search_state_path)
                        if args.repo_source == 'search' else None)
        write_status('started', dict(initial_db_repos=src_n, initial_screened=len(screened),
                                     repo_source=args.repo_source))
        append_jsonl(log_path, dict(at=time.time(), event='started', mode=mode_name,
                                    repo_source=args.repo_source,
                                    target_repos=args.target_repos,
                                    pid=os.getpid(), shard_ids=list(shard_ids),
                                    db_repos=src_n, screened=len(screened)))

        # One-time startup reconciliation for any previously kept compliant repos missing github_repo_id
        # (only when repo-screening track is enabled; safely handles an active cooldown)
        if args.batch_screen > 0 and not stop_flag['stop']:
            reconcile = find_unregistered_compliant(work_dir, screen_path, verified_with_gid)
            if reconcile:
                try:
                    write_status('reconciling_missed_repos', dict(count=len(reconcile), db_repos=src_n))
                    rec_ack, _ = register_verified_repos(
                        work_dir, reconcile, shard_ids, args.interval, {}, stop_flag, log_path,
                    )
                    totals['reconciled_repos'] += rec_ack
                    append_jsonl(log_path, dict(at=time.time(), event='reconciled_missed_repos',
                                                attempted=len(reconcile), registered=rec_ack))
                except HostDeferred as exc:
                    wait_s = max(30.0, float(exc.retry_after) + 10.0)
                    write_status('host_deferred', dict(sleep_s=round(wait_s, 1)))
                    append_jsonl(log_path, dict(at=time.time(), event='host_deferred', sleep_s=round(wait_s, 1)))
                    sleep_interruptible(wait_s, stop_flag)

        while not stop_flag['stop']:
            cycle += 1
            cycle_t0 = time.monotonic()
            try:
                all_reg, verified_with_gid, src_n, _ = load_registered(include_alias=False)
                verified_count = _verified_repo_count(verified_with_gid)
                active_stage = select_mining_phase(verified_count, args.target_repos)

                # Phase B (Track 1): Auto-handoff to multi-process reverse GH Archive whitelist backfill
                if active_stage == 'track1_gharchive_backfill':
                    if prefetcher.is_running() or prefetcher.has_result():
                        if prefetcher.is_running():
                            write_status('waiting_gharchive_prefetch', dict(
                                verified_with_gid=verified_count, db_repos=src_n,
                            ))
                            prefetcher.wait(stop_flag)
                            prefetcher.join(timeout=30.0)
                        q_tmp = [r for r in load_queue(queue_path)
                                 if r['project'].lower() not in screened and r['project'].lower() not in all_reg]
                        _harvest_prefetch(prefetcher, q_tmp, queue_path, pr_map_cache,
                                          totals, log_path, cycle, screened, all_reg)
                    cursor = load_track1_cursor(track1_cursor_path, backfill_from, backfill_to)
                    state, size = prepare_track1(work_dir, cursor, verified_with_gid, args.gharchive_retry_failed,
                                                 bounds=(backfill_from, backfill_to))
                    args.gharchive_retry_failed = False
                    bounds = (size, backfill_from, backfill_to, args.gharchive_chunk_days,
                              args.gharchive_expand_history)
                    chunk = track1_chunk(cursor, state, *bounds)
                    atomic_write_json(track1_cursor_path, cursor)
                    if chunk is None:
                        phase = 'track1_backfill_exhausted' if cursor['exhausted'] else 'track1_backfill_incomplete'
                        write_status(phase, dict(verified_with_gid=verified_count, db_repos=src_n,
                                                 track1_backfill=cursor))
                        if args.once:
                            break
                        sleep_interruptible(30.0, stop_flag)
                        continue
                    chunk_start, chunk_end = chunk
                    write_status('track1_gharchive_backfill', dict(
                        verified_with_gid=verified_count,
                        db_repos=src_n,
                        chunk_from=chunk_start.isoformat(),
                        chunk_to=chunk_end.isoformat(),
                        workers=args.gharchive_workers,
                        track1_backfill=cursor,
                    ))
                    res = run_track1_backfill_chunk(
                        work_dir, shard_ids, chunk_start, chunk_end,
                        args.gharchive_workers, stop_flag, log_path, expand=args.gharchive_expand_history,
                    )
                    state_path = work_dir / 'track1-gharchive.state.json'
                    state = json.loads(state_path.read_text())
                    ledger = state['track1']
                    totals['track1_backfill_hours'] += ledger['completed_hours'] - cursor['completed_hours']
                    totals['track1_backfill_ack'] += ledger['total_acknowledged'] - cursor['total_acknowledged']
                    paused = finish_track1_chunk(state_path, cursor, state, res, stop_flag['stop'])
                    track1_chunk(cursor, state, *bounds)
                    cursor['paused'] = paused
                    atomic_write_json(track1_cursor_path, cursor)
                    append_jsonl(log_path, dict(at=time.time(), event='track1_backfill_chunk',
                                                cycle=cycle, paused=paused, **res))
                    if paused:
                        return 1
                    write_status('idle_between_cycles', dict(
                        verified_with_gid=verified_count,
                        db_repos=src_n,
                        track1_backfill=cursor,
                        last_chunk=res,
                    ))
                    if args.once:
                        break
                    sleep_interruptible(2.0 if res['rc'] == 0 else 15.0, stop_flag)
                    continue

                if 'react/react' in verified_with_gid:
                    verified_with_gid.add('facebook/react')
                # Track 2a Option B: Direct GraphQL permissive-license adaptive-slice search (zero GH Archive wait)
                if (args.repo_source == 'search'
                        and search_state is not None
                        and not search_state.get('exhausted')
                        and not stop_flag['stop']):
                    rl = graphql_quota(stop_flag, log_path)
                    if rl and rl['remaining'] < args.quota_floor:
                        wait_s = max(30, rl['reset'] - time.time() + 15)
                        write_status('quota_cooldown', dict(
                            graphql_quota=rl, sleep_s=round(wait_s, 1),
                            repo_source='search', search_tier=search_state.get('tier_idx', 0),
                            search_pending_slices=len(search_state.get('pending') or ()),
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
                        search_pending_slices=len(search_state.get('pending') or ()),
                        search_page_size=args.search_page_size,
                        search_batch_kept=args.search_batch_kept,
                        screen_workers=args.screen_workers,
                        db_repos=src_n, verified_with_gid=verified_count,
                        graphql_remaining=rl['remaining'] if rl else None,
                    ))
                    known_seen = screened | all_reg
                    deferred_out = {}
                    kept, excluded, screened_n, search_stats = search_repos_batch(
                        search_state, search_state_path, screen_path,
                        args.search_batch_kept, args.search_page_size, args.screen_workers,
                        known_seen, stop_flag, log_path, deferred_out=deferred_out,
                    )
                    screened.update(known_seen - all_reg)
                    totals['screened'] += screened_n
                    totals['kept_compliant'] += len(kept)
                    totals['search_pages'] += search_stats['pages']
                    totals['search_skipped_known'] += search_stats['skipped_known']

                    reg_repos, reg_prs = 0, 0
                    if kept and not stop_flag['stop']:
                        write_status('registering_repos', dict(
                            repo_source='search', new_compliant_repos=len(kept),
                            search_tier=search_stats['tier'],
                            search_pending_slices=search_stats['pending_slices'],
                            db_repos=src_n, verified_with_gid=verified_count,
                        ))
                        reg_repos, reg_prs = register_screened_repos(
                            work_dir, kept, shard_ids, {}, log_path,
                        )
                        totals['registered_repos'] += reg_repos
                        totals['registered_new_repo_prs'] += reg_prs

                    _, _, src_n_after, cands_after = load_registered()
                    cycle_elapsed = round(time.monotonic() - cycle_t0, 2)
                    cycle_rec = dict(
                        at=time.time(), event='cycle_done', cycle=cycle,
                        repo_source='search',
                        cycle_elapsed_s=cycle_elapsed,
                        screened=screened_n, kept=len(kept),
                        registered_repos=reg_repos, registered_prs=reg_prs,
                        search_pages=search_stats['pages'],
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

                queue = [r for r in load_queue(queue_path)
                         if r['project'].lower() not in screened and r['project'].lower() not in all_reg]
                _harvest_prefetch(prefetcher, queue, queue_path, pr_map_cache,
                                  totals, log_path, cycle, screened, all_reg)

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
                                          totals, log_path, cycle, screened, all_reg)
                    else:
                        write_status('backfilling_gharchive', dict(queue_remaining=len(queue), db_repos=src_n,
                                                                   verified_with_gid=verified_count))
                        new_repos, pr_ack, new_pr_map, gh_summary = backfill_gharchive(
                            work_dir, gh_state_path, args.gharchive_days,
                            verified_with_gid, screened, shard_ids, stop_flag, log_path,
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
                        verified_with_gid, screened, shard_ids, stop_flag, log_path,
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
                        verified_with_gid=verified_with_gid, screened=screened,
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
                rl = graphql_quota(stop_flag, log_path)
                if rl and rl['remaining'] < args.quota_floor:
                    wait_s = max(30, rl['reset'] - time.time() + 15)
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
                    kept, excluded, screened_n = screen_batch(
                        batch, screen_path, args.interval, args.min_prs, args.min_stars, stop_flag, log_path,
                        screen_workers=args.screen_workers, screened_inputs=screened_keys,
                        deferred_out=deferred_out,
                    )
                    screened.update(screened_keys)
                    for r in kept:
                        screened.add(r['project'].lower())
                    remaining_queue = [r for r in batch if r['project'].lower() not in screened_keys] + rest
                    save_queue(queue_path, remaining_queue)
                    totals['screened'] += screened_n
                    totals['kept_compliant'] += len(kept)

                    if kept and not stop_flag['stop']:
                        write_status('registering_repos', dict(new_compliant_repos=len(kept),
                                                               queue_remaining=len(remaining_queue), db_repos=src_n))
                        reg_repos, reg_prs = register_screened_repos(
                            work_dir, kept, shard_ids, pr_map_cache, log_path,
                        )
                        totals['registered_repos'] += reg_repos
                        totals['registered_new_repo_prs'] += reg_prs
                        for r in kept:
                            pr_map_cache.pop(r['project'].lower(), None)
                            pr_map_cache.pop(r['input'].lower(), None)
                    for k in screened_keys:
                        pr_map_cache.pop(k, None)
                    if deferred_out.get('exc') is not None:
                        raise deferred_out['exc']

                # Step 4: Track 2 - Deep PR pagination for multi-language mega-repos
                # (Skipped automatically during Phase A Track 2a repo whitelist expansion.)
                pr_expand_summary = {}
                if (active_stage != 'track2a_repo_expand'
                        and args.pr_expand_repos > 0 and args.pr_pages > 0 and not stop_flag['stop']):
                    rl = graphql_quota(stop_flag, log_path)
                    if not rl or rl['remaining'] >= args.quota_floor:
                        _, verified_with_gid, src_n, _ = load_registered()
                        write_status('expanding_mega_prs', dict(
                            pr_expand_repos=args.pr_expand_repos, pr_pages=args.pr_pages,
                            queue_remaining=len(remaining_queue), db_repos=src_n,
                            graphql_remaining=rl['remaining'] if rl else None,
                        ))
                        pr_expand_summary = expand_mega_prs(
                            work_dir, screen_path, verified_with_gid, shard_ids, args.interval,
                            args.mega_min_prs, args.pr_expand_repos, args.pr_pages, args.pr_workers,
                            stop_flag, log_path,
                        )
                        totals['mega_pr_registered'] += int(pr_expand_summary.get('pr_registered', 0))
                        totals['mega_pr_pages'] += int(pr_expand_summary.get('pages', 0))
                        append_jsonl(log_path, dict(at=time.time(), event='mega_pr_expand',
                                                    cycle=cycle, **pr_expand_summary))

                _, _, src_n_after, cands_after = load_registered()
                cycle_elapsed = round(time.monotonic() - cycle_t0, 2)
                cycle_rec = dict(
                    at=time.time(), event='cycle_done', cycle=cycle,
                    cycle_elapsed_s=cycle_elapsed,
                    screened=screened_n, kept=len(kept),
                    registered_repos=reg_repos, registered_prs=reg_prs,
                    mega_pr_registered=int(pr_expand_summary.get('pr_registered', 0)),
                    mega_pr_elapsed_s=pr_expand_summary.get('elapsed_s', 0.0),
                    mega_pr_prs_per_hour=pr_expand_summary.get('prs_per_hour', 0),
                    mega_pr_pts_per_hour=pr_expand_summary.get('pts_per_hour', 0),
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
        prefetcher.join(timeout=30.0)
        write_status('stopped')
        append_jsonl(log_path, dict(at=time.time(), event='stopped', pid=os.getpid(), totals=dict(totals)))
        pid_path.unlink(missing_ok=True)
        try:
            fcntl.flock(lock_fd.fileno(), fcntl.LOCK_UN)
        finally:
            lock_fd.close()
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
