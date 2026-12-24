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
from contextlib import closing
import csv
from datetime import date, datetime, timedelta, timezone
import fcntl
from itertools import islice
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time
import urllib.request

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datacollect.gharchive import read_hour
from datacollect.github_native import candidate, graphql
from datacollect.http_client import HostDeferred, get_bytes
from datacollect.pipeline import register_rows
from datacollect.repository_licenses import ALLOWED_SPDX, BLOCKED_SPDX
from datacollect.search_plan import NON_ENGINEERING, PROHIBITED
from datacollect.store import Store
from scripts.catalog_projects import ASSETS

ROOT = Path(__file__).resolve().parents[1]
RESTRICTED_LIC_TERMS = (
    'business source', 'server side public', 'elastic license',
    'commons clause', 'functional source',
)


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


def append_jsonl(path, payload):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('a', encoding='utf-8') as f:
        f.write(json.dumps(payload, ensure_ascii=False) + '\n')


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


def graphql_quota(stop_flag, log_path=None):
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


def load_registered():
    """Return (all_registered_lower, verified_with_gid_lower, total_sources, cand_summary)."""
    with closing(Store()) as s:
        rows = s.query('SELECT project, github_repo_id FROM data_source_registry')
        all_reg = {r['project'].lower() for r in rows}
        verified = {r['project'].lower() for r in rows if r['github_repo_id']}
        cands = s.query('SELECT kind, status, COUNT(*) AS n FROM data_candidate GROUP BY kind, status')
        src_n = len(rows)
    if 'react/react' in all_reg:
        all_reg.add('facebook/react')
    if 'react/react' in verified:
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
        proc = subprocess.Popen(cmd, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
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


def backfill_gharchive(work_dir, state_path, days, verified_with_gid, screened, shard_ids, stop_flag, log_path):
    """Stream N UTC days backward from GH Archive (0 GitHub API cost, per-hour retry)."""
    state = json.loads(state_path.read_text(encoding='utf-8')) if state_path.exists() else {}
    end_str = state.get('next_end_date', '2026-12-15')
    end_day = date.fromisoformat(end_str)
    start_day = end_day - timedelta(days=days - 1)
    if start_day < date(2020, 1, 1):
        return [], 0, {}, dict(exhausted=True)

    new_pr_counts = Counter()
    new_pr_numbers = defaultdict(set)
    matched_existing = {}
    hours_ok, hours_err, total_events, total_prs = 0, 0, 0, 0

    cur = end_day
    while cur >= start_day and not stop_flag['stop']:
        for hr in range(23, -1, -1):
            if stop_flag['stop']:
                break
            hour_key = f'{cur.isoformat()}-{hr}'
            try:
                _, pulls, counts = retry_network(
                    lambda hk=hour_key: read_hour(hk, None, lambda _line, _msg: None),
                    stop_flag, attempts=3, base_delay=3.0, label=f'gharchive:{hour_key}', log_path=log_path,
                )
                hours_ok += 1
                total_events += counts.get('events', 0)
                total_prs += counts.get('pr', 0)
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
            except Exception as exc:
                hours_err += 1
                append_jsonl(log_path, dict(at=time.time(), event='gharchive_hour_error',
                                            hour=hour_key, error=f'{type(exc).__name__}: {str(exc)[:200]}'))
        cur -= timedelta(days=1)

    pr_ack = 0
    if matched_existing and not stop_flag['stop']:
        rows = [matched_existing[k] for k in sorted(matched_existing)]
        with closing(Store()) as s:
            it = iter(rows)
            while batch := list(islice(it, 200)):
                ids, _ = register_rows(s, batch, shard_ids=shard_ids)
                pr_ack += sum(1 for x in ids if x)

    if not stop_flag['stop']:
        state['next_end_date'] = (start_day - timedelta(days=1)).isoformat()
        state['completed_windows'] = state.get('completed_windows', 0) + 1
        state['last_window'] = f'{start_day.isoformat()}..{end_day.isoformat()}'
        atomic_write_json(state_path, state)

    new_repos = [dict(project=p, archive_prs=c) for p, c in new_pr_counts.most_common() if c >= 2]
    if len(new_repos) < 1000:
        seen_new = {r['project'] for r in new_repos}
        for p, c in new_pr_counts.most_common():
            if p not in seen_new:
                new_repos.append(dict(project=p, archive_prs=c))
                if len(new_repos) >= 3000:
                    break

    summary = dict(
        window=f'{start_day.isoformat()}..{end_day.isoformat()}',
        hours_ok=hours_ok, hours_err=hours_err,
        events=total_events, archive_prs=total_prs,
        matched_existing_prs_ack=pr_ack,
        new_candidate_repos=len(new_repos),
    )
    return new_repos, pr_ack, new_pr_numbers, summary


def screen_batch(candidates, screen_path, interval, min_prs, min_stars, stop_flag, log_path):
    """Verify repos in serial batches of 25 via GitHub GraphQL with per-chunk SSL retry."""
    kept = []
    excluded = Counter()
    batch_size = 25
    screened_n = 0
    with screen_path.open('a', encoding='utf-8') as out:
        for i in range(0, len(candidates), batch_size):
            if stop_flag['stop']:
                break
            chunk = candidates[i:i + batch_size]
            aliases = {f'r{j}': r['project'] for j, r in enumerate(chunk)}
            meta = {r['project']: r for r in chunk}
            fields = []
            for alias, n in aliases.items():
                owner, repo = n.split('/')
                fields.append(
                    f'{alias}:repository(owner:{json.dumps(owner)},name:{json.dumps(repo)}){{'
                    'id nameWithOwner isPrivate isFork isMirror isArchived isDisabled '
                    'stargazerCount diskUsage defaultBranchRef{name target{oid}} '
                    'primaryLanguage{name} licenseInfo{spdxId name} '
                    'pullRequests(states:[MERGED]){totalCount}'
                    '}'
                )
            query = 'query{' + ' '.join(fields) + '}'
            t0 = time.monotonic()
            resp = retry_network(
                lambda q=query, a=aliases: graphql(q, repo_aliases=a),
                stop_flag, attempts=3, base_delay=4.0, label='screen_chunk', log_path=log_path,
            )
            for alias, orig in aliases.items():
                r = resp.get(alias)
                src = meta[orig]
                if not r:
                    rec = dict(input=orig, verdict='exclude', reason='not_found')
                    excluded['not_found'] += 1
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
                    elif r['isArchived'] or r['isDisabled']:
                        rec.update(verdict='exclude', reason='archived_or_disabled')
                        excluded['archived_or_disabled'] += 1
                    elif PROHIBITED.search(canon) or NON_ENGINEERING.search(canon) or ASSETS.search(canon):
                        rec.update(verdict='exclude', reason='prohibited_or_non_engineering')
                        excluded['prohibited_or_non_engineering'] += 1
                    elif low_spdx in BLOCKED_SPDX or any(k in lic_name.lower() for k in RESTRICTED_LIC_TERMS):
                        rec.update(verdict='exclude', reason=f'blocked_license:{spdx or lic_name}')
                        excluded['blocked_license'] += 1
                    elif low_spdx not in ALLOWED_SPDX:
                        rec.update(verdict='exclude', reason=f'unverified_license:{spdx or "none"}')
                        excluded['unverified_license'] += 1
                    elif merged >= min_prs or (stars >= min_stars and disk_kb >= 500):
                        rec.update(verdict='keep', reason=spdx)
                        kept.append(rec)
                    else:
                        rec.update(verdict='exclude', reason=f'low_volume:prs={merged},stars={stars}')
                        excluded['low_volume'] += 1
                out.write(json.dumps(rec, ensure_ascii=False) + '\n')
                screened_n += 1
            out.flush()
            elapsed = time.monotonic() - t0
            if elapsed < interval:
                sleep_interruptible(interval - elapsed, stop_flag)
    return kept, excluded, screened_n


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
        try:
            data = json.loads(cursor_path.read_text(encoding='utf-8'))
            if isinstance(data, dict) and data.get('next_end_date'):
                return data
        except (ValueError, OSError):
            pass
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


def run_track1_backfill_chunk(work_dir, shard_ids, chunk_start, chunk_end, workers, stop_flag, log_path):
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
    ]
    env = dict(os.environ)
    env['DATACOLLECT_SHARD_IDS'] = ','.join(str(x) for x in shard_ids)
    env['DATACOLLECT_HTTP_PACE_DIR'] = str(work_dir / 'pace')

    proc = subprocess.Popen(cmd, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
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
        stderr_tail=(stderr or '')[-300:] if proc.returncode and not hourly_totals else '',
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
    parser.add_argument('--min-prs', type=int, default=50, help='Minimum historical merged PRs for high-value keep')
    parser.add_argument('--min-stars', type=int, default=500, help='Alternative star floor (with >=500KB disk)')
    parser.add_argument('--mega-min-prs', type=int, default=500, help='Historical merged PR floor for deep PR expansion')
    parser.add_argument('--pr-expand-repos', type=int, default=6, help='Mega-repos to deep-paginate PRs per cycle')
    parser.add_argument('--pr-pages', type=int, default=4, help='PR pages (100 PRs/page) per mega-repo per cycle')
    parser.add_argument('--pr-workers', type=int, default=1, help='GraphQL workers for mega-PR expansion (1 recommended per token)')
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
    if args.gharchive_chunk_days < 1:
        parser.error('--gharchive-chunk-days must be >= 1')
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
    track1_cursor_path = work_dir / 'track1-backfill-cursor.json'

    stop_flag = {'stop': False}

    def _on_signal(signum, _frame):
        stop_flag['stop'] = True
        child = _ACTIVE_CHILD.get('proc')
        if child is not None and child.poll() is None:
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
        write_status('started', dict(initial_db_repos=src_n, initial_screened=len(screened)))
        append_jsonl(log_path, dict(at=time.time(), event='started', mode=mode_name,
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
                all_reg, verified_with_gid, src_n, _ = load_registered()
                verified_count = _verified_repo_count(verified_with_gid)
                active_stage = select_mining_phase(verified_count, args.target_repos)

                # Phase B (Track 1): Auto-handoff to multi-process reverse GH Archive whitelist backfill
                if active_stage == 'track1_gharchive_backfill':
                    cursor = load_track1_cursor(track1_cursor_path, backfill_from, backfill_to)
                    if cursor.get('exhausted'):
                        write_status('track1_backfill_exhausted', dict(
                            verified_with_gid=verified_count, db_repos=src_n, track1_backfill=cursor,
                        ))
                        if args.once:
                            break
                        sleep_interruptible(30.0, stop_flag)
                        continue
                    cursor_end = date.fromisoformat(cursor['next_end_date'])
                    chunk = next_backfill_chunk(cursor_end, backfill_from, args.gharchive_chunk_days)
                    if chunk is None:
                        cursor['exhausted'] = True
                        cursor['updated_at'] = time.time()
                        atomic_write_json(track1_cursor_path, cursor)
                        write_status('track1_backfill_exhausted', dict(
                            verified_with_gid=verified_count, db_repos=src_n, track1_backfill=cursor,
                        ))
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
                        args.gharchive_workers, stop_flag, log_path,
                    )
                    append_jsonl(log_path, dict(at=time.time(), event='track1_backfill_chunk', cycle=cycle, **res))
                    totals['track1_backfill_hours'] += res['completed_hours']
                    totals['track1_backfill_ack'] += res['acknowledged']
                    if not stop_flag['stop']:
                        chunk_key = f'{chunk_start.isoformat()}..{chunk_end.isoformat()}'
                        retries = cursor.setdefault('chunk_retries', {})
                        clean_ok = res['rc'] == 0 and res['failed_hours'] == 0
                        # Historical GH Archive has occasional genuinely missing 404 hours.
                        # Retry a partial chunk once, then record and advance so backfill never stalls.
                        partial_advance = (
                            not clean_ok
                            and retries.get(chunk_key, 0) >= 1
                            and (res['completed_hours'] + res['skipped_hours']) > 0
                            and res['failed_hours'] <= 6
                        )
                        if clean_ok or partial_advance:
                            retries.pop(chunk_key, None)
                            if partial_advance:
                                cursor.setdefault('partial_chunks', []).append(dict(
                                    chunk=chunk_key, failed_hours=res['failed_hours'],
                                    completed_hours=res['completed_hours'], skipped_hours=res['skipped_hours'],
                                ))
                            cursor['completed_chunks'] = int(cursor.get('completed_chunks', 0)) + 1
                            cursor['completed_hours'] = int(cursor.get('completed_hours', 0)) + res['completed_hours']
                            cursor['total_acknowledged'] = int(cursor.get('total_acknowledged', 0)) + res['acknowledged']
                            cursor['total_prs'] = int(cursor.get('total_prs', 0)) + res['pr']
                            cursor['next_end_date'] = (chunk_start - timedelta(days=1)).isoformat()
                            cursor['exhausted'] = chunk_start <= backfill_from
                            cursor['last_chunk'] = res
                            cursor['updated_at'] = time.time()
                            atomic_write_json(track1_cursor_path, cursor)
                        else:
                            retries[chunk_key] = int(retries.get(chunk_key, 0)) + 1
                            cursor['last_chunk'] = res
                            cursor['updated_at'] = time.time()
                            atomic_write_json(track1_cursor_path, cursor)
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

                queue = [r for r in load_queue(queue_path)
                         if r['project'].lower() not in screened and r['project'].lower() not in all_reg]

                # Step 1: Roll historical GH Archive when queue is low OR every N cycles (0 = only when low)
                need_gh = (len(queue) < args.batch_screen) or (args.gharchive_every > 0 and cycle % args.gharchive_every == 0)
                if need_gh and not stop_flag['stop']:
                    write_status('backfilling_gharchive', dict(queue_remaining=len(queue), db_repos=src_n,
                                                               verified_with_gid=verified_count))
                    new_repos, pr_ack, new_pr_map, gh_summary = backfill_gharchive(
                        work_dir, gh_state_path, args.gharchive_days,
                        verified_with_gid, screened, shard_ids, stop_flag, log_path,
                    )
                    pr_map_cache.update(new_pr_map)
                    totals['gharchive_windows'] += 1
                    totals['gharchive_matched_prs_ack'] += pr_ack
                    existing_q = {r['project'].lower() for r in queue}
                    for r in new_repos:
                        if r['project'].lower() not in existing_q:
                            queue.append(r)
                            existing_q.add(r['project'].lower())
                    save_queue(queue_path, queue)
                    append_jsonl(log_path, dict(at=time.time(), event='gharchive_backfill', cycle=cycle, **gh_summary))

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
                                                   db_repos=src_n, verified_with_gid=verified_count,
                                                   graphql_remaining=rl['remaining'] if rl else None))
                    kept, excluded, screened_n = screen_batch(
                        batch, screen_path, args.interval, args.min_prs, args.min_stars, stop_flag, log_path,
                    )
                    for r in batch[:screened_n]:
                        screened.add(r['project'].lower())
                    for r in kept:
                        screened.add(r['project'].lower())
                    remaining_queue = batch[screened_n:] + rest
                    save_queue(queue_path, remaining_queue)
                    totals['screened'] += screened_n
                    totals['kept_compliant'] += len(kept)

                    if kept and not stop_flag['stop']:
                        write_status('registering_repos', dict(new_compliant_repos=len(kept),
                                                               queue_remaining=len(remaining_queue), db_repos=src_n))
                        reg_repos, reg_prs = register_verified_repos(
                            work_dir, kept, shard_ids, args.interval, pr_map_cache, stop_flag, log_path,
                        )
                        totals['registered_repos'] += reg_repos
                        totals['registered_new_repo_prs'] += reg_prs
                        for r in kept:
                            pr_map_cache.pop(r['project'].lower(), None)
                            pr_map_cache.pop(r['input'].lower(), None)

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
