"""Standalone single-machine end-to-end runner for DataCollect.

Uses local MySQL + local disk work root + local SSD 30-bucket signature index +
local Qwen2.5 tokenizer with zero dependency on multi-node clusters, OSS, or
external schedulers. Multi-node leases and OSS remain optional extensions.
"""
import argparse
from collections import Counter
from contextlib import closing
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datacollect import dedup, delivery, http_client, machine_review, pair_review, pipeline
from datacollect.store import ROOT, WORK, Store
from datacollect import store as store_module
from datacollect.text import CounterTokens
from datacollect.worker import stop_on_signal
from scripts import discover_github
from datacollect.repo_policy import grouped, collection_defaults


def _apply_defaults(args):
    os.environ.setdefault('DATACOLLECT_MODE', 'dev')
    os.environ.setdefault('DATACOLLECT_GROUPED', '1')
    from datacollect.repo_policy import merged_before
    if grouped() and args is not None and args.line != 'repo' and not getattr(args, 'status', False) and not getattr(args, 'stop', False):
        merged_before()
    if getattr(args, 'line', None) is not None:
        os.environ['DATACOLLECT_COLLECT_KIND'] = args.line
    if os.getenv('DATACOLLECT_MODE') == 'dev':
        work = Path(os.environ.setdefault('DATACOLLECT_WORK_ROOT', str(WORK / 'dev' / 'native'))).resolve()
        os.environ.setdefault('DATACOLLECT_HTTP_PACE_DIR', str(work / 'pace'))
        scanner = WORK / 'scancode'
        if 'DATACOLLECT_SCANCODE_BIN' not in os.environ and (scanner / 'bin/scancode').is_file():
            os.environ['DATACOLLECT_SCANCODE_BIN'] = str(scanner / 'bin/scancode')
            magic = scanner / 'libmagic'
            if (magic / 'lib/libmagic.dylib').is_file() and (magic / 'share/misc/magic.mgc').is_file():
                os.environ.setdefault('TYPECODE_LIBMAGIC_PATH', str(magic / 'lib/libmagic.dylib'))
                os.environ.setdefault('TYPECODE_LIBMAGIC_DB_PATH', str(magic / 'share/misc/magic.mgc'))
    else:
        work = Path(os.environ['DATACOLLECT_WORK_ROOT']).resolve()
    os.environ.setdefault('DATACOLLECT_SCANCODE_CACHE', str(work / 'scancode-cache'))
    if getattr(args, 'pr_slim', False):
        os.environ['DATACOLLECT_PR_SLIM'] = '1'
    if not getattr(args, 'status', False) and not getattr(args, 'stop', False):
        collection_defaults()
    if getattr(args, 'repo_transport', None):
        os.environ['DATACOLLECT_REPO_TRANSPORT'] = args.repo_transport
    return work


def _pid_file(work: Path) -> Path:
    return work / 'single_machine.pid'


def _status_file(work: Path) -> Path:
    return work / 'single_machine.status.json'


def _write_json(path: Path, data: dict):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f'.{path.name}.{os.getpid()}')
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding='utf-8')
    tmp.replace(path)


def _read_pid(path: Path):
    if not path.is_file():
        return None
    try:
        raw = path.read_text(encoding='utf-8').strip()
        pid = int(raw)
        return pid if pid > 0 else None
    except ValueError:
        return None


def _pid_alive(pid: int) -> bool:
    try:
        reaped, _ = os.waitpid(pid, os.WNOHANG)
        if reaped == pid:
            return False
    except ChildProcessError:
        pass
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


def _acquire_pid(work: Path):
    path = _pid_file(work)
    existing = _read_pid(path)
    if existing and existing != os.getpid() and _pid_alive(existing):
        raise RuntimeError(f'single_machine already running (pid={existing})')
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(f'{os.getpid()}\n', encoding='utf-8')
    return path


def _db_summary(store: Store) -> dict:
    def counts(sql):
        return {r['k']: r['n'] for r in store.query(sql)}

    return dict(
        candidates=counts('SELECT status AS k, COUNT(*) AS n FROM data_candidate GROUP BY status'),
        texts=counts('SELECT content_status AS k, COUNT(*) AS n FROM data_text GROUP BY content_status'),
        dedup_state=counts('SELECT dedup_state AS k, COUNT(*) AS n FROM data_text GROUP BY dedup_state'),
        pair_tasks=counts('SELECT status AS k, COUNT(*) AS n FROM data_pair_review_task GROUP BY status'),
        selections=store.query("SELECT COUNT(*) AS n FROM data_text WHERE content_status='selected'")[0]['n'],
        batches=[
            dict(name=r['name'], status=r['status'], external_status=r['external_status'])
            for r in store.query('SELECT name, status, external_status FROM output_delivery_batch ORDER BY batch_id')
        ],
    )


def show_status(work: Path) -> int:
    pid = _read_pid(_pid_file(work))
    alive = bool(pid and _pid_alive(pid))
    last = None
    sf = _status_file(work)
    if sf.is_file():
        try:
            last = json.loads(sf.read_text(encoding='utf-8'))
        except ValueError:
            last = None
    report = dict(
        mode=os.getenv('DATACOLLECT_MODE', 'dev'),
        work_root=str(work),
        running=alive,
        pid=pid if alive else None,
        last_round=last,
    )
    if os.getenv('DATACOLLECT_DB_USER') and os.getenv('DATACOLLECT_DB_NAME'):
        try:
            with closing(Store()) as store:
                report['ledger'] = _db_summary(store)
        except Exception as exc:
            report['ledger_error'] = f'{type(exc).__name__}: {str(exc)[:200]}'
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 0


def stop_runner(work: Path, timeout: float) -> int:
    path = _pid_file(work)
    pid = _read_pid(path)
    if not pid or not _pid_alive(pid):
        path.unlink(missing_ok=True)
        print(json.dumps(dict(stopped=False, reason='not_running')))
        return 0
    os.kill(pid, signal.SIGTERM)
    deadline = time.monotonic() + max(0.5, timeout)
    while time.monotonic() < deadline:
        if not _pid_alive(pid):
            path.unlink(missing_ok=True)
            print(json.dumps(dict(stopped=True, pid=pid)))
            return 0
        time.sleep(0.1)
    print(json.dumps(dict(stopped=False, pid=pid, reason='timeout_waiting_exit')))
    return 1


def _discover_one(args, work: Path, stop=None) -> dict:
    has_source = bool(args.project or args.projects_file or args.catalog)
    if args.manifest and not has_source:
        with closing(Store()) as store:
            ids, errors = pipeline.register_manifest(store, args.manifest)
        return dict(registered=len(set(ids)), errors=errors, rc=int(bool(errors)))
    if not has_source:
        return dict(skipped=True, rc=0)
    discovery_line = 'repo' if grouped() else args.line
    argv = ['--line', discovery_line, '--register']
    for p in args.project:
        argv += ['--project', p]
    for pf in args.projects_file:
        argv += ['--projects-file', str(pf)]
    for cat in args.catalog:
        argv += ['--catalog', str(cat)]
    if args.manifest:
        argv += ['--manifest', str(args.manifest)]
    if args.zero_api:
        argv.append('--zero-api')
        if getattr(args, 'verify_original', False):
            argv.append('--verify-original')
    if args.pages:
        argv += ['--pages', str(args.pages)]
    if args.newest_first:
        argv.append('--newest-first')
    if args.prioritize and not grouped():
        argv.append('--prioritize')
    if args.fill_sizes and not grouped():
        argv.append('--fill-sizes')
    state_path = Path(args.state) if args.state else (work / f'inventory-{discovery_line}-state.json')
    if args.pr_per_project and args.line == 'pr' and not grouped():
        argv += ['--pr-per-project', str(args.pr_per_project)]
        if args.pr_trial_page and args.pr_trial_page > 1:
            argv += ['--pr-trial-page', str(args.pr_trial_page)]
        state_path = None
    if state_path:
        argv += ['--state', str(state_path)]
    rc = discover_github.main(argv, stop=stop)
    discovered = []
    if state_path and state_path.is_file():
        saved = json.loads(state_path.read_text())
        requested = list(args.project)
        for path in args.projects_file:
            requested.extend(discover_github.projects(Path(path), {}))
        records, _ = discover_github.load_catalogs(args.catalog)
        requested.extend(row['project'] for row in records)
        requested = {name.lower() for name in requested}
        discovered = [entry['project'] for name, entry in saved.get('progress', {}).items()
                      if name.lower() in requested and entry.get('project')]
    return dict(rc=rc, state=str(state_path) if state_path else None, projects=sorted(set(discovered)))


def _run_discovery(args, work: Path, stop=None) -> dict:
    separate = bool(args.repo_projects_file or args.pr_projects_file)
    jobs = []
    if separate:
        for line, paths in [('repo', args.repo_projects_file), ('pr', args.pr_projects_file)]:
            if not paths:
                continue
            job = argparse.Namespace(**vars(args))
            job.line, job.projects_file = line, paths
            # Each line owns its inventory cursor; trial PRs do not persist cursors.
            job.state = args.state.with_name(f'{args.state.stem}-{line}{args.state.suffix}') if args.state else None
            job.zero_api = args.zero_api and line == 'repo'
            job.prioritize = args.prioritize and line == 'pr'
            job.fill_sizes = args.fill_sizes and line == 'pr'
            jobs.append(job)
    else:
        jobs.append(args)
    results = {}
    for job in jobs:
        if stop is not None and stop.is_set():
            break
        try:
            results[job.line] = _discover_one(job, work, stop)
        except SystemExit as exc:
            results[job.line] = dict(rc=int(exc.code or 0), error='inventory_arguments_rejected')
        except Exception as exc:
            results[job.line] = dict(rc=1, error=f'{type(exc).__name__}: {str(exc)[:300]}')
    if not separate:
        return next(iter(results.values()), dict(skipped=True, rc=0))
    return dict(rc=int(any(r.get('rc') for r in results.values())), lines=results)


def _drain_pairs(store: Store, worker: str, max_pairs: int, stop) -> dict:
    counts = Counter()
    for _ in range(max_pairs):
        if stop.is_set():
            break
        result = pair_review.verify_one(store, worker, 600)
        if not result:
            break
        counts[result.get('decision') or result.get('status') or 'done'] += 1
    return dict(processed=sum(counts.values()), decisions=dict(counts))


def _export_and_verify(store: Store, args, counter, work: Path) -> dict:
    existing = store.query('SELECT requested_ids FROM output_delivery_batch WHERE name=%s', (args.batch.encode(),))
    if existing:
        ids = json.loads(existing[0]['requested_ids'])
    else:
        ids = [r['item_id'] for r in store.query(
            "SELECT winner_item_id AS item_id FROM data_text "
            "WHERE content_status='selected' AND batch_id IS NULL" +
            (' AND source_id IN %s' if store.__dict__.get('_collection_source_ids') is not None else '') +
            ' ORDER BY text_id',
            ((tuple(store._collection_source_ids) or (-1,),) if store.__dict__.get('_collection_source_ids') is not None else ())
        )]
        if grouped() and ids:
            sources = store.query('SELECT DISTINCT source_id FROM data_candidate WHERE item_id IN %s', (tuple(ids),))
            ids = []
            for source in sources:
                state = store.repo_group_state(source['source_id'])
                if state['ready']:
                    ids.extend(state['item_ids'])
    if not ids:
        return dict(skipped=True, reason='no_new_selected_items')
    out_dir = Path(args.delivery_dir) if args.delivery_dir else (work / 'delivery' / args.batch)
    exported = delivery.export_delivery(
        store, args.batch, ids, str(out_dir), args.rows_per_part, counter,
        enforce_language_share=not args.allow_internal_imbalance,
    )
    verified = delivery.verify_delivery(store, args.batch, counter)
    result = dict(batch=args.batch, directory=str(out_dir), exported=exported, verified=verified)
    if args.verify_datatrove:
        verify_py = ROOT / '.venv-verify' / 'bin' / 'python'
        script = ROOT / 'scripts' / 'verify_delivery_datatrove.py'
        if verify_py.is_file() and script.is_file():
            checks_dir = work / 'checks' / args.batch
            argv = [str(verify_py), str(script), str(out_dir), str(checks_dir),
                    '--tokenizer', str(args.tokenizer)]
            if getattr(args, 'verify_all_pairs', False):
                # Exhaustive word-index comparison is quadratic and documented
                # for small independent audits only. Large production batches
                # use the default MinHash nomination path instead.
                argv.append('--all-pairs')
            proc = subprocess.run(
                argv,
                capture_output=True, text=True, timeout=600,
            )
            result['datatrove'] = dict(rc=proc.returncode, stdout=proc.stdout[-2000:], stderr=proc.stderr[-1000:])
        else:
            result['datatrove'] = dict(rc=1, skipped=True, reason='venv_verify_missing')
    return result


def run_round(args, work: Path, counter: CounterTokens, stop) -> dict:
    if not hasattr(args, '_collection_scoped'):
        args._collection_scoped = bool(args.project or args.projects_file or args.catalog or args.manifest
                                      or args.repo_projects_file or args.pr_projects_file)
    if grouped() and args._collection_scoped and not hasattr(args, '_collection_projects'):
        names = list(args.project)
        for path in args.projects_file + args.repo_projects_file + args.pr_projects_file:
            names.extend(discover_github.projects(Path(path), {}))
        records, _ = discover_github.load_catalogs(args.catalog)
        names.extend(record['project'] for record in records)
        if args.manifest and not (args.project or args.projects_file or args.catalog or args.repo_projects_file or args.pr_projects_file):
            names.extend(row['project'] for row in pipeline.manifest(args.manifest))
        args._collection_projects = sorted({name.lower() for name in names})
        args._grouped_scope_refill = bool(args.project or args.projects_file or args.catalog or args.repo_projects_file or args.pr_projects_file)
    worker = args.worker or f'single:{os.getpid()}'
    started = time.time()
    summary = dict(started_at=started, worker=worker, errors=[], stage_metrics={})

    def measured(name, begin, before):
        after = http_client.stats()
        delta = {key: after.get(key, 0) - before.get(key, 0)
                 for key in ('graphql_requests', 'graphql_cost', 'graphql_priced')}
        prior = summary['stage_metrics'].get(name, {})
        delta = {key: value + prior.get(key, 0) for key, value in delta.items()}
        summary['stage_metrics'][name] = dict(elapsed_s=round(time.perf_counter() - begin + prior.get('elapsed_s', 0), 6),
                                              graphql_unknown=max(0, delta['graphql_requests'] - delta['graphql_priced']),
                                              **delta)
    # 1. Optional discovery/registration (partial errors do not block queued items).
    if args.project or args.projects_file or args.catalog or args.manifest or args.repo_projects_file or args.pr_projects_file:
        stage_start, stage_before = time.perf_counter(), http_client.stats()
        try:
            disc = _run_discovery(args, work, stop)
            summary['discover'] = disc
            if disc.get('rc'):
                summary['errors'].append('discover_nonzero')
        except Exception as exc:
            summary['discover'] = dict(error=f'{type(exc).__name__}: {str(exc)[:300]}')
            summary['errors'].append('discover_failed')
        finally:
            measured('discover', stage_start, stage_before)
    if stop.is_set():
        summary.update(stopped=True, finished_at=time.time(), traffic=http_client.stats(),
                       traffic_scope='process_cumulative')
        summary['elapsed_s'] = round(summary['finished_at'] - started, 3)
        return summary
    with closing(Store()) as store:
        if grouped() and args._collection_scoped:
            projects = list(args._collection_projects)
            discovery = summary.get('discover', {})
            for entry in [discovery, *discovery.get('lines', {}).values()]:
                projects.extend(entry.get('projects', []))
            args._collection_projects = sorted(set(projects))
            store._collection_source_ids = {row['source_id'] for row in store.query(
                'SELECT source_id FROM data_source_registry WHERE project IN %s AND NOT (' +
                store_module.Store._source_excluded_sql('') + ')', (tuple(projects),))} if projects else set()
        statuses = Counter()
        batches = 0
        phases = 2 if grouped() and args.line == 'both' else 1
        phase, cpu_progress = 0, False
        while phase < phases or cpu_progress:
            phase += 1
            cpu_progress = False
            # 2. Fetch, assemble, anonymize, tokenize.
            stage_start = None
            while not stop.is_set() and (args.max_batches is None or batches < args.max_batches):
                if stage_start is None:
                    stage_start, stage_before = time.perf_counter(), http_client.stats()
                items = pipeline.run(store, None, worker, counter, once=True, stop=stop,
                                     refill=not args.no_pr_refill and (not args._collection_scoped or (grouped() and getattr(args, '_grouped_scope_refill', False))))
                if not items and getattr(store, '_refill_progress', False) is not True:
                    break
                statuses.update(item['status'] for item in items)
                batches += 1
            if stage_start is not None:
                measured('collect', stage_start, stage_before)
            summary['collect'] = dict(batches=batches, items=sum(statuses.values()), statuses=dict(statuses))
            # 3. Local SSD 30-bucket signature merge.
            if not stop.is_set():
                stage_start, stage_before = time.perf_counter(), http_client.stats()
                merged = dedup.merge_pending(store, limit=args.merge_limit, workers=args.merge_workers)
                previous = summary.get('merge', {})
                summary['merge'] = {key: value + previous.get(key, 0) if type(value) in (int, float) else value
                                    for key, value in merged.items()}
                measured('merge', stage_start, stage_before)
                cpu_progress = type(merged.get('batch')) is int and merged['batch'] > 0
            # 4. CPU full-text pair verification.
            if not stop.is_set():
                stage_start, stage_before = time.perf_counter(), http_client.stats()
                pairs = _drain_pairs(store, worker, args.max_pairs, stop)
                previous = summary.get('pairs', {})
                summary['pairs'] = dict(processed=previous.get('processed', 0) + pairs.get('processed', 0),
                    decisions=dict(Counter(previous.get('decisions', {})) + Counter(pairs.get('decisions', {}))))
                measured('pairs', stage_start, stage_before)
                cpu_progress |= any(type(count) is int and count > 0 for decision, count
                                    in pairs.get('decisions', {}).items() if decision not in ('error', 'failed', 'superseded'))
            # 5. Deterministic machine review & internal selection.
            if not stop.is_set():
                stage_start, stage_before = time.perf_counter(), http_client.stats()
                history = machine_review.History([])
                review_options = {}
                if grouped():
                    finalize_only = os.getenv('DATACOLLECT_PRE_SCREEN', '1') != '0'
                    review_options['finalize_only'] = finalize_only
                    scope = store.__dict__.get('_collection_source_ids')
                    if scope is not None:
                        state = 'pending_dedup' if finalize_only else 'pending_review'
                        review_options['items'] = [row['winner_item_id'] for row in store.query(
                            "SELECT t.winner_item_id FROM data_text t "
                            "JOIN data_source_registry s ON s.source_id=t.source_id "
                            "WHERE t.source_id IN %s AND t.content_status=%s AND t.dedup_state='checked' " +
                            'AND NOT (' + store_module.Store._source_excluded_sql('s') + ') ' +
                            ('AND t.proof_location IS NOT NULL ' if finalize_only else '') +
                            "ORDER BY t.text_id LIMIT %s", (tuple(scope) or (-1,), state, args.review_limit))]
                review = machine_review.run_batch(store, history, counter, stop, apply=True,
                                                  limit=args.review_limit, **review_options)
                summary['machine_review'] = dict(Counter(summary.get('machine_review', {})) + Counter(review['counts']))
                measured('machine_review', stage_start, stage_before)
                cpu_progress |= any(type(review['counts'].get(status)) is int and review['counts'][status] > 0
                                    for status in ('selected', 'rejected', 'needs_review', 'duplicate'))
                if review['counts'].get('error', 0):
                    summary['errors'].append('machine_review_failed')
                    summary['machine_review_errors'] = [
                        dict(item_id=row['item_id'], error=str(row.get('error', 'Exception'))[:100])
                        for row in review.get('items', []) if row.get('status') == 'error'
                    ][:20]
            if stop.is_set() or (args.max_batches is not None and batches >= args.max_batches):
                break
            # Only state-changing CPU work can reopen an empty grouped queue.
            # Blocked/error-only reviews stop here instead of polling the same work.
            cpu_progress = grouped() and cpu_progress
        # 6. Optional delivery export & independent readback.
        if args.batch and not stop.is_set():
            stage_start, stage_before = time.perf_counter(), http_client.stats()
            try:
                summary['delivery'] = _export_and_verify(store, args, counter, work)
                if (summary['delivery'].get('datatrove') or {}).get('rc', 0) != 0:
                    summary['errors'].append('datatrove_nonzero')
            except Exception as exc:
                summary['delivery'] = dict(error=f'{type(exc).__name__}: {str(exc)[:400]}')
                summary['errors'].append('delivery_failed')
            finally:
                measured('delivery', stage_start, stage_before)
        summary['ledger'] = _db_summary(store)
    summary['traffic'] = http_client.stats()
    summary['traffic_scope'] = 'process_cumulative'
    tok = http_client.token_stats()
    if tok:
        summary['by_token'] = tok
    summary['finished_at'] = time.time()
    summary['elapsed_s'] = round(summary['finished_at'] - started, 3)
    return summary


def build_parser():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument('--once', action='store_true', help='Run one full end-to-end round')
    mode.add_argument('--continuous', action='store_true', help='Loop rounds until SIGTERM/SIGINT')
    mode.add_argument('--status', action='store_true', help='Print runner liveness and MySQL ledger status')
    mode.add_argument('--stop', action='store_true', help='Send SIGTERM to active single_machine PID and wait')
    parser.add_argument('--init', action='store_true', help='Ensure 5 InnoDB tables exist before running')
    parser.add_argument('--max-rounds', type=int, help='Stop continuous mode after N rounds')
    parser.add_argument('--sleep', type=float, default=15.0, help='Idle wait seconds in continuous mode')
    parser.add_argument('--timeout', type=float, default=30.0, help='Seconds to wait during --stop')
    parser.add_argument('--tokenizer', default=str(WORK / 'models/qwen2.5.json'))
    parser.add_argument('--worker')
    parser.add_argument('--project', action='append', default=[])
    parser.add_argument('--projects-file', type=Path, action='append', default=[])
    parser.add_argument('--catalog', type=Path, action='append', default=[])
    parser.add_argument('--repo-projects-file', type=Path, action='append', default=[], help='Repo-only Codex project list; repeatable')
    parser.add_argument('--pr-projects-file', type=Path, action='append', default=[], help='PR-only Codex project list; repeatable')
    parser.add_argument('--manifest', type=Path, help='With sources: append discovered candidates; alone: register candidate CSV')
    parser.add_argument('--state', type=Path, help='Cursor path; separate lists add -repo/-pr before the suffix')
    parser.add_argument('--line', choices=['repo', 'pr', 'both'], default=(
        os.getenv('DATACOLLECT_COLLECT_KIND') or ('pr' if os.getenv('DATACOLLECT_MODE') == 'prod' else 'both')))
    parser.add_argument('--no-pr-refill', action='store_true', help='Consume registered PR tasks without requesting further inventory')
    parser.add_argument('--zero-api', action='store_true')
    parser.add_argument('--verify-original', action='store_true', help='Zero-API repo discovery: verify public non-fork identity via GraphQL')
    parser.add_argument('--pages', type=int)
    parser.add_argument('--pr-per-project', type=int, help='Bounded PR trial; requires --pages 1 --prioritize')
    parser.add_argument('--pr-trial-page', type=int, help='Positive PR trial page; use with --pr-per-project')
    parser.add_argument('--newest-first', action='store_true')
    parser.add_argument('--prioritize', action='store_true')
    parser.add_argument('--fill-sizes', action='store_true')
    parser.add_argument('--pr-slim', action='store_true', help='Enable DATACOLLECT_PR_SLIM=1')
    parser.add_argument('--repo-transport', choices=['git', 'selective', 'codeload'])
    parser.add_argument('--max-batches', type=int, help='Max collection claims per round')
    parser.add_argument('--merge-limit', type=int, default=100000)
    parser.add_argument('--merge-workers', type=int, default=2)
    parser.add_argument('--max-pairs', type=int, default=100)
    parser.add_argument('--review-limit', type=int, default=100)
    parser.add_argument('--batch', help='Optional delivery batch name to export and verify')
    parser.add_argument('--delivery-dir', help='Optional output directory for --batch')
    parser.add_argument('--rows-per-part', type=int, default=1000)
    parser.add_argument('--allow-internal-imbalance', action='store_true')
    parser.add_argument('--verify-datatrove', action='store_true')
    parser.add_argument('--verify-all-pairs', action='store_true',
                        help='With --verify-datatrove: exhaustive O(n^2) small-batch audit; not for large batches')
    return parser


from datacollect.repo_policy import command_environment


@command_environment
def main(argv=None):
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.max_rounds is not None and args.max_rounds < 1:
        parser.error('--max-rounds must be positive')
    if args.max_batches is not None and args.max_batches < 1:
        parser.error('--max-batches must be positive')
    if args.max_pairs < 1 or args.review_limit < 1 or args.merge_limit < 1 or args.merge_workers < 1:
        parser.error('Batch limits and workers must be positive')
    separate = bool(args.repo_projects_file or args.pr_projects_file)
    if separate and (args.project or args.projects_file or args.catalog or args.line != 'both'):
        parser.error('Use line-specific project lists alone with --line both')
    pr_input = bool(args.pr_projects_file) if separate else bool(args.project or args.projects_file or args.catalog)
    if args.pr_trial_page is not None and (args.pr_trial_page < 1 or args.pr_per_project is None):
        parser.error('--pr-trial-page must be positive and requires --pr-per-project')
    args.pr_trial_page = args.pr_trial_page or 1
    if args.pr_per_project is not None and (not 1 <= args.pr_per_project <= 100 or args.pages != 1 or not args.prioritize
            or not pr_input or (not separate and args.line != 'pr') or args.state):
        parser.error('--pr-per-project requires 1..100, PR input, --pages 1 --prioritize and no --state')
    if args.zero_api and (not args.repo_projects_file if separate else args.line != 'repo'):
        parser.error('--zero-api requires --line repo or a Repo project list')
    if args.verify_all_pairs and not args.verify_datatrove:
        parser.error('--verify-all-pairs requires --verify-datatrove')
    if args.pages is not None and args.pages < 1:
        parser.error('--pages must be positive')
    if args.fill_sizes and not args.prioritize:
        parser.error('--fill-sizes requires --prioritize')
    work = _apply_defaults(args)
    if args.status:
        return show_status(work)
    if args.stop:
        return stop_runner(work, args.timeout)
    pid_path = _acquire_pid(work)
    try:
        if args.init:
            with closing(Store()) as store:
                store.init()
        counter = CounterTokens(args.tokenizer)
        rounds = 0
        had_error = False
        with stop_on_signal() as stop:
            while not stop.is_set():
                summary = run_round(args, work, counter, stop)
                rounds += 1
                summary['round'] = rounds
                had_error |= bool(summary.get('errors'))
                _write_json(_status_file(work), summary)
                print(json.dumps(summary, ensure_ascii=False), flush=True)
                if args.once or (args.max_rounds is not None and rounds >= args.max_rounds):
                    break
                # Only discover on the first round in continuous mode unless new items arrive externally.
                args.project, args.projects_file, args.catalog, args.manifest = [], [], [], None
                args.repo_projects_file, args.pr_projects_file = [], []
                if stop.is_set():
                    break
                if not summary.get('collect', {}).get('items') and not summary.get('pairs', {}).get('processed'):
                    stop.wait(args.sleep)
        return int(had_error)
    finally:
        if _read_pid(pid_path) == os.getpid():
            pid_path.unlink(missing_ok=True)


if __name__ == '__main__':
    raise SystemExit(main())
