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
from datacollect.text import CounterTokens
from datacollect.worker import stop_on_signal
from scripts import discover_github


def _apply_defaults(args):
    os.environ.setdefault('DATACOLLECT_MODE', 'dev')
    if os.getenv('DATACOLLECT_MODE') == 'dev':
        work = Path(os.environ.setdefault('DATACOLLECT_WORK_ROOT', str(WORK / 'dev' / 'native'))).resolve()
        os.environ.setdefault('DATACOLLECT_HTTP_PACE_DIR', str(work / 'pace'))
    else:
        work = Path(os.environ['DATACOLLECT_WORK_ROOT']).resolve()
    if getattr(args, 'pr_slim', False):
        os.environ['DATACOLLECT_PR_SLIM'] = '1'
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
        selections=store.query('SELECT COUNT(*) AS n FROM data_selection')[0]['n'],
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


def _run_discovery(args, work: Path) -> dict:
    has_source = bool(args.project or args.projects_file or args.catalog)
    if args.manifest and not has_source:
        with closing(Store()) as store:
            ids, errors = pipeline.register_manifest(store, args.manifest)
        return dict(registered=len(set(ids)), errors=errors, rc=int(bool(errors)))
    if not has_source:
        return dict(skipped=True, rc=0)
    argv = ['--line', args.line, '--register']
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
    if args.pages:
        argv += ['--pages', str(args.pages)]
    if args.newest_first:
        argv.append('--newest-first')
    if args.prioritize:
        argv.append('--prioritize')
    if args.fill_sizes:
        argv.append('--fill-sizes')
    state_path = Path(args.state) if args.state else (work / 'inventory-state.json')
    argv += ['--state', str(state_path)]
    rc = discover_github.main(argv)
    return dict(rc=rc, state=str(state_path), traffic=http_client.stats())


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
    rows = store.query(
        'SELECT item_id FROM data_selection '
        'WHERE item_id NOT IN (SELECT item_id FROM output_delivery_sample) '
        'ORDER BY item_id'
    )
    ids = [r['item_id'] for r in rows]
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
            proc = subprocess.run(
                [str(verify_py), str(script), str(out_dir), str(checks_dir),
                 '--tokenizer', str(args.tokenizer), '--all-pairs'],
                capture_output=True, text=True, timeout=600,
            )
            result['datatrove'] = dict(rc=proc.returncode, stdout=proc.stdout[-2000:], stderr=proc.stderr[-1000:])
        else:
            result['datatrove'] = dict(skipped=True, reason='venv_verify_missing')
    return result


def run_round(args, work: Path, counter: CounterTokens, stop) -> dict:
    worker = args.worker or f'single:{os.getpid()}'
    started = time.time()
    summary = dict(started_at=started, worker=worker, errors=[])
    # 1. Optional discovery/registration (partial errors do not block queued items).
    if args.project or args.projects_file or args.catalog or args.manifest:
        try:
            disc = _run_discovery(args, work)
            summary['discover'] = disc
            if disc.get('rc'):
                summary['errors'].append('discover_nonzero')
        except Exception as exc:
            summary['discover'] = dict(error=f'{type(exc).__name__}: {str(exc)[:300]}')
            summary['errors'].append('discover_failed')
    if stop.is_set():
        return summary
    with closing(Store()) as store:
        # 2. Fetch, assemble, anonymize, tokenize.
        collected = []
        batches = 0
        while not stop.is_set() and (args.max_batches is None or batches < args.max_batches):
            items = pipeline.run(store, None, worker, counter, once=True, stop=stop)
            if not items:
                break
            collected.extend(items)
            batches += 1
        summary['collect'] = dict(
            batches=batches,
            items=len(collected),
            statuses=dict(Counter(x['status'] for x in collected)),
        )
        # 3. Local SSD 30-bucket signature merge.
        if not stop.is_set():
            summary['merge'] = dedup.merge_pending(store, limit=args.merge_limit, workers=args.merge_workers)
        # 4. CPU full-text pair verification.
        if not stop.is_set():
            summary['pairs'] = _drain_pairs(store, worker, args.max_pairs, stop)
        # 5. Deterministic machine review & internal selection.
        if not stop.is_set():
            history = machine_review.History([])
            review = machine_review.run_batch(store, history, counter, stop, apply=True, limit=args.review_limit)
            summary['machine_review'] = review['counts']
        # 6. Optional delivery export & independent readback.
        if args.batch and not stop.is_set():
            try:
                summary['delivery'] = _export_and_verify(store, args, counter, work)
                if (summary['delivery'].get('datatrove') or {}).get('rc', 0) != 0:
                    summary['errors'].append('datatrove_nonzero')
            except Exception as exc:
                summary['delivery'] = dict(error=f'{type(exc).__name__}: {str(exc)[:400]}')
                summary['errors'].append('delivery_failed')
        summary['ledger'] = _db_summary(store)
    summary['traffic'] = http_client.stats()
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
    parser.add_argument('--init', action='store_true', help='Ensure 11 InnoDB tables exist before running')
    parser.add_argument('--max-rounds', type=int, help='Stop continuous mode after N rounds')
    parser.add_argument('--sleep', type=float, default=15.0, help='Idle wait seconds in continuous mode')
    parser.add_argument('--timeout', type=float, default=30.0, help='Seconds to wait during --stop')
    parser.add_argument('--tokenizer', default=str(WORK / 'models/qwen2.5.json'))
    parser.add_argument('--worker')
    parser.add_argument('--project', action='append', default=[])
    parser.add_argument('--projects-file', type=Path, action='append', default=[])
    parser.add_argument('--catalog', type=Path, action='append', default=[])
    parser.add_argument('--manifest', type=Path)
    parser.add_argument('--state', type=Path)
    parser.add_argument('--line', choices=['repo', 'pr', 'both'], default='both')
    parser.add_argument('--zero-api', action='store_true')
    parser.add_argument('--pages', type=int)
    parser.add_argument('--newest-first', action='store_true')
    parser.add_argument('--prioritize', action='store_true')
    parser.add_argument('--fill-sizes', action='store_true')
    parser.add_argument('--pr-slim', action='store_true', help='Enable DATACOLLECT_PR_SLIM=1')
    parser.add_argument('--repo-transport', choices=['git', 'codeload'])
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
    return parser


def main(argv=None):
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.max_rounds is not None and args.max_rounds < 1:
        parser.error('--max-rounds must be positive')
    if args.max_batches is not None and args.max_batches < 1:
        parser.error('--max-batches must be positive')
    if args.max_pairs < 1 or args.review_limit < 1 or args.merge_limit < 1 or args.merge_workers < 1:
        parser.error('Batch limits and workers must be positive')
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
                if not summary['collect']['items'] and not summary['pairs']['processed']:
                    stop.wait(args.sleep)
        return int(had_error)
    finally:
        if _read_pid(pid_path) == os.getpid():
            pid_path.unlink(missing_ok=True)


if __name__ == '__main__':
    raise SystemExit(main())
