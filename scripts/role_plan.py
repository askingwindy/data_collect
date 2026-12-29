"""Pure production role plans and read-only start checks.

Building a plan never connects, loads credentials, or creates directories. Only
the role controller's real start action calls preflight().
"""
from contextlib import closing, contextmanager
from dataclasses import dataclass
import ipaddress
import math
import os
from pathlib import Path
import shutil
import socket
import sys

from datacollect import github_auth, repo_policy
from datacollect.github_native import MAX_PR_BATCH, SLIM_MAX_PR_BATCH
from datacollect.objects import production_storage
from datacollect.store import Store, TABLES
from datacollect.scheduling import DEFAULT_PREFETCH_THRESHOLD, MAX_PREFETCH_THRESHOLD
from datacollect.resources import repo_body_byte_limit
from scripts import check_prod


class PlanError(ValueError):
    """A configuration error whose fixed text is safe to display."""


PUBLIC_ENV_KEYS = (
    'DATACOLLECT_MODE', 'DATACOLLECT_OBJECT_STORAGE', 'DATACOLLECT_GROUPED', 'DATACOLLECT_WORK_ROOT',
    'DATACOLLECT_NODE_ID', 'DATACOLLECT_SHARD_ID', 'DATACOLLECT_HTTP_PACE_DIR',
    'DATACOLLECT_PRE_SCREEN', 'DATACOLLECT_SCANCODE_SOCKET', 'DATACOLLECT_SCANCODE_CACHE',
    'DATACOLLECT_SCANCODE_BIN', 'DATACOLLECT_MERGED_BEFORE',
    'DATACOLLECT_MERGE_WORKERS', 'DATACOLLECT_PAIRS_PROCESSES', 'DATACOLLECT_FINALIZE_SHARDS',
    'DATACOLLECT_PR_SLIM', 'DATACOLLECT_GIT_BATCH', 'DATACOLLECT_PR_BATCH',
    'DATACOLLECT_REPO_PROCESSES', 'DATACOLLECT_PR_PROCESSES', 'DATACOLLECT_SCANCODE_WORKERS',
    'DATACOLLECT_PR_BIDIRECTIONAL', 'DATACOLLECT_PR_PREFETCH_THRESHOLD',
    'DATACOLLECT_REPO_BODY_MAX_BYTES', 'DATACOLLECT_LOCAL_GIT_PRESCREEN',
    'DATACOLLECT_PR_OVERLAP', 'DATACOLLECT_GRAPHQL_INTERVAL',
    'DATACOLLECT_GRAPHQL_MAX_INFLIGHT', 'DATACOLLECT_GRAPHQL_CPU_BUDGET_S',
    'DATACOLLECT_REPO_TRANSPORT', 'TOKENIZERS_PARALLELISM',
)


@dataclass
class Plan:
    jobs: list[tuple[str, list[str]]]
    env: dict[str, str]


def _integer(name, default, minimum=1, maximum=None):
    raw = os.getenv(name, str(default))
    if not raw.isdecimal() or int(raw) < minimum or (maximum is not None and int(raw) > maximum):
        raise PlanError(f'{name} has an invalid integer value')
    return int(raw)


def _flag(name, default):
    value = os.getenv(name, default)
    if value not in ('0', '1'):
        raise PlanError(f'{name} must be 0 or 1')
    return value


def _number(name, default, minimum=0, maximum=None):
    try:
        value = float(os.getenv(name, default))
        if not math.isfinite(value) or value < minimum or (maximum is not None and value > maximum):
            raise ValueError
    except (ValueError, TypeError):
        raise PlanError(f'{name} has an invalid numeric value') from None
    return str(value)


def _python(*args):
    return [sys.executable, '-u', *map(str, args)]


@contextmanager
def _environment(values):
    before = {key: os.environ.get(key) for key in values}
    try:
        os.environ.update(values)
        yield
    finally:
        for key, value in before.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value


def _worker(node, suffix):
    value = f'{node}-{suffix}'
    if len(value) > 128:
        raise PlanError('DATACOLLECT_NODE_ID plus worker suffix must fit VARCHAR(128)')
    return value


def _storage():
    try:
        return production_storage()
    except ValueError:
        raise PlanError('DATACOLLECT_OBJECT_STORAGE must be local or oss') from None


def _review_jobs(node, tokenizer, env):
    pairs = _integer('DATACOLLECT_PAIRS_PROCESSES', 1, 1, 256)
    shards = _integer('DATACOLLECT_FINALIZE_SHARDS', 1, 1, 256)
    env.update(DATACOLLECT_PAIRS_PROCESSES=str(pairs), DATACOLLECT_FINALIZE_SHARDS=str(shards))
    jobs = []
    for index in range(pairs):
        name = 'pairs' if pairs == 1 else f'pairs-{index}'
        jobs.append((name, _python('-m', 'scripts.verify_pairs', '--continuous',
                                  '--worker', _worker(node, name))))
    for index in range(shards):
        name = 'finalize' if shards == 1 else f'finalize-{index}'
        jobs.append((name, _python('-m', 'scripts.machine_review', '--finalize-only', '--apply',
                                  '--continuous', '--shards', shards, '--shard', index,
                                  '--tokenizer', tokenizer)))
    return jobs


def build_plan(role):
    """Return commands and non-secret overrides; permit unconfigured previews."""
    if role not in ('hub', 'collector'):
        raise PlanError('role must be hub or collector')
    storage = _storage()
    work = os.getenv('DATACOLLECT_WORK_ROOT') or '<DATACOLLECT_WORK_ROOT>'
    tokenizer = os.getenv('QWEN_TOKENIZER') or '<QWEN_TOKENIZER>'
    node = os.getenv('DATACOLLECT_NODE_ID', socket.gethostname()).strip()
    if not node or len(node.encode()) > 255 or any(c in node for c in '\r\n\x00'):
        raise PlanError('DATACOLLECT_NODE_ID must be a stable name of 1..255 UTF-8 bytes')
    env = dict(DATACOLLECT_MODE='prod', DATACOLLECT_OBJECT_STORAGE=storage, DATACOLLECT_GROUPED='1',
               DATACOLLECT_WORK_ROOT=work, DATACOLLECT_NODE_ID=node,
               DATACOLLECT_HTTP_PACE_DIR=os.getenv('DATACOLLECT_HTTP_PACE_DIR') or str(Path(work) / 'pace'))
    jobs = []
    if role == 'hub':
        merge_workers = _integer('DATACOLLECT_MERGE_WORKERS', 1, 1, 256)
        env['DATACOLLECT_MERGE_WORKERS'] = str(merge_workers)
        jobs = [
            ('merge', _python('-m', 'scripts.merge_signatures', '--workers', merge_workers, '--interval', '2')),
        ]
        if storage == 'oss':
            jobs.extend(_review_jobs(node, tokenizer, env))
    else:
        repos = _integer('DATACOLLECT_REPO_PROCESSES', 1, 0)
        prs = _integer('DATACOLLECT_PR_PROCESSES', 1, 0)
        if not repos + prs:
            raise PlanError('At least one Repo or PR process is required')
        scanners = _integer('DATACOLLECT_SCANCODE_WORKERS', 1)
        shard = str(_integer('DATACOLLECT_SHARD_ID', 1, 1, 65535))
        try:
            body_limit = repo_body_byte_limit()
        except ValueError as exc:
            raise PlanError(str(exc)) from None
        prefetch = _integer('DATACOLLECT_PR_PREFETCH_THRESHOLD', DEFAULT_PREFETCH_THRESHOLD,
                            0, MAX_PREFETCH_THRESHOLD)
        env.update(DATACOLLECT_REPO_PROCESSES=str(repos), DATACOLLECT_PR_PROCESSES=str(prs),
                   DATACOLLECT_SCANCODE_WORKERS=str(scanners),
                   DATACOLLECT_REPO_BODY_MAX_BYTES=str(body_limit),
                   DATACOLLECT_PR_BIDIRECTIONAL=_flag('DATACOLLECT_PR_BIDIRECTIONAL', '1'),
                   DATACOLLECT_PR_PREFETCH_THRESHOLD=str(prefetch),
                   DATACOLLECT_LOCAL_GIT_PRESCREEN=_flag('DATACOLLECT_LOCAL_GIT_PRESCREEN', '0'),
                   DATACOLLECT_SHARD_ID=shard, DATACOLLECT_PRE_SCREEN='1',
                   DATACOLLECT_SCANCODE_SOCKET=os.getenv('DATACOLLECT_SCANCODE_SOCKET') or str(Path(work) / 'scancode.sock'),
                   DATACOLLECT_SCANCODE_CACHE=os.getenv('DATACOLLECT_SCANCODE_CACHE') or str(Path(work) / 'scancode-cache'),
                   DATACOLLECT_PR_SLIM=_flag('DATACOLLECT_PR_SLIM', '1'),
                   DATACOLLECT_GIT_BATCH=_flag('DATACOLLECT_GIT_BATCH', '1'),
                   DATACOLLECT_PR_OVERLAP=_flag('DATACOLLECT_PR_OVERLAP', '0'),
                   DATACOLLECT_GRAPHQL_INTERVAL=_number('DATACOLLECT_GRAPHQL_INTERVAL', '0.25', maximum=60),
                   DATACOLLECT_GRAPHQL_MAX_INFLIGHT=str(_integer('DATACOLLECT_GRAPHQL_MAX_INFLIGHT', 1, 0)),
                   DATACOLLECT_GRAPHQL_CPU_BUDGET_S=_number('DATACOLLECT_GRAPHQL_CPU_BUDGET_S', '45'),
                   TOKENIZERS_PARALLELISM=os.getenv('TOKENIZERS_PARALLELISM', 'false'))
        for name in ('DATACOLLECT_SCANCODE_BIN', 'DATACOLLECT_MERGED_BEFORE'):
            if name in os.environ:
                env[name] = os.environ[name]
        if 'DATACOLLECT_PR_BATCH' in os.environ:
            cap = SLIM_MAX_PR_BATCH if env['DATACOLLECT_PR_SLIM'] == '1' else MAX_PR_BATCH
            env['DATACOLLECT_PR_BATCH'] = str(_integer('DATACOLLECT_PR_BATCH', cap, 1, cap))
        if os.getenv('DATACOLLECT_REPO_TRANSPORT') not in (None, 'git', 'selective', 'codeload'):
            raise PlanError('DATACOLLECT_REPO_TRANSPORT must be git, selective or codeload')
        if 'DATACOLLECT_REPO_TRANSPORT' in os.environ:
            env['DATACOLLECT_REPO_TRANSPORT'] = os.environ['DATACOLLECT_REPO_TRANSPORT']
        jobs.append(('scancode', _python('-m', 'datacollect.repository_licenses',
                                         '--scancode-server', env['DATACOLLECT_SCANCODE_SOCKET'], '--workers', scanners)))
        for index, line in enumerate(['repo'] * repos + ['pr'] * prs):
            name = f'{line}-{index}'
            jobs.append((name, _python('-m', 'datacollect', 'run', '--continuous', '--line', line,
                                       '--worker', _worker(node, name), '--shard-id', shard,
                                       '--worker-index', index, '--tokenizer', tokenizer)))
        if storage == 'local':
            # One collector owns all local bodies and proof; retain the existing
            # global review queue and configured finalizer shards, including PRs.
            jobs.extend(_review_jobs(node, tokenizer, env))
    return Plan(jobs, env)


def preflight(role, plan):
    """Check an explicitly configured production environment, without writes."""
    if role not in ('hub', 'collector'):
        raise PlanError('role must be hub or collector')
    if plan.env.get('DATACOLLECT_OBJECT_STORAGE') != _storage():
        raise PlanError('DATACOLLECT_OBJECT_STORAGE changed after planning')
    # Check before applying overrides: a dev shell must never silently become prod.
    issues = check_prod.configuration_issues()
    if issues:
        raise PlanError('Production configuration missing or invalid: ' + ', '.join(sorted(set(issues))))
    host = os.environ['DATACOLLECT_DB_HOST'].strip().strip('[]').rstrip('.').lower()
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        address = None
    if host == 'localhost' or host.endswith('.localhost') or (address and (address.is_loopback or address.is_unspecified)):
        raise PlanError('DATACOLLECT_DB_HOST must use shared non-loopback MySQL')
    needs_tokenizer = any('--tokenizer' in command for _, command in plan.jobs)
    for name in (('DATACOLLECT_WORK_ROOT', 'QWEN_TOKENIZER') if needs_tokenizer else ('DATACOLLECT_WORK_ROOT',)):
        value = os.getenv(name, '')
        if not value or not Path(value).is_absolute():
            raise PlanError(f'{name} must be an explicit absolute path')
    if plan.env.get('DATACOLLECT_WORK_ROOT') != os.environ['DATACOLLECT_WORK_ROOT']:
        raise PlanError('DATACOLLECT_WORK_ROOT changed after planning')
    with _environment(plan.env):
        if any(name.startswith('pr-') for name, _ in plan.jobs):
            try:
                repo_policy.merged_before()
            except ValueError:
                raise PlanError('DATACOLLECT_MERGED_BEFORE must be an ISO UTC timestamp for PR collection') from None
        if role == 'collector':
            try:
                if not github_auth.has_credentials():
                    raise ValueError
            except Exception:
                raise PlanError('DATACOLLECT_GITHUB_TOKENS_FILE must configure valid GitHub credentials '
                                'for DATACOLLECT_NODE_ID') from None
        if needs_tokenizer and not check_prod.check_tokenizer(Path(os.environ['QWEN_TOKENIZER']))['ready']:
            raise PlanError('QWEN_TOKENIZER could not be loaded')
        if role == 'collector':
            binary = os.getenv('DATACOLLECT_SCANCODE_BIN') or shutil.which('scancode')
            resolved = shutil.which(binary) if binary else None
            if not resolved:
                raise PlanError('DATACOLLECT_SCANCODE_BIN or executable scancode is required')
            # The shared server is not running yet; probe the binary directly.
            with _environment({'DATACOLLECT_SCANCODE_SOCKET': ''}):
                if not check_prod.check_scancode()['ready']:
                    raise PlanError('ScanCode could not complete the ISC deployment check')
        try:
            with closing(Store()) as store:
                report = store.schema_report()
        except Exception:
            raise PlanError('Production MySQL connection or schema read failed') from None
        if (set(report['tables']) != TABLES or set(report['engines']) != TABLES
                or report['views'] or report['foreign_keys']
                or any(engine != 'InnoDB' for engine in report['engines'].values())):
            raise PlanError('Production schema must contain exactly five InnoDB tables without foreign keys or views')
        if report.get('github_repo_id_collation') != 'utf8mb4_bin':
            raise PlanError('Production github_repo_id must use utf8mb4_bin collation')
        if not report.get('source_item_index_ready'):
            raise PlanError('Production data_candidate requires the by_source_item index')
        if not report.get('scheduling_ready'):
            raise PlanError('Production scheduling columns and visible indexes must match the current schema')
