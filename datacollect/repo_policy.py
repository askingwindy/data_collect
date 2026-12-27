"""Repository grouping rules shared by collection and delivery."""
import os
from functools import wraps
from datetime import datetime, timezone


def grouped():
    """Production always uses complete repository groups; dev may run diagnostics."""
    return os.getenv('DATACOLLECT_MODE', 'dev') == 'prod' or os.getenv('DATACOLLECT_GROUPED') == '1'


def collection_defaults():
    """Use the measured fast PR path for normal grouped collection commands."""
    if grouped() and os.getenv('DATACOLLECT_COLLECT_KIND', 'both') != 'repo':
        os.environ.setdefault('DATACOLLECT_PR_SLIM', '1')
        os.environ.setdefault('DATACOLLECT_GIT_BATCH', '1')


def merged_before(value=None):
    value = value or os.getenv('DATACOLLECT_MERGED_BEFORE')
    if value is None:
        raise ValueError('DATACOLLECT_MERGED_BEFORE is required for grouped PR collection')
    try:
        parsed = datetime.fromisoformat(value.replace('Z', '+00:00'))
        if parsed.tzinfo is None or parsed.utcoffset().total_seconds() != 0:
            raise ValueError
    except (ValueError, TypeError, AttributeError) as exc:
        raise ValueError('DATACOLLECT_MERGED_BEFORE must be an ISO UTC timestamp') from exc
    return parsed.astimezone(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')


def explicitly_excluded(meta):
    return bool((meta.get('source_identity') or {}).get('excluded'))


def excluded(meta):
    identity = meta.get('source_identity') or {}
    return bool(identity.get('superseded_by') or explicitly_excluded(meta))


_COMMAND_ENVIRONMENT = (
    'DATACOLLECT_GROUPED', 'DATACOLLECT_MERGED_BEFORE', 'DATACOLLECT_COLLECT_KIND',
    'DATACOLLECT_SHARD_IDS', 'DATACOLLECT_SHARD_ID', 'DATACOLLECT_WORKER_INDEX', 'DATACOLLECT_MODE',
    'DATACOLLECT_WORK_ROOT', 'DATACOLLECT_HTTP_PACE_DIR', 'DATACOLLECT_SCANCODE_BIN',
    'DATACOLLECT_SCANCODE_CACHE', 'TYPECODE_LIBMAGIC_PATH', 'TYPECODE_LIBMAGIC_DB_PATH',
    'DATACOLLECT_PR_SLIM', 'DATACOLLECT_GIT_BATCH', 'DATACOLLECT_REPO_TRANSPORT',
)


def command_environment(function):
    """Scope CLI defaults to an invocation, including in-process callers and errors."""
    @wraps(function)
    def invoke(*args, **kwargs):
        before = {key: os.environ.get(key) for key in _COMMAND_ENVIRONMENT}
        try:
            return function(*args, **kwargs)
        finally:
            for key, value in before.items():
                if value is None:
                    os.environ.pop(key, None)
                else:
                    os.environ[key] = value
    return invoke


def grouped_command(function):
    """Normal commands share the production policy; explicit dev diagnostics may opt out."""
    @command_environment
    @wraps(function)
    def invoke(*args, **kwargs):
        os.environ.setdefault('DATACOLLECT_GROUPED', '1')
        return function(*args, **kwargs)
    return invoke
