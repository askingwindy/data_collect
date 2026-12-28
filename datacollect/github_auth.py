"""Authorized GitHub token pool with per-token quota state and zero plaintext logging.

Supports single DATACOLLECT_GITHUB_TOKEN (backwards-compatible default) or
DATACOLLECT_GITHUB_TOKENS_FILE (JSON array of PAT or GitHub App Installation entries).
Assigned pools select this node only; prod requires assignments. PAT entries use
either an inline token or token_env resolved only on the assigned node.
"""
from base64 import urlsafe_b64encode
from copy import deepcopy
from fcntl import LOCK_EX, LOCK_SH, flock
from hashlib import sha256
import json
import os
from pathlib import Path
import socket
import threading
import time
import uuid

_LOCK = threading.Lock()
_STATS = {}
_APP_CACHE = {}
_MEM_STATE = {}
_MEM_BUDGET = {}
_POOL_CACHE = None
_POOL_SIGNATURE = None

INFLIGHT_STALE_S = 90.0
BUDGET_WINDOW_S = 60.0
DEFAULT_RESERVE_S = 1.5
MAX_RTT_SUBTRACT_S = 0.5
DEFAULT_CPU_BUDGET_S = 45.0
MIN_BUDGET_S = 20.0
AIMD_DROP_FACTOR = 0.65
AIMD_RECOVER_S = 1.5
MAX_BUDGET_SAMPLES = 500


def _b64url(data: bytes) -> str:
    return urlsafe_b64encode(data).rstrip(b'=').decode('ascii')


def _sign_app_jwt(app_id: str, private_key_path: str, *, now=None) -> str:
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import padding

    ts = int(time.time() if now is None else now)
    header = _b64url(json.dumps({'alg': 'RS256', 'typ': 'JWT'}, separators=(',', ':')).encode('ascii'))
    payload = _b64url(json.dumps({'iat': ts - 60, 'exp': ts + 540, 'iss': str(app_id)}, separators=(',', ':')).encode('ascii'))
    signing_input = f'{header}.{payload}'.encode('ascii')
    key = serialization.load_pem_private_key(Path(private_key_path).read_bytes(), password=None)
    signature = key.sign(signing_input, padding.PKCS1v15(), hashes.SHA256())
    return f'{header}.{payload}.{_b64url(signature)}'


def _token_hash(token_id: str) -> str:
    return sha256(token_id.encode('utf-8')).hexdigest()[:12]


_DEFAULT_STATE = {
    'remaining': 5000,
    'reset_at': 0.0,
    'cooldown_until': 0.0,
    'secondary_until': 0.0,
    'secondary_strikes': 0,
    'quota_known': False,
    'reserve_cost': 1,
    'probe_after': 0.0,
    'retired_reset_at': 0.0,
    'quota_probe': False,
}


def _prepare_quota(st, now=None):
    """Keep server observations separate from temporary request reservations."""
    now = time.time() if now is None else now
    st.setdefault('quota_known', 'remaining' in st)
    for key, value in _DEFAULT_STATE.items():
        st.setdefault(key, value)
    st.setdefault('server_remaining', int(st['remaining']))
    reservations = st.setdefault('inflight_reserved', {})
    reset = float(st['reset_at'])
    if (reset and reset <= now) or (st['probe_after'] and st['probe_after'] <= now):
        st['retired_reset_at'] = max(float(st['retired_reset_at']), reset)
        st.update(reset_at=0.0, probe_after=0.0, quota_known=False, reserve_cost=1, quota_probe=False)
        reservations.clear()
    stale = [sid for sid, entry in reservations.items()
             if now - entry['started_at'] >= INFLIGHT_STALE_S]
    if stale:
        for sid in stale:
            reservations.pop(sid)
        # A lost request may have consumed points. Probe instead of inventing a refund.
        st.update(quota_probe=True, reserve_cost=1)
    st['remaining'] = max(0, int(st['server_remaining']) - sum(
        entry['cost'] for entry in reservations.values() if not entry.get('observed')))
    return st


def _normalize_resource(resource: str) -> str:
    res = (resource or 'graphql').strip().lower()
    if res and all(ch.isalnum() or ch == '_' for ch in res):
        return res
    return 'graphql'


def _merge_state(st, *, remaining=None, reset_at=None, cooldown_until=None, secondary_until=None,
                 secondary_strikes=None):
    for key, val in _DEFAULT_STATE.items():
        st.setdefault(key, val)
    if remaining is not None:
        st['remaining'] = int(remaining)
        st['server_remaining'] = int(remaining)
        st['quota_known'] = True
    if reset_at is not None:
        st['reset_at'] = float(reset_at)
    if cooldown_until is not None:
        st['cooldown_until'] = max(float(st['cooldown_until']), float(cooldown_until))
    if secondary_until is not None:
        st['secondary_until'] = max(float(st['secondary_until']), float(secondary_until))
    if secondary_strikes is not None:
        st['secondary_strikes'] = max(0, int(secondary_strikes))
    if remaining is not None and not st['reset_at'] and not st['probe_after']:
        st['probe_after'] = time.time() + 60
    if st['reset_at']:
        st['probe_after'] = 0.0
    return st


def record_usage(token_id: str, *, requests=0, graphql_cost=0, switches=0, throttles=0):
    if not token_id:
        return
    with _LOCK:
        rec = _STATS.setdefault(token_id, {'requests': 0, 'graphql_cost': 0, 'switches': 0, 'throttles': 0})
        rec['requests'] += requests
        rec['graphql_cost'] += graphql_cost
        rec['switches'] += switches
        rec['throttles'] += throttles


def token_stats():
    with _LOCK:
        return {tid: vals.copy() for tid, vals in sorted(_STATS.items())}


def reset_pool_cache():
    global _POOL_CACHE, _POOL_SIGNATURE
    with _LOCK:
        _POOL_CACHE = None
        _POOL_SIGNATURE = None
        _MEM_STATE.clear()
        _MEM_BUDGET.clear()
        _APP_CACHE.clear()
        _STATS.clear()


def _credential_node():
    node = os.getenv('DATACOLLECT_NODE_ID', socket.gethostname()).strip()
    if not node:
        raise ValueError('DATACOLLECT_NODE_ID must be non-empty')
    return node


def _secret_digest(secret):
    return sha256(secret.encode('utf-8')).hexdigest()


def _env_signature(entries):
    return tuple((entry['token_env'], _secret_digest(os.getenv(entry['token_env'], '')))
                 for entry in entries if 'token_env' in entry)


def _valid_secret(secret, *, assigned=False):
    return (isinstance(secret, str) and bool(secret) and secret.isascii() and secret.isprintable()
            and (not assigned or not any(ch.isspace() for ch in secret)))


def _parse_entries(raw, *, node, assigned):
    seen, secrets, env_names, installations = set(), set(), set(), set()
    selected = []
    for item in raw:
        if not isinstance(item, dict) or not isinstance(item.get('id'), str) or not item['id'].strip():
            raise ValueError('Each token pool entry requires a non-empty string id')
        tid = item['id'].strip()
        identity = tid.casefold() if assigned else tid
        if identity in seen:
            raise ValueError('Duplicate token pool id')
        seen.add(identity)
        if assigned and (not isinstance(item.get('node'), str) or not item['node'].strip()):
            raise ValueError('Each assigned token pool entry requires a non-empty string node')
        local = not assigned or item['node'].strip() == node
        kind = item.get('type', 'token')
        if kind == 'token':
            if ('token' in item) == ('token_env' in item):
                raise ValueError('Each PAT entry requires exactly one of token or token_env')
            entry = dict(id=tid, type='token')
            if 'token' in item:
                secret = item['token']
                if not _valid_secret(secret, assigned=assigned):
                    raise ValueError('Invalid token value in token pool')
                if assigned and secret in secrets:
                    raise ValueError('Duplicate token value in token pool')
                secrets.add(secret)
                entry['token'] = secret
            else:
                name = item['token_env']
                if (not isinstance(name, str) or not name or not name.isascii()
                        or not (name[0].isalpha() or name[0] == '_')
                        or not all(ch.isalnum() or ch == '_' for ch in name)):
                    raise ValueError('Invalid token_env name in token pool')
                if assigned and name in env_names:
                    raise ValueError('Duplicate token_env in token pool')
                env_names.add(name)
                entry['token_env'] = name
        elif kind == 'github_app':
            for field in ('app_id', 'installation_id', 'private_key_path'):
                if not item.get(field):
                    raise ValueError(f'GitHub App entry missing {field}')
            installation = str(item['installation_id']).strip()
            installation_key = str(int(installation)) if installation.isdecimal() else installation
            if assigned and installation_key in installations:
                raise ValueError('Duplicate GitHub App installation in token pool')
            installations.add(installation_key)
            entry = dict(id=tid, type='github_app', app_id=str(item['app_id']),
                         installation_id=installation, private_key_path=str(item['private_key_path']))
        else:
            raise ValueError('Unsupported token pool type')
        if local:
            selected.append(entry)
    # Foreign environment names are intentionally never resolved on this node.
    for entry in selected:
        if 'token_env' in entry:
            secret = os.getenv(entry['token_env'], '')
            if not _valid_secret(secret, assigned=assigned):
                raise ValueError('Missing or invalid local token_env credential')
            if assigned and secret in secrets:
                raise ValueError('Duplicate resolved token value in token pool')
            secrets.add(secret)
            entry['token'] = secret
    return selected


def _load_entries():
    global _POOL_CACHE, _POOL_SIGNATURE
    tokens_file = os.getenv('DATACOLLECT_GITHUB_TOKENS_FILE', '').strip()
    mode = os.getenv('DATACOLLECT_MODE', 'dev')
    node = _credential_node()
    if mode == 'prod' and not tokens_file:
        raise ValueError('prod requires DATACOLLECT_GITHUB_TOKENS_FILE with node assignments')
    single = os.getenv('DATACOLLECT_GITHUB_TOKEN', '') if not tokens_file else ''
    sig = (mode, node, tokens_file, _secret_digest(single) if single else '')
    if tokens_file:
        path = Path(tokens_file)
        try:
            if not path.is_file():
                raise ValueError('DATACOLLECT_GITHUB_TOKENS_FILE must be a regular file')
            st = path.stat()
        except OSError:
            raise ValueError('DATACOLLECT_GITHUB_TOKENS_FILE is not readable') from None
        sig += (st.st_mtime_ns, st.st_ctime_ns, st.st_size, st.st_ino)
    with _LOCK:
        if (_POOL_CACHE is not None and _POOL_SIGNATURE[:-1] == sig
                and _POOL_SIGNATURE[-1] == _env_signature(_POOL_CACHE)):
            return _POOL_CACHE
    entries = []
    if tokens_file:
        try:
            raw = json.loads(path.read_text(encoding='utf-8'))
        except (OSError, UnicodeError, ValueError):
            raise ValueError('DATACOLLECT_GITHUB_TOKENS_FILE must contain valid JSON') from None
        if not isinstance(raw, list) or not raw:
            raise ValueError('DATACOLLECT_GITHUB_TOKENS_FILE must be a non-empty JSON array')
        assigned = mode == 'prod' or any(isinstance(item, dict) and 'node' in item for item in raw)
        entries = _parse_entries(raw, node=node, assigned=assigned)
        if mode == 'prod' and not entries:
            raise ValueError('No GitHub credentials assigned to this node')
    elif single:
        if not _valid_secret(single):
            raise ValueError('Invalid DATACOLLECT_GITHUB_TOKEN')
        entries.append(dict(id='default', type='token', token=single))
    with _LOCK:
        signature = sig + (_env_signature(entries),)
        if _POOL_SIGNATURE != signature:
            _APP_CACHE.clear()
        _POOL_CACHE = entries
        _POOL_SIGNATURE = signature
        for entry in entries:
            if entry['type'] == 'github_app':
                entry['_pool_signature'] = _POOL_SIGNATURE
    return entries


def _state_path(token_id: str, resource: str = 'graphql'):
    directory = os.getenv('DATACOLLECT_HTTP_PACE_DIR')
    if not directory:
        return None
    folder = Path(directory)
    folder.mkdir(parents=True, exist_ok=True)
    res = _normalize_resource(resource)
    return folder / f'{res}.{_token_hash(token_id)}.json'


def _budget_path(token_id: str):
    directory = os.getenv('DATACOLLECT_HTTP_PACE_DIR')
    if not directory:
        return None
    folder = Path(directory)
    folder.mkdir(parents=True, exist_ok=True)
    return folder / f'graphql_budget.{_token_hash(token_id)}.json'


def read_token_state(token_id: str, resource: str = 'graphql'):
    res = _normalize_resource(resource)
    path = _state_path(token_id, res)
    if path is None:
        with _LOCK:
            return _prepare_quota(deepcopy(_MEM_STATE.get((token_id, res), _DEFAULT_STATE)))
    if not path.exists():
        return _prepare_quota(_DEFAULT_STATE.copy())
    with os.fdopen(os.open(path, os.O_CREAT | os.O_RDWR, 0o600), 'r+b') as fh:
        flock(fh, LOCK_EX)
        raw = fh.read()
        if not raw:
            return _prepare_quota(_DEFAULT_STATE.copy())
        try:
            data = json.loads(raw.decode('utf-8'))
            data.setdefault('probe_after', path.stat().st_mtime + 60
                            if data.get('remaining') is not None and not data.get('reset_at') else 0)
            return _prepare_quota(data)
        except (ValueError, TypeError):
            return _prepare_quota(_DEFAULT_STATE.copy())


def update_token_state(token_id: str, *, resource: str = 'graphql', remaining=None, reset_at=None,
                       cooldown_until=None, secondary_until=None, secondary_strikes=None):
    """Persist non-secret quota/cooldown state only; never write token material."""
    def update(st):
        if st.get('mining_shared') and (remaining is not None or reset_at is not None):
            _merge_observation(st, remaining=remaining, reset_at=reset_at)
            observed_remaining, observed_reset = None, None
        else:
            observed_remaining, observed_reset = remaining, reset_at
        return _merge_state(st, remaining=observed_remaining, reset_at=observed_reset,
                            cooldown_until=cooldown_until, secondary_until=secondary_until,
                            secondary_strikes=secondary_strikes).copy()
    return _modify_token_state(token_id, resource, update)


def _modify_token_state(token_id, resource, operation):
    """Apply one quota operation under the same lock used by response writers."""
    res = _normalize_resource(resource)
    path = _state_path(token_id, res)
    if path is None:
        with _LOCK:
            st = _MEM_STATE.setdefault((token_id, res), _DEFAULT_STATE.copy())
            _prepare_quota(st)
            result = operation(st)
            _prepare_quota(st)
            return st.copy() if isinstance(result, dict) else result
    with os.fdopen(os.open(path, os.O_CREAT | os.O_RDWR, 0o600), 'r+b') as fh:
        flock(fh, LOCK_EX)
        raw = fh.read()
        try:
            st = json.loads(raw) if raw else {}
        except ValueError:
            st = {}
        st.setdefault('probe_after', time.time() + 60 if 'remaining' in st and not st.get('reset_at') else 0)
        _prepare_quota(st)
        result = operation(st)
        _prepare_quota(st)
        fh.seek(0)
        fh.write(json.dumps(st, sort_keys=True).encode())
        fh.truncate()
        return st.copy() if isinstance(result, dict) else result


def _merge_observation(st, *, remaining=None, reset_at=None, cost=None, reservation_id=None):
    reservations = st['inflight_reserved']
    reservation = reservations.get(reservation_id)
    old_reset = float(st.get('reset_at', 0))
    new_reset = float(reset_at) if reset_at is not None else None
    retired = float(st.get('retired_reset_at', 0))
    if reservation_id is not None and reservation is None and new_reset is None:
        return st  # With no window evidence, a retired request cannot update its replacement.
    stale = new_reset is not None and (new_reset < old_reset or (retired > 0 and new_reset <= retired))
    if stale and reservation is not None:
        reservation['observed'] = True  # An explicitly old-window response charged no current-window points.
    if not stale:
        old_remaining = int(st['server_remaining'])
        fresh = not st.get('quota_known') or (new_reset is not None and new_reset > old_reset)
        if new_reset is not None and new_reset > old_reset:
            st['reserve_cost'] = 1
            st['retired_reset_at'] = max(retired, old_reset)
            if old_reset > 0:
                # The new window supersedes reservations dispatched for the old one.
                for sid in list(reservations):
                    if sid != reservation_id:
                        reservations.pop(sid)
        if remaining is not None:
            rem = max(0, int(remaining))
            if type(cost) is int and cost >= 0 and (fresh or rem <= old_remaining):
                st['reserve_cost'] = max(1, cost)
            st['server_remaining'] = rem if fresh else min(rem, old_remaining)
            st['quota_known'] = True
            st['quota_probe'] = False
            if reservation is not None:
                reservation['observed'] = True
                # These failures ended before this query even started: its snapshot covers them.
                for sid, entry in list(reservations.items()):
                    if entry.get('finished_at', float('inf')) <= reservation['started_at']:
                        reservations.pop(sid)
        if new_reset is not None:
            st['reset_at'] = new_reset
        if remaining is not None and not st['reset_at'] and not st['probe_after']:
            st['probe_after'] = time.time() + 60
        if st['reset_at']:
            st['probe_after'] = 0.0
    return st


def observe_token_state(token_id, *, resource='graphql', remaining=None, reset_at=None, cost=None,
                        reservation_id=None):
    """Merge an API observation without resurrecting points from a late response."""
    def update(st):
        st['mining_shared'] = True
        implicit_id = None
        if reservation_id is None:
            owner = f'{os.getpid()}:{threading.get_ident()}'
            implicit_id = next((sid for sid, entry in sorted(st['inflight_reserved'].items(),
                               key=lambda pair: pair[1]['started_at']) if entry.get('owner') == owner), None)
        _merge_observation(st, remaining=remaining, reset_at=reset_at, cost=cost,
                           reservation_id=reservation_id or implicit_id)
        if implicit_id is not None and remaining is not None:
            entry = st['inflight_reserved'].get(implicit_id)
            if entry is None or entry.get('observed'):
                st['inflight_reserved'].pop(implicit_id, None)
        return st.copy()
    return _modify_token_state(token_id, resource, update)


def _mining_availability(st, floor, now):
    until = max(float(st.get('cooldown_until', 0)), float(st.get('secondary_until', 0)))
    reset = float(st.get('reset_at', 0))
    expires = reset or float(st.get('probe_after', 0))
    known = bool(st.get('quota_known')) and not (expires > 0 and expires <= now)
    remaining = int(st.get('remaining', 5000)) if known else None
    reserve = max(1, int(st.get('reserve_cost', 1)))
    if until > now:
        return False, until, remaining
    if remaining is not None and remaining - reserve < floor:
        if st['inflight_reserved']:
            return False, now + 0.25, remaining
        return False, expires if expires > now else now + 60, remaining
    if st.get('quota_probe'):
        return True, None, None  # Preserve the server floor above; serialize the replacement probe.
    return True, reset if known and reset > now else None, remaining


def mining_host_cooldown():
    """The server cooldown is separate from short ordinary HTTP start pacing."""
    directory = os.getenv('DATACOLLECT_HTTP_PACE_DIR')
    if not directory:
        return 0.0
    path = Path(directory) / 'api.github.com.secondary.pace'
    try:
        with path.open('rb') as fh:
            flock(fh, LOCK_SH)
            return float(fh.read() or 0)
    except (OSError, ValueError):
        return 0.0


def mining_quota(quota_floor=0):
    """Report the best usable subject, never the sum of credential quotas.

    Unknown or elapsed windows remain probeable and have remaining=None.
    Configure each quota subject once, even when it owns several credentials.
    """
    floor = max(0, int(quota_floor))
    entries = _load_entries()
    if not entries:
        return None
    now = time.time()
    host_until = mining_host_cooldown()
    if host_until > now:
        return dict(remaining=0, reset=host_until, ready_tokens=0, pool_size=len(entries))
    ready, deferred = [], []
    for entry in entries:
        available, reset, remaining = _mining_availability(read_token_state(entry['id']), floor, now)
        (ready if available else deferred).append((reset, remaining))
    remaining = None if any(rem is None for _, rem in ready) else max((rem for _, rem in ready), default=0)
    resets = [reset for reset, _ in (ready or deferred) if reset is not None]
    return dict(remaining=remaining, reset=min(resets) if resets else None,
                ready_tokens=len(ready), pool_size=len(entries))


def mining_token_wait(token_id, quota_floor=0):
    """Recheck an already-selected subject after any wait, without resolving secrets."""
    now = time.time()
    host_wait = mining_host_cooldown() - now
    if host_wait > 0:
        return host_wait
    if not any(entry['id'] == token_id for entry in _load_entries()):
        return 60.0
    ready, until, _ = _mining_availability(read_token_state(token_id), max(0, int(quota_floor)), now)
    return 0.0 if ready else max(0.05, (until or now + 60) - now)


def reserve_mining_quota(token_id, quota_floor=0, *, reservation_id=None):
    """Reserve estimated request points atomically, including concurrent processes.

    A request's estimate is temporary. Missing observations retain it only until a
    later request confirms the balance or the existing inflight stale deadline.
    """
    now = time.time()
    sid = reservation_id or uuid.uuid4().hex
    def reserve(st):
        ready, until, _ = _mining_availability(st, max(0, int(quota_floor)), now)
        if not ready:
            return False, max(0.05, (until or now + 60) - now)
        st['mining_shared'] = True
        st['inflight_reserved'][sid] = dict(cost=max(1, int(st['reserve_cost'])), started_at=now)
        if reservation_id is None:
            st['inflight_reserved'][sid]['owner'] = f'{os.getpid()}:{threading.get_ident()}'
        return True, 0.0
    return _modify_token_state(token_id, 'graphql', reserve)


def release_mining_quota(token_id, reservation_id, *, request_started=True):
    """Release observed/cancelled requests; preserve an unobserved charge briefly."""
    def release(st):
        entry = st['inflight_reserved'].get(reservation_id)
        if entry is not None:
            if entry.get('observed') or not request_started:
                st['inflight_reserved'].pop(reservation_id)
            else:
                entry['finished_at'] = time.time()
    return _modify_token_state(token_id, 'graphql', release)


def _default_budget():
    return {'next_start': 0.0, 'inflight': {}, 'samples': [], 'min_rtt': None, 'effective_budget': None}


def _normalize_budget(data):
    st = _default_budget()
    if isinstance(data, dict):
        try:
            st['next_start'] = float(data.get('next_start', 0.0) or 0.0)
        except (TypeError, ValueError):
            st['next_start'] = 0.0
        inflight = data.get('inflight')
        st['inflight'] = inflight if isinstance(inflight, dict) else {}
        samples = data.get('samples')
        st['samples'] = samples if isinstance(samples, list) else []
        min_rtt = data.get('min_rtt')
        st['min_rtt'] = float(min_rtt) if isinstance(min_rtt, (int, float)) and min_rtt >= 0 else None
        eff = data.get('effective_budget')
        st['effective_budget'] = float(eff) if isinstance(eff, (int, float)) and eff > 0 else None
    return st


def _prune_budget(st, now: float):
    inflight = {}
    inflight_reserve_s = 0.0
    for sid, entry in st['inflight'].items():
        if not isinstance(entry, dict):
            continue
        try:
            started_at = float(entry.get('started_at', 0.0))
            reserve_s = max(0.0, float(entry.get('reserve_s', DEFAULT_RESERVE_S)))
        except (TypeError, ValueError):
            continue
        if now - started_at < INFLIGHT_STALE_S:
            inflight[sid] = {'started_at': started_at, 'reserve_s': reserve_s}
            inflight_reserve_s += reserve_s
    st['inflight'] = inflight

    samples = []
    used_s = 0.0
    for item in st['samples']:
        if not isinstance(item, (list, tuple)) or len(item) != 2:
            continue
        try:
            finished_at, server_s = float(item[0]), max(0.0, float(item[1]))
        except (TypeError, ValueError):
            continue
        if now - finished_at < BUDGET_WINDOW_S:
            samples.append([finished_at, server_s])
            used_s += server_s
    if len(samples) > MAX_BUDGET_SAMPLES:
        samples = samples[-MAX_BUDGET_SAMPLES:]
        used_s = sum(item[1] for item in samples)
    st['samples'] = samples
    return used_s, len(inflight), inflight_reserve_s


def _reserve_estimate(st) -> float:
    if st['samples']:
        return max(0.2, sum(item[1] for item in st['samples']) / len(st['samples']))
    return DEFAULT_RESERVE_S


def _modify_budget(token_id: str, fn):
    path = _budget_path(token_id)
    if path is None:
        with _LOCK:
            st = _normalize_budget(_MEM_BUDGET.get(token_id))
            result = fn(st)
            _MEM_BUDGET[token_id] = st
            return result
    with os.fdopen(os.open(path, os.O_CREAT | os.O_RDWR, 0o600), 'r+b') as fh:
        flock(fh, LOCK_EX)
        raw = fh.read()
        try:
            data = json.loads(raw.decode('utf-8')) if raw else {}
        except ValueError:
            data = {}
        st = _normalize_budget(data)
        result = fn(st)
        encoded = json.dumps(st, sort_keys=True).encode('utf-8')
        fh.seek(0)
        fh.write(encoded)
        fh.truncate()
        return result


def read_graphql_budget(token_id: str, *, now=None) -> dict:
    ts = time.time() if now is None else now
    path = _budget_path(token_id)
    if path is None:
        with _LOCK:
            st = _normalize_budget(_MEM_BUDGET.get(token_id))
    elif not path.exists():
        st = _default_budget()
    else:
        try:
            with open(path, 'rb') as fh:
                flock(fh, LOCK_SH)
                raw = fh.read()
            st = _normalize_budget(json.loads(raw.decode('utf-8')) if raw else {})
        except (OSError, ValueError):
            st = _default_budget()
    used_s, inflight_count, inflight_reserve_s = _prune_budget(st, ts)
    return {
        'next_start': st['next_start'],
        'inflight_count': inflight_count,
        'inflight_reserve_s': inflight_reserve_s,
        'used_s': used_s,
        'min_rtt': st['min_rtt'],
        'effective_budget': st['effective_budget'],
        'sample_count': len(st['samples']),
    }


def token_load(token_id: str, *, now=None):
    info = read_graphql_budget(token_id, now=now)
    return info['used_s'] + info['inflight_reserve_s'], info['inflight_count']


def try_acquire_graphql_slot(token_id: str, slot_id: str, *, interval: float = 0.0,
                             max_inflight: int = 2, budget_s: float = 45.0, now=None):
    """Attempt to reserve a GraphQL pacing/inflight/CPU-budget slot without blocking.

    Returns (True, 0.0) when acquired, or (False, wait_seconds) when caller should sleep and retry.
    """
    ts = time.time() if now is None else now

    def _op(st):
        used_s, inflight_count, inflight_reserve_s = _prune_budget(st, ts)
        if interval > 0:
            start_wait = st['next_start'] - ts
            if start_wait > 0:
                return False, min(interval, start_wait)
        if max_inflight > 0 and inflight_count >= max_inflight:
            soonest = min(v['started_at'] + INFLIGHT_STALE_S for v in st['inflight'].values()) - ts
            return False, max(0.05, min(0.25, soonest))
        reserve = _reserve_estimate(st)
        if budget_s > 0:
            effective = float(st['effective_budget']) if st['effective_budget'] is not None else budget_s
            effective = min(budget_s, effective)
            projected = used_s + inflight_reserve_s + reserve
            if projected > effective and (used_s > 0 or inflight_count > 0):
                for finished_at, server_s in sorted(st['samples'], key=lambda item: item[0]):
                    projected -= server_s
                    if projected <= effective:
                        wait_s = (finished_at + BUDGET_WINDOW_S) - ts
                        return False, min(BUDGET_WINDOW_S, max(0.05, wait_s))
                return False, 0.25
        st['inflight'][slot_id] = {'started_at': ts, 'reserve_s': reserve}
        if interval > 0:
            st['next_start'] = ts + interval
        return True, 0.0

    return _modify_budget(token_id, _op)


def release_graphql_slot(token_id: str, slot_id: str, *, elapsed_s: float = 0.0,
                         record_sample: bool = True, now=None):
    """Release an inflight slot and optionally record its estimated server CPU time."""
    ts = time.time() if now is None else now

    def _op(st):
        _prune_budget(st, ts)
        st['inflight'].pop(slot_id, None)
        if record_sample and elapsed_s >= 0:
            prev_min = st['min_rtt']
            min_rtt = elapsed_s if prev_min is None or elapsed_s < prev_min else prev_min
            st['min_rtt'] = min_rtt
            # Cap subtracted network RTT baseline so all-heavy query streams
            # cannot poison min_rtt and blind the 60s server CPU budget.
            rtt_baseline = min(min_rtt, MAX_RTT_SUBTRACT_S)
            raw_server = elapsed_s - rtt_baseline
            server_s = max(0.0, min(elapsed_s, max(0.2, raw_server)))
            st['samples'].append([ts, server_s])
            if len(st['samples']) > MAX_BUDGET_SAMPLES:
                st['samples'] = st['samples'][-MAX_BUDGET_SAMPLES:]

    _modify_budget(token_id, _op)


def restore_graphql_budget(token_id: str, effective_budget):
    """Restore a previously snapshotted effective_budget (used when HTTP 200 body reports RATE_LIMITED)."""
    def _op(st):
        st['effective_budget'] = float(effective_budget) if effective_budget is not None else None
        return st['effective_budget']

    return _modify_budget(token_id, _op)


def record_graphql_secondary(token_id: str, *, budget_s: float = 45.0):
    """AIMD step-down on secondary rate limit."""
    if budget_s <= 0:
        return None

    def _op(st):
        cur = float(st['effective_budget']) if st['effective_budget'] is not None else budget_s
        floor = min(MIN_BUDGET_S, budget_s)
        updated = max(floor, round(cur * AIMD_DROP_FACTOR, 3))
        st['effective_budget'] = updated
        return updated

    return _modify_budget(token_id, _op)


def record_graphql_success(token_id: str, *, budget_s: float = 45.0):
    """AIMD gentle recovery on clean GraphQL success."""
    if budget_s <= 0:
        return None

    def _op(st):
        if st['effective_budget'] is None:
            return None
        cur = float(st['effective_budget'])
        if cur >= budget_s:
            return cur
        updated = min(budget_s, round(cur + AIMD_RECOVER_S, 3))
        st['effective_budget'] = updated
        return updated

    return _modify_budget(token_id, _op)


def _exchange_installation_token(entry, *, opener=None, now=None):
    ts = time.time() if now is None else now
    tid = entry['id']
    key_path = Path(entry['private_key_path'])
    try:
        key_stat = key_path.stat()
        key_signature = (key_stat.st_mtime_ns, key_stat.st_ctime_ns, key_stat.st_size, key_stat.st_ino)
    except OSError:
        raise ValueError('GitHub App private key is not readable') from None
    cache_key = (entry.get('_pool_signature'), tid, entry['app_id'], entry['installation_id'],
                 str(key_path), key_signature)
    with _LOCK:
        cached = _APP_CACHE.get(tid)
        if cached and cached['signature'] == cache_key and cached['expires_at'] - 300 > ts:
            return cached['token']
        _APP_CACHE.pop(tid, None)
    try:
        jwt_token = _sign_app_jwt(entry['app_id'], entry['private_key_path'], now=ts)
    except (OSError, TypeError, ValueError):
        raise ValueError('Invalid GitHub App private key configuration') from None
    url = f"https://api.github.com/app/installations/{entry['installation_id']}/access_tokens"
    if opener is not None:
        resp = opener(url, jwt_token)
    else:
        import urllib3
        pool = urllib3.PoolManager()
        raw = pool.request(
            'POST', url,
            headers={'Authorization': 'Bearer ' + jwt_token,
                     'Accept': 'application/vnd.github+json',
                     'User-Agent': 'DataCollect'},
            timeout=30, retries=False,
        )
        try:
            if raw.status not in (200, 201):
                raise RuntimeError(f'GitHub App token refresh failed with HTTP {raw.status}')
            resp = json.loads(raw.data.decode('utf-8'))
        finally:
            raw.close()
    token = resp.get('token', '')
    expires_raw = resp.get('expires_at', '')
    if not _valid_secret(token, assigned=True):
        raise RuntimeError(f'Invalid GitHub App installation token for {tid}')
    from datetime import datetime
    expires_at = datetime.fromisoformat(expires_raw.replace('Z', '+00:00')).timestamp() if expires_raw else ts + 3600
    with _LOCK:
        _APP_CACHE[tid] = {'signature': cache_key, 'token': token, 'expires_at': expires_at}
    return token


def pool_size() -> int:
    return len(_load_entries())


def has_credentials() -> bool:
    return bool(_load_entries())


def select_token(*, resource: str = 'graphql', exclude=(), now=None, opener=None,
                 min_remaining=50, resolve=True, mining_floor=None):
    """Choose the best available credential for the given GitHub resource.

    For GraphQL, balances load by lowest 60s CPU load and inflight count, breaking
    ties by highest remaining quota. For other resources, picks highest remaining.
    Returns (token_id, secret, 0.0) when ready, or (None, None, wait_seconds) when all tokens are cooling down.
    """
    entries = _load_entries()
    if not entries:
        return None, None, 0.0
    res = _normalize_resource(resource)
    ts = time.time() if now is None else now
    if mining_floor is not None:
        host_wait = mining_host_cooldown() - ts
        if host_wait > 0:
            return None, None, host_wait
    excluded = set(exclude)
    ready, earliest = [], None
    for entry in entries:
        tid = entry['id']
        if tid in excluded:
            continue
        st = read_token_state(tid, res)
        transient_wait = False
        if mining_floor is not None:
            available, until, _ = _mining_availability(st, max(0, int(mining_floor)), ts)
            if not available:
                wait = max(0.05, (until or ts + 60) - ts)
                if wait > 0.25:
                    earliest = wait if earliest is None else min(earliest, wait)
                    continue
                transient_wait = True
        # If a reset window has elapsed, treat primary quota as restored.
        rem = st['remaining']
        if st['reset_at'] and ts >= st['reset_at'] and rem <= min_remaining:
            rem = 5000
        until = max(st['cooldown_until'], st['secondary_until'])
        if until > ts:
            wait = until - ts
            earliest = wait if earliest is None else min(earliest, wait)
            continue
        if res == 'graphql':
            info = read_graphql_budget(tid, now=ts)
            cpu_load = info['used_s'] + info['inflight_reserve_s']
            eff = info['effective_budget'] or DEFAULT_CPU_BUDGET_S
            load_ratio = round(cpu_load / max(eff, 1.0), 4)
            ready.append(((transient_wait, load_ratio, info['inflight_count'], -rem, tid), tid, entry))
        else:
            ready.append(((-rem, tid), tid, entry))
    if not ready:
        return None, None, earliest if earliest is not None else 60.0
    ready.sort(key=lambda item: item[0])
    _, tid, entry = ready[0]
    if not resolve:
        return tid, None, 0.0
    secret = entry['token'] if entry['type'] == 'token' else _exchange_installation_token(entry, opener=opener, now=ts)
    return tid, secret, 0.0
