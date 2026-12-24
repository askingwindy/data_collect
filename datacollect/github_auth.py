"""Authorized GitHub token pool with per-token quota state and zero plaintext logging.

Supports single DATACOLLECT_GITHUB_TOKEN (backwards-compatible default) or
DATACOLLECT_GITHUB_TOKENS_FILE (JSON array of PAT or GitHub App Installation entries).
"""
from base64 import urlsafe_b64encode
from fcntl import LOCK_EX, LOCK_SH, flock
from hashlib import sha256
import json
import os
from pathlib import Path
import threading
import time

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
}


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
    if reset_at is not None:
        st['reset_at'] = float(reset_at)
    if cooldown_until is not None:
        st['cooldown_until'] = max(float(st['cooldown_until']), float(cooldown_until))
    if secondary_until is not None:
        st['secondary_until'] = max(float(st['secondary_until']), float(secondary_until))
    if secondary_strikes is not None:
        st['secondary_strikes'] = max(0, int(secondary_strikes))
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


def _load_entries():
    global _POOL_CACHE, _POOL_SIGNATURE
    tokens_file = os.getenv('DATACOLLECT_GITHUB_TOKENS_FILE', '').strip()
    single = os.getenv('DATACOLLECT_GITHUB_TOKEN', '')
    sig = (tokens_file, sha256(single.encode('utf-8')).hexdigest() if single else '')
    if tokens_file:
        path = Path(tokens_file)
        if not path.is_file():
            raise ValueError('DATACOLLECT_GITHUB_TOKENS_FILE does not exist')
        st = path.stat()
        sig = (tokens_file, st.st_mtime_ns, st.st_size)
    with _LOCK:
        if _POOL_CACHE is not None and _POOL_SIGNATURE == sig:
            return _POOL_CACHE
    entries = []
    if tokens_file:
        raw = json.loads(Path(tokens_file).read_text(encoding='utf-8'))
        if not isinstance(raw, list) or not raw:
            raise ValueError('DATACOLLECT_GITHUB_TOKENS_FILE must be a non-empty JSON array')
        seen = set()
        for item in raw:
            if not isinstance(item, dict) or not isinstance(item.get('id'), str) or not item['id'].strip():
                raise ValueError('Each token pool entry requires a non-empty string id')
            tid = item['id'].strip()
            if tid in seen:
                raise ValueError(f'Duplicate token pool id: {tid}')
            seen.add(tid)
            kind = item.get('type', 'token')
            if kind == 'token':
                secret = item.get('token', '')
                if not isinstance(secret, str) or not secret or not secret.isascii() or not secret.isprintable():
                    raise ValueError(f'Invalid token value for entry {tid}')
                entries.append(dict(id=tid, type='token', token=secret))
            elif kind == 'github_app':
                for field in ('app_id', 'installation_id', 'private_key_path'):
                    if not item.get(field):
                        raise ValueError(f'GitHub App entry {tid} missing {field}')
                entries.append(dict(
                    id=tid, type='github_app',
                    app_id=str(item['app_id']),
                    installation_id=str(item['installation_id']),
                    private_key_path=str(item['private_key_path']),
                ))
            else:
                raise ValueError(f'Unsupported token pool type for {tid}: {kind}')
    elif single:
        if not single.isascii() or not single.isprintable():
            raise ValueError('Invalid DATACOLLECT_GITHUB_TOKEN')
        entries.append(dict(id='default', type='token', token=single))
    with _LOCK:
        _POOL_CACHE = entries
        _POOL_SIGNATURE = sig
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
            return _MEM_STATE.get((token_id, res), _DEFAULT_STATE).copy()
    if not path.exists():
        return _DEFAULT_STATE.copy()
    with os.fdopen(os.open(path, os.O_CREAT | os.O_RDWR, 0o600), 'r+b') as fh:
        flock(fh, LOCK_EX)
        raw = fh.read()
        if not raw:
            return _DEFAULT_STATE.copy()
        try:
            data = json.loads(raw.decode('utf-8'))
            return {
                'remaining': int(data.get('remaining', 5000)),
                'reset_at': float(data.get('reset_at', 0)),
                'cooldown_until': float(data.get('cooldown_until', 0)),
                'secondary_until': float(data.get('secondary_until', 0)),
                'secondary_strikes': int(data.get('secondary_strikes', 0)),
            }
        except (ValueError, TypeError):
            return _DEFAULT_STATE.copy()


def update_token_state(token_id: str, *, resource: str = 'graphql', remaining=None, reset_at=None,
                       cooldown_until=None, secondary_until=None, secondary_strikes=None):
    """Persist non-secret quota/cooldown state only; never write token material."""
    res = _normalize_resource(resource)
    path = _state_path(token_id, res)
    if path is None:
        with _LOCK:
            st = _MEM_STATE.setdefault((token_id, res), _DEFAULT_STATE.copy())
            return _merge_state(st, remaining=remaining, reset_at=reset_at,
                                cooldown_until=cooldown_until, secondary_until=secondary_until,
                                secondary_strikes=secondary_strikes).copy()
    with os.fdopen(os.open(path, os.O_CREAT | os.O_RDWR, 0o600), 'r+b') as fh:
        flock(fh, LOCK_EX)
        raw = fh.read()
        try:
            st = json.loads(raw.decode('utf-8')) if raw else {}
        except ValueError:
            st = {}
        _merge_state(st, remaining=remaining, reset_at=reset_at,
                     cooldown_until=cooldown_until, secondary_until=secondary_until,
                     secondary_strikes=secondary_strikes)
        encoded = json.dumps(st, sort_keys=True).encode('utf-8')
        fh.seek(0)
        fh.write(encoded)
        fh.truncate()
        return st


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
    with _LOCK:
        cached = _APP_CACHE.get(tid)
        if cached and cached['expires_at'] - 300 > ts:
            return cached['token']
    jwt_token = _sign_app_jwt(entry['app_id'], entry['private_key_path'], now=ts)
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
    if not token or not token.isascii() or not token.isprintable():
        raise RuntimeError(f'Invalid GitHub App installation token for {tid}')
    from datetime import datetime
    expires_at = datetime.fromisoformat(expires_raw.replace('Z', '+00:00')).timestamp() if expires_raw else ts + 3600
    with _LOCK:
        _APP_CACHE[tid] = {'token': token, 'expires_at': expires_at}
    return token


def pool_size() -> int:
    return len(_load_entries())


def has_credentials() -> bool:
    return bool(_load_entries())


def select_token(*, resource: str = 'graphql', exclude=(), now=None, opener=None,
                 min_remaining=50, resolve=True):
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
    excluded = set(exclude)
    ready, earliest = [], None
    for entry in entries:
        tid = entry['id']
        if tid in excluded:
            continue
        st = read_token_state(tid, res)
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
            ready.append(((load_ratio, info['inflight_count'], -rem, tid), tid, entry))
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
