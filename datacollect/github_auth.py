"""Authorized GitHub token pool with per-token quota state and zero plaintext logging.

Supports single DATACOLLECT_GITHUB_TOKEN (backwards-compatible default) or
DATACOLLECT_GITHUB_TOKENS_FILE (JSON array of PAT or GitHub App Installation entries).
"""
from base64 import urlsafe_b64encode
from fcntl import LOCK_EX, flock
from hashlib import sha256
import json
import os
from pathlib import Path
import threading
import time
from urllib.request import Request

_LOCK = threading.Lock()
_STATS = {}
_APP_CACHE = {}
_MEM_STATE = {}
_POOL_CACHE = None
_POOL_SIGNATURE = None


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


_DEFAULT_STATE = {'remaining': 5000, 'reset_at': 0.0, 'cooldown_until': 0.0, 'secondary_until': 0.0}


def _merge_state(st, *, remaining=None, reset_at=None, cooldown_until=None, secondary_until=None):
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


def _state_path(token_id: str):
    directory = os.getenv('DATACOLLECT_HTTP_PACE_DIR')
    if not directory:
        return None
    folder = Path(directory)
    folder.mkdir(parents=True, exist_ok=True)
    return folder / f'graphql.{_token_hash(token_id)}.json'


def read_token_state(token_id: str):
    path = _state_path(token_id)
    if path is None:
        with _LOCK:
            return _MEM_STATE.get(token_id, _DEFAULT_STATE).copy()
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
            }
        except (ValueError, TypeError):
            return _DEFAULT_STATE.copy()


def update_token_state(token_id: str, *, remaining=None, reset_at=None, cooldown_until=None, secondary_until=None):
    """Persist non-secret quota/cooldown state only; never write token material."""
    path = _state_path(token_id)
    if path is None:
        with _LOCK:
            st = _MEM_STATE.setdefault(token_id, _DEFAULT_STATE.copy())
            return _merge_state(st, remaining=remaining, reset_at=reset_at,
                                cooldown_until=cooldown_until, secondary_until=secondary_until).copy()
    with os.fdopen(os.open(path, os.O_CREAT | os.O_RDWR, 0o600), 'r+b') as fh:
        flock(fh, LOCK_EX)
        raw = fh.read()
        try:
            st = json.loads(raw.decode('utf-8')) if raw else {}
        except ValueError:
            st = {}
        _merge_state(st, remaining=remaining, reset_at=reset_at,
                     cooldown_until=cooldown_until, secondary_until=secondary_until)
        encoded = json.dumps(st, sort_keys=True).encode('utf-8')
        fh.seek(0)
        fh.write(encoded)
        fh.truncate()
        return st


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


def select_token(*, exclude=(), now=None, opener=None, min_remaining=50, resolve=True):
    """Choose the available credential with highest remaining quota.

    Returns (token_id, secret, 0.0) when ready, or (None, None, wait_seconds) when all tokens are cooling down.
    """
    entries = _load_entries()
    if not entries:
        return None, None, 0.0
    ts = time.time() if now is None else now
    excluded = set(exclude)
    ready, earliest = [], None
    for entry in entries:
        tid = entry['id']
        if tid in excluded:
            continue
        st = read_token_state(tid)
        # If a reset window has elapsed, treat primary quota as restored.
        rem = st['remaining']
        if st['reset_at'] and ts >= st['reset_at'] and rem <= min_remaining:
            rem = 5000
        until = max(st['cooldown_until'], st['secondary_until'])
        if until > ts:
            wait = until - ts
            earliest = wait if earliest is None else min(earliest, wait)
            continue
        ready.append((rem, tid, entry))
    if not ready:
        return None, None, earliest if earliest is not None else 60.0
    ready.sort(key=lambda item: (-item[0], item[1]))
    _, tid, entry = ready[0]
    if not resolve:
        return tid, None, 0.0
    secret = entry['token'] if entry['type'] == 'token' else _exchange_installation_token(entry, opener=opener, now=ts)
    return tid, secret, 0.0
