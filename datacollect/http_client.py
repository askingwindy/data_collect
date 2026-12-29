"""Read-only GitHub transport. The queue, not the connection pool, owns source retries."""
from contextlib import contextmanager
from datetime import datetime
import json
import math
import os
import ssl
import threading
import time
import uuid
from email.message import Message
from email.utils import parsedate_to_datetime
from functools import lru_cache
from http.client import IncompleteRead
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urljoin, urlsplit
from urllib.request import Request, getproxies, proxy_bypass

import urllib3

from . import github_auth

MAX_ATTEMPTS = 3
MAX_SSL_EOF_ATTEMPTS = 5
MAX_WAIT = 60
SECONDARY_BACKOFF_SCHEDULE = (60, 120, 300)
MAX_SECONDARY_BACKOFF = 300
_next = {}
_host_secondary_strikes = {}
_lock = threading.Lock()
_totals = dict(requests=0, bytes_in=0, graphql_cost=0, graphql_requests=0, graphql_priced=0)
_quota = {}
_thread = threading.local()


class MiningStopped(OSError):
    """The search worker was stopped while waiting; no next request was sent."""
    no_request = True


@contextmanager
def mining_graphql_limits(quota_floor, stop_requested=None):
    """Apply search-only shared quota safeguards to every real GraphQL request."""
    previous = getattr(_thread, 'mining_limits', None)
    _thread.mining_limits = (max(0, int(quota_floor)), stop_requested)
    try:
        yield
    finally:
        _thread.mining_limits = previous


def _mining_limits():
    return getattr(_thread, 'mining_limits', None)


def _check_mining_stop():
    limits = _mining_limits()
    if limits is not None and limits[1] is not None and limits[1]():
        raise MiningStopped('Repository search stopped')


class _MiningTokenUnavailable(Exception):
    pass


class _GraphQLSlotBusy(Exception):
    def __init__(self, wait):
        super().__init__('GraphQL slot busy')
        self.wait = float(wait)


def _wait(seconds):
    time.sleep(seconds)


def token_pool_active():
    return (os.getenv('DATACOLLECT_MODE', 'dev') == 'prod'
            or bool((os.getenv('DATACOLLECT_GITHUB_TOKENS_FILE') or '').strip()))


def token_stats():
    return github_auth.token_stats()


def stats(*, local=False):
    if local:
        return {field: getattr(_thread, field, 0) for field in
                ('requests', 'bytes_in', 'graphql_cost', 'graphql_requests', 'graphql_priced')}
    with _lock:
        return _totals.copy()


def _count(field, amount):
    setattr(_thread, field, getattr(_thread, field, 0) + amount)
    with _lock:
        _totals[field] = _totals.get(field, 0) + amount


def server_delay(headers):
    headers = {k.lower(): v for k, v in (headers or {}).items()}
    waits = []
    retry = headers.get('retry-after', '').strip()
    if retry.isdecimal():
        waits.append(int(retry))
    elif retry:
        try:
            waits.append(math.ceil(parsedate_to_datetime(retry).timestamp() - time.time()))
        except (TypeError, ValueError, OverflowError):
            pass
    if headers.get('x-ratelimit-remaining') == '0':
        reset = headers.get('x-ratelimit-reset', '')
        waits.append(math.ceil(int(reset) - time.time()) if reset.isdecimal() else 60)
    return max(0, *waits) if waits else None


def retry_delay(error, attempt):
    base = error.reason if isinstance(error, URLError) else error
    if isinstance(base, urllib3.exceptions.SSLError) and base.args:
        base = base.args[0]
    is_ssl_eof = isinstance(base, ssl.SSLError) and (
        isinstance(base, ssl.SSLEOFError)
        or getattr(base, 'reason', None) == 'UNEXPECTED_EOF_WHILE_READING'
    )
    if is_ssl_eof:
        return 2 ** (attempt - 1) if attempt < MAX_SSL_EOF_ATTEMPTS else None
    if attempt >= MAX_ATTEMPTS:
        return None
    wait = 0
    if isinstance(error, HTTPError):
        wait = getattr(error, 'retry_after', None)
        if wait is None:
            wait = server_delay(error.headers)
        if error.code not in (408, 429, 500, 502, 503, 504) and not (error.code == 403 and wait is not None):
            return None
    else:
        if isinstance(error, URLError):
            error = error.reason
        if not isinstance(error, (ConnectionError, TimeoutError, IncompleteRead,
                                  urllib3.exceptions.ProtocolError, urllib3.exceptions.TimeoutError,
                                  urllib3.exceptions.ProxyError)):
            return None
    return max(2 ** (attempt - 1), wait or 0)


class HostDeferred(HTTPError):
    """A long server cooldown is still active. No request was sent."""
    def __init__(self, url, delay):
        super().__init__(url, 429, 'Host cooling down', {}, None)
        self.close()
        self.no_request = True
        self.retry_after = math.ceil(delay)


def _host_delay(host, interval=None, *, cooldown=False):
    """Claim a due slot or extend a server cooldown. Never sleep under the lock."""
    directory = os.getenv('DATACOLLECT_HTTP_PACE_DIR')
    if not directory:
        with _lock:
            now = time.monotonic()
            delay = _next.get(host, 0) - now
            if interval is not None and (delay <= 0 or (cooldown and delay < interval)):
                _next[host] = now + interval
            return delay

    # The shared deadline must survive a restart, including a host reboot.
    from fcntl import LOCK_EX, flock
    folder = Path(directory)
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / (quote(host, safe='') + '.pace')
    with os.fdopen(os.open(path, os.O_CREAT | os.O_RDWR, 0o600), 'r+b') as slot:
        flock(slot, LOCK_EX)
        now = time.time()
        delay = float(slot.read() or 0) - now
        if interval is not None and (delay <= 0 or (cooldown and delay < interval)):
            slot.seek(0)
            slot.write(str(now + interval).encode('ascii'))
            slot.truncate()
        return delay


def _resource(url):
    """Separate GitHub primary quotas; secondary limits still cool down the host."""
    target = urlsplit(url)
    if target.hostname == 'api.github.com':
        if target.path == '/graphql':
            return 'graphql'
        if target.path == '/search/repositories':
            return 'search'
        if target.path.startswith('/repos/') and '/git/trees/' in target.path:
            return 'core'
    return None


def _github_rate_message(response):
    """A 403 can be either an access denial or a throttle with no Retry-After."""
    try:
        body = json.loads(response.read(8192))
    except (ValueError, OSError, IncompleteRead, urllib3.exceptions.HTTPError):
        return False
    if not isinstance(body, dict):
        return False
    errors = body.get('errors')
    for item in [body, *(errors if isinstance(errors, list) else [])]:
        if not isinstance(item, dict):
            continue
        message = str(item.get('message', '')).lower()
        if item.get('type') == 'RATE_LIMITED' or 'secondary rate limit' in message or 'rate limit exceeded' in message:
            return True
    return False


def _graphql_interval():
    raw = os.environ.get('DATACOLLECT_GRAPHQL_INTERVAL')
    if raw is not None:
        val = float(raw)
    else:
        val = 0.25 if os.getenv('DATACOLLECT_HTTP_PACE_DIR') else 0.0
    if not 0 <= val <= MAX_WAIT:
        raise ValueError('DATACOLLECT_GRAPHQL_INTERVAL must be between 0 and 60 seconds')
    return val


def _graphql_max_inflight():
    raw = os.environ.get('DATACOLLECT_GRAPHQL_MAX_INFLIGHT', '2').strip()
    if not raw.isdecimal():
        raise ValueError('DATACOLLECT_GRAPHQL_MAX_INFLIGHT must be a non-negative integer')
    return int(raw)


def _graphql_cpu_budget():
    raw = os.environ.get('DATACOLLECT_GRAPHQL_CPU_BUDGET_S', '45.0').strip()
    val = float(raw)
    if val < 0:
        raise ValueError('DATACOLLECT_GRAPHQL_CPU_BUDGET_S must be non-negative')
    return val


def _next_secondary_backoff(tid, resource):
    res = resource or 'graphql'
    if tid:
        st = github_auth.read_token_state(tid, res)
        strikes = int(st.get('secondary_strikes', 0))
        delay = SECONDARY_BACKOFF_SCHEDULE[min(strikes, len(SECONDARY_BACKOFF_SCHEDULE) - 1)]
        github_auth.update_token_state(tid, resource=res, secondary_strikes=strikes + 1)
        return min(delay, MAX_SECONDARY_BACKOFF)
    with _lock:
        strikes = _host_secondary_strikes.get(res, 0)
        delay = SECONDARY_BACKOFF_SCHEDULE[min(strikes, len(SECONDARY_BACKOFF_SCHEDULE) - 1)]
        _host_secondary_strikes[res] = strikes + 1
        return min(delay, MAX_SECONDARY_BACKOFF)


def _reset_secondary_strikes(tid, resource):
    res = resource or 'graphql'
    if tid:
        st = github_auth.read_token_state(tid, res)
        prev = int(st.get('secondary_strikes', 0))
        if prev > 0:
            github_auth.update_token_state(tid, resource=res, secondary_strikes=0)
        return prev
    with _lock:
        return int(_host_secondary_strikes.pop(res, 0))


def _restore_secondary_strikes(tid, resource, strikes):
    if strikes <= 0:
        return
    res = resource or 'graphql'
    if tid:
        github_auth.update_token_state(tid, resource=res, secondary_strikes=strikes)
    else:
        with _lock:
            _host_secondary_strikes[res] = strikes


def _classify_and_remember_limit(url, response):
    """Honor primary quota and secondary rate limit separately.

    Returns (delay, is_primary_exhausted).
    """
    headers = response.headers
    tid = getattr(_thread, 'token_id', None)
    pool_mode = (token_pool_active() or _mining_limits() is not None) and bool(tid)
    header_resource = (headers.get('X-RateLimit-Resource') or '').strip().lower() or None
    url_resource = _resource(url)
    state_resource = header_resource or url_resource
    rem_raw = headers.get('X-RateLimit-Remaining')
    reset_raw = headers.get('X-RateLimit-Reset') or ''

    observed_state = None
    if pool_mode and state_resource and response.status in (200, 403, 429):
        remember = github_auth.observe_token_state if _mining_limits() is not None else github_auth.update_token_state
        reservation = ({'reservation_id': getattr(_thread, 'quota_reservation_id', None)}
                       if _mining_limits() is not None and state_resource == 'graphql' else {})
        observed_state = remember(tid, resource=state_resource,
                 remaining=int(rem_raw) if (rem_raw or '').isdecimal() else None,
                 reset_at=float(reset_raw) if reset_raw.isdecimal() else None, **reservation)
        if state_resource == 'graphql' and rem_raw == '0':
            _thread.graphql_primary_ignored = observed_state['server_remaining'] > 0

    delay = server_delay(headers)
    has_retry_after = bool((headers.get('Retry-After') or '').strip())
    is_api = urlsplit(url).hostname == 'api.github.com'

    primary_exhausted = bool(
        url_resource and header_resource == url_resource
        and rem_raw == '0'
        and reset_raw.isdecimal()
        and not has_retry_after
        and response.status in (200, 403, 429)
    )
    if _mining_limits() is not None and has_retry_after and not primary_exhausted:
        delay = server_delay({k: v for k, v in headers.items() if k.lower() != 'x-ratelimit-remaining'})
    is_secondary = False
    if not primary_exhausted and response.status in (403, 429) and (rem_raw != '0' or has_retry_after):
        if response.status == 429 or has_retry_after or (is_api and _github_rate_message(response)):
            is_secondary = True

    if primary_exhausted:
        if delay and not (observed_state and observed_state['server_remaining'] > 0):
            if pool_mode:
                github_auth.update_token_state(
                    tid, resource=url_resource, cooldown_until=time.time() + delay
                )
                github_auth.record_usage(tid, throttles=1)
            else:
                _host_delay('api.github.com.' + url_resource, delay, cooldown=True)
        return delay, True

    if is_secondary:
        target_res = state_resource or 'graphql'
        if delay is None:
            delay = _next_secondary_backoff(tid, target_res)
        if tid:
            github_auth.update_token_state(tid, resource=target_res, secondary_until=time.time() + delay)
            github_auth.record_usage(tid, throttles=1)
            if target_res == 'graphql':
                github_auth.record_graphql_secondary(tid, budget_s=_graphql_cpu_budget())
        if not pool_mode or has_retry_after or _mining_limits() is not None:
            _host_delay(urlsplit(url).hostname, delay, cooldown=True)
        if _mining_limits() is not None:
            _host_delay(urlsplit(url).hostname + '.secondary', delay, cooldown=True)
        return delay, False

    if not delay:
        if response.status == 200 and state_resource:
            if _mining_limits() is not None and (
                    (tid and github_auth.read_token_state(tid, state_resource)['secondary_until'] > time.time())
                    or _host_delay(urlsplit(url).hostname + '.secondary') > 0):
                return delay, False
            prev_strikes = _reset_secondary_strikes(tid, state_resource)
            if url_resource == 'graphql':
                prev_budget = github_auth.read_graphql_budget(tid)['effective_budget'] if tid else None
                if tid:
                    github_auth.record_graphql_success(tid, budget_s=_graphql_cpu_budget())
                _thread.graphql_200_reset = (tid, prev_strikes, prev_budget)
        return delay, False

    if response.status in (200, 403, 408, 429, 500, 502, 503, 504):
        # Unknown limits and explicit Retry-After apply to the whole host.
        _host_delay(urlsplit(url).hostname, delay, cooldown=True)
        if _mining_limits() is not None:
            _host_delay(urlsplit(url).hostname + '.secondary', delay, cooldown=True)
    return delay, False


def _remember_limit(url, response):
    """Honor an explicit primary quota even on the last successful response."""
    delay, _ = _classify_and_remember_limit(url, response)
    return delay


def graphql_quota():
    with _lock:
        return _quota.copy()


def record_graphql(limit):
    if not isinstance(limit, dict):
        return
    cost, remaining, reset = limit.get('cost'), limit.get('remaining'), limit.get('resetAt')
    tid = getattr(_thread, 'token_id', None)
    if type(cost) is int and cost >= 0:
        _count('graphql_cost', cost)
        _count('graphql_priced', 1)
        if tid:
            github_auth.record_usage(tid, graphql_cost=cost)
    with _lock:
        _quota.update(cost=cost, remaining=remaining, resetAt=reset)
    reset_ts = None
    if reset:
        try:
            reset_ts = datetime.fromisoformat(reset).timestamp()
        except (ValueError, TypeError):
            reset_ts = None
    if (token_pool_active() or _mining_limits() is not None) and tid:
        cooldown = None
        if remaining == 0:
            wait = math.ceil(reset_ts - time.time()) if reset_ts is not None else MAX_WAIT
            cooldown = time.time() + max(1, wait)
        if _mining_limits() is not None:
            observed_state = github_auth.observe_token_state(tid, resource='graphql',
                                           remaining=remaining if type(remaining) is int else None,
                                           reset_at=reset_ts, cost=cost,
                                           reservation_id=getattr(_thread, 'quota_reservation_id', None))
            _thread.graphql_primary_ignored = remaining == 0 and observed_state['server_remaining'] > 0
            if cooldown is not None and not _thread.graphql_primary_ignored:
                github_auth.update_token_state(tid, resource='graphql', cooldown_until=cooldown)
        else:
            github_auth.update_token_state(tid, resource='graphql',
                                           remaining=remaining if type(remaining) is int else None,
                                           reset_at=reset_ts, cooldown_until=cooldown)
        return
    if remaining == 0:
        wait = math.ceil(reset_ts - time.time()) if reset_ts is not None else MAX_WAIT
        if wait > 0:
            _host_delay('api.github.com.graphql', wait, cooldown=True)


def graphql_throttled(url, headers, *, primary_exhausted=None):
    """GitHub can report throttling in a successful HTTP response."""
    tid = getattr(_thread, 'token_id', None)
    # Undo optimistic strike/AIMD recovery from HTTP 200 headers when the body
    # actually carried a GraphQL RATE_LIMITED error.
    snapshot = getattr(_thread, 'graphql_200_reset', None)
    _thread.graphql_200_reset = None
    if snapshot is not None and snapshot[0] == tid:
        _, prev_strikes, prev_budget = snapshot
        _restore_secondary_strikes(tid, 'graphql', prev_strikes)
        if tid:
            github_auth.restore_graphql_budget(tid, prev_budget)
    pool_mode = (token_pool_active() or _mining_limits() is not None) and bool(tid)
    has_retry_after = bool((headers.get('Retry-After') or '').strip())
    if primary_exhausted is None:
        primary_exhausted = headers.get('X-RateLimit-Remaining') == '0'
    if _mining_limits() is not None and has_retry_after:
        primary_exhausted = False
    delay = server_delay(headers)
    if _mining_limits() is not None and has_retry_after:
        delay = server_delay({k: v for k, v in headers.items() if k.lower() != 'x-ratelimit-remaining'})
    if primary_exhausted:
        if delay is None:
            delay = MAX_WAIT
        if pool_mode:
            if not getattr(_thread, 'graphql_primary_ignored', False):
                github_auth.update_token_state(tid, resource='graphql', cooldown_until=time.time() + delay)
            github_auth.record_usage(tid, throttles=1)
        elif not has_retry_after:
            _host_delay('api.github.com.graphql', delay, cooldown=True)
    else:
        if delay is None:
            delay = _next_secondary_backoff(tid, 'graphql')
        if tid:
            github_auth.update_token_state(tid, resource='graphql', secondary_until=time.time() + delay)
            github_auth.record_usage(tid, throttles=1)
            github_auth.record_graphql_secondary(tid, budget_s=_graphql_cpu_budget())
        if not pool_mode or has_retry_after or _mining_limits() is not None:
            _host_delay(urlsplit(url).hostname, delay, cooldown=True)
        if _mining_limits() is not None:
            _host_delay(urlsplit(url).hostname + '.secondary', delay, cooldown=True)
    error = HTTPError(url, 429, 'GitHub GraphQL rate limited', headers, None)
    error.close()
    error.retry_after = delay
    error.primary_exhausted = bool(primary_exhausted)
    return error


def github_wait(resource):
    """Seconds until a GitHub resource is available. No slot consumed."""
    host_wait = max(0, _host_delay('api.github.com'))
    if token_pool_active() and resource in ('graphql', 'core', 'search'):
        _, _, token_wait = github_auth.select_token(resource=resource, resolve=False)
        return max(host_wait, token_wait)
    return max(host_wait, _host_delay('api.github.com.' + resource))


def _acquire_graphql_slot(url, tid, *, switch_if_busy=False):
    """Acquire per-token GraphQL pacing, inflight, and 60s CPU-budget slot without holding locks while sleeping."""
    host = urlsplit(url).hostname
    interval = _graphql_interval()
    max_inflight = _graphql_max_inflight()
    budget_s = _graphql_cpu_budget()
    slot_id = uuid.uuid4().hex
    while True:
        _check_mining_stop()
        limits = _mining_limits()
        if limits is not None:
            quota_wait = github_auth.mining_token_wait(tid, limits[0])
            if quota_wait > 0:
                if quota_wait <= 0.25:
                    if switch_if_busy:
                        raise _GraphQLSlotBusy(quota_wait)
                    _wait(quota_wait)
                    continue
                raise _MiningTokenUnavailable()
        delay = _host_delay(host)
        if delay <= 0:
            delay = _host_delay(host + '.graphql')
        if delay > 0:
            server_wait = _host_delay(host + '.secondary') if limits is not None else 0
            if delay > MAX_WAIT or server_wait > 0:
                raise HostDeferred(url, max(delay, server_wait))
            _wait(min(delay, 0.25) if limits is not None else delay)
            continue
        request_inflight = max_inflight
        if limits is not None:
            state = github_auth.read_token_state(tid)
            _, _, remaining = github_auth._mining_availability(state, limits[0], time.time())
            if remaining is None:
                request_inflight = 1
        acquired, wait = github_auth.try_acquire_graphql_slot(
            tid, slot_id, interval=interval, max_inflight=request_inflight, budget_s=budget_s
        )
        if acquired:
            owns_slot = True
            try:
                _check_mining_stop()
                if limits is not None:
                    host_wait = max(_host_delay(host), _host_delay(host + '.graphql'))
                    if host_wait > 0:
                        github_auth.release_graphql_slot(tid, slot_id, record_sample=False)
                        owns_slot = False
                        server_wait = _host_delay(host + '.secondary')
                        if host_wait > MAX_WAIT or server_wait > 0:
                            raise HostDeferred(url, max(host_wait, server_wait))
                        _wait(min(host_wait, 0.25))
                        continue
                    quota_wait = github_auth.mining_token_wait(tid, limits[0])
                    if quota_wait > 0:
                        if quota_wait > 0.25:
                            raise _MiningTokenUnavailable()
                        github_auth.release_graphql_slot(tid, slot_id, record_sample=False)
                        owns_slot = False
                        if switch_if_busy:
                            raise _GraphQLSlotBusy(quota_wait)
                        _wait(quota_wait)
                        continue
                    reserved, quota_wait = github_auth.reserve_mining_quota(tid, limits[0], reservation_id=slot_id)
                    if not reserved:
                        if quota_wait > 0.25:
                            raise _MiningTokenUnavailable()
                        github_auth.release_graphql_slot(tid, slot_id, record_sample=False)
                        owns_slot = False
                        if switch_if_busy:
                            raise _GraphQLSlotBusy(quota_wait)
                        _wait(quota_wait)
                        continue
                return slot_id
            except BaseException:
                if owns_slot:
                    if limits is not None:
                        github_auth.release_mining_quota(tid, slot_id, request_started=False)
                    github_auth.release_graphql_slot(tid, slot_id, record_sample=False)
                raise
        # Local pacing / CPU-budget self-throttling is bounded by the 60s window
        # and should wait rather than aborting as a server-side HostDeferred.
        if switch_if_busy:
            raise _GraphQLSlotBusy(wait)
        _wait(min(wait, 0.25 if limits is not None else MAX_WAIT))


def _pace(url):
    host = urlsplit(url).hostname
    resource = _resource(url)
    graphql = resource == 'graphql'
    if graphql:
        interval = _graphql_interval()
    else:
        interval = float(os.environ.get('DATACOLLECT_HTTP_INTERVAL', '1'))
        if not 0 <= interval <= MAX_WAIT:
            raise ValueError('DATACOLLECT_HTTP_INTERVAL must be between 0 and 60 seconds')
    while True:
        if graphql:
            # Reads may overlap. Honor both the shared secondary and GraphQL primary deadline.
            delay = _host_delay(host)
            if delay <= 0:
                delay = _host_delay(host + '.graphql', interval or None)
        else:
            delay = _host_delay(host + '.' + resource) if resource else 0
            if delay <= 0:
                delay = _host_delay(host, interval)
        if delay <= 0:
            return
        if delay > MAX_WAIT:
            raise HostDeferred(url, delay)
        _wait(delay)


@lru_cache(maxsize=8)
def _pool(proxy):
    return urllib3.ProxyManager(proxy) if proxy else urllib3.PoolManager()


class Response:
    def __init__(self, raw, url):
        self.raw, self.url, self.status = raw, url, raw.status
        self.size = 0
        self.graphql_slot = None
        self.headers = Message()
        for name, value in raw.headers.items():
            self.headers[name] = value

    def __enter__(self):
        return self

    def __exit__(self, *args):
        try:
            self.raw.close()
            self.raw.release_conn()
        finally:
            if self.graphql_slot is not None:
                tid, sid, started = self.graphql_slot
                self.graphql_slot = None
                try:
                    github_auth.release_mining_quota(tid, sid)
                finally:
                    _thread.quota_reservation_id = None
                    github_auth.release_graphql_slot(tid, sid, elapsed_s=time.monotonic() - started)

    def read(self, size=-1):
        data = self.raw.read(size)
        self.size += len(data)
        _count('bytes_in', len(data))
        return data


class Opener:
    """Keep the native source opener contract, including its redirect policy."""
    def __init__(self, redirect):
        self.redirect = redirect

    def open(self, request, timeout):
        for hop in range(4):
            url = request.full_url
            target = urlsplit(url)
            if target.scheme != 'https':
                raise ValueError('Expected HTTPS source')
            headers = {'User-Agent': 'DataCollect', 'Accept-Encoding': 'identity'}
            if request.data is not None:
                if url != 'https://api.github.com/graphql':
                    raise ValueError('Unexpected GraphQL endpoint')
                headers['Content-Type'] = 'application/json'
            is_api = target.netloc == 'api.github.com'
            req_resource = _resource(url) or 'core'
            is_graphql = req_resource == 'graphql'
            mining = is_graphql and _mining_limits() is not None
            pool_mode = is_api and (token_pool_active() or mining)
            tried = set()
            busy = set()
            busy_wait = None
            while True:
                _check_mining_stop()
                _thread.token_id = None
                _thread.graphql_200_reset = None
                _thread.graphql_primary_ignored = False
                _thread.quota_reservation_id = None
                if pool_mode:
                    selection = {'mining_floor': _mining_limits()[0]} if mining else {}
                    tid, token, wait = github_auth.select_token(
                        resource=req_resource, exclude=tried | busy, **selection)
                    if token is None:
                        if busy:
                            sleep_s = busy_wait if busy_wait is not None else 0.25
                            _wait(min(max(0.05, sleep_s), 0.25 if mining else MAX_WAIT))
                            busy.clear()
                            busy_wait = None
                            continue
                        raise HostDeferred(url, max(wait, 1))
                    _thread.token_id = tid
                    headers['Authorization'] = 'Bearer ' + token
                elif is_api:
                    token = os.getenv('DATACOLLECT_GITHUB_TOKEN')
                    if token:
                        if not token.isascii() or not token.isprintable():
                            raise ValueError('Invalid DATACOLLECT_GITHUB_TOKEN')
                        _thread.token_id = 'default'
                        headers['Authorization'] = 'Bearer ' + token
                proxy = None if proxy_bypass(target.hostname) else getproxies().get('https')
                pool = _pool(proxy)
                slot_tid = getattr(_thread, 'token_id', None) if is_graphql else None
                slot_id = None
                started_mono = None
                record_sample = False
                if slot_tid:
                    try:
                        slot_id = _acquire_graphql_slot(
                            url, slot_tid, switch_if_busy=pool_mode and github_auth.pool_size() > 1)
                        if mining:
                            _thread.quota_reservation_id = slot_id
                    except _GraphQLSlotBusy as exc:
                        busy.add(slot_tid)
                        busy_wait = exc.wait if busy_wait is None else min(busy_wait, exc.wait)
                        continue
                    except _MiningTokenUnavailable:
                        tried.add(slot_tid)
                        continue
                else:
                    _pace(url)
                if pool_mode and _thread.token_id:
                    tried.add(_thread.token_id)
                try:
                    _check_mining_stop()
                    started_mono = time.monotonic()
                    _count('requests', 1)
                    if getattr(_thread, 'token_id', None):
                        github_auth.record_usage(_thread.token_id, requests=1)
                    if is_graphql:
                        _count('graphql_requests', 1)
                    raw = pool.request(request.get_method(), url, headers=headers, timeout=timeout, retries=False,
                                       **({'body': request.data} if request.data is not None else {}),
                                       redirect=False, preload_content=False, decode_content=False)
                    response = Response(raw, url)
                    if raw.status == 200:
                        record_sample = True
                        if target.hostname == 'api.github.com':
                            _classify_and_remember_limit(url, response)
                        if mining and slot_id is not None:
                            response.graphql_slot = (slot_tid, slot_id, started_mono)
                            slot_id = None
                        return response
                    with response:
                        if (self.redirect and raw.status in (301, 302, 303, 307, 308)
                                and raw.headers.get('Location') and hop < 3):
                            request = self.redirect.redirect_request(
                                request, raw, raw.status, raw.reason, response.headers, urljoin(url, raw.headers['Location']))
                            break
                        error = HTTPError(url, raw.status, raw.reason, response.headers, None)
                        error.close()
                        delay, primary_exhausted = _classify_and_remember_limit(url, response)
                        error.retry_after = delay
                        error.primary_exhausted = primary_exhausted
                        # Rotate ONLY on primary quota exhaustion, never on secondary rate limits or 401/permission 403.
                        if pool_mode and primary_exhausted and not response.headers.get('Retry-After'):
                            next_tid, _, _ = github_auth.select_token(
                                resource=req_resource, exclude=tried, resolve=False,
                                **({'mining_floor': _mining_limits()[0]} if mining else {})
                            )
                            if next_tid is not None:
                                github_auth.record_usage(_thread.token_id, switches=1)
                                busy.clear()
                                busy_wait = None
                                continue
                        raise error
                finally:
                    if slot_id is not None and slot_tid:
                        elapsed_s = (time.monotonic() - started_mono) if started_mono is not None else 0.0
                        try:
                            if mining:
                                github_auth.release_mining_quota(
                                    slot_tid, slot_id, request_started=started_mono is not None)
                        finally:
                            _thread.quota_reservation_id = None
                            github_auth.release_graphql_slot(
                                slot_tid, slot_id, elapsed_s=elapsed_s, record_sample=record_sample)


def get_stream(url, consume):
    """Discovery has no candidate yet. Bound retries here and expose traffic via stats()."""
    last_error = None
    max_attempts = max(MAX_ATTEMPTS, MAX_SSL_EOF_ATTEMPTS)
    for attempt in range(1, max_attempts + 1):
        try:
            with Opener(None).open(Request(url), timeout=45) as response:
                if response.headers.get('Content-Range') or response.headers.get('Content-Encoding', 'identity') != 'identity':
                    raise ValueError('Expected a complete identity response')
                result = consume(response)
                if int(response.headers.get('Content-Length', response.size)) != response.size:
                    raise IncompleteRead(b'')
                return result
        except (OSError, IncompleteRead, urllib3.exceptions.HTTPError) as error:
            last_error = error
            delay = retry_delay(error, attempt)
            if delay is None or delay > MAX_WAIT or attempt >= max_attempts:
                if isinstance(error, OSError):
                    raise
                raise OSError(str(error)) from error
            _wait(delay)
    raise OSError(str(last_error)) from last_error


def get_bytes(url, *, max_bytes=32 * 1024 * 1024):
    def consume(response):
        data = bytearray()
        while chunk := response.read(min(65536, max_bytes + 1 - len(data))):
            data.extend(chunk)
            if len(data) > max_bytes:
                raise ValueError('Discovery response exceeds byte limit')
        return bytes(data)

    return get_stream(url, consume)
