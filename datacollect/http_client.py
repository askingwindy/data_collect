"""Read-only GitHub transport. The queue, not the connection pool, owns source retries."""
from datetime import datetime
import json
import math
import os
import ssl
import threading
import time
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
MAX_WAIT = 60
_next = {}
_lock = threading.Lock()
_totals = dict(requests=0, bytes_in=0, graphql_cost=0, graphql_requests=0, graphql_priced=0)
_quota = {}
_thread = threading.local()


def discovery_worker(stop, counters=None):
    """Only discovery workers stop early. Claimed collection jobs finish as usual."""
    _thread.discovery_stop = stop
    _thread.discovery_counters = counters


def _check_stop():
    stop = getattr(_thread, 'discovery_stop', None)
    if stop is not None and stop.is_set():
        raise InterruptedError('Discovery stopped')


def _wait(seconds):
    stop = getattr(_thread, 'discovery_stop', None)
    if stop is None:
        time.sleep(seconds)
    elif stop.wait(seconds):
        raise InterruptedError('Discovery stopped')


def token_pool_active():
    return bool((os.getenv('DATACOLLECT_GITHUB_TOKENS_FILE') or '').strip())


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
    counters = getattr(_thread, 'discovery_counters', None)
    if counters is not None and field in ('requests', 'bytes_in'):
        with counters.get_lock():
            counters[0 if field == 'requests' else 1] += amount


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
        # urllib3 wraps an abrupt TLS disconnect during the handshake or read.
        # Certificate validation and other TLS failures stay terminal.
        if isinstance(error, urllib3.exceptions.SSLError) and error.args:
            error = error.args[0]
        if isinstance(error, ssl.SSLError) and (isinstance(error, ssl.SSLEOFError)
                or getattr(error, 'reason', None) == 'UNEXPECTED_EOF_WHILE_READING'):
            return 2 ** (attempt - 1)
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


def _remember_limit(url, response):
    """Honor an explicit primary quota even on the last successful response."""
    headers = response.headers
    tid = getattr(_thread, 'token_id', None)
    pool_mode = token_pool_active() and bool(tid)
    if pool_mode and response.status in (200, 403, 429):
        rem_raw = headers.get('X-RateLimit-Remaining')
        reset_raw = headers.get('X-RateLimit-Reset') or ''
        github_auth.update_token_state(
            tid,
            remaining=int(rem_raw) if (rem_raw or '').isdecimal() else None,
            reset_at=float(reset_raw) if reset_raw.isdecimal() else None,
        )
    delay = server_delay(headers)
    if delay is None and (response.status == 429 or (
            response.status == 403 and urlsplit(url).hostname == 'api.github.com' and _github_rate_message(response))):
        delay = MAX_WAIT
    if not delay:
        return delay
    resource = _resource(url)
    primary_exhausted = (
        resource and headers.get('X-RateLimit-Resource') == resource
        and headers.get('X-RateLimit-Remaining') == '0'
        and (headers.get('X-RateLimit-Reset') or '').isdecimal()
        and not headers.get('Retry-After') and response.status in (200, 403, 429)
    )
    if primary_exhausted:
        if pool_mode:
            github_auth.update_token_state(tid, remaining=0, cooldown_until=time.time() + delay)
            github_auth.record_usage(tid, throttles=1)
        else:
            _host_delay('api.github.com.' + resource, delay, cooldown=True)
    elif response.status in (200, 403, 408, 429, 500, 502, 503, 504):
        if pool_mode and response.status in (403, 429) and not headers.get('Retry-After'):
            github_auth.update_token_state(tid, cooldown_until=time.time() + delay)
            github_auth.record_usage(tid, throttles=1)
        else:
            # Unknown limits and explicit Retry-After apply to the whole host.
            _host_delay(urlsplit(url).hostname, delay, cooldown=True)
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
    if token_pool_active() and tid:
        cooldown = None
        if remaining == 0:
            wait = math.ceil(reset_ts - time.time()) if reset_ts is not None else MAX_WAIT
            cooldown = time.time() + max(1, wait)
        github_auth.update_token_state(tid, remaining=remaining if type(remaining) is int else None,
                                       reset_at=reset_ts, cooldown_until=cooldown)
        return
    if remaining == 0:
        wait = math.ceil(reset_ts - time.time()) if reset_ts is not None else MAX_WAIT
        if wait > 0:
            _host_delay('api.github.com.graphql', wait, cooldown=True)


def graphql_throttled(url, headers):
    """GitHub can report throttling in a successful HTTP response."""
    tid = getattr(_thread, 'token_id', None)
    pool_mode = token_pool_active() and bool(tid)
    delay = server_delay(headers)
    if delay is None:
        delay = MAX_WAIT
        if pool_mode:
            github_auth.update_token_state(tid, cooldown_until=time.time() + delay)
            github_auth.record_usage(tid, throttles=1)
        else:
            _host_delay(urlsplit(url).hostname, delay, cooldown=True)
    elif pool_mode and not headers.get('Retry-After'):
        github_auth.update_token_state(tid, remaining=0, cooldown_until=time.time() + delay)
        github_auth.record_usage(tid, throttles=1)
    error = HTTPError(url, 429, 'GitHub GraphQL rate limited', headers, None)
    error.close()
    error.retry_after = delay
    return error


def github_wait(resource):
    """Seconds until a GitHub resource is available. No slot consumed."""
    host_wait = max(0, _host_delay('api.github.com'))
    if token_pool_active() and resource == 'graphql':
        _, _, token_wait = github_auth.select_token(resolve=False)
        return max(host_wait, token_wait)
    return max(host_wait, _host_delay('api.github.com.' + resource))


def _pace(url):
    host = urlsplit(url).hostname
    resource = _resource(url)
    graphql = resource == 'graphql'
    setting = 'DATACOLLECT_GRAPHQL_INTERVAL' if graphql else 'DATACOLLECT_HTTP_INTERVAL'
    interval = float(os.environ.get(setting, '0' if graphql else '1'))
    if not 0 <= interval <= MAX_WAIT:
        raise ValueError(f'{setting} must be between 0 and 60 seconds')
    while True:
        _check_stop()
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
        self.headers = Message()
        for name, value in raw.headers.items():
            self.headers[name] = value

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.raw.close()
        self.raw.release_conn()

    def read(self, size=-1):
        _check_stop()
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
            pool_mode = is_api and token_pool_active()
            tried = set()
            while True:
                _thread.token_id = None
                if pool_mode:
                    tid, token, wait = github_auth.select_token(exclude=tried)
                    if token is None:
                        raise HostDeferred(url, max(wait, 1))
                    _thread.token_id = tid
                    headers['Authorization'] = 'Bearer ' + token
                    tried.add(tid)
                elif is_api:
                    token = os.getenv('DATACOLLECT_GITHUB_TOKEN')
                    if token:
                        if not token.isascii() or not token.isprintable():
                            raise ValueError('Invalid DATACOLLECT_GITHUB_TOKEN')
                        _thread.token_id = 'default'
                        headers['Authorization'] = 'Bearer ' + token
                proxy = None if proxy_bypass(target.hostname) else getproxies().get('https')
                pool = _pool(proxy)
                _pace(url)
                _count('requests', 1)
                if getattr(_thread, 'token_id', None):
                    github_auth.record_usage(_thread.token_id, requests=1)
                if url == 'https://api.github.com/graphql':
                    _count('graphql_requests', 1)
                raw = pool.request(request.get_method(), url, headers=headers, timeout=timeout, retries=False,
                                   **({'body': request.data} if request.data is not None else {}),
                                   redirect=False, preload_content=False, decode_content=False)
                response = Response(raw, url)
                if raw.status == 200:
                    if target.hostname == 'api.github.com':
                        _remember_limit(url, response)
                    return response
                with response:
                    if (self.redirect and raw.status in (301, 302, 303, 307, 308)
                            and raw.headers.get('Location') and hop < 3):
                        request = self.redirect.redirect_request(
                            request, raw, raw.status, raw.reason, response.headers, urljoin(url, raw.headers['Location']))
                        break
                    error = HTTPError(url, raw.status, raw.reason, response.headers, None)
                    error.close()
                    error.retry_after = _remember_limit(url, response)
                    # Rotate only on token-level throttle/exhaustion, never on 401/permission 403.
                    if (pool_mode and raw.status in (403, 429) and error.retry_after is not None
                            and not response.headers.get('Retry-After')):
                        next_tid, _, _ = github_auth.select_token(exclude=tried, resolve=False)
                        if next_tid is not None:
                            github_auth.record_usage(_thread.token_id, switches=1)
                            continue
                    raise error


def get_stream(url, consume):
    """Discovery has no candidate yet. Bound retries here and expose traffic via stats()."""
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            with Opener(None).open(Request(url), timeout=45) as response:
                if response.headers.get('Content-Range') or response.headers.get('Content-Encoding', 'identity') != 'identity':
                    raise ValueError('Expected a complete identity response')
                result = consume(response)
                if int(response.headers.get('Content-Length', response.size)) != response.size:
                    raise IncompleteRead(b'')
                return result
        except (OSError, IncompleteRead, urllib3.exceptions.HTTPError) as error:
            _check_stop()
            delay = retry_delay(error, attempt)
            if delay is None or delay > MAX_WAIT:
                if isinstance(error, OSError):
                    raise
                raise OSError(str(error)) from error
            _wait(delay)


def get_bytes(url, *, max_bytes=32 * 1024 * 1024):
    def consume(response):
        data = bytearray()
        while chunk := response.read(min(65536, max_bytes + 1 - len(data))):
            data.extend(chunk)
            if len(data) > max_bytes:
                raise ValueError('Discovery response exceeds byte limit')
        return bytes(data)

    return get_stream(url, consume)
