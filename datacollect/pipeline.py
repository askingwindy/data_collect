import csv
import json
import os
import re
import tempfile
import time
from hashlib import sha256
from http.client import IncompleteRead
from io import BytesIO
from threading import Event
from pathlib import Path
from urllib.parse import unquote, urlsplit
from urllib.request import HTTPRedirectHandler, Request

from pymysql import err
from pymysql.constants import ER

from .archive import ArchiveCopy
from .http_client import MAX_WAIT, HostDeferred, Opener as build_opener, retry_delay
from .objects import text_key
from .signatures import signature
from .origins import (archive_source, check_rfc, path_parts, read_archive_targets, reused_boundary,
                      rfc_source, MAX_ARCHIVE_BYTES, MAX_RIGHTS_BYTES, RFC_RIGHTS, RFC_RIGHTS_FETCH)
from .rights_cache import cached_rights, pinned_rights
from .store import ROOT, WORK, TaskOwnershipError
from .text import clean, length_status, same_text

ARCHIVE_FETCH = 'full HTTP 200 and verified gzip/tar end, source and rights members'
ARCHIVE_REUSE = 'reuse checked archive member and rights witness; no network request'
FIELDS = ['channel', 'project', 'kind', 'native_key', 'url', 'rights_url', 'domain',
          'primary_language', 'type', 'expected_bytes']


def _manifest_error(line, row, stage, error):
    key = {name: row.get(name) for name in ('channel', 'project', 'kind', 'native_key')}
    return dict(line=line, **key, stage=stage, reason=str(error)[:500])


def _manifest_rows(path, errors=None):
    # Defer invalid UTF-8 to the individual record, not the stream's read-ahead buffer.
    with Path(path).open(newline='', encoding='utf-8', errors='surrogateescape') as stream:
        reader = csv.reader(iter(stream.readline, ''), strict=True)
        if next(reader, None) != FIELDS:
            raise ValueError('Manifest header must match the documented columns')
        offset = 0
        while True:
            line = offset + reader.line_num + 1
            start = stream.tell() if errors is not None else None
            try:
                values = next(reader, None)
            except csv.Error as exc:
                if errors is None:
                    raise
                errors.append(_manifest_error(line, {}, 'validate', exc))
                # A broken quote can consume later rows. Resume just after the bad line.
                stream.seek(start)
                stream.readline()
                offset = line
                reader = csv.reader(iter(stream.readline, ''), strict=True)
                continue
            if values is None:
                return
            if not values:
                continue
            row = {}
            try:
                # Reject surrogate-escaped bytes before any values reach MySQL or logs.
                ''.join(values).encode('utf-8')
                row = dict(zip(FIELDS, values))
                if len(values) != len(FIELDS) or not all(values):
                    raise ValueError('Incomplete manifest row or unexpected extra column')
                if int(row['expected_bytes']) <= 0:
                    raise ValueError('expected_bytes must be positive')
                validate_origin(row)
            except ValueError as exc:
                if errors is None:
                    raise
                errors.append(_manifest_error(line, row, 'validate', exc))
                continue
            yield line, row


def manifest(path):
    """Require the complete scope for inspection, reconciliation and export."""
    return [row for _, row in _manifest_rows(path)]


def register_manifest(store, path, *, api_archives=()):
    """Only successfully registered objects may be claimed by this invocation."""
    groups, ids, errors = {}, {}, []
    for line, row in _manifest_rows(path, errors):
        url = row['url']
        key = url.split('#', 1)[0] if url.startswith('https://codeload.github.com/') else line
        if key in api_archives:
            row['_api_archive'] = True
        groups.setdefault(key, []).append((line, row))

    def publish(group):
        try:
            if len(group) == 1:
                ids[group[0][0]] = store.register(group[0][1])
            else:
                numbers = store.register_group([row for _, row in group])
                ids.update((line, number) for (line, _), number in zip(group, numbers, strict=True))
        except (ValueError, err.DataError, err.IntegrityError, err.OperationalError) as exc:
            if isinstance(exc, err.OperationalError) and (
                    not exc.args or exc.args[0] not in (ER.LOCK_WAIT_TIMEOUT, ER.LOCK_DEADLOCK)):
                raise
            # The transaction rolled back. Isolate a conflicting path and publish its peers.
            if len(group) > 1:
                for entry in group:
                    publish([entry])
            else:
                errors.append(_manifest_error(*group[0], 'register', exc))

    for group in groups.values():
        if len(group) > 1 and not callable(getattr(type(store), 'register_group', None)):
            for entry in group:
                publish([entry])
        else:
            publish(group)
    return [ids[line] for line in sorted(ids)], sorted(errors, key=lambda e: e['line'])


def validate_origin(row):
    url = urlsplit(row['url'])
    if row['channel'] == 'RFC Editor':
        rfc_source(row)
        return 'rfc'
    if url.netloc == 'codeload.github.com':
        archive_source(row)
        return 'archive'
    prefix = '/' + row['project'] + '/'
    suffix = '/' + row['native_key']
    path = unquote(url.path)
    if (row['channel'] != 'GitHub' or row['kind'] != 'code' or url.scheme != 'https'
            or url.netloc != 'raw.githubusercontent.com' or url.query or url.fragment
            or not path.startswith(prefix) or not path.endswith(suffix)
            or len(path) <= len(prefix) + len(suffix)):
        raise ValueError('Manifest accepts original GitHub raw native code files only')
    path_parts(path[1:])
    rights = urlsplit(row['rights_url'])
    rights_path = unquote(rights.path)
    if rights.scheme != 'https' or rights.netloc != 'github.com' or not rights_path.startswith(prefix):
        raise ValueError('Rights reference must point into the original project')
    path_parts(rights_path[1:])
    return 'github_raw'


class RawRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        target = urlsplit(newurl)
        if target.scheme != 'https' or target.netloc != 'raw.githubusercontent.com':
            raise ValueError('Redirect is not a GitHub raw origin')
        request = super().redirect_request(req, fp, code, msg, headers, newurl)
        if hasattr(self, 'on_redirect'):
            self.on_redirect()
        return request


class ExactOriginRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise ValueError('Redirect is not the registered native source URL')


def open_native(url, redirect):
    return build_opener(redirect).open(Request(url), timeout=45)


def check_response(response, content_types):
    if response.status != 200 or response.headers.get('Content-Range'):
        raise ValueError('Not a full HTTP 200 response')
    if response.headers.get('Content-Encoding', 'identity') != 'identity':
        raise ValueError('Unexpected encoded response')
    if response.headers.get_content_type() not in content_types:
        raise ValueError('Unexpected native response content type')


def request_native(store, row, url, redirect, *, rights=False):
    column = 'rights_requests' if rights else 'requests'

    def record(delta=1):
        store.execute(f'UPDATE data_collection_attempt SET {column}={column}+%s WHERE attempt_id=%s',
                      (delta, row['attempt_id']))

    redirect.on_redirect = record
    record()
    try:
        return open_native(url, redirect)
    except HostDeferred as error:
        record(-1)  # A previous response already deferred this host. No GET was issued.
        error.no_request = not rights
        raise


def check_length(response, received):
    length = response.headers.get('Content-Length')
    if length is not None:
        if received < int(length):
            raise IncompleteRead(b'', int(length) - received)
        if received != int(length):
            raise ValueError('Received more than Content-Length')
    return length


def write_once(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    # Publish only a fully flushed file; interruption cannot leave a final half-file.
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(dir=path.parent, prefix='.writing-', delete=False) as stream:
            temporary = Path(stream.name)
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        try:
            os.link(temporary, path)
        except FileExistsError:
            if not same_text(path.read_bytes(), data):
                raise ValueError(f'Existing file differs; preserve it and review: {path}')
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


class Progress:
    """Throttle intermediate updates, always flush the final count on exit."""
    def __init__(self, store, rows):
        self.store, self.rows = store, rows
        self.size = self.saved = 0
        self.last = self.renewed = time.monotonic()

    def __call__(self, size):
        self.size = size
        now = time.monotonic()
        if size - self.saved >= 1024 ** 2 or now - self.last >= 1:
            self.flush()
        if now - self.renewed >= 60:
            self.store.renew(self.rows)
            self.renewed = now

    def flush(self):
        if self.size != self.saved:
            self.store.execute('UPDATE data_collection_attempt SET bytes_in=%s WHERE attempt_id=%s',
                               (self.size, self.rows[0]['attempt_id']))
            self.saved, self.last = self.size, time.monotonic()


def archive_download(store, rows):
    first = rows[0]
    url = archive_source(first)[0]
    root = first['project'].split('/')[1] + '-' + url.rsplit('/', 1)[1]
    targets = {}
    for row in rows:
        source, key, witness = archive_source(row)
        if source != url:
            raise ValueError('Mixed pinned archives')
        targets[key] = max(targets.get(key, 0), row['expected_bytes'])
        targets[witness] = max(targets.get(witness, 0), MAX_RIGHTS_BYTES)
    cached = ArchiveCopy.load(store, url, first, MAX_ARCHIVE_BYTES)
    if cached:
        payload, proof = cached
        # Parse only this claim's targets, with the same native boundary checks.
        files, _ = read_archive_targets(BytesIO(payload), targets, root)
        return files, dict(proof, archive_cache_hit=True)
    progress = Progress(store, rows)
    copy = None
    try:
        with request_native(store, first, url, ExactOriginRedirect()) as response:
            check_response(response, ('application/x-gzip', 'application/gzip', 'application/octet-stream'))
            if response.url != url:
                raise ValueError('Unexpected final archive source URL')
            try:
                if len(rows) >= 64:
                    copy = ArchiveCopy(response)
                files, size = read_archive_targets(copy or response, targets, root, progress)
            except EOFError:
                check_length(response, progress.size)
                raise
            length = check_length(response, size)
    finally:
        progress.flush()
    proof = dict(origin='archive', final_url=url, archive_root=root, compressed_bytes=size,
                 content_length=length, archive_attempt_id=first['attempt_id'], retrieval=ARCHIVE_FETCH)
    if copy is not None:
        proof['archive_sha256'] = sha256(copy.data).hexdigest()
    # An invalid source member can own a valid transport for other members.
    store.execute('UPDATE data_collection_attempt SET boundary_note=%s WHERE attempt_id=%s',
                  (json.dumps(proof), first['attempt_id']))
    if copy is not None:
        copy.publish(store.work, url, first['attempt_id'])
    return files, proof


class ArchiveMemberError(ValueError):
    """An exported original or its licence does not match the inventory."""


def archive_member(row, bundle):
    files, proof = bundle
    _, key, witness = archive_source(row)
    if key not in files or len(files[key]) != row['expected_bytes']:
        raise ArchiveMemberError('Missing, repeated or wrong-sized archive member')
    if witness not in files or not 0 < len(files[witness]) <= MAX_RIGHTS_BYTES:
        raise ArchiveMemberError('Invalid archive rights witness')
    return files[key], files[witness], dict(proof, rights_member=witness)


def read_rights(store, row, proof=None):
    url = row['rights_url']
    if row['channel'] == 'GitHub':
        url = url.replace('https://github.com/', 'https://raw.githubusercontent.com/', 1).replace('/blob/', '/', 1)
    elif row['channel'] == 'RFC Editor' and url == RFC_RIGHTS:
        # The original RFC and business record keep the published reference;
        # fetch its now-canonical official terms page without arbitrary redirects.
        url = RFC_RIGHTS_FETCH
    if pinned_rights(row, url, proof):
        rights, hit = cached_rights(store.work, url, lambda: _download_rights(store, row, url))
    else:
        rights, hit = _download_rights(store, row, url), False
    if proof is not None:
        proof.update(rights_reference_url=row['rights_url'], rights_final_url=url, rights_cache_hit=hit)
    return rights


def _download_rights(store, row, url):
    with request_native(store, row, url, ExactOriginRedirect(), rights=True) as response:
        check_response(response, ('text/plain', 'application/octet-stream', 'text/html'))
        data = bytearray()
        try:
            while chunk := response.read(min(65536, MAX_RIGHTS_BYTES + 1 - len(data))):
                data.extend(chunk)
                if len(data) > MAX_RIGHTS_BYTES:
                    raise ValueError('Invalid source rights response')
        finally:
            store.execute('UPDATE data_collection_attempt SET rights_bytes_in=%s WHERE attempt_id=%s',
                          (len(data), row['attempt_id']))
        rights = bytes(data)
        check_length(response, len(rights))
        if (response.url != url or not rights.strip()
                or (row['channel'] == 'GitHub' and response.headers.get_content_type() == 'text/html')):
            raise ValueError('Invalid source rights response')
    return rights


def fetch(store, row, bundle=None):
    origin = validate_origin(row)
    reused = row.get('raw_location') and row.get('rights_location')
    if reused:
        note = reused_boundary(row, origin)
        raw = store.objects.read(row['raw_location'])
        rights = store.objects.read(row['rights_location'])
        if (note.get('rights_url') != row['rights_url'] or note.get('rights_bytes') != len(rights)
                or note.get('rights_location') != row['rights_location'] or len(raw) != row['expected_bytes']
                or (origin == 'archive' and note.get('rights_member') != archive_source(row)[2])):
            raise ValueError('Incomplete retained source or rights evidence')
        note['retrieval'] = ARCHIVE_REUSE if origin == 'archive' else 'reuse saved full original; no network request'
        if origin == 'github_raw':
            note['rights_cache_hit'] = False  # The previous attempt owns any cache hit.
    elif origin == 'archive':
        raw, rights, note = archive_member(row, bundle or archive_download(store, [row]))
    else:
        redirect = ExactOriginRedirect() if origin == 'rfc' else RawRedirect()
        progress = Progress(store, [row])
        partial = store.work / 'raw' / f'{row["item_id"]}.{row["attempt_id"]}.partial'
        partial.parent.mkdir(parents=True, exist_ok=True)
        try:
            with request_native(store, row, row['url'], redirect) as response:
                check_response(response, ('text/plain',) if origin == 'rfc' else ('text/plain', 'application/octet-stream'))
                if validate_origin(dict(row, url=response.url)) != origin:
                    raise ValueError('Unexpected final native source type')
                with partial.open('wb') as stream:
                    while chunk := response.read(65536):
                        stream.write(chunk)
                        progress(stream.tell())
                        if progress.size > row['expected_bytes']:
                            raise ValueError('Received more bytes than the registered original')
                length = check_length(response, progress.size)
                if length is None and progress.size < row['expected_bytes']:
                    raise IncompleteRead(b'', row['expected_bytes'] - progress.size)
                if progress.size != row['expected_bytes']:
                    raise ValueError(f'Incomplete/changed original: received {progress.size}, expected {row["expected_bytes"]}')
                note = dict(origin=origin, content_length=length, final_url=response.url,
                            retrieval='full HTTP 200; expected source bytes match')
        finally:
            progress.flush()
        raw = partial.read_bytes()
        row['_partial'] = partial
    if origin == 'rfc':
        note.update(check_rfc(raw, rfc_source(row)))
    if origin != 'archive' and not reused:
        rights = read_rights(store, row, note)
    note.update(native_key=row['native_key'], url=row['url'], expected_bytes=row['expected_bytes'],
                received_bytes=len(raw), semantic_completeness='pending_review', rights_url=row['rights_url'],
                rights_status='candidate_unreviewed', rights_bytes=len(rights))
    return raw, rights, note


def screen(row, text, rights):
    if not rights.strip() or b'\0' in rights:
        return 'Missing licence material'
    if re.search(rb'(?im)^\s*(?:proprietary and confidential|no redistribution permitted|'
                 rb'redistribution (?:is )?(?:strictly )?prohibited|for internal use only)[.!\s]*$', rights):
        return 'Explicitly restricted source licence'
    header = text[:4096]
    if re.search(r'(?im)^[\s/*#-]*(?:proprietary and confidential|confidential [–-] internal use only)\b', header):
        return 'Explicit confidential source header'
    if (re.search(r'(^|/)gen-java/|_pb2\.py$|\.min\.js$', row['native_key'])
            and re.search(r'(?i)do not edit|generated by', header)
            and not re.search(r'(?i)begin (?:user|manual|handwritten)|hand[- ]written', text)):
        return 'Generated path and generator header'
    if re.search(r'(?im)^[ \t]*(?:#|//|/\*)[ \t]*(?:malware payload|ransomware payload|credential stealer)'
                 r'[ \t]*[:=-][ \t]*(?:deploy|infect|exfiltrate)\b', header):
        return 'Explicit malicious payload declaration'
    if len(text) > 32000 and (len(set(text)) < 4 or re.fullmatch(r'[\s\d,.;\[\]{}+-]+', text)):
        return 'Constant padding or numeric data without logic'
    return None


def prepare(store, row, text, rights, counter):
    data = text.encode('utf-8')
    start = time.perf_counter()
    digest = sha256(data).digest()
    hashed = time.perf_counter()
    match = store.find_text(digest)
    found = time.perf_counter()
    count = match['token_count'] if match else counter.count(text)
    timing = dict(hash_s=hashed-start, exact_lookup_s=found-hashed, tokenize_s=time.perf_counter()-found,
                  tokenization_calls=int(not match), same_body_count_reused=bool(match),
                  candidate_body_reads=0, candidate_body_read_bytes=0)
    metrics = dict(text_bytes=len(data), line_breaks=text.count('\n'), token_count=count)
    status = length_status(count)
    reason = {'rejected': 'Final body below 32000 tokens', 'boundary': '32000–32767 tokens: counting boundary',
              'pending_review': 'Source and content reviews pending'}[status]
    if status == 'pending_review':
        reject = screen(row, text, rights)
        if reject:
            status, reason = 'rejected', reject
    note = dict(stage_metrics=timing, count_s=timing['tokenize_s'])
    plan = None
    if status != 'pending_review':
        note['screened_out'] = metrics
    elif match:
        if any(match[k] != v for k, v in metrics.items()) or match['text_location'] != text_key(digest):
            raise ValueError('Stored text metadata conflicts with digest')
        plan = match
    else:
        started = time.perf_counter()
        plan = dict(metrics, text_sha256=digest, text_location=text_key(digest),
                    sig_blob=signature(text, row['primary_language']))
        timing['signature_s'] = time.perf_counter() - started
    return status, reason, plan, note


def retain(store, row, raw, rights, boundary):
    item, attempt = row['item_id'], row['attempt_id']
    raw_key = store.objects.put(f'raw/{item}/{attempt}.bin', raw)
    rights_key = store.objects.put(f'rights/{item}/{attempt}.txt', rights)
    boundary.update(rights_location=rights_key, rights_bytes=len(rights))
    row['_retained'] = dict(raw_location=raw_key, rights_location=rights_key,
                            boundary_note=json.dumps(boundary, ensure_ascii=False))


def process(store, row, counter, fetcher=None):
    start = time.perf_counter()
    raw, rights, boundary = (fetcher or fetch)(store, row)
    fetched = time.perf_counter()
    if len(raw) != row['expected_bytes']:
        raise ValueError('Retained original differs from registered length')
    try:
        text, note = clean(raw, row.get('primary_language'))
        cleaned = time.perf_counter()
        status, reason, plan, stats = prepare(store, row, text, rights, counter)
    except Exception:
        retain(store, row, raw, rights, boundary)
        raise
    retain(store, row, raw, rights, boundary)
    before = time.perf_counter()
    if plan and not plan.get('text_id'):
        store.objects.put(plan['text_location'], text.encode())
    stats['stage_metrics'].update(fetch_s=fetched-start, clean_s=cleaned-fetched, text_publish_s=time.perf_counter()-before)
    note.update(stats)
    store.finish(row, status, reason, plan=plan, processing_note=json.dumps(note, ensure_ascii=False),
                 **row['_retained'])
    if row.get('_partial'):
        try:
            row['_partial'].unlink(missing_ok=True)
        except OSError:
            pass  # The complete source is already committed. A spare local partial is harmless.


def interrupt_batch(store, rows):
    for pending in rows:
        try:
            store.finish(pending, 'interrupted', 'Operator interrupt', **pending.get('_retained', {}))
        except TaskOwnershipError:
            pass


def download_failed(store, rows, error):
    kind = 'ValueError' if isinstance(error, ArchiveMemberError) else type(error).__name__
    reason = f'{kind}: {str(error)[:500]}'
    deferred = isinstance(error, HostDeferred) and error.no_request
    counts = {} if deferred or retry_delay(error, 1) is None else store.failed_download_counts(rows)
    delays = {r['item_id']: retry_delay(error, counts.get(r['item_id'], 0) + 1) for r in rows}
    return store.fail_downloads(rows, reason, delays, deferred=deferred)


def run(store, ids, worker, counter, fetcher=None, *, once=False, stop=None):
    results = []
    stop = stop or Event()
    while not stop.is_set():
        rows = store.claim_batch(ids, worker, bundle=fetcher is None)
        if not rows:
            delay = store.queued_delay(ids) if ids and not once else None
            if delay is None or not 0 < delay <= MAX_WAIT:
                break
            stop.wait(delay)
            continue
        downloads = [r for r in rows if not (r.get('raw_location') and r.get('rights_location'))]
        bundle, failed, stale = None, set(), set()
        if downloads and fetcher is None and downloads[0]['url'].startswith('https://codeload.github.com/'):
            try:
                bundle = archive_download(store, downloads)
            except KeyboardInterrupt:
                interrupt_batch(store, rows)
                if once:
                    raise
                return results
            except Exception as exc:
                failed = {r['item_id'] for r in downloads}
                stale = download_failed(store, downloads, exc)
        renewed = time.monotonic()
        for index, row in enumerate(rows):
            superseded = False
            try:
                if time.monotonic() - renewed > 60:
                    store.renew(rows[index:])
                    renewed = time.monotonic()
                if row['item_id'] in failed:
                    superseded = row['item_id'] in stale
                elif bundle:
                    process(store, row, counter, lambda db, item: fetch(db, item, bundle))
                elif fetcher:
                    process(store, row, counter, fetcher)
                else:
                    process(store, row, counter)
            except TaskOwnershipError:
                superseded = True
            except KeyboardInterrupt:
                interrupt_batch(store, rows[index:])
                if once:
                    raise
                return results
            except Exception as exc:
                try:
                    if not row.get('_retained') and (retry_delay(exc, 1) is not None or
                            (bundle and isinstance(exc, ArchiveMemberError))):
                        superseded = row['item_id'] in download_failed(store, [row], exc)
                    else:
                        store.finish(row, 'failed', f'{type(exc).__name__}: {str(exc)[:500]}', **row.get('_retained', {}))
                except TaskOwnershipError:
                    superseded = True
            result = store.items([row['item_id']])[0]
            results.append({'item_id': row['item_id'], 'status': 'superseded' if superseded else result['status'],
                            'token_count': None if superseded else result['token_count']})
            print(json.dumps(results[-1], ensure_ascii=False), flush=True)
        if once:
            break
    return results
