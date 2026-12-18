import csv
import json
import os
import tempfile
import time
from pathlib import Path
from urllib.parse import unquote, urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

from pymysql import err
from pymysql.constants import ER

from .origins import archive_source, check_rfc, path_parts, read_archive_members, reused_boundary, rfc_source
from .store import ROOT, WORK, TaskOwnershipError
from .text import clean, length_status, same_text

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
            raise ValueError('Manifest header must match the documented pilot columns')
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


def register_manifest(store, path):
    """Only successfully registered objects may be claimed by this invocation."""
    ids, errors = [], []
    for line, row in _manifest_rows(path, errors):
        try:
            ids.append(store.register(row))
        except (ValueError, err.DataError, err.IntegrityError, err.OperationalError) as exc:
            # Store.register rolls back its own row. Propagate connection/schema failures.
            if isinstance(exc, err.OperationalError) and (
                    not exc.args or exc.args[0] not in (ER.LOCK_WAIT_TIMEOUT, ER.LOCK_DEADLOCK)):
                raise
            errors.append(_manifest_error(line, row, 'register', exc))
    return ids, errors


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
        raise ValueError('Pilot accepts original GitHub raw native code files only')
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
        return super().redirect_request(req, fp, code, msg, headers, newurl)


class ExactOriginRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise ValueError('Redirect is not the registered native source URL')


def open_native(url, redirect):
    headers = {'User-Agent': 'DataCollect-internal-pilot', 'Accept-Encoding': 'identity'}
    return build_opener(redirect).open(Request(url, headers=headers), timeout=45)


def check_response(response, content_types):
    if response.status != 200 or response.headers.get('Content-Range'):
        raise ValueError('Not a full HTTP 200 response')
    if response.headers.get('Content-Encoding', 'identity') != 'identity':
        raise ValueError('Unexpected encoded response')
    if response.headers.get_content_type() not in content_types:
        raise ValueError('Unexpected native response content type')


def record_request(store, row):
    store.execute('UPDATE data_collection_attempt SET requests=requests+1 WHERE attempt_id=%s', (row['attempt_id'],))


def record_bytes(store, row, size):
    store.execute('UPDATE data_collection_attempt SET bytes_in=%s WHERE attempt_id=%s', (size, row['attempt_id']))


def fetch_archive(store, row, target):
    url, key, witness = archive_source(row)
    rights_path = store.work / 'raw' / 'rights' / f'{row["item_id"]}.txt'
    if target.exists() and row.get('raw_location'):
        note = reused_boundary(row, 'archive')
        raw = target.read_bytes()
        if (len(raw) != row['expected_bytes'] or note.get('rights_url') != row['rights_url']
                or note.get('rights_member') != witness or not rights_path.is_file()
                or rights_path.stat().st_size != note.get('rights_bytes')):
            raise ValueError('Retained archive member or accompanying licence evidence is incomplete')
        note['retrieval'] = 'reuse checked archive member and rights witness; no network request'
    else:
        archive_root = row['project'].split('/')[1] + '-' + url.rsplit('/', 1)[1]
        record_request(store, row)
        with open_native(url, ExactOriginRedirect()) as response:
            check_response(response, ('application/x-gzip', 'application/gzip', 'application/octet-stream'))
            if response.url != url:
                raise ValueError('Unexpected final archive source URL')
            raw, rights, compressed_bytes = read_archive_members(
                response, key, witness, row['expected_bytes'], archive_root,
                on_read=lambda n: record_bytes(store, row, n))
            length = response.headers.get('Content-Length')
            if length is not None and int(length) != compressed_bytes:
                raise ValueError('Incomplete archive transfer')
        store.publish(row, rights_path, rights)
        note = dict(origin='archive', url=row['url'], final_url=url, native_key=key,
                    expected_bytes=row['expected_bytes'], received_bytes=len(raw),
                    compressed_bytes=compressed_bytes, content_length=length, archive_root=archive_root,
                    scope='whole archive transport checked; one complete native member retained',
                    semantic_completeness='pending_review', rights_url=row['rights_url'],
                    rights_member=witness, rights_location=str(rights_path.relative_to(store.work)),
                    rights_bytes=len(rights), rights_status='candidate_unreviewed',
                    retrieval='full HTTP 200 and verified gzip/tar end, source and rights members')
    store.publish(row, target, raw, boundary=note)
    return raw, target, note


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


def fetch(store, row):
    origin = validate_origin(row)
    target = Path(row['raw_location']) if row.get('raw_location') else store.work / 'raw' / f'{row["item_id"]}.txt'
    if origin == 'archive':
        return fetch_archive(store, row, target)
    evidence = {'origin': origin, 'url': row['url'], 'native_key': row['native_key'],
                'expected_bytes': row['expected_bytes'], 'scope': 'HTTP transport and single-file boundary only',
                'semantic_completeness': 'pending_review'}
    if target.exists() and (origin != 'rfc' or row.get('raw_location')):
        raw = target.read_bytes()
        if len(raw) != row['expected_bytes']:
            raise ValueError('Stored raw bytes do not match registered original size')
        if origin == 'rfc':
            evidence = reused_boundary(row, origin)
            evidence.update(check_rfc(raw, rfc_source(row)))
        evidence['retrieval'] = 'reuse saved full original; no network request'
    else:
        record_request(store, row)
        redirect = ExactOriginRedirect() if origin == 'rfc' else RawRedirect()
        with open_native(row['url'], redirect) as response:
            content_types = ('text/plain',) if origin == 'rfc' else ('text/plain', 'application/octet-stream')
            check_response(response, content_types)
            final_row = dict(row, url=response.url)
            if validate_origin(final_row) != origin:
                raise ValueError('Unexpected final native source type')
            # Preserve bytes already received on interrupted downloads, never as a complete original.
            partial = target.with_suffix(f'.{row["attempt_id"]}.partial')
            partial.parent.mkdir(parents=True, exist_ok=True)
            size = 0
            with partial.open('wb') as stream:
                while chunk := response.read(65536):
                    stream.write(chunk)
                    size += len(chunk)
                    record_bytes(store, row, size)
                    if size > row['expected_bytes']:
                        raise ValueError('Received more bytes than the registered original')
            length = response.headers.get('Content-Length')
            if size != row['expected_bytes'] or (length is not None and size != int(length)):
                raise ValueError(f'Incomplete/changed original: received {size}, expected {row["expected_bytes"]}')
            raw = partial.read_bytes()
            if origin == 'rfc':
                evidence.update(check_rfc(raw, rfc_source(row)), rights_url=row['rights_url'],
                                rights_status='candidate_unreviewed')
            evidence.update(received_bytes=size, content_length=length, final_url=response.url,
                            retrieval='full HTTP 200; expected source bytes match')
            store.publish(row, target, raw, boundary=evidence)
            partial.unlink()
    # Reused originals also require the current attempt before publishing location evidence.
    if evidence['retrieval'].startswith('reuse'):
        store.publish(row, target, raw, boundary=evidence)
    return raw, target, evidence


def exact_matches(store, text, item_id, sample_group, metrics=None):
    data = text.encode('utf-8')
    scope = " AND sample_group='test'" if sample_group == 'test' else " AND sample_group<>'test'"
    candidates = store.query('SELECT item_id,text_location,token_count,status FROM data_candidate '
                             'WHERE text_bytes=%s AND line_breaks=%s AND text_location IS NOT NULL '
                             'AND item_id<>%s' + scope + ' ORDER BY item_id', (len(data), text.count('\n'), item_id))
    matches = []
    for row in candidates:
        body = Path(row['text_location']).read_bytes()
        if metrics is not None:
            metrics['candidate_body_reads'] += 1
            metrics['candidate_body_read_bytes'] += len(body)
        if same_text(body, data):
            matches.append(row)
    return matches


def process(store, row, counter, fetcher=None):
    processing_start = time.perf_counter()
    raw, raw_path, boundary = (fetcher or fetch)(store, row)
    fetched = time.perf_counter()
    text, note = clean(raw, row.get('primary_language'))
    cleaned = time.perf_counter()
    timing = {'fetch_s': fetched - processing_start, 'clean_s': cleaned - fetched,
              'candidate_body_reads': 0, 'candidate_body_read_bytes': 0,
              'tokenization_calls': 0, 'tokenize_s': 0.0, 'exact_lookup_s': 0.0}
    text_path = Path(row['text_location']) if row.get('text_location') else store.work / 'text' / f'{row["item_id"]}.txt'
    store.publish(row, text_path, text.encode('utf-8'))
    timing['text_publish_s'] = time.perf_counter() - cleaned
    # Expensive tokenization is outside the group lock. Recheck final equality while publishing.
    started = time.perf_counter()
    lookup_start = time.perf_counter()
    matches = exact_matches(store, text, row['item_id'], row['sample_group'], timing)
    timing['exact_lookup_s'] += time.perf_counter() - lookup_start
    reusable = [r for r in matches if r['token_count'] is not None]
    tokenize_start = time.perf_counter()
    count = reusable[0]['token_count'] if reusable else counter.count(text)
    timing['tokenize_s'] = time.perf_counter() - tokenize_start if not reusable else 0.0
    timing['tokenization_calls'] = int(not reusable)
    timing['same_body_count_reused'] = bool(reusable)
    note['count_s'] = time.perf_counter() - started
    with store.group_lock(len(text.encode('utf-8')), text.count('\n'), row['sample_group']) as metrics:
        lookup_start = time.perf_counter()
        matches = exact_matches(store, text, row['item_id'], row['sample_group'], timing)
        timing['exact_lookup_s'] += time.perf_counter() - lookup_start
        status = length_status(count)
        representative = next((r for r in matches if r['status'] in ('pending_review', 'selected')), None)
        reason = {'rejected': 'Final body below 32000 tokens',
                  'boundary': '32000–32767 tokens: counting boundary requires confirmation',
                  'pending_review': 'Length passed; rights, privacy, prohibited content, depth and near duplicates pending'}[status]
        duplicate_of = None
        if status == 'pending_review' and representative:
            status, duplicate_of = 'duplicate', representative['item_id']
            reason = 'Final UTF-8 body directly equals pending independent candidate; representative not yet accepted'
        note['token_count_reused_from'] = reusable[0]['item_id'] if reusable else None
        note.update(metrics)
        timing['processing_before_finish_s'] = time.perf_counter() - processing_start
        note['stage_metrics'] = timing
        store.finish(row, status, reason, raw_location=str(raw_path), text_location=str(text_path),
                     boundary_note=json.dumps(boundary, ensure_ascii=False),
                     processing_note=json.dumps(note, ensure_ascii=False), text_bytes=len(text.encode('utf-8')),
                     line_breaks=text.count('\n'), token_count=count, duplicate_of=duplicate_of)


def run(store, ids, worker, counter, fetcher=None):
    results = []
    while row := store.claim(ids, worker):
        superseded = False
        try:
            if fetcher is None:
                process(store, row, counter)
            else:
                process(store, row, counter, fetcher=fetcher)
        except TaskOwnershipError:
            superseded = True
        except KeyboardInterrupt:
            try:
                store.finish(row, 'interrupted', 'Operator interrupt; retry original item explicitly')
            except TaskOwnershipError:
                pass
            break
        except Exception as exc:
            # Avoid copying URLs or personal text from an exception into distributable reports.
            try:
                store.finish(row, 'failed', f'{type(exc).__name__}: {str(exc)[:500]}')
            except TaskOwnershipError:
                superseded = True
        result = store.items([row['item_id']])[0]
        results.append({'item_id': result['item_id'], 'status': 'superseded' if superseded else result['status'],
                        'token_count': None if superseded else result['token_count']})
        print(json.dumps(results[-1], ensure_ascii=False), flush=True)
    return results
