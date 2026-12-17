import csv
import json
import os
import tempfile
import time
from pathlib import Path
from urllib.parse import unquote, urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

from .store import ROOT, WORK, TaskOwnershipError
from .text import clean, length_status, same_text

FIELDS = ['channel', 'project', 'kind', 'native_key', 'url', 'rights_url', 'domain',
          'primary_language', 'type', 'expected_bytes']


def manifest(path):
    with Path(path).open(newline='', encoding='utf-8') as stream:
        reader = csv.DictReader(stream)
        if reader.fieldnames != FIELDS:
            raise ValueError('Manifest header must match the documented pilot columns')
        rows = list(reader)
    for row in rows:
        if None in row or any(not row.get(k) for k in FIELDS) or int(row['expected_bytes']) <= 0:
            raise ValueError('Incomplete manifest row')
        validate_origin(row)
    return rows


def validate_origin(row):
    url = urlsplit(row['url'])
    prefix = '/' + row['project'] + '/'
    suffix = '/' + row['native_key']
    path = unquote(url.path)
    if (row['channel'] != 'GitHub' or row['kind'] != 'code' or url.scheme != 'https'
            or url.netloc != 'raw.githubusercontent.com' or url.query or url.fragment
            or not path.startswith(prefix) or not path.endswith(suffix)
            or len(path) <= len(prefix) + len(suffix)):
        raise ValueError('Pilot accepts original GitHub raw native code files only')
    rights = urlsplit(row['rights_url'])
    if rights.scheme != 'https' or rights.netloc != 'github.com' or not rights.path.startswith(prefix):
        raise ValueError('Rights reference must point into the original project')


class RawRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        target = urlsplit(newurl)
        if target.scheme != 'https' or target.netloc != 'raw.githubusercontent.com':
            raise ValueError('Redirect is not a GitHub raw origin')
        return super().redirect_request(req, fp, code, msg, headers, newurl)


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
    validate_origin(row)
    target = Path(row['raw_location']) if row.get('raw_location') else store.work / 'raw' / f'{row["item_id"]}.txt'
    evidence = {'url': row['url'], 'native_key': row['native_key'],
                'expected_bytes': row['expected_bytes'], 'scope': 'HTTP transport and single-file boundary only',
                'semantic_completeness': 'pending_review'}
    if target.exists():
        raw = target.read_bytes()
        if len(raw) != row['expected_bytes']:
            raise ValueError('Stored raw bytes do not match registered original size')
        evidence['retrieval'] = 'reuse saved full original; no network request'
    else:
        store.execute('UPDATE attempt SET requests=requests+1 WHERE attempt_id=%s', (row['attempt_id'],))
        request = Request(row['url'], headers={'User-Agent': 'DataCollect-internal-pilot',
                                               'Accept-Encoding': 'identity'})
        with build_opener(RawRedirect()).open(request, timeout=45) as response:
            if response.status != 200 or response.headers.get('Content-Range'):
                raise ValueError('Not a full HTTP 200 response')
            if response.headers.get('Content-Encoding', 'identity') != 'identity':
                raise ValueError('Unexpected encoded response')
            if response.headers.get_content_type() not in ('text/plain', 'application/octet-stream'):
                raise ValueError('Not a raw text response')
            final_row = dict(row, url=response.url)
            validate_origin(final_row)
            # Preserve bytes already received on interrupted downloads, never as a complete original.
            partial = target.with_suffix(f'.{row["attempt_id"]}.partial')
            partial.parent.mkdir(parents=True, exist_ok=True)
            size = 0
            with partial.open('wb') as stream:
                while chunk := response.read(65536):
                    stream.write(chunk)
                    size += len(chunk)
                    store.execute('UPDATE attempt SET bytes_in=%s WHERE attempt_id=%s', (size, row['attempt_id']))
            length = response.headers.get('Content-Length')
            if size != row['expected_bytes'] or (length is not None and size != int(length)):
                raise ValueError(f'Incomplete/changed original: received {size}, expected {row["expected_bytes"]}')
            raw = partial.read_bytes()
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
    candidates = store.query('SELECT item_id,text_location,token_count,status FROM item '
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
