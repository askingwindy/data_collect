"""Official RFC index discovery; one complete numbered RFC remains one object."""
import csv
import io
import json
import os
from pathlib import Path
import re
import xml.etree.ElementTree as ET

from . import http_client
from .origins import RFC_RIGHTS, check_rfc
from .pipeline import FIELDS, manifest, register_manifest, validate_origin, write_once
from .store import Store

INDEX_URL = 'https://www.rfc-editor.org/rfc-index.xml'


def _tag(element):
    return element.tag.rsplit('}', 1)[-1]


def parse_index(raw):
    """Read namespaced RFC Editor XML, retaining individual malformed entries."""
    root = ET.fromstring(raw)
    if _tag(root) != 'rfc-index':
        raise ValueError('Expected the official RFC index XML structure')
    entries, errors, seen = [], [], set()
    for element in root:
        if _tag(element) != 'rfc-entry':
            continue
        fields = {_tag(child): ''.join(child.itertext()).strip() for child in element}
        identity = fields.get('doc-id', '')
        try:
            if not re.fullmatch(r'RFC[0-9]+', identity) or int(identity[3:]) < 1:
                raise ValueError('Missing or invalid fixed RFC number')
            number = int(identity[3:])
            if number in seen:
                raise ValueError('Repeated RFC number in index')
            seen.add(number)
            pages = fields.get('page-count', '')
            if pages and (not pages.isascii() or not pages.isdigit()):
                raise ValueError('Invalid RFC page-count')
            # Some index editions carry character counts; absence is unknown,
            # and never treated as a measured native UTF-8 byte length.
            counts = [int(child.text.strip()) for child in element.iter()
                      if _tag(child) == 'char-count' and child.text and child.text.strip().isdigit()]
            entries.append(dict(number=number, native_key=f'rfc{number}', title=fields.get('title', ''),
                                page_count=int(pages) if pages and int(pages)>0 else None,
                                index_page_count=int(pages) if pages else None,
                                formats=[child.text.strip() for child in element.iter()
                                         if _tag(child)=='file-format' and child.text],
                                index_char_count=max(counts, default=None),
                                current_status=fields.get('current-status', ''),
                                publication_status=fields.get('publication-status', '')))
        except ValueError as error:
            errors.append(dict(doc_id=identity, status='index_error', reason=str(error)))
    if not entries:
        raise ValueError('RFC index has no usable numbered documents')
    return entries, errors


def history_numbers(paths):
    result = set()
    for path in paths:
        for row in manifest(path):
            if row['channel'] == 'RFC Editor':
                result.add(int(row['native_key'][3:]))
    return result


def _cached(path, url, max_bytes):
    if path.exists():
        return path.read_bytes(), True
    raw = http_client.get_bytes(url, max_bytes=max_bytes)
    write_once(path, raw)
    return raw, False


def _report(output, report):
    # The append ledger preserves every failed request and previous denominator;
    # the fixed-name summary exposes the most recent outcome to operators.
    with (output/'discovery.jsonl').open('a',encoding='utf-8') as stream:
        stream.write(json.dumps(report,ensure_ascii=False)+'\n')
    temporary = output/'summary.json.partial'
    temporary.write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
    os.replace(temporary,output/'summary.json')
    return report


def discover(output, *, limit=4, min_pages=60, min_bytes=128000,
             numbers=None, exclude_manifests=(), register=False):
    """Produce the existing native manifest, without selecting or approving it.

    Page count and native byte size rank potential supply only. The normal queue
    still cleans, measures final tokens, deduplicates and requires human review.
    An explicit numbered probe bypasses page ranking, not the byte-size hint.
    """
    if any(type(value) is not int or value < 1 for value in (limit, min_pages, min_bytes)):
        raise ValueError('Expected positive limit, min_pages and min_bytes')
    requested = None if numbers is None else set(numbers)
    if requested is not None and (not requested or any(type(n) is not int or n < 1 for n in requested)):
        raise ValueError('Expected positive fixed RFC numbers')
    output = Path(output)
    output.mkdir(parents=True, exist_ok=True)
    before = http_client.stats()
    cached = (output/'rfc-index.xml').exists()
    stage = 'index_fetch'
    try:
        raw, cached = _cached(output/'rfc-index.xml', INDEX_URL, 32*1024*1024)
        stage = 'index_parse'
        entries, errors = parse_index(raw)
    except (ValueError,OSError,UnicodeError,ET.ParseError) as error:
        after = http_client.stats()
        reason = f'{type(error).__name__}: {error}'
        return _report(output,dict(status='failed',stage=stage,reason=reason,index_url=INDEX_URL,
            index_cached=cached,index_entries=0,high_potential_candidates=0,attempted=0,
            current_run_candidates=0,manifest_rows=None,
            length_hints=dict(min_pages=min_pages,min_bytes=min_bytes),
            requested_numbers=sorted(requested) if requested else None,
            observations=[dict(status='index_error',stage=stage,reason=reason,url=INDEX_URL)],
            requests=after['requests']-before['requests'],bytes_in=after['bytes_in']-before['bytes_in'],
            ids=[],register_errors=[],registered=False,human_quality_passed=0,licence_approved=0,
            formally_selected=0,scope='Index failed; prior manifest, objects and business state were preserved'))
    excluded = history_numbers(exclude_manifests)
    known = {entry['number'] for entry in entries}
    errors.extend(dict(number=n, status='index_missing', reason='Requested RFC number is absent from official index')
                  for n in sorted((requested or set()) - known))
    observations = list(errors)
    screening = dict(not_requested=0,history_excluded=0,non_text_format=0,
                     unknown_page_count=0,below_page_hint=0)
    ranked = []
    for entry in entries:
        if requested is not None and entry['number'] not in requested:
            screening['not_requested'] += 1
            continue
        if entry['number'] in excluded:
            screening['history_excluded'] += 1
            observations.append(dict(entry,status='history_excluded',reason='Same numbered native RFC in supplied historical manifest'))
        elif 'TXT' not in entry['formats']:
            screening['non_text_format'] += 1
            observations.append(dict(entry,status='format_excluded',reason='Official index lists no TXT original; no PDF conversion or concatenation'))
        elif requested is None and entry['page_count'] is None:
            screening['unknown_page_count'] += 1
            observations.append(dict(entry,status='length_unknown',reason='Official page-count is absent or zero; automatic length ranking is unavailable'))
        elif requested is None and (entry['page_count'] or 0) < min_pages:
            screening['below_page_hint'] += 1
            continue
        else:
            ranked.append(entry)
    ranked.sort(key=lambda entry: (-(entry['page_count'] or 0), -(entry['index_char_count'] or 0), entry['number']))
    rows, attempted = [], 0
    for entry in ranked[:limit]:
        attempted += 1
        number = entry['number']
        url = f'https://www.rfc-editor.org/rfc/rfc{number}.txt'
        record = dict(entry,url=url)
        try:
            body, hit = _cached(output/'rfc'/f'rfc{number}.txt', url, 8*1024*1024)
            proof = check_rfc(body, str(number))
            record.update(expected_bytes=len(body), cached=hit, boundary=proof,
                          rights_url=RFC_RIGHTS,
                          rights_status='Reference and body notice observed only; source licence remains pending human review')
            if len(body) < min_bytes:
                record.update(status='below_size_hint',reason='Native bytes below discovery hint; final token acceptance not evaluated')
            else:
                row = dict(channel='RFC Editor',project='IETF RFC',kind='standard',native_key=f'rfc{number}',
                           url=url,rights_url=RFC_RIGHTS,domain='Network Protocol',primary_language='Text',
                           type='standard',expected_bytes=str(len(body)))
                validate_origin(row)
                rows.append(row)
                record.update(status='manifest_candidate',reason='Complete numbered native text; final token and all approval checks pending')
        except (ValueError, OSError, UnicodeError) as error:
            record.update(status='error',reason=f'{type(error).__name__}: {error}')
        observations.append(record)
    # Retry the same numbered objects, retain earlier successful discoveries,
    # and append the outcomes to the existing run ledger.
    previous = manifest(output/'manifest.csv') if (output/'manifest.csv').exists() else []
    combined = {row['native_key']:row for row in previous}
    for row in rows:
        old = combined.get(row['native_key'])
        if old is not None and old != row:
            raise ValueError('Previously discovered RFC binding differs; preserve it for explicit review')
        combined[row['native_key']] = row
    current_rows = rows
    rows = sorted(combined.values(),key=lambda row:int(row['native_key'][3:]))
    buffer = io.StringIO(newline='')
    writer = csv.DictWriter(buffer, fieldnames=FIELDS)
    writer.writeheader(); writer.writerows(rows)
    temporary = output/'manifest.csv.partial'
    temporary.write_bytes(buffer.getvalue().encode('utf-8'))
    manifest(temporary)
    os.replace(temporary,output/'manifest.csv')
    after = http_client.stats()
    report = dict(index_url=INDEX_URL,index_cached=cached,index_entries=len(entries),
                  index_metadata=dict(unknown_page_count=sum(entry['page_count'] is None for entry in entries),
                                      no_txt_format=sum('TXT' not in entry['formats'] for entry in entries)),
                  screening_counts=screening,
                  length_hints=dict(min_pages=min_pages,min_bytes=min_bytes),
                  requested_numbers=sorted(requested) if requested else None,
                  high_potential_candidates=len(ranked),attempted=attempted,manifest_rows=len(rows),
                  current_run_candidates=len(current_rows),previous_manifest_rows=len(previous),
                  observations=observations,requests=after['requests']-before['requests'],
                  bytes_in=after['bytes_in']-before['bytes_in'],ids=[],register_errors=[],registered=False,
                  human_quality_passed=0,licence_approved=0,formally_selected=0,
                  scope='Discovery only; native complete documents are neither approved nor delivery supply')
    if register:
        store = Store()
        try:
            report['ids'],report['register_errors'] = register_manifest(store,output/'manifest.csv')
            report['registered'] = True
        finally:
            store.close()
    report['status'] = ('partial' if any(r['status'] in ('error','index_error','index_missing')
                                       for r in observations) else 'ready')
    return _report(output,report)
