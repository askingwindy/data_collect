#!/usr/bin/env python3
"""Collect complete native source members from a frozen independent-upstream panel.

The panel is purposive, not a probability sample of Central. Published artifact
release IDs identify the original object; local records use project/path only.
Reuses the original clean, full Qwen tokenizer and Maven range reader. No DB,
source installation/execution, digest, signature or content fingerprint.
"""
import argparse
from collections import Counter, deque
import csv
from datetime import datetime, timezone
import json
from pathlib import Path, PurePosixPath
import re
import sys
import time
from urllib.error import HTTPError
from urllib.request import Request, urlopen
import xml.etree.ElementTree as ET
import zipfile

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
from datacollect.text import CounterTokens, clean, length_status
from scripts.probe_maven import BASE, RangeArchive, member_path, retain, save

SUFFIXES = {'.java', '.kt', '.scala', '.groovy', '.clj', '.c', '.h', '.cpp', '.cc', '.py', '.js', '.rs', '.sql'}
NS = {'m': 'http://maven.apache.org/POM/4.0.0'}
PROJECT_FIELDS = ['project', 'upstream', 'status', 'archive_bytes', 'large_count', 'sampled_count', 'long_count', 'source_count', 'unmeasured_count', 'failed_count', 'body_bytes', 'requests', 'license', 'pom_identity', 'source_url', 'failure']
ITEM_FIELDS = ['project', 'upstream', 'path', 'raw_path', 'clean_path', 'tokens', 'license', 'url', 'raw_bytes', 'length_status', 'generated_hint', 'third_party_hint', 'test_hint', 'status', 'failure']


def relative(path):
    try:
        return str(path.relative_to(ROOT))
    except ValueError:
        return str(path)


def write_csv(path, rows, fields):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('w', newline='', encoding='utf-8') as stream:
        writer = csv.DictWriter(stream, fieldnames=fields, extrasaction='ignore')
        writer.writeheader()
        writer.writerows(rows)


class Traffic:
    """Serial body-byte ledger including failures and inherited POM requests."""
    def __init__(self, directory, limit):
        self.directory, self.limit = directory, limit
        self.log = directory / 'requests.jsonl'
        prior = [json.loads(line) for line in self.log.read_text().splitlines()] if self.log.exists() else []
        self.body_bytes = sum(row.get('body_bytes', 0) for row in prior)
        self.requests = len(prior)
        self.new_records = []

    def fetch(self, url, range_value=None):
        if self.body_bytes >= self.limit:
            raise ValueError('Body-byte budget exhausted')
        record = dict(url=url, requested_range=range_value, body_bytes=0, observed_at=datetime.now(timezone.utc).isoformat())
        self.requests += 1
        time.sleep(0.10)
        try:
            headers = {'User-Agent': 'DataCollect original source feasibility research', 'Accept-Encoding': 'identity'}
            if range_value:
                headers['Range'] = range_value
            with urlopen(Request(url, headers=headers), timeout=35) as response:
                record.update(status=response.status, final_url=response.geturl())
                if range_value and response.status != 206:
                    raise ValueError('Server did not honour range')
                body = response.read(self.limit - self.body_bytes + 1)
                record['body_bytes'] = len(body)
                self.body_bytes += len(body)
                if self.body_bytes > self.limit:
                    raise ValueError('Body-byte budget exceeded')
                if range_value:
                    record['content_range'] = response.headers.get('Content-Range')
                    match = re.fullmatch(r'bytes (\d+)-(\d+)/(\d+)', record['content_range'] or '')
                    if not match:
                        raise ValueError('Missing archive byte location')
                    record['start'], record['end'], record['total'] = map(int, match.groups())
                    if len(body) != record['end'] - record['start'] + 1:
                        raise ValueError('Incomplete range response')
            return body, record
        except HTTPError as error:
            record['status'] = error.code
            body = error.read(min(8192, self.limit - self.body_bytes))
            record['body_bytes'] = len(body)
            self.body_bytes += len(body)
            record['failure'] = f'HTTPError: {error.code}'
            if error.code in (429, 503):
                # Only this object pauses; independent projects continue.
                delay = min(30, int(error.headers.get('Retry-After', '5')) if error.headers.get('Retry-After', '').isdigit() else 5)
                time.sleep(delay)
            raise
        except Exception as error:
            record['failure'] = f'{type(error).__name__}: {error}'
            raise
        finally:
            self.new_records.append(record)
            with self.log.open('a', encoding='utf-8') as stream:
                stream.write(json.dumps(record, ensure_ascii=False) + '\n')

    def request(self, url, range_value):
        return self.fetch(url, range_value)


def coordinate_path(group, artifact, release, suffix):
    return f'{group.replace(".", "/")}/{artifact}/{release}/{artifact}-{release}{suffix}'


def retryable_item(item):
    return item.get('status') == 'failed' and bool(re.search(
        r'URLError|TimeoutError|ConnectionError|HTTPError:.*(?:429|503)', item.get('failure', '')))


def validate_saved_selection(row, report):
    expected = BASE + coordinate_path(row['group'], row['artifact'], row['release'], '-sources.jar')
    if report['project'] != row['project'] or report['upstream'] != row['upstream'] or report['source_url'] != expected:
        raise ValueError('Saved project/upstream/archive coordinate differs from frozen selection; preserve original evidence')
    return expected


def pom_values(body):
    root = ET.fromstring(body)
    # All selected published POMs use namespace, but support old unnamespaced POMs.
    if root.tag == 'project':
        for element in root.iter():
            element.tag = '{' + NS['m'] + '}' + element.tag
    def text(path):
        value = root.findtext(path, default='', namespaces=NS)
        return value.strip()
    licenses = [dict(name=(node.findtext('m:name', '', NS)).strip(), url=(node.findtext('m:url', '', NS)).strip())
                for node in root.findall('m:licenses/m:license', NS)]
    properties_node = root.find('m:properties', NS)
    properties = ({node.tag.split('}', 1)[-1]: (node.text or '').strip() for node in properties_node}
                  if properties_node is not None else {})
    return dict(name=text('m:name'), homepage=text('m:url'), scm=text('m:scm/m:url') or text('m:scm/m:connection'), properties=properties,
                licenses=licenses, parent=(text('m:parent/m:groupId'), text('m:parent/m:artifactId'), text('m:parent/m:version')))


def load_poms(row, directory, traffic):
    current = (row['group'], row['artifact'], row['release'])
    chain = []
    for index in range(6):
        url = BASE + coordinate_path(*current, '.pom')
        path = directory / ('artifact.pom' if index == 0 else f'parent-{index}.pom')
        if path.exists():
            body = path.read_bytes()
        else:
            body, _ = traffic.fetch(url)
            retain(path, body)
        values = pom_values(body)
        chain.append(dict(url=url, local_path=relative(path), **values))
        if values['licenses'] and values['scm'] and '${' not in values['scm']:
            break
        parent = values['parent']
        if not all(parent) or '${' in ''.join(parent) or parent == current:
            break
        current = parent
    licenses = next((part['licenses'] for part in chain if part['licenses']), [])
    properties = {}
    for part in reversed(chain):
        properties.update(part['properties'])
    properties.update({'project.groupId': row['group'], 'project.artifactId': row['artifact'], 'project.version': row['release']})
    def expanded(value):
        for _ in range(6):
            result = re.sub(r'\$\{([^}]+)\}', lambda match: properties.get(match[1], match[0]), value)
            if result == value:
                break
            value = result
        return value
    identity = [expanded(part['scm']) for part in chain if part['scm']] + [expanded(part['homepage']) for part in chain if part['homepage']]
    result = dict(chain=chain, licenses=licenses, identity_clues=identity,
                  upstream=row['upstream'], rights_status='Pending project-specific rights/attribution review; POM and source notices retained')
    save(directory / 'provenance.json', result)
    return result


def inventory(infos):
    members = {}
    for index, info in enumerate(infos):
        member_path(Path('.'), info.filename)
        if info.is_dir():
            continue
        if info.filename in members:
            existing = members[info.filename]
            existing['archive_indices'].append(index)
            existing['occurrence_count'] += 1
            existing['native_size_conflict'] |= existing['raw_bytes'] != info.file_size
            existing['raw_bytes'] = max(existing['raw_bytes'], info.file_size)
            existing['band'] = '128000+' if existing['raw_bytes'] >= 128000 else '64000-127999' if existing['raw_bytes'] >= 64000 else 'under64000'
            continue
        members[info.filename] = dict(path=info.filename, raw_bytes=info.file_size, compressed_bytes=info.compress_size,
                 source=PurePosixPath(info.filename).suffix.lower() in SUFFIXES,
                 band='128000+' if info.file_size >= 128000 else '64000-127999' if info.file_size >= 64000 else 'under64000',
                 archive_indices=[index], occurrence_count=1, native_size_conflict=False)
    return list(members.values())


def read_original(jar, native, directory):
    """Repeated ZIP entries are one original only when their full bytes agree."""
    infos = jar.infolist()
    bodies = [jar.read(infos[index]) for index in native['archive_indices']]
    body = bodies[0]
    if any(other != body for other in bodies[1:]):
        for index, original in zip(native['archive_indices'], bodies):
            retain(member_path(directory / 'ambiguous' / str(index), native['path']), original)
        raise ValueError('Same native path has different complete original bytes; preserved occurrences separately, not counted')
    return body


def stratified_order(rows):
    """Deterministic alternating size bands; no claims of random inclusion."""
    buckets = [deque(sorted((r for r in rows if low <= r['raw_bytes'] < high), key=lambda r: r['path']))
               for low, high in ((64000, 128000), (128000, 512000), (512000, float('inf')))]
    result = []
    while any(buckets):
        for bucket in buckets:
            if bucket:
                result.append(bucket.popleft())
    return result


def analyze(body, native, row, directory, counter, license_label, source_url):
    raw_path = member_path(directory / 'raw', native['path'])
    retain(raw_path, body)
    text, cleaning = clean(body)
    tokens = counter.count(text)
    clean_path = member_path(directory / 'clean', native['path'] + '.clean.txt')
    retain(clean_path, text.encode('utf-8'))
    normalized = body.decode('utf-8-sig').replace('\r\n', '\n').replace('\r', '\n')
    record = dict(project=row['project'], upstream=row['upstream'], path=native['path'], raw_path=relative(raw_path),
                  clean_path=relative(clean_path), tokens=tokens, license=license_label, url=source_url + '!/' + native['path'],
                  raw_bytes=len(body), length_status=length_status(tokens), status='measured',
                  generated_hint=bool(re.search(r'generated (?:by|from|source)|automatically generated|do not edit|machine generated', normalized, re.I)),
                  third_party_hint=bool(re.search(r'(^|/)(?:shaded|vendor|vendored|third[-_]?party|external|repackaged)(/|$)', native['path'], re.I)
                                        or re.search(r'(?im)^.*(?:adapted from|derived from|based on .*(?:library|project|source)|repackag(?:ed|ing)).*$', normalized[:20000])),
                  test_hint=bool(re.search(r'(^|/)(?:tests?|testing)(/|$)|Test\.java$', native['path'])),
                  cleaning=cleaning, complete_member_bytes=len(body) == native['raw_bytes'],
                  lines_preserved=len(text.splitlines()) == len(normalized.splitlines()),
                  clean_readback_equal=clean_path.read_text(encoding='utf-8') == text)
    save(member_path(directory / 'checks', native['path'] + '.json'), record)
    return record


def run(directory, tokenizer, limit=300_000_000, project_raw_limit=20_000_000):
    directory.mkdir(parents=True, exist_ok=True)
    with (directory / 'selection.csv').open(encoding='utf-8') as stream:
        rows = list(csv.DictReader(stream))
    if len(rows) != len({r['upstream'].lower().rstrip('/') for r in rows}):
        raise ValueError('Panel contains duplicate upstream identities')
    counter = CounterTokens(tokenizer)
    traffic = Traffic(directory, limit)
    initial_bytes, initial_requests = traffic.body_bytes, traffic.requests
    projects, items = [], []
    for row in rows:
        output = directory / row['project']
        output.mkdir(exist_ok=True)
        report_path = output / 'summary.json'
        previous_report = {}
        if report_path.exists():
            report = json.loads(report_path.read_text())
            validate_saved_selection(row, report)
            retry_transport = report.get('status') == 'partial' and any(retryable_item(item) for item in report.get('items', []))
            if report.get('status') in ('complete', 'partial', 'no_large', 'no_sources', 'source_unavailable') and not retry_transport:
                projects.append(report)
                items.extend(report.get('items', []))
                continue
            previous_report = report
            with (output / 'item_attempts.jsonl').open('a', encoding='utf-8') as stream:
                for item in report.get('items', []):
                    if item.get('status') == 'failed':
                        stream.write(json.dumps(dict(observed_at=datetime.now(timezone.utc).isoformat(), **item), ensure_ascii=False) + '\n')
        start_bytes, start_requests = traffic.body_bytes, traffic.requests
        report = dict(project=row['project'], upstream=row['upstream'], status='failed', archive_bytes=0,
                      large_count=0, sampled_count=0, long_count=0, source_count=0, unmeasured_count=0, failed_count=0, items=[])
        url = BASE + coordinate_path(row['group'], row['artifact'], row['release'], '-sources.jar')
        report['source_url'] = url
        try:
            provenance = load_poms(row, output, traffic)
            license_label = '; '.join(part['name'] + (' ' + part['url'] if part['url'] else '') for part in provenance['licenses'])
            report.update(license=license_label, pom_identity=' | '.join(provenance['identity_clues']))
            archive = RangeArchive(url, output / 'ranges', traffic)
            report['archive_bytes'] = archive.size
            with zipfile.ZipFile(archive) as jar:
                members = inventory(jar.infolist())
                write_csv(output / 'inventory.csv', members, ['path', 'raw_bytes', 'compressed_bytes', 'source', 'band', 'occurrence_count', 'archive_indices', 'native_size_conflict'])
                sources = [m for m in members if m['source']]
                larger = [m for m in sources if m['raw_bytes'] >= 64000]
                report.update(source_count=len(sources), large_count=len(larger),
                              bands=dict(Counter(m['band'] for m in sources)), all_members=len(members),
                              repeated_native_paths=sum(m['occurrence_count'] > 1 for m in members),
                              source_uncompressed_bytes=sum(m['raw_bytes'] for m in sources))
                used_raw = 0
                previous_items = {item['path']: item for item in previous_report.get('items', [])}
                for native in stratified_order(larger):
                    previous_item = previous_items.get(native['path'])
                    if previous_report.get('status') == 'partial' and previous_item and not retryable_item(previous_item):
                        report['items'].append(previous_item)
                        if previous_item['status'] == 'measured' or previous_item.get('raw_path'):
                            used_raw += previous_item['raw_bytes']
                        continue
                    item = dict(project=row['project'], upstream=row['upstream'], path=native['path'], raw_bytes=native['raw_bytes'],
                                license=license_label, url=url + '!/' + native['path'])
                    if used_raw + native['raw_bytes'] > project_raw_limit:
                        item.update(status='unmeasured', failure='Per-project raw processing budget; no replacement based on length')
                    else:
                        try:
                            body = read_original(jar, native, output)
                            used_raw += len(body)
                            if len(body) != native['raw_bytes']:
                                raise ValueError('Incomplete member')
                            item = analyze(body, native, row, output, counter, license_label, url)
                        except Exception as error:
                            item.update(status='failed', failure=f'{type(error).__name__}: {error}')
                            raw_path = member_path(output / 'raw', native['path'])
                            if raw_path.exists():
                                item['raw_path'] = relative(raw_path)
                    report['items'].append(item)
                rights = [m for m in members if re.search(r'(^|/)(?:LICENSE|NOTICE|COPYING)(?:\.[^/]*)?$', m['path'], re.I)]
                report['rights_members'] = []
                for native in rights:
                    try:
                        body = read_original(jar, native, output)
                        path = member_path(output / 'rights', native['path'])
                        retain(path, body)
                        report['rights_members'].append(dict(path=native['path'], local_path=relative(path), bytes=len(body)))
                    except Exception as error:
                        report['rights_members'].append(dict(path=native['path'], failure=f'{type(error).__name__}: {error}'))
                report['sampled_count'] = sum(i['status'] == 'measured' for i in report['items'])
                report['long_count'] = sum(i.get('tokens', 0) >= 32768 for i in report['items'])
                report['unmeasured_count'] = sum(i['status'] == 'unmeasured' for i in report['items'])
                report['failed_count'] = sum(i['status'] == 'failed' for i in report['items'])
                report['status'] = ('partial' if report['unmeasured_count'] or report['failed_count'] else
                                    'complete' if larger else 'no_large' if sources else 'no_sources')
        except Exception as error:
            report['failure'] = f'{type(error).__name__}: {error}'
            if isinstance(error, HTTPError) and error.code == 404 and (output / 'provenance.json').exists():
                report['status'] = 'source_unavailable'
        report.update(body_bytes=previous_report.get('body_bytes', 0) + traffic.body_bytes - start_bytes,
                      requests=previous_report.get('requests', 0) + traffic.requests - start_requests,
                      rights_accepted=0, human_review_accepted=0, delivered=0,
                      scope='One preselected source artifact; other modules/releases unenumerated')
        with (output / 'attempts.jsonl').open('a', encoding='utf-8') as stream:
            stream.write(json.dumps(dict(observed_at=datetime.now(timezone.utc).isoformat(),
                                         status=report['status'], failure=report.get('failure'),
                                         body_bytes=traffic.body_bytes - start_bytes,
                                         requests=traffic.requests - start_requests)) + '\n')
        save(report_path, report)
        projects.append(report)
        items.extend(report['items'])
        write_csv(directory / 'projects.csv', projects, PROJECT_FIELDS)
        write_csv(directory / 'items.csv', items, ITEM_FIELDS)
        print(json.dumps({k: report.get(k) for k in ('project', 'status', 'source_count', 'large_count', 'sampled_count', 'long_count', 'body_bytes', 'failure')}), flush=True)
    write_csv(directory / 'projects.csv', projects, PROJECT_FIELDS)
    write_csv(directory / 'items.csv', items, ITEM_FIELDS)
    summary = dict(observed_at=datetime.now(timezone.utc).isoformat(), selected_upstreams=len(rows),
                   project_status=dict(Counter(p['status'] for p in projects)), projects_with_long=sum(p['long_count'] > 0 for p in projects),
                   large_count=sum(p['large_count'] for p in projects), measured_count=sum(p['sampled_count'] for p in projects),
                   long_count=sum(p['long_count'] for p in projects), unmeasured_count=sum(p['unmeasured_count'] for p in projects),
                   failed_member_count=sum(p['failed_count'] for p in projects), body_bytes=traffic.body_bytes,
                   requests=traffic.requests, body_bytes_this_run=traffic.body_bytes-initial_bytes,
                   requests_this_run=traffic.requests-initial_requests, body_budget=limit, project_raw_budget=project_raw_limit,
                   token_count=sum(i.get('tokens', 0) for i in items), human_review_accepted=0, delivered=0)
    save(directory / 'summary.json', summary)
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--work', type=Path, default=ROOT / 'work/net/maven')
    parser.add_argument('--tokenizer', type=Path, default=ROOT / 'work/models/qwen2.5.json')
    parser.add_argument('--budget', type=int, default=300_000_000)
    parser.add_argument('--project-raw-budget', type=int, default=20_000_000)
    args = parser.parse_args()
    print(json.dumps(run(args.work, args.tokenizer, args.budget, args.project_raw_budget), indent=2))


if __name__ == '__main__':
    main()
