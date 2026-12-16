"""Range-read original Maven sources.jar directories and selected complete Java files.

Uses the standard zipfile reader for ZIP structures and decompression. Only
archive byte ranges, whole members and readable measurements are retained;
no code is installed or executed and no business database is opened.
"""
import argparse
from collections import Counter
from datetime import datetime, timezone
import io
import json
from pathlib import Path, PurePosixPath
import re
import sys
from urllib.request import Request, urlopen
import zipfile

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
from datacollect.text import CounterTokens, clean, length_status

BASE = 'https://repo.maven.apache.org/maven2/'
ARTIFACTS = (
    ('guava', 'com/google/guava/guava/33.4.0-jre/guava-33.4.0-jre-sources.jar'),
    ('spring', 'org/springframework/spring-core/6.2.1/spring-core-6.2.1-sources.jar'),
    ('lucene', 'org/apache/lucene/lucene-core/9.12.0/lucene-core-9.12.0-sources.jar'),
    ('netty', 'io/netty/netty-common/4.1.115.Final/netty-common-4.1.115.Final-sources.jar'),
    ('commons', 'org/apache/commons/commons-math3/3.6.1/commons-math3-3.6.1-sources.jar'),
)
CHUNK = 65536


def save(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')


def member_path(directory, member):
    parts = PurePosixPath(member)
    if (not member or parts.is_absolute() or '..' in parts.parts
            or '\\' in member or re.match(r'^[A-Za-z]:', member)):
        raise ValueError('Archive member is not a relative native path')
    path = directory / member
    if not path.resolve().is_relative_to(directory.resolve()):
        raise ValueError('Archive member escapes its project directory')
    return path


def retain(path, body):
    if path.exists():
        if path.read_bytes() != body:
            raise ValueError('Retained original or clean body differs; preserve the existing object')
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(body)


class Traffic:
    def __init__(self, directory, limit=10_000_000, historical_bytes=0):
        self.directory = directory
        self.limit = limit
        self.body_bytes = historical_bytes
        self.requests = 0
        self.records = []

    def request(self, url, range_value):
        if self.body_bytes >= self.limit:
            raise ValueError('Declared body-byte research budget exhausted')
        self.requests += 1
        record = dict(url=url, requested_range=range_value, body_bytes=0,
                      observed_at=datetime.now(timezone.utc).isoformat())
        try:
            request = Request(url, headers={'Range': range_value, 'Accept-Encoding': 'identity',
                                            'User-Agent': 'DataCollect Java source discovery'})
            with urlopen(request, timeout=40) as response:
                record.update(status=response.status, final_url=response.geturl(),
                              content_range=response.headers.get('Content-Range'))
                # A Range request must remain a Range response, avoiding an accidental full download.
                if response.status != 206:
                    raise ValueError('Server did not honour the requested archive range')
                data = response.read(self.limit - self.body_bytes + 1)
                record['body_bytes'] = len(data)
                self.body_bytes += len(data)
                if self.body_bytes > self.limit:
                    raise ValueError('Response exceeds declared body-byte research budget')
                match = re.fullmatch(r'bytes (\d+)-(\d+)/(\d+)', record['content_range'] or '')
                if not match:
                    raise ValueError('Missing byte range location in response')
                start, end, total = map(int, match.groups())
                if len(data) != end - start + 1:
                    raise ValueError('Range response body length differs from declared range')
                record.update(start=start, end=end, total=total)
            return data, record
        except Exception as error:
            record['failure'] = type(error).__name__ + ': ' + str(error)
            raise
        finally:
            self.records.append(record)
            self.directory.mkdir(parents=True, exist_ok=True)
            with (self.directory / 'requests.jsonl').open('a', encoding='utf-8') as stream:
                stream.write(json.dumps(record, ensure_ascii=False) + '\n')


class RangeArchive(io.RawIOBase):
    def __init__(self, url, directory, traffic, initial=None):
        self.url, self.directory, self.traffic = url, directory, traffic
        self.position, self.segments = 0, []
        directory.mkdir(parents=True, exist_ok=True)
        self.metadata = directory / 'ranges.json'
        if self.metadata.exists():
            data = json.loads(self.metadata.read_text(encoding='utf-8'))
            if data['url'] != url:
                raise ValueError('Cached ranges belong to a different original archive')
            self.size = data['size']
            for row in data['ranges']:
                body = member_path(directory, row['file']).read_bytes()
                if len(body) != row['end'] - row['start'] + 1:
                    raise ValueError('Cached range length differs from recorded range')
                self.segments.append((row['start'], body))
        else:
            if initial is None:
                body, record = traffic.request(url, 'bytes=-65536')
                start, self.size = record['start'], record['total']
            else:
                start, self.size, body = initial
            self.add_segment(start, body)

    def add_segment(self, start, body):
        name = f'{start}-{start + len(body) - 1}.bin'
        retain(member_path(self.directory, name), body)
        self.segments.append((start, body))
        save(self.metadata, dict(url=self.url, size=self.size, ranges=[
            dict(start=offset, end=offset + len(data) - 1,
                 file=f'{offset}-{offset + len(data) - 1}.bin') for offset, data in self.segments]))

    def readable(self):
        return True

    def seekable(self):
        return True

    def tell(self):
        return self.position

    def seek(self, offset, whence=io.SEEK_SET):
        location = offset if whence == io.SEEK_SET else self.position + offset if whence == io.SEEK_CUR else self.size + offset if whence == io.SEEK_END else -1
        if location < 0:
            raise ValueError('Negative or invalid archive seek')
        self.position = location
        return location

    def read(self, size=-1):
        end = self.size if size < 0 else min(self.size, self.position + size)
        parts = []
        while self.position < end:
            cached = next(((start, body) for start, body in self.segments if start <= self.position < start + len(body)), None)
            if cached:
                start, body = cached
                finish = min(end, start + len(body))
                parts.append(body[self.position - start:finish - start])
                self.position = finish
                continue
            next_cached = min((start for start, _ in self.segments if start > self.position), default=self.size)
            finish = min(self.size, next_cached, max(end, self.position + CHUNK))
            body, record = self.traffic.request(self.url, f'bytes={self.position}-{finish - 1}')
            if record['start'] != self.position or record['end'] != finish - 1 or record['total'] != self.size:
                raise ValueError('Received bytes belong to a different archive range or size')
            self.add_segment(self.position, body)
        return b''.join(parts)


def inventory_java(infos):
    paths = [info.filename for info in infos]
    for path in paths:
        member_path(Path('.'), path)
    if len(set(paths)) != len(paths):
        raise ValueError('Archive has ambiguous duplicate native member paths')
    return [dict(member=info.filename, bytes=info.file_size, compressed_bytes=info.compress_size)
            for info in infos if not info.is_dir() and info.filename.endswith('.java')]


def analyze_java(data, member, url, directory, counter):
    path = member_path(directory, 'samples/' + member)
    retain(path, data)
    text, cleaning = clean(data)
    candidate = member_path(directory, 'samples/' + member + '.clean.txt')
    retain(candidate, text.encode('utf-8'))
    tokens = counter.count(text)
    normalized = data.decode('utf-8-sig').replace('\r\n', '\n').replace('\r', '\n')
    return dict(member=member, url=url, original_path=str(path), clean_path=str(candidate),
                raw_bytes=len(data), clean_bytes=len(text.encode('utf-8')), tokens=tokens,
                length_status=length_status(tokens), lines=len(text.splitlines()),
                line_count_preserved=len(text.splitlines()) == len(normalized.splitlines()),
                clean_readback_equal=candidate.read_text(encoding='utf-8') == text,
                generated_hint=bool(re.search(r'generated (?:by|from|source)|automatically generated|do not edit', normalized, re.I)),
                third_party_path_hint=bool(re.search(r'/shaded/|^org/springframework/asm/', member)),
                license_url_clues=sorted(set(re.findall(r'https?://(?:www\.)?(?:apache\.org/licenses/[^\s*<>\"\']+|gnu\.org/licenses/[^\s*<>\"\']+)', normalized))),
                test_path_hint=bool(re.search(r'(^|/)(?:tests?|testing)(/|$)|Test\.java$', member)),
                literal_table_name_hint=bool(re.search(r'LiteralArrays|Constants|Tables', member)),
                cleaning=cleaning, rights_status='Pending; original project-published source artifact and notices are clues, not permission acceptance')


def guava_preflight(directory):
    tail, headers = directory / 'guava.tail', directory / 'guava.headers'
    if not tail.exists() or not headers.exists():
        return None
    # Read only byte-location metadata, ignoring all published content-check fields.
    match = re.search(r'^content-range:\s*bytes (\d+)-(\d+)/(\d+)', headers.read_text(), re.I | re.M)
    if not match:
        raise ValueError('Preflight tail has no original byte location')
    start, end, total = map(int, match.groups())
    data = tail.read_bytes()
    if len(data) != end - start + 1:
        raise ValueError('Preflight tail size differs from original byte location')
    return start, total, data


def run(directory, counter, limit=10_000_000):
    directory.mkdir(parents=True, exist_ok=True)
    initial = guava_preflight(directory)
    preflight_bytes = len(initial[2]) if initial else 0
    prior_bytes = sum(row['end'] - row['start'] + 1
                      for meta in directory.glob('*/ranges/ranges.json')
                      for row in json.loads(meta.read_text())['ranges'])
    if not (directory / 'guava/ranges/ranges.json').exists():
        prior_bytes += preflight_bytes
    traffic = Traffic(directory, limit, prior_bytes)
    reports = []
    for project, artifact in ARTIFACTS:
        url = BASE + artifact
        output = directory / project
        start_requests, start_bytes = traffic.requests, traffic.body_bytes
        report = dict(project=project, url=url, source_unit='One original complete .java archive member',
                      samples=[], rights_members=[], passed=False)
        archive = None
        try:
            archive = RangeArchive(url, output / 'ranges', traffic, initial if project == 'guava' else None)
            with zipfile.ZipFile(archive) as jar:
                infos = jar.infolist()
                members = inventory_java(infos)
                larger = sorted((row for row in members if row['bytes'] >= 64000), key=lambda row: (-row['bytes'], row['member']))
                report.update(archive_bytes=archive.size, java_members=len(members),
                              java_bytes=sum(row['bytes'] for row in members),
                              java_bands=dict(Counter('128000+' if row['bytes'] >= 128000 else '64000-127999' if row['bytes'] >= 64000 else 'under64000' for row in members)),
                              large_members=larger, selected_method='Two largest native Java files >=64000 bytes, without excluding generated/table candidates; purposive, not a yield estimate')
                for row in larger[:2]:
                    try:
                        data = jar.read(row['member'])
                        result = analyze_java(data, row['member'], url, output, counter)
                        result['complete_member_bytes'] = len(data) == row['bytes']
                        report['samples'].append(result)
                    except (OSError, ValueError, zipfile.BadZipFile) as error:
                        report['samples'].append(dict(member=row['member'], failure=f'{type(error).__name__}: {error}'))
                rights = [info for info in infos if re.search(r'(^|/)(?:LICENSE|NOTICE)(?:\.[^/]*)?$', info.filename, re.I) and not info.is_dir()]
                for info in rights[:3]:
                    body = jar.read(info)
                    path = member_path(output, 'rights/' + info.filename)
                    retain(path, body)
                    report['rights_members'].append(dict(member=info.filename, bytes=len(body), local_path=str(path)))
                report['retained_range_bytes'] = sum(len(body) for _, body in archive.segments)
                report['passed'] = all('tokens' in row for row in report['samples'])
        except (OSError, ValueError, zipfile.BadZipFile) as error:
            report['failure'] = f'{type(error).__name__}: {error}'
        if archive is not None:
            report['retained_range_bytes'] = sum(len(body) for _, body in archive.segments)
        report.update(requests_this_run=traffic.requests - start_requests,
                      body_bytes_this_run=traffic.body_bytes - start_bytes)
        if 'archive_bytes' in report:
            report['known_preflight_bytes'] = preflight_bytes if project == 'guava' else 0
            report['body_bytes_including_preflight'] = report['retained_range_bytes']
            report['whole_archive_body_bytes_avoided'] = report['archive_bytes'] - report['body_bytes_including_preflight']
        reports.append(report)
        save(output / 'summary.json', report)
        print(json.dumps({key: report.get(key) for key in ('project', 'java_members', 'java_bands', 'body_bytes_this_run', 'failure')}, ensure_ascii=False), flush=True)
    samples = [row for report in reports for row in report['samples'] if 'tokens' in row]
    summary = dict(observed_at=datetime.now(timezone.utc).isoformat(), projects=reports,
                   requests_this_run=traffic.requests, known_preflight_requests=int(initial is not None),
                   body_bytes_including_preflight=traffic.body_bytes, body_bytes_this_run=traffic.body_bytes - prior_bytes,
                   previously_retained_body_bytes=prior_bytes, body_budget=limit,
                   whole_archives_bytes=sum(report.get('archive_bytes', 0) for report in reports),
                   samples_cleaned=len(samples), sample_tokens=sum(row['tokens'] for row in samples),
                   length_pass=sum(row['tokens'] >= 32768 for row in samples),
                   human_review_accepted=0, delivered=0,
                   limitation='Directory sizes are discovery only. Largest-file selection may prefer generated constants, examples or API repetition. Cross-batch similarity, semantics, prohibited content and rights remain unreviewed.')
    save(directory / 'summary.json', summary)
    with (directory / 'runs.jsonl').open('a', encoding='utf-8') as stream:
        stream.write(json.dumps(summary, ensure_ascii=False) + '\n')
    return summary


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--work', type=Path, default=ROOT / 'work/scale/maven')
    parser.add_argument('--tokenizer', type=Path, default=ROOT / 'work/models/qwen2.5.json')
    parser.add_argument('--budget', type=int, default=10_000_000)
    args = parser.parse_args(argv)
    report = run(args.work, CounterTokens(args.tokenizer), args.budget)
    print(json.dumps({key: value for key, value in report.items() if key != 'projects'}, ensure_ascii=False, indent=2))
    return int(any('failure' in project for project in report['projects']))


if __name__ == '__main__':
    sys.exit(main())
