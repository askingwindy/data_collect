"""Measure official catalog sizes and native Python manual files; never write the task database.

Catalog counts are discovery clues, not usable long-text supply. Debian's
published check fields are ignored; records use package names and archive paths.
"""
import argparse
from collections import Counter
from datetime import datetime, timezone
from html.parser import HTMLParser
import json
import lzma
from pathlib import Path
import re
import sys
from urllib.error import HTTPError
from urllib.request import Request, urlopen
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
from datacollect.text import CounterTokens, clean, length_status

INDEX_URL = 'https://docs.python.org/3/library/index.html'
SAMPLES = ('typing', 'unittest', 'sqlite3', 'argparse', 'datetime', 'ctypes',
           'multiprocessing', 'subprocess', 're', 'logging', 'constants', 'intro')


def write_json(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')


def page_band(pages):
    if pages is None:
        return 'unknown'
    if pages <= 10:
        return '1-10'
    if pages < 50:
        return '11-49'
    if pages < 100:
        return '50-99'
    if pages < 200:
        return '100-199'
    return '200+'


def rfc_catalog(path):
    namespace = {'r': 'https://www.rfc-editor.org/rfc-index'}
    entries = ET.parse(path).getroot().findall('r:rfc-entry', namespace)
    records = []
    for entry in entries:
        get = lambda name: entry.findtext('r:' + name, namespaces=namespace)
        pages = get('page-count')
        records.append(dict(native_key=get('doc-id'), pages=int(pages) if pages else None,
                            current_status=get('current-status'),
                            obsoleted=entry.find('r:obsoleted-by', namespace) is not None,
                            text_format='TXT' in [node.text for node in entry.findall('r:format/r:file-format', namespace)]))
    if len({row['native_key'] for row in records}) != len(records):
        raise ValueError('RFC catalog repeats original RFC identifiers')
    return dict(source_url='https://www.rfc-editor.org/rfc-index.xml',
                entries=len(records), unique_original_objects=len(records),
                with_page_count=sum(row['pages'] is not None for row in records),
                page_bands=dict(Counter(page_band(row['pages']) for row in records)),
                maximum_pages=max((row['pages'] or 0) for row in records),
                text_format_entries=sum(row['text_format'] for row in records),
                obsoleted_entries=sum(row['obsoleted'] for row in records),
                statuses=dict(Counter(row['current_status'] for row in records)),
                limitation='Page counts do not establish final tokens, quality, rights or independent text; related and superseded RFCs need comparison.'), records


def debian_records(stream):
    """Retain only business metadata; discard published check fields immediately."""
    row, active = {}, None
    for line in stream:
        line = line.rstrip('\r\n')
        if not line:
            if row:
                yield row
            row, active = {}, None
        elif line[0].isspace():
            if active == 'Files':
                parts = line.split()
                if len(parts) == 3:
                    row.setdefault('Files', []).append(dict(bytes=int(parts[-2]), name=parts[-1]))
        else:
            field, _, value = line.partition(':')
            active = field
            if field in {'Package', 'Homepage', 'Directory', 'Section'}:
                row[field] = value.strip()
    if row:
        yield row


def debian_catalog(path):
    with lzma.open(path, 'rt', encoding='utf-8') as stream:
        records = list(debian_records(stream))
    packages = {row['Package'] for row in records}
    homepages = {row['Package'] for row in records if row.get('Homepage')}
    archives = {}
    with_orig = set()
    for row in records:
        for file in row.get('Files', []):
            if '.orig.tar.' not in file['name'] and '.orig-' not in file['name']:
                continue
            key = row['Directory'].rstrip('/') + '/' + file['name']
            if key in archives and archives[key]['bytes'] != file['bytes']:
                raise ValueError('Conflicting size for one original archive path')
            archives[key] = dict(package=row['Package'], **file)
            with_orig.add(row['Package'])
    thresholds = (1000000, 10000000, 100000000, 1000000000)
    return dict(source_url='https://deb.debian.org/debian/dists/stable/main/source/Sources.xz',
                package_stanzas=len(records), unique_source_package_names=len(packages),
                repeated_package_stanzas=len(records) - len(packages),
                packages_with_homepage=len(homepages), packages_with_original_archive=len(with_orig),
                original_archive_paths=len(archives), original_archive_compressed_bytes=sum(row['bytes'] for row in archives.values()),
                original_archives_at_least_bytes={str(limit): sum(row['bytes'] >= limit for row in archives.values()) for limit in thresholds},
                packages_with_orig_at_least_bytes={str(limit): len({row['package'] for row in archives.values() if row['bytes'] >= limit}) for limit in thresholds},
                limitation='Source-package names are discovery projects, not necessarily distinct upstream projects. Compressed archive size includes assets, translations, vendored code and short files; no archive members or final bodies were checked.'), records


class LibraryIndex(HTMLParser):
    def __init__(self):
        super().__init__()
        self.pages = set()
        self.source_links = set()

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        href = attrs.get('href', '')
        if tag != 'a':
            return
        if 'reference' in attrs.get('class', '').split() and re.fullmatch(r'[a-zA-Z0-9_.-]+\.html(?:#.*)?', href):
            self.pages.add(href.split('#')[0][:-5])
        if re.fullmatch(r'https://github.com/python/cpython/blob/[^/]+/Doc/library/index\.rst\?plain=1', href):
            self.source_links.add(href)

    def result(self):
        if len(self.source_links) != 1:
            raise ValueError('Official library index has no unambiguous native source reference')
        link = next(iter(self.source_links))
        branch = link.split('/blob/', 1)[1].split('/', 1)[0]
        return dict(page_count=len(self.pages), page_keys=sorted(self.pages), source_link=link, upstream_branch=branch)


def fetch(url, path, traffic, offline=False):
    meta_path = path.with_name(path.name + '.json')
    if path.exists() and meta_path.exists():
        meta = json.loads(meta_path.read_text(encoding='utf-8'))
        if meta['url'] != url:
            raise ValueError('Retained original belongs to a different URL')
        raw = path.read_bytes()
        if meta.get('bytes', len(raw)) != len(raw):
            raise ValueError('Retained document size differs from original response')
        return raw, meta
    if path.exists():
        raise ValueError('Retained document has no response evidence')
    if offline:
        raise FileNotFoundError(f'Original not retained: {path}')
    traffic['requests'] += 1
    request = Request(url, headers={'User-Agent': 'DataCollect feasibility study', 'Accept-Encoding': 'identity'})
    try:
        with urlopen(request, timeout=40) as response:
            raw = response.read()
            traffic['body_bytes'] += len(raw)
            length = response.headers.get('Content-Length')
            meta = dict(url=url, final_url=response.geturl(), status=response.status,
                        content_length=int(length) if length else None,
                        content_type=response.headers.get_content_type(), bytes=len(raw),
                        observed_at=datetime.now(timezone.utc).isoformat())
    except HTTPError as error:
        # Count and retain failure bodies as research evidence, never as samples.
        raw = error.read()
        traffic['body_bytes'] += len(raw)
        write_json(meta_path, dict(url=url, status=error.code, bytes=len(raw), failed=True))
        raise
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(raw)
    write_json(meta_path, meta)
    return raw, meta


def inspect_manual(raw, meta, path, counter):
    if meta['status'] != 200 or meta['content_length'] not in (None, len(raw)):
        raise ValueError('Incomplete document response')
    normalized = raw.decode('utf-8-sig').replace('\r\n', '\n').replace('\r', '\n')
    body, cleaning = clean(raw)
    clean_path = path.with_name(path.stem + '.clean.txt')
    if clean_path.exists():
        if clean_path.read_bytes() != body.encode('utf-8'):
            raise ValueError('Retained final document differs from current cleaning')
    else:
        clean_path.write_text(body, encoding='utf-8')
    tokens = counter.count(body)
    directives = re.findall(r'^[ \t]*\.\.[ \t]+(include|literalinclude|toctree|image|figure)::[ \t]*(.*)$', normalized, re.M)
    return dict(native_key='Doc/library/' + path.name, url=meta['url'], raw_path=str(path), clean_path=str(clean_path),
                raw_bytes=len(raw), clean_bytes=len(body.encode('utf-8')), raw_tokens=counter.count(normalized),
                tokens=tokens, length_status=length_status(tokens),
                checks=dict(http_200=meta['status'] == 200,
                            transfer_length_matches=meta['content_length'] is None or meta['content_length'] == len(raw),
                            native_whole_file=True, terminal_newline=normalized.endswith('\n'),
                            line_count_preserved=len(normalized.splitlines()) == len(body.splitlines()),
                            readback_equal=clean_path.read_text(encoding='utf-8') == body),
                first_nonempty_line_number=next(i for i, line in enumerate(body.splitlines(), 1) if line.strip()),
                last_nonempty_line_number=max(i for i, line in enumerate(body.splitlines(), 1) if line.strip()),
                line_count=len(body.splitlines()), directives=[dict(kind=kind, target=target) for kind, target in directives],
                references=len(re.findall(r':(?:ref|doc|class|func|meth|mod):', normalized)),
                example_blocks=len(re.findall(r'^\s*\.\.\s+(?:code-block|doctest|testcode)::', normalized, re.M)),
                risks=['Native source chapter, not an entire standard-library manual; cross references and examples require depth review',
                       'External include/image/toctree dependencies remain unresolved when listed',
                       'Rolling upstream branch is source provenance; another revision is not a new sample'],
                cleaning=cleaning, rights_url='https://docs.python.org/3/license.html',
                rights_status='Not accepted; documentation and code-example licence obligations require review')


def probe_python(directory, counter, offline=False):
    directory.mkdir(parents=True, exist_ok=True)
    traffic = Counter(requests=0, body_bytes=0)
    raw, meta = fetch(INDEX_URL, directory / 'index.html', traffic, offline)
    parser = LibraryIndex()
    parser.feed(raw.decode('utf-8'))
    inventory = parser.result()
    records = []
    for name in SAMPLES:
        url = f'https://raw.githubusercontent.com/python/cpython/{inventory["upstream_branch"]}/Doc/library/{name}.rst'
        path = directory / (name + '.rst')
        try:
            if name not in inventory['page_keys']:
                raise ValueError('Sample not linked from official library directory')
            data, response = fetch(url, path, traffic, offline)
            records.append(inspect_manual(data, response, path, counter))
        except (OSError, ValueError) as error:
            records.append(dict(native_key='Doc/library/' + name + '.rst', url=url,
                                status='failed', reason=f'{type(error).__name__}: {error}'))
    good = [record for record in records if 'tokens' in record]
    report = dict(index_url=INDEX_URL, directory=inventory, sample_method='Purposive long-reference chapters plus constants/intro short controls; no yield extrapolation',
                  records=records, traffic_this_run=dict(traffic), samples_cleaned=len(good),
                  length_pass=sum(record['tokens'] >= 32768 for record in good),
                  boundary=sum(32000 <= record['tokens'] < 32768 for record in good),
                  total_tokens=sum(record['tokens'] for record in good),
                  human_review_accepted=0, delivered=0,
                  limitation='Native-file byte/length and structural clues only; whole-file transport does not resolve cross-reference completeness, prohibited content, rights or global similarity.')
    report['observed_at'] = datetime.now(timezone.utc).isoformat()
    write_json(directory / 'summary.json', report)
    with (directory / 'runs.jsonl').open('a', encoding='utf-8') as stream:
        stream.write(json.dumps(report, ensure_ascii=False) + '\n')
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--work', type=Path, default=ROOT / 'work/scale/catalogs')
    parser.add_argument('--python', action='store_true', help='Probe official library directory and twelve native files')
    parser.add_argument('--offline', action='store_true')
    parser.add_argument('--tokenizer', type=Path, default=ROOT / 'work/models/qwen2.5.json')
    args = parser.parse_args(argv)
    reports = {}
    for name, file, analyzer in [('rfc', 'rfc-index.xml', rfc_catalog), ('debian', 'Sources.xz', debian_catalog)]:
        report, _ = analyzer(args.work / file)
        reports[name] = report
    if args.python:
        reports['python'] = probe_python(args.work / 'python', CounterTokens(args.tokenizer), args.offline)
    write_json(args.work / 'summary.json', reports)
    print(json.dumps({name: {key: value for key, value in report.items() if key not in ('records', 'directory')} for name, report in reports.items()}, ensure_ascii=False, indent=2))
    return int(any(record.get('status') == 'failed' for record in reports.get('python', {}).get('records', [])))


if __name__ == '__main__':
    sys.exit(main())
