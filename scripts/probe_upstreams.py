#!/usr/bin/env python3
"""Bounded original-release source inventory and native-file feasibility probe.

No database or delivery writes. Release identifiers remain upstream provenance;
local project names and sequential sample locations stay fixed.
"""
import argparse
from collections import Counter
import csv
from datetime import datetime, timezone
from io import BytesIO
import json
from pathlib import Path, PurePosixPath
import re
import sys
import tarfile
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from datacollect.text import CounterTokens, clean, length_status

MAX_FILE = 2 * 1024 * 1024
MAX_TOTAL = 180 * 1024 * 1024
LANGUAGES = {'.c': 'C', '.h': 'C', '.cc': 'C++', '.cpp': 'C++', '.el': 'Emacs Lisp',
             '.java': 'Java', '.py': 'Python', '.go': 'Go', '.rs': 'Rust',
             '.scala': 'Scala', '.s': 'Assembly', '.S': 'Assembly', '.l': 'Lex', '.y': 'Yacc'}
BANDS = [('under_32KiB', 32768), ('32_to_96KiB', 98304), ('96_to_256KiB', 262144),
         ('256KiB_to_1MiB', 1048576), ('1_to_2MiB', MAX_FILE), ('above_2MiB', float('inf'))]
GENERATED = re.compile(r'automatically generated|generated (?:by|from)|do not edit|machine generated', re.I)
EXTERNAL = re.compile(r'(^|/)(?:third[-_]?party|vendor|vendored|external|gnulib|bundled|gtest|googletest)(/|$)', re.I)
TEST = re.compile(r'(^|/)(?:tests?|testing|testsuite|src/test)(/|$)|(?:^|/)Test[^/]*\.java$', re.I)
LICENSE_NAMES = {'COPYING', 'COPYING.LIB', 'COPYING.LESSER', 'LICENSE', 'LICENSE.txt', 'NOTICE', 'COPYRIGHT'}
PREFERRED = {
    'glibc': ['malloc/malloc.c', 'elf/dl-load.c', 'posix/regexec.c'],
    'emacs': ['src/keyboard.c', 'src/eval.c', 'lisp/progmodes/cc-engine.el', 'lisp/org/org.el'],
    'hadoop': ['FSNamesystem.java', 'MapTask.java', 'CapacityScheduler.java'],
}


def size_band(size):
    for name, limit in BANDS:
        if size < limit or (limit == MAX_FILE and size == MAX_FILE):
            return name
    raise ValueError('negative or unclassified size')


def source_info(name, head=b''):
    language = LANGUAGES.get(PurePosixPath(name).suffix)
    return {'language': language or '', 'source_candidate': bool(language),
            'generated_hint': bool(GENERATED.search(head.decode('utf-8', errors='replace'))),
            'external_path_hint': bool(EXTERNAL.search(name)),
            'test_path_hint': bool(TEST.search(name))}


def candidates_to_sample(candidates, project):
    """Two byte-ranked examples per fixed stratum plus known implementation paths.

    This is purposive coverage, not a random yield estimate. Source candidates
    exclude no generated/external/test content: these are recorded for review.
    """
    selected = []
    for band, _ in BANDS[:-1]:
        group = sorted((c for c in candidates if c['band'] == band),
                       key=lambda c: (-c['size'], c['path']))
        if group:
            selected.append(group[0])
            second = next((c for c in group[1:] if c['language'] != group[0]['language']), None)
            if second is None and len(group) > 1:
                second = group[1]
            if second:
                selected.append(second)
    for suffix in PREFERRED.get(project, []):
        matches = [c for c in candidates if c['path'].endswith('/' + suffix)]
        if matches:
            selected.append(sorted(matches, key=lambda c: c['path'])[0])
    unique = []
    for item in selected:
        if item['path'] not in {c['path'] for c in unique}:
            unique.append(item)
    return unique


def write_json(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')


def inventory_archive(data, project, directory):
    """Keep only a bounded candidate pool in memory, never extract a whole tree."""
    inventory, pool, licenses = [], [], []
    with tarfile.open(fileobj=BytesIO(data), mode='r|*') as archive:
        for member in archive:
            if not member.isfile():
                continue
            name = member.name
            info = source_info(name)
            row = {'path': name, 'size': member.size, 'band': size_band(member.size), **info}
            if member.size <= MAX_FILE and (info['source_candidate'] or PurePosixPath(name).name in LICENSE_NAMES):
                raw = archive.extractfile(member).read()
                if len(raw) != member.size:
                    raise ValueError('archive member byte count mismatch')
                row.update(source_info(name, raw[:8192]))
                if info['source_candidate']:
                    pool.append({**row, 'raw': raw})
                    # Preserve current purposive choices only, including preferred modules.
                    pool = candidates_to_sample(pool, project)
                if PurePosixPath(name).name in LICENSE_NAMES:
                    licenses.append({'path': name, 'bytes': len(raw)})
                    out = directory / 'rights' / str(len(licenses))
                    out.mkdir(parents=True, exist_ok=True)
                    (out / 'original.txt').write_bytes(raw)
                    write_json(out / 'source.json', {'archive_path': name, 'bytes': len(raw), 'status': 'licence clue only; not rights acceptance'})
            inventory.append(row)
    fields = ['path', 'size', 'band', 'language', 'source_candidate', 'generated_hint', 'external_path_hint', 'test_path_hint']
    with (directory / 'inventory.csv').open('w', newline='', encoding='utf-8') as stream:
        writer = csv.DictWriter(stream, fields)
        writer.writeheader()
        writer.writerows(inventory)
    return inventory, candidates_to_sample(pool, project), licenses


def analyze(data, entry, directory, counter):
    inventory, chosen, licenses = inventory_archive(data, entry['project'], directory)
    samples = []
    for number, candidate in enumerate(chosen, 1):
        sample_dir = directory / 'samples' / str(number)
        sample_dir.mkdir(parents=True, exist_ok=True)
        (sample_dir / 'raw.txt').write_bytes(candidate['raw'])
        result = {k: v for k, v in candidate.items() if k != 'raw'}
        result.update(project=entry['project'], source_url=entry['url'], domain=entry['domain'],
                      raw_path=str((sample_dir / 'raw.txt').relative_to(ROOT)),
                      native_unit='one complete original archive member',
                      complete_member_bytes=len(candidate['raw']) == candidate['size'],
                      rights_status='pending; project and member clues do not establish permission')
        try:
            text, cleaning = clean(candidate['raw'])
            (sample_dir / 'body.clean.txt').write_text(text, encoding='utf-8')
            tokens = counter.count(text)
            result.update(clean_path=str((sample_dir / 'body.clean.txt').relative_to(ROOT)),
                          clean_bytes=len(text.encode('utf-8')), tokens=tokens,
                          length_status=length_status(tokens), cleaning=cleaning,
                          line_count=len(text.splitlines()))
        except (UnicodeError, ValueError) as error:
            result.update(clean_error=type(error).__name__, length_status='not_counted')
        write_json(sample_dir / 'evidence.json', result)
        samples.append(result)
    sources = [row for row in inventory if row['source_candidate']]
    stats = dict(entry, regular_files=len(inventory), regular_bytes=sum(c['size'] for c in inventory),
                 source_candidates=len(sources), source_bytes=sum(c['size'] for c in sources),
                 source_candidates_within_limit=sum(c['size'] <= MAX_FILE for c in sources),
                 source_bands=dict(Counter(c['band'] for c in sources)),
                 comparison_byte_bands={
                     'under_64000': sum(c['size'] < 64000 for c in sources),
                     '64000_to_127999': sum(64000 <= c['size'] < 128000 for c in sources),
                     '128000_to_2000000': sum(128000 <= c['size'] <= 2000000 for c in sources),
                     'above_2000000': sum(c['size'] > 2000000 for c in sources)},
                 source_languages=dict(Counter(c['language'] for c in sources)),
                 generated_hint_count=sum(c['generated_hint'] for c in sources),
                 external_path_hint_count=sum(c['external_path_hint'] for c in sources),
                 test_path_hint_count=sum(c['test_path_hint'] for c in sources),
                 licenses=licenses, samples=samples,
                 sample_method='Two largest files per fixed byte band, prefer a second language, plus named core modules; nonrandom, not a population acceptance estimate',
                 limitation='Inventory flags are filename/header clues; no full quality, rights, forbidden-content, global duplicate or delivery acceptance')
    write_json(directory / 'report.json', stats)
    return stats


def download(entry, remaining, directory):
    record = {'url': entry['url'], 'attempted_at': datetime.now(timezone.utc).isoformat(),
              'method': 'GET', 'request_count': 1, 'received_body_bytes': 0}
    body = BytesIO()
    try:
        request = Request(entry['url'], headers={'User-Agent': 'DataCollect original source feasibility research'})
        with urlopen(request, timeout=60) as response:
            record.update(status=response.status, final_url=response.geturl(),
                          content_length=response.headers.get('Content-Length'),
                          content_type=response.headers.get('Content-Type'))
            while True:
                chunk = response.read(min(1024 * 1024, remaining - body.tell() + 1))
                if not chunk:
                    break
                body.write(chunk)
                record['received_body_bytes'] = body.tell()
                if body.tell() > remaining:
                    raise ValueError('compressed traffic budget exceeded')
        if record['content_length'] and int(record['content_length']) != body.tell():
            raise ValueError('incomplete response')
        record['complete_response'] = True
        return body.getvalue(), record
    except Exception as error:
        record['error'] = type(error).__name__
        return None, record
    finally:
        write_json(directory / 'request.json', record)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--manifest', type=Path, default=ROOT / 'examples/upstreams.csv')
    parser.add_argument('--output', type=Path, default=ROOT / 'work/scale/upstreams')
    parser.add_argument('--tokenizer', type=Path, default=ROOT / 'work/models/qwen2.5.json')
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    counter = CounterTokens(args.tokenizer)
    with args.manifest.open() as stream:
        entries = list(csv.DictReader(stream))
    reports, requests = [], []
    for entry in entries:
        directory = args.output / entry['project']
        directory.mkdir(parents=True, exist_ok=True)
        if (directory / 'report.json').exists():
            report = json.loads((directory / 'report.json').read_text())
            if report.get('url') != entry['url'] or report.get('project') != entry['project']:
                print('Source changed; retaining previous evidence:', entry['project'], file=sys.stderr)
                continue
            reports.append(report)
            requests.append(json.loads((directory / 'request.json').read_text()))
            continue
        if (directory / 'request.json').exists():
            # Preserve a failed attempt instead of silently repeating/overwriting it.
            requests.append(json.loads((directory / 'request.json').read_text()))
            continue
        data, record = download(entry, MAX_TOTAL - sum(r['received_body_bytes'] for r in requests), directory)
        requests.append(record)
        if data is None:
            continue
        try:
            report = analyze(data, entry, directory, counter)
            reports.append(report)
            print(entry['project'], report['source_candidates'], 'source candidates;', len(report['samples']), 'samples', flush=True)
        except Exception as error:
            write_json(directory / 'error.json', {'error': type(error).__name__})
        del data
    summary = {'time': datetime.now(timezone.utc).isoformat(), 'tokenizer': str(args.tokenizer),
               'requests': requests, 'reports': reports, 'accepted_delivery_samples': 0,
               'status': 'read-only feasibility evidence, no task registration or rights judgment'}
    write_json(args.output / 'summary.json', summary)
    return int(len(reports) != len(entries) or any(
        'tokens' not in row for report in reports for row in report['samples']))


if __name__ == '__main__':
    sys.exit(main())
