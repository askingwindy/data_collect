"""Inventory named upstream release archives and draw project/byte strata.

Only archive directory metadata is retained. No member is extracted, executed,
or requested as a standalone source file. The resulting manifest is discovery
evidence, not a count of accepted long documents.
"""
import argparse
from collections import Counter
import csv
from datetime import datetime, timezone
import json
from pathlib import Path, PurePosixPath
import random
import sys
import tarfile
from urllib.parse import quote
from urllib.request import Request, urlopen

if __package__ in (None, ''):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datacollect.pipeline import FIELDS, manifest

SEED = 20261216
MAX_FILE_BYTES = 2_000_000
MAX_ARCHIVE_BYTES = 128 * 1024 * 1024
BANDS = ('128000+', '64000-127999', '32000-63999', '1-31999')
PROJECTS = [
    dict(project='python/cpython', tag='v3.12.8', rights='LICENSE',
         roots=['Python/', 'Objects/', 'Modules/', 'Lib/'], suffixes=['.c', '.h', '.py'],
         exclude=['Modules/expat/', 'Modules/_decimal/libmpdec/', 'Modules/_hacl/',
                  'Lib/ensurepip/_bundled/'], domain='Programming Language Runtime',
         languages={'.c': 'C', '.h': 'C', '.py': 'Python'}),
    dict(project='postgres/postgres', tag='REL_17_2', rights='COPYRIGHT',
         roots=['src/'], suffixes=['.c', '.h'], exclude=['src/test/', 'src/timezone/'],
         domain='Relational Database', languages={'.c': 'C', '.h': 'C'}),
    dict(project='redis/redis', tag='7.2.4', rights='COPYING',
         roots=['src/'], suffixes=['.c', '.h'], exclude=[], domain='Distributed Data Store',
         languages={'.c': 'C', '.h': 'C'}),
    dict(project='microsoft/TypeScript', tag='v5.7.2', rights='LICENSE.txt',
         roots=['src/'], suffixes=['.ts'], exclude=[], domain='Compiler',
         languages={'.ts': 'TypeScript'}),
    dict(project='django/django', tag='5.1.4', rights='LICENSE',
         roots=['django/'], suffixes=['.py'], exclude=[], domain='Web Framework',
         languages={'.py': 'Python'}),
    dict(project='golang/go', tag='go1.23.4', rights='LICENSE',
         roots=['src/'], suffixes=['.go'], exclude=['src/vendor/', 'src/cmd/vendor/'],
         domain='Programming Language Toolchain', languages={'.go': 'Go'}),
]


def band(size):
    if size <= 0:
        raise ValueError('A source object must have positive bytes')
    if size >= 128000:
        return BANDS[0]
    if size >= 64000:
        return BANDS[1]
    if size >= 32000:
        return BANDS[2]
    return BANDS[3]


def exclusion(spec, entry):
    """Scope before sampling, without making a content quality decision."""
    path = entry['native_key']
    if entry['kind'] != 'file':
        return 'not_regular_file'
    if not any(path.startswith(root) for root in spec['roots']):
        return 'outside_declared_source_roots'
    if any(path.startswith(root) for root in spec['exclude']):
        return 'declared_external_or_out_of_scope_subtree'
    if 'testdata' in PurePosixPath(path).parts:
        return 'test_input_data_directory'
    if PurePosixPath(path).suffix not in spec['suffixes']:
        return 'outside_declared_source_suffixes'
    if entry['bytes'] <= 0:
        return 'empty_file'
    if entry['bytes'] > MAX_FILE_BYTES:
        return 'over_declared_single_file_limit'
    return ''


class CountedResponse:
    def __init__(self, response):
        self.response = response
        self.bytes = 0

    def read(self, size=-1):
        data = self.response.read(size)
        self.bytes += len(data)
        if self.bytes > MAX_ARCHIVE_BYTES:
            raise ValueError('Archive exceeds the declared inventory traffic limit')
        return data


def list_archive(stream):
    entries = []
    roots = set()
    with tarfile.open(fileobj=stream, mode='r|gz') as archive:
        for member in archive:
            parts = PurePosixPath(member.name).parts
            if not parts or member.name.startswith('/') or '..' in parts:
                raise ValueError('Invalid original archive path')
            roots.add(parts[0])
            if len(parts) == 1:
                continue
            kind = 'file' if member.isfile() else 'directory' if member.isdir() else 'other'
            entries.append(dict(native_key='/'.join(parts[1:]), bytes=member.size, kind=kind))
    if len(roots) != 1:
        raise ValueError('Expected one original project archive root')
    if len({e['native_key'] for e in entries}) != len(entries):
        raise ValueError('Ambiguous duplicate archive paths')
    return sorted(entries, key=lambda e: e['native_key'])


def inventory(spec, cache):
    url = f"https://codeload.github.com/{spec['project']}/tar.gz/refs/tags/{quote(spec['tag'], safe='')}"
    if cache.exists():
        result = json.loads(cache.read_text(encoding='utf-8'))
        if result['project'] != spec['project'] or result['tag'] != spec['tag'] or result['archive_url'] != url:
            raise ValueError('Cache belongs to a different upstream release; preserve and review it')
        return result, 0, 0
    request = Request(url, headers={'User-Agent': 'DataCollect-source-inventory', 'Accept-Encoding': 'identity'})
    with urlopen(request, timeout=90) as response:
        counted = CountedResponse(response)
        entries = list_archive(counted)
        # Read the remaining compressed trailer, without retaining archive bytes.
        while counted.read(65536):
            pass
        result = dict(project=spec['project'], tag=spec['tag'], archive_url=url,
                      final_url=response.url, http_status=response.status,
                      observed_at=datetime.now(timezone.utc).isoformat(),
                      archive_response_bytes=counted.bytes, entries=entries)
    cache.parent.mkdir(parents=True, exist_ok=True)
    cache.write_text(json.dumps(result, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    return result, 1, counted.bytes


def sample(entries, seed=SEED, per_layer=8):
    if per_layer <= 0:
        raise ValueError('per_layer must be positive')
    if len({e['native_key'] for e in entries}) != len(entries):
        raise ValueError('Duplicate object paths in sampling population')
    selected, stats = [], []
    for size_band in BANDS:
        population = sorted((e for e in entries if band(e['bytes']) == size_band),
                            key=lambda e: e['native_key'])
        chosen = sorted(random.Random(seed).sample(population, min(per_layer, len(population))),
                        key=lambda e: e['native_key'])
        selected.extend(chosen)
        stats.append(dict(band=size_band, population=len(population),
                          population_bytes=sum(e['bytes'] for e in population),
                          selected=len(chosen), selected_bytes=sum(e['bytes'] for e in chosen)))
    return selected, stats


def write_csv(path, fields, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('w', encoding='utf-8', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=fields, lineterminator='\n')
        writer.writeheader()
        writer.writerows(rows)


def run(output, evidence, seed=SEED, per_layer=8):
    evidence.mkdir(parents=True, exist_ok=True)
    rows, summaries, details, failures = [], [], [], []
    requests = received = 0
    for spec in PROJECTS:
        project = spec['project']
        try:
            result, n, size = inventory(spec, evidence / (project.replace('/', '_') + '.json'))
        except (OSError, ValueError, tarfile.TarError) as exc:
            failures.append(dict(project=project, reason=f'{type(exc).__name__}: {exc}'))
            print(f'{project}: {failures[-1]["reason"]}', flush=True)
            continue
        requests += n
        received += size
        entries = result['entries']
        accepted = [e for e in entries if not exclusion(spec, e)]
        selected, stats = sample(accepted, seed, per_layer)
        paths = {e['native_key'] for e in selected}
        for entry in entries:
            details.append(dict(project=project, **entry, exclusion=exclusion(spec, entry),
                                selected=entry['native_key'] in paths))
        for stat in stats:
            summaries.append(dict(project=project, **stat))
        for entry in selected:
            path, tag = entry['native_key'], quote(spec['tag'], safe='')
            rows.append(dict(channel='GitHub', project=project, kind='code', native_key=path,
                             url=f'https://raw.githubusercontent.com/{project}/{tag}/{quote(path)}',
                             rights_url=f'https://github.com/{project}/blob/{tag}/{spec["rights"]}',
                             domain=spec['domain'], primary_language=spec['languages'][PurePosixPath(path).suffix],
                             type='完整源码', expected_bytes=entry['bytes']))
        print(f'{project}: {len(accepted)} eligible paths; {len(selected)} drawn; archive requests {n}', flush=True)
    if failures:
        # Preserve completed inventory and the active manifest on partial retries.
        evidence = evidence / 'partial'
        output = evidence / output.name
        print(f'Incomplete inventory; separate evidence in {evidence}', flush=True)
    write_csv(output, FIELDS, rows)
    parsed = manifest(output)
    if len(parsed) != len(rows):
        raise ValueError('Manifest readback count differs')
    write_csv(evidence / 'strata.csv', ['project', 'band', 'population', 'population_bytes', 'selected', 'selected_bytes'], summaries)
    write_csv(evidence / 'members.csv', ['project', 'native_key', 'bytes', 'kind', 'exclusion', 'selected'], details)
    report = dict(seed=seed, per_layer=per_layer, max_file_bytes=MAX_FILE_BYTES,
                  max_archive_bytes=MAX_ARCHIVE_BYTES, projects=PROJECTS,
                  inventory_archive_requests_this_run=requests,
                  inventory_archive_bytes_this_run=received,
                  standalone_source_requests=0, manifest_rows=len(rows),
                  manifest_source_bytes=sum(int(r['expected_bytes']) for r in rows),
                  exclusions=dict(Counter(d['exclusion'] for d in details if d['exclusion'])),
                  strata=summaries, failures=failures,
                  limitation='Directory inventory and byte strata only; no tokenizer, quality, rights acceptance or delivery conclusions')
    (evidence / 'summary.json').write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    return report


def evaluate(rows, strata, measurements):
    """Estimate length yield only, preserving every selected failed/unknown draw.

    `possible_population_*` are logical ranges for the unobserved population,
    not confidence intervals. A zero sampled hit is not evidence of zero supply.
    """
    keys = ('channel', 'project', 'kind', 'native_key')
    def business_key(row):
        return tuple(row.get(k, 'code' if k == 'kind' else 'GitHub' if k == 'channel' else None) for k in keys)
    measured = {business_key(r): r for r in measurements}
    if len(measured) != len(measurements):
        raise ValueError('Measurements contain repeated business keys')
    if len({business_key(r) for r in rows}) != len(rows):
        raise ValueError('Repeated source in the sample')
    selected = {}
    for row in rows:
        selected.setdefault((row['project'], band(int(row['expected_bytes']))), []).append(row)
    layers = {(s['project'], s['band']) for s in strata}
    if len(layers) != len(strata) or selected.keys() - layers:
        raise ValueError('Repeated stratum or missing sample stratum')
    output = []
    for stat in strata:
        project, size_band = stat['project'], stat['band']
        N, n = int(stat['population']), int(stat['selected'])
        draws = selected.get((project, size_band), [])
        if n != len(draws) or n > N:
            raise ValueError('Saved stratum counts do not match the selected manifest')
        counts = Counter()
        objects = []
        for row in draws:
            result = measured.get(business_key(row))
            if result is None:
                counts['not_registered'] += 1
                objects.append(dict(native_key=row['native_key'], state='not_registered'))
                continue
            if result.get('expected_bytes') is not None and int(result['expected_bytes']) != int(row['expected_bytes']):
                raise ValueError('Measurement belongs to different original bytes')
            if result.get('url') is not None and result['url'] != row['url']:
                raise ValueError('Measurement belongs to a different upstream reference')
            status = result.get('status', 'unknown')
            tokens = result.get('recomputed_tokens', result.get('token_count'))
            usable = tokens is not None and status not in ('failed', 'interrupted', 'queued', 'working')
            if result.get('errors') or result.get('checks_passed') is False:
                usable = False
            if status in ('failed', 'interrupted'):
                counts['failed_or_interrupted'] += 1
            if usable:
                state = 'length_pass' if int(tokens) >= 32768 else 'token_boundary' if int(tokens) >= 32000 else 'below_length'
            else:
                state = 'unresolved'
            counts[state] += 1
            objects.append(dict(native_key=row['native_key'], item_id=result.get('item_id'),
                                status=status, state=state, token_count=tokens))
        k = counts['length_pass']
        unknown = counts['unresolved'] + counts['not_registered']
        known_below = counts['below_length'] + counts['token_boundary']
        lower = N * k / n if n else 0.0
        upper = N * (k + unknown) / n if n else float(N)
        output.append(dict(project=project, band=size_band, population=N, selected=n,
                           length_pass=k, below_length=counts['below_length'], token_boundary=counts['token_boundary'],
                           failed_or_interrupted=counts['failed_or_interrupted'],
                           unresolved=unknown, not_registered=counts['not_registered'], measured=n-unknown,
                           estimated_length_count=lower if unknown == 0 and (n or not N) else None,
                           weighted_observed_length_count=lower, weighted_with_unknown_upper=upper,
                           possible_population_lower=k, possible_population_upper=N-known_below,
                           measured_population_fraction=(n-unknown)/N if N else None,
                           objects=objects))

    def totals(groups):
        total_N = sum(g['population'] for g in groups)
        estimate = (sum(g['estimated_length_count'] for g in groups)
                    if all(g['estimated_length_count'] is not None for g in groups) else None)
        return dict(population=total_N, selected=sum(g['selected'] for g in groups),
                    measured=sum(g['measured'] for g in groups),
                    length_pass_observed=sum(g['length_pass'] for g in groups),
                    failed_or_interrupted=sum(g['failed_or_interrupted'] for g in groups),
                    unresolved=sum(g['unresolved'] for g in groups),
                    estimated_length_count=estimate,
                    estimated_length_fraction=estimate/total_N if estimate is not None and total_N else None,
                    weighted_observed_length_count=sum(g['weighted_observed_length_count'] for g in groups),
                    weighted_with_unknown_upper=sum(g['weighted_with_unknown_upper'] for g in groups),
                    possible_population_lower=sum(g['possible_population_lower'] for g in groups),
                    possible_population_upper=sum(g['possible_population_upper'] for g in groups),
                    measured_population_fraction=sum(g['measured'] for g in groups)/total_N if total_N else None)
    return dict(generated_at=datetime.now(timezone.utc).isoformat(),
                method='Project x original-byte strata; sum(N*k/n), denominator includes every selected failure and unknown. Length threshold 32768 final tokens.',
                limitations='Length only, not quality or accepted supply. Estimated count is null while selected outcomes remain unknown. Weighted observed count is the known contribution, not an accepted estimate. Possible-population bounds are logical ranges, not confidence intervals; unsampled objects may differ, including when sampled hits are zero.',
                strata=output, by_project={p: totals([g for g in output if g['project'] == p]) for p in sorted({g['project'] for g in output})},
                overall=totals(output))


def read_measurements(results):
    if results:
        report = json.loads(results.read_text(encoding='utf-8'))
        return report if isinstance(report, list) else report['objects']
    from datacollect.store import Store
    store = Store()
    try:
        store.query('START TRANSACTION READ ONLY')
        return store.items()
    finally:
        store.conn.rollback()
        store.close()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, default=Path('examples/stratified.csv'))
    parser.add_argument('--evidence', type=Path, default=Path('work/validation/inventory'))
    parser.add_argument('--seed', type=int, default=SEED)
    parser.add_argument('--per-layer', type=int, default=8)
    parser.add_argument('--evaluate', action='store_true', help='Read saved inventory and measured JSON or read-only trial database; no inventory traffic')
    parser.add_argument('--results', type=Path, help='Measured JSON list or audit_survey JSON with objects; default reads trial database')
    parser.add_argument('--evaluation-output', type=Path, default=Path('work/validation/inventory/evaluation.json'))
    args = parser.parse_args(argv)
    if args.evaluate:
        with (args.evidence / 'strata.csv').open(encoding='utf-8', newline='') as stream:
            strata = list(csv.DictReader(stream))
        report = evaluate(manifest(args.output), strata, read_measurements(args.results))
        args.evaluation_output.parent.mkdir(parents=True, exist_ok=True)
        args.evaluation_output.write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
        print(json.dumps(report['overall'], ensure_ascii=False, indent=2))
        return 0
    report = run(args.output, args.evidence, args.seed, args.per_layer)
    print(json.dumps({k: v for k, v in report.items() if k not in ('projects', 'strata')}, ensure_ascii=False, indent=2))
    return int(bool(report['failures']))


if __name__ == '__main__':
    sys.exit(main())
