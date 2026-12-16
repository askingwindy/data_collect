#!/usr/bin/env python3
"""Bounded codeload core-source feasibility evidence; never executes source."""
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
OUT = ROOT / 'work/scale/priority'
BUDGET = 160000000
LIMIT = 2000000
SOURCES = [('kubernetes', 'https://codeload.github.com/kubernetes/kubernetes/tar.gz/refs/tags/v1.32.0'),
 ('pytorch', 'https://codeload.github.com/pytorch/pytorch/tar.gz/refs/tags/v2.5.1')]
FALLBACK = ('tensorflow', 'https://codeload.github.com/tensorflow/tensorflow/tar.gz/refs/tags/v2.18.0')
EXTENSIONS = {'.go': 'Go',
 '.c': 'C',
 '.h': 'C/C++ header',
 '.cc': 'C++',
 '.cpp': 'C++',
 '.cu': 'CUDA',
 '.cuh': 'CUDA header',
 '.py': 'Python',
 '.rs': 'Rust',
 '.S': 'Assembly',
 '.s': 'Assembly'}
CORE = {'kubernetes': ('pkg/', 'staging/src/k8s.io/', 'cmd/'),
 'pytorch': ('aten/src/ATen/', 'torch/csrc/', 'c10/', 'torch/'),
 'tensorflow': ('tensorflow/core/', 'tensorflow/compiler/', 'tensorflow/python/')}
EXCLUDED = re.compile('(^|/)(?:vendor|third_party|third-party|testdata|external|node_modules|examples?|docs?|benchmarks?|tools)(/|$)', re.I)
TEST = re.compile('(^|/)(?:tests?|testing|test|testutil|testutils)(/|$)|(?:^|/)(?:test_[^/]+|[^/]+_test|[^/]+_tests)\\.[^/]+$', re.I)
GENERATED = re.compile('code generated.*do not edit|automatically generated|generated (?:by|from)|do not edit|machine generated', re.I)
DECLARATION = re.compile('(?:^|/)(?:types|types_alias|types_generated)\\.go$|(^|/)(?:generated(?:_.*)?|[^/]*\\.pb)\\.[^/]+$|(^|/)(?:Declarations|[^/]*_declarations)\\.', re.I)
PREFERRED = {'kubernetes': ['pkg/controller/deployment/sync.go',
                'pkg/kubelet/kubelet.go',
                'pkg/scheduler/schedule_one.go',
                'pkg/controller/statefulset/stateful_set_control.go',
                'staging/src/k8s.io/apiserver/pkg/server/genericapiserver.go',
                'staging/src/k8s.io/api/core/v1/types.go',
                'staging/src/k8s.io/api/core/v1/generated.pb.go'],
 'pytorch': ['torch/csrc/autograd/engine.cpp',
             'aten/src/ATen/native/LinearAlgebra.cpp',
             'aten/src/ATen/native/cuda/Reduce.cuh',
             'torch/_tensor.py',
             'torch/nn/modules/module.py',
             'aten/src/ATen/native/cuda/Normalization.cuh',
             'torch/csrc/jit/runtime/interpreter.cpp'],
 'tensorflow': ['tensorflow/core/common_runtime/executor.cc',
                'tensorflow/core/framework/op_def_builder.cc',
                'tensorflow/python/framework/ops.py']}


def write_json(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + '\n')


def band(size):
    if size < 64000:
        return 'under_64000'
    if size < 128000:
        return '64000_to_127999'
    if size <= LIMIT:
        return '128000_to_2000000'
    return 'above_2000000'


def flags(project, path, head=b''):
    ext = PurePosixPath(path).suffix
    source = ext in EXTENSIONS
    excluded = bool(EXCLUDED.search(path))
    scoped = source and any((path.startswith(p) for p in CORE[project])) and (not excluded)
    test = bool(TEST.search(path))
    return dict(language=EXTENSIONS.get(ext, ''), source_candidate=source, excluded_path=excluded, scoped_core=scoped, implementation_scope=scoped and (not test), test_path=test, header=ext in {'.h', '.cuh'}, generated_hint=bool(GENERATED.search(head.decode('utf-8', errors='replace'))), declaration_path_hint=bool(DECLARATION.search(path)), generated_path_hint=bool(re.search('(^|/)generated/|(^|/)zz_generated\\.|(^|/)generated[^/]*\\.', path)), content_role_path_hint={'torch/_torch_docs.py': 'documentation_strings', 'torch/_tensor_docs.py': 'documentation_strings', 'torch/sparse/_triton_ops_meta.py': 'precomputed_parameters', 'torch/utils/hipify/cuda_to_hip_mappings.py': 'identifier_mapping'}.get(path, 'implementation_candidate'))


def choose(pool, project):
    chosen = []
    for label in ['under_64000', '64000_to_127999', '128000_to_2000000']:
        group = sorted((x for x in pool if x['band'] == label and x['implementation_scope'] and (not x['generated_hint']) and (not x['header']) and (not x['declaration_path_hint']) and (not x['generated_path_hint']) and (x['content_role_path_hint'] == 'implementation_candidate')), key=lambda x: (-x['size'], x['path']))
        if group:
            chosen.append(group[0])
            other = next((x for x in group[1:] if x['language'] != group[0]['language']), None)
            if other is None and len(group) > 1:
                other = group[1]
            if other:
                chosen.append(other)
    for kind in ['test_path', 'header', 'generated_hint', 'declaration_path_hint']:
        group = sorted((x for x in pool if x['scoped_core'] and x[kind] and (kind != 'declaration_path_hint' or not (x['generated_hint'] or x['generated_path_hint']))), key=lambda x: (-x['size'], x['path']))
        if group:
            chosen.append(group[0])
    for path in PREFERRED[project]:
        chosen.extend((x for x in pool if x['path'] == path))
    unique = []
    for item in chosen:
        if item['path'] not in {x['path'] for x in unique}:
            unique.append(item)
    return unique


def fetch(project, url, remaining, output=OUT):
    directory = output / project
    directory.mkdir(parents=True, exist_ok=True)
    record = {'project': project, 'url': url, 'method': 'GET', 'attempted_at': datetime.now(timezone.utc).isoformat(), 'received_body_bytes': 0, 'request_count': 1}
    body = BytesIO()
    try:
        with urlopen(Request(url, headers={'User-Agent': 'DataCollect original project feasibility research'}), timeout=90) as response:
            record.update(status=response.status, final_url=response.geturl(), content_type=response.headers.get('Content-Type'), content_length=response.headers.get('Content-Length'))
            while True:
                chunk = response.read(min(1024 * 1024, remaining - body.tell()))
                if not chunk:
                    break
                body.write(chunk)
                record['received_body_bytes'] = body.tell()
                if body.tell() >= remaining:
                    raise ValueError('compressed traffic budget exhausted')
        if record['content_length'] and int(record['content_length']) != body.tell():
            raise ValueError('incomplete transfer')
        record['complete_response'] = True
        return (body.getvalue(), record)
    except Exception as error:
        record['error'] = type(error).__name__
        return (None, record)
    finally:
        write_json(directory / 'request.json', record)


def analyze(project, url, data, counter, output=OUT):
    directory = output / project
    directory.mkdir(parents=True, exist_ok=True)
    inventory = []
    pool = []
    rights = []
    with tarfile.open(fileobj=BytesIO(data), mode='r|*') as archive:
        for member in archive:
            if not member.isfile():
                continue
            path = member.name.partition('/')[2]
            row = dict(path=path, archive_path=member.name, size=member.size, band=band(member.size), **flags(project, path))
            row['header_inspected'] = False
            native_name = PurePosixPath(path).name
            rights_candidate = native_name in {'LICENSE', 'LICENSE.txt', 'COPYING', 'NOTICE', 'NOTICE.txt'} and path.count('/') < 2
            if member.size <= LIMIT and (row['scoped_core'] or rights_candidate):
                raw = archive.extractfile(member).read()
                if len(raw) != member.size:
                    raise ValueError('incomplete archive member')
                row.update(flags(project, path, raw[:8192]), header_inspected=True)
                if row['scoped_core']:
                    pool.append(dict(row, raw=raw))
                    pool = choose(pool, project)
                if rights_candidate:
                    out = directory / 'rights' / str(len(rights) + 1)
                    out.mkdir(parents=True, exist_ok=True)
                    (out / 'original.txt').write_bytes(raw)
                    write_json(out / 'evidence.json', dict(path=path, bytes=len(raw), status='clue only; pending rights review'))
                    rights.append(dict(path=path, bytes=len(raw)))
            inventory.append(row)
    fields = list(inventory[0])
    with (directory / 'inventory.csv').open('w', newline='') as stream:
        writer = csv.DictWriter(stream, fields)
        writer.writeheader()
        writer.writerows(inventory)
    samples = []
    for number, item in enumerate(choose(pool, project), 1):
        sample_dir = directory / 'samples' / str(number)
        sample_dir.mkdir(parents=True, exist_ok=True)
        raw = item['raw']
        (sample_dir / 'raw.txt').write_bytes(raw)
        result = {k: v for k, v in item.items() if k != 'raw'}
        result['observed_content_kind'] = content_kind(result)
        result.update(project=project, source_url=url, raw_path=str(display_path(sample_dir / 'raw.txt')), native_unit='one complete original archive member', complete_member_bytes=len(raw) == item['size'], rights_status='pending')
        try:
            text, cleaning = clean(raw)
            (sample_dir / 'body.clean.txt').write_text(text)
            tokens = counter.count(text)
            result.update(clean_path=str(display_path(sample_dir / 'body.clean.txt')), tokens=tokens, length_status=length_status(tokens), clean_bytes=len(text.encode('utf-8')), cleaning=cleaning)
        except (UnicodeError, ValueError) as error:
            result.update(clean_error=type(error).__name__)
        write_json(sample_dir / 'evidence.json', result)
        samples.append(result)
    populations = {}
    for label, predicate in [('all_source', lambda r: r['source_candidate']), ('scoped_core_including_controls', lambda r: r['scoped_core']), ('implementation_scope_before_content_review', lambda r: r['implementation_scope']), ('implementation_without_header_generation_declaration_hints', lambda r: r['implementation_scope'] and (not r['header']) and (not r['generated_hint']) and (not r['declaration_path_hint']) and (not r['generated_path_hint']) and (r['content_role_path_hint'] == 'implementation_candidate'))]:
        members = [r for r in inventory if predicate(r)]
        populations[label] = {'files': len(members), 'bytes': sum((r['size'] for r in members)), 'bands': {b: sum((r['band'] == b for r in members)) for b in ['under_64000', '64000_to_127999', '128000_to_2000000', 'above_2000000']}, 'header_inspected': sum((r['header_inspected'] for r in members))}
    report = dict(project=project, url=url, regular_files=len(inventory), populations=populations, rights=rights, samples=samples, accepted_delivery_samples=0, scope=CORE[project], excluded_pattern=EXCLUDED.pattern, limitation='Source-path scope and first8KiB hints only; implementation category is a review candidate, not acceptance. No global duplicate, prohibited-content, privacy completeness, rights, depth or delivery decision.')
    write_json(directory / 'report.json', report)
    return report



def display_path(path):
    try:
        return str(path.relative_to(ROOT))
    except ValueError:
        return str(path.resolve())



def content_kind(item):
    if item['test_path']:
        return 'test'
    if item['generated_hint'] or item['generated_path_hint']:
        return 'generated'
    if item['declaration_path_hint']:
        return 'type_declarations'
    if item['content_role_path_hint'] != 'implementation_candidate':
        return item['content_role_path_hint']
    if item['header']:
        if item['path'].endswith('/Math.h'):
            return 'implementation_in_header_with_numeric_coefficients'
        return 'implementation_in_header'
    return 'implementation_candidate'



def cached_result(project, url, directory):
    """A prior report cannot promote a failed/incomplete transfer to success."""
    request_path = directory / 'request.json'
    report_path = directory / 'report.json'
    if not request_path.exists():
        return None, None, {'project': project, 'stage': 'cache', 'reason': 'not_downloaded'}
    try:
        request = json.loads(request_path.read_text())
    except (ValueError, OSError) as error:
        return None, None, {'project': project, 'stage': 'cache', 'reason': type(error).__name__}
    if (request.get('url') != url or request.get('status') != 200
            or request.get('error') or not request.get('complete_response')):
        return request, None, {'project': project, 'stage': 'fetch',
                               'reason': request.get('error', 'incomplete_or_mismatched_request')}
    if not report_path.exists():
        error_path = directory / 'processing_error.json'
        reason = 'no_completed_report'
        if error_path.exists():
            reason = json.loads(error_path.read_text()).get('error', reason)
        return request, None, {'project': project, 'stage': 'processing', 'reason': reason}
    try:
        report = json.loads(report_path.read_text())
    except (ValueError, OSError) as error:
        return request, None, {'project': project, 'stage': 'processing', 'reason': type(error).__name__}
    if report.get('project') != project or report.get('url') != url or 'populations' not in report:
        return request, None, {'project': project, 'stage': 'cache', 'reason': 'report_source_mismatch'}
    return request, report, None



def run(output=OUT, tokenizer=ROOT / 'work/models/qwen2.5.json',
        sources=None, allow_download=False):
    """Replay retained evidence by default; never silently repeat prior attempts.

    Successful reports and failed projects stay separate. Original per-project
    requests retain historical traffic; this run reports zero for cache reuse.
    """
    output = Path(output)
    output.mkdir(parents=True, exist_ok=True)
    reports, requests, failures = [], [], []
    requests_this_run = 0
    received_this_run = 0
    queue = list(SOURCES if sources is None else sources)
    fallback_added = False
    counter = None
    for project, url in queue:
        directory = output / project
        request, report, failure = cached_result(project, url, directory)
        missing = not (directory / 'request.json').exists()
        historical_bytes = sum(r.get('received_body_bytes', 0) for r in requests)
        if missing and allow_download and historical_bytes < BUDGET:
            data, request = fetch(project, url, BUDGET - historical_bytes, output)
            requests_this_run += request.get('request_count', 0)
            received_this_run += request.get('received_body_bytes', 0)
            if data is not None:
                try:
                    if counter is None:
                        counter = CounterTokens(tokenizer)
                    report = analyze(project, url, data, counter, output)
                    failure = None
                except Exception as error:
                    failure = {'project': project, 'stage': 'processing',
                               'reason': type(error).__name__}
                    write_json(directory / 'processing_error.json', failure)
                del data
            else:
                failure = {'project': project, 'stage': 'fetch',
                           'reason': request.get('error', 'incomplete_response')}
        if request is not None:
            requests.append(request)
        if report is not None and failure is None:
            reports.append(report)
        elif failure is not None:
            failures.append(failure)
        if len(reports) >= 2:
            break
        if (allow_download and failure is not None and project in {'kubernetes', 'pytorch'}
                and not fallback_added and sources is None):
            queue.append(FALLBACK)
            fallback_added = True
    summary = {
        'time': datetime.now(timezone.utc).isoformat(),
        'requests': requests,
        'requests_this_run': requests_this_run,
        'received_body_bytes_this_run': received_this_run,
        'historical_received_body_bytes': sum(r.get('received_body_bytes', 0) for r in requests),
        'reports': reports,
        'failures': failures,
        'compressed_budget': BUDGET,
        'accepted_delivery_samples': 0,
        'mode': 'download_missing_only' if allow_download else 'cached_evidence_only',
    }
    write_json(output / 'summary.json', summary)
    return summary



def main():
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, default=OUT)
    parser.add_argument('--tokenizer', type=Path, default=ROOT / 'work/models/qwen2.5.json')
    parser.add_argument('--download', action='store_true',
                        help='Fetch missing projects only; retained attempts are never repeated')
    args = parser.parse_args()
    result = run(args.output, args.tokenizer, allow_download=args.download)
    print(json.dumps({
        'successful_projects': len(result['reports']),
        'failed_projects': len(result['failures']),
        'requests_this_run': result['requests_this_run'],
        'received_body_bytes_this_run': result['received_body_bytes_this_run'],
    }))


if __name__ == '__main__':
    main()
