#!/usr/bin/env python3
"""Stratified original-source field measurement of the fixed 206 ASF candidates.

Measures supply against §4/§9, not acceptance. Never builds upstream code.
Stream archives; retain whole large source files, small controls and rights/build
material. Small files are NOT a complete token census. HEAD is never a release.
"""
import argparse
from collections import Counter, deque
from concurrent.futures import ThreadPoolExecutor, as_completed
import csv
from datetime import datetime, timezone
import io
import gzip
import json
from pathlib import Path, PurePosixPath
import re
import sys
import tarfile
import threading
import time
from urllib.error import HTTPError
from urllib.parse import quote
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from datacollect.text import CounterTokens, clean
from scripts.collect_reactor import SOURCE, reconcile, owner

OUT = ROOT / 'work/field/asf'
FIELDS = ['project','pmc','stratum','module','path','raw_path','clean_path','tokens','raw_bytes','url','source_ref','ref_type','status','failure','small_file','test_hint','generated_hint','third_party_hint','cleaning']
LOCK = threading.Lock()


def rel(path):
    return str(Path(path).resolve().relative_to(ROOT))


def save(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + '\n')


def table(path, rows, fields=None):
    path.parent.mkdir(parents=True, exist_ok=True)
    fields = fields or list(dict.fromkeys(k for row in rows for k in row)) or ['project']
    with path.open('w', newline='', encoding='utf-8') as stream:
        writer = csv.DictWriter(stream, fields, extrasaction='ignore')
        writer.writeheader()
        writer.writerows(rows)


def read_table(path):
    with path.open(newline='', encoding='utf-8') as stream:
        return list(csv.DictReader(stream))


def candidates(path):
    rows = [r for r in read_table(path) if r['state'] == '候选待核']
    if len(rows) != 206 or len({r['repository_name'] for r in rows}) != 206:
        raise ValueError('Expected exactly 206 distinct fixed candidate repository names')
    for row in rows:
        if not re.fullmatch(r'[A-Za-z0-9._-]+', row['repository_name']):
            raise ValueError('Unexpected repository name')
        row['stratum'] = row['pmc'] if row['pmc'] in {'maven', 'commons'} else 'other'
    return rows


def balanced(rows):
    groups = {key: deque(r for r in rows if r['stratum'] == key) for key in ['maven','commons','other']}
    result = []
    while any(groups.values()):
        for group in groups.values():
            if group:
                result.append(group.popleft())
    return result


class Budget:
    def __init__(self, limit, used=0):
        self.limit, self.used = limit, used
        self.lock = threading.Lock()

    def take(self, n):
        with self.lock:
            n = min(n, max(0, self.limit - self.used))
            self.used += n
            return n

    def give_back(self, n):
        with self.lock:
            self.used -= n


class LimitedReader:
    def __init__(self, stream, budget, record, limit, seconds=90):
        self.stream, self.budget, self.record = stream, budget, record
        self.limit, self.started, self.seconds = limit, time.monotonic(), seconds

    def read(self, n=-1):
        if time.monotonic() - self.started > self.seconds:
            raise TimeoutError('Per-request elapsed-time limit; partial tree only')
        n = min(n if n >= 0 else 65536, 65536, self.limit - self.record['body_bytes'])
        if n <= 0:
            raise ValueError('Per-request byte budget; partial tree only')
        reserved = self.budget.take(n)
        if not reserved:
            raise ValueError('Global request-byte budget; partial tree only')
        try:
            body = self.stream.read(reserved)
        except Exception:
            self.budget.give_back(reserved)
            raise
        self.budget.give_back(reserved - len(body))
        self.record['body_bytes'] += len(body)
        return body


def request(url, folder, budget, limit, consume):
    record = dict(url=url, time=datetime.now(timezone.utc).isoformat(), body_bytes=0, status='', failure='')
    try:
        with urlopen(Request(url, headers={'User-Agent':'DataCollect original-source field measurement','Accept-Encoding':'identity'}), timeout=20) as response:
            record.update(status=response.status, final_url=response.geturl(), content_length=response.headers.get('Content-Length'))
            result = consume(LimitedReader(response, budget, record, limit))
            if isinstance(result,dict) and result.get('archive_failure'):
                record['failure']=result['archive_failure']
            if isinstance(result,dict) and result.get('inventory_complete') and record['content_length'] and int(record['content_length'])!=record['body_bytes']:
                result.update(inventory_complete=False,archive_status='partial_inventory',archive_failure='Response Content-Length differs from transferred bytes')
                record['failure']=result['archive_failure']
        return result
    except HTTPError as error:
        record.update(status=error.code, failure=f'HTTPError: {error.code}')
        raise
    except Exception as error:
        record['failure'] = f'{type(error).__name__}: {error}'
        raise
    finally:
        folder.mkdir(parents=True, exist_ok=True)
        with LOCK:
            with (folder/'requests.jsonl').open('a') as stream:
                stream.write(json.dumps(record, ensure_ascii=False)+'\n')


def read_all(reader):
    parts = []
    while True:
        piece = reader.read(65536)
        if not piece:
            return b''.join(parts)
        parts.append(piece)


def preserved_write(path, body, disk):
    if path.exists():
        if path.read_bytes() != body:
            raise ValueError('Existing original/final body differs; preserved for review')
        return
    n = disk.take(len(body))
    if n != len(body):
        disk.give_back(n)
        raise ValueError('Local retained-byte budget; object not saved')
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(body)
    except Exception:
        disk.give_back(n)
        raise


def probe(row, out, network, disk):
    folder = out/row['repository_name']
    report = dict(row, source_ref='', ref_type='default_branch', probe_status='failed', probe_failure='')
    try:
        html = request(f"https://github.com/apache/{row['repository_name']}", folder, network, 2_000_000, read_all)
        branch = re.search(rb'"defaultBranch":"([^"\\]+)"', html)
        if not branch:
            raise ValueError('Default branch absent in original repository page')
        report['source_ref'] = branch[1].decode('utf-8')
        # Preserve the original directory/branch listing, not only a POM hit.
        preserved_write(folder/'repository.html', html, disk)
        url = f"https://raw.githubusercontent.com/apache/{row['repository_name']}/{quote(report['source_ref'],safe='')}/pom.xml"
        try:
            pom = request(url, folder, network, 2_000_000, read_all)
            preserved_write(folder/'root-pom.xml', pom, disk)
            report['pom_status'] = 'obtained'
        except Exception as error:
            report['pom_status'] = f'{type(error).__name__}: {error}'
        report['probe_status'] = 'observed_original_repository'
    except Exception as error:
        report['probe_failure'] = f'{type(error).__name__}: {error}'
    save(folder/'probe.json', report)
    return report


def native_path(name):
    path = PurePosixPath(name)
    if path.is_absolute() or '..' in path.parts or len(path.parts) < 2:
        raise ValueError('Unexpected archive member path')
    return '/'.join(path.parts[1:])


class StrictGzipReader:
    """Validate compressed EOF/CRC and conventional two-block tar terminator."""
    def __init__(self, raw):
        self.stream=gzip.GzipFile(fileobj=raw, mode='rb')
        self.tail=b''
        self.bytes=0

    def read(self,n=-1):
        body=self.stream.read(n)
        self.bytes+=len(body)
        self.tail=(self.tail+body)[-1024:]
        return body

    def finish(self):
        while self.read(65536):
            pass
        if self.bytes<1024 or self.tail!=b'\0'*1024:
            raise ValueError('Missing conventional complete tar end blocks')


def stream_tree(reader, row, folder, counter, disk, per_project_disk):
    inventory, items, poms = [], [], {}
    report = dict(inventory_complete=False, archive_root='', source_files=0, files_seen=0, source_bytes_seen=0, retained_source_bytes=0)
    small_controls = 0
    source_disk = 0
    seen = set()
    try:
        decoded=StrictGzipReader(reader)
        with tarfile.open(fileobj=decoded, mode='r|') as archive:
            for member in archive:
                if not member.isfile():
                    continue
                path = native_path(member.name)
                root = PurePosixPath(member.name).parts[0]
                if not report['archive_root']:
                    report['archive_root'] = root
                if root != report['archive_root'] or path in seen:
                    raise ValueError('Mixed root or repeated native member')
                seen.add(path)
                suffix = PurePosixPath(path).suffix
                source = suffix in SOURCE
                basename = PurePosixPath(path).name
                evidence = basename in {'pom.xml','build.gradle','build.gradle.kts','settings.gradle','settings.gradle.kts','build.xml','CMakeLists.txt','Makefile'} or bool(re.match(r'^(LICENSE|LICENCE|NOTICE|COPYING|COPYRIGHT)([._-].*)?$', basename, re.I))
                inventory.append(dict(project=row['repository_name'], path=path, raw_bytes=member.size, kind='source' if source else ('build_rights' if evidence else 'other')))
                report['files_seen'] += 1
                if source:
                    report['source_files'] += 1
                    report['source_bytes_seen'] += member.size
                selected = source and (member.size >= 64000 or small_controls < 2)
                if not selected and not evidence:
                    continue
                item = dict(project=row['repository_name'], pmc=row['pmc'], stratum=row['stratum'], module='.', path=path, raw_path='', clean_path='', tokens='', raw_bytes=member.size, url=f"https://github.com/apache/{row['repository_name']}/blob/{quote(row['source_ref'],safe='/')}/{quote(path,safe='/')}", source_ref=row['source_ref'], ref_type=row['ref_type'], status='failed', failure='', small_file=member.size<64000, test_hint=bool(re.search(r'(^|/)(test[^/]*|src/test)(/|$)',path,re.I)))
                if member.size > 4_000_000 or (selected and source_disk + 2*member.size > per_project_disk):
                    if selected:
                        item.update(status='not_measured_budget', failure='Whole file exceeds per-file or per-project retained-byte budget')
                        items.append(item)
                    continue
                body = archive.extractfile(member).read()
                if len(body) != member.size:
                    raise ValueError('Incomplete regular archive member')
                if evidence:
                    try:
                        preserved_write(folder/'evidence'/path, body, disk)
                        if basename == 'pom.xml':
                            poms[path] = body
                    except Exception as error:
                        report.setdefault('evidence_failures', []).append(dict(path=path, failure=str(error)))
                if not selected:
                    continue
                if member.size < 64000:
                    small_controls += 1
                try:
                    raw = folder/'raw'/path
                    preserved_write(raw, body, disk)
                    item['raw_path'] = rel(raw)
                    text, cleaning = clean(body)
                    tokens = counter.count(text)
                    final = folder/'clean'/path
                    preserved_write(final, text.encode('utf-8'), disk)
                    source_disk += len(body) + len(text.encode('utf-8'))
                    item.update(status='counted', clean_path=rel(final), tokens=tokens, cleaning=json.dumps(cleaning,ensure_ascii=False), generated_hint=bool(re.search(r'generated (?:by|from)|do not edit|automatically generated', text[:8000],re.I)), third_party_hint=bool(re.search(r'(^|/)(third.party|vendor|external)(/|$)',path,re.I)))
                    report['retained_source_bytes'] += len(body)
                except Exception as error:
                    item['failure'] = f'{type(error).__name__}: {error}'
                items.append(item)
        # tar EOF may precede the gzip trailer: drain the response to establish
        # complete transfer, and account every compressed response byte.
        decoded.finish()
        report['archive_integrity']='gzip_crc_and_tar_end_validated'
        report['inventory_complete'] = True
    except Exception as error:
        report['archive_failure'] = f'{type(error).__name__}: {error}'
    modules, edges, errors = reconcile(poms)
    for item in items:
        item['module'] = owner(item['path'], modules)
    table(folder/'inventory.csv', inventory, ['project','path','raw_bytes','kind'])
    table(folder/'modules.csv', modules)
    table(folder/'module-declarations.csv', edges)
    prior_items=folder/'items.csv'
    if prior_items.exists():
        # Retry evidence is append-only. A shorter later response must not
        # silently erase earlier per-object failures or measurements.
        with (folder/'item-attempts.jsonl').open('a') as history:
            for prior in read_table(prior_items):
                history.write(json.dumps(prior,ensure_ascii=False)+'\n')
    table(folder/'items.csv', items, FIELDS)
    save(folder/'pom-errors.json', errors)
    report.update(measured=sum(i['status']=='counted' for i in items), failed=sum(i['status']=='failed' for i in items), not_measured_budget=sum(i['status']=='not_measured_budget' for i in items), long_files=sum(i['status']=='counted' and i['tokens']>=32768 for i in items), measured_tokens=sum(i['tokens'] for i in items if i['status']=='counted'), small_controls=sum(i['small_file'] and i['status']=='counted' for i in items), physical_poms=len(poms), small_census_complete=False, acceptance=0)
    report['archive_status'] = ('full_inventory' if report['inventory_complete'] else 'partial_inventory') if report['files_seen'] else 'failed'
    report['yield_status'] = ('long_candidates' if report['long_files'] else 'zero_long_in_measured_subset') if report['measured'] else 'no_measured_sources'
    return report


def collect(row, out, network, disk, counter, per_archive, project_disk):
    folder = out/row['repository_name']
    summary = dict(row)
    if not row['source_ref']:
        summary.update(archive_status='failed', archive_failure='Default branch unresolved; original probe retained', long_files=0)
    else:
        url=f"https://codeload.github.com/apache/{row['repository_name']}/tar.gz/refs/heads/{quote(row['source_ref'],safe='/')}"
        try:
            details = request(url, folder, network, per_archive, lambda reader: stream_tree(reader,row,folder,counter,disk,project_disk))
            summary.update(details)
        except Exception as error:
            summary.update(archive_status='failed', archive_failure=f'{type(error).__name__}: {error}', long_files=0)
    summary['request_bytes'] = sum(json.loads(line)['body_bytes'] for line in (folder/'requests.jsonl').read_text().splitlines())
    with (folder/'attempts.jsonl').open('a') as stream:
        stream.write(json.dumps(summary, ensure_ascii=False)+'\n')
    save(folder/'summary.json', summary)
    print(f"{row['repository_name']}: {summary['archive_status']} files={summary.get('files_seen',0)} measured={summary.get('measured',0)} long={summary['long_files']} network={summary['request_bytes']}",flush=True)
    return summary


def verify(out, counter, expected=None):
    """Fail closed on missing local evidence; source statuses remain research only."""
    errors, rows, projects = [], [], []
    def problem(project, path, message):
        errors.append(dict(project=project, path=path, failure=message))
    if not out.is_dir():
        return dict(ok=False, items=0, counted=0, errors=[dict(project='',path=str(out),failure='Collection directory absent')], formal_accepted=0)
    try:
        fixed = expected if expected is not None else candidates(ROOT/'examples/asf_candidates.csv')
        local = read_table(out/'candidates.csv')
        if len(local) != 206 or {r['repository_name'] for r in local} != {r['repository_name'] for r in fixed}:
            raise ValueError('Fixed 206 candidate denominator differs')
        for row in local:
            original = next(r for r in fixed if r['repository_name']==row['repository_name'])
            if any(row.get(key) != value for key,value in original.items()):
                raise ValueError('Candidate source identity differs')
        projects = read_table(out/'projects.csv')
        if len(projects) != 206 or len({r['repository_name'] for r in projects}) != 206 or {r['repository_name'] for r in projects} != {r['repository_name'] for r in fixed}:
            raise ValueError('Project result denominator is not exactly 206')
        rows = read_table(out/'items.csv')
        overall=json.loads((out/'summary.json').read_text())
        if overall.get('projects')!=206 or overall.get('measured')!=sum(r['status']=='counted' for r in rows) or overall.get('long_files')!=sum(r['status']=='counted' and int(r['tokens'])>=32768 for r in rows):
            raise ValueError('Overall summary denominator or measured/long totals differ')
        if overall.get('request_bytes')!=sum(int(r['request_bytes']) for r in projects):
            raise ValueError('Overall and project HTTP response-byte costs differ')
    except Exception as error:
        problem('', str(out), f'{type(error).__name__}: {error}')
    aggregate = {}
    for row in rows:
        key=(row.get('project'),row.get('path'))
        if key in aggregate:
            problem(key[0],key[1],'Repeated same original object in aggregate')
        aggregate[key]=row
    per_items = {}
    status_counts = Counter()
    for project in projects:
        name=project['repository_name']; folder=out/name
        try:
            summary=json.loads((folder/'summary.json').read_text())
            if any(str(summary.get(k,'')) != str(project.get(k,'')) for k in ['repository_name','pmc','stratum','source_ref','archive_status','long_files']):
                raise ValueError('Project total differs from local summary')
            probe=json.loads((folder/'probe.json').read_text())
            if probe['source_ref'] != summary['source_ref']:
                raise ValueError('Probe and archive source references differ')
            requests=[json.loads(l) for l in (folder/'requests.jsonl').read_text().splitlines()]
            if not requests:
                raise ValueError('No actual original-source request evidence')
            if int(summary.get('request_bytes',0))!=sum(r['body_bytes'] for r in requests):
                raise ValueError('Project HTTP response-byte accounting differs from request ledger')
            for request_row in requests:
                url=request_row['url']; final=request_row.get('final_url',url)
                if final != url:
                    raise ValueError(f'Original URL redirected; identity requires review: {url} -> {final}')
            status=summary['archive_status'];status_counts[status]+=1
            if status not in {'full_inventory','partial_inventory','failed'}:
                raise ValueError('Unknown mutually exclusive archive status')
            if status=='failed':
                if summary.get('long_files',0):
                    raise ValueError('Failed archive claims long-file output')
                continue
            expected_root=name+'-'+summary['source_ref'].replace('/','-')
            if summary.get('archive_root') != expected_root:
                raise ValueError('Archive root differs from repository and observed branch')
            inventory=read_table(folder/'inventory.csv')
            inventory_paths=[r['path'] for r in inventory]
            inventory_by_path={r['path']:r for r in inventory}
            if len(inventory)!=summary['files_seen'] or len(inventory_paths)!=len(set(inventory_paths)):
                raise ValueError('Inventory file count or original identities differ')
            local_items=read_table(folder/'items.csv')
            required_large={r['path'] for r in inventory if r['kind']=='source' and int(r['raw_bytes'])>=64000}
            if not required_large <= {r['path'] for r in local_items}:
                raise ValueError('Large-source measurement/budget records missing from original inventory')
            if sum(r['status']=='counted' for r in local_items)!=summary['measured'] or sum(r['status']=='counted' and int(r['tokens'])>=32768 for r in local_items)!=summary['long_files']:
                raise ValueError('Local item output differs from measured/long totals')
            for item in local_items:
                key=(item['project'],item['path'])
                if key in per_items:
                    raise ValueError('Repeated original object across project results')
                per_items[key]=item
                if item['project']!=name or item['path'] not in inventory_by_path:
                    raise ValueError('Item lacks matching project/native inventory path')
                if item['raw_bytes']!=inventory_by_path[item['path']]['raw_bytes'] or item['source_ref']!=summary['source_ref']:
                    raise ValueError('Item native size or branch differs from source inventory')
                if aggregate.get(key)!=item:
                    raise ValueError('Per-project item differs from or missing in aggregate')
        except Exception as error:
            problem(name,'project evidence',f'{type(error).__name__}: {error}')
    if set(aggregate)!=set(per_items):
        problem('','items.csv','Aggregate and per-project object sets differ')
    equality_groups={};duplicates=[]
    for item in rows:
        if item['status'] != 'counted':
            continue
        try:
            raw = (ROOT/item['raw_path']).read_bytes()
            text, _ = clean(raw)
            final=(ROOT/item['clean_path']).read_bytes()
            if len(raw) != int(item['raw_bytes']) or final != text.encode('utf-8') or counter.count(text) != int(item['tokens']):
                raise ValueError('Raw length, final body or exact tokens disagree')
            if int(item['tokens'])>=32768:
                matches=equality_groups.setdefault(len(final),[])
                equal=next((other for other,body in matches if body==final),None)
                if equal:
                    duplicates.append(dict(original=equal, duplicate=item['clean_path']))
                else:
                    matches.append((item['clean_path'],final))
        except Exception as error:
            problem(item['project'],item['path'],str(error))
    result = dict(ok=not errors, projects=len(projects), archive_status=dict(status_counts), items=len(rows), counted=sum(i['status']=='counted' for i in rows), long_exact_duplicates=duplicates, errors=errors, formal_accepted=0, legacy_tail_unverified=sum(1 for p in projects if p.get('archive_status')=='full_inventory' and not p.get('archive_integrity')), zero_supply_scope='No long-file zero claim: small-source census incomplete; failed/partial separate')
    save(out/'verification.json', result)
    return result


def run(args):
    out = args.work.resolve()
    fixed = balanced(candidates(args.input))
    counter = CounterTokens(args.tokenizer)
    if args.verify_only:
        result=verify(out,counter,fixed)
        print(json.dumps(result,ensure_ascii=False))
        if not result['ok']:
            raise SystemExit(1)
        return
    out.mkdir(parents=True, exist_ok=True)
    table(out/'candidates.csv', fixed)
    existing_bytes = sum(p.stat().st_size for p in out.rglob('*') if p.is_file())
    prior_network = sum(json.loads(line)['body_bytes'] for p in out.glob('*/requests.jsonl') for line in p.read_text().splitlines())
    network, disk = Budget(args.network_budget, prior_network), Budget(args.disk_budget, existing_bytes)
    probes = {}
    with ThreadPoolExecutor(max_workers=12) as pool:
        futures = {}
        for row in fixed:
            path = out/row['repository_name']/'probe.json'
            if path.exists():
                cached = json.loads(path.read_text())
                if any(cached.get(k) != row[k] for k in row):
                    raise ValueError('Candidate/probe identity differs; preserve cache and review')
                probes[row['repository_name']] = cached
            else:
                futures[pool.submit(probe,row,out,network,disk)] = row
        for future in as_completed(futures):
            result = future.result();probes[result['repository_name']] = result
            if len(probes)%20 == 0:
                print(f'original repository probes {len(probes)}/206 bytes={network.used}',flush=True)
    table(out/'probes.csv', [probes[r['repository_name']] for r in fixed])
    reports = {}
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        futures = {}
        for row in fixed:
            name = row['repository_name']; path = out/name/'summary.json'
            if path.exists():
                cached = json.loads(path.read_text())
                if cached.get('source_ref') != probes[name]['source_ref'] or any(cached.get(k) != row[k] for k in row):
                    raise ValueError('Cached source identity differs; preserve and review')
                if cached.get('archive_status') == 'full_inventory' or not args.retry_partial:
                    reports[name] = cached
                else:
                    futures[pool.submit(collect,probes[name],out,network,disk,counter,args.archive_budget,args.project_disk)] = name
            else:
                futures[pool.submit(collect,probes[name],out,network,disk,counter,args.archive_budget,args.project_disk)] = name
        for future in as_completed(futures):
            result = future.result(); reports[result['repository_name']] = result
            table(out/'projects.csv', [reports[r['repository_name']] for r in fixed if r['repository_name'] in reports])
    items = []
    for row in fixed:
        path = out/row['repository_name']/'items.csv'
        if path.exists():
            items.extend(read_table(path))
    table(out/'items.csv', items, FIELDS)
    summaries = [reports[r['repository_name']] for r in fixed]
    result = dict(projects=len(summaries), strata=dict(Counter(r['stratum'] for r in fixed)),archive_status=dict(Counter(r['archive_status'] for r in summaries)), measured=sum(r.get('measured',0) for r in summaries), long_files=sum(r.get('long_files',0) for r in summaries), long_projects=sum(bool(r.get('long_files')) for r in summaries), request_bytes=network.used, retained_bytes=sum(p.stat().st_size for p in out.rglob('*') if p.is_file()), formal_accepted=0, limitations=['Default branch observations, not releases; listed_release is catalog metadata only','Full inventory means transferred archive tree, not complete token census: >=64000-byte source files plus two small controls, subject to explicit byte budgets','No global deduplication, independent quality/rights review, delivery or customer acceptance','Zero measured long files is not proof of zero supply when small census or archive incomplete'])
    save(out/'summary.json',result)
    print(json.dumps(result,ensure_ascii=False,indent=2),flush=True)
    verification=verify(out,counter,fixed)
    result['local_long_exact_duplicate_excess']=len(verification['long_exact_duplicates'])
    result['local_long_exact_unique_candidates']=result['long_files']-len(verification['long_exact_duplicates'])
    result['retained_bytes']=sum(p.stat().st_size for p in out.rglob('*') if p.is_file())
    save(out/'summary.json',result)
    if not verification['ok']:
        raise SystemExit(1)


if __name__ == '__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--input',type=Path,default=ROOT/'examples/asf_candidates.csv')
    parser.add_argument('--work',type=Path,default=OUT)
    parser.add_argument('--tokenizer',type=Path,default=ROOT/'work/models/qwen2.5.json')
    parser.add_argument('--workers',type=int,default=6)
    parser.add_argument('--archive-budget',type=int,default=24_000_000)
    parser.add_argument('--project-disk',type=int,default=24_000_000)
    parser.add_argument('--network-budget',type=int,default=2_400_000_000)
    parser.add_argument('--disk-budget',type=int,default=800_000_000)
    parser.add_argument('--verify-only',action='store_true')
    parser.add_argument('--retry-partial',action='store_true',help='Reopen incomplete trees, preserve attempts and compare retained originals directly')
    run(parser.parse_args())
