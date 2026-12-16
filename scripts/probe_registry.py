#!/usr/bin/env python3
"""Bounded PyPI supply experiment; stdlib HTTP/archive readers, never install or execute packages."""
import argparse
import csv
import gzip
import io
import json
import random
import re
import sys
import tarfile
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from collections import Counter
from email.parser import BytesParser
from pathlib import Path, PurePosixPath

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from datacollect.screening import Candidate, inspect_quality
from datacollect.pipeline import write_once
from datacollect.store import ROOT, WORK
from datacollect.text import CounterTokens, clean

BASE = WORK / 'scale/registry'
EXTENSIONS = {'.py', '.pyi', '.c', '.h', '.cc', '.cpp', '.cxx', '.hpp', '.rs', '.go', '.java', '.f', '.f90', '.js', '.ts', '.sql'}
ARCHIVE_CAP = 10_000_000
TOTAL_CAP = 60_000_000


def save(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')


def normalized(name):
    return re.sub(r'[-_.]+', '-', name).lower()


def uniform_sample(names, count, seed):
    ordered = sorted(set(names), key=lambda s: (s.casefold(), s))
    if not 1 <= count <= len(ordered):
        raise ValueError('Sample size outside catalog population')
    indices = sorted(random.Random(seed).sample(range(len(ordered)), count))
    return [{'index': i, 'name': ordered[i]} for i in indices]


def size_band(size):
    if size is None:
        return 'no_latest_sdist'
    for limit, label in [(64000, '<64k'), (256000, '64k-256k'), (1000000, '256k-1m'),
                         (5000000, '1m-5m'), (10000001, '5m-10m')]:
        if size < limit:
            return label
    return '>10m_censored'


class Network:
    def __init__(self, base, offline=False):
        self.base = base
        self.offline = offline
        directory = base / 'directory.json'
        self.directory_bytes = json.loads(directory.read_text())['transferred_body_bytes'] if directory.exists() else 0
        self.records = [json.loads(line) for line in (base / 'requests.jsonl').read_text().splitlines()] if (base / 'requests.jsonl').exists() else []

    @property
    def used(self):
        return self.directory_bytes + sum(r['transferred_body_bytes'] for r in self.records)

    def get(self, url, purpose, limit, json_response=False):
        if self.offline:
            raise ValueError('Offline mode forbids network requests')
        allowed = {'pypi.org', 'files.pythonhosted.org'}
        if urllib.parse.urlsplit(url).hostname not in allowed:
            raise ValueError('This experiment only uses official PyPI API and distribution hosts')
        if self.used >= TOTAL_CAP:
            raise ValueError('Total transferred-body budget exhausted')
        headers = {'User-Agent': 'DataCollect-registry-supply-research', 'Accept-Encoding': 'gzip' if json_response else 'identity'}
        if purpose == 'directory':
            headers['Accept'] = 'application/vnd.pypi.simple.v1+json'
        record = dict(url=url, purpose=purpose, transferred_body_bytes=0, status=None)
        chunks = []
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=headers), timeout=40) as response:
                record.update(status=response.status, final_url=response.url,
                              content_encoding=response.headers.get('Content-Encoding'),
                              content_length=response.headers.get('Content-Length'))
                while True:
                    # Read only the remaining body budget plus one byte to detect an oversized response.
                    remaining = min(limit - record['transferred_body_bytes'], TOTAL_CAP - self.used - record['transferred_body_bytes'])
                    if remaining <= 0:
                        if response.read(1):
                            record['transferred_body_bytes'] += 1
                            raise ValueError('Response exceeds experiment byte limit')
                        break
                    chunk = response.read(min(65536, remaining))
                    if not chunk:
                        break
                    chunks.append(chunk)
                    record['transferred_body_bytes'] += len(chunk)
                data = b''.join(chunks)
                if record['content_length'] is not None and len(data) != int(record['content_length']):
                    raise ValueError('Incomplete HTTP body')
                if json_response and record['content_encoding'] == 'gzip':
                    data = gzip.decompress(data)
                return data
        except Exception as exc:
            record['error_type'] = type(exc).__name__
            if isinstance(exc, urllib.error.HTTPError):
                record['status'] = exc.code
            raise
        finally:
            self.records.append(record)
            with (self.base / 'requests.jsonl').open('a', encoding='utf-8') as stream:
                stream.write(json.dumps(record, ensure_ascii=False) + '\n')


def catalog(base, network):
    path = base / 'project-names.json'
    if path.exists():
        return json.loads(path.read_text())
    data = network.get('https://pypi.org/simple/', 'directory', 20_000_000, True)
    payload = json.loads(data)
    names = sorted({p['name'] for p in payload['projects']}, key=lambda s: (s.casefold(), s))
    save(path, names)
    # Directory is already counted in the request ledger in this route.
    save(base / 'directory.json', dict(url='https://pypi.org/simple/', projects=len(names),
                                     transferred_body_bytes=0, body_bytes_in_request_ledger=True,
                                     decoded_body_bytes=len(data)))
    return names


def metadata(payload, requested_name, cohort):
    info = payload['info']
    sdists = [f for f in payload.get('urls', []) if f.get('packagetype') == 'sdist' and not f.get('yanked')]
    candidates = [{k: f.get(k) for k in ('filename', 'url', 'size', 'upload_time_iso_8601')} for f in sdists]
    candidates.sort(key=lambda f: (f['size'] or 0, f['filename']))
    urls = {k: value for k, value in (info.get('project_urls') or {}).items()
            if isinstance(value, str) and urllib.parse.urlsplit(value).scheme in ('http', 'https')}
    return dict(name=info.get('name') or requested_name, requested_name=requested_name, cohort=cohort,
                release=info.get('version'), latest_sdist=candidates[0] if candidates else None,
                latest_sdist_count=len(candidates), archive_band=size_band(candidates[0]['size'] if candidates else None),
                source_urls=urls, license_expression=info.get('license_expression'),
                license_classifiers=[c for c in info.get('classifiers', []) if c.startswith('License ::')],
                license_text_present=bool((info.get('license') or '').strip()),
                summary=clean((info.get('summary') or '').encode())[0] if (info.get('summary') or '').strip() else '',
                rights_review='publisher_declaration_only_not_accepted', status='metadata_read')


def path_risks(name):
    parts = PurePosixPath(name.replace('\\', '/')).parts
    lowered = [p.casefold() for p in parts]
    risks = []
    for words, label in [({'vendor', 'vendored', '_vendor', '_vendored'}, 'vendored'),
                         ({'third_party', 'third-party', 'thirdparty', 'external', 'cextern'}, 'third_party'),
                         ({'tests', 'test', 'testing'}, 'tests'),
                         ({'testdata', 'fixtures', 'test_data'}, 'testdata'),
                         ({'generated', '_generated', 'autogen', 'flexed'}, 'generated_path'),
                         ({'benchmarks', 'benchmark'}, 'benchmark_testdata')]:
        if any(p in words for p in lowered):
            risks.append(label)
    basename = lowered[-1] if lowered else ''
    if (basename.startswith('test_') or re.search(r'_test\.[^.]+$', basename)) and 'tests' not in risks:
        risks.append('tests')
    return risks


def archive_inventory(path):
    """Read native directory entries, not extractall. Do not load or run package code."""
    members, identity = [], {}
    skipped = Counter()

    def item(name, size, regular, read):
        if not regular:
            skipped['nonregular_member'] += 1
            return
        parts = PurePosixPath(name).parts
        if (name == 'PKG-INFO' or len(parts) == 2 and parts[-1] == 'PKG-INFO') and size < 200000:
            message = BytesParser().parsebytes(read(), headersonly=True)
            identity.update(name=message.get('Name'), release=message.get('Version'))
        if PurePosixPath(name).suffix.casefold() in EXTENSIONS:
            members.append(dict(native_path=name, bytes=size, risks=path_risks(name)))
        else:
            skipped['outside_allowed_source_extensions'] += 1

    if zipfile.is_zipfile(path):
        with zipfile.ZipFile(path) as archive:
            for member in archive.infolist():
                regular = not member.is_dir() and (member.external_attr >> 16) & 0o170000 != 0o120000
                item(member.filename, member.file_size, regular, lambda m=member: archive.read(m))
    else:
        with tarfile.open(path, mode='r|*') as archive:
            for member in archive:
                item(member.name, member.size, member.isfile(), lambda m=member: archive.extractfile(m).read())
    large = sorted([m for m in members if m['bytes'] >= 64000], key=lambda m: (len(m['risks']), -m['bytes'], m['native_path']))
    return dict(source_members=len(members), source_bytes=sum(m['bytes'] for m in members),
                large_source_members=len(large), large_members=large, package_identity=identity,
                skipped_members=dict(skipped))


def selected_bodies(path, selected):
    wanted = {m['native_path'] for m in selected}
    seen = set()
    if zipfile.is_zipfile(path):
        with zipfile.ZipFile(path) as archive:
            for member in archive.infolist():
                if member.filename in wanted:
                    if member.filename in seen:
                        raise ValueError('Duplicate native member in source archive')
                    seen.add(member.filename)
                    yield member.filename, archive.read(member)
    else:
        with tarfile.open(path, mode='r|*') as archive:
            for member in archive:
                if member.name in wanted and member.isfile():
                    if member.name in seen:
                        raise ValueError('Duplicate native member in source archive')
                    seen.add(member.name)
                    yield member.name, archive.extractfile(member).read()


def known_projects():
    result = set()
    for path in (ROOT / 'examples').glob('*.csv'):
        with path.open(encoding='utf-8', newline='') as stream:
            for row in csv.DictReader(stream):
                project = row.get('project')
                if project and '/' in project:
                    result.add(project.casefold().strip('/'))
    return result


def measure_member(base, project, member, raw, number, counter):
    name = normalized(project['name'])
    folder = base / 'samples' / name
    raw_path = folder / f'member-{number:03d}.raw.txt'
    clean_path = folder / f'member-{number:03d}.clean.txt'
    write_once(raw_path, raw)
    record = dict(native_path=member['native_path'], sample_number=number, raw_bytes=len(raw),
                  risks=path_risks(member['native_path']), raw_file=raw_path.relative_to(ROOT).as_posix(),
                  original_boundary='one complete original source member, never concatenated or executed')
    try:
        if len(raw) != member['bytes']:
            raise ValueError('Incomplete native member')
        text, note = clean(raw)
        write_once(clean_path, text.encode('utf-8'))
        count = counter.count(text)
        screening = inspect_quality(Candidate(f'{name}:{number}', text))
        record.update(status='length_only_pending_review', token_count=count, reaches_32768=count >= 32768,
                      clean_file=clean_path.relative_to(ROOT).as_posix(), clean_bytes=len(text.encode()),
                      processing_note=note, quality_suggestions=screening['findings'], quality_counts=screening['counts'],
                      exact_historical_matches=None, historical_comparison='deferred_to_combined_screening', accepted=False)
    except (ValueError, UnicodeError) as exc:
        record.update(status='cleaning_failed', error_type=type(exc).__name__, accepted=False)
    return record


def defer_history(project):
    """The earlier filesystem-wide check included stale/test files; withdraw that claim."""
    for member in project.get('archive', {}).get('large_members', []):
        member['risks'] = path_risks(member['native_path'])
    for record in project.get('archive', {}).get('samples', []):
        record['risks'] = path_risks(record['native_path'])
        record['exact_historical_matches'] = None
        record['historical_comparison'] = 'deferred_to_combined_screening'


def process_archive(base, project, network, counter, remaining_samples):
    sdist = project['latest_sdist']
    if not sdist:
        return dict(status='latest_release_has_no_non_yanked_sdist', samples=[])
    if not sdist['size'] or sdist['size'] > ARCHIVE_CAP:
        return dict(status='archive_size_limit_censored', samples=[])
    name = normalized(project['name'])
    path = base / 'archives' / name
    if not path.exists():
        if network.offline:
            return dict(status='offline_archive_not_cached', samples=[])
        if network.used + sdist['size'] > TOTAL_CAP:
            return dict(status='total_traffic_budget_censored', samples=[])
        data = network.get(sdist['url'], 'sdist', ARCHIVE_CAP)
        if len(data) != sdist['size']:
            raise ValueError('Archive size differs from official distribution metadata')
        path.parent.mkdir(parents=True, exist_ok=True)
        write_once(path, data)
    elif path.stat().st_size != sdist['size']:
        raise ValueError('Existing original archive size differs; preserve and review')
    inventory = archive_inventory(path)
    identity = inventory['package_identity']
    inventory['publisher_identity_consistent'] = (normalized(identity.get('name') or '') == normalized(project['name'])
                                                and identity.get('release') == project['release'])
    related = []
    for url in project['source_urls'].values():
        parsed = urllib.parse.urlsplit(url)
        if parsed.hostname == 'github.com':
            repo = '/'.join(parsed.path.strip('/').split('/')[:2]).removesuffix('.git').casefold()
            if repo in known_projects():
                related.append(repo)
    inventory['already_catalogued_upstream_projects'] = sorted(set(related))
    inventory['samples'] = []
    inventory['status'] = 'archive_scanned'
    inventory['yield_reason'] = ('no_allowed_source_members' if not inventory['source_members'] else
                                 'no_source_member_ge64000' if not inventory['large_source_members'] else
                                 'large_source_members_present')
    if not inventory['publisher_identity_consistent']:
        inventory['status'] = 'archive_scanned_identity_unconfirmed_no_samples'
        return inventory
    selected = [m for m in inventory['large_members'] if m['bytes'] <= 3_000_000][:min(3, remaining_samples)]
    inventory['unmeasured_large_members'] = len(inventory['large_members']) - len(selected)
    native_to_number = {m['native_path']: n for n, m in enumerate(selected, 1)}
    for native, raw in selected_bodies(path, selected):
        number = native_to_number[native]
        member = next(m for m in selected if m['native_path'] == native)
        inventory['samples'].append(measure_member(base, project, member, raw, number, counter))
    return inventory


def complete_uniform_cached(base, project, counter):
    """Append missing members in the saved inventory order; existing sample numbers are immutable."""
    inventory = project.get('archive', {})
    if project['cohort'] != 'uniform' or 'large_members' not in inventory or not inventory.get('publisher_identity_consistent'):
        return
    path = base / 'archives' / normalized(project['name'])
    if not path.is_file() or path.stat().st_size != project['latest_sdist']['size']:
        raise ValueError('Offline completion requires the unchanged original cached archive')
    existing = {r['native_path'] for r in inventory['samples']}
    selected, censored = [], []
    for member in inventory['large_members']:
        if member['native_path'] in existing:
            continue
        if member['bytes'] > 3_000_000:
            censored.append(dict(native_path=member['native_path'], bytes=member['bytes'], reason='original_member_limit_3000000'))
        else:
            selected.append(member)
    next_number = max((int(Path(r['raw_file']).stem.split('-')[-1].split('.')[0]) for r in inventory['samples']), default=0) + 1
    # Read archive order, then append in the original saved inventory order.
    bodies = dict(selected_bodies(path, selected)) if selected else {}
    for member in selected:
        record = measure_member(base, project, member, bodies[member['native_path']], next_number, counter)
        inventory['samples'].append(record)
        next_number += 1
    inventory['unmeasured_large_members'] = len(censored)
    inventory['censored_large_members'] = censored
    inventory['offline_uniform_completion'] = True


def summarize(base, names, selection, projects, network):
    result = dict(scope='registry_source_supply_research_not_accepted_samples',
                  registered_project_names=len(names), uniform_projects_selected=len(selection['uniform']),
                  sample_seed=selection['seed'], sample_method='simple uniform sample without replacement on captured sorted project names',
                  targeted_projects_selected=len(selection['targeted']), cohorts={},
                  transferred_body_bytes=network.used, byte_limit=TOTAL_CAP, archive_byte_limit=ARCHIVE_CAP,
                  no_database_writes=True, originals_executed=False, accepted_samples=0,
                  required_accepted_unique_per_registered_name_for_16m=16000000 / len(names),
                  limitation='Registered names and compressed archive size are not samples. Uniform and directed cohorts remain separate; capped or unmeasured archives/members are censored, not zero-yield. No 16m capacity claim.')
    for cohort in ('uniform', 'targeted'):
        rows = [p for p in projects if p['cohort'] == cohort]
        scans = [p.get('archive', {}) for p in rows]
        samples = [r for scan in scans for r in scan.get('samples', [])]
        result['cohorts'][cohort] = dict(projects=len(rows), metadata_read=sum(p['status'] == 'metadata_read' for p in rows),
                                       latest_sdist_projects=sum(bool(p.get('latest_sdist')) for p in rows),
                                       archive_bands=dict(Counter(p.get('archive_band', 'metadata_failed') for p in rows)),
                                       archive_outcomes=dict(Counter(scan.get('status', 'not_examined') for scan in scans)),
                                       archives_scanned=sum('source_members' in scan for scan in scans),
                                       scan_yield_reasons=dict(Counter(scan.get('yield_reason', scan.get('status', 'not_examined')) for scan in scans)),
                                       source_members=sum(scan.get('source_members', 0) for scan in scans),
                                       large_source_members_ge64000=sum(scan.get('large_source_members', 0) for scan in scans),
                                       projects_with_large_source_members=sum(bool(scan.get('large_source_members')) for scan in scans),
                                       unmeasured_large_members=sum(scan.get('unmeasured_large_members', 0) for scan in scans),
                                       captured_members=len(samples), cleaned_members=sum('token_count' in r for r in samples),
                                       length_only_ge32768=sum(r.get('reaches_32768', False) for r in samples),
                                       exact_historical_duplicate_members=None,
                                       historical_comparison='deferred_to_combined_screening',
                                       members_with_path_risk=sum(bool(r['risks']) for r in samples),
                                       members_with_quality_suggestion=sum(bool(r.get('quality_suggestions')) for r in samples),
                                       already_catalogued_upstream_projects=sorted({repo for scan in scans for repo in scan.get('already_catalogued_upstream_projects', [])}),
                                       accepted_samples=0)
        strata = {}
        for project in rows:
            band = project.get('archive_band', 'metadata_failed')
            stratum = strata.setdefault(band, dict(projects=0, archives_scanned=0, source_members=0,
                                                   large_source_members_ge64000=0, measured_members=0, length_only_ge32768=0))
            scan = project.get('archive', {})
            stratum['projects'] += 1
            stratum['archives_scanned'] += 'source_members' in scan
            stratum['source_members'] += scan.get('source_members', 0)
            stratum['large_source_members_ge64000'] += scan.get('large_source_members', 0)
            stratum['measured_members'] += len(scan.get('samples', []))
            stratum['length_only_ge32768'] += sum(s.get('reaches_32768', False) for s in scan.get('samples', []))
        result['cohorts'][cohort]['archive_size_strata'] = strata
    actual_clean = list((base / 'samples').rglob('*.clean.txt'))
    references = [r['clean_file'] for p in projects for r in p.get('archive', {}).get('samples', []) if r.get('clean_file')]
    result['final_files'] = dict(raw_files=len(list((base / 'samples').rglob('*.raw.txt'))), clean_files=len(actual_clean),
                                 catalogued_clean_files=len(references), unique_catalogued_clean_files=len(set(references)),
                                 missing_catalogued_files=sum(not (ROOT / path).is_file() for path in references))
    save(base / 'measurements.json', [dict(project=p['name'], cohort=p['cohort'], release=p.get('release'),
                                          original_sdist_url=(p.get('latest_sdist') or {}).get('url'), **record)
                                     for p in projects for record in p.get('archive', {}).get('samples', [])])
    save(base / 'summary.json', result)
    lines = ['# PyPI 原始发行件供给实测\n\n',
             f'官方simple目录注册名 {len(names):,} 个。均匀抽样 {len(selection["uniform"])} 个，另设定向 {len(selection["targeted"])} 个。注册名不是独立原件数量。\n',
             f'实记HTTP响应体流量 {network.used:,} 字节，预算 {TOTAL_CAP:,}。不含HTTP/TLS头开销。\n',
             '不安装包、不执行任何成员、不使用内容摘要、指纹或发行件校验摘要，不写数据库，不提交。上游发行标识仅定位本次原件，同一包的历史修订不新增计量。\n\n']
    for cohort, stats in result['cohorts'].items():
        lines += [f'## {cohort}\n\n', f'项目 {stats["projects"]}，最新发行有sdist {stats["latest_sdist_projects"]}，实际扫描 {stats["archives_scanned"]} 件。\n',
                  f'源码成员 {stats["source_members"]}，>=64000字节 {stats["large_source_members_ge64000"]}，捕获原生单文件 {stats["captured_members"]}，清洗计数后>=32768 Token {stats["length_only_ge32768"]}。\n',
                  f'未测大成员 {stats["unmeasured_large_members"]}，历史比对另见联合筛查，已有原站项目关系 {stats["already_catalogued_upstream_projects"]}。\n',
                  f'归档结局：{json.dumps(stats["archive_outcomes"], ensure_ascii=False)}\n\n']
    lines += ['## 口径与限制\n\n',
              'PyPI官方Simple API给出项目名称总体，固定随机种子在保存的排序目录上无放回均匀抽样。JSON元信息只保留必要定位、发行大小、许可声明与来源链接，忽略上游摘要字段。最新发行无sdist不等于历史没有源码。超10MB和流量未覆盖均属未观察。\n',
              '通过压缩归档目录找原始源码成员，保留大小与vendor/third_party/testdata/tests/generated路径线索。首轮每包至多3个、总捕获上限16。授权补测只对均匀组按保存的原顺序补齐缓存成员，不改变原编号，定向组独立统计。单捕获文件上限3MB，超限成员保留目录证据但不推算Token或合格量。\n',
              'sdist内PKG-INFO与官方项目名/发行标识核对。这只证明上传材料自洽，不证明版权或发布者身份。许可、署名、隐私、禁收、工程深度、近重复和全局交付去重均待复核。\n',
              '原文在samples/*.raw.txt，仅内部证据。*.clean.txt可供历史交叉复查。历史同文及近重复复核另用 screen_candidates.py 检查实际数据库正文和研究材料。已存在上游项目不能再次贡献独立新增。归档是项目发布的源码件，不把包、目录或多个成员拼成一条。\n',
              f'如果整个目录每个注册名都对应独立可用项目，1600万仍平均需每名 {16000000 / len(names):.2f} 条最终合格且全局唯一原件。这个宽松算式不是产能预测。需更多独立分层、修正抽样与覆盖偏差，再评估项目产出及重叠。本次有效交付0。\n',
              '数据：directory.json/project-names.json总体。selection.json抽样索引和对照。projects/*.json元信息与完整目录。requests.jsonl实际请求。summary.json分母与流量。\n',
              'measurements.json列出最终样本与原始成员路径。runs.jsonl记录离线补测前后流量及文件数，--offline拒绝任何HTTP请求。缓存读取不受已消耗网络预算影响。\n',
              '离线复现：.venv/bin/python scripts/probe_registry.py --offline --complete-uniform --phase archives。复用已登记元信息和归档，不自动重发失败项目，不改变既有样本编号。\n']
    (base / 'README.md').write_text(''.join(lines), encoding='utf-8')
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--phase', choices=['metadata', 'archives', 'all'], default='all')
    parser.add_argument('--count', type=int, default=60)
    parser.add_argument('--seed', type=int, default=20261216)
    parser.add_argument('--targets', nargs='*', default=['sympy', 'sqlalchemy', 'networkx', 'astropy'])
    parser.add_argument('--offline', action='store_true', help='Never perform an HTTP request; retain cache and failures')
    parser.add_argument('--complete-uniform', action='store_true', help='Append uncaptured uniform members from original cached inventories')
    args = parser.parse_args()
    if not 40 <= args.count <= 80:
        parser.error('Uniform project sample must be 40–80 for this experiment')
    BASE.mkdir(parents=True, exist_ok=True)
    if args.complete_uniform and not args.offline:
        parser.error('--complete-uniform requires --offline for this authorized follow-up')
    network = Network(BASE, offline=args.offline)
    initial_bytes = network.used
    initial_files = len(list((BASE / 'samples').rglob('*.clean.txt')))
    names = catalog(BASE, network)
    sample = uniform_sample(names, args.count, args.seed)
    uniform_keys = {normalized(row['name']) for row in sample}
    selection = dict(seed=args.seed, population=len(names), uniform=sample,
                     targeted=[name for name in args.targets if normalized(name) not in uniform_keys])
    if (BASE / 'selection.json').exists() and json.loads((BASE / 'selection.json').read_text()) != selection:
        raise ValueError('Existing study selection differs; retain it and review the requested scope')
    save(BASE / 'selection.json', selection)
    projects = []
    for cohort, name in [('uniform', row['name']) for row in sample] + [('targeted', name) for name in selection['targeted']]:
        path = BASE / 'projects' / f'{normalized(name)}.json'
        if path.exists():
            project = json.loads(path.read_text())
        elif args.offline:
            project = dict(name=name, cohort=cohort, status='offline_metadata_not_cached')
        elif args.phase != 'archives':
            try:
                payload = json.loads(network.get('https://pypi.org/pypi/' + urllib.parse.quote(name, safe='') + '/json', 'project_metadata', 6_000_000, True))
                project = metadata(payload, name, cohort)
            except Exception as exc:
                project = dict(name=name, cohort=cohort, status='metadata_failed', error_type=type(exc).__name__)
            save(path, project)
        else:
            raise ValueError('Run metadata phase before archive phase')
        defer_history(project)
        projects.append(project)
        if len(projects) % 10 == 0:
            print(json.dumps({'metadata_projects': len(projects), 'body_bytes_used': network.used}), flush=True)
    if args.phase != 'metadata':
        counter = CounterTokens(WORK / 'models/qwen2.5.json')
        saved = sum(len(p.get('archive', {}).get('samples', [])) for p in projects)
        for n, project in enumerate(projects, 1):
            if project['status'] != 'metadata_read' or 'archive' in project:
                continue
            try:
                project['archive'] = process_archive(BASE, project, network, counter, max(0, 16 - saved))
                saved += len(project['archive']['samples'])
            except Exception as exc:
                project['archive'] = dict(status='archive_failed', error_type=type(exc).__name__, samples=[])
            if project['archive']['status'] != 'offline_archive_not_cached':
                save(BASE / 'projects' / f'{normalized(project["name"])}.json', project)
            print(json.dumps({'archives_examined_project': n, 'cohort': project['cohort'], 'name': project['name'],
                              'outcome': project['archive']['status'], 'body_bytes_used': network.used}), flush=True)
        if args.complete_uniform:
            for project in projects:
                complete_uniform_cached(BASE, project, counter)
    for project in projects:
        # Missing offline cache entries are observations, not completed requests.
        if (project['status'] == 'offline_metadata_not_cached'
                or project.get('archive', {}).get('status') == 'offline_archive_not_cached'):
            continue
        save(BASE / 'projects' / f'{normalized(project["name"])}.json', project)
    run = dict(offline=args.offline, complete_uniform=args.complete_uniform, body_bytes_before=initial_bytes,
               body_bytes_after=network.used, added_network_body_bytes=network.used - initial_bytes,
               clean_files_before=initial_files, clean_files_after=len(list((BASE / 'samples').rglob('*.clean.txt'))))
    with (BASE / 'runs.jsonl').open('a', encoding='utf-8') as stream:
        stream.write(json.dumps(run) + '\n')
    print(json.dumps(summarize(BASE, names, selection, projects, network), ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
