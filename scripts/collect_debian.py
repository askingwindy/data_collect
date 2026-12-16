#!/usr/bin/env python3
"""Stratified independent-upstream Debian orig supply experiment, no install/execute."""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
import csv
import gzip
import io
import json
import lzma
from pathlib import Path, PurePosixPath
import random
import re
import sys
import tarfile
import time
import xml.etree.ElementTree as ET
from urllib.parse import urlsplit, urlunsplit
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from datacollect.text import CounterTokens, clean
from datacollect.screening import Candidate, inspect_quality
from datacollect.pipeline import write_once

BASE = ROOT / 'work/net/debian'
SEED = 20261216
BANDS = [('small', 0, 500000, 40), ('medium', 500000, 5000000, 40),
         ('large', 5000000, 15000001, 20)]
EXTENSIONS = {'.py', '.pyi', '.c', '.h', '.cc', '.cpp', '.cxx', '.hpp', '.rs', '.go',
              '.java', '.f', '.f90', '.f95', '.js', '.ts', '.sql', '.s', '.S', '.el',
              '.rb', '.pl', '.pm', '.lua', '.scm', '.lisp', '.ml', '.mli', '.hs',
              '.cs', '.pas', '.p', '.vala', '.m', '.mm', '.y', '.l'}
MAX_MEMBER = 8_000_000
MAX_PROJECT_RAW = 50_000_000
LICENSE = re.compile(r'^(?:(?:.*[-_])?(?:copying\d*|licen[sc]e|copyright|notice)(?:[._-].*)?|(?:bsl|boost)(?:[-_.].*)?)$', re.I)
GENERATED = re.compile(r'automatically generated|generated (?:by|from)|do not edit|machine generated', re.I)
EXTERNAL = re.compile(r'(^|/)(?:third[-_]?party|vendor|vendored|external|gnulib|bundled)(/|$)', re.I)


def save(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + '\n')


def table(path, rows, fields):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('w', newline='') as f:
        writer = csv.DictWriter(f, fields, extrasaction='ignore')
        writer.writeheader()
        writer.writerows(rows)


def identity(homepage):
    """Readable upstream URL identity; no content digest or filename similarity."""
    p = urlsplit(homepage.strip())
    host = (p.hostname or '').lower().removeprefix('www.')
    parts = [x for x in p.path.rstrip('/').split('/') if x]
    if host in {'github.com', 'bitbucket.org'}:
        parts = parts[:2]
    if host == 'gitlab.com' and '-' in parts:
        parts = parts[:parts.index('-')]
    if host in {'sourceforge.net', 'sf.net'} and parts[:1] == ['projects']:
        parts = parts[:2]
    if parts and parts[-1].lower() in {'index.html', 'index.htm', 'index.php'}:
        parts.pop()
    path = '/'.join(parts).removesuffix('.git')
    return host + ('/' + path if path else '')


def paragraphs(path):
    with lzma.open(path, 'rt') as f:
        text = f.read()
    for block in text.split('\n\n'):
        row, key = {}, None
        for line in block.splitlines():
            if line.startswith((' ', '\t')) and key:
                row[key] += '\n' + line.strip()
            elif ': ' in line:
                key, value = line.split(': ', 1)
                row[key] = value
            elif line.endswith(':'):
                key = line[:-1]
                row[key] = ''
        if row:
            yield row


def excluded_projects():
    names = {'kubernetes', 'pytorch', 'tensorflow', 'sympy', 'networkx', 'astropy',
             'sqlalchemy', 'glibc', 'emacs', 'hadoop', 'cpython', 'postgresql', 'redis',
             'typescript', 'django', 'golang', 'git', 'pandas', 'numpy', 'commons-math',
             'catalystwan-v20-16', 'wikiwords'}
    ids = set()
    for path in (ROOT / 'examples').glob('*.csv'):
        with path.open() as f:
            for row in csv.DictReader(f):
                project = row.get('project', '')
                names.add(project.lower().split('/')[-1])
                if '/' in project:
                    ids.add('github.com/' + project.lower())
    # The prior registry random sample is not a new independent upstream.
    summary = ROOT / 'work/scale/registry/summary.json'
    if summary.exists():
        obj = json.loads(summary.read_text())
        def walk(value):
            if isinstance(value, dict):
                for k, v in value.items():
                    if k in {'project', 'name', 'package'} and isinstance(v, str):
                        names.add(v.lower())
                    walk(v)
            elif isinstance(value, list):
                for v in value:
                    walk(v)
        walk(obj)
    return names, ids


def select(index, output):
    excluded, excluded_ids = excluded_projects()
    groups = {}
    package_count = home_count = orig_count = 0
    for row in paragraphs(index):
        package_count += 1
        home = row.get('Homepage', '')
        if not home.startswith(('https://', 'http://')):
            continue
        home_count += 1
        hp = urlsplit(home)
        # A repository owner landing page identifies many projects, not one upstream.
        if hp.hostname in {'github.com', 'www.github.com', 'gitlab.com', 'bitbucket.org'} and len([p for p in hp.path.split('/') if p]) < 2:
            continue
        if identity(home) in {'jgoodies.com'}:
            continue
        archives = []
        for line in row.get('Files', '').splitlines():
            parts = line.split()
            if len(parts) == 3 and re.search(r'\.orig(?:-[^/]+)?\.tar\.(?:gz|xz|bz2|lzma)$', parts[2]):
                # Catalog checksums are deliberately ignored; only source path and length are used.
                archives.append((int(parts[1]), parts[2]))
        if len(archives) != 1:
            continue
        orig_count += 1
        upstream = identity(home)
        if not upstream or row['Package'].lower() in excluded or upstream.lower() in excluded_ids:
            continue
        size, archive = archives[0]
        item = dict(project=row['Package'], upstream=upstream, homepage=home,
                    archive_name=archive, catalog_archive_bytes=size,
                    url='https://deb.debian.org/debian/' + row['Directory'] + '/' + archive,
                    debian_version=row.get('Version'), section=row.get('Section', ''))
        # One representative per canonical upstream, chosen before observing results.
        if upstream not in groups or item['project'] < groups[upstream]['project']:
            groups[upstream] = item
    rng = random.Random(SEED)
    chosen, populations = [], {}
    for band, lo, hi, count in BANDS:
        population = sorted((x for x in groups.values() if lo <= x['catalog_archive_bytes'] < hi),
                            key=lambda x: (x['upstream'], x['project']))
        populations[band] = len(population)
        for row in rng.sample(population, count):
            chosen.append(dict(row, stratum=band, stratum_population=len(population),
                               stratum_sample=count, inclusion_probability=count / len(population)))
    chosen.sort(key=lambda x: (['small', 'medium', 'large'].index(x['stratum']), x['upstream']))
    for n, row in enumerate(chosen, 1):
        row['number'] = n
    output.mkdir(parents=True, exist_ok=True)
    save(output / 'selection.json', dict(seed=SEED, index=str(index.relative_to(ROOT)),
         package_count=package_count, homepage_count=home_count, single_orig_count=orig_count,
         independent_url_identities=len(groups), populations=populations,
         too_large_unmeasured=sum(x['catalog_archive_bytes'] > 15_000_000 for x in groups.values()),
         total_selected_compressed_bytes=sum(x['catalog_archive_bytes'] for x in chosen),
         exclusions=sorted(excluded), selected=chosen,
         rule='Canonical homepage URL identity, one lexicographically first Debian source package per identity; stratified fixed-seed random sample. No result-based replacement. URL identity requires later semantic union review.'))
    return chosen


def get(url, destination, limit, purpose, requests):
    record = dict(url=url, purpose=purpose, transferred_body_bytes=0, started=time.time())
    try:
        if destination.exists():
            raise ValueError('Existing response without reusable request record; preserve original and review source')
        with urlopen(Request(url, headers={'User-Agent': 'DataCollect original-source supply study'}), timeout=35) as r:
            record.update(status=r.status, final_url=r.url, content_type=r.headers.get('Content-Type'))
            chunks = []
            while True:
                chunk = r.read(min(262144, limit - record['transferred_body_bytes'] + 1))
                if not chunk:
                    break
                record['transferred_body_bytes'] += len(chunk)
                chunks.append(chunk)
                if record['transferred_body_bytes'] > limit:
                    write_once(destination.with_name(destination.name + '.partial'), b''.join(chunks))
                    raise ValueError('Body budget exceeded; retained incomplete response separately')
            write_once(destination, b''.join(chunks))
            record['complete'] = True
    except Exception as error:
        record.update(error=type(error).__name__ + ': ' + str(error), complete=False)
    record['seconds'] = round(time.time() - record['started'], 3)
    requests.append(record)
    return record


def direct_url(entry):
    """Only use exact matching release clues; otherwise retain Debian provenance."""
    version = entry['archive_name'].split('_', 1)[1].split('.orig.tar.', 1)[0]
    if re.search(r'(?:dfsg|ds\d?|repack|git|svn|\+|~)', version, re.I):
        return None
    home = urlsplit(entry['homepage'])
    bits = [p for p in home.path.split('/') if p]
    if home.hostname in {'github.com', 'www.github.com'} and len(bits) >= 2:
        repo = '/'.join(bits[:2]).removesuffix('.git')
        return f'https://codeload.github.com/{repo}/tar.gz/refs/tags/v{version}'
    return None


def inventory_archive(path, directory, entry, counter, source_url):
    inventory, items, licenses = [], [], []
    used = 0
    seen, captured = {}, {}
    with tarfile.open(path, mode='r|*') as archive:
        for member in archive:
            if member.name in seen:
                duplicate = dict(path=member.name, bytes=member.size, kind='duplicate_archive_path',
                                 source=False, status='duplicate_path_not_new_sample')
                if member.isfile() and member.size <= MAX_MEMBER:
                    raw = archive.extractfile(member).read()
                    out = directory / 'duplicate-members' / f'{len([x for x in inventory if x.get("kind") == "duplicate_archive_path"])+1}.txt'
                    write_once(out, raw)
                    duplicate['duplicate_raw_path'] = str(out.relative_to(ROOT))
                    first = captured.get(member.name)
                    if first:
                        same = (ROOT / first['raw_path']).read_bytes() == raw
                        duplicate['status'] = 'duplicate_path_identical_body' if same else 'duplicate_path_conflicting_body'
                        first['archive_path_status'] = duplicate['status']
                        save((ROOT / first['raw_path']).parent / 'metadata.json', first)
                inventory.append(duplicate)
                continue
            seen[member.name] = True
            if not member.isfile():
                inventory.append(dict(path=member.name, bytes=member.size, kind=member.type.decode('ascii', 'replace'), source=False))
                continue
            source = PurePosixPath(member.name).suffix in EXTENSIONS
            row = dict(path=member.name, bytes=member.size, kind='file', source=source,
                       status='under_64000' if source and member.size < 64000 else 'not_source')
            if LICENSE.match(PurePosixPath(member.name).name) and member.size <= 1_000_000:
                raw = archive.extractfile(member).read()
                out = directory / 'rights' / f'{len(licenses)+1}.txt'
                out.parent.mkdir(exist_ok=True)
                write_once(out, raw)
                licenses.append(dict(path=member.name, raw_path=str(out.relative_to(ROOT)), bytes=len(raw)))
            if source and member.size >= 64000:
                if member.size > MAX_MEMBER or used + member.size > MAX_PROJECT_RAW:
                    row['status'] = 'unmeasured_member_budget'
                else:
                    used += member.size
                    raw = archive.extractfile(member).read()
                    if len(raw) != member.size:
                        raise ValueError('Incomplete archive member')
                    out = directory / 'samples' / str(len(items)+1)
                    out.mkdir(parents=True, exist_ok=True)
                    write_once(out / 'raw.txt', raw)
                    item = dict(project=entry['project'], upstream=entry['upstream'], path=member.name,
                                raw_path=str((out / 'raw.txt').relative_to(ROOT)), url=source_url,
                                license='pending; see retained archive rights files', raw_bytes=len(raw),
                                generated_hint=bool(GENERATED.search(raw[:16384].decode('utf-8', 'replace'))),
                                external_path_hint=bool(EXTERNAL.search(member.name)),
                                complete=True, tokens=None, clean_path='', review_status='pending')
                    try:
                        text, note = clean(raw)
                        tokens = counter.count(text)
                        # .clean.txt always means full clean text has actually been counted.
                        write_once(out / 'body.clean.txt', text.encode('utf-8'))
                        item.update(tokens=tokens, clean_path=str((out / 'body.clean.txt').relative_to(ROOT)), cleaning=note)
                        row['status'] = 'counted'
                    except (UnicodeError, ValueError) as error:
                        item['error'] = type(error).__name__ + ': ' + str(error)
                        row['status'] = 'clean_failed'
                    save(out / 'metadata.json', item)
                    items.append(item)
                    captured[member.name] = item
            inventory.append(row)
    table(directory / 'inventory.csv', inventory, ['path', 'bytes', 'kind', 'source', 'status', 'duplicate_raw_path'])
    save(directory / 'rights.json', licenses)
    return inventory, items, licenses


def collect(entry, output, counter):
    directory = output / entry['project']
    directory.mkdir(parents=True, exist_ok=True)
    report_path = directory / 'report.json'
    if report_path.exists():
        cached = json.loads(report_path.read_text())
        if any(cached.get(key) != entry.get(key) for key in ('project', 'homepage', 'url', 'archive_name', 'catalog_archive_bytes')):
            raise ValueError('Cached source identity differs; preserve existing report and originals')
        return cached
    requests_path = directory / 'requests.json'
    requests = json.loads(requests_path.read_text()) if requests_path.exists() else []
    expected_requests = {'upstream_homepage': entry['homepage'], 'debian_orig_archive': entry['url'],
                         'direct_upstream_archive': direct_url(entry)}
    if any(r['purpose'] in expected_requests and r['url'] != expected_requests[r['purpose']] for r in requests):
        raise ValueError('Cached request source differs; preserve existing responses')
    report = dict(entry, status='not_started', archive_bytes=0, large_count=0,
                  sampled_count=0, long_count=0, items=[], rights_status='pending', accepted_count=0)
    start = time.time()
    try:
        if not any(x['purpose'] == 'upstream_homepage' for x in requests):
            get(entry['homepage'], directory / 'homepage.html', 1_000_000, 'upstream_homepage', requests)
            save(requests_path, requests)
        home = next(x for x in requests if x['purpose'] == 'upstream_homepage')
        report['homepage_verified_http'] = home.get('status') in {200, 203}  # transport evidence only
        report['homepage_final_url'] = home.get('final_url', '')
        if entry['project'] in {'john', 'hcxtools'}:
            report.update(status='excluded_prohibited_tool',
                          error='Password cracking / attack tooling excluded by procurement content rule; zero yield, no replacement')
            report.update(requests=requests, transferred_body_bytes=sum(x['transferred_body_bytes'] for x in requests),
                          elapsed_seconds=round(time.time()-start, 3))
            save(report_path, report)
            return report
        original = directory / 'archive.tar'
        direct = direct_url(entry)
        if direct and not any(x['purpose'] == 'direct_upstream_archive' for x in requests):
            get(direct, directory / 'upstream.response', min(30_000_000, 2*entry['catalog_archive_bytes']+1_000_000), 'direct_upstream_archive', requests)
            save(requests_path, requests)
        dr = next((x for x in requests if x['purpose'] == 'direct_upstream_archive'), {})
        if dr.get('complete') and tarfile.is_tarfile(directory / 'upstream.response'):
            source_path, source_url = directory / 'upstream.response', dr['final_url']
            report['source_kind'] = 'direct_upstream_release_tag_archive'
            report['repack_risk'] = 'Git tag archive, not proved identical to Debian orig; provenance retained independently'
        else:
            if not any(x['purpose'] == 'debian_orig_archive' for x in requests):
                get(entry['url'], original, entry['catalog_archive_bytes']+1, 'debian_orig_archive', requests)
                save(requests_path, requests)
            rr = next(x for x in requests if x['purpose'] == 'debian_orig_archive')
            if not rr.get('complete'):
                raise ValueError('Debian archive download failed; no replacement project')
            source_path, source_url = original, rr['final_url']
            report['source_kind'] = 'debian_official_orig_distribution'
            report['repack_risk'] = ('explicit_repack_version' if re.search(r'dfsg|\+ds|repack', entry['archive_name'], re.I)
                                     else 'orig filename does not prove unmodified upstream; rights and repackage review pending')
        report['archive_bytes'] = source_path.stat().st_size
        inv, items, licenses = inventory_archive(source_path, directory, entry, counter, source_url)
        report.update(status='inventoried', archive_url=source_url, items=items,
                      member_count=len(inv), source_count=sum(x['source'] for x in inv),
                      large_count=sum(x['source'] and x['bytes'] >= 64000 for x in inv),
                      sampled_count=len(items), counted_count=sum(x['tokens'] is not None for x in items),
                      long_count=sum(x['tokens'] is not None and x['tokens'] >= 32768 for x in items),
                      omitted_count=sum(x.get('status') == 'unmeasured_member_budget' for x in inv),
                      license_files=len(licenses))
    except Exception as error:
        report.update(status='failed', error=type(error).__name__ + ': ' + str(error))
    report.update(requests=requests, transferred_body_bytes=sum(x['transferred_body_bytes'] for x in requests),
                  elapsed_seconds=round(time.time()-start, 3))
    save(report_path, report)
    return report


def summarize(output, reports):
    projects = sorted(reports, key=lambda x: x['number'])
    table(output / 'projects.csv', projects, ['number', 'project', 'upstream', 'homepage', 'stratum',
          'stratum_population', 'stratum_sample', 'inclusion_probability', 'status', 'archive_bytes',
          'large_count', 'sampled_count', 'counted_count', 'long_count', 'omitted_count', 'source_kind',
          'repack_risk', 'homepage_verified_http', 'catalog_upstream', 'upstream_family', 'identity_status',
          'identity_evidence', 'rights_status', 'accepted_count', 'transferred_body_bytes', 'error'])
    items = [item for project in projects for item in project.get('items', [])]
    table(output / 'items.csv', items, ['project', 'upstream', 'path', 'raw_path', 'clean_path', 'tokens',
          'license', 'url', 'raw_bytes', 'generated_hint', 'external_path_hint', 'complete', 'review_status', 'error'])
    selection = json.loads((output / 'selection.json').read_text())
    summary = dict(projects=len(projects), statuses=dict(Counter(p['status'] for p in projects)),
                   original_members=len(items), counted=sum(x['tokens'] is not None for x in items),
                   long_count=sum(x['tokens'] is not None and x['tokens'] >= 32768 for x in items),
                   transferred_body_bytes=sum(p['transferred_body_bytes'] for p in projects),
                   request_count=sum(len(p['requests']) for p in projects),
                   source_kinds=dict(Counter(p.get('source_kind', '') for p in projects)),
                   zero_large_projects=sum(p['large_count'] == 0 for p in projects),
                   zero_long_projects=sum(p['long_count'] == 0 for p in projects),
                   omitted_large_members=sum(p.get('omitted_count', 0) for p in projects),
                   accepted_delivery_count=0)
    summary['strata'] = {band: dict(projects=sum(p['stratum'] == band for p in projects),
          large_count=sum(p['large_count'] for p in projects if p['stratum'] == band),
          long_count=sum(p['long_count'] for p in projects if p['stratum'] == band),
          transferred_body_bytes=sum(p['transferred_body_bytes'] for p in projects if p['stratum'] == band))
          for band, _, _, _ in BANDS}
    save(output / 'summary.json', summary)
    text = '# Debian 独立上游随机实采\n\n'
    text += '固定种子 20261216；先依规范化 Homepage 身份归并，同一身份只取按源包名排序第一项。排除历史采集项目后抽样，未按产量补位。URL 归并不能替代人工判定独立性，跨渠道并集由主任务复查。\n\n'
    text += f'目录源包 {selection["package_count"]}，HTTP(S)主页 {selection["homepage_count"]}，单一 orig 归档 {selection["single_orig_count"]}，排除历史后主页身份 {selection["independent_url_identities"]}。分层总体 {selection["populations"]}；小/中/大分别抽40/40/20，上界0.5/5/15 MB，层内概率见 projects.csv。>15MB 共 {selection["too_large_unmeasured"]} 个身份未测；多 orig 分件源包未纳入。\n\n'
    text += '主页实际GET证据保存 requests.json 与 homepage.html；HTTP可达只证明传输，不代表人工核权。可由主页与发行名确定的 GitHub v标签优先直接取原站，失败退回 Debian 官方 orig；来源与重打包风险逐项目保留。版本仅为上游定位信息，不用于本地版本体系。Debian orig 不冒充上游首发，dfsg/ds 明示及未明示重新打包风险均保留待核。\n\n'
    text += '逐包读取完整归档成员目录；原生源码扩展名见脚本。>=64000字节源码尽取，单成员8MB、单项目原始源码50MB，超限逐路径记 unmeasured_member_budget，不截取，不拼接。原样存 raw.txt，复用 datacollect.text.clean 与本地 Qwen2.5 tokenizer 全文计数，成功计数才写 body.clean.txt。许可原件单独留存，未执行/安装对象。失败原记录保留，恢复运行沿用同一项目与请求。\n\n'
    text += f'截至本次汇总：{json.dumps(summary, ensure_ascii=False)}。这是长度与成本实测；禁收、技术深度、隐私剩余项、许可与署名冲突、全局同文及相似性均须后续独立复核。正式净留存和采购验收均为0，达长不是合格数。流量是记录到的响应正文，不含TLS/HTTP头；失败响应的错误页未读取字节不估算。目录缓存的下载成本归历史轮，不重复计入。\n'
    text += '\n身份补核保留目录声明身份 catalog_upstream 与包内/原站核实身份 upstream；upstream_family 提醒派生绑定/分叉须归回原始代码家族。特殊网页与包内上下文见对应项目 identity.json、identity-page.html、context/。未对全部普通主页做人工核权。单个 Debian 源包有时仅含上游一个子组件，该范围的零产和产量不能解释为整个上游总供给。初次抽中记录及联网前资格修正保留在 selection.json，未按下载、长度或质量结果替换。\n'
    text += '\n抽样框限制：冻结时GitLab按前两层URL命名空间归并，可能把同一子组织的多个独立项目过度合并。后续已用具体项目网页修正抽中对象身份，但保留原抽样框与概率，不把该分母宣称为实际独立项目总数。跨平台别名、分叉、绑定和捆绑实现仍需联合归并。因此分层比例只描述本次操作抽样框，不宜直接外推独立上游总体。\n'
    text += '\n全部271份达长对象的机器辅助审读索引见 review.csv 和各自 review.json；工程优先仅表示有函数/控制流线索，非独立质审结论。Qt TS以完整XML解析的根及message/translation元素确认，与真正TypeScript区分。生成、数字表、长十六进制、捆绑依赖、模板等保留可读行号证据，未自动删除或压低原始达长数。缺独立许可证的14个发行件另取对应Debian源码包copyright，材料保留不代表训练使用权已获确认。\n'
    (output / 'README.md').write_text(text)


def resolve_identities(output):
    """Resolve observed shared-homepage ambiguity using native metadata and primary pages."""
    corrections = {
        'rust-servo-fontconfig-sys': ('https://github.com/servo/libfontconfig/', 'fontconfig.org',
             'Native Cargo.toml repository names servo/libfontconfig; README identifies Fontconfig. Rust bindings/fork are not a new root code family.'),
        'libflexdock-java': ('https://gitlab.com/scilab/forge/flexdock', 'gitlab.com/scilab/forge/flexdock',
             'Specific Flexdock project within Scilab Forge; primary project page identifies import from historical Flexdock forge.'),
        'libjogl2-java': ('https://jogamp.org/jogl/doc/HowToBuild.html', 'jogamp.org/jogl',
             'Primary JOGL build page names canonical git://jogamp.org/srv/scm/jogl.git; JogAmp shared home covers other projects too.')}
    reports = []
    for report_path in output.glob('*/report.json'):
        report = json.loads(report_path.read_text())
        name = report['project']
        directory = report_path.parent
        if name in corrections:
            url, family, reason = corrections[name]
            requests = report['requests']
            if not any(x['purpose'] == 'specific_project_identity' for x in requests):
                get(url, directory / 'identity-page.html', 1_000_000, 'specific_project_identity', requests)
                save(directory / 'requests.json', requests)
            contexts = []
            archive_path = directory / ('upstream.response' if report['source_kind'] == 'direct_upstream_release_tag_archive' else 'archive.tar')
            with tarfile.open(archive_path, 'r|*') as archive:
                for member in archive:
                    base = PurePosixPath(member.name).name
                    if (member.isfile() and member.size <= 100_000 and len(member.name.split('/')) <= 3
                            and (base in {'Cargo.toml', 'Cargo.toml.orig', 'pom.xml', 'build.xml'} or base.lower().startswith('readme'))):
                        raw = archive.extractfile(member).read()
                        out = directory / 'context' / f'{len(contexts)+1}.txt'
                        out.parent.mkdir(exist_ok=True)
                        write_once(out, raw)
                        contexts.append(dict(path=member.name, raw_path=str(out.relative_to(ROOT)), bytes=len(raw)))
            resolved = identity(url)
            if name == 'libjogl2-java':
                resolved = 'jogamp.org/jogl'
            report.setdefault('catalog_upstream', report['upstream'])
            report.update(upstream=resolved, upstream_family=family, identity_status='specific_project_evidence_retained',
                          identity_evidence=url, identity_note=reason,
                          transferred_body_bytes=sum(x['transferred_body_bytes'] for x in requests))
            for item in report['items']:
                item['upstream'] = resolved
                metadata = ROOT / item['raw_path']
                save(metadata.parent / 'metadata.json', item)
            save(directory / 'identity.json', dict(catalog_upstream=report['catalog_upstream'],
                 resolved_upstream=resolved, upstream_family=family, url=url, reason=reason,
                 contexts=contexts, request=next(x for x in requests if x['purpose'] == 'specific_project_identity')))
            save(report_path, report)
        reports.append(report)
    summarize(output, reports)


def enrich_rights(output):
    reports = {p.parent.name: (p, json.loads(p.read_text())) for p in output.glob('*/report.json')}
    missing = {name for name, (_, report) in reports.items() if not report.get('license_files')}
    for source in paragraphs(ROOT / 'work/scale/catalogs/Sources.xz'):
        name = source.get('Package')
        if name not in missing:
            continue
        report_path, report = reports[name]
        directory = report_path.parent
        choices = []
        for line in source.get('Files', '').splitlines():
            parts = line.split()
            if len(parts) == 3 and ('.debian.tar.' in parts[2] or parts[2].endswith('.diff.gz')):
                choices.append((int(parts[1]), parts[2]))
        if not choices:
            continue
        size, filename = choices[0]
        url = 'https://deb.debian.org/debian/' + source['Directory'] + '/' + filename
        requests = report['requests']
        if not any(x['purpose'] == 'debian_copyright_material' for x in requests):
            get(url, directory / 'debian-copyright-source', min(size + 1, 2_000_000), 'debian_copyright_material', requests)
            save(directory / 'requests.json', requests)
        request = next(x for x in requests if x['purpose'] == 'debian_copyright_material')
        clue = dict(url=url, request=request, status='download_failed', rights_status='pending; copyright notice is not rights acceptance')
        if request.get('complete'):
            archive_path = directory / 'debian-copyright-source'
            if '.debian.tar.' in filename:
                with tarfile.open(archive_path, 'r|*') as archive:
                    for member in archive:
                        if member.isfile() and member.name.rstrip('/').endswith('debian/copyright') and member.size <= 1_000_000:
                            path = directory / 'debian-copyright.txt'
                            write_once(path, archive.extractfile(member).read())
                            clue.update(status='notice_retained', path=str(path.relative_to(ROOT)), archive_path=member.name)
                            report['debian_copyright_path'] = str(path.relative_to(ROOT))
            else:
                path = directory / 'debian-copyright.diff.txt'
                with gzip.open(archive_path, 'rb') as stream:
                    raw = stream.read(2_000_001)
                if len(raw) <= 2_000_000:
                    write_once(path, raw)
                    clue.update(status='patch_retained_for_notice_review', path=str(path.relative_to(ROOT)))
                    report['debian_copyright_path'] = str(path.relative_to(ROOT))
        report['transferred_body_bytes'] = sum(x['transferred_body_bytes'] for x in requests)
        save(directory / 'copyright-evidence.json', clue)
        save(report_path, report)
    summarize(output, [report for _, report in reports.values()])


def review_items(output):
    rows = []
    priority_audit = []
    for report_path in sorted(output.glob('*/report.json')):
        report = json.loads(report_path.read_text())
        directory = report_path.parent
        rights = json.loads((directory / 'rights.json').read_text())
        licence_paths = [x['raw_path'] for x in rights]
        if report.get('debian_copyright_path'):
            licence_paths.append(report['debian_copyright_path'])
        for item in report['items']:
            if item.get('tokens') is None or item['tokens'] < 32768:
                continue
            # After offline scope audit, never attach a sibling component's licence.
            if rights and all('scope_prefix' in r for r in rights):
                licence_paths = [r['raw_path'] for r in applicable_licenses(item['path'], rights)]
                if report.get('debian_copyright_path'):
                    licence_paths.append(report['debian_copyright_path'])
            text = (ROOT / item['clean_path']).read_text()
            result = inspect_quality(Candidate(ref=item['clean_path'], text=text,
                source={'project': item['project'], 'path': item['path']}, tokens=item['tokens']))
            counts = result['counts']
            risks = [x['rule'] for x in result['findings']]
            evidence = [{'rule': x['rule'], 'line_ranges': x['line_ranges']} for x in result['findings']]
            lines = text.splitlines()
            controls = [n for n, line in enumerate(lines, 1) if re.search(r'\b(?:if|for|while|switch|try|catch|match|case)\s*[( {]', line)]
            functions = [n for n, line in enumerate(lines, 1) if re.search(r'^\s*(?:(?:async\s+)?def\s+\w+|func\s+|(?:[\w:*&<>]+\s+)+\w+\s*\([^;]*\)\s*(?:const\s*)?\{)', line)]
            external = bool(EXTERNAL.search(item['path']))
            testing = bool(re.search(r'(^|/)(?:tests?|testing|testdata|testsuite|examples?|demos?)(/|$)', item['path'], re.I))
            testing = testing or bool(re.search(r'_test\.(?:go|rs|py)$', item['path']))
            origin_clues = []
            origin_patterns = [
                ('khronos_opencl_bindings', r'The Khronos Group|OpenCL C\+\+ bindings', 'Khronos OpenCL bindings'),
                ('half_precision_library', r'half - IEEE 754-based half-precision floating point library', 'half library'),
                ('stb_image_library', r'stb_image - v\d', 'stb_image / nothings.org/stb'),
                ('google_cpplint', r'Copyright \(c\) 2009 Google Inc', 'Google cpplint / styleguide'),
                ('scintilla_component', r'Scintilla source code edit control', 'Scintilla'),
                ('jspdf_component', r'jsPDF - PDF Document creation from JavaScript', 'jsPDF'),
                ('dcraw_inherited_source', r'LibRaw uses code from dcraw\.c', 'dcraw inherited implementation'),
            ]
            for rule, pattern, owner in origin_patterns:
                positions = [n for n, line in enumerate(lines, 1) if n <= 200 and re.search(pattern, line)]
                if positions:
                    risks.append('external_origin_' + rule)
                    origin_clues.append(dict(rule=rule, source_component=owner, line_numbers=positions))
            if '/easel/' in item['path'] and '#include "easel.h"' in text[:12000]:
                risks.append('separately_bundled_easel_component')
                origin_clues.append(dict(rule='easel_component', source_component='Easel sequence analysis library',
                    line_numbers=[n for n, line in enumerate(lines, 1) if '#include "easel.h"' in line]))
            if item.get('archive_path_status'):
                risks.append(item['archive_path_status'])
            xml_translation = False
            if '<TS' in text[:2000] and '<message' in text:
                try:
                    root = ET.fromstring(text)
                    xml_translation = root.tag == 'TS'
                    if xml_translation:
                        evidence.append(dict(rule='qt_translation_xml', root_tag=root.tag,
                                             message_elements=sum(1 for _ in root.iter('message')),
                                             translation_elements=sum(1 for _ in root.iter('translation'))))
                except ET.ParseError:
                    risks.append('xml_like_parse_failed')
            if xml_translation:
                status, reason = '非实现', '完整XML根为TS，主体为message/translation条目；这是Qt翻译目录，不是TypeScript代码'
                risks.append('qt_translation_xml')
            else:
                if external:
                    risks.append('bundled_dependency_path')
                if testing:
                    risks.append('test_fixture_or_example_path')
                if re.search(r'\.min\.[jt]s$|(^|/)(?:dist|bundle)(/|\.)', item['path'], re.I):
                    risks.append('distribution_bundle_path')
                if re.search(r'webpackBootstrap|webpackUniversalModuleDefinition|browserify', text[:30000]):
                    risks.append('bundler_marker')
                if counts['longest_physical_line_bytes'] >= 64000:
                    risks.append('very_long_physical_line')
                if risks:
                    status, reason = '待核', '命中可读质量/来源提示，需区分原生实现与生成物、表、依赖、测试数据；不据路径自动剔除'
                elif len(functions) >= 2 and len(controls) >= 10:
                    status, reason = '工程优先', '完整原生单文件，有多处函数定义及控制流程词法证据；优先独立审读，尚未确认技术深度与核权'
                else:
                    status, reason = '待核', '达长但词法证据不足以确认复杂工程实现；须审读职责与跨函数关系'
            evidence.append(dict(rule='implementation_lexical_clues', function_lines=functions[:100],
                                 function_count=len(functions), control_lines=controls[:100], control_count=len(controls),
                                 inspection_positions=[1, max(1, len(lines)//2), max(1, len(lines))]))
            evidence.extend(origin_clues)
            result.update(review_status=status, reason=reason, risks=risks, evidence=evidence,
                          license_basis=licence_paths, rights_status='pending', accepted=False)
            quality_path = (ROOT / item['raw_path']).parent / 'review.json'
            save(quality_path, result)
            # Preserve the observed original 52-item lexical-priority set as a review audit,
            # with external-origin/header corrections rather than relabelling the history.
            prior_risks = [x for x in risks if not x.startswith('external_origin_') and x != 'separately_bundled_easel_component']
            if re.search(r'_test\.(?:go|rs|py)$', item['path']) and not re.search(r'(^|/)(?:tests?|testing|testdata|testsuite|examples?|demos?)(/|$)', item['path'], re.I):
                prior_risks = [x for x in prior_risks if x != 'test_fixture_or_example_path']
            if not prior_risks and len(functions) >= 2 and len(controls) >= 10:
                notice_lines = [n for n, line in enumerate(lines, 1) if n <= 200 and re.search(r'copyright|licen[sc]e|https?://|source code', line, re.I)]
                priority_audit.append(dict(project=item['project'], path=item['path'], tokens=item['tokens'],
                    initial_status='工程优先', revised_status=status, origin_risks=';'.join(risks),
                    origin_evidence=json.dumps(origin_clues, ensure_ascii=False),
                    notice_line_numbers=json.dumps(notice_lines), license_basis=';'.join(licence_paths),
                    review_path=str(quality_path.relative_to(ROOT)),
                    note='Checked complete-file quality evidence plus header/source/notice clues; no independent human acceptance. No original changed.'))
            rows.append(dict(project=item['project'], upstream=item['upstream'], path=item['path'],
                tokens=item['tokens'], review_status=status, reason=reason, risks=';'.join(risks),
                license_basis=';'.join(licence_paths) or 'missing standalone notice; original header/member and official source need review',
                license_risk='scope, attribution/privacy conflict and training use unresolved; no rights acceptance',
                numeric_dense_share=counts['numeric_dense_byte_share'], generated_marker_lines=counts['explicit_generated_marker_lines'],
                function_markers=len(functions), control_markers=len(controls),
                raw_path=item['raw_path'], clean_path=item['clean_path'], review_path=str(quality_path.relative_to(ROOT)),
                source_kind=report['source_kind'], repack_risk=report['repack_risk']))
    table(output / 'review.csv', rows, ['project', 'upstream', 'path', 'tokens', 'review_status', 'reason', 'risks',
          'license_basis', 'license_risk', 'numeric_dense_share', 'generated_marker_lines', 'function_markers',
          'control_markers', 'raw_path', 'clean_path', 'review_path', 'source_kind', 'repack_risk'])
    table(output / 'priority-origin-audit.csv', priority_audit, ['project', 'path', 'tokens', 'initial_status',
          'revised_status', 'origin_risks', 'origin_evidence', 'notice_line_numbers', 'license_basis', 'review_path', 'note'])
    save(output / 'review-summary.json', dict(long_count=len(rows), statuses=dict(Counter(x['review_status'] for x in rows)),
         risk_counts=dict(Counter(r for x in rows for r in x['risks'].split(';') if r)), accepted_count=0,
         caveat='Machine-assisted evidence triage, not independent human review or net acceptance. Cross-project duplicates preserved for union screening.'))


def archive_name_parts(name):
    return PurePosixPath(name).parts


def license_scope(name, root):
    parts = archive_name_parts(name)
    parent = parts[:-1]
    return dict(scope_kind='project_root' if parent == archive_name_parts(root) else 'subtree_only',
                scope_prefix='/'.join(parent), scope_basis='Notice location only; file headers and explicit exceptions override; not a rights approval')


def applicable_licenses(member_path, rights):
    parts = archive_name_parts(member_path)
    matches = [r for r in rights if parts[:len(archive_name_parts(r['scope_prefix']))] == archive_name_parts(r['scope_prefix'])]
    if not matches:
        return []
    depth = max(len(archive_name_parts(r['scope_prefix'])) for r in matches)
    return [r for r in matches if len(archive_name_parts(r['scope_prefix'])) == depth]


def technical_address_anonymization_lines(original_lines, clean_lines):
    return [n for n, (raw, final) in enumerate(zip(original_lines, clean_lines), 1)
            if raw != final and 'ANON_EMAIL_' in final
            and re.search(r'<\s+0[xX][0-9a-fA-F]+\s+at\s+\w+\.\w+', raw)]


def project_archive_root(items, regular_paths):
    roots = {archive_name_parts(i['path'])[0] for i in items if len(archive_name_parts(i['path'])) > 1}
    if len(roots) == 1:
        return next(iter(roots))
    first = archive_name_parts(regular_paths[0]) if regular_paths else ()
    return first[0] if len(first) > 1 and all(archive_name_parts(n)[:1] == first[:1] for n in regular_paths) else ''


def audit_licenses(output):
    """Offline correction of notice discovery and location scope, preserving original evidence."""
    with (output / 'review.csv').open() as stream:
        priority = [r for r in csv.DictReader(stream) if r['review_status'] == '工程优先']
    rows, scope_rows = [], []
    for report_path in sorted(output.glob('*/report.json')):
        report = json.loads(report_path.read_text())
        directory = report_path.parent
        rights = json.loads((directory / 'rights.json').read_text())
        lookup = {r['path']: r for r in rights}
        archive_path = directory / ('upstream.response' if report['source_kind'] == 'direct_upstream_release_tag_archive' else 'archive.tar')
        with (directory / 'inventory.csv').open() as f:
            regular = [r['path'] for r in csv.DictReader(f) if r.get('kind') == 'file']
        root = project_archive_root(report['items'], regular)
        for right in rights:
            right.update(license_scope(right['path'], root))
        with tarfile.open(archive_path, 'r|*') as archive:
            for member in archive:
                parts = archive_name_parts(member.name)
                if not member.isfile() or not parts:
                    continue
                is_notice = bool(LICENSE.match(parts[-1])) or any(p.lower() in {'licenses', 'licences'} for p in parts[:-1])
                if member.size > 1_000_000 or not is_notice:
                    continue
                raw = archive.extractfile(member).read()
                if member.name in lookup:
                    right = lookup[member.name]
                    if (ROOT / right['raw_path']).read_bytes() != raw:
                        raise ValueError('Existing licence differs from retained archive; preserve and review')
                    continue
                number = max([int(Path(r['raw_path']).stem) for r in rights] + [0]) + 1
                path = directory / 'rights' / f'{number}.txt'
                write_once(path, raw)
                right = dict(path=member.name, raw_path=str(path.relative_to(ROOT)), bytes=len(raw),
                             discovery='offline retained archive; extended delimiter/notice-name matching', **license_scope(member.name, root))
                rights.append(right)
                lookup[member.name] = right
        save(directory / 'rights.json', rights)
        scope_rows.extend(dict(project=report['project'], **right) for right in rights)
        for item in report['items']:
            chosen = next((r for r in priority if r['raw_path'] == item['raw_path']), None)
            if not chosen:
                continue
            raw = (ROOT / item['raw_path']).read_bytes().decode('utf-8-sig').replace('\r\n', '\n').replace('\r', '\n')
            text = (ROOT / item['clean_path']).read_text()
            original_lines, clean_lines = raw.splitlines(), text.splitlines()
            changed = [n for n, (a, b) in enumerate(zip(original_lines, clean_lines), 1) if a != b]
            if len(original_lines) != len(clean_lines):
                changed.append(min(len(original_lines), len(clean_lines))+1)
            notice_lines = [n for n, line in enumerate(original_lines, 1) if n <= 200 and re.search(r'copyright|licen[sc]e|all rights reserved|redistribution|permission is hereby', line, re.I)]
            notice_changed = [n for n in changed if any(abs(n-k) <= 3 for k in notice_lines)]
            semantic_damage = technical_address_anonymization_lines(original_lines, clean_lines)
            nearest = applicable_licenses(item['path'], rights)
            direct = report['source_kind'] == 'direct_upstream_release_tag_archive'
            header_notice = bool(notice_lines)
            third_party_flags = chosen['risks']
            if '/textengines/mathml/' in item['path'] and any('qtmmlwidget-license' in r['path'] for r in nearest):
                third_party_flags = ';'.join(filter(None, [third_party_flags, 'Qt_MathML_component_separate_notice']))
            strict = direct and bool(nearest) and header_notice and not notice_changed and not third_party_flags and not semantic_damage
            if semantic_damage:
                status = 'pending_cleaning_semantic_damage'
                reason = '技术注释中的十六进制地址与函数边界被误判邮箱并改写；不是实际隐私信息，现正文不可作为完整语义保留候选'
            elif strict:
                status = 'direct_header_and_nearest_notice_candidate'
                reason = '直接上游归档、文件头声明、最近根/子树许可原件均留存；声明未被清洗修改；仍须核权与独立质审'
            elif direct and nearest and not notice_changed:
                status = 'direct_root_notice_candidate_header_gap'
                reason = '直接上游归档及根许可可核实，文件头无独立版权/许可声明；不能声称文件头许可链完整'
            else:
                status = 'pending_notice_or_origin_or_anonymization'
                reason = 'Debian orig仍须原站发行件/路径对应补证' if not direct else '许可适用或声明清洗改动仍待解决'
                if notice_changed:
                    reason += '；匿名化改到了版权/许可声明附近，署名义务冲突待确认'
                if not nearest:
                    reason += '；未找到位于该成员祖先目录的许可材料，不能借用其它子树许可证'
            rows.append(dict(project=item['project'], path=item['path'], tokens=item['tokens'], source_kind=report['source_kind'],
                status=status, reason=reason, raw_path=item['raw_path'], clean_path=item['clean_path'],
                nearest_notice_paths=';'.join(r['path'] for r in nearest),
                nearest_notice_raw_paths=';'.join(r['raw_path'] for r in nearest),
                scope_kinds=';'.join(r['scope_kind'] for r in nearest),
                header_notice_lines=json.dumps(notice_lines), changed_lines=json.dumps(changed),
                notice_changed_lines=json.dumps(notice_changed), full_body_unchanged=raw == text,
                notice_unchanged=not notice_changed, inline_header_notice=header_notice,
                third_party_flags=third_party_flags, semantic_damage_lines=json.dumps(semantic_damage), archive_url=report.get('archive_url',''),
                catalog_url=report['url'], homepage=report['homepage'], rights_status='pending; no training-use acceptance'))
    table(output / 'license-scope.csv', scope_rows, ['project', 'path', 'raw_path', 'bytes', 'scope_kind', 'scope_prefix', 'scope_basis', 'discovery'])
    fields = ['project', 'path', 'tokens', 'source_kind', 'status', 'reason', 'nearest_notice_paths', 'nearest_notice_raw_paths',
              'scope_kinds', 'header_notice_lines', 'changed_lines', 'notice_changed_lines', 'full_body_unchanged', 'notice_unchanged',
              'inline_header_notice', 'third_party_flags', 'raw_path', 'clean_path', 'archive_url', 'catalog_url', 'homepage', 'rights_status']
    fields.insert(fields.index('third_party_flags')+1, 'semantic_damage_lines')
    table(output / 'priority-license-review.csv', rows, fields)
    save(output / 'license-summary.json', dict(projects=100, retained_notices=len(scope_rows), priority_count=len(rows),
         statuses=dict(Counter(r['status'] for r in rows)), original_bodies_changed=False,
         requests_added=0, caveat='Offline archive/file-header/location evidence; location scope is provisional and explicit per-file terms override.'))


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--select-only', action='store_true')
    p.add_argument('--workers', type=int, default=4)
    p.add_argument('--resolve-identities', action='store_true')
    p.add_argument('--enrich-rights', action='store_true')
    p.add_argument('--review', action='store_true')
    p.add_argument('--audit-licenses', action='store_true')
    p.add_argument('--output', type=Path, default=BASE)
    args = p.parse_args()
    if args.audit_licenses:
        audit_licenses(args.output)
        return
    if args.enrich_rights:
        enrich_rights(args.output)
        return
    if args.review:
        review_items(args.output)
        return
    if args.resolve_identities:
        resolve_identities(args.output)
        return
    selection_path = args.output / 'selection.json'
    entries = json.loads(selection_path.read_text())['selected'] if selection_path.exists() else select(ROOT / 'work/scale/catalogs/Sources.xz', args.output)
    if args.select_only:
        print('Selected', len(entries), 'archives;', sum(x['catalog_archive_bytes'] for x in entries), 'catalog bytes')
        return
    counter = CounterTokens(ROOT / 'work/models/qwen2.5.json')
    reports = []
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        jobs = {pool.submit(collect, x, args.output, counter): x for x in entries}
        for future in as_completed(jobs):
            try:
                report = future.result()
            except ValueError as error:
                entry = jobs[future]
                report = dict(entry, status='cached_source_conflict', error=str(error), archive_bytes=0,
                              large_count=0, sampled_count=0, long_count=0, items=[], requests=[],
                              transferred_body_bytes=0)
                # The conflicted cached report/originals remain untouched; other projects continue.
                save(args.output / entry['project'] / 'source-conflict.json', dict(entry=entry, error=str(error)))
            reports.append(report)
            summarize(args.output, reports)
            print(len(reports), report['project'], report['status'], report['large_count'], report['long_count'], flush=True)


if __name__ == '__main__':
    main()
