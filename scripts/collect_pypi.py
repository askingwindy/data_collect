#!/usr/bin/env python3
"""Random independent-upstream PyPI field measurement. Treat every archive as data."""
import argparse
import csv
import gzip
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
from pathlib import Path, PurePosixPath

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts.probe_registry import (archive_inventory, metadata, normalized, path_risks,
                                    selected_bodies, size_band)
from datacollect.pipeline import write_once
from datacollect.screening import Candidate, inspect_quality
from datacollect.store import ROOT, WORK
from datacollect.text import CounterTokens, clean

BASE = WORK / 'net/pypi'
SEED = 2026121601
TOTAL_CAP = 350_000_000
ARCHIVE_CAP = 25_000_000
MEMBER_CAP = 5_000_000
UA = 'DataCollect-independent-upstream-field-measurement'


def save(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + '.writing')
    temporary.write_text(json.dumps(data, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    temporary.replace(path)


def canonical(url):
    """Normalize source identity using publisher paths, never content signatures."""
    try:
        parsed = urllib.parse.urlsplit(url.strip())
        host = (parsed.hostname or '').lower().removeprefix('www.')
        parts = [p for p in parsed.path.strip('/').split('/') if p]
        if parsed.scheme not in ('http', 'https') or not host:
            return None
        if host in ('github.com', 'bitbucket.org'):
            if len(parts) < 2 or parts[0].lower() in ('orgs', 'users', 'topics', 'search', 'features'):
                return None
            return host + '/' + '/'.join(parts[:2]).removesuffix('.git').lower()
        if host == 'gitlab.com':
            if len(parts) < 2:
                return None
            parts = parts[:parts.index('-')] if '-' in parts else parts
            return host + '/' + '/'.join(parts).removesuffix('.git').lower()
        if host in ('pypi.org', 'python.org', 'docs.python.org', 'google.com', 'github.com',
                    'readthedocs.org', 'readthedocs.io', 'localhost'):
            return None
        # Hosted project docs/homepages have unique paths or subdomains; generic host roots do not.
        if host in ('github.io', 'sourceforge.net', 'bitbucket.io') and not parts:
            return None
        return host + ('/' + '/'.join(parts) if parts else '')
    except (ValueError, AttributeError):
        return None


def source_choices(info):
    links = dict(info.get('project_urls') or {})
    if info.get('home_page'):
        links.setdefault('Homepage', info['home_page'])
    choices = []
    for label, url in links.items():
        key = canonical(url) if isinstance(url, str) else None
        if not key:
            continue
        repo = key.split('/')[0] in ('github.com', 'gitlab.com', 'bitbucket.org')
        rank = (0 if re.search('source|repository|code', label, re.I) else 1 if repo else
                2 if re.search('home', label, re.I) else 3)
        if rank == 3:
            continue
        choices.append((rank, label, url, key))
    return sorted(choices)


def project_specific_homepage(upstream, name):
    """A publisher's generic company/portal root is not a unique project homepage."""
    if '/' in upstream:
        return True
    project = normalized(name).replace('-', '')
    generic = {'com', 'org', 'net', 'io', 'co', 'uk', 'ai', 'dk', 'dev', 'app'}
    return any(len(label) >= 3 and label not in generic and label in project
               for label in upstream.split('.'))


def prior_exclusions():
    names, upstreams = set(), set()
    for path in (WORK / 'scale/registry/projects').glob('*.json'):
        row = json.loads(path.read_text())
        names.add(normalized(row.get('name') or path.stem))
        for url in row.get('source_urls', {}).values():
            if canonical(url):
                upstreams.add(canonical(url))
    for path in (ROOT / 'examples').glob('*.csv'):
        with path.open(newline='', encoding='utf-8') as stream:
            for row in csv.DictReader(stream):
                project = row.get('project', '')
                if '/' in project:
                    upstreams.add('github.com/' + project.lower().strip('/'))
                for key in ('url', 'rights_url'):
                    origin = canonical(row.get(key, ''))
                    if origin and origin.startswith(('github.com/', 'gitlab.com/', 'bitbucket.org/')):
                        upstreams.add(origin)
    upstreams.update({'github.com/kubernetes/kubernetes', 'github.com/pytorch/pytorch',
                      'sourceware.org/glibc', 'www.gnu.org/software/emacs', 'gnu.org/software/emacs',
                      'github.com/emacs-mirror/emacs', 'github.com/apache/hadoop',
                      'github.com/bminor/glibc', 'github.com/python/cpython'})
    return names, upstreams


class Network:
    def __init__(self, base):
        self.base = base
        base.mkdir(parents=True, exist_ok=True)
        path = base / 'requests.jsonl'
        self.used = sum(r.get('transferred_body_bytes', 0) for r in
                        [json.loads(s) for s in path.read_text().splitlines()] if path.exists()) if path.exists() else 0

    def request(self, url, purpose, limit=2_000_000, head=False):
        record = dict(url=url, purpose=purpose, method='HEAD' if head else 'GET',
                      transferred_body_bytes=0, time=time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime()))
        data = b''
        try:
            ledger = self.base / 'requests.jsonl'
            if ledger.exists():
                self.used = sum(json.loads(line).get('transferred_body_bytes', 0) for line in ledger.read_text().splitlines())
            if self.used >= TOTAL_CAP and not head:
                raise ValueError('total_body_budget_exhausted')
            headers = {'User-Agent': UA, 'Accept-Encoding': 'gzip' if purpose == 'metadata' else 'identity'}
            request = urllib.request.Request(url, headers=headers, method='HEAD' if head else 'GET')
            with urllib.request.urlopen(request, timeout=18) as response:
                record.update(status=response.status, final_url=response.url,
                              content_length=response.headers.get('Content-Length'),
                              content_encoding=response.headers.get('Content-Encoding'))
                if not head:
                    chunks = []
                    remaining = min(limit, TOTAL_CAP - self.used)
                    while remaining > 0:
                        chunk = response.read(min(65536, remaining))
                        if not chunk:
                            break
                        chunks.append(chunk)
                        record['transferred_body_bytes'] += len(chunk)
                        remaining -= len(chunk)
                    data = b''.join(chunks)
                    declared = record['content_length']
                    if declared and len(data) != int(declared):
                        raise ValueError('incomplete_or_over_budget_http_body')
                    if record['content_encoding'] == 'gzip':
                        data = gzip.decompress(data)
            return data, record
        except Exception as exc:
            record.update(error_type=type(exc).__name__, error=str(exc))
            if isinstance(exc, urllib.error.HTTPError):
                record['status'] = exc.code
            raise
        finally:
            self.used += record['transferred_body_bytes']
            with (self.base / 'requests.jsonl').open('a', encoding='utf-8') as stream:
                stream.write(json.dumps(record, ensure_ascii=False) + '\n')


def verify_source(network, choices):
    attempts = []
    for _, label, url, key in choices[:3]:
        # Request canonical repository root, so a deleted release/tree URL does not manufacture a new project.
        target = 'https://' + key if key.startswith(('github.com/', 'gitlab.com/', 'bitbucket.org/')) else url
        try:
            _, record = network.request(target, 'upstream_identity', head=True)
            final_key = canonical(record['final_url'])
            attempt = dict(label=label, declared_url=url, canonical=key, **record)
            attempts.append(attempt)
            if final_key:
                return final_key, attempts
        except Exception as exc:
            attempts.append(dict(label=label, declared_url=url, canonical=key, error_type=type(exc).__name__, error=str(exc)))
    return None, attempts


def select(base, network, count, exclusions):
    prior_names, prior_upstreams = prior_exclusions()
    prior_upstreams.update(exclusions)
    names = json.loads((WORK / 'scale/registry/project-names.json').read_text())
    names = sorted(set(names), key=lambda s: (s.casefold(), s))
    order = list(range(len(names)))
    random.Random(SEED).shuffle(order)
    prior_names_count = sum(normalized(name) in prior_names for name in names)
    frame = dict(seed=SEED, catalog='work/scale/registry/project-names.json', population=len(names),
                 prior_registered_names_excluded=len(prior_names), names_in_frame_pre_metadata=len(names)-prior_names_count,
                 excluded_upstreams=sorted(prior_upstreams),
                 method='fixed-seed uniform random permutation of captured sorted registered names; reject previously examined names, unverifiable or same-upstream candidates; stop at 100 distinct verified source identities; no length selection',
                 limitation='registered-name sampling, upstream inclusion probabilities depend on number of aliases; not a uniform upstream sample; new registrations since saved catalog are uncovered')
    save(base / 'frame.json', frame)
    selected, seen = [], set(prior_upstreams)
    attempts = []
    for draw, index in enumerate(order, 1):
        name = names[index]
        if normalized(name) in prior_names:
            continue
        path = base / 'candidates' / (normalized(name) + '.json')
        if path.exists():
            row = json.loads(path.read_text())
        else:
            row = dict(project=name, catalog_index=index, draw=draw)
            try:
                body, record = network.request('https://pypi.org/pypi/' + urllib.parse.quote(name) + '/json', 'metadata')
                payload = json.loads(body)
                info = payload['info']
                project = metadata(payload, name, 'independent_random')
                # Preserve relevant publisher declarations without any package checksums/content summaries.
                project['license_text'] = info.get('license')
                project['home_page'] = info.get('home_page')
                save(base / 'metadata' / (normalized(name) + '.json'), project)
                key, verification = verify_source(network, source_choices(info))
                row.update(metadata_path=str((base/'metadata'/(normalized(name)+'.json')).relative_to(ROOT)),
                           upstream=key, source_verification=verification,
                           status='source_verified' if key else 'source_unverified', metadata_http=record)
            except Exception as exc:
                row.update(status='metadata_failed', error_type=type(exc).__name__, error=str(exc))
            save(path, row)
        upstream = row.get('upstream')
        if upstream and not project_specific_homepage(upstream, name):
            row['selection_status'] = 'homepage_not_project_specific_excluded'
        elif upstream and upstream in seen:
            row['selection_status'] = 'same_upstream_excluded'
        elif upstream:
            seen.add(upstream)
            row['selection_status'] = 'selected'
            selected.append(dict(project=row['project'], upstream=upstream, draw=draw,
                                 catalog_index=index, metadata_path=row['metadata_path']))
        else:
            row['selection_status'] = 'unverified_excluded'
        save(path, row)
        attempts.append(dict(project=name, draw=draw, upstream=upstream, status=row['selection_status']))
        save(base / 'selection.json', dict(target=count, seed=SEED, selected=selected, attempted=attempts))
        if len(attempts) % 10 == 0 or row['selection_status'] == 'selected':
            print('selection', len(selected), 'of', count, 'draw', draw, name, row['selection_status'], flush=True)
        if len(selected) >= count:
            break
    return selected


def licenses(path, base, project):
    records = []
    def store(name, size, regular, read):
        filename = PurePosixPath(name).name.lower()
        if regular and re.search(r'^(licen[cs]e|copying|notice|authors|copyright)([-_.]|$)', filename):
            row = dict(path=name, bytes=size)
            if size <= 300_000:
                raw = read()
                destination = base / 'licenses' / normalized(project) / ('member-%03d.txt' % (len(records)+1))
                write_once(destination, raw)
                row['raw_path'] = destination.relative_to(ROOT).as_posix()
            else:
                row['status'] = 'license_member_over_300000_unread'
            records.append(row)
    if zipfile.is_zipfile(path):
        with zipfile.ZipFile(path) as archive:
            for m in archive.infolist():
                store(m.filename, m.file_size, not m.is_dir(), lambda m=m: archive.read(m))
    else:
        with tarfile.open(path, 'r|*') as archive:
            for m in archive:
                store(m.name, m.size, m.isfile(), lambda m=m: archive.extractfile(m).read())
    return records


def process(base, selection, network, counter):
    path = base / 'projects' / (normalized(selection['project']) + '.json')
    project = json.loads((ROOT / selection['metadata_path']).read_text())
    if path.exists():
        previous = json.loads(path.read_text())
        release = project.get('latest_sdist') or {}
        if (any(previous.get(k) != selection[k] for k in ('project', 'upstream', 'metadata_path'))
                or (previous.get('url') and previous['url'] != release.get('url'))
                or previous.get('declared_archive_bytes') not in (None, release.get('size'))):
            raise ValueError('Preserved source evidence conflicts with the selected project or archive')
        if previous.get('complete'):
            return previous
    row = dict(selection, status='pending', archive_bytes=0, large_count=0, sampled_count=0,
               long_count=0, items=[], complete=False, archive_band=project['archive_band'],
               license_expression=project.get('license_expression'), license_classifiers=project.get('license_classifiers'),
               rights='publisher declaration and packaged texts; applicability and authorization pending review')
    try:
        sdist = project.get('latest_sdist')
        if not sdist:
            row.update(status='latest_release_no_sdist', complete=True)
        elif not sdist['size'] or sdist['size'] > ARCHIVE_CAP:
            row.update(status='archive_over_25mb_unmeasured', declared_archive_bytes=sdist['size'], complete=True)
        else:
            archive_path = base / 'archives' / normalized(selection['project'])
            row.update(url=sdist['url'], declared_archive_bytes=sdist['size'])
            if not archive_path.exists():
                if network.used + sdist['size'] > TOTAL_CAP:
                    row.update(status='total_budget_unmeasured', complete=True)
                    save(path, row)
                    return row
                data, _ = network.request(sdist['url'], 'sdist', ARCHIVE_CAP)
                if len(data) != sdist['size']:
                    raise ValueError('archive_size_differs_from_official_metadata')
                write_once(archive_path, data)
            if archive_path.stat().st_size != sdist['size']:
                raise ValueError('preserved_archive_size_mismatch')
            row['archive_bytes'] = archive_path.stat().st_size
            inventory = archive_inventory(archive_path)
            row['archive'] = inventory
            row['large_count'] = inventory['large_source_members']
            row['license_members'] = licenses(archive_path, base, selection['project'])
            identity = inventory['package_identity']
            if normalized(identity.get('name') or '') != normalized(project['name']) or identity.get('release') != project['release']:
                row.update(status='archive_identity_unconfirmed', complete=True)
            else:
                wanted = [m for m in inventory['large_members'] if m['bytes'] <= MEMBER_CAP]
                row['unmeasured_members'] = [dict(m, reason='native_member_over_5mb') for m in inventory['large_members'] if m['bytes'] > MEMBER_CAP]
                by_path = {m['native_path']: (i, m) for i, m in enumerate(wanted, 1)}
                for native, raw in selected_bodies(archive_path, wanted):
                    number, member = by_path[native]
                    folder = base/'samples'/normalized(selection['project'])
                    raw_path = folder/('member-%03d.raw.txt' % number)
                    clean_path = folder/('member-%03d.clean.txt' % number)
                    item = dict(project=selection['project'], upstream=selection['upstream'], path=native,
                                raw_bytes=len(raw), declared_bytes=member['bytes'], risks=path_risks(native),
                                raw_path=raw_path.relative_to(ROOT).as_posix(), license=project.get('license_expression') or '; '.join(project.get('license_classifiers') or []),
                                license_evidence=row['license_members'], url=sdist['url']+'#member='+urllib.parse.quote(native), accepted=False)
                    try:
                        write_once(raw_path, raw)
                        if len(raw) != member['bytes']:
                            raise ValueError('native_member_incomplete')
                        text, cleaning = clean(raw)
                        tokens = counter.count(text)
                        write_once(clean_path, text.encode())
                        quality = inspect_quality(Candidate(selection['project']+':'+native, text))
                        item.update(clean_path=clean_path.relative_to(ROOT).as_posix(), tokens=tokens,
                                    reaches_32768=tokens>=32768, clean_bytes=len(text.encode()),
                                    status='length_measured_pending_review', cleaning=cleaning,
                                    quality_findings=quality['findings'], quality_counts=quality['counts'])
                    except Exception as exc:
                        item.update(status='member_failed', error_type=type(exc).__name__, error=str(exc))
                    row['items'].append(item)
                    row['sampled_count'] = len(row['items'])
                    row['long_count'] = sum(i.get('reaches_32768', False) for i in row['items'])
                    save(path, row)
                row.update(status='archive_scanned', complete=True)
    except Exception as exc:
        row.update(status='project_failed', error_type=type(exc).__name__, error=str(exc), complete=True)
    save(path, row)
    return row


def exports(base, selection, network):
    projects = []
    for selected in selection:
        path = base/'projects'/(normalized(selected['project'])+'.json')
        projects.append(json.loads(path.read_text()) if path.exists() else dict(selected,status='not_yet_measured'))
    project_fields = ['project','upstream','status','archive_bytes','large_count','sampled_count','long_count','archive_band','declared_archive_bytes']
    item_fields = ['project','upstream','path','raw_path','clean_path','tokens','license','url','raw_bytes','status','risks']
    for filename, fields, rows in [('projects.csv',project_fields,projects),('items.csv',item_fields,[i for p in projects for i in p.get('items',[])])]:
        with (base/filename).open('w',newline='',encoding='utf-8') as stream:
            writer=csv.DictWriter(stream,fieldnames=fields,extrasaction='ignore')
            writer.writeheader()
            for row in rows:
                writer.writerow({k:json.dumps(v,ensure_ascii=False) if isinstance(v,(dict,list)) else v for k,v in row.items() if k in fields})
    strata={}
    for p in projects:
        s=strata.setdefault(p.get('archive_band','unknown'),dict(projects=0,scanned=0,large_count=0,sampled_count=0,long_count=0))
        s['projects']+=1
        s['scanned']+=p['status']=='archive_scanned'
        for key in ('large_count','sampled_count','long_count'):
            s[key]+=p.get(key,0)
    summary=dict(projects=len(projects),statuses=dict(Counter(p['status'] for p in projects)),strata=strata,
                 transferred_body_bytes=network.used,byte_budget=TOTAL_CAP,accepted=0,
                 large_count=sum(p.get('large_count',0) for p in projects),sampled_count=sum(p.get('sampled_count',0) for p in projects),
                 long_count=sum(p.get('long_count',0) for p in projects),unmeasured_large_members=sum(len(p.get('unmeasured_members',[])) for p in projects),
                 final_clean_files=sum(bool(i.get('clean_path')) for p in projects for i in p.get('items',[])),
                 note='Length-only research; global same-text/near-duplicate, technical depth, license scope, prohibited content, independent review and final JSONL acceptance remain separate.')
    save(base/'summary.json',summary)
    (base/'README.md').write_text('''# PyPI 100 独立上游联网实测

本轮解决验收的真实原生边界、逐条达长和可核来源要求，并验证随机注册名归并后独立上游的实际长文件供给。不是验收交付。

抽样框复用官方 PyPI Simple API 的 968,514 个注册名缓存（work/scale/registry/project-names.json），新注册名不覆盖。排序后固定种子 2026121601 生成无放回随机排列。排除既测注册名、12 库及全部既探上游；逐名读取官方元信息，优先源码/仓库 URL，归并 github.com/owner/repo、GitLab 项目或唯一项目主页；对归并地址联网 HEAD 记录响应与最终地址。缺源码、不可核地址及失败保留为候选排除，不当成零产项目。达到 100 个新独立可核上游后停止，不按是否有大源码或达长选择。frame.json、selection.json、candidates/ 和 metadata/ 保留顺序、证据和同源排除。GitHub 等账户根不能充当独立项目。仅指向公司或多项目门户总主页且不对应项目品牌的候选排除；补抽沿原随机顺序，不删除已读证据，最后统计只取 selection.json 现行名单与 CSV 所引记录。发行元信息和 URL 可达只是发布声明证据，不能替代权利审核。

这是注册名随机顺序经归并和可达性筛选后的独立上游组，拥有更多注册别名的上游入选概率更高，不声称独立上游均匀抽样。候选资格依赖实时来源证据，总体独立上游数未知，因此不虚报每个上游的相等纳入概率，也不外推 1,600 万条。压缩包大小档在选样后报告，不用于挑选。

仅取最新未撤回官方 sdist。归档上限 25,000,000 字节，总 HTTP 响应体预算 350,000,000 字节（HEAD 无正文；不含 TLS/HTTP 头）。无 sdist、超包限、预算未覆盖、请求失败分别记录；后两类不按零产计算。tar 顺序读目录，zip 读目录，既有 archive_inventory 核对 PKG-INFO 项目名与发行定位。寻找 >=64,000 字节原生源码单文件，全取 <=5,000,000 字节成员；更大单件保留目录并列未测。保留包内 LICENSE/COPYING/NOTICE 及元信息许可声明，记录第三方、vendor、测试、生成路径和正文质量线索。版本字样仅为上游发布路径证据，绝不把不同发行修订累计为独立样本。

每份保存完整原件，复用 datacollect.text.clean 做 UTF-8/换行与隐私处理，再用本机 work/models/qwen2.5.json 的 Qwen2.5 Tokenizer 全文计数 >=32,768。先成功计数才写 .clean.txt，不拆不拼不补写；源包和成员均只按数据读取，不安装不导入不执行，不用 SHA/摘要/指纹。单条失败不中断。write_once 保留冲突原件；元信息、抽样和结果可恢复，已完成项目不重复联网。不写数据库、不提交。

projects.csv 含全部选中上游、状态与各阶段计数；items.csv 含全部取回成员、相对仓库的证据路径、Token 数和许可/来源。projects/*.json 记录目录、未测大件、包内许可证据和质量线索。requests.jsonl 记录实际联网流量，summary.json 按包大小档汇总。archives/ 是官方压缩件，samples/ 是独立原生文件，licenses/ 是许可原文，均为内部取证材料而非正式交付。

达长不等于净入选。全局完全同文直接比较最终正文，相似需列相同与不同内容复核；由主线程统一做跨渠道/历史比对。权利范围、第三方归属、生成/常量/测试、禁收、隐私语义、工程深度仍需逐件审核。独立质审、采购验收和最终回读通过量在本子任务均为 0。

运行：.venv/bin/python scripts/collect_pypi.py --phase select；随后 --phase archives；--phase all 可恢复两阶段。--exclude-upstream github.com/owner/repo 用于跨渠道并集冲突后保留旧候选并补抽。

实测汇总：

```json
'''+json.dumps(summary,ensure_ascii=False,indent=2)+'\n```\n',encoding='utf-8')
    return summary


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--phase',choices=('all','select','archives'),default='all')
    parser.add_argument('--count',type=int,default=100)
    parser.add_argument('--exclude-upstream',action='append',default=[])
    args=parser.parse_args()
    network=Network(BASE)
    if args.phase in ('all','select'):
        selection=select(BASE,network,args.count,args.exclude_upstream)
    else:
        selection=json.loads((BASE/'selection.json').read_text())['selected']
    exports(BASE,selection,network)
    if args.phase in ('all','archives'):
        counter=CounterTokens(WORK/'models/qwen2.5.json')
        for index, selected in enumerate(selection,1):
            row=process(BASE,selected,network,counter)
            print('archive',index,len(selection),row['project'],row['status'],row.get('large_count'),row.get('long_count'),flush=True)
            exports(BASE,selection,network)
    print(json.dumps(exports(BASE,selection,network),ensure_ascii=False),flush=True)


if __name__=='__main__':
    main()
