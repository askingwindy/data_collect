#!/usr/bin/env python3
"""Measure native files across real Maven release trees; never build source.

Addresses observed single-Central-artifact coverage loss (spec §4/§9). Compare
physical POM directories with root/profile module declarations and preserve
whole source files, without joining them or treating modules as accepted units.
"""
import argparse
from collections import Counter
import csv
from datetime import datetime, timezone
import json
import posixpath
from pathlib import Path, PurePosixPath
import re
import sys
import tarfile
import xml.etree.ElementTree as ET
from urllib.parse import quote
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from datacollect.text import CounterTokens, clean
from datacollect.pipeline import write_once

OUT = ROOT / 'work/reactor/collection'
SOURCE = {'.java', '.kt', '.kts', '.groovy', '.scala', '.clj', '.cljs', '.cljc', '.c', '.h', '.cc', '.cpp', '.cxx', '.hpp', '.py', '.pyi', '.js', '.jsx', '.ts', '.tsx', '.rs', '.go', '.sql', '.rb', '.sh', '.bash', '.bat', '.cmd', '.ps1', '.f', '.f90', '.s', '.S', '.lua', '.pl', '.pm', '.m', '.mm', '.cs', '.swift', '.jj', '.jjt', '.g', '.g4', '.thrift', '.proto', '.avdl', '.aj', '.R', '.r', '.dart', '.hbs', '.ftl', '.vm', '.stg', '.jsp', '.jspx', '.vue', '.svelte'}
SELECTED = [
 ('byte-buddy','raphw/byte-buddy','byte-buddy-1.15.11','byte-buddy-dep',True),
 ('wicket','apache/wicket','rel/wicket-10.3.0','wicket-core',True),
 ('jooq','jOOQ/jOOQ','version-3.19.16','jOOQ',True),
 ('rocketmq','apache/rocketmq','rocketmq-all-5.5.1','',False),
 ('flink','apache/flink','release-2.2.2','',False)]
FIELDS = ['project','module','path','raw_path','clean_path','tokens','raw_bytes','url','status','failure','test_hint','generated_hint','third_party_hint','small_file','cleaning']


def rel(path):
    return str(Path(path).resolve().relative_to(ROOT))


def save(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2)+'\n')


def table(path, rows, fields=None):
    path.parent.mkdir(parents=True, exist_ok=True)
    if fields is None:
        fields = list(dict.fromkeys(key for row in rows for key in row))
    with path.open('w', newline='', encoding='utf-8') as f:
        writer = csv.DictWriter(f, fields, extrasaction='ignore'); writer.writeheader(); writer.writerows(rows)


def native_members(archive):
    """Read only regular files under the sole release root. Never extract links."""
    roots = {PurePosixPath(m.name).parts[0] for m in archive.getmembers() if m.name}
    if len(roots) != 1:
        raise ValueError('Expected a single upstream release root')
    result = {}
    for member in archive.getmembers():
        if not member.isfile():
            continue
        parts = PurePosixPath(member.name).parts[1:]
        if not parts or '..' in parts or PurePosixPath(member.name).is_absolute():
            raise ValueError('Unexpected native path')
        path = '/'.join(parts)
        if path in result:
            raise ValueError('Repeated archive member path')
        result[path] = member
    return result


def parse_pom(body):
    root = ET.fromstring(body)
    for e in root.iter():
        e.tag = e.tag.split('}',1)[-1]
    props = {e.tag:(e.text or '').strip() for e in root.findall('./properties/*')}
    modules = [(None,(e.text or '').strip()) for e in root.findall('./modules/module')]
    modules += [(p.findtext('id',''),(e.text or '').strip()) for p in root.findall('./profiles/profile') for e in p.findall('./modules/module')]
    return dict(artifact=root.findtext('artifactId',''), version=root.findtext('version','') or root.findtext('parent/version',''), properties=props, declarations=modules)


def reconcile(poms):
    """Conservative static union: profile conditions are retained, never activated."""
    parsed, errors = {}, []
    for path, body in poms.items():
        try: parsed[path] = parse_pom(body)
        except Exception as e: errors.append(dict(path=path, failure=str(e)))
    edges = []
    root_props = parsed.get('pom.xml',{}).get('properties',{})
    for pom, values in parsed.items():
        directory = posixpath.dirname(pom)
        for profile, declaration in values['declarations']:
            expanded = declaration
            props = dict(root_props, **values['properties'])
            for _ in range(8):
                updated = re.sub(r'\$\{([^}]+)\}', lambda m:props.get(m[1],m[0]),expanded)
                if updated == expanded: break
                expanded = updated
            target = posixpath.normpath(posixpath.join(directory,expanded))
            target_pom = target if target.endswith('.xml') else posixpath.join(target,'pom.xml')
            status = 'unresolved_property' if '${' in target else ('present' if target_pom in parsed else 'missing_pom')
            edges.append(dict(parent_pom=pom,profile=profile or '',declaration=declaration,target_pom=target_pom,status=status,conditional=profile is not None))
    reachable = {'pom.xml'} if 'pom.xml' in parsed else set()
    while True:
        more = {e['target_pom'] for e in edges if e['parent_pom'] in reachable and e['status']=='present'}
        if more <= reachable: break
        reachable |= more
    modules = []
    for pom, values in sorted(parsed.items()):
        direct = [e for e in edges if e['target_pom']==pom and e['parent_pom'] in reachable]
        modules.append(dict(module=posixpath.dirname(pom) or '.',pom=pom,artifact=values['artifact'],release=values['version'],root_reachable= pom in reachable,declared_by=';'.join(e['parent_pom'] for e in direct),profile_conditions=';'.join(sorted({e['profile'] for e in direct if e['conditional']})),reconciliation='root' if pom=='pom.xml' else ('declared_union' if pom in reachable else 'physical_not_reached')))
    return modules,edges,errors


def owner(path, modules):
    candidates=[m['module'] for m in modules if m['module']!='.' and (path.startswith(m['module']+'/'))]
    return max(candidates,key=len) if candidates else '.'


def download(project, repo, tag, directory):
    path=directory/'archives'/f'{project}.tar.gz'
    if path.exists(): return path
    supplied=ROOT/'work/reactor/supply'/f'{project}.tar.gz'
    if supplied.exists(): return supplied
    url=f'https://codeload.github.com/{repo}/tar.gz/refs/tags/{quote(tag,safe="/")}'
    record=dict(project=project,url=url,time=datetime.now(timezone.utc).isoformat(),body_bytes=0)
    try:
        with urlopen(Request(url,headers={'User-Agent':'DataCollect original release research','Accept-Encoding':'identity'}),timeout=90) as response:
            record.update(status=response.status,final_url=response.geturl())
            body=response.read(200_000_001); record['body_bytes']=len(body)
            if len(body)>200_000_000: raise ValueError('Archive exceeds 200 MB experiment budget')
        write_once(path,body)
        return path
    except Exception as e:
        record['failure']=str(e); raise
    finally:
        directory.mkdir(parents=True,exist_ok=True)
        with (directory/'requests.jsonl').open('a') as f: f.write(json.dumps(record)+'\n')


def collect(project, repo, tag, representative, count_small, archive_path, directory, counter):
    folder=directory/project; folder.mkdir(parents=True,exist_ok=True)
    result_path=folder/'results.json'
    results=json.loads(result_path.read_text()) if result_path.exists() else []
    previous={r['path']:r for r in results}
    with tarfile.open(archive_path,'r:gz') as archive:
        members=native_members(archive)
        expected_root = repo.split('/')[-1] + '-' + tag.replace('/', '-')
        if not members or PurePosixPath(next(iter(members.values())).name).parts[0] != expected_root:
            raise ValueError('Release archive root differs from the selected upstream tag')
        if len(previous) != len(results) or set(previous) - members.keys():
            raise ValueError('Previous results conflict with the selected source inventory')
        for path, record in previous.items():
            source_url = f'https://github.com/{repo}/blob/{quote(tag,safe="/")}/{quote(path,safe="/")}'
            if (record['project'] != project or record['url'] != source_url
                    or record['raw_bytes'] != members[path].size):
                raise ValueError(f'Source location or length changed for {path}')
        poms={p:archive.extractfile(m).read() for p,m in members.items() if PurePosixPath(p).name=='pom.xml'}
        modules,edges,errors=reconcile(poms)
        table(folder/'module-declarations.csv',edges,['parent_pom','profile','declaration','target_pom','status','conditional'])
        save(folder/'pom-errors.json',errors)
        for p,m in members.items():
            if PurePosixPath(p).name=='pom.xml' or re.match(r'^(LICENSE|LICENCE|NOTICE|COPYING|COPYRIGHT)([._-].*)?$',PurePosixPath(p).name,re.I):
                write_once(folder/'evidence'/p,archive.extractfile(m).read())
        inventory=[]
        for p,m in members.items():
            suffix=PurePosixPath(p).suffix
            kind='source' if suffix in SOURCE else ('xml' if suffix=='.xml' else 'other')
            inventory.append(dict(project=project,module=owner(p,modules),path=p,raw_bytes=m.size,kind=kind,suffix=suffix,test_hint=bool(re.search(r'(^|/)(?:test[^/]*|src/test)(/|$)',p,re.I))))
        table(folder/'inventory.csv',inventory)
        table(folder/'modules.csv',modules)
        print(f'{project}: inventory {len(inventory)} files, {len(modules)} physical POMs; beginning tokens',flush=True)
        todo=[r for r in inventory if r['kind']=='source' and (r['raw_bytes']>=64000 or count_small or r['path'] in previous)]
        # Large files first: review can begin before the small-file census ends.
        todo.sort(key=lambda r:(r['raw_bytes']<64000,r['path']))
        for index,row in enumerate(todo):
            p=row['path']
            raw_path=folder/'raw'/p; clean_path=folder/'clean'/p
            item=dict(project=project,module=row['module'],path=p,raw_path=rel(raw_path),clean_path='',tokens='',raw_bytes=row['raw_bytes'],url=f'https://github.com/{repo}/blob/{quote(tag,safe="/")}/{quote(p,safe="/")}',status='failed',failure='',test_hint=row['test_hint'],small_file=row['raw_bytes']<64000)
            try:
                body=archive.extractfile(members[p]).read()
                prior=previous.get(p)
                if prior and prior['status']=='counted':
                    if (prior['raw_path'] != rel(raw_path) or prior['clean_path'] != rel(clean_path)
                            or raw_path.read_bytes() != body):
                        raise ValueError('Cached source differs from the complete archive member')
                    text,_ = clean(body)
                    if clean_path.read_bytes() != text.encode('utf-8') or counter.count(text) != prior['tokens']:
                        raise ValueError('Cached final text or token count changed; review required')
                    continue
                write_once(raw_path,body)
                text,cleaning=clean(body); tokens=counter.count(text)
                write_once(clean_path,text.encode('utf-8'))
                item.update(status='counted',tokens=tokens,clean_path=rel(clean_path),cleaning=json.dumps(cleaning,ensure_ascii=False),generated_hint=bool(re.search('generated (?:by|from)|do not edit|automatically generated',text[:8000],re.I)),third_party_hint=bool(re.search(r'(^|/)(third.party|vendor|external)(/|$)',p,re.I)))
            except Exception as e:
                item['failure']=f'{type(e).__name__}: {e}'
                if previous.get(p,{}).get('status') == 'counted':
                    item['prior_measurement'] = previous[p]
            previous[p]=item
            if index%100==0 or index==len(todo)-1:
                save(result_path,list(previous.values())); table(folder/'items.csv',list(previous.values()),FIELDS)
                print(f'{project}: measured {len(previous)}/{len(todo)}',flush=True)
        results=list(previous.values())
        table(folder/'items.csv',results,FIELDS);save(result_path,results)
        for module in modules:
            inv=[r for r in inventory if r['module']==module['module'] and r['kind']=='source']
            rows=[r for r in results if r['module']==module['module']]
            counted=[r for r in rows if r['status']=='counted'];long=[r for r in counted if r['tokens']>=32768]
            module.update(source_files=len(inv),source_bytes=sum(r['raw_bytes'] for r in inv),small_files=sum(r['raw_bytes']<64000 for r in inv),large_files=sum(r['raw_bytes']>=64000 for r in inv),counted=len(counted),failed=len(rows)-len(counted),long_files=len(long),tokens_sum=sum(r['tokens'] for r in counted),small_census_complete=len(counted)==len(inv),main_source_files=sum('/src/main/' in '/'+r['path'] for r in inv),main_tokens_sum=sum(r['tokens'] for r in counted if '/src/main/' in '/'+r['path']))
        table(folder/'modules.csv',modules)
        summary=dict(project=project,repo=repo,tag=tag,archive_path=rel(archive_path),archive_bytes=archive_path.stat().st_size,all_files=len(members),all_raw_bytes=sum(m.size for m in members.values()),physical_poms=len(modules),root_reachable=sum(m['root_reachable'] for m in modules),physical_not_reached=sum(not m['root_reachable'] for m in modules),missing_declarations=sum(e['status']!='present' for e in edges),pom_parse_errors=len(errors),source_files=sum(r['kind']=='source' for r in inventory),source_large=sum(r['kind']=='source' and r['raw_bytes']>=64000 for r in inventory),source_small=sum(r['kind']=='source' and r['raw_bytes']<64000 for r in inventory),xml_files=sum(r['kind']=='xml' for r in inventory),measured=len(results),failed=sum(r['status']!='counted' for r in results),long_files=sum(r['status']=='counted' and r['tokens']>=32768 for r in results),small_long=sum(r['status']=='counted' and r['tokens']>=32768 and r['raw_bytes']<64000 for r in results),measured_tokens=sum(r['tokens'] for r in results if r['status']=='counted'),representative_module=representative,representative_long=sum(r['status']=='counted' and r['tokens']>=32768 and r['module']==representative and not r['test_hint'] for r in results),count_small=count_small,formal_accepted=0)
        save(folder/'summary.json',summary)
    return results,modules,summary


def run(directory=OUT, tokenizer=ROOT/'work/models/qwen2.5.json', projects=None, count_all_small=False):
    if projects is not None and (not projects or set(projects) - {p[0] for p in SELECTED}):
        raise ValueError('Select one or more supported release projects')
    directory.mkdir(parents=True,exist_ok=True); counter=CounterTokens(tokenizer)
    all_items=[]; all_modules=[]; summaries=[]; failures=[]
    for project,repo,tag,representative,count_small in SELECTED:
        if projects and project not in projects:continue
        try:
            archive=download(project,repo,tag,directory)
            rows,modules,summary=collect(project,repo,tag,representative,count_small or count_all_small,archive,directory,counter)
            all_items+=rows; all_modules += [dict(project=project,**m) for m in modules];summaries.append(summary)
        except Exception as e:failures.append(dict(project=project,failure=f'{type(e).__name__}: {e}'))
        table(directory/'items.csv',all_items,FIELDS);table(directory/'modules.csv',all_modules);table(directory/'projects.csv',summaries)
        save(directory/'errors.json',failures)
    save(directory/'summary.json',dict(projects=summaries,errors=failures,tokenizer=rel(tokenizer),long_threshold=32768,limitations=['Purposive five upstream releases; not all Maven Central','Static union of POM profiles; no Maven evaluation/build, external/generated modules may be absent','XML retained in inventory/evidence, not treated as implementation source','Small-source census scope per project count_small; --count-small includes RocketMQ/Flink','Module token sums are capacity upper bounds pending native-boundary approval, not concatenated text','No global deduplication, technical acceptance, rights clearance or customer acceptance']))
    return summaries


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--work',type=Path,default=OUT)
    parser.add_argument('--tokenizer',type=Path,default=ROOT/'work/models/qwen2.5.json')
    parser.add_argument('--projects',nargs='+',choices=[p[0] for p in SELECTED])
    parser.add_argument('--count-small',action='store_true',help='Also census small sources for RocketMQ/Flink')
    args=parser.parse_args()
    summaries=run(args.work,args.tokenizer,args.projects,args.count_small)
    print(json.dumps(summaries,indent=2))
    if json.loads((args.work/'errors.json').read_text()):
        sys.exit(1)
