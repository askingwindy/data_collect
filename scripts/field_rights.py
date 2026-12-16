#!/usr/bin/env python3
"""Replay source/rights attachment checks against explicit original-object manifests.

This is an evidence assembler, not a legal or procurement acceptance engine.
No writes to the task database; no identifiers derived from content.
"""
import argparse
import csv
import json
import re
import tarfile
import urllib.request
import zipfile
import html
import sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from datacollect import text as text_rules
from concurrent.futures import ThreadPoolExecutor

NOTICE = re.compile(r'copyright|licen[cs]e|@author|written by|contributed by|copied from|adapted from|ported from|derived from|\bfrom https?://', re.I)
EMAIL = re.compile(r'[\w.+-]+@[\w.-]+\.[a-z]{2,}',re.I)
RIGHTS_NAME = re.compile(r'^(?:licen[cs]e(?:s|[_-].*)?|copying(?:\..*)?|copyright|notice(?:[-_.].*)?|patents|thirdpartynoticetext)(?:\.[^.]+)?$',re.I)


def contact_scan(text):
    found={}
    for category in ['EMAIL','CONTACT','SPACED_CONTACT','DOTTED_CONTACT','LABELLED','SOCIAL_LITERAL']:
        matches=list(getattr(text_rules,category).finditer(text))
        if matches:found[category]=[text.count('\n',0,m.start())+1 for m in matches]
    return found


def normalize(data):
    return data.decode('utf-8-sig').replace('\r\n','\n').replace('\r','\n')


def archive_entries(path):
    """Read, never extract paths from untrusted archives."""
    if zipfile.is_zipfile(path):
        with zipfile.ZipFile(path) as z:
            return {n:z.read(n) for n in z.namelist() if not n.endswith('/')}
    with tarfile.open(path) as t:
        return {m.name:t.extractfile(m).read() for m in t if m.isfile()}


def member_name(entries, native, prefix):
    names=[n for n in entries if n == native or (prefix and n.split('/',1)[-1]==native)]
    if len(names)!=1:
        raise ValueError('original member missing or ambiguous: '+native)
    return names[0]


def materials_for(entries, member):
    """Root and ancestor declarations only; siblings are not attributed by name."""
    p=Path(member); ancestors={str(a) for a in p.parents}
    result=[]
    for name,data in entries.items():
        q=Path(name)
        if (str(q.parent) in ancestors or str(q.parent)=='META-INF') and RIGHTS_NAME.match(q.name):
            result.append((name,data))
    return sorted(result)


def license_families(data):
    s=html.unescape(re.sub(r'<[^>]+>',' ',normalize(data)))
    s=re.sub(r'\s+',' ',s)
    if len(s)<900:return set()
    low=s.lower()
    clauses=[
        ('Apache-2.0','terms and conditions for use, reproduction, and distribution','9. accepting warranty'),
        ('BSD-3-Clause','redistribution and use in source and binary forms','possibility of such damage'),
        ('PostgreSQL','permission to use, copy, modify, and distribute this software','in no event'),
        ('PSF-2.0','python software foundation license','trademarks'),
        ('EPL-1.0','eclipse public license','general'),
        ('LGPL-2.1','gnu lesser general public license','end of terms and conditions'),
        ('MPL-2.0','mozilla public license','exhibit b'),
        ('MIT','permission is hereby granted, free of charge','in the software'),
    ]
    return {family for family,a,b in clauses if a in low and b in low}


def full_license(data):
    return bool(license_families(data))



def declarations(text):
    lines=text.splitlines();out=[]
    points=set()
    for i,line in enumerate(lines):
        if NOTICE.search(line):points.update(range(max(0,i-2),min(len(lines),i+4)))
    for i in sorted(points):out.append({'line':i+1,'text':lines[i]})
    return out


def classify(raw, final, source, materials, extra_reasons=(), required_families=None, resolved_notices=()):
    reasons=list(extra_reasons)
    if normalize(source)!=normalize(raw):reasons.append('发行原件与留存原文直接比较不一致')
    if normalize(raw)!=normalize(final):reasons.append('最终正文有改动，须核对署名及变更告知')
    available=set().union(*(license_families(d) for _,d in materials))
    if not available:reasons.append('适用许可全文未在随附材料内核实')
    for family in required_families or []:
        if family not in available:reasons.append('目标许可全文缺失：'+family)
    for name,data in materials:
        if contact_scan(normalize(data)):reasons.append('许可/声明随附材料含联系标识，须解决隐私与保留声明要求：'+name)
        if b'${' in data and 'notice' in name.lower() and name not in resolved_notices:reasons.append('发行NOTICE仍含未展开占位，需落实到版权归属：'+name)
    if contact_scan(normalize(final)):reasons.append('最终正文含邮箱候选，需语境复核')
    return ('hold' if reasons else 'ready'),reasons


def resolve_notice(data, resolution, proof, source):
    value=normalize(data)
    for variable,claim in resolution['variables'].items():
        if not re.search('<'+re.escape(claim['property'])+r'>\s*'+re.escape(claim['value'])+r'\s*</'+re.escape(claim['property'])+'>',normalize(proof)):
            raise ValueError('NOTICE property evidence mismatch')
        value=value.replace('${'+variable+'}',claim['value'])
    if '${' in value or value.splitlines()[0] not in normalize(source):
        raise ValueError('Resolved NOTICE attribution differs from original file header')
    return value


def fetch(url,target):
    target=Path(target)
    if target.exists():return str(target),None
    try:
        req=urllib.request.Request(url,headers={'User-Agent':'DataCollect source-evidence-review'})
        with urllib.request.urlopen(req,timeout=90) as r:data=r.read()
        target.parent.mkdir(parents=True,exist_ok=True);target.write_bytes(data)
        return str(target),None
    except Exception as e:return str(target),type(e).__name__+': '+str(e)


def run(plan_path,output):
    output=Path(output);output.mkdir(parents=True,exist_ok=True)
    rows=json.loads(Path(plan_path).read_text()); tasks={}
    if not rows or len({int(r['record']) for r in rows}) != len(rows):
        raise ValueError('Empty or repeated rights evidence record')
    if (output/'objects').exists() and any((output/'objects').iterdir()):
        raise ValueError('Previous rights evidence retained. Choose a separate output directory.')
    for r in rows:
        key=r['archive_url']; dest=r.get('archive_path') or str(output/'upstream'/r['project'].replace('/','__')/'source')
        tasks[key]=dest
    with ThreadPoolExecutor(max_workers=8) as pool:
        fetched=dict(zip(tasks,pool.map(lambda kv:fetch(*kv),tasks.items())))
    results=[];cache={}
    for r in rows:
        key=r['archive_url'];ap,error=fetched[key];dest=output/'objects'/str(r['record']);dest.mkdir(parents=True,exist_ok=True)
        reason=[];mats=[];member='';rights='hold';extra=[]
        try:
            if error:raise ValueError(error)
            if not (r.get('source_url') or '').strip():
                raise ValueError('missing source URL for original member')
            if not r.get('required_families'):
                raise ValueError('missing applicable license family')
            if ap not in cache:cache[ap]=archive_entries(ap)
            entries=cache[ap];member=member_name(entries,r['member'],r.get('prefix',False));source=entries[member]
            mats=materials_for(entries,member)
            archive_source=source
            if r.get('source_evidence_path'):source=Path(r['source_evidence_path']).read_bytes()
            excluded=[]
            for n,d in mats:
                if n in r.get('excluded_materials',{}):
                    target=dest/'internal'/n;target.parent.mkdir(parents=True,exist_ok=True);target.write_bytes(d)
                    excluded.append(dict(member=n,reason=r['excluded_materials'][n],contact_candidates=len(EMAIL.findall(normalize(d)))))
            mats=[(n,d) for n,d in mats if n not in r.get('excluded_materials',{})]
            # Explicit supplemental evidence is accepted only from its exact URL,
            # and remains separately identified from archive-provided declarations.
            for addition in r.get('supplements',[]):
                local,err=(addition['local_path'],None) if addition.get('local_path') else fetch(addition['url'],output/'supplements'/addition['name'])
                if err:extra.append('补充材料获取失败：'+addition['url'])
                else:
                    data=Path(local).read_bytes()
                    if addition.get('role')=='internal':
                        target=dest/'internal'/addition['name'];target.parent.mkdir(parents=True,exist_ok=True);target.write_bytes(data);continue
                    if addition.get('first_line') or addition.get('last_line'):data=('\n'.join(normalize(data).splitlines()[addition.get('first_line',1)-1:addition.get('last_line')])+'\n').encode()
                    mats.append(('supplement/'+addition['name'],data))
            raw=Path(r['raw_path']).read_bytes();final=Path(r['clean_path']).read_bytes()
            resolved=[]
            resolution=r.get('notice_resolution')
            if resolution:
                proof=Path(resolution['proof_path']).read_bytes()
                target=dest/'internal'/'notice-proof.pom';target.parent.mkdir(parents=True,exist_ok=True);target.write_bytes(proof)
                for ni,(name,data) in enumerate(list(mats)):
                    if name!=resolution['member']:continue
                    value=resolve_notice(data,resolution,proof,source)
                    mats.append(('resolved/'+Path(name).name,value.encode()))
                    resolved.append(name)
                (dest/'notice-resolution.json').write_text(json.dumps(resolution,ensure_ascii=False,indent=2))
            rights,reason=classify(raw,final,source,mats,r.get('unresolved',[])+extra,r.get('required_families'),resolved)
            (dest/'declarations.json').write_text(json.dumps(declarations(normalize(source)),ensure_ascii=False,indent=2))
            for name,data in mats:
                target=dest/'materials'/name;target.parent.mkdir(parents=True,exist_ok=True);target.write_bytes(data)
            # Full original remains local for independent comparison, never in Git.
            (dest/'original.txt').write_bytes(source)
            info=dict(source_archive=ap,archive_url=key,source_member=member,source_url=r.get('source_url'),raw_path=r['raw_path'],clean_path=r['clean_path'],source_evidence_path=r.get('source_evidence_path'),current_archive_matches_raw=normalize(archive_source)==normalize(raw),excluded_materials=excluded,supplements=r.get('supplements',[]),source_bytes_equal_raw=source==raw,raw_bytes_equal_final=raw==final,notice_resolution=r.get('notice_resolution'),source_matches_raw=normalize(source)==normalize(raw),raw_matches_final=normalize(raw)==normalize(final),material_members=[n for n,_ in mats],declarations='declarations.json',privacy=dict(body_contacts=contact_scan(normalize(final)),body_email_candidates=len(EMAIL.findall(normalize(final))),body_author_lines=[i for i,l in enumerate(normalize(final).splitlines(),1) if '@author' in l],body_copyright_name_lines=[i for i,l in enumerate(normalize(final).splitlines(),1) if re.search('copyright',l,re.I)],attachment_contacts={n:contact_scan(normalize(d)) for n,d in mats},attachment_contact_candidates={n:len(EMAIL.findall(normalize(d))) for n,d in mats}),review='AI evidence review; human/legal/procurement approval not performed')
            (dest/'evidence.json').write_text(json.dumps(info,ensure_ascii=False,indent=2))
        except Exception as e:reason=[type(e).__name__+': '+str(e)]
        results.append(dict(clean_path=r['clean_path'],project=r['project'],path=r['path'],tokens=r['tokens'],rights=rights,reason='；'.join(reason) if reason else '发行原件直接相等；适用许可全文、原声明和来源归属已整理齐备供内部独立复验',evidence=str(dest/'evidence.json'),license_hint=r.get('license_hint',''),source_url=r.get('source_url'),archive_member=member,materials=' | '.join(n for n,_ in mats),accepted='false'))
    fields=list(results[0])
    with (output/'rights.csv').open('w',newline='') as f:
        w=csv.DictWriter(f,fields);w.writeheader();w.writerows(results)
    counts={s:sum(r['rights']==s for r in results) for s in ['ready','hold','exclude']}
    (output/'summary.json').write_text(json.dumps(dict(objects=len(rows),counts=counts,ready_tokens=sum(int(r['tokens']) for r in results if r['rights']=='ready'),note='Evidence readiness only; no legal, human, procurement or final-delivery acceptance'),ensure_ascii=False,indent=2))
    print(json.dumps(counts))

if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--plan',required=True);p.add_argument('--output',required=True);a=p.parse_args();run(a.plan,a.output)
