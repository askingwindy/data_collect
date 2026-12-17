#!/usr/bin/env python3
"""Offline per-long-item change, contact and scoped license evidence; no acceptance decisions."""
import argparse
import csv
import json
import re
import sys
from collections import Counter
from pathlib import Path, PurePosixPath

sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from datacollect.store import ROOT,WORK
from datacollect.license_evidence import member_scope
from datacollect.text import clean,EMAIL
from datacollect.screening import physical_lines
from scripts.review_evidence import context_scan,notices,privacy,change_evidence,LICENSES
from scripts.probe_registry import normalized

CHANNELS=('maven','pypi','debian')
CONTACTS={'EMAIL','CONTACT','SPACED_CONTACT','DOTTED_CONTACT','LABELLED','SOCIAL_LITERAL'}


def load(path,default=None):
    return json.loads(path.read_text()) if path.is_file() else default


def license_types(text):
    result=[label for label,pattern in LICENSES.items() if re.search(pattern,text,re.I)]
    if re.search(r'not.for.profit|non.commercial|must not be (?:published|distributed|shared)|no redistribution',text,re.I):
        result.append('restrictive_terms_present')
    if re.search(r'GNU AFFERO GENERAL PUBLIC LICENSE|AGPL-',text,re.I):result.append('AGPL-family')
    if not result:
        result=['copyright_or_notice_only' if re.search('copyright|all rights reserved',text,re.I) else 'unclassified_text']
    return result


def project_rights(channel,project,base,repository):
    folder=base/channel/project
    auxiliary=[]
    if channel=='maven':
        summary=load(folder/'summary.json',{})
        records=[dict(native_path=r.get('path',''),local_path=r.get('local_path',''),failure=r.get('failure')) for r in summary.get('rights_members',[])]
        if not records and (folder/'rights').is_dir():
            records=[dict(native_path=p.relative_to(folder/'rights').as_posix(),local_path=p.relative_to(repository).as_posix()) for p in (folder/'rights').rglob('*') if p.is_file()]
        auxiliary=[p.relative_to(repository).as_posix() for p in [folder/'provenance.json',*folder.glob('*.pom')] if p.is_file()]
    elif channel=='pypi':
        summary=load(base/'pypi/projects'/(normalized(project)+'.json'),{})
        records=[dict(native_path=r.get('path',''),local_path=r.get('raw_path',''),failure=r.get('status')) for r in summary.get('license_members',[])]
        metadata=base/'pypi/metadata'/(normalized(project)+'.json')
        auxiliary=[metadata.relative_to(repository).as_posix()] if metadata.is_file() else []
        review=load(base/'pypi/review-evidence/manifest.json',[])
        auxiliary.extend(r['raw_path'] for r in review if r['project']==project)
    else:
        records=[dict(native_path=r.get('path',''),local_path=r.get('raw_path','')) for r in load(folder/'rights.json',[])]
        auxiliary=[p.relative_to(repository).as_posix() for p in [folder/'debian-copyright.txt',folder/'copyright-evidence.json'] if p.is_file()]
    for record in records:
        path=repository/record['local_path'] if record['local_path'] else None
        record['exists']=bool(path and path.is_file())
        record['text_types']=[]
        if record['exists']:
            try:
                text=path.read_text(encoding='utf-8-sig')
                record['text_types']=license_types(text)
                record['bytes']=path.stat().st_size
                if PurePosixPath(record['native_path']).suffix.lower() in ('.py','.js','.c','.h'):
                    record['text_types'].append('source_file_not_standalone_license')
            except UnicodeError:
                record['text_types']=['not_utf8_text']
    return records,auxiliary


def scoped_rights(channel,native,records):
    """Never apply an unrelated nested license to the whole archive."""
    parts=PurePosixPath(native).parts
    eligible=[]
    unrelated=[]
    for source in records:
        row=dict(source)
        parent=PurePosixPath(row['native_path']).parent.as_posix()
        scope = member_scope(native, row['native_path'], meta_inf=channel=='maven')
        if channel=='maven' and parent=='META-INF':
            row['scope']='archive_META-INF_declaration_pending_applicability'
            eligible.append(row)
        elif scope in ('root', 'ancestor'):
            row['scope']='archive_root_or_top_directory_candidate' if parent=='.' or (len(PurePosixPath(parent).parts)==1 and parts and parent==parts[0]) else 'ancestor_module_candidate'
            eligible.append(row)
        else:
            unrelated.append(row['native_path'])
    # Keep root declarations and the closest explicit ancestor module; farther module licenses remain evidence only.
    module_depth=max((len(PurePosixPath(r['native_path']).parent.parts) for r in eligible if r['scope']=='ancestor_module_candidate'),default=None)
    for row in eligible:
        if row['scope']=='ancestor_module_candidate' and len(PurePosixPath(row['native_path']).parent.parts)!=module_depth:
            row['scope']='farther_ancestor_not_assumed_applicable'
    return eligible,unrelated


def observe(item,rights,auxiliary,repository):
    row={k:item.get(k,'') for k in ('channel','project','upstream','path','raw_path','clean_path','tokens','license','url')}
    scoped,unrelated=scoped_rights(item['channel'],item['path'],rights)
    row.update(license_files=scoped,unrelated_nested_license_paths_not_applied=unrelated,
               auxiliary_declarations_not_license_approval=auxiliary,
               standalone_license_text_available=any(r['exists'] and r['scope']!='farther_ancestor_not_assumed_applicable' and 'source_file_not_standalone_license' not in r['text_types'] and
                    'not_utf8_text' not in r['text_types'] and re.search(r'licen[cs]e|copying',PurePosixPath(r['native_path']).name,re.I) for r in scoped),
               review_status='pending_no_automatic_pass',raw_exists=False,clean_exists=False)
    try:
        raw_path=repository/item['raw_path'];final_path=repository/item['clean_path']
        row['raw_exists']=bool(item['raw_path']) and raw_path.is_file()
        row['clean_exists']=bool(item['clean_path']) and final_path.is_file()
        if not row['raw_exists'] or not row['clean_exists']:raise ValueError('Referenced original or final text missing')
        raw=raw_path.read_bytes();final_bytes=final_path.read_bytes()
        raw_text=raw.decode('utf-8-sig',errors='strict').replace('\r\n','\n').replace('\r','\n')
        final=final_bytes.decode('utf-8',errors='strict')
        row.update(raw_bytes=len(raw),clean_bytes=len(final_bytes),raw_byte_count_matches_manifest=len(raw)==int(item['raw_bytes']),
                   raw_exactly_equals_clean=raw==final_bytes,normalized_raw_exactly_equals_clean=raw_text==final,
                   normalized_raw_line_count=len(physical_lines(raw_text)),clean_line_count=len(physical_lines(final)))
        try:
            replay,note=clean(raw)
            row.update(clean_replay_exactly_equals_final=replay==final,cleaning_categories=note['anonymized_unique_values'])
        except Exception as exc:
            row.update(clean_replay_exactly_equals_final=False,clean_replay_error_type=type(exc).__name__)
        header='\n'.join(physical_lines(raw_text)[:200])
        row['header_notice_evidence']=notices(header)
        row['header_license_types']=license_types(header)
        final_privacy=privacy(final,[])
        row['remaining_contact_markers']=[p for p in final_privacy['candidates'] if p['category'] in CONTACTS]
        row['remaining_contact_markers_present']=bool(row['remaining_contact_markers'])
        row['remaining_email_matches_containing_anonymization_marker']=sum('ANON_' in m.group() for m in EMAIL.finditer(final))
        row['other_privacy_or_account_candidates']=[p for p in final_privacy['candidates'] if p['category'] not in CONTACTS]
        changes=[]
        if raw_text!=final:
            language='Python' if PurePosixPath(item['path']).suffix.lower() in ('.py','.pyi') else 'C-like-static-candidates'
            raw_masked,raw_regions,raw_error=context_scan(raw_text,language)
            final_masked,final_regions,final_error=context_scan(final,language)
            changes=change_evidence(raw_text,final,raw_regions,final_regions,notices(raw_text),raw_masked,final_masked)
            row['context_scan_errors']=[e for e in (raw_error,final_error) if e]
        row['change_evidence']=changes
        row['changed_raw_lines']=sum(c['raw'][1]-c['raw'][0]+1 for c in changes if c.get('raw'))
        row['changes_touch_declaration_line']=any(c['intersects_license_or_attribution'] for c in changes)
        row['changes_inside_declaration_comment_or_string_block']=any(c['inside_notice_comment_or_string_block'] for c in changes)
        row['changes_touch_string']=any('string' in c['raw_contexts'] or 'string' in c['final_contexts'] for c in changes)
        row['changes_touch_code_or_unclassified']=any(any(k in c['raw_contexts']+c['final_contexts'] for k in ('code','code_or_unclassified')) for c in changes)
        row['observation_status']='observed'
    except Exception as exc:
        row.update(observation_status='observation_failed',error_type=type(exc).__name__,error=str(exc))
    doubts=[]
    if not row['standalone_license_text_available']:doubts.append('no_applicable_standalone_license_text_observed')
    if any(not r['exists'] for r in scoped):doubts.append('referenced_license_text_missing')
    if any(r['scope']=='ancestor_module_candidate' for r in scoped):doubts.append('nested_module_scope_requires_review')
    if any('restrictive_terms_present' in r['text_types'] for r in scoped):doubts.append('restrictive_license_terms_present')
    if unrelated:doubts.append('unrelated_nested_licenses_not_applied')
    if row.get('changes_touch_declaration_line') or row.get('changes_inside_declaration_comment_or_string_block'):doubts.append('notice_or_attribution_changes_require_review')
    if row.get('changes_touch_string'):doubts.append('source_string_changes_require_semantic_review')
    if row.get('remaining_contact_markers_present'):doubts.append('residual_contact_markers_require_review')
    if not row.get('clean_replay_exactly_equals_final',False):doubts.append('final_differs_from_current_clean_replay')
    row['doubts']=doubts
    return row


def run(base=WORK/'net',output=WORK/'net/rights',repository=ROOT,expected=417):
    output.mkdir(parents=True,exist_ok=True)
    rows=[]
    input_counts={}
    for channel in CHANNELS:
        with (base/channel/'items.csv').open(encoding='utf-8',newline='') as stream:
            items=[dict(channel=channel,**r) for r in csv.DictReader(stream) if r.get('tokens','').isdigit() and int(r['tokens'])>=32768]
        input_counts[channel]=len(items)
        cache={}
        for i,item in enumerate(items,1):
            if item['project'] not in cache:cache[item['project']]=project_rights(channel,item['project'],base,repository)
            rights,auxiliary=cache[item['project']]
            rows.append(observe(item,rights,auxiliary,repository))
            if i%25==0:print(channel,i,'of',len(items),flush=True)
    fields=list(dict.fromkeys(k for row in rows for k in row))
    with (output/'evidence.csv').open('w',encoding='utf-8',newline='') as stream:
        writer=csv.DictWriter(stream,fieldnames=fields);writer.writeheader()
        for row in rows:writer.writerow({k:json.dumps(v,ensure_ascii=False) if isinstance(v,(list,dict)) else v for k,v in row.items()})
    summary=dict(scope='offline per-path license/change evidence, no automatic acceptance',expected_long_items=expected,
        observed_rows=len(rows),input_long_counts=input_counts,denominator_matches=len(rows)==expected,
        statuses=dict(Counter(r['observation_status'] for r in rows)),
        normalized_raw_equals_clean=sum(r.get('normalized_raw_exactly_equals_clean',False) for r in rows),
        changed_from_normalized_raw=sum(r.get('normalized_raw_exactly_equals_clean') is False for r in rows),
        current_clean_replay_equals_final=sum(r.get('clean_replay_exactly_equals_final',False) for r in rows),
        residual_contact_marker_items=sum(r.get('remaining_contact_markers_present',False) for r in rows),
        declaration_line_change_items=sum(r.get('changes_touch_declaration_line',False) for r in rows),
        declaration_block_change_items=sum(r.get('changes_inside_declaration_comment_or_string_block',False) for r in rows),
        string_change_items=sum(r.get('changes_touch_string',False) for r in rows),
        standalone_license_text_available_items=sum(r['standalone_license_text_available'] for r in rows),
        doubts=dict(Counter(reason for r in rows for reason in r['doubts'])),
        complete=len(rows)==expected and all(r['observation_status']=='observed' for r in rows),
        accepted_count=None,network_requests=0,
        limitations='License patterns, contacts and C-like contexts are review clues, not legal/privacy/semantic conclusions. Only root/META-INF and source-ancestor module texts are candidates; unrelated nested texts are never assigned package-wide. POM and publisher metadata are declarations, not substitutes for license text. No personal values or body excerpts emitted.')
    (output/'summary.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
    (output/'README.md').write_text('# 417份达长原件的许可与清洗变动证据\n\n固定读取三个渠道 items.csv 的 >=32,768 Token 行，按原始路径定位。evidence.csv 逐行保留来源、原始/清洗路径、全等核对、现有clean回放核对、改动行段与字符列、声明/字符串上下文、联系方式候选、文件头许可线索及本机许可文本。summary.json 核分母与覆盖。只读原材料，不联网，不执行原件，不使用内容摘要。\n\n复用 review_evidence 的 notices/privacy/context_scan/change_evidence。Python tokenize 仅作静态定位；其它语言正则分类可能误报或漏报，字符串/代码变化必须回原件复核。联系方式只列类别/行号/计数，不附原值。归一化仅去UTF-8 BOM并统一CRLF/CR，未删改原文。\n\nMaven仅把根目录或META-INF根声明列为归档候选，POM链另列；PyPI和Debian仅列原件目录祖先中的根/就近模块许可。其它嵌套许可明确列为未套用，较远模块许可也不假设生效。单层共同顶级目录仅作为归档顶层候选，不证明许可覆盖整包。无本机文本明确登记缺失；包发布声明不是授权结论。\n\ncomplete只表示预期417个路径观察完毕，不表示清洗、隐私、权利、质量或验收通过；accepted_count保持null，交由独立复核。\n',encoding='utf-8')
    return summary,rows


if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('--expected',type=int,default=417)
    args=parser.parse_args()
    summary,_=run(expected=args.expected)
    print(json.dumps(summary,ensure_ascii=False),flush=True)
