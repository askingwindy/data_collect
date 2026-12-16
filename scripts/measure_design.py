#!/usr/bin/env python3
"""Measure complete design-document members offline; no package execution or network."""
import csv
import json
import re
import sys
import tarfile
from collections import Counter
from pathlib import Path, PurePosixPath

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from datacollect.pipeline import write_once
from datacollect.screening import Candidate, inspect_quality
from datacollect.store import ROOT, WORK
from datacollect.text import CounterTokens, clean

BASE = WORK/'net/design'
PROJECTS = {
    'python': ('python/peps','main',r'^peps-main/peps/pep-[0-9]+\.rst$'),
    'rust': ('rust-lang/rfcs','main',r'^rfcs-main/text/[^/]+\.md$'),
    'golang': ('golang/proposal','master',r'^proposal-master/design/[^/]+\.(?:md|markdown|rst)$'),
}


def eligible(project, path):
    return bool(re.fullmatch(PROJECTS[project][2],path))


def write_json(path, payload):
    path.parent.mkdir(parents=True,exist_ok=True)
    temporary=path.with_suffix('.writing')
    temporary.write_text(json.dumps(payload,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
    temporary.replace(path)


def clues(text):
    lines=text.splitlines()
    return dict(
        image_reference_lines=[i for i,line in enumerate(lines,1) if re.search(r'!\[[^\]]*\]\(|^\s*\.\.\s+(?:image|figure)::',line)],
        include_reference_lines=[i for i,line in enumerate(lines,1) if re.search(r'^\s*\.\.\s+(?:include|literalinclude)::',line)],
        copyright_license_lines=[i for i,line in enumerate(lines,1) if re.search(r'copyright|license|licence|public domain|CC0',line,re.I)],
        hyperlink_lines=[i for i,line in enumerate(lines,1) if re.search(r'https?://',line)],
        dependencies='Figures, includes, external references and per-document license clauses need independent completeness and rights review; a complete source member alone does not prove self-contained semantics.')


def measure_project(project, base, counter):
    repo, branch, _=PROJECTS[project]
    archive_path=base/(project+'.tar.gz')
    checkpoint=base/(project+'.measurements.json')
    rows=json.loads(checkpoint.read_text()) if checkpoint.exists() else []
    indexed={r['path']:r for r in rows}
    inventory=[]
    license_rows=[]
    with tarfile.open(archive_path,'r|*') as archive:
        for member in archive:
            if not member.isfile():
                continue
            parts=PurePosixPath(member.name).parts
            if len(parts)==2 and re.search(r'^(?:LICENSE|COPYING|NOTICE|COPYRIGHT|PATENTS)(?:[-_.]|$)',parts[-1],re.I):
                raw=archive.extractfile(member).read()
                path=base/'licenses'/project/parts[-1]
                write_once(path,raw)
                license_rows.append(dict(path=member.name,raw_path=path.relative_to(ROOT).as_posix(),bytes=len(raw)))
            if not eligible(project,member.name):
                continue
            inventory.append(dict(path=member.name,raw_bytes=member.size))
            if member.name in indexed:
                if indexed[member.name]['raw_bytes']!=member.size:
                    raise ValueError('Original member size changed; preserve previous record and investigate')
                continue
            relative='/'.join(parts[1:])
            url=f'https://raw.githubusercontent.com/{repo}/{branch}/{relative}'
            row=dict(project=project,upstream='github.com/'+repo,path=member.name,url=url,
                     archive_path=archive_path.relative_to(ROOT).as_posix(),raw_bytes=member.size,
                     below_64000_bytes=member.size<64000,status='unmeasured',accepted=False)
            raw=archive.extractfile(member).read()
            try:
                if len(raw)!=member.size:
                    raise ValueError('Native member incomplete')
                text,note=clean(raw)
                tokens=counter.count(text)
                row.update(tokens=tokens,reaches_32768=tokens>=32768,status='length_measured_pending_review',
                           cleaning=note,clean_bytes=len(text.encode()),dependency_clues=clues(text))
                if tokens>=32768:
                    folder=base/'samples'/project
                    raw_path=folder/(parts[-1]+'.raw.txt')
                    clean_path=folder/(parts[-1]+'.clean.txt')
                    write_once(raw_path,raw)
                    write_once(clean_path,text.encode())
                    quality=inspect_quality(Candidate(project+':'+member.name,text))
                    row.update(raw_path=raw_path.relative_to(ROOT).as_posix(),clean_path=clean_path.relative_to(ROOT).as_posix(),
                               quality_findings=quality['findings'],quality_counts=quality['counts'])
            except Exception as exc:
                row.update(status='measurement_failed',error_type=type(exc).__name__,error=str(exc))
            rows.append(row)
            indexed[member.name]=row
            if len(rows)%50==0:
                write_json(checkpoint,rows)
                print(project,'measured',len(rows),'long',sum(r.get('reaches_32768',False) for r in rows),flush=True)
    write_json(checkpoint,rows)
    write_json(base/(project+'.inventory.json'),dict(archive_bytes=archive_path.stat().st_size,members=inventory,licenses=license_rows))
    return rows,license_rows


def recount_document_examples(base, rows, counter):
    """Count only the two inspected examples and keep their cleaning failures."""
    known = {'peps-main/peps/pep-0538.rst': [704, 711, 1008],
             'peps-main/peps/pep-3117.rst': [77, 135]}
    wanted = {row['path']: row for row in rows if row['path'] in known
              and row['status'] in ('measurement_failed', 'counted_only_cleaning_rejected')
              and row.get('error') == 'Empty, binary or replacement-character text'}
    reviews = []
    with tarfile.open(base/'python.tar.gz', 'r|*') as archive:
        for member in archive:
            if member.name not in wanted or not member.isfile():
                continue
            row = wanted[member.name]
            raw = archive.extractfile(member).read()
            text = raw.decode('utf-8-sig', errors='strict').replace('\r\n','\n').replace('\r','\n')
            actual = [i for i,line in enumerate(text.splitlines(),1) if '\ufffd' in line]
            if actual != known[member.name] or '\x00' in text:
                if 'bypass_counter_review' in row:
                    raise ValueError('Previously reviewed example differs from stored evidence')
                continue
            tokens = counter.count(text)
            review = dict(path=member.name, tokens=tokens, reaches_32768=tokens>=32768,
                          cleaning_passed=False, status='counted_only_cleaning_rejected',
                          reviewed_example_lines=known[member.name],
                          actual_replacement_lines=actual,
                          basis='Project review of intentional replacement examples. Only normalized raw text was counted. Global cleaning still rejected this file.')
            if 'cleaning_failure' not in row:
                row['cleaning_failure']={k:row.get(k) for k in ('status','error_type','error')}
            row.update(review, bypass_counter_review=review)
            reviews.append(review)
    write_json(base/'replacement-example-review.json',reviews)
    write_json(base/'python.measurements.json',[r for r in rows if r['project']=='python'])
    return reviews


def summarize(base, rows, licenses):
    summary=dict(scope='offline complete natural design-document member census, not accepted delivery',projects={},
                 documents=len(rows),cleaning_passed_count=sum(r['status']=='length_measured_pending_review' for r in rows),
                 bypass_counted_count=sum('bypass_counter_review' in r for r in rows),statuses=dict(Counter(r['status'] for r in rows)),
                 long_count=sum(r.get('reaches_32768',False) for r in rows),
                 below_64000_bytes=sum(r['below_64000_bytes'] for r in rows),
                 long_below_64000_bytes=sum(r.get('reaches_32768',False) and r['below_64000_bytes'] for r in rows),
                 max_tokens=max((r.get('tokens',0) for r in rows),default=0),accepted=0,
                 network_requests_by_this_script=0,license_evidence=licenses)
    for project in PROJECTS:
        cohort=[r for r in rows if r['project']==project]
        summary['projects'][project]=dict(documents=len(cohort),measured=sum('tokens' in r for r in cohort),
            long_count=sum(r.get('reaches_32768',False) for r in cohort),
            below_64000_bytes=sum(r['below_64000_bytes'] for r in cohort),
            long_below_64000_bytes=sum(r.get('reaches_32768',False) and r['below_64000_bytes'] for r in cohort),
            max_tokens=max((r.get('tokens',0) for r in cohort),default=0),
            max_document=max(cohort,key=lambda r:r.get('tokens',0))['path'] if cohort else None,
            statuses=dict(Counter(r['status'] for r in cohort)))
    fields=['project','upstream','path','url','archive_path','raw_bytes','below_64000_bytes','tokens','reaches_32768','status','raw_path','clean_path']
    with (base/'items.csv').open('w',newline='',encoding='utf-8') as stream:
        writer=csv.DictWriter(stream,fieldnames=fields,extrasaction='ignore')
        writer.writeheader()
        writer.writerows(rows)
    write_json(base/'summary.json',summary)
    (base/'README.md').write_text('''# 官方语言设计文档完整原件盘点

离线顺序读取已留存的三个官方仓库归档（来源与实际联网字节见 requests.tsv，原目录见 *.list）。不联网，不安装、不导入或执行采集对象，不用内容摘要、指纹，不写数据库。

完整分母仅包括一层自然发布文档：peps-main/peps/pep-数字.rst，rfcs-main/text/*.md，proposal-master/design/*.{md,markdown,rst}；不递归拼入附录目录、不合并主题，不将文档修订另算新增。逐份完整读原始成员，UTF-8 失败与不足均记录，复用既有 clean 和 Qwen2.5 全文计数。全部文档都计数，不预设 64KB 筛选，专门统计该大小边界会漏掉多少达长件。两份 PEP（0538、3117）被全局清洗器因 U+FFFD 拒绝；经核实，它们是原件刻意展示的替换字符，在本机保留 replacement-example-review.json，以不删改字符的 UTF-8/换行规范化原文旁路 Qwen 计数。状态 counted_only_cleaning_rejected 明确不是清洗通过，不修改全局清洗器，不把例外量计为可交付，原清洗失败原因仍保留。

全部原始材料留在官方 tar.gz 中；仅达 32,768 Token 的完整独立原件另留 .raw.txt 和 .clean.txt。*.measurements.json 保留全部逐件结果与失败，可复跑恢复而不重计既有对象。items.csv 列全部分母、来源、档位、Token 及达长原件路径。各项目 *.inventory.json 包含原始文件大小和顶层许可；licenses/ 保存顶层许可原文（若有），逐文版权及许可声明行号另列。未见顶层许可不等于无权利声明，也不能据此承诺可用。

技术规范/提案有独立自然边界，但图片、include、外链和引用仍可能是关键依赖。逐件记录相关行号以便复核，保留完整文档并不等于其所有语义依赖齐备。清洗记录包含隐私替换统计，署名与许可冲突、禁收、工程深度、全局同文与相似性、独立质审及正式 JSONL 回读未完成；不能将达长件当净入选。本子任务验收量为 0。三个仓库为定向补充，不能并入随机 300 项的上游分母或外推总体。

运行：.venv/bin/python scripts/measure_design.py。

```json
'''+json.dumps(summary,ensure_ascii=False,indent=2)+'\n```\n',encoding='utf-8')
    return summary


def main():
    counter=CounterTokens(WORK/'models/qwen2.5.json')
    all_rows=[]
    all_licenses={}
    for project in PROJECTS:
        rows,licenses=measure_project(project,BASE,counter)
        all_rows.extend(rows)
        all_licenses[project]=licenses
    recount_document_examples(BASE, all_rows, counter)
    print(json.dumps(summarize(BASE,all_rows,all_licenses),ensure_ascii=False),flush=True)


if __name__=='__main__':
    main()
