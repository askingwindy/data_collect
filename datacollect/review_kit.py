"""Local, read-only human review materials. Evidence never grants approval."""
import csv
import html
import json
import re
from hashlib import sha256
from pathlib import Path
from types import SimpleNamespace

from .generated import HINTS
from .license_evidence import RIGHTS_NAME, member_scope
from .objects import checked, text_key
from .screening import Candidate, inspect_quality, physical_lines
from .selection import blocking_review, checked_boundary, rebuild
from .pair_review import evidence as pair_evidence
from .pair_triage import valid_snippets
from .review_decisions import PAIR_FIELDS
from .text import find_pii_candidates

DECISION_FIELDS = ('stage,item_id,text_id,source_id,raw_location,text_location,text_sha256,'
                   'rights_location,rights_url,rights_sha256,task_id,related_text_id,'
                   'related_text_sha256,evidence_key,decision,reviewer,basis,elapsed_seconds,rejected_text_id').split(',')
STYLE = '''body{font:16px system-ui;max-width:1200px;margin:24px auto;padding:0 16px;color:#172334}article{border:1px solid #cbd5e1;padding:20px;margin:18px 0;border-radius:8px}pre{white-space:pre-wrap;overflow-wrap:anywhere;background:#f1f5f9;padding:12px;font-size:13px}a{color:#154bc0}summary{cursor:pointer}label{margin-right:16px}.warning{color:#963b00}dt{font-weight:bold}dd{margin-bottom:8px}input{padding:8px}table{border-collapse:collapse}td,th{padding:8px;border:1px solid #ddd}'''


def escaped(value):
    return html.escape(str(value), quote=True)


def jsonable(value):
    if isinstance(value, bytes):
        return value.hex()
    if isinstance(value, dict):
        return {k: jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [jsonable(v) for v in value]
    return value if value is None or isinstance(value, (str, int, float, bool)) else str(value)


def parse_note(value):
    return json.loads(value) if isinstance(value, str) else value or {}


def body_page(title, text):
    # LF-only physical lines agree with quality evidence, including RFC form feeds.
    lines = ''.join(f'<span id="L{n}"><a href="#L{n}">{n:6}</a>  {escaped(line)}</span>\n'
                    for n, line in enumerate(physical_lines(text), 1))
    return f'<!doctype html><meta charset="utf-8"><title>{escaped(title)}</title><style>{STYLE}</style><h1>{escaped(title)}</h1><p>内部人审材料；原始资料可能含未脱敏内容，不作为客户交付件。</p><pre>{lines}</pre>'


def license_hits(text):
    patterns = {'SPDX': r'SPDX-License-Identifier:\s*([^\n]+)',
                'Apache-2.0 wording': r'Apache License,?\s*(?:Version\s*)?2\.0',
                'MIT wording': r'Permission is hereby granted, free of charge',
                'BSD wording': r'Redistribution and use in source and binary forms',
                'GPL wording': r'GNU (?:AFFERO |LESSER )?GENERAL PUBLIC LICENSE',
                'MPL wording': r'Mozilla Public License',
                'restriction wording': r'all rights reserved|no redistribution|proprietary|confidential'}
    return [dict(group=label, line=n, matched=m.group(0)[:300])
            for n, line in enumerate(physical_lines(text), 1)
            for label, pattern in patterns.items() for m in re.finditer(pattern, line, re.I)]


def _license_scope(paths, declaration):
    if not RIGHTS_NAME.fullmatch(Path(declaration).name):
        return None
    if '/' not in declaration:
        return 'root'
    return next((scope for path in paths if (scope := member_scope(path, declaration))), None)


def inspect_header(text):
    """Locate lightweight generation/bundle wording for humans without changing screening."""
    patterns = {
        'generation_header': re.compile(r'(?i)@generated\b|\bgenerated\s+by\b|\bautomatically\s+(?:built|generated)\b|\bdo\s+not\s+edit\b'),
        'bundle_header': re.compile(r'\bparcelRequire\s*=|\b(?:webpackBootstrap|webpackUniversalModuleDefinition|__webpack_modules__|__webpack_require__)\b|\bbrowserify\b', re.I),
    }
    findings = []
    lines = text[:32768].split('\n')[:120]
    for number, line in enumerate(lines, 1):
        for name, pattern in patterns.items():
            for match in pattern.finditer(line):
                findings.append(dict(rule=name, line=number, matched=match.group(0)[:200],
                    reason='文件头生成或打包标记，需要人工核对原生边界、手写逻辑与模板占比。仅作提示，不改变初筛或判退。'))
    return dict(scan='首32768字符内最多120物理行', findings=findings)


def _material(output, item_id, label, text):
    relative = f'text/{item_id}-{label}.html'
    (output / relative).write_text(body_page(f'{item_id} · {label}', text), encoding='utf-8')
    return relative


def _read(store, key):
    checked(key)
    if store.mode == 'prod':
        return store.objects.read(key)
    return (Path(store.objects.root) / key).read_bytes()


def _source_link(store, key, link_root):
    checked(key)
    if store.mode == 'prod' and not link_root:
        return None
    return ((Path(link_root) if link_root else Path(store.objects.root)) / key).resolve().as_uri()


def _license_record(output, item_id, index, path, text, scope, source_link):
    return dict(native_path=path, scope=scope, source_link=source_link,
                fulltext=_material(output, item_id, f'license-{index}', text),
                hits=license_hits(text), status='located_unreviewed')


def pair_materials(store, task_ids, output, link_root=None):
    """Export only current undecided tasks with snippets verified against both full bodies."""
    documents, forms = [], []
    reader = SimpleNamespace(objects=SimpleNamespace(read=lambda key: _read(store, key)))
    for number in task_ids:
        doc = dict(task_id=number, missing=[], sides={}, csv_row_exported=False)
        documents.append(doc)
        try:
            rows = store.query('SELECT * FROM data_pair_review_task WHERE task_id=%s', (number,))
            if len(rows) != 1:
                raise ValueError('未找到明确编号的配对任务')
            task = rows[0]
            doc['task'] = jsonable(task)
            if task['status'] != 'queued' or task.get('result_review_id') is not None:
                raise ValueError('配对任务已结案或不再是queued未决状态')
            record = pair_evidence(reader, task, require_snippets=True)
            doc['evidence'] = record
            candidates = []
            for side, letter in [('left', 'a'), ('right', 'b')]:
                text_id, digest = task['text_id_' + letter], task['sha_' + letter]
                originals = store.query('SELECT t.text_id,t.text_sha256,t.text_location,c.item_id,c.native_key,'
                    'c.raw_location,c.url,s.channel,s.project FROM data_text t LEFT JOIN data_candidate c USING(text_id) '
                    'LEFT JOIN data_source_registry s USING(source_id) WHERE t.text_id=%s ORDER BY c.item_id', (text_id,))
                if not originals:
                    raise ValueError(f'{side} 缺少当前正文')
                row = originals[0]
                if row['text_sha256'] != digest or row['text_location'] != text_key(digest):
                    raise ValueError(f'{side} 当前正文绑定与配对任务不匹配')
                raw = _read(store, row['text_location'])
                if sha256(raw).digest() != digest:
                    raise ValueError(f'{side} 当前正文实际字节与配对摘要不匹配')
                text = raw.decode('utf-8')
                candidates.append(Candidate(str(text_id), text))
                sources = []
                for origin in originals:
                    source = jsonable(origin)
                    if origin.get('raw_location'):
                        source['raw_link'] = _source_link(store, origin['raw_location'], link_root)
                    sources.append(source)
                relative = f'text/pair-{number}-{side}.html'
                (output / relative).write_text(body_page(f'配对 {number} · {side} · 正文 {text_id}', text), encoding='utf-8')
                doc['sides'][side] = dict(text_id=text_id, text_sha256=digest.hex(), fulltext=relative,
                    text_location=row['text_location'], source_link=_source_link(store, row['text_location'], link_root), sources=sources)
            snippets = record['differences']['snippets']
            if not valid_snippets(snippets, candidates[0], candidates[1]):
                raise ValueError('证据片段行号或文本与当前双侧全文不匹配')
            binding = dict(task_id=number, text_id=task['text_id_a'],related_text_id=task['text_id_b'],
                text_sha256=task['sha_a'].hex(),related_text_sha256=task['sha_b'].hex(),evidence_key=task['evidence_key'])
            form = {key: '' for key in DECISION_FIELDS}
            form.update({key: binding[key] for key in PAIR_FIELDS})
            form['stage'] = 'pair'
            forms.append(form)
            doc['csv_row_exported'] = True
        except (OSError, ValueError, KeyError, TypeError, UnicodeError) as error:
            doc['missing'].append(f'{type(error).__name__}: {error}')
    return documents, forms


def build_review_kit(store, item_ids, output, *, conditional_ids=(), blocking_tasks=None,
                     license_materials=None, link_root=None, quality_evidence=None, pair_task_ids=()):
    """Read selected MySQL rows and retained objects and write review files only under output.

    license_materials maps item IDs to {path,local_path,bytes?} references retained
    from the same pinned source. Caller is responsible for acquisition provenance.
    """
    remote = getattr(store.objects, 'bucket', None) is not None
    if store.mode != ('prod' if remote else 'dev'):
        raise ValueError('Source object store does not match the review environment')
    ids = list(dict.fromkeys(item_ids))
    tasks = list(dict.fromkeys(pair_task_ids))
    if (not ids and not tasks) or any(type(i) is not int or i < 1 for i in [*ids, *tasks]):
        raise ValueError('Provide positive item IDs or pair task IDs')
    conditional = set(conditional_ids)
    if not conditional <= set(ids):
        raise ValueError('Conditional IDs outside requested scope')
    output = Path(output).resolve()
    output.mkdir(parents=True, exist_ok=True)
    # Do not overwrite already filled human forms.
    if (output / 'decisions.csv').exists():
        raise FileExistsError('decisions.csv exists; retain human work and choose another output directory')
    (output / 'text').mkdir(exist_ok=True)
    selected = {r['item_id']: r for r in store.items(ids)}
    pair_documents, decisions = pair_materials(store, tasks, output, link_root)
    documents = []
    for number in ids:
        row = selected.get(number)
        doc = dict(item_id=number, conditional=number in conditional,
                   blocking_tasks=(blocking_tasks or {}).get(str(number), (blocking_tasks or {}).get(number, [])),
                   missing=[], licenses=[], snippets=[], quality=None)
        documents.append(doc)
        if row is None:
            doc['missing'].append('MySQL 中未找到来源记录')
            continue
        doc['source'] = jsonable(row)
        if row.get('channel') != 'GitHub' or row.get('kind') not in ('repo', 'pr'):
            doc['missing'].append('不是整仓或 PR 来源，未生成审核表单')
            continue
        doc['reviews'] = jsonable(store.query('SELECT * FROM data_review WHERE item_id=%s OR '
                             '(item_id IS NULL AND (text_id=%s OR related_text_id=%s)) ORDER BY review_id',
                             (number, row.get('text_id'), row.get('text_id'))))
        doc['blocking_reviews'] = [r for r in doc['reviews'] if blocking_review(r)]
        doc['pairs'] = jsonable(store.query("SELECT task_id,text_id_a,text_id_b,status,evidence_key FROM "
                            "data_pair_review_task WHERE (text_id_a=%s OR text_id_b=%s) AND status<>'done'",
                            (row.get('text_id'), row.get('text_id'))))
        bodies = {}
        for label, field in [('raw', 'raw_location'), ('clean', 'text_location'), ('rights', 'rights_location')]:
            try:
                key = row.get(field)
                if not key:
                    raise ValueError('未记录对象路径')
                data = _read(store, key)
                text = data.decode('utf-8-sig')
                if not text.strip():
                    raise ValueError('空材料')
                bodies[label] = (data, text)
                doc[label + '_source_link'] = _source_link(store, key, link_root)
                displayed = text
                if label == 'raw':
                    displayed = json.dumps(json.loads(text), indent=2, ensure_ascii=False)
                doc[label + '_fulltext'] = _material(output, number, label, displayed)
            except (ValueError, OSError, UnicodeError) as error:
                doc['missing'].append(f'{field}: {type(error).__name__}: {error}')
        doc['token_provenance'] = 'data_text.token_count，当前材料不重新分词'
        if 'clean' in bodies:
            data, text = bodies['clean']
            if row.get('text_sha256') != sha256(data).digest():
                doc['missing'].append('清洗全文与 MySQL 正文摘要不一致')
            doc['quality'] = inspect_quality(Candidate(str(row.get('text_id')), text,
                source=dict(project=row['project'], path=row['native_key']), tokens=row.get('token_count')))
            doc['remaining_privacy_categories'] = sorted(find_pii_candidates(text))
            doc['header_hints'] = inspect_header(text)
            evidence = (quality_evidence or {}).get(str(row.get('text_id')))
            if evidence:
                source = evidence.get('source', {})
                if (source.get('project') == row['project'] and source.get('path') == row['native_key']
                        and evidence.get('token_count') == row.get('token_count')):
                    doc['historical_quality'] = evidence
                else:
                    doc['missing'].append('历史质审提示项目/原始路径/Token 不匹配，未绑定')
            lines = physical_lines(text)
            positions = {1, max(1, len(lines)//2), max(1, len(lines)-7)}
            positions.update(f['line'] for f in doc['header_hints']['findings'][:10])
            for finding in doc['quality']['findings']:
                positions.update(interval[0] for interval in finding['line_ranges'][:3])
            for start in sorted(positions):
                doc['snippets'].append(dict(start=start, end=min(len(lines), start+7),
                    text='\n'.join(lines[start-1:start+7])))
        paths, witnesses = [], []
        if 'raw' in bodies and 'clean' in bodies:
            try:
                _, note = rebuild(store, row, body=bodies['raw'][0], text=bodies['clean'][1])
                doc['cleaning'] = note
                material = json.loads(bodies['raw'][0])
                paths = [file['path'] for file in material['files']]
                witnesses = material.get('licenses', [])
                doc['path_hints'] = [name for name, pattern in HINTS.items()
                                     if any(pattern.search(p.lower()) for p in paths)]
            except ValueError as error:
                doc['missing'].append(f'原件重建: {error}')
        license_bytes = {}
        if 'rights' in bodies:
            try:
                proof = checked_boundary(row, bodies['rights'][0])
                rights_path = proof['license_path']
                license_bytes[rights_path] = bodies['rights'][0]
                doc['licenses'].append(_license_record(output, number, 0, rights_path, bodies['rights'][1],
                    'root', doc['rights_source_link']))
                for witness in witnesses:
                    path, content = witness['path'], witness.get('text')
                    if path == rights_path:
                        continue
                    if not content:
                        doc['missing'].append(f'缺少许可正文 {path}')
                        continue
                    license_bytes[path] = content.encode()
                    doc['licenses'].append(_license_record(output, number, len(doc['licenses']), path, content,
                        _license_scope(paths, path) or '待确认适用范围', doc['raw_source_link']))
            except (ValueError, KeyError) as error:
                doc['missing'].append(f'许可材料与原件记录不符 {error}')
        for ref in (license_materials or {}).get(str(number), (license_materials or {}).get(number, [])):
            try:
                scope = _license_scope(paths, ref['path'])
                if scope is None:
                    raise ValueError('不是该原生路径的祖先许可/NOTICE')
                file = Path(ref['local_path']).resolve()
                data = file.read_bytes()
                if not data or ref.get('bytes', len(data)) != len(data):
                    raise ValueError('许可字节缺失或与保留证据不一致')
                if ref['path'] in license_bytes:
                    if license_bytes[ref['path']] != data:
                        raise ValueError('同一原始许可路径出现不同正文')
                    existing = next(m for m in doc['licenses'] if m['native_path'] == ref['path'])
                    existing['url'] = ref.get('url')
                    continue
                license_bytes[ref['path']] = data
                doc['licenses'].append(_license_record(output, number, len(doc['licenses']), ref['path'],
                    data.decode('utf-8-sig'), scope, file.as_uri()))
                doc['licenses'][-1]['url'] = ref.get('url')
            except (ValueError, OSError, UnicodeError) as error:
                doc['missing'].append(f'许可 {ref.get("path")}: {error}')
        for stage in ('quality', 'license'):
            form = {key: '' for key in DECISION_FIELDS}
            form.update({key: jsonable(row.get(key)) or '' for key in
                        ('item_id','text_id','source_id','raw_location','text_location','text_sha256','rights_location','rights_url')})
            form.update(stage=stage, rights_sha256=sha256(bodies['rights'][0]).hexdigest() if 'rights' in bodies else '')
            decisions.append(form)
    with (output / 'decisions.csv').open('w', encoding='utf-8-sig', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=DECISION_FIELDS)
        writer.writeheader()
        writer.writerows(decisions)
    result = dict(scope='local_read_only_review_materials_not_acceptance', requested=len(ids),
                  found=len(selected), conditional=len(conditional), missing_items=sum(bool(d['missing']) for d in documents),
                  decisions=0, database_writes=0, network_requests=None if remote else 0,
                  source_storage='OSS' if remote else 'local', items=documents,
                  pair_requested=len(tasks),pair_exported=sum(d['csv_row_exported'] for d in pair_documents),pairs=pair_documents)
    (output / 'materials.json').write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding='utf-8')
    (output / 'index.html').write_text(render(result), encoding='utf-8')
    return result


def render(result):
    out = [f'<!doctype html><html lang="zh"><meta charset="utf-8"><title>逐来源人工质审与许可</title><style>{STYLE}</style>',
           '<h1>逐来源人工质审与许可</h1><p>内部材料，仅本地审阅。机器无提示不等于质审通过；许可归组只辅助定位条款，不代表授权。所有决定、审核人、依据和工时均待人工填写。</p>',
           f'<p>请求 {result["requested"]} 件，找到 {result["found"]} 件，条件释放 {result["conditional"]} 件，缺证/异常 {result["missing_items"]} 件。人工核准 0，正式入选 0，提交 0，采购验收 0。</p>',
           '<p><a href="decisions.csv">下载待填 CSV（UTF-8 BOM）</a> · <a href="materials.json">机器可读材料清单</a></p>',
           '<p>CSV 每件分 quality / license 两行，分别填 passed / rejected / deferred、reviewer、basis、elapsed_seconds；逐来源单独决定。条件释放件仍须先解除配对阻塞。此页不保存或代填决定。</p>',
           '<input id="query" placeholder="筛选编号、项目、路径或提示" style="width:70%"><label><input id="conditional" type="checkbox">仅条件释放</label>']
    if result.get('pairs'):
        out.append('<h2>明确编号配对人工复核</h2><p>先核配对，再逐来源质审与许可。pair行决定可填independent / reject / deferred。拒收时需明确rejected_text_id。决定、审核人、依据、用时全部留空。</p>')
        out.append('<nav>' + ' · '.join(f'<a href="#pair-{p["task_id"]}">配对 {p["task_id"]}</a>' for p in result['pairs']) + '</nav>')
        for pair in result['pairs']:
            task = pair.get('task', {})
            out.append(f'<article id="pair-{pair["task_id"]}" data-conditional="0" data-project=""><h2>配对 {pair["task_id"]} · 正文 {task.get("text_id_a")} / {task.get("text_id_b")}</h2>')
            out.append(f'<p>当前任务状态 {escaped(task.get("status"))}。CSV绑定行 {"已准备，决定待人工" if pair["csv_row_exported"] else "未导出，须先处理缺证"}。</p><pre>{escaped(json.dumps(task,ensure_ascii=False,indent=2))}</pre>')
            if pair['missing']:
                out.append('<pre class="warning">'+escaped('\n'.join(pair['missing']))+'</pre>')
            for side, original in pair['sides'].items():
                link = f' · <a href="{escaped(original["source_link"])}">正文原文件</a>' if original['source_link'] else ''
                out.append(f'<p>{side} 正文 {original["text_id"]} · <a href="{escaped(original["fulltext"])}">全文（物理行号）</a>{link}</p><pre>{escaped(json.dumps(original["sources"],ensure_ascii=False,indent=2))}</pre>')
                for source in original['sources']:
                    if source.get('raw_link'):
                        out.append(f'<p>{escaped(source.get("project"))} / {escaped(source.get("native_key"))} · <a href="{escaped(source["raw_link"])}">原件清单</a></p>')
            for snippet in pair.get('evidence', {}).get('differences', {}).get('snippets', []):
                out.append(f'<h3>{escaped(snippet.get("kind"))}</h3>')
                for side in ('left', 'right'):
                    body = snippet.get(side, {})
                    link = pair['sides'].get(side, {}).get('fulltext', '')
                    out.append(f'<p><a href="{escaped(link)}#L{body.get("start")}">{side} L{body.get("start")}–L{body.get("end")}</a></p><pre>{escaped(body.get("text", ""))}</pre>')
            proof = pair.get('evidence', {}).get('differences', {})
            out.append('<details><summary>机器比较指标及局限（不是人工决定）</summary><pre>' + escaped(json.dumps({k:v for k,v in proof.items() if k!='snippets'},ensure_ascii=False,indent=2)) + '</pre></details>')
            out.append('<p>配对决定：________ 审核人：________ 依据：________ 用时（秒）：________ 拒收正文ID：________</p></article>')
    projects = sorted({d.get('source', {}).get('project', '') for d in result['items']})
    out.append('<label>项目 <select id="project"><option value="">全部</option>' + ''.join(f'<option>{escaped(p)}</option>' for p in projects) + '</select></label><nav><details><summary>点击目录（按候选编号）</summary><ul>')
    for doc in result['items']:
        row = doc.get('source', {})
        out.append(f'<li><a href="#item-{doc["item_id"]}">{doc["item_id"]} · {escaped(row.get("project","缺来源"))} · {escaped(row.get("native_key",""))}</a></li>')
    out.append('</ul></details></nav>')
    for doc in result['items']:
        row = doc.get('source', {})
        title = f'{doc["item_id"]} · {row.get("project", "缺来源")} · {row.get("native_key", "")}'
        out.append(f'<article id="item-{doc["item_id"]}" data-conditional="{int(doc["conditional"])}" data-project="{escaped(row.get("project", ""))}"><h2>{escaped(title)}</h2>')
        out.append(f'<p>正文 ID {row.get("text_id")} · 来源 ID {row.get("source_id")} · Token {row.get("token_count")} · 状态 {escaped(row.get("status"))} / {escaped(row.get("content_status"))}</p>')
        out.append(f'<p class="warning">{"条件释放，仍需人工解除配对阻塞" if doc["conditional"] else "待逐来源人工质审及许可决定"}；配对任务 {escaped(doc["blocking_tasks"])}；当前未结配对 {escaped([t["task_id"] for t in doc.get("pairs",[])])}</p>')
        for label, name in [('raw','原件清单（JSON）'),('clean','清洗全文'),('rights','保留许可全文')]:
            if doc.get(label + '_fulltext'):
                out.append(f'<a href="{escaped(doc[label+"_fulltext"])}">{name}（行号）</a>　')
                if doc[label + '_source_link']:
                    out.append(f'<a href="{escaped(doc[label+"_source_link"])}">原文件</a>　')
        for field in ('url','rights_url','raw_location','text_location','rights_location','boundary_note'):
            out.append(f'<p><b>{field}</b> {escaped(row.get(field))}</p>')
        out.append(f'<p>路径提示：{escaped(doc.get("path_hints",[]))}；原生边界、逻辑连续、完整性、工业深度与禁收内容请查全文人工确认。</p>')
        if doc['missing']:
            out.append('<pre class="warning">缺证/异常：\n'+escaped('\n'.join(doc['missing']))+'</pre>')
        if doc.get('header_hints', {}).get('findings'):
            out.append('<h3 class="warning">文件头生成 / 打包提示（待人工核对）</h3>')
            for hint in doc['header_hints']['findings']:
                out.append(f'<p><a href="{doc["clean_fulltext"]}#L{hint["line"]}">L{hint["line"]}</a> · {escaped(hint["rule"])} · {escaped(hint["matched"])}。{escaped(hint["reason"])}</p>')
        for label, value in [('当前全文质量提示', doc.get('quality')), ('脱敏加工与语义提示',doc.get('cleaning')),
                             ('正文剩余隐私类别',doc.get('remaining_privacy_categories')), ('历史质审提示（按正文/项目/路径核对）',doc.get('historical_quality')),
                             ('历史审查记录（含已解阻记录，非当前阻塞权威）',doc.get('reviews'))]:
            out.append(f'<details><summary>{label}</summary><pre>{escaped(json.dumps(value, ensure_ascii=False, indent=2))}</pre></details>')
        for snip in doc['snippets']:
            out.append(f'<p><a href="{doc["clean_fulltext"]}#L{snip["start"]}">清洗正文 L{snip["start"]}–L{snip["end"]}</a></p><pre>{escaped(snip["text"])}</pre>')
        out.append('<h3>祖先许可 / NOTICE 可读证据</h3>')
        for material in doc['licenses']:
            out.append(f'<p>{escaped(material["native_path"])} · {escaped(material["scope"])} · 未审核 · <a href="{escaped(material["fulltext"])}">逐行全文</a></p><pre>{escaped(json.dumps(material["hits"], ensure_ascii=False, indent=2))}</pre>')
        out.append('<p>人工质审决定：________　审核人：________　依据：________　用时（秒）：________</p><p>人工许可决定：________　审核人：________　依据：________　用时（秒）：________</p></article>')
    out.append('''<script>function filter(){const q=document.getElementById('query').value.toLowerCase();const c=document.getElementById('conditional').checked;const p=document.getElementById('project').value;document.querySelectorAll('article').forEach(a=>a.hidden=!a.textContent.toLowerCase().includes(q)||(c&&a.dataset.conditional!=='1')||(p&&a.dataset.project!==p));}document.getElementById('query').addEventListener('input',filter);document.getElementById('conditional').addEventListener('change',filter);document.getElementById('project').addEventListener('change',filter);window.addEventListener('hashchange',()=>{const a=document.getElementById(location.hash.slice(1));if(a){a.hidden=false;a.scrollIntoView();}});</script></html>''')
    return ''.join(out)
