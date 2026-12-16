#!/usr/bin/env python3
"""Bounded RFC Editor feasibility probe; never imports the collection database."""
import argparse
import json
import re
import sys
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from datacollect.text import CounterTokens, clean, length_status, same_text

WORK = ROOT / 'work/standards'
RFC_IDS = range(9110, 9115)  # Original RFC identifiers, not internal revisions.


def official(url):
    parts = urlsplit(url)
    return parts.scheme == 'https' and parts.hostname == 'www.rfc-editor.org'


def inspect(number, counter):
    url = f'https://www.rfc-editor.org/rfc/rfc{number}.txt'
    raw_path = WORK / f'rfc{number}.txt'
    meta_path = WORK / f'rfc{number}.json'
    if raw_path.exists():
        meta = json.loads(meta_path.read_text())
        if meta['url'] != url or not official(meta['final_url']):
            raise ValueError('cached provenance mismatch')
        origin = 'cached original; no network request'
    else:
        request = Request(url, headers={'User-Agent': 'DataCollect feasibility study', 'Accept': 'text/plain'})
        with urlopen(request, timeout=30) as response:
            final_url = response.geturl()
            if not official(final_url):
                raise ValueError('unexpected final origin')
            raw = response.read()
            expected = response.headers.get('Content-Length')
            meta = {'url': url, 'final_url': final_url, 'status': response.status,
                    'content_type': response.headers.get_content_type(),
                    'content_length': int(expected) if expected else None,
                    'fetched_at': datetime.now(timezone.utc).isoformat()}
        if meta['status'] != 200 or meta['content_type'] != 'text/plain':
            raise ValueError('not a successful native plain text response')
        if expected and len(raw) != int(expected):
            raise ValueError('incomplete transfer')
        raw_path.write_bytes(raw)
        meta_path.write_text(json.dumps(meta, indent=2) + '\n')
        origin = 'downloaded original'
    raw = raw_path.read_bytes()
    if (meta['status'] != 200 or meta['content_type'] != 'text/plain'
            or (meta['content_length'] is not None and meta['content_length'] != len(raw))):
        raise ValueError('Cached original does not match transfer evidence')
    decoded = raw.decode('utf-8-sig').replace('\r\n', '\n').replace('\r', '\n')
    cleaned, cleaning = clean(raw)
    checks = {
        'rfc_identifier_at_start': bool(re.search(rf'Request for Comments: {number}\b', decoded[:1500])),
        'abstract_at_start': 'Abstract' in decoded[:2500],
        'status_declaration_at_start': 'Status of This Memo' in decoded[:4000],
        'copyright_declaration_at_start': 'Copyright Notice' in decoded[:6000],
        'contents_at_start': 'Table of Contents' in decoded[:8000],
        'introduction_body': bool(re.search(r'^1\.  Introduction\s*$', decoded, re.M)),
        'references_body': bool(re.search(r'^\d+\. +References\s*$', decoded, re.M)),
        'authors_section_near_end': bool(re.search(r"^Author(?:s['’]?|['’]s)? Address(?:es)?\s*$", decoded[-12000:], re.M)),
        'terminal_newline': decoded.endswith('\n'),
        'transfer_length_matches': meta['content_length'] is None or meta['content_length'] == len(raw),
        'ietf_rights_notice': 'https://trustee.ietf.org/license-info' in decoded,
    }
    out_path = WORK / f'rfc{number}.clean.txt'
    out_path.write_text(cleaned, encoding='utf-8')
    count = counter.count(cleaned)
    return {'rfc': number, 'url': url, 'original': str(raw_path.relative_to(ROOT)),
            'candidate': str(out_path.relative_to(ROOT)), 'retrieval': origin,
            'raw_bytes': len(raw), 'clean_bytes': len(cleaned.encode('utf-8')),
            'tokens': count, 'length_status': length_status(count), 'checks': checks,
            'structure_evidence_only': all(checks.values()),
            'privacy_unique_values': cleaning['anonymized_unique_values'],
            'indentation_line_count_preserved': sum(bool(re.match(r'^[ \t]+\S', x)) for x in decoded.splitlines()) == sum(bool(re.match(r'^[ \t]+\S', x)) for x in cleaned.splitlines()),
            'line_count_preserved': len(decoded.splitlines()) == len(cleaned.splitlines()),
            'form_feeds': decoded.count('\f'),
            'pre_2008_modification_notice': 'before November' in decoded and '2008' in decoded[:6500],
            'revised_bsd_code_notice': 'Revised BSD License' in decoded[:6500],
            'pending': cleaning['pending']}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--tokenizer', type=Path, default=ROOT / 'work/models/qwen2.5.json')
    args = parser.parse_args()
    WORK.mkdir(parents=True, exist_ok=True)
    counter = CounterTokens(args.tokenizer)
    records = []
    for number in RFC_IDS:
        try:
            records.append(inspect(number, counter))
        except Exception as error:
            # Exception strings can include retrieved material; retain the class only.
            records.append({'rfc': number, 'error': type(error).__name__})
    duplicates = []
    successful = [r for r in records if 'candidate' in r]
    for index, left in enumerate(successful):
        for right in successful[index + 1:]:
            if same_text((ROOT / left['candidate']).read_text(), (ROOT / right['candidate']).read_text()):
                duplicates.append([left['rfc'], right['rfc']])
    run = {'time': datetime.now(timezone.utc).isoformat(), 'tokenizer': str(args.tokenizer),
           'records': records, 'exact_duplicate_pairs_within_research_set': duplicates,
           'trial_database_writes': 0, 'delivery_count': 0}
    with (WORK / 'runs.jsonl').open('a') as stream:
        stream.write(json.dumps(run, ensure_ascii=False) + '\n')
    lines = ['# RFC 官方标准独立渠道可行性调查', '',
        '研究范围：RFC Editor 原站 9110–9114，每篇完整原生 .txt 独立处理，不拼接、不截断、不执行。仅研究集，未入试采库、未生成交付，正式有效供给为 0。', '',
        '验证目标：规范 §4.2/§4.3/§9 的可核验原始单篇、逐条长度和完整性证据；复用 clean 与 CounterTokens。计数使用本地 Qwen2.5 tokenizer 全文编码，不加特殊符号、不截断、不填充。', '',
        f'运行时间：{run["time"]}。运行记录 runs.jsonl 追加保留；原件存在即复用，不重新请求、不覆盖原件。', '',
        '| 原件 | 原始字节 | 清洗字节 | 清洗后精确 Token | 长度状态 | 结构线索全部具备 |', '|---|---:|---:|---:|---|---|']
    for record in records:
        if 'error' in record:
            lines.append(f'| RFC {record["rfc"]} | 获取/处理失败：{record["error"]} | — | — | 未判定 | 未判定 |')
        else:
            lines.append(f'| [RFC {record["rfc"]}]({record["url"]}) | {record["raw_bytes"]} | {record["clean_bytes"]} | {record["tokens"]} | {record["length_status"]} | {record["structure_evidence_only"]} |')
    lines.extend(['', '内部达长阈值为 32,768 Token，32,000 至 32,767 单列边界。仅核对长度和研究集内的完整正文。发现 ' + str(len(duplicates)) + ' 对完全重复，尚未与全库核对或评审相似性。', '',
        '完整性检查保留于运行记录：HTTP 200、原站 HTTPS、原生 text/plain、可用时传输长度相等、原件编号、开头摘要/状态/权利声明/目录、正文引言和参考文献、末尾作者地址章节、末尾换行。此为结构证据，不能证明每处内容无缺失；未逐项核对目录全部章节、图表及交叉引用，也未进行人工复核。', '',
        '版式：只按现有 clean 规范编码、换行与邮箱/带标签标识匿名化；原有章节、缩进、正文顺序和纯文本图表未主动删除。运行记录包含行数、缩进行数是否保留与分页符数量；这不是图表语义无损证明。', '',
        '隐私：现有清洗器发现类别和唯一替换数量见 runs.jsonl，不记录匹配明文。未标记的电话、地址、姓名、账号及示例身份仍需检查，作者署名和贡献者表中个人信息与权利归属要求的冲突尚待复核。原件仅本地研究证据，可能包含个人信息，不应直接交付。', '',
        '权利：各原件含 IETF 声明及 [IETF Trust 法律条款链接](https://trustee.ietf.org/license-info)，代码摘取涉及 Revised BSD 通知；部分原件另有早期材料修改限制（逐篇布尔记录见 runs.jsonl）。匿名化可能影响署名或修改条款；尚未评估训练、改写、再分发授权，不作法律认可。', '',
        '内容与规模限制：安全章节包含协议威胁分析，禁收范围、技术深度、标准单独成篇与采购条款配套实现要求、跨 RFC 重复声明及引用、全局近似材料均待复核。五篇定向样本不能推算渠道规模或产能。发现量、下载成功量与长度通过量均不代表人工抽检或采购验收。', '',
        f'成功获取并计数 {len(successful)}/5 篇，清洗后达到 32,768 Token 的有 {sum(r["tokens"] >= 32768 for r in successful)} 篇。人工复核 0，采购验收 0，正式交付 0。'])
    (WORK / 'result.md').write_text('\n'.join(lines) + '\n')
    print(json.dumps({'processed': len(successful), 'failed': len(records) - len(successful), 'report': 'work/standards/result.md'}))


if __name__ == '__main__':
    main()
