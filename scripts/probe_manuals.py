#!/usr/bin/env python3
"""Independent RFC and official manual research; no database or delivery writes."""
import argparse
import csv
import json
import re
import sys
from datetime import datetime, timezone
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from datacollect.text import CounterTokens, clean, length_status, same_text


class GoArticle(HTMLParser):
    """Extract the native article, removing site controls before its first h1.

    Keep source whitespace in text nodes, in particular every pre block. HTML
    block boundaries become line breaks; table cells get tabs. No text is made up.
    """
    BLOCK = {'p', 'div', 'h1', 'h2', 'h3', 'h4', 'h5', 'h6', 'pre',
             'ul', 'ol', 'li', 'table', 'tr', 'blockquote', 'dl', 'dt', 'dd'}
    SKIP = {'script', 'style', 'nav', 'button', 'aside'}
    VOID = {'area', 'base', 'br', 'col', 'embed', 'hr', 'img', 'input',
            'link', 'meta', 'param', 'source', 'track', 'wbr'}

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.stack = []
        self.parts = []
        self.article_depth = None
        self.article_count = 0
        self.closed = False
        self.started = False
        self.skip_depth = None
        self.pre = None
        self.pres = []
        self.heading = None
        self.headings = []
        self.ids = []
        self.internal_links = []
        self.images = []

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag not in self.VOID:
            self.stack.append(tag)
        if tag == 'article' and 'Doc' in attrs.get('class', '').split():
            self.article_count += 1
            self.article_depth = len(self.stack)
        if self.article_depth is None:
            return
        if self.skip_depth is not None:
            return
        if tag in self.SKIP or attrs.get('id') == 'nav':
            if tag not in self.VOID:
                self.skip_depth = len(self.stack)
            return
        if tag == 'h1':
            self.started = True
        if not self.started:
            return
        if attrs.get('id'):
            self.ids.append(attrs['id'])
        if tag == 'a' and attrs.get('href', '').startswith('#'):
            self.internal_links.append(attrs['href'][1:])
        if tag == 'img':
            self.images.append(attrs.get('src'))
            if attrs.get('alt'):
                self.parts.append(attrs['alt'])
        if tag in self.BLOCK or tag in {'br', 'hr'}:
            self.parts.append('\n')
        if tag in {'td', 'th'}:
            self.parts.append('\t')
        if tag == 'li':
            self.parts.append('- ')
        if tag == 'pre':
            self.pre = []
        if re.fullmatch('h[1-6]', tag):
            self.heading = []

    def handle_endtag(self, tag):
        depth = len(self.stack)
        if self.skip_depth is not None:
            if depth == self.skip_depth:
                self.skip_depth = None
        elif self.article_depth is not None and self.started:
            if tag == 'pre' and self.pre is not None:
                self.pres.append(''.join(self.pre))
                self.pre = None
            if re.fullmatch('h[1-6]', tag) and self.heading is not None:
                self.headings.append(''.join(self.heading))
                self.heading = None
            if tag in self.BLOCK:
                self.parts.append('\n')
        # HTML permits omitted p/li end tags. The explicit native article close
        # still establishes the boundary even if those tags remain on the stack.
        if tag == 'article' and self.article_depth is not None:
            self.article_depth = None
            self.closed = True
        if tag in self.stack:
            del self.stack[len(self.stack) - 1 - self.stack[::-1].index(tag):]

    def handle_data(self, data):
        if self.article_depth is not None and self.started and self.skip_depth is None:
            self.parts.append(data)
            if self.pre is not None:
                self.pre.append(data)
            if self.heading is not None:
                self.heading.append(data)

    def result(self):
        if self.article_count != 1 or not self.closed or not self.started or self.pre is not None:
            raise ValueError('native article boundary missing or unclosed')
        return ''.join(self.parts).strip() + '\n'


def path_string(path):
    try:
        return str(path.resolve().relative_to(ROOT))
    except ValueError:
        return str(path.resolve())


def validate_url(row, url):
    parts = urlsplit(url)
    wanted = urlsplit(row['url'])
    host = 'www.rfc-editor.org' if row['source'] == 'RFC Editor' else 'go.dev'
    if parts.scheme != 'https' or parts.hostname != host or parts.path != wanted.path or parts.query:
        raise ValueError('original source path mismatch')


def obtain(row, directory, offline=False):
    validate_url(row, row['url'])
    suffix = '.txt' if row['source'] == 'RFC Editor' else '.html'
    raw_path = directory / (row['native_key'] + suffix)
    meta_path = directory / (row['native_key'] + '.json')
    requested = 0
    if raw_path.exists():
        raw = raw_path.read_bytes()
        meta = json.loads(meta_path.read_text(encoding='utf-8'))
    else:
        if offline:
            raise FileNotFoundError('offline original missing')
        request = Request(row['url'], headers={'User-Agent': 'DataCollect feasibility study'})
        with urlopen(request, timeout=30) as response:
            raw = response.read()
            length = response.headers.get('Content-Length')
            meta = {'url': row['url'], 'final_url': response.geturl(), 'status': response.status,
                    'content_type': response.headers.get_content_type(),
                    'content_length': int(length) if length else None,
                    'fetched_at': datetime.now(timezone.utc).isoformat()}
        # Retain the successful response body before extraction, even if later checks fail.
        raw_path.write_bytes(raw)
        meta_path.write_text(json.dumps(meta, indent=2) + '\n', encoding='utf-8')
        requested = len(raw)
    if meta['url'] != row['url']:
        raise ValueError('cached source mismatch')
    validate_url(row, meta['final_url'])
    expected_type = 'text/plain' if row['source'] == 'RFC Editor' else 'text/html'
    if meta['status'] != 200 or meta['content_type'] != expected_type:
        raise ValueError('unsuccessful native response')
    if meta['content_length'] is not None and meta['content_length'] != len(raw):
        raise ValueError('transfer length mismatch')
    return raw, raw_path, meta, requested


def inspect(row, directory, counter, offline=False):
    raw, raw_path, meta, requested = obtain(row, directory, offline)
    decoded = raw.decode('utf-8-sig').replace('\r\n', '\n').replace('\r', '\n')
    extraction = {}
    if row['source'] == 'Go':
        parser = GoArticle()
        parser.feed(decoded)
        parser.close()
        body = parser.result()
        extraction = {
            'article_count': parser.article_count, 'article_closed': parser.closed,
            'headings': parser.headings, 'heading_count': len(parser.headings),
            'all_headings_retained': all(h in body for h in parser.headings),
            'pre_blocks': len(parser.pres),
            'all_pre_blocks_retained_exactly_before_privacy': all(p in body for p in parser.pres),
            'internal_link_count': len(parser.internal_links),
            'missing_internal_targets': sorted(set(parser.internal_links) - set(parser.ids)),
            'images_requiring_semantic_review': parser.images,
            'navigation_removed': 'SiteBreadcrumb' not in body and 'Toggle theme' not in body,
        }
        extracted_path = directory / (row['native_key'] + '.extracted.txt')
        if extracted_path.exists() and extracted_path.read_text(encoding='utf-8') != body:
            raise ValueError('retained extraction differs from recomputed body')
        if not extracted_path.exists():
            extracted_path.write_text(body, encoding='utf-8')
        (directory / (row['native_key'] + '.extraction.json')).write_text(
            json.dumps(extraction, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    else:
        body = decoded
        extraction = {
            'native_plain_text_entire_response': True,
            'form_feeds': body.count('\f'),
            'terminal_newline': body.endswith('\n'),
            'reference_section_present': bool(re.search(r'^\s*\d+\.\s+References\s*$', body, re.M)),
            'copyright_notice_present': 'Copyright' in body,
            'ietf_rights_notice_present': 'trustee.ietf.org/license-info' in body,
        }
    cleaned, cleaning = clean(body.encode('utf-8'))
    out_path = directory / (row['native_key'] + '.clean.txt')
    existing_matches = not out_path.exists() or same_text(out_path.read_text(encoding='utf-8'), cleaned)
    if not existing_matches:
        raise ValueError('retained clean body differs from recomputed body')
    if not out_path.exists():
        out_path.write_text(cleaned, encoding='utf-8')
    normalized = ' '.join(body.split())
    checks = {
        'http_200': meta['status'] == 200,
        'native_source_url': True,
        'transfer_length_matches': meta['content_length'] is None or meta['content_length'] == len(raw),
        'start_marker_in_first_1500_characters': row['start_marker'] in normalized[:1500],
        'end_marker_in_last_12000_characters': row['end_marker'] in normalized[-12000:],
        'clean_file_readback_equal': same_text(out_path.read_text(encoding='utf-8'), cleaned),
        'line_count_preserved_after_privacy': len(body.splitlines()) == len(cleaned.splitlines()),
        'indented_line_count_preserved_after_privacy': sum(bool(re.match(r'^[ \t]+\S', x)) for x in body.splitlines()) == sum(bool(re.match(r'^[ \t]+\S', x)) for x in cleaned.splitlines()),
    }
    tokens = counter.count(cleaned)
    density = {}
    if row['native_key'] == 'rfc7932':
        # Native appendix boundaries are diagnostic only; never exported as samples.
        start = cleaned.index('\nAppendix A.  Static Dictionary Data\n')
        end = cleaned.index('\nAppendix B.  List of Word Transformations\n', start)
        dictionary_tokens = counter.count(cleaned[start:end])
        density = {'native_appendix': 'Appendix A. Static Dictionary Data',
                   'tokens': dictionary_tokens, 'whole_document_tokens': tokens,
                   'token_fraction': dictionary_tokens / tokens,
                   'status': 'data-dense; substantive depth requires review; no accepted supply'}
    return dict(row, original=path_string(raw_path), candidate=path_string(out_path),
                response_metadata=path_string(raw_path.with_suffix('.json')),
                retrieval='downloaded original' if requested else 'cached original; no request',
                request_count=int(bool(requested)), received_body_bytes_this_run=requested,
                raw_bytes=len(raw), clean_bytes=len(cleaned.encode('utf-8')), tokens=tokens,
                length_status=length_status(tokens), checks=checks, extraction=extraction,
                # Locate boundaries without copying author names into the report.
                first_nonempty_line_number=next(i for i, x in enumerate(cleaned.splitlines(), 1) if x.strip()),
                last_nonempty_line_number=max(i for i, x in enumerate(cleaned.splitlines(), 1) if x.strip()),
                privacy_unique_values=cleaning['anonymized_unique_values'], content_density_evidence=density,
                rights_status='pending review; source link recorded, permission not established',
                pending=cleaning['pending'], clean_recomputed_equal=existing_matches)


def report(run, source=None):
    records = [r for r in run['records'] if source is None or r['source'] == source]
    successful = [r for r in records if 'candidate' in r]
    lines = ['# 官方文档独立渠道调研' + ('：' + source if source else ''), '',
             '仅用于 §4.2、§4.3、§9 原生独立边界、逐条长度和完整性验证。无拼接或截断，未进入任务库、交付包或审核通过队列。', '',
             'RFC Editor 标准与 Go 官方开发文档分别统计，不把二者混作同一文体。定向清单不能外推全站供给。', '',
             f'运行时间：{run["time"]}；完整原始记录与逐条证据见根目录 runs.jsonl。', '',
             '| 来源对象 | 类别 | 原始字节 | 清洗后 Token | 状态 | 首尾/传输线索 |',
             '|---|---|---:|---:|---|---|']
    for r in records:
        if 'error' in r:
            lines.append(f'| {r["native_key"]} | {r["category"]} | {r.get("raw_bytes", "—")} | — | {r["error"]} | {r.get("failure_reason", "未判定")} |')
        else:
            lines.append(f'| [{r["native_key"]}]({r["url"]}) | {r["category"]} | {r["raw_bytes"]:,} | {r["tokens"]:,} | {r["length_status"]} | {all(r["checks"].values())} |')
    lines += ['', f'清单 {len(records)}；成功取回并计数 {len(successful)}；达 32,768 Token {sum(r["tokens"] >= 32768 for r in successful)}；边界 32,000–32,767 为 {sum(32000 <= r["tokens"] < 32768 for r in successful)}。',
              f'本次正文请求 {sum(r.get("request_count", 0) for r in records)}；本次接收正文 {sum(r.get("received_body_bytes_this_run", 0) for r in records):,} 字节。本地已取回原件（包括处理失败）{sum("raw_bytes" in r for r in records)} 份，共 {sum(r.get("raw_bytes", 0) for r in records):,} 字节；其中成功清洗原始字节 {sum(r["raw_bytes"] for r in successful):,}；Qwen2.5 最终正文实测共 {sum(r["tokens"] for r in successful):,} Token。', '',
              '每篇保留原生完整发布单位。Go 从唯一 Doc Article 的 h1 到 article 结束提取，移除站点导航、面包屑、空目录控件、脚本和按钮；段落/列表/表格分隔保留，pre 逐字保留 HTML 实体解码后的空格、制表和换行，再运行现有 clean 匿名化。RFC 保留完整原生纯文本，包括页码和分页符，未主动去掉可能承载图表的布局。', '',
              '首尾标记只是结构线索，不能证明每条目录、图表和交叉引用语义完整。Go 记录完整标题清单、代码块数量、抽取前后代码块直接相等、内部锚点缺失与图片；RFC 保留页数线索及全文。每篇首尾和具体布尔项见 runs.jsonl。', '',
              '本集与保留的历史 RFC 9110–9114 清洗正文以 same_text 全文直接相等复查；不使用摘要、指纹或向量。跨来源全部材料仍需主会话核验。共有声明、示例、可能同源修订及相似材料需要可读内容和差异复核；没有完成全局近重复验收。',
              '全文直接相等的配对：' + json.dumps(run['exact_duplicate_pairs'], ensure_ascii=False), '',
              '权利与隐私待核：原文许可/条款链接记录在清单与 runs.jsonl；未据此认定训练和再分发获准。RFC 新旧版权条款可能不同，Go 署名、许可、示例代码适用范围需逐篇检查。现有 clean 只处理已支持的邮箱及带标签标识；姓名、地址、电话、账号和匿名化对代码语义及署名的影响尚需复核。原件仅本地研究证据，不应直接交付。', '',
              '技术内容深度、禁收范围、安全章节语境、标准是否需要配套实现、完整性人工抽查均待确认。人工复核通过 0，采购验收 0，最终有效交付 0。', '',
              '已观察限制：RFC 7932 的 Appendix A 为静态字典，逐条诊断记录其 Token 占比，不能把其大篇幅当成深度工程实现。Effective Go 原站代码输出合法展示 U+FFFD 字面量，早期运行遭通用 clean 拒绝，原始失败保留于追加日志；后续仅复用共享 clean 的修正，不改写原文或绕过清洗。Go 汇编指南是额外独立原件，不与其他篇拼接。', '',
              '## 可回读文件', '']
    for r in successful:
        lines += [f'- {r["source"]}/{r["native_key"]}：原件 `{r["original"]}`；清洗正文 `{r["candidate"]}`；HTTP 证据 `{r["response_metadata"]}`。']
    for r in records:
        if 'error' in r and 'original' in r:
            lines += [f'- {r["source"]}/{r["native_key"]}：原件 `{r["original"]}`；失败线索 `{r.get("failure_reason", r["error"])}`；抽取正文（未清洗） `{r.get("extracted", "未生成")}`。']
    return '\n'.join(lines) + '\n'


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--manifest', type=Path, default=ROOT / 'examples/standards.csv')
    parser.add_argument('--work', type=Path, default=ROOT / 'work/validation/documents')
    parser.add_argument('--tokenizer', type=Path, default=ROOT / 'work/models/qwen2.5.json')
    parser.add_argument('--offline', action='store_true', help='require retained originals; never request')
    args = parser.parse_args()
    with args.manifest.open(encoding='utf-8') as stream:
        rows = list(csv.DictReader(stream))
    counter = CounterTokens(args.tokenizer)
    records = []
    for row in rows:
        directory = args.work / ('rfc' if row['source'] == 'RFC Editor' else 'go')
        directory.mkdir(parents=True, exist_ok=True)
        try:
            records.append(inspect(row, directory, counter, args.offline))
        except Exception as error:
            # Keep the object and failure reason; continue independent objects.
            failed = dict(row, error=type(error).__name__, status='failed',
                          failure_reason=str(error) if isinstance(error, ValueError) else type(error).__name__)
            suffix = '.txt' if row['source'] == 'RFC Editor' else '.html'
            raw_path = directory / (row['native_key'] + suffix)
            if raw_path.exists():
                raw = raw_path.read_bytes()
                failed.update(original=path_string(raw_path), raw_bytes=len(raw),
                              response_metadata=path_string(raw_path.with_suffix('.json')))
                text = raw.decode('utf-8-sig', errors='strict')
                failed['literal_replacement_character_count'] = text.count('\ufffd')
                failed['explicit_u_fffd_notation_in_source'] = 'U+FFFD' in text
                extracted_path = directory / (row['native_key'] + '.extracted.txt')
                if extracted_path.exists():
                    failed['extracted'] = path_string(extracted_path)
            records.append(failed)
    successful = [r for r in records if 'candidate' in r]
    texts = [(r['source'] + '/' + r['native_key'], (ROOT / r['candidate']).read_text(encoding='utf-8')) for r in successful]
    texts += [('historical RFC Editor/' + p.stem, p.read_text(encoding='utf-8')) for p in sorted((ROOT / 'work/standards').glob('*.clean.txt'))]
    pairs = [[left[0], right[0]] for i, left in enumerate(texts) for right in texts[i + 1:] if same_text(left[1], right[1])]
    run = {'time': datetime.now(timezone.utc).isoformat(), 'command': sys.argv,
           'manifest': path_string(args.manifest), 'tokenizer': path_string(args.tokenizer),
           'offline': args.offline, 'records': records, 'exact_duplicate_pairs': pairs,
           'compared_body_count': len(texts), 'trial_database_writes': 0,
           'human_review_accepted': 0, 'delivery_count': 0}
    args.work.mkdir(parents=True, exist_ok=True)
    with (args.work / 'runs.jsonl').open('a', encoding='utf-8') as stream:
        stream.write(json.dumps(run, ensure_ascii=False) + '\n')
    (args.work / 'result.md').write_text(report(run), encoding='utf-8')
    for source, directory in [('RFC Editor', 'rfc'), ('Go', 'go')]:
        (args.work / directory).mkdir(parents=True, exist_ok=True)
        (args.work / directory / 'result.md').write_text(report(run, source), encoding='utf-8')
    print(json.dumps({'processed': len(successful), 'failed': len(records) - len(successful),
                      'requests': sum(r.get('request_count', 0) for r in records),
                      'received_body_bytes': sum(r.get('received_body_bytes_this_run', 0) for r in records),
                      'report': path_string(args.work / 'result.md')}))


if __name__ == '__main__':
    main()
