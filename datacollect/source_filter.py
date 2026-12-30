"""Shared per-path and per-text decisions for GitHub trees and PR diffs."""
import ast
import html
from html.parser import HTMLParser
import json
import re
import tomllib
import unicodedata
from itertools import chain
from pathlib import PurePosixPath
from urllib.parse import parse_qsl, quote, unquote, urlsplit

from .cleaning import normalize_chars
from .text import EMAIL, context_scan, find_pii_candidates, home_paths, _decoded_view, _original_offset


DOCUMENTS = {'Markdown', 'reStructuredText', 'AsciiDoc', 'TeX', 'Text', 'HTML', 'Jupyter Notebook', 'Org'}
CONFIG_FORMATS = {'JSON', 'JSON Lines', 'YAML', 'TOML', 'INI', 'XML', 'XSLT', 'CSV', 'TSV',
                  'Dockerfile', 'CMake', 'Makefile', 'Go Module', 'Autoconf', 'M4', 'Gradle',
                  'Linker Script', 'Terraform', 'Kconfig', 'Gettext'}
_EXTENSIONS = {
    'Python': 'py pyi pyx', 'Go': 'go', 'Java': 'java', 'Rust': 'rs', 'Scala': 'scala',
    'C': 'c h', 'C++': 'cc cpp cxx hh hpp hxx inl', 'C#': 'cs', 'Objective-C': 'm mm',
    'Assembly': 'asm s inc', 'CUDA': 'cu cuh', 'Kotlin': 'kt kts', 'Swift': 'swift',
    'JavaScript': 'js jsx mjs cjs', 'TypeScript': 'ts tsx mts cts', 'CSS': 'css scss less',
    'SQL': 'sql ddl psql', 'Ruby': 'rb', 'Perl': 'pl pm', 'Lua': 'lua', 'PHP': 'php',
    'Shell': 'sh bash zsh bats', 'PowerShell': 'ps1 psm1', 'R': 'r', 'Julia': 'jl',
    'Dart': 'dart', 'Elixir': 'ex exs', 'Erlang': 'erl hrl', 'Clojure': 'clj cljc', 'ClojureScript': 'cljs',
    'Haskell': 'hs lhs', 'Fortran': 'f for f77 f90 f95 f03 f08', 'OCaml': 'ml mli', 'Zig': 'zig',
    'Groovy': 'groovy gvy gy gsh gradle', 'Ada': 'adb ads ada', 'Solidity': 'sol',
    'F#': 'fs fsi fsx', 'Nim': 'nim nims', 'Crystal': 'cr', 'D': 'd di',
    'Racket': 'rkt rktl', 'Scheme': 'scm ss', 'Common Lisp': 'lisp lsp cl',
    'Emacs Lisp': 'el', 'Elm': 'elm', 'PureScript': 'purs', 'Gleam': 'gleam',
    'Move': 'move', 'Haxe': 'hx', 'VHDL': 'vhd vhdl', 'Verilog': 'sv svh vh',
    'Tcl': 'tcl', 'AWK': 'awk', 'Fish': 'fish', 'Vim Script': 'vim', 'Nix': 'nix', 'Dhall': 'dhall',
    'QML': 'qml', 'Pascal': 'pas pp', 'COBOL': 'cob cbl', 'Ballerina': 'bal',
    'Vue': 'vue', 'Svelte': 'svelte', 'XML': 'xml xsl', 'JSON': 'json jsonc',
    'YAML': 'yml yaml', 'TOML': 'toml', 'CMake': 'cmake', 'Makefile': 'mk',
    'Markdown': 'md mdx markdown mdown', 'reStructuredText': 'rst', 'AsciiDoc': 'adoc asciidoc',
    'TeX': 'tex latex', 'Org': 'org', 'HTML': 'htm html xhtml', 'Jupyter Notebook': 'ipynb',
    'Text': 'txt text man 1 2 3 4 5 6 7 8 9', 'Protocol Buffer': 'proto', 'Thrift': 'thrift', 'Arduino': 'ino',
    'Astro': 'astro', 'Batchfile': 'bat cmd', 'DreamMaker': 'dm', 'Jac': 'jac',
    'Go Module': 'mod', 'Autoconf': 'ac', 'M4': 'm4', 'Linker Script': 'ld',
    'Terraform': 'tf', 'JSON Lines': 'jsonl', 'INI': 'ini cfg conf',
    'CSV': 'csv', 'TSV': 'tsv', 'Gettext': 'po pot', 'MATLAB': 'matlab',
    'Prolog': 'pro prolog', 'Rebol': 'reb r3',
}
SUFFIXES = {ext: lang for lang, exts in _EXTENSIONS.items() for ext in exts.split()}
_NAMES = {'dockerfile': 'Dockerfile', 'makefile': 'Makefile', 'gnumakefile': 'Makefile',
          'cmakelists.txt': 'CMake', 'jenkinsfile': 'Groovy', 'authors': 'Text', 'contributors': 'Text', 'readme': 'Text', 'changelog': 'Text', 'changes': 'Text', 'history': 'Text', 'news': 'Text', 'kconfig': 'Kconfig'}
LANGUAGES = set(_EXTENSIONS) | set(_NAMES.values()) | DOCUMENTS
LANGUAGES.update({'V', 'Coq'})

_VLANG_FN = re.compile(r'(?m)^\s*(?:pub\s+)?fn\s+[A-Za-z_]\w*\s*\(')


def language_category(language):
    """Separate programming languages from document and config/data formats."""
    if language in DOCUMENTS:
        return 'document'
    if language in CONFIG_FORMATS:
        return 'config'
    return 'programming'


def language_for(path, text=None):
    name = PurePosixPath(path).name
    if name.endswith('.C'):
        return 'C++'
    name = name.lower()
    language = _NAMES.get(name) or SUFFIXES.get(PurePosixPath(name).suffix[1:])
    if text is not None:
        if language is None and (bang := re.match(r'^#![^\n]*\b(bash|sh|zsh|dash|ksh|python[0-9.]*)\b', text)):
            return 'Python' if bang[1].startswith('python') else 'Shell'
        suffix = PurePosixPath(name).suffix
        if suffix == '.h' and re.search(r'\b(?:namespace|template|class)\b|\bstd::', text):
            return 'C++'
        if suffix == '.m':
            return 'Objective-C' if re.search(r'#import\s*<|@(?:interface|implementation)\b', text) else 'MATLAB'
        if suffix == '.pl' and re.search(r'(?m)^\s*(?::-|[a-z]\w*\([^\n]*\)\s*:-)', text):
            return 'Prolog'
        if suffix == '.r' and re.match(r'(?i)\s*rebol\s*\[', text):
            return 'Rebol'
    if language is None and name.endswith('.v') and text is not None:
        if _VLANG_FN.search(text):
            return 'V'
        if re.search(r'(?m)^\s*(?:module|endmodule|always(?:_comb|_ff|_latch)?)\b', text):
            return 'Verilog'
        if re.search(r'(?m)^\s*(?:Theorem|Lemma|Definition|Inductive|Require|Proof)\b', text):
            return 'Coq'
    return language


def language_needs_text(path):
    """Only unknown and content-disambiguated suffixes require a body read."""
    return (language_for(path) is None
            or PurePosixPath(path).suffix.lower() in {'.h', '.m', '.pl', '.r'})


def normalize(text):
    # The default path applies the same invisible/separator normalization as the
    # reference cleaner. Trailing-whitespace formatting is applied later.
    return normalize_chars(text)


_FENCE = re.compile(r'^ {0,3}(`{3,}|~{3,})')
_REPLY = re.compile(r'^(?:On .{1,500} wrote[:：]|在.{1,500}写道[:：])$', re.I)
_SIGNATURE = re.compile(r'^(?:-- |Sent from my (?:iPhone|iPad|Android).*|Get Outlook for .*|'
                        r'You are receiving this because .*)$', re.I)
_WEB = re.compile(r'<(?:nav|footer|header)\b[^>]*>.*?</(?:nav|footer|header)>|'
                  r'<(?:div|span)\b[^>]*(?:class|id)=["\'][^"\']*(?:navigation|footer|cookie-banner|'
                  r'breadcrumbs)[^"\']*["\'][^>]*>.*?</(?:div|span)>', re.I | re.S)
_WEB_TAG = re.compile(r'</?(?:html|head|body|div|span|p|article|main|section|br|nav|footer|header|'
                       r'table|thead|tbody|tfoot|tr|td|th|ul|ol|li|details|summary|hr)\b[^>]*>', re.I)
_HTML_ENTITY_SAFE = re.compile(r'&(?:#\d+|#x[0-9a-fA-F]+|quot|apos|nbsp|mdash|ndash|hellip|'
                                  r'rsquo|lsquo|ldquo|rdquo|middot|bull|copy|reg|times);')
_OUTLOOK_SEP = re.compile(r'^-{2,}\s*Original Message\s*-{2,}$', re.I)
_OUTLOOK_FROM = re.compile(r'^From:\s*\S.*$')
_OUTLOOK_FIELD = re.compile(r'^(?:Sent|Date|To|Cc|Subject):\s*', re.I)


def _prose_entities(line):
    """Decode web entities only outside inline code; leave &amp;/&lt;/&gt; examples intact."""
    parts = line.split('`')
    def decode(part):
        return _HTML_ENTITY_SAFE.sub(lambda m: html.unescape(m.group(0)), part).replace('\xa0', ' ')
    return '`'.join(decode(part) if i % 2 == 0 else part for i, part in enumerate(parts))


def _unquote_probe(line):
    value = line
    while value.lstrip().startswith('>'):
        value = value.lstrip()[1:].lstrip()
    return value


def clean_prose(value, *, discussion=False, language=None):
    """Discard mail and web chrome outside code blocks. Keep quoted examples without reply headers."""
    lines = normalize(value or '').split('\n')
    kept, i, fence, reply = [], 0, '', False
    template = None
    while i < len(lines):
        line = lines[i]
        i += 1
        marker = language != 'reStructuredText' and _FENCE.match(line)
        if fence or marker:
            if not fence:
                fence = marker[1]
            elif marker and line.strip() == marker[1] and marker[1].startswith(fence):
                fence = ''
            kept.append(line)
            continue
        if line.startswith(('    ', '\t')):
            kept.append(line)
            continue
        if template:
            if template in line.lower():
                template = None
            continue
        block = re.fullmatch(r'\s*<(nav|footer|header)(?:\s+[^>]*)?>\s*', line, re.I)
        if block:
            template = '</' + block[1].lower() + '>'
            continue
        probe = _unquote_probe(line)
        if probe.startswith(('On ', '在')):
            # Mail clients fold attribution over several lines, optionally quoted with >.
            end = next((j for j in range(i, min(len(lines), i + 4) + 1)
                        if _REPLY.fullmatch(' '.join(_unquote_probe(s).strip()
                                                       for s in lines[i-1:j]))), None)
            if end:
                reply, i = True, end
                continue
        if _OUTLOOK_SEP.fullmatch(probe):
            reply = True
            continue
        if _OUTLOOK_FROM.fullmatch(probe):
            j = i
            fields = 0
            while j < len(lines) and j < i + 8:
                candidate = _unquote_probe(lines[j])
                if not candidate.strip():
                    j += 1
                    continue
                if _OUTLOOK_FIELD.match(candidate):
                    fields += 1
                    j += 1
                    continue
                break
            if fields:
                reply, i = True, j
                continue
        if reply and (not line.strip() or line.lstrip().startswith('>')):
            continue
        reply = False
        if _SIGNATURE.fullmatch(line) and (discussion or line != '-- '):
            break
        if discussion and line.startswith('>') and line[1:].strip() in kept:
            continue
        if '<' in line and '`' not in line:
            line = _WEB.sub('', line)
            if discussion or re.match(r'^\s*</?(?:html|body|nav|header|footer|div|span|p)\b', line, re.I):
                line = _WEB_TAG.sub('', line)
        if discussion:
            line = _prose_entities(line)
        kept.append(line)
    if template:
        raise ValueError('Incomplete web template')
    return '\n'.join(kept).strip('\n') if discussion else '\n'.join(kept)


_HANDLE = re.compile(r'(?<![A-Za-z0-9_.%+@/\\])@([A-Za-z0-9][A-Za-z0-9_-]*)(?![A-Za-z0-9_/-])')
_ADDRESS = re.compile(r'(?i)\b(?:thanks(?: to)?|ask|contact|ping|cc|consult|users?|reviewers?|maintainers?|'
                      r'contributors?|authors?|reviewed by|written by|authored by|created by|follow(?: me)?|discuss(?: this)? with)'
                      r'\s*[:：,]?\s*$|(?:联系|感谢|咨询|请教)\s*$')
_PERSON_ROLE = re.compile(r'(?i)\s*(?:(?:approved|reviewed|commented|reported|replied)\b|'
                          r'in the (?:review thread|discussion)\b|\((?:lead |core )?'
                          r'(?:reviewer|maintainer|contributor|author|维护者|作者)\))')
_TOOL_PRAGMAS = frozenset(
    'prettier noprettier format noformat nofmt jest-environment vitest-environment '
    'ts-expect-error ts-ignore ts-nocheck jsx jsxfrag jsxruntime'.split())
_ASM_RELOC_MODIFIERS = frozenset({
    'TLVPPAGE', 'TLVPPAGEOFF', 'PAGE', 'PAGEOFF', 'GOTPAGE', 'GOTPAGEOFF',
    'GOT', 'PLT', 'GOTPCREL', 'TPOFF', 'DTPREL', 'LO12', 'HI21',
    'ABS_G0', 'ABS_G1', 'ABS_G2', 'ABS_G3', 'GOT_LO12', 'TLSGD', 'TLSDESC', 'TLSLD',
})
_MD_FENCE_LANGS = frozenset({'md', 'markdown', 'mdx'})
_WGSL_STAGE_ATTRS = frozenset({'vertex', 'fragment', 'compute'})
_NPM_KNOWN_SCOPES = frozenset({'types', 'jsr'})
_TOOL_PRAGMA_NAMES = '|'.join(re.escape(tag) for tag in sorted(_TOOL_PRAGMAS))
_TOOL_PRAGMA_LINE = re.compile(r'[ \t]*@(' + _TOOL_PRAGMA_NAMES + r')[ \t]*', re.I)
_PRAGMA_DESCRIPTION = re.compile(
    r'@(?:' + _TOOL_PRAGMA_NAMES + r')(?:[ \t]+(?:and|or)[ \t]+@(?:' + _TOOL_PRAGMA_NAMES +
    r'))*[ \t]+(?:pragmas?|directives?)\b', re.I)
_ANNOTATIONS = _TOOL_PRAGMAS | set('param params return returns throws throw see deprecated override example type author link '
                   'todo license flow interface implements test property classmethod staticmethod dataclass '
                   'abstractmethod nullable notnull suppresswarnings since inheritdoc media import keyframes '
                   'font-face supports charset private public protected internal readonly abstract async api '
                   'typedef callback memberof fileoverview augments satisfies layer tailwind apply mixin '
                   'include forward container starting-style at-root custom-media'.split())
_ORGANIZATION = re.compile(r'(?i)\b(?:org|organization|organisation|team|package|scope)\s*[:=]?\s*$|(?:组织|团队)\s*$')
_ISSUE_CREDIT = re.compile(r'(?<!\w)#\d+[ \t]+\(@[\w-]+(?:(?:, | and )@[\w-]+)*\)\.?[ \t]*$')
_BULLET_ISSUE_CREDIT = re.compile(r'(?<!\w)#\d+[ \t]+\(@[\w-]+(?:(?:, | and )@[\w-]+)*\)(?=[.!?;]?(?:[ \t]+|$))')
_LITERAL = re.compile(r'(?i)<(pre|script|style|code)(?:[\s/][^>\n]*>|>)|^\s*#\+begin_(src|example)\b|^\\begin\{(verbatim|lstlisting)\}')
_ASSIGNEE = re.compile(r'(\b(?:TODO|FIXME|NOTE)\()([\w-]+)(?=\))')
_ATTRIBUTION = re.compile(
    r"""(\b(?:by|author)\s+|(?:\bbranch|分支)\s*[:：]\s*`?)([\w-]+)(?!\s*[:：])(?=[ /·,:'"`]|$)""", re.I)
_SIGNER = re.compile(r'([a-z-]+-by|Author|Committer):[ \t]+([^<>\n]+?)\s*<([^<>\s]+)>', re.I)
_COPYRIGHT_LINE = re.compile(r'(?i)\bcopyright\b|版权所有|SPDX-FileCopyrightText')
_NAME_ANCHOR = re.compile(
    r'(?P<prefix>(?:^|[ \t#*/*<!-]+)(?:'
    r'(?:@author|authored[ \t]+by|written[ \t]+by|created[ \t]+by|maintained[ \t]+by)[ \t]+|'
    r'(?:@?author|authored[ \t]+by|written[ \t]+by|created[ \t]+by|maintainer|reviewed[ \t]+by|'
    r'committed[ \t]+by|signed-off-by|co-authored-by|acked-by|reported-by|tested-by|'
    r'suggested-by|helped-by|committer)[ \t]*[:：][ \t]*|'
    r'(?:作者|编写者?|维护者|评审人?|提交者?|审核人?|贡献者?|撰写者?)[ \t]*[:：][ \t]*|'
    r'(?:thanks[ \t]+to|thank[ \t]+you[ \t]+to|ask|contact|ping)[ \t]+|'
    r'(?:感谢|请联系|咨询|请教)[ \t]*))'
    r"(?P<name>[A-Z][A-Za-z]*(?:['’-][A-Za-z]+)?\.?(?:[ \t]+[A-Z][A-Za-z]*(?:['’-][A-Za-z]+)?\.?){1,3}|[\u4e00-\u9fff]{2,4})"
    r'(?=(?:[ \t]*(?:<|[(（,，。.;；!！:/]|$|\b(?:for|about|in|on|to|and|or|as)\b)))',
    re.I,
)
_AUTHOR_BYLINE = re.compile(
    r'(?i)^(?P<prefix>[ \t#/*<!-]*(?:@?author[ \t]*:?[ \t]+|'
    r'(?:authored|written|created|maintained|reviewed)[ \t]+by[ \t]*:?[ \t]+|'
    r'(?:作者|编写者|维护者)[ \t]*[:：][ \t]*))'
    r'(?P<name>[A-Za-z][A-Za-z0-9_.-]{1,38})'
    r'(?=[ \t]*(?:$|<[^>]*>[ \t]*(?:\*/|-->)?$|\*/$|-->$))')
_EN_NAME_STOPWORDS = frozenset("""
example project fixture contributor contributors author authors maintainer maintainers team group
community foundation company corp inc ltd llc gmbh google microsoft amazon meta apple facebook
linux gnu apache mozilla rust python golang docker kubernetes django flask react vue angular
recording rules task user system service client server library framework module package
dijkstra euler gauss fourier huffman newton bayes turing shannon knuth boyer moore levenshtein
karatsuba bellman ford kruskal prim floyd warshall markov bernoulli laplace poisson
johnny anonymous anon unknown none null todo fixme note http https github gitlab
""".split())
_CN_NAME_STOPWORDS = frozenset("""
示例 测试 官方 团队 社区 项目 组织 集团 公司 有限 匿名 未知 默认 系统 服务 维护 贡献 作者 人员 用户 读者
""".split())


def _is_person_name(name):
    if re.fullmatch(r'ANON_USER_[1-9]\d*', name) or re.fullmatch(r'x+(?: +x+)*', name, re.I):
        return False
    # Never replace an organization or technical noun phrase.
    if re.search(r'(?i)\b(?:inc|ltd|llc|corp|gmbh|foundation|project|contributors|team|group|org|organization|'
                 r'software|systems|labs|studio|technologies|network|protocol|rules|engine|service|server|client)\b|'
                 r'公司|有限|团队|社区|基金会|项目组|官方|系统|服务|工具|框架|协议|模块', name):
        return False
    if re.fullmatch(r'[\u4e00-\u9fff]{2,4}', name):
        return name not in _CN_NAME_STOPWORDS and not any(w in name for w in ('公司', '团队', '社区', '项目', '系统', '测试'))
    parts = name.split()
    if not (2 <= len(parts) <= 4):
        return False
    # Ordinary English personal names in strong anchors use Title Case words
    # (including standard prefixed surnames like McCord, MacArthur, DeVries).
    if not all(re.fullmatch(r"(?:(?:Mc|Mac|De|Di|La|Le)[A-Z][a-z]+|[A-Z](?:[a-z]+(?:['’-][A-Z]?[a-z]+)*|\.)?)", p)
               or (i == 0 and re.fullmatch(r'[A-Z]{2}', p)) for i, p in enumerate(parts)):
        return False
    if any(p.lower() in _EN_NAME_STOPWORDS for p in parts):
        return False
    return True


def _plain_signer_match(line):
    # Match bare trailer lines like "Signed-off-by: John Smith" or "Author: 张三" without <email>.
    m = re.match(r'^([ \t]*(?:[A-Za-z-]+-by|Author|Committer|作者|维护者|提交者)[ \t]*[:：][ \t]*)'
                 r'([A-Z][a-z]+(?:[ \t]+[A-Z][a-z]+){1,2}|[\u4e00-\u9fff]{2,4})[ \t]*$', line)
    if m and _is_person_name(m[2]):
        return m
    return None


def find_residual_author_names(value, *, code_language=None):
    """Detect strong-anchor plain Chinese/English author names left outside copyright lines."""
    if not isinstance(value, str) or not value:
        return []
    hits = []
    # Terminal checks also read structured values. A JSON/TOML string need not
    # be a source comment to be explicit project attribution.
    if code_language in ('JSON', 'TOML'):
        paths = ('package.json',) if code_language == 'JSON' else ('Cargo.toml', 'pyproject.toml')
        for path in paths:
            probe = Mentions('privacy/check')
            if probe.author_metadata(value, path=path) != value or probe.review_required:
                hits.append('manifest_attribution')
                break
    if not code_language or code_language in DOCUMENTS:
        probe = Mentions('privacy/check')
        if (probe._contact_attribution(value) != value or
                (re.search(r'(?m)^\.SH\s+"?AUTHORS?"?\s*$', value, re.I)
                 and probe.document(value, language='Text') != value)):
            hits.append('contact_attribution')
    scan_text = value
    if code_language and code_language not in DOCUMENTS:
        _, regions, _ = context_scan(value, code_language)
        scan_text = '\n'.join(value[r['start_offset']:r['end_offset']] for r in regions if r['kind'] == 'comment')
    in_fence = False
    for line in scan_text.split('\n'):
        stripped = line.strip()
        if re.match(r'^(`{3,}|~{3,})', stripped):
            in_fence = not in_fence
            continue
        if in_fence or not stripped or _COPYRIGHT_LINE.search(line):
            continue
        for m in _NAME_ANCHOR.finditer(line):
            name = m.group('name')
            if _is_person_name(name):
                hits.append(name)
        if (m := _AUTHOR_BYLINE.search(line)) and _personal_byline_login(m['name']):
            hits.append(m['name'])
    return hits


def _personal_byline_login(name):
    return (name.lower() not in _EN_NAME_STOPWORDS
            and not re.fullmatch(r'(?i)ANON_USER_[1-9]\d*|x+', name))
_NOREPLY = re.compile(r'(?:[0-9]+\+)?([\w-]+(?:\[bot\])?)@users\.noreply\.github\.com', re.I)
_PROFILE = r'https?://(?:www\.)?github\.com/([\w-]+)/?(?:[?#][^\s"\'<>)]*)?'
_LINK = re.compile(r'\[([^\[\]]+)\]\(' + _PROFILE + r'\)|'
                   r'<a\s+href=["\']' + _PROFILE + r'["\'][^>]*>([^<>]*)</a>|'
                   r'`([^`<>]+?)\s+<' + _PROFILE + r'>`_{1,2}|'
                   + _PROFILE + r'(?=$|[\s)>,!]|\.(?:\s|$))', re.I)
# Indented Markdown changelog paragraphs may end with a credit and issue link.
_BYLINE = re.compile(r'(?i)\b(?:by|thanks(?: to)?|author)\s*[:,-]?\s*\[@[\w-]+\]\(https?://(?:www\.)?github\.com/[\w-]+/?\)'
                     r'(?:\s+in\s+\[#[0-9]+\]\(https?://[^\s)]+\))?[.!\s]*$')
_LITERAL_SPAN = re.compile(r'`+[^`\n]+`+|<(code|pre|script|style)\b[^>]*>.*?</\1>', re.I)
_SYNTAX_ACTION = re.compile(r'(?i)\b(?:support(?:s|ed|ing)?|add(?:s|ed|ing)?|use[sd]?|using|revert(?:s|ed|ing)?)'
                            r'\s+(?:(?:the|an?)\s+)?$')
_DIST_TAGS = frozenset({
    'latest', 'next', 'canary', 'nightly', 'beta', 'alpha', 'rc', 'stable', 'experimental', 'dev',
})
_PKG_TAG_CONTEXT = re.compile(
    r'(?i)\b(?:dist-tag|tag|version|pin(?:ned)?|npm|npx|pnpm|yarn|bunx?|docker|package|release|semver|registry|mcp)\b|→|->'
)
_ALIAS_PREFIX = re.compile(r'(?i)\b(?:import|path)\s+alias\s*:?\s*$')
_ALIAS_SUFFIX = re.compile(
    r'(?i)\s+(?:path\s+(?:is\s+)?(?:added|mapped)\s+to|to)\s+[tj]sconfig(?:\.json)?\b'
)
_TS_NAME = re.compile(r'ts-(?:ignore|expect-error|check|nocheck)')
_TS_DIRECTIVE = re.compile(r'^[+ -]?[ \t]*//[ \t]*@' + _TS_NAME.pattern + r'(?=[ \t]|$)')
_TS_DESCRIPTION = re.compile(r'''(?i)["']?\s+(?:directive|pragma)s?\b''')
_COMMENT_GUTTER = re.compile(r'^[ \t]*(?:\*(?!/)|///?!?|#|--)[ \t]*')
_COMMENT_BACKTICK_FENCE = re.compile(r'^ {0,3}(`{3,})')
_PY_DECORATOR_OPEN = re.compile(
    r'[ \t]*@([^\W\d]\w*)(?:\.[^\W\d]\w*)+\('
    r'(?:[^@\n#"\']|"(?:\\.|[^"\\@\n])*"|\'(?:\\.|[^\'\\@\n])*\')*'
)
_PY_SIMPLE_CALL = re.compile(r'[ \t]*@([^\W\d]\w*)\([ \t]*')
_PY_TYPED_DECORATOR = re.compile(
    r'([ \t]*)@[^\W\d]\w*(?:\.[^\W\d]\w*)*[ \t]+#[ \t]*type:[ \t]*ignore(?:\[[\w-]+(?:, *[\w-]+)*\])?[ \t]*')
_PY_API_MESSAGE = re.compile(
    r'''\s*(["'])(?:Use )?@([^\W\d]\w*)(?:\.[^\W\d]\w*)+ '''
    r'''(?:is deprecated\.|instead[;.][^@"'\n]*)(?:\\n)?\1,?\s*''')
# In grammar sources these are declarations and node annotations, not users.
_GRAMMAR_DECL = re.compile(
    r'\s*(?:@(?:skip|tokens)\s*\{[\w |}]*|\w+\[@name=\w+\]|'
    r'@external\s+(?:tokens\s+\w+|specialize\s+\{\w+\}\s+\w+)\s+from\s+'
    r'"\.[\w./-]+"\s*\{[\w ,}]*)\s*')
_SERIES_TIMES = re.compile(r'\s*[\w:]+\{[^@{}\n]*\}@st(?:[ \t]+(?:_|-?\d+(?:ms|s|m|h)))+\s*')
_BATS_TEST = re.compile(r'\s*@test\s+"[^"@\n]+"\s*\{\s*')
_CSS_AT_NAMES = (
    r'import|use|forward|charset|namespace|layer|media|supports|container|scope|'
    r'keyframes|-webkit-keyframes|-moz-keyframes|font-face|font-feature-values|'
    r'font-palette-values|page|property|counter-style|starting-style|view-transition|'
    r'custom-media|tailwind|apply|config|plugin|variants|responsive|screen|'
    r'mixin|include|function|extend|at-root|error|warn|debug|return|'
    r'if|else(?:\s+if)?|each|for|while'
)
_CSS_RULE = re.compile(
    rf'[ \t]*@(?:{_CSS_AT_NAMES})\b(?![-\w])'
    r'(?:[ \t]+(?:[^@\n;/*{}"\']|"(?:\\.|[^"\\@\n])*"|\'(?:\\.|[^\'\\@\n])*\'|/(?![/*]))*)?'
    r'[ \t]*[;{][ \t]*'
)
_CSS_AT_LITERAL = r'`@(?:' + _CSS_AT_NAMES + r')`'
_CSS_AT_LIST = _CSS_AT_LITERAL + r'(?:[ \t]+(?:and|or)[ \t]+' + _CSS_AT_LITERAL + r')*'
_CSS_AT_DESCRIPTION = re.compile(
    _CSS_AT_LIST + r'[ \t]+(?:directives?|at-rules?)\b|'
    r'\b(?:CSS|SCSS|Sass)\b[^.\n]{0,160}\b(?:using|via)[ \t]+' + _CSS_AT_LIST, re.I)
_IR_SYMBOL_LINE = re.compile(
    r'[ \t]*(?:'
    r'(?:%[A-Za-z0-9_.$]+(?::\d+)?[ \t]*=[ \t]*)?[A-Za-z_]\w*\.(?:func|call)\b'
    r'(?:[ \t]+(?:public|private|nested))?[ \t]+@([A-Za-z_.$][\w.$]*)\((?:[^@\n;/]|/(?![/*]))*'
    r'(?:\{[ \t]*|:[ \t]*\([^@\n]*\)[ \t]*->[ \t]*(?:[^@\n;/]|/(?![/*]))+)'
    r'|(?:define|declare)\b[^@\n"{};]*@([A-Za-z_.$][\w.$]*)\([^@\n;]*'
    r')'
)
_CODE_TOKEN_LANGUAGES = frozenset({
    'JavaScript', 'TypeScript', 'Python', 'Go', 'Rust', 'Java', 'Kotlin',
    'C', 'C++', 'C#', 'Ruby', 'PHP', 'Shell', 'Groovy', 'Swift',
})
_CYPRESS_ALIAS = re.compile(
    r'''\bcy\.(?:get|wait)\([ \t]*(?P<quote>["'])(?P<handle>@[A-Za-z_][\w-]*)(?P=quote)[ \t]*(?:,|\))''')


_PROTO_JSON_TYPE_FIELD = re.compile(
    r'(?:^|[,{])[ \t]*"(?P<handle>@type)"[ \t]*:[ \t]*'
    r'"type\.googleapis\.com/(?:[A-Za-z_][A-Za-z0-9_]*\.)+[A-Za-z_][A-Za-z0-9_]*"'
    r'(?=[ \t]*(?:[,}]|$))')
_JAVA_QUALIFIED_ANNOTATIONS = re.compile(
    r'\s*@[a-z_][a-z0-9_]*(?:\.[a-z_][a-z0-9_]*)*\.[A-Z][A-Za-z0-9_]*'
    r'(?:[ \t]+@[a-z_][a-z0-9_]*(?:\.[a-z_][a-z0-9_]*)*\.[A-Z][A-Za-z0-9_]*)+\s*')
_JAVA_PARAMETER_ANNOTATION = re.compile(
    r'[ \t]*@(?:[a-z_][a-z0-9_]*\.)*[A-Z][A-Za-z0-9_]*'
    r'\([ \t]*"[A-Za-z_][A-Za-z0-9_]*(?:[.-][A-Za-z0-9_]+)*"[ \t]*\)[ \t]+(?:final[ \t]+)?'
    r'(?:[A-Za-z_]\w*\.)*[A-Za-z_]\w*(?:\[\])*[ \t]+[A-Za-z_]\w*'
    r'[ \t]*(?:,|\);?)[ \t]*')
_DECORATOR_LINE = re.compile(r'[ \t]*@[A-Za-z_]\w*(?:\.\w+)*(?:\([^@\n]*\))?[ \t]*')
_XML_ATTRIBUTE = re.compile(
    r'''[ \t]+(?P<name>[A-Za-z_:][\w:.-]*)[ \t]*=[ \t]*(?P<quote>["'])'''
    r'(?P<value>(?:(?!(?P=quote))[^<>\n])*)(?P=quote)')
_XML_TEMPLATE_LINE = re.compile(
    r'[ \t]*<(?P<tag>tool|requirement|token)\b(?P<attrs>(?:' + _XML_ATTRIBUTE.pattern + r')*)'
    r'[ \t]*(?:/>|>(?:[^<@\n]*</(?P=tag)>)?)[ \t]*')
_XML_TEMPLATE_TOKEN = re.compile(r'@([A-Z][A-Z0-9]*(?:_[A-Z0-9]+)+)@')
_XML_TEMPLATE_VALUE = re.compile(
    r'(?:[A-Za-z0-9_.+-]*@[A-Z][A-Z0-9]*(?:_[A-Z0-9]+)+@)+[A-Za-z0-9_.+-]*')


def _xml_template_handles(line):
    """Offsets of paired build variables in explicit XML macro/version attributes."""
    tag = _XML_TEMPLATE_LINE.fullmatch(line)
    if not tag:
        return {}
    positions = {}
    for attr in _XML_ATTRIBUTE.finditer(tag['attrs']):
        value = attr['value']
        if ((tag['tag'] == 'token' and attr['name'] == 'name'
             and _XML_TEMPLATE_TOKEN.fullmatch(value))
                or (tag['tag'] in {'tool', 'requirement'} and attr['name'] == 'version'
                    and _XML_TEMPLATE_VALUE.fullmatch(value))):
            offset = tag.start('attrs') + attr.start('value')
            # A variable after a literal prefix (e.g. +galaxy@VERSION_SUFFIX@)
            # is not matched by the social-account boundary in _HANDLE.
            positions.update((offset + m.start(), m[1].lower())
                             for m in _XML_TEMPLATE_TOKEN.finditer(value))
    return positions


_PATCH_LITERAL_TOKENS = {
    'XML': re.compile(r'<!--|<!\[CDATA\['),
    'Java': re.compile(r'"""|/\*|//[^\n]*|"(?:\\.|[^"\\])*"' r"|'(?:\\.|[^'\\])*'"),
}


def _patch_literal_context(line, end, language):
    """Track only comment/text-block context needed by the new template rules."""
    pos, opaque = 0, bool(end)
    while pos < len(line):
        if end:
            close = line.find(end, pos)
            if close < 0:
                return end, True
            pos, end = close + len(end), ''
            continue
        token = _PATCH_LITERAL_TOKENS[language].search(line, pos)
        if not token or token[0].startswith('//'):
            break
        pos = token.end()
        terminator = {'<!--': '-->', '<![CDATA[': ']]>', '/*': '*/', '"""': '"""'}.get(token[0])
        if terminator:
            end, opaque = terminator, True
    return end, opaque


_JS_SENTINEL_CONTEXT = re.compile(
    r'(?i)(?:\b(?:hash|_hash|key)\s*[+]?=|\bexpect\(\s*hash\()')
_JS_TYPE_SENTINEL = re.compile(
    r'''(?P<quote>["'])@(?P<name>null|nil|undefined|true|false|NaN|Infinity|\d+|Symbol\([^@\n"']*\)),?(?P=quote)''')
_ESLINT_SCOPE_KEY = re.compile(
    r'''(?P<quote>["'])(?P<handle>@[a-z0-9][a-z0-9._-]*-eslint)(?P=quote)[ \t]*:''')
_CSS_DYNAMIC_KEY = re.compile(
    rf'''(?P<quote>["'])(?P<handle>@(?:\s*(?:{_CSS_AT_NAMES})))(?:[ \t]+)?(?P=quote)''')
_GO_SQL_NAMED = re.compile(r'\bsql\.Named\(\s*"([A-Za-z_]\w*)"\s*,')
_ECLIPSE_FORMATTER_ATTR = re.compile(
    r'''\bvalue=(?P<quote>["'])(?P<handle>@formatter):(?:off|on)(?P=quote)''')
_STANDALONE_LICENSE_TAG = re.compile(
    r'(?i)[ \t]*@license[ \t]+(?:MIT|ISC|BSD-[23]-Clause|Apache-2\.0|CC0-1\.0|Unlicense|MPL-2\.0)[ \t]*')
_PY_RST_DECORATOR = re.compile(
    r'''[ \t]*(?::(?:meth|func|class|obj):)?`+@([A-Za-z_]\w*(?:\.[A-Za-z_]\w*)+\([^@\n`]*\))(?:[ \t]+<[^>@\n]+>)?`+[^@\n]*''')


def _code_line_handles_benign(line, language, participants, *, template_context=True,
                            annotation_types=(), annotation_wildcards=False, xml_tokens=()):
    """True only if the code line has no comment/name hint and every @handle is proven technical syntax."""
    if _NAME_HINT.search(line):
        return False
    handles = list(_HANDLE.finditer(line))
    if not handles:
        return False
    # ProtoJSON Any carries a reserved key paired with a fully qualified type URL.
    # Preserve that pair only, including in log fragments; inspect every other @.
    type_keys = {m.start('handle') for m in _PROTO_JSON_TYPE_FIELD.finditer(line)}
    xml_templates = _xml_template_handles(line) if language == 'XML' and template_context else {}
    if language == 'XML':
        if xml_tokens:
            xml_templates.update((m.start(), m[1].lower()) for m in re.finditer(r'@([A-Z][A-Z0-9_]*)@', line)
                                 if m[1] in xml_tokens)
        if 'formatter' not in participants:
            xml_templates.update((m.start('handle'), 'formatter')
                                 for m in _ECLIPSE_FORMATTER_ATTR.finditer(line))
    if any(name in participants for name in xml_templates.values()):
        return False
    yaml_dsn = ({m.start() for m in handles
                 if m.start() >= 1 and line[m.start() - 1] == ':'
                 and m[1] in {'tcp', 'unix'} and line[m.end():].startswith('(')}
                if language == 'YAML' else set())
    if language not in _CODE_TOKEN_LANGUAGES and not type_keys and not xml_templates and not yaml_dsn:
        return False
    ts_comment_handles = set()
    if language in _CODE_TOKEN_LANGUAGES:
        masked, regions, _ = context_scan(line, language)
        for r in regions:
            if r['kind'] != 'comment':
                continue
            comment_text = line[r['start_offset']:r['end_offset']]
            if _NAME_HINT.search(comment_text):
                return False
            c_handles = list(_HANDLE.finditer(comment_text))
            if not c_handles:
                continue
            # Allow JS/TS inline compiler directives like `? // @ts-expect-error`
            # or `: // @ts-ignore` when it is the sole @handle in that comment.
            if (language in {'JavaScript', 'TypeScript'}
                    and len(c_handles) == 1
                    and _TS_NAME.fullmatch(c_handles[0][1])
                    and c_handles[0][1].lower() not in participants
                    and re.match(r'^//[ \t]*@ts-(?:ignore|expect-error|check|nocheck)(?=[ \t]|$)', comment_text)):
                ts_comment_handles.add(r['start_offset'] + c_handles[0].start())
                continue
            return False
        # A decorator must be in code, not inside a literal. Never exempt
        # another account in its arguments, a trailing comment or a byline.
        if (template_context and len(handles) == 1 and handles[0][1].lower() not in participants
                and language in {'Java', 'Kotlin', 'Groovy', 'Python', 'TypeScript', 'JavaScript', 'Swift'}
                and masked[handles[0].start()] == '@'):
            if _DECORATOR_LINE.fullmatch(masked):
                return True
            if language in {'Java', 'Kotlin', 'Groovy'} and re.match(
                    r'^\s*@[A-Z]\w*\s+(?:public|private|protected|override|fun)\s+\w+', masked):
                return True
            if language in {'TypeScript', 'JavaScript'} and re.match(
                    r'^\s*@[A-Za-z_$][\w$]*\([^@\n]*\)\s+(?:export\s+)?(?:default\s+)?class\s+\w+', masked):
                return True
    annotations = language == 'Java' and (
        _JAVA_QUALIFIED_ANNOTATIONS.fullmatch(line)
        or (template_context and _JAVA_PARAMETER_ANNOTATION.fullmatch(line)))
    typed_annotations = set()
    if language in {'Java', 'Kotlin', 'Groovy'} and template_context and (annotation_types or annotation_wildcards):
        typed_annotations = {m.start() for m in _HANDLE.finditer(masked)
                             if m[1][0].isupper() and (m[1] in annotation_types or
                                 (annotation_wildcards and re.search(r'(?:^|[(,<{])[ \t]*$', masked[:m.start()])))}
    annotation_messages = ({m.start() for m in handles if m[1] in
                           {'GET', 'POST', 'PUT', 'PATCH', 'DELETE', 'HEAD', 'OPTIONS', 'TRACE'}}
                           if re.search(r'(?i)\bHTTP (?:method|verb) annotations?\b', line) else set())
    cypress = ({m.start('handle') for m in _CYPRESS_ALIAS.finditer(line)}
               if language in {'JavaScript', 'TypeScript'} else set())
    js_syntax = set()
    if language in {'JavaScript', 'TypeScript'}:
        js_syntax.update(m.start('handle') for m in _ESLINT_SCOPE_KEY.finditer(line))
        js_syntax.update(m.start('handle') for m in _CSS_DYNAMIC_KEY.finditer(line))
        if _JS_SENTINEL_CONTEXT.search(line):
            js_syntax.update(m.start('name') - 1 for m in _JS_TYPE_SENTINEL.finditer(line))
    go_sql_params = set(_GO_SQL_NAMED.findall(line)) if language == 'Go' else set()
    for m in handles:
        ident = m[1]
        if ident.lower() in participants:
            return False
        start, end = m.span()
        if (start in type_keys or start in xml_templates or start in typed_annotations
                or start in cypress or start in annotation_messages or annotations
                or start in yaml_dsn or start in ts_comment_handles or start in js_syntax):
            continue
        if language == 'Go' and ident in go_sql_params:
            continue
        if language not in _CODE_TOKEN_LANGUAGES:
            return False
        # (a) Escaped scoped package path in regex/escaped string: @scope\/pkg
        if (re.fullmatch(r'[a-z0-9][a-z0-9._-]*', ident)
                and re.match(r'\\/[a-z0-9][a-z0-9._-]*', line[end:])):
            continue
        # (b) Template interpolation before package dist-tag/version: ${pkg}@latest or $(pkg)@latest
        if (start >= 3
                and ((line[start - 1] == '}' and '${' in line[:start - 1])
                     or (line[start - 1] == ')' and '$(' in line[:start - 1]))
                and (ident in _DIST_TAGS or re.fullmatch(r'v?\d+(?:[._-]\d+)*', ident))):
            continue
        # (c) Quoted bare email-domain suffix literal: '@admin.com', "@example.org"
        if start >= 1 and line[start - 1] in ('"', "'", '`'):
            quote_ch = line[start - 1]
            if re.fullmatch(r'sha(?:256|384|512)', ident) and line[end:].startswith(':' + quote_ch):
                continue
            if re.match(r'(\.[A-Za-z0-9-]+)*\.([A-Za-z]{2,})' + re.escape(quote_ch), line[end:]):
                continue
            # Quoted npm scoped package literal: '@scope/pkg'
            if re.fullmatch(r'[a-z0-9][a-z0-9._-]*', ident) and re.match(
                    r'/[a-z0-9][a-z0-9._/-]*' + re.escape(quote_ch), line[end:]):
                continue
            # Quoted symmetric multi-@ delimiter marker: "@@foo@@", "@@@py@@@"
            if start >= 2 and line[start - 2:start] == '@@' and re.match(r'@{2,}' + re.escape(quote_ch), line[end:]):
                continue
        # (d) Go / SQL DSN protocol token: :@tcp(host:port) or :@unix(/path)
        if start >= 1 and line[start - 1] == ':' and ident in {'tcp', 'unix'} and line[end:].startswith('('):
            continue
        # (e) Repeated symmetric @ delimiter token: @@@py@@@
        if start >= 2 and line[start - 2:start] == '@@' and line[end:].startswith('@@'):
            continue
        return False
    return True
_INSTA_SNAPSHOT = re.compile(
    r'\s*(?:insta::assert_(?:[a-z_]+_)?snapshot!\([^@\n]+|[)\]]+|\.arg\([^@\n]+\)),\s*@r#*"\s*')
_MAKE_LOOP = re.compile(r'\t@for\s+[a-zA-Z_]\w*\s+in\s+\$\([\w.-]+\);\s*do\s*\\?')
_MAKE_SILENT = re.compile(
    r'\t@(?:[A-Za-z_]\w*=[^\s@]*[ \t]+)*((?:\./)?[A-Za-z_][\w./-]*)(?:[ \t]+[^@\n]*)?')
_BAT_SILENT = re.compile(
    r'(?i)[ \t]*@(echo|set|if|for|call|rem|exit|cd|pushd|popd|mkdir|md|rmdir|rd|del|'
    r'copy|xcopy|move|goto|endlocal|setlocal|title|cls|pause|type|chcp)\b[^@\n]*')
_PY_BUILTIN_DECORATORS = frozenset({'property', 'classmethod', 'staticmethod', 'abstractmethod'})
_INLINE = re.compile(r'</?[a-z][\w:-]*(?:\s+[^>]*)?/?>|https?://[^\s<>]+', re.I)
_LOGIN = re.compile(r'''((?<![\w?&])(?:github_)?login["']?\s*[:=]\s*["']?)@?([\w-]+)(?![\w.@/-])(?:(\s*/\s*name:\s*)[^<>(\n]+(?<!\s))?''', re.I)
_LABEL = re.compile(r'(?<=>)@?[\w-]+(?=</a>)|(?<=\[)@?[\w-]+(?:,\s*@?[\w-]+)*(?=\](?!\())', re.I)
_DOC_DIRECTIVE = re.compile(r'@[\w-]+\{.*\}')
# Standalone Markdown components and blocks are distinct. Keep scanning the
# body of a block for contributor mentions and match its terminator per side.
_DOC_VALUE = r'"[^@"{}\n]+"'
_DOC_OPEN = re.compile(
    rf'@(?:note\{{type="(?:note|info|caution|warning|tip|danger)"(?: title={_DOC_VALUE})?\}}'
    r'|tabs\{sync-key="[\w-]+"\}|cards\{cols="[1-9]"\}'
    rf'|details\{{title={_DOC_VALUE}\}}|terminal\{{frame={_DOC_VALUE} prompt={_DOC_VALUE}\}}'
    rf'|container\{{display={_DOC_VALUE} columns={_DOC_VALUE} gap={_DOC_VALUE}\}})')
_DOC_SINGLE = re.compile(
    rf'@(?:linkcard\{{title={_DOC_VALUE} href={_DOC_VALUE} description={_DOC_VALUE}\}}'
    rf'|video\{{src={_DOC_VALUE} poster={_DOC_VALUE} title={_DOC_VALUE} width={_DOC_VALUE} height={_DOC_VALUE}\}}'
    rf'|image\{{(?:src={_DOC_VALUE}|light={_DOC_VALUE} dark={_DOC_VALUE}) alt={_DOC_VALUE}(?: [a-z-]+)*\}}'
    r'|table\{(?:[a-z-]+ )*align=\["(?:left|center|right)"(?:, "(?:left|center|right)")*\]\})')
_SHARE = re.compile(r'(?<!!)\[(?:X|Twitter|Tweet|Share on (?:Twitter|X))\]\('
                    r'(?P<url>https://twitter\.com/intent/tweet\?[^\s<>"\[\]]+)\)')
_SHARE_TARGET = re.compile(r'https://(?:[a-zA-Z0-9-]+(?:\.[a-zA-Z0-9-]+)+/?|'
                           r'github\.com/[\w.-]+/[\w.-]+/pull/[1-9]\d*(?:#discussion_r\d+)?)')


def share_links(line):
    """Markdown share destinations, with offsets relative to this line."""
    return _SHARE.finditer(line)


def _share(url, mentions=None):
    """Only a complete, single-encoded share with identified participants is safe to rewrite."""
    base, _, query = url.partition('?')
    if (base != 'https://twitter.com/intent/tweet' or '#' in query
            or re.search(r'%(?![a-fA-F0-9]{2})', query)):
        return None
    try:
        pairs = parse_qsl(query, strict_parsing=True, errors='strict', max_num_fields=3)
    except ValueError:
        return None
    fields = dict(pairs)
    if (len(fields) != len(pairs) or fields.keys() not in ({'text', 'url'}, {'text', 'url', 'related'})
            or not _SHARE_TARGET.fullmatch(fields['url'])):
        return None
    message = fields['text']
    handles = _HANDLE.findall(message)
    if (not handles or message.count('@') != len(handles)
            or re.search(r'%[a-fA-F0-9]{2}|://|[\x00-\x1f]', message) or find_pii_candidates(message)):
        return None
    if mentions is None:
        if ('related' in fields and fields['related'] not in handles):
            return None
        return url if all(re.fullmatch(r'ANON_USER_[1-9]\d*', name) for name in handles) else None
    accounts = {name.lower() for name in handles}
    if not accounts <= mentions.participants or ('related' in fields and fields['related'].lower() not in accounts):
        return None
    fields['text'] = _HANDLE.sub(lambda m: '@' + mentions.author(m[1]), message)
    if 'related' in fields:
        fields['related'] = mentions.author(fields['related'])
    return base + '?' + '&'.join(raw if key == 'url' else key + '=' + quote(fields[key], safe='')
                                 for (key, _), raw in zip(pairs, query.split('&')))


def anonymous_share(url):
    return _share(url) is not None


_URL_TOKEN = re.compile(r'https?://[^\s<>"\'`\[\]]+', re.I)
_SOCIAL_HOSTS = {'twitter.com', 'x.com', 't.me', 'telegram.me', 'linkedin.com'}
_SOCIAL_ROUTES = {'intent', 'share', 'search', 'hashtag', 'hashtags', 'home', 'explore', 'i', 'settings'}
_ANON_LOGIN = re.compile(r'(?i)ANON_USER_[1-9]\d*')


def social_url_targets(url):
    """Exact raw URL offsets of account targets; functional routes carry no identity."""
    raw = _social_url_token(url)
    try:
        parsed = urlsplit(raw)
    except ValueError:
        return []
    host = (parsed.hostname or '').lower().removeprefix('www.')
    if re.fullmatch(r'[a-z]{2}\.linkedin\.com', host):
        host = 'linkedin.com'
    if host == 'mobile.twitter.com':
        host = 'twitter.com'
    if parsed.username or parsed.password:
        return []
    targets = []
    start = raw.find(parsed.path, raw.find('://') + 3) if parsed.path else -1
    segments = list(re.finditer(r'[^/]+', parsed.path))
    if host in {'twitter.com', 'x.com', 't.me', 'telegram.me'} and segments:
        first = segments[0]
        if first[0].lower() not in _SOCIAL_ROUTES and re.fullmatch(r'@?[A-Za-z0-9_-]+', first[0]):
            targets.append((start + first.start(), start + first.end(), first[0].lstrip('@')))
    elif host == 'linkedin.com' and len(segments) > 1 and segments[0][0].lower() == 'in':
        segment = segments[1]
        if re.fullmatch(r'[A-Za-z0-9_%.-]+', segment[0]):
            targets.append((start + segment.start(), start + segment.end(), unquote(segment[0])))
    elif host.endswith('shields.io') and re.fullmatch(r'(?:img\.)?shields\.io', host):
        badge = re.search(r'/twitter/follow/(?P<login>[A-Za-z0-9_-]+)', parsed.path)
        if badge:
            targets.append((start + badge.start('login'), start + badge.end('login'), badge['login']))
    if host in {'twitter.com', 'x.com', 't.me', 'telegram.me'} and parsed.query:
        qstart = raw.find('?') + 1
        for parameter in re.finditer(r'(?:^|&(?:amp;)?)((?:screen_name|user|username|via|related))=([^&#]*)', parsed.query, re.I):
            value, mapping = _decoded_view(parameter[2])
            if re.search(r'%(?![0-9A-Fa-f]{2})|%25', parameter[2]):
                continue
            for account in re.finditer(r'(?:^|,)(?:@)?(?P<login>[A-Za-z0-9_-]+)(?P<description>:[^,]*)?(?=,|$)', value):
                # Related's optional description is another display surface of
                # the same identity. Replacing it together avoids leaked names.
                begin = _original_offset(account.start('login'), mapping)
                finish = _original_offset(account.end(), mapping)
                targets.append((qstart + parameter.start(2) + begin,
                                qstart + parameter.start(2) + finish, account['login']))
        for parameter in re.finditer(r'(?:^|&(?:amp;)?)text=([^&#]*)', parsed.query, re.I):
            decoded, mapping = _decoded_view(parameter[1])
            if re.search(r'%(?![0-9A-Fa-f]{2})|%25', parameter[1]):
                continue
            for handle in _HANDLE.finditer(decoded.replace('+', ' ')):
                a, b = _original_offset(handle.start(1), mapping), _original_offset(handle.end(1), mapping)
                targets.append((qstart + parameter.start(1) + a, qstart + parameter.start(1) + b, handle[1]))
    return targets


def social_url_safe(url):
    """Final-body check: known functional route or explicitly anonymous target only."""
    try:
        parsed = urlsplit(html.unescape(_social_url_token(url)))
    except ValueError:
        return False
    host = (parsed.hostname or '').lower().removeprefix('www.')
    if re.fullmatch(r'[a-z]{2}\.linkedin\.com', host):
        host = 'linkedin.com'
    if host == 'mobile.twitter.com':
        host = 'twitter.com'
    if host not in _SOCIAL_HOSTS:
        return False
    if parsed.path in ('', '/'):
        # A platform root names no account. Accept only that exact root, with
        # no credentials, target parameters, fragment or alternate port.
        try:
            port = parsed.port
        except ValueError:
            return False
        return (parsed.username is None and parsed.password is None and port is None
                and '?' not in url and '#' not in url)
    targets = social_url_targets(url)
    if any(not _ANON_LOGIN.fullmatch(value) for _, _, value in targets):
        return False
    path = parsed.path.strip('/').split('/')[0].lower()
    if host == 'linkedin.com':
        if bool(targets) or path in {'company', 'school'}:
            return True
        if path in {'sharing', 'sharearticle'}:
            from urllib.parse import unquote
            decoded_query = unquote(parsed.query)
            return not find_pii_candidates(decoded_query) and '@' not in decoded_query
        return False
    template_profile = bool(re.fullmatch(r'/\$\{[A-Za-z_]\w*(?:\.[A-Za-z_]\w*)+\}/?', parsed.path))
    if not targets and path not in _SOCIAL_ROUTES and not template_profile:
        return False
    # Every account-bearing field is checked even if the path was anonymous.
    try:
        fields = parse_qsl(parsed.query, errors='strict')
    except (ValueError, UnicodeError):
        return False
    keys = [key.lower() for key, _ in fields]
    if any(keys.count(key) > 1 for key in {'text', 'url', 'via', 'related', 'screen_name', 'user', 'username'}):
        return False
    for key, value in fields:
        if key.lower() in {'screen_name', 'user', 'username', 'via', 'related'} and value:
            if not (re.fullmatch(r'@?ANON_USER_[1-9]\d*(?:,@?ANON_USER_[1-9]\d*)*', value)
                    or re.fullmatch(r'\$\{[^{}]+\}|\{\{[^{}]+\}\}', value)):
                return False
        if key.lower() == 'text':
            if find_pii_candidates(value) or re.search(r'%[0-9a-fA-F]{2}|%(?![0-9a-fA-F]{2})', value):
                return False
            handles = _HANDLE.findall(value)
            if value.count('@') != len(handles) or any(not _ANON_LOGIN.fullmatch(login) for login in handles):
                return False
    return True


def _social_url_token(url):
    # Markdown emphasis lives outside a link's closing parenthesis. Do not
    # strip valid account underscores from a bare URL.
    url = re.sub(r'\)[_*]+$', ')', url)
    return url.rstrip(').,;]>')


_PY_DOC_DECORATORS = frozenset({'lru_cache', 'asynccontextmanager', 'contextmanager', 'dataclass',
    'staticmethod', 'classmethod', 'property', 'abstractmethod', 'override', 'wraps'})
_MAKE_SILENT_COMMANDS = frozenset({'echo', 'printf', 'rm', 'mkdir', 'cp', 'mv', 'chmod', 'true', 'false', 'test', 'if', 'for'})


def _technical_comment_tag(line, handle, participants, *, comment=False, language=None):
    """Documentation tag positions, never arbitrary prose containing a tag name."""
    if handle[1].lower() in participants or _ADDRESS.search(line[:handle.start()]):
        return False
    before, after = line[:handle.start()], line[handle.end():]
    if (not _PERSON_ROLE.match(after) and re.fullmatch(r'[ \t]*#[ \t]+', before)
            and handle[1] in _MAKE_SILENT_COMMANDS
            and re.match(r'[ \t]+\S|[ \t]*$', after)):
        return True
    if comment and handle[1] == 'code' and before.endswith('{'):
        # JavaDoc bodies can span lines and generic types can split the
        # current prose segment at "<T>". Preserve only the opening tag.
        return not after or after[0].isspace()
    if (handle[1] == 'copyright' and re.fullmatch(r'[ \t]*(?://|;[ \t]*\*)[ \t]*', before)
            and re.match(r'(?i)[ \t]+copyright[ \t]+(?:\(c\)|©)', after)):
        return True
    if handle[1].lower() in _TOOL_PRAGMAS:
        mdx = language == 'Markdown' and re.fullmatch(r'[ \t]*\{/\*[ \t]*', before)
        prefix = r'[ \t]*(?:///?|/\*\*?|\*|<!--' + (r'|#' if comment else '') + r')[ \t]*'
        if not mdx and not re.fullmatch(prefix, before):
            return False
        # Permit a tool argument, never prose or another account in its place.
        argument = (r'(?:[ \t]+[\w.$/-]+)?' if handle[1].lower().startswith(('jsx', 'jest-', 'vitest-'))
                    else '')
        ending = r'\*/\}' if mdx else r'(?:\*/|-->)?'
        return bool(re.fullmatch(argument + r'[ \t]*' + ending + r'[ \t]*', after))
    if not re.fullmatch(r'[ \t]*(?:///?|/\*\*?|\*|---?)[ \t]*', before):
        return False
    name = handle[1]
    if name == 'copyright':
        # Only the PHPDoc/JSDoc tag is syntax. Scan the attribution independently.
        return before.strip() in {'*', '/**'} and bool(re.match(r'[ \t]+(?!\*/)[^\s]', after))
    if name in {'private', 'public', 'protected', 'internal', 'readonly', 'override', 'async', 'abstract'}:
        return bool(re.fullmatch(r'[ \t]*(?:\*/)?[ \t]*', after))
    if name == 'api':
        return bool(re.fullmatch(r'[ \t]+(?:public|private|protected)[ \t]*(?:\*/)?[ \t]*', after))
    if name in {'file', 'fileoverview', 'description', 'summary', 'default', 'defaultvalue', 'category', 'module'}:
        return bool(re.match(r'[ \t]+\S|[ \t]*(?:\*/)?$', after))
    if name in _WGSL_STAGE_ATTRS:
        return bool(re.fullmatch(r'[ \t]*(?:@workgroup_size\([^@\n]*\))?[ \t]*(?:\*/)?[ \t]*', after))
    if name in {'extends', 'augments', 'alias', 'name', 'memberof', 'namespace', 'function', 'method', 'class', 'constructor'}:
        return bool(re.fullmatch(r'[ \t]+(?:\{[^@{}\n]+\}|[A-Za-z_$][\w.$:#<>-]*)[ \t]*(?:\*/)?[ \t]*', after))
    if before.lstrip().startswith('--') and name in {'class', 'field', 'type', 'param', 'return', 'returns', 'alias', 'generic', 'overload', 'vararg', 'see', 'diagnostic', 'module'}:
        return bool(re.match(r'[ \t]+[A-Za-z_({[\\]', after))
    return False


_NAME_HINT = re.compile(
    r'(?i)(?<![A-Za-z0-9_])(?:@?author|authored\s+by|written\s+by|created\s+by|maintainer|reviewed\s+by|'
    r'committed\s+by|signed-off-by|co-authored-by|acked-by|reported-by|tested-by|'
    r'suggested-by|helped-by|committer|thanks\s+to|thank\s+you\s+to|\bask\b|\bcontact\b|\bping\b|'
    r'authors|contributors|作者|编写|维护者|评审|提交者|审核|贡献者|撰写|感谢|联系|咨询|请教)(?![A-Za-z0-9_])')


def _manifest_author_spans(text, path):
    """Locate only attribution values in a complete, parseable project manifest."""
    name = PurePosixPath(path or '').name
    if name == 'package.json':
        try:
            manifest = json.loads(text)
        except (ValueError, TypeError):
            return []
        if not isinstance(manifest, dict) or not isinstance(manifest.get('name'), str) or not manifest['name'].strip():
            return []
        decoder, spans = json.JSONDecoder(), []

        def walk(pos, keys):
            while text[pos].isspace():
                pos += 1
            if text[pos] in '{[':
                opening, pos = text[pos], pos + 1
                index = 0
                while True:
                    while text[pos].isspace() or text[pos] == ',':
                        pos += 1
                    if text[pos] == ('}' if opening == '{' else ']'):
                        return pos + 1
                    if opening == '{':
                        key, pos = decoder.raw_decode(text, pos)
                        while text[pos].isspace() or text[pos] == ':':
                            pos += 1
                    else:
                        key, index = index, index + 1
                    pos = walk(pos, (*keys, key))
            value, end = decoder.raw_decode(text, pos)
            if (isinstance(value, str) and keys and keys[0] in ('author', 'contributors')
                    and ((len(keys) == 1 and keys[0] == 'author')
                         or (len(keys) == 2 and isinstance(keys[1], int))
                         or (keys[-1] in ('name', 'url') and len(keys) <= 3))):
                spans.append((pos, end, value))
            return end
        walk(0, ())
        return spans
    if name not in ('Cargo.toml', 'pyproject.toml'):
        return []
    try:
        manifest = tomllib.loads(text)
    except (ValueError, TypeError):
        return []
    section = 'package' if name == 'Cargo.toml' else 'project'
    if not isinstance(manifest.get(section), dict) or not manifest[section].get('name'):
        return []
    spans, active = [], False
    # String tokens are consumed as units, so brackets in an author's URL cannot
    # end an array or move the scan into another manifest field.
    token = re.compile(r'''"(?:\\.|[^"\\])*"|'[^']*'|\[|\]|\{|\}''')
    for line in re.finditer(r'(?m)^.*$', text):
        if re.match(r'^\s*\[', line[0]):
            active = bool(re.fullmatch(r'\s*\[' + section + r'\]\s*(?:#.*)?', line[0]))
        if not active:
            continue
        field = re.match(r'\s*(authors|maintainers)\s*=\s*\[', line[0])
        if not field:
            continue
        start, depth = line.start() + field.end() - 1, 0
        for item in token.finditer(text, start):
            if item[0] in ('[', '{'):
                depth += 1
            elif item[0] in (']', '}'):
                depth -= 1
                if depth == 0:
                    break
            elif (name == 'Cargo.toml' or re.search(r'\bname\s*=\s*$', text[start:item.start()])):
                try:
                    value = tomllib.loads('value = ' + item[0])['value']
                except ValueError:
                    continue
                spans.append((item.start(), item.end(), value))
    return spans


class Mentions:
    """One alias table per sample. Never replace a login globally in code or paths."""
    def __init__(self, project):
        self.participants = set()
        self.owner = project.split('/')[0].lower()
        self.users = {}
        self.review_required = False
        # Unlike transient syntax markers, these ambiguities cannot be
        # reconstructed after an identity-bearing label has been replaced.
        self.unresolved_identity_reviews = set()
        self.semantic_review_required = False
        self.annotation_types = set()
        self.annotation_wildcards = False
        self.package_scopes = set()
        self.xml_tokens = set()
        self.event_names = set()
        self.input_fixtures = set()
        self.template_names = set()
        self.schema_attributes = set()
        self.code_at_tokens = set()
        self.social_users = set()
        self.author_manifests = {}
        self.mailboxes = {}

    def learn_sources(self, data):
        """Use actual same-sample imports/declarations as annotation syntax evidence."""
        # A field named author also occurs in functional JSON fixtures. Only
        # complete, fixed manifest files establish an attribution-only source.
        for file in data.get('files', []):
            path = file['path']
            if (PurePosixPath(path).name not in ('package.json', 'Cargo.toml', 'pyproject.toml')
                    or {'test', 'tests', 'fixture', 'fixtures', '__fixtures__', '__tests__', 'snapshots'}
                    .intersection(part.lower() for part in PurePosixPath(path).parts[:-1])):
                continue
            body = file.get('text') or ''
            normalized = normalize_chars(body)
            spans = _manifest_author_spans(normalized, path)
            if spans:
                # patch() allocates aliases while visiting these values. Keep
                # their original source order across processes/hash seeds.
                self.author_manifests[path] = (normalized, tuple(dict.fromkeys(value for _, _, value in spans)))
        sources = chain(((f['path'], f.get('text') or '') for f in data.get('files', [])),
                        ((p['path'], '\n'.join(line[1:] for line in (p.get('diff') or '').splitlines()
                                            if line[:1] in ('+', '-', ' ') and
                                            not line.startswith(('+++', '---'))))
                         for commit in data.get('commits', []) for p in commit['patches']))
        for path, body in sources:
            language = language_for(path)
            self.template_names.update(re.findall(r'\{\{[~ \t]*@([a-z][\w]*)', body))
            if path.endswith('.prisma'):
                self.schema_attributes.update(re.findall(r'(?<!@)@([A-Za-z][\w]*)\(', body))
            # Vue bindings and typed event tables provide actual syntax evidence,
            # including for short inline references elsewhere in this sample.
            if language in DOCUMENTS or path.endswith('.vue'):
                self.event_names.update(re.findall(
                    r'<[A-Za-z][^<>\n]*?[ \t]@([a-z][\w-]*)[ \t]*=', body))
                self.event_names.update(re.findall(
                    r'(?m)^\s*\|\s*`@([a-z][\w-]*)`\s*\|\s*`[A-Za-z][\w]*`'
                    r'(?:\s*,\s*`[A-Za-z][\w]*`)*\s*\|\s*`\([^`\n]*\)', body))
            if language in {'JavaScript', 'TypeScript'}:
                masked, _, _ = context_scan(body, language)
                for callback in re.findall(r'\bon([A-Z][A-Za-z0-9]*)\??\s*:', masked):
                    self.event_names.add(re.sub(r'(?<!^)([A-Z])', r'-\1', callback).lower())
                if re.search(r'(?:^|/)(?:[^/]*\.)?(?:test|spec)\.[cm]?[jt]sx?$', path):
                    typed = set(re.findall(r'''\b\w+\.type\(("(?:\\.|[^"\\\n])*"|'(?:\\.|[^'\\\n])*')\)''', body))
                    asserted = set(re.findall(r'''\bexpect\([^\n]*?\)\.toBe\(("(?:\\.|[^"\\\n])*"|'(?:\\.|[^'\\\n])*')\)''', body))
                    self.input_fixtures.update(typed & asserted)
            if language == 'XML':
                xml = re.sub(r'(?s)<!--.*?-->|<!\[CDATA\[.*?\]\]>', '', body)
                for token in re.finditer(r'<token\b(?P<attrs>(?:' + _XML_ATTRIBUTE.pattern + r')*)[ \t]*>', xml):
                    for attr in _XML_ATTRIBUTE.finditer(token['attrs']):
                        if attr['name'] == 'name' and (name := re.fullmatch(r'@([A-Z][A-Z0-9_]*)@', attr['value'])):
                            self.xml_tokens.add(name[1])
            if language in {'JavaScript', 'TypeScript', 'JSON'}:
                self.package_scopes.update(re.findall(r'''["']@([a-z0-9][a-z0-9._-]*)/[a-z0-9][a-z0-9._/-]*["']''', body))
            # Learn real code @-syntax symbols (Ruby ivars, Elixir attrs/assigns, TS/Python/Rust decorators)
            # from non-comment source code and fenced doc blocks so inline-backtick references are verified.
            if language in {'Ruby', 'Elixir', 'Python', 'TypeScript', 'JavaScript', 'C#', 'PHP', 'Swift', 'Rust'}:
                if language in {'Python', 'TypeScript', 'JavaScript', 'C#', 'PHP', 'Rust'}:
                    masked_code, _, _ = context_scan(body, language)
                else:
                    masked_code = '\n'.join(ln for ln in body.splitlines() if not ln.lstrip().startswith('#'))
                for tok in re.findall(r'(?<![A-Za-z0-9_.%+@/\\])@([A-Za-z_][A-Za-z0-9_]{1,60})(?![A-Za-z0-9_/-])', masked_code):
                    if tok.lower() != self.owner:
                        self.code_at_tokens.add(tok)
            elif language in DOCUMENTS and '```' in body:
                for block_m in re.finditer(r'(?ms)^ {0,3}```[a-zA-Z0-9_+-]*\n(.*?)^ {0,3}```', body):
                    for tok in re.findall(r'(?<![A-Za-z0-9_.%+@/\\])@([A-Za-z_][A-Za-z0-9_]{1,60})(?![A-Za-z0-9_/-])', block_m[1]):
                        if tok.lower() != self.owner:
                            self.code_at_tokens.add(tok)
            if language not in {'Java', 'Kotlin', 'Groovy'}:
                continue
            masked, _, _ = context_scan(body, language)
            self.annotation_types.update(re.findall(
                r'(?m)^[ \t]*import[ \t]+(?:static[ \t]+)?(?:[A-Za-z_]\w*\.)*([A-Z]\w*)[ \t]*;?[ \t]*$', masked))
            self.annotation_types.update(re.findall(r'@interface[ \t]+([A-Z]\w*)\b', masked))
            self.annotation_wildcards |= bool(re.search(
                r'(?m)^[ \t]*import[ \t]+(?:[A-Za-z_]\w*\.)+\*[ \t]*;?[ \t]*$', masked))

    def author(self, login):
        if login:
            key = login.strip().lower()
            if key not in self.users:
                next_id = len(set(self.users.values())) + 1
                self.users[key] = f'ANON_USER_{next_id}'
            return self.users[key]

    def _alias_name(self, display_name, alias):
        key = display_name.strip().lower()
        if key and _is_person_name(display_name.strip()):
            self.users.setdefault(key, alias)

    @staticmethod
    def _social_code_dependency(text, match):
        before, after = text[:match.start()], text[match.end():]
        call = r'(?:fetch|requests\.(?:get|post)|axios\.(?:get|post)|http\.(?:Get|NewRequest))'
        if re.search(call + r'\([ \t]*[\"\']$', before):
            return True
        assigned = re.search(r'\b([A-Za-z_]\w*)[ \t]*=(?!=)[ \t]*[\"\']$', before)
        if assigned:
            name = re.escape(assigned[1])
            if re.search(call + r'\([ \t]*' + name + r'\b', after):
                return True
            if re.search(r'(?i)\b(?:assert|expect)\b', after) and re.search(
                    r'(?i)(?:sha(?:1|256|384|512)|hash)[\w.]*\([^\n;]*\b' + name + r'\b', after):
                return True
        return False

    def social_links(self, text, *, code=False):
        """Anonymize URL targets with the same aliases as displayed accounts."""
        def replace(match):
            value = match[0]
            targets = social_url_targets(value)
            if not targets:
                return value
            chunks, previous = [], 0
            for begin, end, login in sorted(set(targets)):
                anonymous = _ANON_LOGIN.fullmatch(login)
                if anonymous and value[begin:end] == login:
                    continue
                if not anonymous:
                    self.social_users.add(login.lower())
                chunks.extend((value[previous:begin], login if anonymous else self.author(login)))
                previous = end
            if not previous:
                return value
            if code and (self._social_code_dependency(text, match)
                         or re.search(r'/(?:status|statuses)/[0-9]+', value)
                         or any(re.search(r'[\"\']' + re.escape(login) + r'[\"\']',
                                          text[:match.start()] + text[match.end():], re.I)
                                for _, _, login in targets if not _ANON_LOGIN.fullmatch(login))):
                self.semantic_review_required = True
            return ''.join(chunks) + value[previous:]
        text = _URL_TOKEN.sub(replace, text)
        if code:
            return text
        # Reuse account aliases in visible labels and badge descriptions. Only
        # labels tied to an explicit social URL are touched, never source names.
        def display(match):
            targets = social_url_targets(match['url'])
            aliases = {value for _, _, value in targets if _ANON_LOGIN.fullmatch(value)}
            if len(aliases) != 1:
                return match[0]
            alias = next(iter(aliases))
            label = match['label']
            if _is_person_name(label.strip()):
                self._alias_name(label.strip(), alias)
                # The destination still loses its personal account, while a
                # required copyright-holder name remains in the notice.
                begin = text.rfind('\n', 0, match.start()) + 1
                end = text.find('\n', match.end())
                notice = text[begin:end if end != -1 else len(text)].lstrip(' \t*_#>/-')
                if not _COPYRIGHT_LINE.search(notice):
                    label = alias
            else:
                for login, by in self.users.items():
                    if by == alias:
                        label = re.sub(r'(?<![\w-])' + re.escape(login) + r'(?![\w-])', by, label, flags=re.I)
            return match[0][:match.start('label') - match.start()] + label + match[0][match.end('label') - match.start():]
        return re.sub(r'\[(?P<label>[^]\n]*)\]\((?P<url>https?://[^\s<>]+)\)', display, text)

    @staticmethod
    def _author_identity_dependency(text, match, identities):
        """An untouched expected value must not silently diverge from author."""
        for literal in re.finditer(r'"(?:\\.|[^"\\])*"', text):
            if match.start() <= literal.start() and literal.end() <= match.end():
                continue
            try:
                value = json.loads(literal[0])
            except ValueError:
                continue
            if value in identities:
                return True
        return False

    def author_metadata(self, text, *, path=None, code=False):
        """Wash attribution; non-manifest or dependent JSON strings need review."""
        evidence = self.author_manifests.get(path)
        confirmed = evidence is not None and evidence[0] == text
        known_accounts = set()
        for value in evidence[1] if evidence else ():
            name = re.split(r'[<(]', value, maxsplit=1)[0].strip()
            email = EMAIL.search(value)
            if email and email[0].split('@')[0].lower() == name.lower():
                known_accounts.add(name.lower())

        def identity(value):
            name = re.split(r'[<(]', value, maxsplit=1)[0].strip()
            personal = _is_person_name(name)
            if not personal and re.fullmatch(r'[a-z][a-z0-9_.-]{1,38}', name) and _personal_byline_login(name):
                email = EMAIL.search(value)
                if email:
                    personal = email[0].split('@')[0].lower() == name
                    if not personal:
                        self.review_required = True
                elif re.search(r'<(?:ANON_EMAIL_[1-9]\d*|x{3,})>', value):
                    personal = name in known_accounts
                    if not personal:
                        self.review_required = True
            if not personal:
                return value
            profile = re.search(r'https?://(?:www\.)?github\.com/([\w-]+)/?(?=[ )]|$)', value, re.I)
            by = self.author(profile[1] if profile else name)
            self._alias_name(name, by)
            start = len(value) - len(value.lstrip())
            return re.sub(r'https?://[^ ()<>]+', by, value[:start] + by + value[start + len(name):])

        spans = _manifest_author_spans(text, path)
        if spans:
            profile_names = {}
            if PurePosixPath(path or '').name == 'package.json':
                manifest = json.loads(text)
                contributors = manifest.get('contributors')
                authors = [manifest.get('author'), *(contributors if isinstance(contributors, list) else [])]
                for author in authors:
                    if (isinstance(author, dict) and _is_person_name(str(author.get('name', '')))
                            and isinstance(author.get('url'), str)):
                        profile_names[author['url']] = author['name']
            chunks, pos = [], 0
            for begin, end, value in spans:
                masked = self.author(profile_names[value]) if value in profile_names else identity(value)
                if masked != value:
                    # A fixture or an executable expected-value dependency is
                    # still washed, but requires semantic review.
                    literals = re.finditer(r'''"(?:\\.|[^"\\])*"|'[^']*' ''', text, re.X)
                    identities = {value, re.split(r'[<(]', value, maxsplit=1)[0].strip()}
                    dependency = False
                    for literal in literals:
                        if any(a <= literal.start() < b for a, b, _ in spans):
                            continue
                        try:
                            literal_value = (json.loads(literal[0]) if literal[0][0] == '"'
                                             else tomllib.loads('value = ' + literal[0])['value'])
                        except ValueError:
                            continue
                        dependency |= literal_value in identities
                    if (code and not confirmed) or dependency:
                        self.semantic_review_required = True
                    replacement = ("'" + masked + "'" if text[begin] == "'"
                                   else json.dumps(masked, ensure_ascii=False))
                    chunks.extend((text[pos:begin], replacement))
                    pos = end
            text = ''.join(chunks) + text[pos:]

        def replace(match):
            value = match['value']
            name = re.split(r'[<(]', value, maxsplit=1)[0].strip()
            masked = identity(value)
            if masked == value:
                return match[0]
            profile = re.search(r'https?://(?:www\.)?github\.com/([\w-]+)/?(?=[ )]|$)', value, re.I)
            identities = {value, name}
            if profile:
                identities.add(profile[1])
            identities.update(re.findall(r'https?://[^ ()<>]+', value))
            if ((code and (not confirmed or value not in evidence[1]))
                    or self._author_identity_dependency(text, match, identities)):
                self.semantic_review_required = True
            return match['prefix'] + masked + '"'
        return re.sub(r'(?P<prefix>"author"[ \t]*:[ \t]*")(?P<value>[^"\n]+)"', replace, text)

    def _roster_line(self, line):
        """Explicit contributor lists bind names, account labels and profile URLs."""
        if _COPYRIGHT_LINE.search(line):
            return line
        def link(match):
            url, label = match['url'], match['label']
            try:
                parsed = urlsplit(url)
            except ValueError:
                return match[0]
            if re.search(r'/(?:blob|tree|pull|issues?|commit|releases|packages?|sponsors)/', parsed.path):
                return match[0]
            profile = re.fullmatch(r'https?://(?:www\.)?github\.com/([\w-]+)/?', url, re.I)
            plain = re.sub(r'<[^>]*>', '', label).strip()
            if profile and plain.startswith('@') and plain[1:].lower() != profile[1].lower():
                self.review_required = True
                self.unresolved_identity_reviews.add('profile_label_target_mismatch')
            if not profile and not (_is_person_name(plain) or re.search(r'<img\b[^>]*\balt=', label, re.I)):
                return match[0]
            if profile and _ANON_LOGIN.fullmatch(profile[1]):
                return match[0]
            by = self.author(profile[1] if profile else plain or url)
            self._alias_name(plain, by)
            return by
        line = re.sub(r'<a\b[^>]*\bhref=["\'](?P<url>https?://[^"\']+)["\'][^>]*>(?P<label>.*?)</a>', link, line, flags=re.I)
        line = re.sub(r'\[(?P<label>[^]\n]+)\]\((?P<url>https?://[^ )]+)\)', link, line)
        line = _HANDLE.sub(lambda m: m[0] if _ANON_LOGIN.fullmatch(m[1]) else '@' + self.author(m[1]), line)
        line = re.sub(r'(?P<prefix>\()(?P<name>[^(),]+)(?=,[ \t]*(?:author|maintainer|contributor)\b)',
                      lambda m: m['prefix'] + self.author(m['name']) if _is_person_name(m['name'].strip()) else m[0], line, flags=re.I)
        return self._mask_author_names(line)

    def _documented_technical_handle(self, name, before, after, line):
        """Only explicit technical descriptions resolve short literal tokens."""
        if name.lower() in self.participants or _ADDRESS.search(before) or _PERSON_ROLE.match(after):
            return False
        if re.match(r'(?i)[ \t]+(?:scope|scoped\s+packages?)\b', after):
            return True
        if (name in _PY_DOC_DECORATORS or name == 'decorator') and re.search(
                r'(?i)\b(?:decorators?|Dekorator)\b|装饰器', line):
            return True
        if name.isidentifier() and re.search(
                r'(?i)\b(?:JSDoc|TSDoc|JavaDoc|Doxygen)\s+(?:tag|command)\s*:?\s*$', before):
            return True
        if name == 'file' and re.search(r'(?i)\b(?:response[- ]file|command|curl|argument|path|filename|syntax|option|flag|references?|manifest|literal\s+json)\b', line):
            return True
        if name in self.template_names and re.search(r'(?i)\b(?:data|values?|reference|each|iteration|template|handlebars)\b', line):
            return True
        if name in self.schema_attributes and re.search(r'(?i)\b(?:prisma|schema|attribute|default|value)\b', line):
            return True
        if re.fullmatch(r'(?:N|[1-9][0-9]*)', name) and re.search(r'(?i)\b(?:refs?|ids?|snapshot|nodes?|SDK)\b', line):
            return True
        if re.search(r'(?i)\bbrowser events?\b', line) and re.fullmatch(r'[a-z]+', name):
            return True
        # Template data variables in explicit iteration descriptions have a
        # separate namespace from social accounts, including change notes.
        if name in {'index', 'first', 'last', 'key', 'root', 'data'} and re.search(
                r'(?i)\b(?:each iteration|iteration on|current)\b.*\b(?:objects|values)\b|'
                r'given expression.*reference', line):
            return True
        return False

    def _mask_author_names(self, line):
        if _COPYRIGHT_LINE.search(line) or not _NAME_HINT.search(line):
            return line
        plain_signer = _plain_signer_match(line)
        if plain_signer:
            by = self.author(plain_signer[2])
            return line[:plain_signer.start(2)] + by + line[plain_signer.end(2):]

        def replace(match):
            name = match.group('name')
            if not _is_person_name(name):
                return match.group(0)
            return match.group('prefix') + self.author(name)

        line = _NAME_ANCHOR.sub(replace, line)
        # Strong comment bylines also carry bare usernames. Do not replace
        # identifiers elsewhere in a source line or ordinary prose.
        if (match := _AUTHOR_BYLINE.search(line)) and _personal_byline_login(match['name']):
            line = line[:match.start('name')] + self.author(match['name']) + line[match.end('name'):]
        return line

    def _personal_author_links(self, line):
        """Wash explicit personal bylines, preserving copyright and code values."""
        if _COPYRIGHT_LINE.search(line):
            return line

        def personal(name, url):
            name = name.strip()
            if not (_is_person_name(name) or (re.fullmatch(r'[A-Za-z][\w.-]{1,38}', name)
                                            and _personal_byline_login(name))):
                return False
            try:
                parsed = urlsplit(url)
            except ValueError:
                return False
            host = (parsed.hostname or '').lower().removeprefix('www.')
            # Organization/project labels and their official sites are not
            # personal bylines. Unknown attribution keeps the terminal review.
            if (not host or parsed.username or parsed.password
                    or re.search(r'(?i)\b(?:team|project|contributors|inc|corp|foundation|organization)\b', name)
                    or name.lower() == self.owner):
                return False
            return parsed.path in ('', '/') or bool(re.match(r'/(?:about|~|users?/|people/)', parsed.path))

        def jsdoc(match):
            if personal(match['name'], match['url']):
                return match['prefix'] + self.author(match['name'].strip())
            return match[0]

        line = re.sub(r'(?P<prefix>^[ \t]*(?:///?|/\*\*?|\*)[ \t]*@author[ \t]+)'
                      r'(?P<name>[\w .-]+?)[ \t]+(?:/[ \t]+|\()(?P<url>https?://[^\s<>()]+)\)?', jsdoc, line)

        def anchor(match):
            if personal(match['name'], match['url']):
                return match['prefix'] + self.author(match['name'].strip())
            return match[0]

        return re.sub(r'(?P<prefix>^[ \t]*(?:<[A-Za-z][^>]*>[ \t]*)*(?:Written|Authored) by[ \t]+)<a[ \t]+href=["\']'
                      r'(?P<url>https?://[^"\'<>\s]+)["\'][ \t]*>(?P<name>[^<>\n]+)</a>', anchor, line, flags=re.I)

    def _html_author_links(self, text):
        """Wash visible HTML bylines, preserving literal script/style/pre/code text."""
        candidate = re.compile(r'(?im)^[ \t]*(?:<[A-Za-z][^>\n]*>[ \t]*)*'
                               r'(?:Written|Authored) by[ \t]+<a[ \t]+href=')
        if not candidate.search(text):
            return text

        class LiteralBlocks(HTMLParser):
            def __init__(self):
                super().__init__(convert_charrefs=False)
                self.stack, self.spans, self.start = [], [], None

            def handle_starttag(self, tag, attrs):
                if tag in {'script', 'style', 'pre', 'code'}:
                    if not self.stack:
                        self.start = self.getpos()[0]
                    self.stack.append(tag)

            def handle_endtag(self, tag):
                if self.stack and tag == self.stack[-1]:
                    self.stack.pop()
                    if not self.stack:
                        self.spans.append((self.start, self.getpos()[0]))

        parser = LiteralBlocks()
        try:
            parser.feed(text)
            parser.close()
        except (AssertionError, ValueError):
            return text
        lines = text.split('\n')
        if parser.stack:
            parser.spans.append((parser.start, len(lines)))
        current = 0
        for number, line in enumerate(lines, 1):
            while current < len(parser.spans) and parser.spans[current][1] < number:
                current += 1
            if current < len(parser.spans) and parser.spans[current][0] <= number:
                continue
            if candidate.match(line):
                lines[number - 1] = self._personal_author_links(line)
        return '\n'.join(lines)

    def _contact_attribution(self, text):
        """Mail links and explicit mail bylines are identities, even after mail masking."""
        def mail_link(match):
            label = match['label'].strip()
            if (_COPYRIGHT_LINE.search(text[text.rfind('\n', 0, match.start()) + 1:match.end()])
                    or not (_is_person_name(label) or
                            (re.fullmatch(r'@?[A-Za-z][\w.-]{1,38}', label) and _personal_byline_login(label)))):
                return match[0]
            return '[' + self.author(label.lstrip('@')) + '](' + match['target'] + ')'
        text = re.sub(r'\[(?P<label>[^]\n]+)\]\((?P<target>mailto:[^\s)]+)\)', mail_link, text, flags=re.I)
        # Prose mail destinations are not executable values. A typed placeholder
        # avoids colliding with the reference verifier's 18-digit ID mask.
        def mail_destination(match):
            key = match[0][len('mailto:'):].lower()
            alias = self.mailboxes.setdefault(key, f'ANON_EMAIL_{len(self.mailboxes) + 1}')
            return 'mailto:' + alias
        text = re.sub(r'(?i)mailto:' + EMAIL.pattern, mail_destination, text)

        def credit(match):
            name = match['name'].strip()
            address = match['address'].strip()
            if not (EMAIL.fullmatch(address) or re.fullmatch(r'ANON_EMAIL_[1-9]\d*|x{3,}', address)):
                return match[0]
            folded = ''.join(c for c in unicodedata.normalize('NFKD', name.title()) if not unicodedata.combining(c))
            strong_mail = bool(EMAIL.fullmatch(address) or address.startswith('ANON_EMAIL_')
                               or '<<' in match['mail'])
            if not (_is_person_name(name) or _is_person_name(folded) or
                    (strong_mail and re.fullmatch(r'[A-Za-z][\w.-]{1,38}', name) and _personal_byline_login(name))):
                return match[0]
            return match['prefix'] + self.author(name) + match['mail']
        lines = []
        for line in text.split('\n'):
            if not _COPYRIGHT_LINE.search(line):
                line = re.sub(r'(?P<prefix>\()(?P<name>[\w .\u2019-]+?)(?P<mail>[ \t]+<{1,2}(?P<address>[^<>\n]+)>{1,2}\))', credit, line)
            lines.append(line)
        return '\n'.join(lines)

    def _prose(self, line, participants=None, language=None, *, comment=False):
        line = self._personal_author_links(line)
        line = self.social_links(line)
        known_participants = self.participants | set(participants or ())
        if ('@' not in line and 'github.com/' not in line.lower() and participants is None
                and not _NAME_HINT.search(line)):
            return line

        def profile(m):
            label, login = m[1] or m[4] or m[5] or '', m[2] or m[3] or m[6] or m[7]
            if _ORGANIZATION.search(m.string[:m.start()]):
                return m[0]
            if label.startswith('@') and label[1:].lower() != login.lower():
                self.review_required = True
                self.unresolved_identity_reviews.add('profile_label_target_mismatch')
            if _ANON_LOGIN.fullmatch(login):
                return m[0]
            return ('@' if label.startswith('@') else '') + self.author(login)

        def login(m):
            by = self.author(m[2])
            return m[1] + by + (m[3] + by if m[3] else '')

        def label(m):
            # A bracketed list following a link or a byline is an account list.
            before = m.string[:m.start()]
            roster = re.search(r'\]\([^)]+\)[~*]*\s+\[$|\bby:\s*[^:]*$', before, re.I)

            def account(word):
                if word[0].lower() in participants:
                    return self.author(word[0])
                if roster and not word[0].startswith('ANON_USER_'):
                    self.review_required = True
                    return self.author(word[0])
                return word[0]
            return re.sub(r'[\w-]+', account, m[0])

        def ts_description(name, before, after):
            if (not _TS_NAME.fullmatch(name) or name == self.owner or name in self.participants
                    or name in (participants or ()) or _ADDRESS.search(before.rstrip('"\''))
                    or _PERSON_ROLE.match(after.lstrip('"\''))):
                return False
            if _TS_DESCRIPTION.match(after):
                return True
            # A comparison or repeated reference needs an explicit directive
            # in the same sentence, never just a keyword somewhere on the line.
            prior = re.split(r'[.!?;\n]', before[-192:])[-1]
            for handle in _HANDLE.finditer(prior):
                description = _TS_DESCRIPTION.match(prior, handle.end())
                if not description or not _TS_NAME.fullmatch(handle[1]):
                    continue
                if re.fullmatch(r'(?i)\s+(?:in favou?r of|instead of|rather than)\s+(?:the\s+)?'
                                r'(?:(?:more |less )?strict(?:er)?\s+)?', prior[description.end():]):
                    return True
                if handle[1] == name and re.search(r'(?i)\bthe\s+$', prior):
                    return True
            return False

        def plain(m, *, full_before=None, full_line=None):
            # Keep only the compiler directive itself, scanning its explanation.
            if m[1].startswith('ts-') and (directive := _TS_DIRECTIVE.match(m.string)) and directive.end() == m.end():
                return m[0]
            if (_technical_comment_tag(m.string, m, known_participants, comment=comment, language=language)
                    and (m[1] not in _MAKE_SILENT_COMMANDS or
                         re.match(r'^[ \t]*#[ \t]+@' + re.escape(m[1]) + r'(?:\s|$)', line))):
                return m[0]
            name = m[1].lower()
            before, after = m.string[:m.start()], m.string[m.end():]
            reloc_before = full_before if full_before is not None else before
            reloc_line = full_line if full_line is not None else m.string
            if (name not in known_participants and not _ADDRESS.search(before)
                    and not _PERSON_ROLE.match(after)
                    and ((m[1] in _PY_DOC_DECORATORS and language in {'Markdown', 'reStructuredText'}
                          and not before.strip() and not after.strip())
                         or re.fullmatch(r'[ \t]+@' + re.escape(m[1]) + r'[ \t]+`[^`\n]+`[ \t]*', reloc_line))):
                return m[0]
            if name in _TOOL_PRAGMAS and name not in known_participants and not _ADDRESS.search(before):
                if any(part.start() <= m.start() and m.end() <= part.end()
                       for part in _PRAGMA_DESCRIPTION.finditer(m.string)):
                    return m[0]
            if (m[1] in self.xml_tokens and name not in self.participants and after.startswith('@')):
                return m[0]
            if (m[1] in _ASM_RELOC_MODIFIERS and name not in known_participants
                    and (comment or re.match(r'[ \t]*(?://|;|#|/\*|\*)', reloc_line))
                    and reloc_before and reloc_before[-1] in '>abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.'
                    and not _ADDRESS.search(reloc_before)):
                return m[0]
            if (name in {'verbatim', 'endverbatim'} and name not in known_participants
                    and not _ADDRESS.search(before)
                    and re.fullmatch(r'[ \t]*(?:///?|/\*\*?|\*|#)?[ \t]*', before)
                    and re.fullmatch(r'[ \t]*(?:\*/)?[ \t]*', after)):
                return m[0]
            if (name in _WGSL_STAGE_ATTRS and name not in known_participants
                    and not _ADDRESS.search(before)
                    and re.fullmatch(r'[ \t]*(?:///?|/\*\*?|\*)?[ \t]*', before)
                    and re.fullmatch(r'[ \t]*(?:@workgroup_size\([^@\n]*\))?[ \t]*(?:\*/)?[ \t]*', after)):
                return m[0]
            if (name in _NPM_KNOWN_SCOPES and name not in known_participants
                    and not _ADDRESS.search(before) and not _PERSON_ROLE.match(after)
                    and re.match(r'(?i)[ \t]+(?:scope|pkg|package|packages)\b', after)):
                return m[0]
            if (name in self.package_scopes and name not in self.participants
                    and re.search(r'(?i)\b(?:import|require|scope)\s*$', before)
                    and re.match(r'(?i)\s+packages?\b', after)):
                return m[0]
            if (re.fullmatch(r'anon_user_[1-9]\d*', name) or _ORGANIZATION.search(before.rstrip('['))
                    or re.match(r'(?i)\s+(?:organi[sz]ation|team)\b|\s*(?:组织|团队)', after)):
                return m[0]
            addressed = _ADDRESS.search(before) or _PERSON_ROLE.match(after)
            if name.startswith('ts-') and ts_description(m[1], before, after):
                return m[0]
            issue_credit = bool(re.search(r'(?i)\b(?:thanks|credit|contribut(?:or|ion)|authored|written)\b[^@]*$', before)
                                or (re.match(r'[ \t]*[-*][ \t]+', line)
                                    and re.search(r'\((?:@[\w-]+(?:,\s*|\s+and\s+))*$', before)
                                    and re.match(r'(?:(?:,\s*|\s+and\s+)@[\w-]+)*\)[.! \t]*$', after)))
            if name == self.owner:
                if line.endswith(m.string):
                    credit = _ISSUE_CREDIT.search(m.string)
                    issue_credit = issue_credit or (credit is not None and credit.start() < m.start())
                if not issue_credit and re.match(r'[ \t]*[-*][ \t]+', line):
                    issue_credit = any(
                        credit.start() < m.start() < credit.end()
                        for credit in _BULLET_ISSUE_CREDIT.finditer(m.string)
                    )
            if (m[1] == 'this' and not addressed and name not in self.participants
                    and ((re.fullmatch(r'[ \t]*(?://|/\*\*?|\*)[ \t]*', before)
                          and re.match(r'\s+tag\b', after))
                         or (re.fullmatch(r'[ \t]*(?:/\*\*?|\*)[ \t]*', before)
                             and re.fullmatch(r'[ \t]+[A-Za-z_$][\w$]*(?:\.[A-Za-z_$][\w$]*)*'
                                              r'[ \t]*(?:\*/)?[ \t]*', after)))):
                # A JSDoc tag and its type are syntax, not an addressed account.
                return m[0]
            if not addressed and not issue_credit and name not in (participants or ()) and (
                    (name in _ANNOTATIONS and name not in _TOOL_PRAGMAS) or re.match(r'(?:\.\w+)?\(', after)):
                return m[0]
            # An earlier issue credit does not resolve a later ambiguous owner reference.
            if ((name == self.owner and name not in self.participants
                 and not issue_credit and not addressed and name not in self.social_users)
                    or (name not in self.users and participants is None
                        and not before.strip() and not after.strip())):
                self.review_required = True
                return m[0]
            return '@' + self.author(name)

        if participants is not None:
            # Mask participant attribution in image labels and branch references.
            # Keep URLs, repository paths and the rest of the branch name intact.
            line = _ATTRIBUTION.sub(lambda m: m[1] + self.author(m[2]) if m[2].lower() in participants else m[0], line)
            signer = _SIGNER.fullmatch(line.rstrip())
            if signer and EMAIL.fullmatch(signer[3]):
                github = _NOREPLY.fullmatch(signer[3])
                by = self.author(github[1] if github else signer[3])
                self._alias_name(signer[2], by)
                return line[:signer.start(2)] + by + line[signer.end(2):]
        elif not _COPYRIGHT_LINE.search(line):
            signer = _SIGNER.fullmatch(line.rstrip())
            if signer and EMAIL.fullmatch(signer[3]):
                github = _NOREPLY.fullmatch(signer[3])
                by = self.author(github[1] if github else signer[3])
                self._alias_name(signer[2], by)
                return line[:signer.start(2)] + by + line[signer.end(2):]

        def share(m):
            if social_url_safe(m['url']):
                return m[0]
            dest = _share(m['url'], self)
            if dest is None:
                self.review_required = True
                self.unresolved_identity_reviews.add('unresolved_share_link')
                return m[0]
            return m[0].replace(m['url'], dest)

        def prose(segment):
            if participants is not None and '/intent/tweet?' in segment:
                segment = _SHARE.sub(share, segment)
            if 'github.com/' in segment.lower():
                segment = _LINK.sub(profile, segment)
            if participants is not None:
                segment = _LABEL.sub(label, _LOGIN.sub(login, segment))
            if '@' not in segment:
                return segment
            chunks, pos = [], 0
            for tag in _INLINE.finditer(segment):
                piece = segment[pos:tag.start()]
                prefix = segment[:pos]
                chunks.extend((_HANDLE.sub(lambda m, p=prefix: plain(m, full_before=p + m.string[:m.start()], full_line=line), piece), tag[0]))
                pos = tag.end()
            tail_prefix = segment[:pos]
            return ''.join(chunks) + _HANDLE.sub(
                lambda m, p=tail_prefix: plain(m, full_before=p + m.string[:m.start()], full_line=line),
                segment[pos:],
            )

        chunks, pos = [], 0
        if language == 'reStructuredText' and 'github.com/' in line.lower():
            line = _LINK.sub(profile, line)
        for part in _LITERAL_SPAN.finditer(line):
            chunks.append(prose(line[pos:part.start()]))
            token = part[0]
            if token.startswith('`') and (handle := _HANDLE.fullmatch(token.strip('`'))):
                if re.fullmatch(r'ANON_USER_[1-9]\d*', handle[1]):
                    pass
                elif (_ADDRESS.search(line[:part.start()]) or _PERSON_ROLE.match(line[part.end():])
                        or (participants is not None and handle[1].lower() in participants
                            and not re.match(r'(?i)\s+(?:annotation|decorator)\b', line[part.end():])
                            and not re.search(r'(?i)\b(?:example|annotation|decorator|syntax)\s*:?\s*$',
                                              line[:part.start()]))):
                    token = token.replace(handle[0], '@' + self.author(handle[1]))
                elif self._documented_technical_handle(handle[1], line[:part.start()], line[part.end():], line):
                    pass
                elif ts_description(handle[1], line[:part.start()], line[part.end():]):
                    pass
                elif (handle[1].lower() not in self.participants
                      and any(description.start() <= part.start() and part.end() <= description.end()
                              for description in _CSS_AT_DESCRIPTION.finditer(line))):
                    pass
                elif (handle[1].lower() not in self.participants
                      and re.fullmatch(_CSS_AT_NAMES, handle[1])
                      and re.search(r'(?i)(?:\bat-rules?\s*\(\s*(?:like|such as|including)\s+$|\(\s*(?:like|such as|including)(?:\s+in)?\s+$|\b(?:adds?|supports?)\s+$)',
                                    line[:part.start()])):
                    pass
                elif (handle[1].lower() in _NPM_KNOWN_SCOPES
                      and handle[1].lower() not in self.participants
                      and handle[1].lower() != self.owner
                      and not _ADDRESS.search(line[:part.start()])
                      and not _PERSON_ROLE.match(line[part.end():])
                      and re.match(r'(?i)[ \t]+(?:scope|pkg|package|packages)\b', line[part.end():])):
                    # Explicit npm/JSR scope literal (e.g. `` `@jsr` scope ``, `` `@types` pkg ``).
                    pass
                elif (handle[1].lower() not in self.participants
                      and handle[1].lower() != self.owner
                      and re.fullmatch(r'\d{4}-\d{2}-\d{2}', handle[1])):
                    # ISO calendar date literal (e.g. `@2020-01-01`).
                    pass
                elif (handle[1].lower() not in self.participants
                      and handle[1].lower() != self.owner
                      and re.search(r'(?i)\b(?:subdirectory|directory|folder)\s+$', line[:part.start()])):
                    # Explicit directory name literal (e.g. `in the subdirectory `@template``).
                    pass
                elif (handle[1].lower() not in self.participants
                      and handle[1].lower() != self.owner
                      and handle[1].isidentifier()
                      and re.match(r'(?i)\s+(?:into|as)\s+a\s+decorator\b', line[part.end():])):
                    # Explicit decorator description (e.g. `Made `@before_first_request` into a decorator`).
                    pass
                elif (handle[1].lower() not in self.participants
                      and handle[1].lower() != self.owner
                      and (_TS_NAME.fullmatch(handle[1]) or handle[1] in self.event_names)):
                    pass
                elif (handle[1].isidentifier() and handle[1].lower() not in self.participants
                      and _SYNTAX_ACTION.search(line[:part.start()])
                      and re.match(r'(?i)\s+(?:annotation|decorator)\b', line[part.end():])):
                    # An explicit syntax description can put the keyword after the literal.
                    pass
                elif (handle[1].lower() not in self.participants and (
                        (handle[1] == 'on' and re.match(r'\s+decorator\b', line[part.end():]))
                        or (handle[1] == 'route' and re.match(
                            r'\s+(?:or `add_url_rule`|and other decorators\b)', line[part.end():]))
                        or (handle[1] == 'this' and re.match(
                            r'\s+(?:tag\b|in (?:its|the) (?:leading )?comments\b)', line[part.end():])))):
                    # Preserve only the documented decorator / JSDoc tag token.
                    pass
                elif (handle[1].lower() not in self.participants
                      and handle[1].lower() != self.owner
                      and (handle[1] == 'latest'
                           or re.fullmatch(r'v\d+(?:[._-]\d+)*', handle[1])
                           or (handle[1] in _DIST_TAGS and _PKG_TAG_CONTEXT.search(line))
                           or (re.fullmatch(r'[a-z0-9]+(?:-[a-z0-9]+)+', handle[1])
                               and (_ALIAS_PREFIX.search(line[:part.start()])
                                    or _ALIAS_SUFFIX.match(line[part.end():]))))):
                    # Package version dist-tags (`@latest`, `@v1`) and tsconfig path aliases (`@app-config`).
                    pass
                elif (handle[1].lower() not in self.participants
                      and handle[1].lower() != self.owner
                      and handle[1].isidentifier()
                      and (handle[1] in self.code_at_tokens
                           or re.search(
                               r'(?i)\b(?:decorated\s+with|annotated\s+with|at-rules?\s+like|assigns?,?\s+such\s+as|'
                               r'JSDoc(?:\s+tag)?\s+of|documented)\s+$',
                               line[:part.start()],
                           )
                           or re.match(
                               r'(?i)\s+(?:module\s+attribute|instance\s+variable|class\s+variable|'
                               r'instance\b|assigns?\b|at-rules?\b|rules?\b|macro\b|pragma\b|selector\b|sigil\b)',
                               line[part.end():],
                           )
                           or (handle[1] == 'file' and re.search(
                               r'(?i)\b(?:references?|path|argument|syntax|option|flag|manifest|literal\s+json)\b', line
                           )))):
                    # Verified same-repo code symbol or explicit technical syntax reference.
                    pass
                elif (not (language == 'reStructuredText' and token.startswith('``'))
                      and handle[1].lower() not in _ANNOTATIONS and handle[1] not in self.annotation_types
                      and not handle[1].lower().startswith('anon_user_')
                      and not handle[1].endswith(('Decorator', 'Annotation', 'Mapping'))
                      and not re.search(r'(?i)\b(?:example|annotation|decorator|syntax)\s*:?\s*$', line[:part.start()])):
                    self.review_required = True
            chunks.append(token)
            pos = part.end()
        chunks.append(prose(line[pos:]))
        return self._mask_author_names(''.join(chunks))

    def _comment(self, text):
        if self.participants:
            text = _ASSIGNEE.sub(lambda m: m[1] + self.author(m[2]) if m[2].lower() in self.participants else m[0], text)
        return self.document(text, _comment_gutter=True)

    def code(self, text, language, *, path=None):
        if language is None:
            language = language_for('', text)
        if language in ('JSON', 'TOML'):
            text = self.author_metadata(text, path=path, code=True)
        if not (('@' in text and _HANDLE.search(text)) or 'github.com/' in text.lower()
                or 'http' in text.lower() or (self.participants and _ASSIGNEE.search(text)) or _NAME_HINT.search(text)):
            return text
        _, regions, _ = context_scan(text, language)
        chunks, pos = [], 0
        for r in regions:
            if r['kind'] == 'comment':
                begin, end = r['start_offset'], r['end_offset']
                chunks.extend((self.social_links(text[pos:begin], code=True), self._comment(text[begin:end])))
                pos = end
        return ''.join(chunks) + self.social_links(text[pos:], code=True)

    def _fenced_comment(self, body):
        # Parse the entire example so a // inside a multiline template literal
        # is never mistaken for a trailing comment on the next source line.
        if '@' not in body:
            return body
        _, regions, _ = context_scan(body, 'TypeScript', include_masked=False)

        def addresses(fragment):
            def replace(m):
                before, after = fragment[max(0, m.start()-80):m.start()], fragment[m.end():m.end()+80]
                if (_ADDRESS.search(before) or _PERSON_ROLE.match(after)) and not re.fullmatch(
                        r'ANON_USER_[1-9]\d*', m[1]):
                    return '@' + self.author(m[1])
                return m[0]
            return _HANDLE.sub(replace, fragment)

        chunks, pos = [], 0
        for region in regions:
            start, end = region['start_offset'], region['end_offset']
            chunks.append(addresses(body[pos:start]))
            token = body[start:end]
            if region['kind'] == 'comment':
                token = self._prose(token)
            chunks.append(token)
            pos = end
        return ''.join(chunks) + addresses(body[pos:])

    def _mask_md_fence_profile(self, line):
        if 'github.com/' not in line.lower() or '<' not in line:
            return line

        def profile(m):
            label, login = m[1] or m[4] or m[5] or '', m[2] or m[3] or m[6] or m[7]
            if _ORGANIZATION.search(m.string[:m.start()]):
                return m[0]
            if label.startswith('@') and label[1:].lower() != login.lower():
                self.review_required = True
                self.unresolved_identity_reviews.add('profile_label_target_mismatch')
            if _ANON_LOGIN.fullmatch(login):
                return m[0]
            return ('@' if label.startswith('@') else '') + self.author(login)

        return _LINK.sub(profile, line)

    def _line(self, line, block, participants=None, language=None, directives=None, comment_gutter=False,
              fence_lang=''):
        probe = _COMMENT_GUTTER.sub('', line, count=1) if comment_gutter else line
        if block:
            if block.startswith(('`', '~')):
                target = probe.strip() if (comment_gutter and block.startswith('`')) else line.strip()
                closed = target.startswith(block) and not target.strip(block[0])
                if not closed and not comment_gutter and fence_lang in _MD_FENCE_LANGS:
                    line = self._mask_md_fence_profile(line)
            else:
                end = line.lower().find(block)
                closed = end >= 0
                if closed:
                    pos = end + len(block)
                    line = line[:pos] + self._prose(line[pos:])
            return line, '' if closed else block
        marker = language != 'reStructuredText' and (
            _FENCE.match(line) or (_COMMENT_BACKTICK_FENCE.match(probe) if comment_gutter else None)
        )
        if marker:
            return line, marker[1]
        # Indented source comments often contain literal code or documentation
        # tags. Only rescan explicit attribution or a known participant as prose.
        if (line.startswith(('    ', '\t')) and language != 'Text'
                and not (language == 'Markdown' and _BYLINE.search(line))):
            if not comment_gutter or not (
                    _NAME_HINT.search(line) or _COPYRIGHT_LINE.search(line)
                    or re.search(r'(?i)\b(?:thanks|credits?|cc)\b', line)
                    or any(m[1].lower() in self.participants or _ADDRESS.search(line[:m.start()])
                           or _PERSON_ROLE.match(line[m.end():]) for m in _HANDLE.finditer(line))):
                return line, ''
        literal = next((m for m in _LITERAL.finditer(line)
                        if not any(span.start() <= m.start() < span.end()
                                   for span in _LITERAL_SPAN.finditer(line))), None)
        if (literal and comment_gutter and literal[1]
                and _COMMENT_GUTTER.sub('', line[:literal.start()], count=1).strip()):
            # A tag named in a JSDoc sentence is prose, rather than the start
            # of a multiline executable example. Standalone example tags keep
            # their block and unknown-handle checks.
            literal = None
        if literal:
            tag, org, tex = literal.groups()
            end = (f'</{tag}>' if tag else f'#+end_{org}' if org else '\\end{' + tex + '}').lower()
            if end not in line.lower():
                return self._prose(line[:literal.start()]) + line[literal.start():], end
        if language == 'Markdown' and '@' in line:
            token = line.strip()
            if re.fullmatch(r'@ANON_USER_[1-9]\d*\{\}', token):
                return line, ''
            if _DOC_OPEN.fullmatch(token):
                directives.append(token)
            elif _DOC_SINGLE.fullmatch(token):
                return line, ''
            elif token == '@end' and directives:
                directives.pop()
            elif token == '@end' or _DOC_DIRECTIVE.fullmatch(token):
                # Preserve unrecognized syntax for review, including isolated diff fragments.
                self.review_required = True
            else:
                return self._prose(line, participants, language, comment=comment_gutter), ''
            return line, ''
        return self._prose(line, participants, language, comment=comment_gutter), ''

    def document(self, text, *, language=None, participants=None, _comment_gutter=False):
        text = self._contact_attribution(text)
        man_authors = False
        man_lines = text.split('\n')
        for index, line in enumerate(man_lines):
            if re.match(r'^\.SH\s+', line):
                man_authors = bool(re.fullmatch(r'\.SH\s+"?AUTHORS?"?\s*', line, re.I))
            elif man_authors and not _COPYRIGHT_LINE.search(line):
                match = re.fullmatch(r'(?P<name>[^<>\n]+?)(?P<mail>[ \t]+<[^<>\n]*>)[ \t]*', line)
                if match and _is_person_name(match['name'].strip()):
                    man_lines[index] = self.author(match['name'].strip()) + match['mail']
                elif _is_person_name(line.strip()):
                    man_lines[index] = self.author(line.strip())
        text = '\n'.join(man_lines)
        if participants:
            # Discussion logs may be indented or fenced. Resolve paths before
            # skipping literal code, using the same aliases as the review bylines.
            chunks, pos = [], 0
            for match in home_paths(text):
                if match['login'].lower() in participants:
                    chunks.extend((text[pos:match.start('login')], self.author(match['login'])))
                    pos = match.end('login')
            if pos:
                text = ''.join(chunks) + text[pos:]
        text = self.author_metadata(self.social_links(text))
        if '@' not in text and participants is None and 'github.com/' not in text.lower() and not _NAME_HINT.search(text):
            return self._html_author_links(text) if language == 'HTML' else text
        # Some projects store reStructuredText as .txt. A tilde underline
        # matching a section title is not an unclosed Markdown code fence.
        if (language == 'Text' and re.search(r'(?m)^\.\. [\w-]+::', text)
                and any(len(title) == len(rule) and any(c.isalpha() for c in title)
                        for title, rule in re.findall(r'(?m)^(\S[^\n]*)\n(~{5,})$', text))):
            language = 'reStructuredText'
        lines, block, directives, block_start = text.split('\n'), '', [], None
        # Sphinx .txt examples can be indented by just two spaces. A
        # decorator must lead directly to a definition at the same indent.
        syntax_lines = set()
        if language == 'Markdown':
            syntax_participants = self.participants | set(participants or ())
            # Prove closure in one pass. Only independent pragma lines are
            # syntax; all other comment text still receives identity checks.
            comment_start, pragma_lines = None, []
            for i, line in enumerate(lines):
                if re.fullmatch(r'[ \t]*<!--[ \t]*', line):
                    comment_start, pragma_lines = (i, []) if comment_start is None else (None, [])
                elif comment_start is not None:
                    if '<!--' in line:
                        comment_start, pragma_lines = None, []
                    elif '-->' in line:
                        syntax_lines.update(pragma_lines)
                        comment_start, pragma_lines = None, []
                    else:
                        pragma = _TOOL_PRAGMA_LINE.fullmatch(line)
                        if pragma and pragma[1].lower() not in syntax_participants:
                            pragma_lines.append(i)
            for i in range(len(lines) - 2):
                binding = re.fullmatch(r'([ \t]*[-*][ \t]+)`v-([A-Za-z_]\w*)`[ \t]*', lines[i])
                if (binding and binding[2].lower() not in syntax_participants
                        and re.search(r'(?i)\bVue(?:-specific)?\b[^\n]*(?:syntax|attributes?|bindings?)',
                                      '\n'.join(lines[max(0, i-8):i]))
                        and lines[i+1].rstrip() == binding[1] + '`:' + binding[2] + '`'
                        and lines[i+2].rstrip() == binding[1] + '`@' + binding[2] + '`'):
                    # The same attribute in directive, binding and event forms
                    # proves Vue syntax without treating a lone name as code.
                    syntax_lines.add(i + 2)
        if language == 'Text' and '@' in text and re.search(
                r'(?m)^\.\. [\w-]+::|:(?:ref|mod|func|class|meth|doc):`[^`\n]+`', text):
            indent = None
            for i in range(len(lines) - 1, -1, -1):
                line = lines[i]
                if (line.startswith('~~~~~') and i and len(lines[i-1]) == len(line)
                        and not line.strip('~') and any(ch.isalpha() for ch in lines[i-1])):
                    syntax_lines.add(i)
                if (indent and line.startswith(indent + '@')
                        and re.fullmatch(r'@[A-Za-z_]\w*(?:\.\w+)*[ \t]*', line[len(indent):])
                        and line.strip()[1:].lower() not in self.participants):
                    syntax_lines.add(i)
                    continue
                definition = re.match(r'^([ \t]+)(?:(?:async +)?def +\w+\s*\(|class +\w+\s*[:(])', line)
                indent = definition[1] if definition else None
        roster, fence_lang = False, ''
        for i, line in enumerate(lines):
            if not block and i in syntax_lines:
                continue
            if not block and re.match(r'^#{1,6}[ \t]+', line):
                roster = bool(re.search(r'(?i)\b(?:authors?|contributors?|acknowledg(?:e)?ments?|credits?|sponsors?)\b|致谢|贡献者|作者', line))
            if roster and not block and not re.match(r'^#{1,6}[ \t]+', line):
                line = self._roster_line(line)
            previous_block = block
            lines[i], block = self._line(
                line, block, participants, language, directives,
                comment_gutter=_comment_gutter, fence_lang=fence_lang,
            )
            if block and not previous_block:
                block_start = i + 1
                parts = line[len(block):].strip().split(None, 1) if block.startswith(('`', '~')) else []
                fence_lang = parts[0].strip('`~').lower() if parts else ''
            elif not block:
                fence_lang = ''
                if _comment_gutter and previous_block.startswith(('`', '~')) and block_start < i:
                    body = '\n'.join(lines[block_start:i])
                    lines[block_start:i] = self._fenced_comment(body).split('\n')
                block_start = None
        unclosed = '\n'.join(lines[block_start:]) if (block and block_start is not None) else ''
        # A hunk may begin an inline code span at the apparent fence boundary.
        # A complete CSS layer reference is still syntax; unknown inline accounts
        # and the rest of the unclosed example retain review.
        unclosed_probe = (re.sub(r'`@layer[ \t]+[A-Za-z_][\w.-]*`', '', unclosed)
                          if 'layer' not in self.participants else unclosed)
        if directives or (block and any(not _ANON_LOGIN.fullmatch(m[1])
                                        for m in _HANDLE.finditer(unclosed_probe))):
            self.review_required = True
        result = '\n'.join(lines)
        return self._html_author_links(result) if language == 'HTML' else result

    def patch(self, path, diff):
        # A complete hunk can reconstruct a manifest on each diff side. Keep
        # the side boundaries, and never interpret functional fixture fields as
        # confirmed project metadata.
        if PurePosixPath(path).name in ('package.json', 'Cargo.toml', 'pyproject.toml'):
            lines = diff.split('\n')
            values = {}
            for side in ('-', '+'):
                indices = [i for i, line in enumerate(lines) if line[:1] in (side, ' ')
                           and not line.startswith(('---', '+++'))]
                body = '\n'.join(lines[i][1:] for i in indices)
                if _manifest_author_spans(body, path):
                    washed = self.author_metadata(body, path=path, code=path not in self.author_manifests)
                    for i, value in zip(indices, washed.split('\n')):
                        values.setdefault(i, set()).add(value)
            for i, variants in values.items():
                if len(variants) == 1:
                    lines[i] = lines[i][0] + variants.pop()
                else:
                    self.review_required = True
            # Hunk fragments can begin in the middle of an author array.
            # Reuse only identity values actually seen in this fixed manifest.
            known = (self.author_manifests.get(path) or (None, ()))[1]
            replacements = {value: json.loads(self.author_metadata(json.dumps({'author': value})))['author']
                            for value in known}
            depths = {'-': 0, '+': 0}
            for i, line in enumerate(lines):
                if line.startswith('@@'):
                    depths = {'-': 0, '+': 0}
                if not line or line[0] not in '+- ' or line.startswith(('+++', '---')):
                    continue
                body = line[1:]
                field = re.match(r'''\s*["']?([A-Za-z_]+)["']?\s*[:=]''', body)
                key = field[1] if field else None
                direct = key in ('author', 'authors', 'contributors', 'maintainers')
                sides = ('-', '+') if line[0] == ' ' else (line[0],)
                attribution = direct or (all(depths[side] > 0 for side in sides) and key in (None, 'name', 'url'))
                structure = re.sub(r'''"(?:\\.|[^"\\])*"|'[^']*' ''', '', body, flags=re.X)
                for side in sides:
                    if direct or depths[side]:
                        depths[side] = max(0, depths[side] + structure.count('[') + structure.count('{')
                                           - structure.count(']') - structure.count('}'))
                if key == 'author':
                    body = self.author_metadata(body, path=path)
                def replace_literal(match):
                    try:
                        value = (json.loads(match[0]) if match[0][0] == '"'
                                 else tomllib.loads('value = ' + match[0])['value'])
                    except ValueError:
                        return match[0]
                    masked = replacements.get(value, value)
                    if masked == value:
                        return match[0]
                    if not attribution:
                        # A partial hunk can put the same name in an unrelated
                        # business field. Preserve its bytes and require review.
                        self.review_required = True
                        return match[0]
                    return "'" + masked + "'" if match[0][0] == "'" else json.dumps(masked, ensure_ascii=False)
                lines[i] = line[0] + re.sub(r'''"(?:\\.|[^"\\])*"|'[^']*' ''', replace_literal, body, flags=re.X)
            diff = '\n'.join(lines)
        diff = self.social_links(diff, code=language_for(path) not in DOCUMENTS)
        if ('@' not in diff.replace('@@', '') and 'github.com/' not in diff.lower()
                and not _ASSIGNEE.search(diff) and not _NAME_HINT.search(diff)):
            return diff
        language = language_for(path)
        lines, blocks = diff.split('\n'), {'-':'', '+':''}
        directives = {'-':[], '+':[]}
        for i, value in enumerate(lines):
            if value.startswith('@@'):
                blocks = {'-':'', '+':''}
                directives = {'-':[], '+':[]}
                continue
            if not value or value[0] not in '+- ' or value.startswith(('+++ ', '--- ')):
                continue
            prefix, line = value[0], value[1:]
            template_context = True
            if language in _PATCH_LITERAL_TOKENS:
                # Keep old/new comment and text-block state separate. Continue
                # the normal anonymization path even when templates are disabled.
                opaque = False
                for side in (('-', '+') if prefix == ' ' else (prefix,)):
                    blocks[side], inside = _patch_literal_context(line, blocks[side], language)
                    opaque = opaque or inside
                template_context = not opaque
                if (language == 'XML' and opaque and any(
                        m[1] not in self.xml_tokens or m[1].lower() in self.participants
                        for m in _XML_TEMPLATE_TOKEN.finditer(line))):
                    self.review_required = True
            if language in DOCUMENTS:
                # Old and new versions can enter and leave fenced blocks separately.
                sides = ('-', '+') if prefix == ' ' else (prefix,)
                values = []
                for side in sides:
                    masked, blocks[side] = self._line(line, blocks[side], language=language,
                                                     directives=directives[side])
                    values.append(masked)
                if len(set(values)) > 1:
                    self.review_required = True
                else:
                    lines[i] = prefix + values[0]
            elif re.match(r'^\s*(?:#|//|/\*|\* |-- |<!--)', line):
                lines[i] = prefix + self._comment(line)
            elif _HANDLE.search(line):
                if (language in {'JavaScript', 'TypeScript'}
                        and not _NAME_HINT.search(line)
                        and not any(name.lower() in self.participants for name in _HANDLE.findall(line))):
                    # An input fixture must be paired with an exact assertion in
                    # the same test source; arbitrary account strings stay unknown.
                    remainder = line
                    if re.search(r'(?:^|/)(?:[^/]*\.)?(?:test|spec)\.[cm]?[jt]sx?$', path):
                        for value in self.input_fixtures:
                            if re.fullmatch(r'\s*(?:\w+\.type\(' + re.escape(value) + r'\)'
                                            r'|expect\([^\n]+\)\.toBe\(' + re.escape(value)
                                            + r'\))\s*;?\s*', line):
                                remainder = line.replace(value, '""')
                                break
                        if remainder != line and not _HANDLE.search(remainder):
                            continue
                    # Complete CSS at-rule literals, including template expressions.
                    # Every other @ on the line is still checked independently.
                    for literal in re.finditer(r'''(`[^`\n]*`|"(?:\\.|[^"\\\n])*"|'(?:\\.|[^'\\\n])*')''', line):
                        css = literal[0][1:-1]
                        if (re.fullmatch(r'\s*@(?:' + _CSS_AT_NAMES + r')\b[^@;{}]*\{[^@]*\}\s*', css)
                                and css.count('{') == css.count('}')
                                and len(_HANDLE.findall(line)) == 1):
                            break
                    else:
                        literal = None
                    if literal is not None:
                        continue
                if path.endswith('.capnp'):
                    # Cap'n Proto ordinals are wire-format identifiers, not
                    # social accounts. Parse the declaration, then inspect a
                    # possible trailing comment independently.
                    declaration, marker, comment = line.partition('#')
                    if re.fullmatch(r'[ \t]*(?:[A-Za-z_]\w*[ \t]+@\d+'
                                    r'(?:[ \t]*:[ \t]*[^@;#]+)?|@0x[0-9a-fA-F]+)'
                                    r'[ \t]*;[ \t]*', declaration):
                        if marker:
                            lines[i] = prefix + declaration + marker + self._comment(comment)
                        continue
                if (language in {'Java', 'Kotlin'} and template_context
                        and (annotation := re.fullmatch(r'[ \t]*@([A-Za-z_]\w*)[ \t]*\([ \t]*', line))
                        and annotation[1].lower() in _ANNOTATIONS
                        and annotation[1].lower() not in self.participants):
                    continue
                if language == 'Python' and set(_HANDLE.findall(line)) == {'font-face'}:
                    # A complete SVG literal can contain real CSS at-rules.
                    # Count only those tokens, so accounts elsewhere on this
                    # same line or inside the SVG still require review.
                    _, regions, error = context_scan(line, language)
                    rules = 0
                    for region in regions if not error else ():
                        if region['kind'] != 'string':
                            continue
                        try:
                            svg = ast.literal_eval(line[region['start_offset']:region['end_offset']])
                        except (ValueError, SyntaxError):
                            continue
                        if not isinstance(svg, str) or not re.fullmatch(r'\s*<svg\b[^>]*>.*</svg>\s*', svg, re.S):
                            continue
                        for style in re.findall(r'<style\b[^>]*>(.*?)</style\s*>', svg, re.S):
                            css, _, css_error = context_scan(style, 'CSS')
                            if not css_error:
                                rules += len(re.findall(r'(?:^|})\s*(@font-face)\s*\{', css, re.M))
                    if rules == len(_HANDLE.findall(line)):
                        continue
                # A diff hunk may end before a Python decorator's closing parenthesis.
                # Match only the opening line and keep scanning subsequent arguments.
                if (language == 'Python' and (dec_open := _PY_DECORATOR_OPEN.fullmatch(line))
                        and dec_open[1].lower() not in self.participants):
                    continue
                if language == 'Python':
                    # A bare @name( at a hunk boundary is still ambiguous.
                    # Require a keyword argument on the same side of this diff.
                    call = _PY_SIMPLE_CALL.fullmatch(line)
                    following = lines[i+1] if i+1 < len(lines) else ''
                    decorator = _PY_TYPED_DECORATOR.fullmatch(line)
                    if decorator:
                        dec_name = re.match(r'[ \t]*@([^\W\d]\w*)', line)
                        is_builtin = (dec_name and dec_name[1] in _PY_BUILTIN_DECORATORS
                                      and dec_name[1].lower() not in self.participants)
                        # A type directive can hide the end of a hunk. Do not
                        # let the general annotation check discard that context.
                        if not is_builtin and not (following and following[0] in (' ', prefix)
                                and re.match(re.escape(decorator[1]) + r'(?:(?:async +)?def|class) +[^\W\d]\w*\b',
                                             following[1:])):
                            self.review_required = True
                        continue
                    if (not _NAME_HINT.search(line)
                            and _PY_RST_DECORATOR.fullmatch(line)
                            and not any(name.lower() in self.participants for name in _HANDLE.findall(line))):
                        continue
                    if (call and call[1].lower() not in self.participants
                            and following and following[0] in (' ', prefix)
                            and re.match(r'^[ \t]+[^\W\d]\w*[ \t]*=(?!=)', following[1:])):
                        continue
                    message = _PY_API_MESSAGE.fullmatch(line)
                    if message and message[2].lower() not in self.participants:
                        continue
                if path.endswith('.grammar') and _GRAMMAR_DECL.fullmatch(line):
                    continue
                if path.endswith('_test.go') and _SERIES_TIMES.fullmatch(line):
                    continue
                if path.endswith('.bats') and _BATS_TEST.fullmatch(line):
                    continue
                if (language == 'CSS' or path.endswith(('.ts', '.tsx'))) and _CSS_RULE.fullmatch(line):
                    continue
                if (path.endswith('.rs') and not _NAME_HINT.search(line)
                        and _INSTA_SNAPSHOT.fullmatch(line)):
                    continue
                if ((language == 'Makefile' or
                        (language is None and PurePosixPath(path).name.lower().startswith('makefile.')))
                        and not _NAME_HINT.search(line)):
                    if _MAKE_LOOP.fullmatch(line):
                        continue
                    if (mk := _MAKE_SILENT.fullmatch(line)):
                        cmd_base = PurePosixPath(mk[1]).name.lower()
                        if cmd_base not in self.participants:
                            continue
                if ((language == 'Batchfile' or path.lower().endswith(('.bat', '.cmd')))
                        and not _NAME_HINT.search(line)
                        and (bat := _BAT_SILENT.fullmatch(line))
                        and bat[1].lower() not in self.participants):
                    continue
                if (language in {'JavaScript', 'TypeScript'}
                        and 'license' not in self.participants
                        and not _NAME_HINT.search(line)
                        and _STANDALONE_LICENSE_TAG.fullmatch(line)):
                    continue
                if ((path.endswith(('.mlir', '.ll', '.td'))
                     or language in {'Python', 'C', 'C++', 'Rust', 'CUDA'})
                        and not _NAME_HINT.search(line)
                        and (ir_sym := _IR_SYMBOL_LINE.fullmatch(line))):
                    sym_name = ir_sym[1] or ir_sym[2]
                    if sym_name.split('.')[0].lower() not in self.participants:
                        continue
                if _code_line_handles_benign(line, language, self.participants,
                                             template_context=template_context,
                                             annotation_types=self.annotation_types,
                                             annotation_wildcards=self.annotation_wildcards,
                                             xml_tokens=self.xml_tokens):
                    continue
                # An isolated patch may lack the context to classify a source string.
                self.review_required = True
        return '\n'.join(lines)
