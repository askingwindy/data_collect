"""Conservative raw-code processing. Pending semantic reviews are never marked passed."""
import re
import bisect
import io
import tokenize
from collections import Counter

from tokenizers import Tokenizer


class CounterTokens:
    def __init__(self, path):
        self.tokenizer = Tokenizer.from_file(str(path))
        self.tokenizer.no_truncation()
        self.tokenizer.no_padding()

    def count(self, text):
        return len(self.tokenizer.encode(text, add_special_tokens=False).ids)


def length_status(count):
    if count < 32000:
        return 'rejected'
    return 'pending_review'


EMAIL = re.compile(
    r'(?<![\w.+-])(?:[\w.%+-]|\\(?:x[\da-fA-F]{2}|u[\da-fA-F]{4}|U[\da-fA-F]{8}))+(?:\[bot\])?'
    r'@[\w.-]+\.[^\W\d_]{2,}(?![\w-]|\.\w)'
)
# Require contact context. A bare foo_at_bar_dot_baz can be a source identifier.
CONTACT = re.compile(
    r'(?P<label>(?<!\w)\(|\b(?:contact|e-?mail):[ \t]*)'
    r'(?P<user>[a-z0-9._%+-]+?)_at_(?P<domain>[a-z0-9.-]+(?:_dot_[a-z0-9-]+)*)'
    r'_dot_(?P<tld>[a-z]{2,})(?![\w-])', re.I | re.ASCII
)
SPACED_CONTACT = re.compile(
    r'(?P<label>(?:(?P<bracket><)|\be-?mail:)[ \t]*)(?P<user>[a-z0-9._%+-]+)[ \t]+at[ \t]+'
    r'(?P<domain>[a-z0-9.-]+(?:[ \t]+dot[ \t]+[a-z0-9-]+)*)'
    r'[ \t]+dot[ \t]+(?P<tld>[a-z]{2,})(?(bracket)(?=[ \t]*>)|(?![\w-]))', re.I | re.ASCII
)
# A literal dot is common in addresses quoted from mailing-list archives.
# Require enclosing brackets or an attributed archive quote, since phrases
# such as "documentation at example.org" are ordinary references.
DOTTED_CONTACT = re.compile(
    r'(?P<label>(?P<angle><)[ \t]*|(?P<paren>\()[ \t]*|^[^\n]*?/pipermail/[^\n]*\n[^\n]*?\b)'
    r'(?P<user>[a-z0-9._%+-]+)(?:[ \t]+at[ \t]+|@(?=[a-z0-9.-]+[ \t]+dot[ \t]+))'
    r'(?P<domain>[a-z0-9.-]+(?:[ \t]+dot[ \t]+[a-z0-9-]+)*)'
    r'\.(?P<tld>[a-z]{2,})(?![\w.-])(?(angle)(?=[ \t]*>))(?(paren)(?=[ \t]*\)))',
    re.I | re.ASCII | re.M
)
# The archive branch cannot match without its literal path marker.
DOTTED_LOCAL_CONTACT = re.compile(
    DOTTED_CONTACT.pattern.replace(r'|^[^\n]*?/pipermail/[^\n]*\n[^\n]*?\b', ''),
    DOTTED_CONTACT.flags,
)
UNICODE_EXAMPLE = re.compile(r"""\bU\+FFFD[ \t]+(['"])\ufffd\1""", re.I)
DECODE_EXPECTATION = re.compile(r'\[errors\.UndecodableBytesDefect\](?:\s*\*\s*(\d+))?,')


def _rust_utf8_expectation(lines, i):
    # A single high byte immediately before the closing quote cannot complete UTF-8.
    expected = re.fullmatch(r'assert_eq!\(\w+(?:\.\w+\(\))?\["(\w+)"\],\s*"([^"\\\ufffd]+)\ufffd"\.into\(\)\);',
                            lines[i].strip())
    if not expected or not expected[2].isascii():
        return False
    for j in range(i - 1, max(0, i - 21), -1):
        if lines[j].strip() == '}':
            return False
        if not re.match(r'(?:async )?fn ', lines[j].strip()):
            continue
        if (not re.fullmatch(r'#\[(?:\w+::)?test\]', lines[j-1].strip())
                or not re.fullmatch(r'(?:async )?fn \w*(?:non|invalid)_utf8\w*\(\) \{', lines[j].strip())):
            return False
        field = re.escape(r'\"' + expected[1] + r'\":') + r'\s*' + re.escape(r'\"' + expected[2])
        return any(re.fullmatch(r'let \w+ = b"(?:[^"\\]|\\.)*";', line.strip())
                   and re.search(field + r'\\x[89a-fA-F][0-9a-fA-F]\\"', line)
                   for line in lines[j+1:i])
    return False


def _scrub_documentation(lines, i):
    # Pair the documented Unicode default with a matching example in the same C comment.
    start = i - 2 if '.scrub' in lines[i] else i
    if start < 0 or start + 2 >= len(lines):
        return False
    default, gap, example = (line.strip() for line in lines[start:start+3])
    if (not re.fullmatch(r"""\*\s+\(by default, <tt>"\ufffd"</tt> for a Unicode encoding, <tt>'\?'</tt> otherwise\):""", default)
            or gap != '*'):
        return False
    context = '\n'.join(lines[max(0, start-12):start]).rpartition('/*')
    if (not context[1] or not re.match(r'\s*\*\s+call-seq:\s*\*\s+scrub\(', context[2])
            or '*/' in context[2] or 'invalid byte sequence' not in context[2]
            or not any(line.strip() == '*/' for line in lines[start+3:start+25])):
        return False
    # Each isolated continuation byte yields exactly one replacement. Match the entire output.
    match = re.fullmatch(r'\*\s+"(\w+(?:\\x[89aAbB][0-9a-fA-F])+\w+)"\.scrub\s+# => "([^"]+)"', example)
    return bool(match and match[1].isascii() and re.sub(r'\\x..', '\ufffd', match[1]) == match[2])


def unexplained_replacement(text, language=None):
    # Count only unexplained characters. The source and its byte offsets stay intact.
    if '\ufffd' not in text:
        return False
    lines = text.split('\n')
    for i, line in enumerate(lines):
        if '\ufffd' not in line:
            continue
        if language == 'Rust' and _rust_utf8_expectation(lines, i):
            continue
        if language == 'C' and _scrub_documentation(lines, i):
            continue
        line = UNICODE_EXAMPLE.sub('', line)
        if '\ufffd' not in line:
            continue
        # An email parser test can deliberately show the expected decoded value
        # after the expected error count and the same escaped Unicode values.
        defect = DECODE_EXPECTATION.fullmatch(lines[i - 1].strip()) if i else None
        value = line.strip()
        if (not defect or value[0] not in "\"'" or not value.endswith(value[0] + ',')
                or line.count('\ufffd') != int(defect[1] or '1')
                or sum(s.lower().count(r'\ufffd') for s in lines[max(0, i-6):i-1]) < line.count('\ufffd')):
            return True
    return False


def has_email(value):
    lowered = value.lower()
    return any(active.search(value) for pattern in (EMAIL, CONTACT, SPACED_CONTACT, DOTTED_CONTACT)
               if (active := _contact_pattern(pattern, value, lowered)) is not None)


# Context is required for number-like privacy candidates; ordinary code constants stay intact.
LABELLED = re.compile(
    r"""(?i)(?P<label>(?<![\w])(?:phone|mobile|telephone|id_card|bank_card|联系(?:电话|手机)|手机(?:号码?)?|电话(?:号码?)?|身份证号?|银行卡号?)[ \t]*['"]?[ \t]*[:=：][ \t]*(?P<quote>['"]?))"""
    r"""(?P<value>\+?[0-9][0-9 ()-]{4,35}[0-9X])(?![\w-])"""
)
SOCIAL_LITERAL = re.compile(
    r"""(?i)(?P<label>(?<![\w])(?:social_account|wechat|weixin|qq|微信号?|QQ号|社交账号)[ \t]*['"]?[ \t]*[:=：][ \t]*(?P<quote>['"]?))"""
    r"""(?P<value>@?[\w.-]{3,40})(?![\w@.-])"""
)


def _decoded_view(value):
    """Decode percent escapes with sparse conversion offsets, without copying ordinary positions."""
    if '%' not in value:
        return value, []
    matches = list(re.finditer(r'(?:%[0-9a-fA-F]{2})+', value))
    if not matches:
        return value, []
    pieces, segments, position, size = [], [], 0, 0
    for match in matches:
        prefix = value[position:match.start()]
        pieces.append(prefix)
        size += len(prefix)
        encoded = match.group()
        try:
            decoded = bytes.fromhex(encoded.replace('%', '')).decode('utf-8')
        except UnicodeError:
            decoded = encoded
        pieces.append(decoded)
        boundaries = [match.start()]
        if decoded == encoded:
            boundaries = None
        else:
            for char in decoded:
                boundaries.append(boundaries[-1] + len(char.encode('utf-8')) * 3)
        segments.append((size, size + len(decoded), match.start(), match.end(), boundaries))
        size += len(decoded)
        position = match.end()
    pieces.append(value[position:])
    return ''.join(pieces), segments


def _original_offset(position, segments):
    delta = 0
    for a, b, start, end, boundaries in segments:
        if position < a:
            break
        if position <= b:
            return boundaries[position - a] if boundaries is not None else start + position - a
        delta = end - b
    return position + delta


def _contact_pattern(pattern, value, lowered):
    if pattern is EMAIL and '@' not in value:
        return None
    if pattern is CONTACT and not ('_at_' in lowered and '_dot_' in lowered):
        return None
    if pattern is SPACED_CONTACT and ('dot' not in lowered or not (' ' in value or '\t' in value)):
        return None
    if pattern is DOTTED_CONTACT:
        if '.' not in value or not ('at' in lowered or ('@' in value and 'dot' in lowered)):
            return None
        if '/pipermail/' not in lowered:
            return DOTTED_LOCAL_CONTACT if '<' in value or '(' in value else None
    if pattern in (LABELLED, SOCIAL_LITERAL) and not any(mark in value for mark in ':=：'):
        return None
    return pattern


_PACKAGE_PATCH = re.compile(r'[\w.-]+@\d+\.\d+\.\d+\.patch')
_SNAPSHOT_ID = re.compile(r'\w+__\w+@[\w-]+(?:\.yaml)?\.snap')
_TASK_TITLE = re.compile(r'Replace-@[a-z0-9]+(?:-[a-z0-9]+){2,}-with-[a-zA-Z0-9-]+\.md')
_ICON_SCALE = re.compile(r'[\w.-]+@[23]x\.png')


def _artifact_path(value, match):
    """Recognize complete technical filenames, including in decoded blob links."""
    start, end = match.span()
    if end < len(value) and value[end] not in '\r\n\t "\')]>,':
        return False
    name = match[0]
    if name.endswith('.png'):
        return value.endswith('.appiconset/', 0, start) and _ICON_SCALE.fullmatch(name) is not None
    for directory, pattern in (('snapshots/', _SNAPSHOT_ID), ('patches/', _PACKAGE_PATCH)):
        if value.endswith(directory, 0, start):
            pos = start - len(directory)
            return (pos == 0 or value[pos-1] in '/ "\n\t') and pattern.fullmatch(name) is not None
    if name.startswith('Replace-@') and _TASK_TITLE.fullmatch(name):
        # A task title describing replacement of a scoped package in a Markdown filename.
        return bool(re.search(r'(?:^|/)tasks/[a-zA-Z]+-\d+ - $', value[max(0, start-96):start]))
    return False


def _pii_spans(value):
    decoded, original = _decoded_view(value)
    found = []
    lowered = decoded.lower()
    for pattern, category in ((LABELLED, 'labelled_identifier'), (SOCIAL_LITERAL, 'labelled_identifier'),
                              (CONTACT, 'email'), (SPACED_CONTACT, 'email'), (DOTTED_CONTACT, 'email'),
                              (EMAIL, 'email')):
        if pattern is EMAIL:
            # Recognizable original addresses take precedence over decoded suffixes.
            # Consume connected @ components so one pass cannot leave another address.
            for raw_match in (EMAIL.finditer(value) if '@' in value else ()):
                if _artifact_path(value, raw_match):
                    continue
                left, right = raw_match.span()
                while right < len(value) and value[right] == '@':
                    right += 1
                    while right < len(value) and re.match(r'[A-Za-z0-9._%+@-]', value[right]):
                        right += 1
                    break
                if not any(left < y and right > x for x, y, *_ in found):
                    found.append((left, right, 'email', value[left:right], '%' in value[left:right]))
            if decoded == value:
                continue
        active = _contact_pattern(pattern, decoded, lowered)
        if active is None:
            continue
        for match in active.finditer(decoded):
            if pattern is EMAIL and _artifact_path(decoded, match):
                continue
            if 'value' in match.groupdict():
                a, b = match.span('value')
                identity = match['value']
            elif 'user' in match.groupdict():
                a, b = match.start('user'), match.end('tld')
                domain = re.sub(r'_dot_|[ \t]+dot[ \t]+', '.', match['domain'], flags=re.I)
                identity = f"{match['user']}@{domain}.{match['tld']}"
            else:
                a, b = match.span()
                while b < len(decoded) and decoded[b] == '@':
                    b += 1
                    while b < len(decoded) and re.match(r'[A-Za-z0-9._%+@-]', decoded[b]):
                        b += 1
                    break
                identity = decoded[a:b]
            if re.fullmatch(r'ANON_(?:EMAIL|LABELLED_IDENTIFIER)_[1-9][0-9]*', identity) or not identity:
                continue
            if category == 'labelled_identifier' and not match['quote']:
                label = match['label']
                tail = decoded[b:].lstrip(' \t')
                url_query = bool(re.search(r'https?://[^\s<>"\x27]*[?&][^\s<>"\x27]*$', decoded[:match.start()]))
                # Unquoted assignment expressions are code, not declared contacts.
                if '=' in label and (re.search(r'[-+*/()]', identity.lstrip('+')) or tail.startswith(('+', '-', '*', '/', '('))):
                    continue
                if pattern is SOCIAL_LITERAL and '=' in label and not url_query and not (identity.startswith('@') or identity.isdigit()):
                    continue
            left, right = _original_offset(a, original), _original_offset(b, original)
            if any(left < y and right > x for x, y, *_ in found):
                continue
            encoded = '%' in value[left:right]
            found.append((left, right, category, identity, encoded))
    return found


def find_pii_candidates(value):
    """Recognized categories only; labelled numbers need contact context, never bare constants."""
    if not isinstance(value, str):
        return set()
    return {('encoded_' if encoded else '') + category
            for _, _, category, _, encoded in _pii_spans(value)}


def clean(raw, language=None):
    text = raw.decode('utf-8-sig', errors='strict').replace('\r\n', '\n').replace('\r', '\n')
    if not text.strip() or '\x00' in text or unexplained_replacement(text, language):
        raise ValueError('Empty, binary or replacement-character text')
    if text.lstrip().lower().startswith(('<!doctype html', '<html', 'version https://git-lfs.github.com/spec/')):
        raise ValueError('HTML or Git LFS pointer, not the native raw file')
    return anonymize(text, language)


def anonymize(text, language=None, *, aliases=None, plain_prose=False):
    """Mask already-normalized text. A caller may share the alias map across one sample."""
    replacements = {} if aliases is None else aliases
    events = []
    counts = Counter(category for category, _ in replacements)
    matches = _pii_spans(text)
    masked, regions, error = context_scan(text, language) if matches and not plain_prose else ('', [], None)
    starts = offsets(text)
    supported = language in {'Python', 'C', 'C++', 'Java', 'JavaScript', 'TypeScript', 'Go', 'Rust', 'Scala', 'C#', 'Diff', 'JSON'}
    pieces, previous, semantic = [], 0, False
    # Preserve the historical category/pattern priority for stable aliases.
    for _, _, category, identity, _ in matches:
        key = (category, identity)
        if key not in replacements:
            counts[category] += 1
            replacements[key] = f'ANON_{category.upper()}_{counts[category]}'
    for a, b, category, identity, encoded in sorted(matches):
        key = (category, identity)
        context = next((r['kind'] for r in regions if r['start_offset'] <= a and r['end_offset'] >= b), 'code')
        if plain_prose:
            context = 'prose'
        elif language in ('Markdown', 'Text', 'reStructuredText'):
            if context != 'string' or not re.search(r'[=(,:]\s*["\x27]', text[text.rfind('\n', 0, a) + 1:a]):
                context = 'prose'
        elif error or not supported or (context == 'comment' and re.search(r'https?:$', text[max(0, a - 500):a].split('\n')[-1].split('//')[0])):
            context = 'uncertain'
        # Attribution is not interchangeable with a conversational contact.
        end = text.find('\n', b)
        line = text[text.rfind('\n', 0, a) + 1:end if end >= 0 else len(text)]
        if re.search(r'(?i)\bcopyright\b|SPDX-FileCopyrightText', line):
            context = 'uncertain'
        semantic = semantic or context == 'string'
        events.append(dict(line=line_at(starts, a), end_line=line_at(starts, b - 1), category=category,
                           context=context, percent_encoded=encoded))
        replacement = replacements[key]
        if context == 'code' and category == 'labelled_identifier' and identity.isdecimal():
            # Unquoted numeric fields must remain numbers in JSON and source code.
            replacement = replacement.rsplit('_', 1)[1]
        pieces.extend((text[previous:a], replacement))
        previous = b
    pieces.append(text[previous:])
    return ''.join(pieces), {'normalization': 'UTF-8, BOM removed, CRLF/CR to LF; indentation preserved',
                  'denoising': 'raw file: no navigation extraction; reject HTML/LFS/binary',
                  'anonymized_unique_values': dict(counts), 'anonymization_events': events,
                  'semantic_change_review_required': semantic,
                  'pending': ['unlabelled phone/identity/bank/social identifiers',
                              'code semantics and attribution after anonymization',
                              'prohibited content, depth, rights, dependencies, near duplicates']}


def same_text(left, right):
    return left == right


C_TOKENS = re.compile(r'(?P<comment>/\*[\s\S]*?\*/|//[^\n]*)|(?P<string>"(?:\\[\s\S]|[^"\\])*"|\'(?:\\[\s\S]|[^\'\\])*\'|`[^`]*`)')

# In these languages a bare apostrophe is not necessarily a quote. Match
# lifetimes/digit separators as code before the ordinary literal branches.
# An unclassified quote makes comment-only anonymization unsafe to assume.
C_STYLE_COMMON = r'|(?P<comment>/\*[\s\S]*?\*/|//[^\n]*)|(?P<string>"(?:\\[\s\S]|[^"\\])*"|\'(?:\\[^\n]|[^\'\\\n])+?\')|(?P<uncertain>[\'"])'
C_STYLE_APOSTROPHES = {
    'Rust': re.compile(
        r'(?P<raw>\b(?:br|cr|r)(?P<hashes>\#*)"[\s\S]*?"(?P=hashes))'
        r"|(?P<code>'(?:[^\W\d]\w*|_)(?![\w']))" + C_STYLE_COMMON
    ),
    'C++': re.compile(
        r'(?P<raw>\b(?:u8|u|U|L)?R"(?P<delimiter>[^\s()\\]{0,16})\([\s\S]*?\)(?P=delimiter)")'
        r"|(?P<code>\b(?:0[xX][0-9a-fA-F]+(?:'[0-9a-fA-F]+)+|[0-9]+(?:'[0-9]+)+))" + C_STYLE_COMMON
    ),
}

def offsets(text):
    return [0] + [m.end() for m in re.finditer("\n", text)]

def line_at(starts, position):
    return bisect.bisect_right(starts, position)

def context_scan(text, language):
    """Mask comments/strings, preserve every LF and code offset; never evaluate tokens."""
    starts = offsets(text)
    regions, pieces, previous = [], [], 0
    error = None
    if language == 'Python':
        tokens = []
        try:
            for token in tokenize.generate_tokens(io.StringIO(text).readline):
                if token.type in (tokenize.COMMENT, tokenize.STRING):
                    a = starts[token.start[0] - 1] + token.start[1]
                    b = starts[token.end[0] - 1] + token.end[1]
                    tokens.append((a, b, 'comment' if token.type == tokenize.COMMENT else 'string'))
        except (tokenize.TokenError, IndentationError, SyntaxError) as exc:
            error = type(exc).__name__
    else:
        scanner = C_STYLE_APOSTROPHES.get(language, C_TOKENS)
        tokens = []
        for match in scanner.finditer(text):
            kind = match.lastgroup
            if kind == 'code':
                continue
            if kind == 'uncertain':
                error = 'UnclassifiedQuote'
                break
            tokens.append((match.start(), match.end(), 'string' if kind == 'raw' else kind))
    for a, b, kind in tokens:
        pieces.extend((text[previous:a], re.sub(r'[^\n]', ' ', text[a:b])))
        region = dict(start=line_at(starts, a), end=line_at(starts, max(a, b - 1)), kind=kind,
                      start_offset=a, end_offset=b)
        if regions and kind == 'comment' and regions[-1]['kind'] == kind and region['start'] <= regions[-1]['end'] + 1 and not text[previous:a].strip():
            regions[-1]['end'] = max(regions[-1]['end'], region['end'])
            regions[-1]['end_offset'] = b
        else:
            regions.append(region)
        previous = b
    pieces.append(text[previous:])
    return ''.join(pieces), regions, error
