"""Conservative raw-code processing. Pending semantic reviews are never marked passed."""
import ast
import re
import bisect
import io
import json
import os
from pathlib import Path
from hashlib import sha256
import tokenize
from collections import Counter

try:
    import _tokenize
except ImportError:
    _tokenize = None


_QWEN_CHUNK_REGEX = (
    r"(?i:'s|'t|'re|'ve|'m|'ll|'d)|[^\r\n\p{L}\p{N}]?\p{L}+|\p{N}|"
    r" ?[^\s\p{L}\p{N}]+[\r\n]*|\s*[\r\n]+|\s+(?!\S)|\s+"
)


class CounterTokens:
    def __init__(self, path):
        from tokenizers import Tokenizer

        if os.getenv('DATACOLLECT_REFERENCE_PACK'):
            configured = Path(os.getenv('QWEN_TOKENIZER', ''))
            if not configured.is_file() or not configured.samefile(path):
                raise ValueError('Use the same local QWEN_TOKENIZER for checks and token counts')
        self.tokenizer = Tokenizer.from_file(str(path))
        self.tokenizer.no_truncation()
        self.tokenizer.no_padding()
        self._chunk_bytes = 262144
        self._chunk_safe = False
        try:
            spec = json.loads(Path(path).read_text(encoding='utf-8'))
            self._chunk_safe = qwen_chunk_safe(spec)
        except (OSError, ValueError, AttributeError, TypeError):
            self._chunk_safe = False

    def count(self, text):
        return count_encoded_tokens(self.tokenizer, text, chunk_safe=self._chunk_safe,
                                    chunk_chars=self._chunk_bytes)


def utf8_digest(text):
    """Return the complete UTF-8 SHA-256 and byte count using bounded encoding blocks."""
    digest, size = sha256(), 0
    for start in range(0, len(text), 1 << 20):
        block = text[start:start + (1 << 20)].encode('utf-8')
        digest.update(block)
        size += len(block)
    return digest.digest(), size


def _utf8_size(text, *, errors='strict'):
    """Measure the encoded body without allocating its complete byte copy."""
    return sum(len(text[start:start + (1 << 20)].encode('utf-8', errors))
               for start in range(0, len(text), 1 << 20))


def qwen_chunk_safe(spec):
    """Only this exact pre-tokenizer establishes the existing safe newline cuts."""
    pre = spec.get('pre_tokenizer') or {}
    parts = pre.get('pretokenizers') if pre.get('type') == 'Sequence' else None
    return (isinstance(parts, list) and len(parts) == 2
            and parts[0].get('type') == 'Split'
            and parts[0].get('behavior') == 'Isolated'
            and not parts[0].get('invert')
            and (parts[0].get('pattern') or {}).get('Regex') == _QWEN_CHUNK_REGEX
            and parts[1].get('type') == 'ByteLevel'
            and not any('\n' in (t.get('content') or '') for t in spec.get('added_tokens') or ()))


def _encoded_token_count(tokenizer, text):
    encoded = tokenizer.encode(text, add_special_tokens=False)
    try:
        return len(encoded)
    except TypeError:
        # Lightweight tokenizer stand-ins may expose only the public ids field.
        return len(encoded.ids)


def count_encoded_tokens(tokenizer, text, *, chunk_safe=False, chunk_chars=262144):
    """Count exact encoding lengths, sharing Qwen-safe cuts with independent verification."""
    if not chunk_safe or len(text) <= chunk_chars:
        return _encoded_token_count(tokenizer, text)
    pos, step, nlen, total = 0, chunk_chars, len(text), 0
    while pos < nlen:
        if pos + step >= nlen:
            total += _encoded_token_count(tokenizer, text[pos:])
            break
        cut = text.find('\n', pos + step)
        while cut != -1 and cut + 1 < nlen and text[cut + 1].isspace():
            cut = text.find('\n', cut + 1)
        if cut == -1 or cut + 1 >= nlen:
            total += _encoded_token_count(tokenizer, text[pos:])
            break
        total += _encoded_token_count(tokenizer, text[pos:cut + 1])
        pos = cut + 1
    return total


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
    r'(?P<label>(?:(?P<bracket><)|(?P<paren>\()|\be-?mail:)[ \t]*)'
    r'(?P<user>[a-z0-9._%+-]+(?:[ \t]+dot[ \t]+[a-z0-9._%+-]+)*)[ \t]+at[ \t]+'
    r'(?P<domain>[a-z0-9.-]+(?:[ \t]+dot[ \t]+[a-z0-9-]+)*)'
    r'[ \t]+dot[ \t]+(?P<tld>[a-z]{2,})(?![\w-])(?(bracket)(?=[ \t]*>))(?(paren)(?=[ \t]*\)))',
    re.I | re.ASCII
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


def _go_utf8_expectation(lines, i):
    """Recognize a literal invalid-byte test, or a comment beside its rune fix."""
    line = lines[i]
    if line.lstrip().startswith('//'):
        nearby = '\n'.join(lines[max(0, i-3):i+3])
        return bool(re.search(r'(?i)utf-?8|runes?|invalid', line)
                    and 'utf8.ValidString(' in nearby and '[]rune(' in nearby)
    expected = re.search(r'\bexpected:\s*("(?:[^"\\]|\\.)*")', line)
    if not expected:
        return False
    try:
        want = json.loads(expected[1])
    except ValueError:
        return False
    if re.search(r'\bstr:\s*string\(utf8\.RuneError\)', line):
        return want == '\ufffd'
    source = re.search(r'\bstr:\s*("(?:[^"\\]|\\.)*")\s*\[([^\]]*):([^\]]*)\]', line)
    offset = re.search(r'\boffset:\s*(-?\d+)\b', line)
    length = re.search(r'\blength:\s*(\d+|math\.MaxUint)\b', line)
    if not source or not offset or not length:
        return False
    def integer(expr, default):
        if not expr.strip():
            return default
        node = ast.parse(expr, mode='eval').body
        def read(term):
            if isinstance(term, ast.Constant) and type(term.value) is int and 0 <= term.value < 1000000:
                return term.value
            if isinstance(term, ast.BinOp) and isinstance(term.op, (ast.Add, ast.Mult)):
                a, b = read(term.left), read(term.right)
                return a + b if isinstance(term.op, ast.Add) else a * b
            raise ValueError('not a literal byte offset')
        return read(node)
    try:
        encoded = json.loads(source[1]).encode('utf-8')
        start, end = integer(source[2], 0), integer(source[3], len(encoded))
        decoded = encoded[start:end].decode('utf-8', errors='replace')
        start = int(offset[1])
        start = max(0, len(decoded) + start) if start < 0 else start
        end = len(decoded) if length[1] == 'math.MaxUint' else start + int(length[1])
        return '\ufffd' in decoded and decoded[start:end] == want
    except (ValueError, SyntaxError, TypeError, OverflowError, RecursionError):
        return False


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
        if language == 'Go' and _go_utf8_expectation(lines, i):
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


_PERCENT_RUN = re.compile(r'(?:%[0-9a-fA-F]{2})+')
_HAS_DIGIT = re.compile(r'\d')
_LABELLED_EN = ('phone', 'mobile', 'id_card', 'bank_card')
_LABELLED_CN = ('联系', '手机', '电话', '身份证', '银行卡')
_SOCIAL_EN = ('social_account', 'wechat', 'weixin', 'qq')
_SOCIAL_CN = ('微信', '社交账号')
_PII_CONTEXT_EN = (
    'card', 'visa', 'amex', 'american express', 'discover', 'unionpay', 'jcb',
    'credit', 'debit', 'pan', 'ccnum', 'cc_num', 'phone', 'mobile', 'tel',
    'contact', 'whatsapp',
)
_PII_CONTEXT_CN = ('账号', '卡号', '银行卡', '信用卡', '储蓄卡', '手机', '电话', '联系方式', '号码')


def _has_any_pii_context_word(decoded, lowered):
    if any(w in lowered for w in _PII_CONTEXT_EN):
        return True
    return not decoded.isascii() and any(w in decoded for w in _PII_CONTEXT_CN)


def _decoded_view(value):
    """Decode percent escapes with sparse conversion offsets, without copying ordinary positions."""
    if '%' not in value:
        return value, []
    matches = list(_PERCENT_RUN.finditer(value))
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
    if pattern is LABELLED:
        if (not any(mark in value for mark in ':=：')
                or not (any(w in lowered for w in _LABELLED_EN)
                        or (not value.isascii() and any(w in value for w in _LABELLED_CN)))):
            return None
        return pattern
    if pattern is SOCIAL_LITERAL:
        if (not any(mark in value for mark in ':=：')
                or not (any(w in lowered for w in _SOCIAL_EN)
                        or (not value.isascii() and any(w in value for w in _SOCIAL_CN)))):
            return None
        return pattern
    return pattern


_PACKAGE_PATCH = re.compile(r'[\w.-]+@\d+\.\d+\.\d+\.patch')
_SNAPSHOT_ID = re.compile(r'\w+__\w+@[\w-]+(?:\.yaml)?\.snap')
_TASK_TITLE = re.compile(r'Replace-@[a-z0-9]+(?:-[a-z0-9]+){2,}-with-[a-zA-Z0-9-]+\.md')
_ICON_SCALE = re.compile(r'[\w.-]+@[23]x\.png')


def technical_annotation_email(value, match):
    """A diff + followed by qualified Java annotations is not an email local part."""
    begin = value.rfind('\n', 0, match.start()) + 1
    end = value.find('\n', match.end())
    line = value[begin:end if end >= 0 else len(value)]
    return bool(re.fullmatch(
        r'[+ -]?[ \t]*@[a-z_][a-z0-9_]*(?:\.[a-z_][a-z0-9_]*)*\.[A-Z][A-Za-z0-9_]*'
        r'(?:[ \t]+@[a-z_][a-z0-9_]*(?:\.[a-z_][a-z0-9_]*)*\.[A-Z][A-Za-z0-9_]*)+[ \t]*', line))


def _artifact_path(value, match):
    """Recognize complete technical filenames, including in decoded blob links."""
    start, end = match.span()
    if end < len(value) and value[end] not in '\r\n\t "\')]>,':
        return False
    name = match[0]
    if name.endswith('.png'):
        return (start == 0 or value[start - 1] == '/') and _ICON_SCALE.fullmatch(name) is not None
    for directory, pattern in (('snapshots/', _SNAPSHOT_ID), ('patches/', _PACKAGE_PATCH)):
        if value.endswith(directory, 0, start):
            pos = start - len(directory)
            return (pos == 0 or value[pos-1] in '/ "\n\t') and pattern.fullmatch(name) is not None
    if name.startswith('Replace-@') and _TASK_TITLE.fullmatch(name):
        # A task title describing replacement of a scoped package in a Markdown filename.
        return bool(re.search(r'(?:^|/)tasks/[a-zA-Z]+-\d+ - $', value[max(0, start-96):start]))
    return False


_MASKED_EMAIL = re.compile(r'x+(?:[._+-]x+)*@x+(?:[.-]x+)*\.x{2,}')
_CN_PHONE = re.compile(r'(?<![0-9A-Za-z_])1[3-9]\d{9}(?![0-9A-Za-z_])')
_LOCAL_PHONE = re.compile(r'(?<![\w.])(?:\(\d{3}\)\s?|\d{3}[-.])\d{3}[-.]\d{4}(?![\w])')
_INTL_PHONE = re.compile(r'(?<![\w+])\+\d{1,3}[\s.\-]?(?:\(\d{1,4}\)[\s.\-]?)?\d{2,4}(?:[\s.\-]?\d{2,4}){1,3}(?!\w)')
_DIGSEQ = re.compile(r'(?<![0-9A-Za-z_.])\d{13,19}(?![0-9A-Za-z_])')
_CN_ID = re.compile(r'(?<![\dA-Za-z])\d{17}[\dXx](?![\dA-Za-z])')
_CN_ID_FAST = re.compile(r'\d{17}[\dXx]')
_CN_ID_EDGE = re.compile(r'[\dA-Za-z]')
_UUID_FAST = re.compile(r'\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}')
_PII_LINE_THRESHOLD = 4096
_CARD_IIN = re.compile(r'^(?:4|5[1-5]|2[2-7]|3[47]|6011|65|62|35)')
_PII_CONTEXT = re.compile(
    r'(?i)(?:\b(?:card|visa|master[-_ ]?card|amex|american express|discover|unionpay|jcb|'
    r'credit|debit|pan|ccnum|cc_num|phone|mobile|tel|telephone|contact|whatsapp)\b|'
    r'账号|卡号|银行卡|信用卡|储蓄卡|手机|电话|联系方式|号码)')
_CN_ID_WEIGHTS = (7, 9, 10, 5, 8, 4, 2, 1, 6, 3, 7, 9, 10, 5, 8, 4, 2)
_CN_ID_CHECK = '10X98765432'
_PEM_BEGIN = re.compile(r'-----BEGIN (?:[A-Z0-9]+ ){0,5}PRIVATE KEY-----')
_PEM_TOKEN = re.compile(
    r'''(?:[ \t\r\n]+|\\[rn]|["'`,#|>*:]|\+(?=\s*(?:[+-][ \t]*)?["'`])|//(?=[ \t])'''
    r'|(?:Proc-Type|DEK-Info):[^\n\\]{0,80}|(?P<data>[A-Za-z0-9+/=]+))')


def pem_fragments(value, start):
    """Yield only payload spans, leaving PEM delimiters, diff signs and string joins intact."""
    line = value[value.rfind('\n', 0, start) + 1:start]
    diff = line.partition('-----BEGIN')[0].startswith(('+', '-'))
    pos = start
    while pos < len(value):
        if diff and value[pos - 1] == '\n' and value[pos] in '+-':
            pos += 1
        token = _PEM_TOKEN.match(value, pos)
        if not token:
            return
        if token['data']:
            yield token
        pos = token.end()


def _pem_secrets(value):
    for marker in _PEM_BEGIN.finditer(value):
        pieces = list(pem_fragments(value, marker.end()))
        if sum(len(m[0]) for m in pieces) >= 40 and any(m[0].strip('x') for m in pieces):
            yield from pieces


_SECRET_PATTERNS = (
    ('-----BEGIN', _PEM_BEGIN),
    ('AKIA', re.compile(r'\bAKIA[0-9A-Z]{16}\b')),
    ('ASIA', re.compile(r'\bASIA[0-9A-Z]{16}\b')),
    (re.compile(r'gh[pousr]_'), re.compile(r'\bgh[pousr]_[A-Za-z0-9]{36,255}\b')),
    ('github_pat_', re.compile(r'\bgithub_pat_[A-Za-z0-9_]{22,255}\b')),
    ('xox', re.compile(r'\bxox[baprs]-[A-Za-z0-9-]{10,}\b')),
    ('hooks.slack.com', re.compile(r'https://hooks\.slack\.com/services/[A-Za-z0-9/+]{20,}')),
    ('sk-', re.compile(r'\bsk-[A-Za-z0-9]{20,}\b')),
    ('AIza', re.compile(r'\bAIza[0-9A-Za-z_\-]{35}\b')),
    (re.compile(r'(?i:secret|token|key|password|pwd)'), re.compile(
        r'\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}'
        r'(?=\s*(?:#|//)?\s*(?i:secret|token|key|password|pwd))')),
)


def _is_placeholder_phone(raw):
    digits = re.sub(r'\D', '', raw)
    if len(set(digits)) <= 1:
        return True
    if len(digits) >= 7 and (digits in '01234567890123456789' or digits in '98765432109876543210'):
        return True
    groups = [g for g in re.split(r'\D+', raw) if g]
    if len(groups) >= 2 and all(len(set(g)) == 1 for g in groups):
        return True
    if re.match(r'^\+?0[01]\D', raw):
        return True
    return bool(re.search(r'(?:^|\D)555[-.\s]?\d{4}(?!\d)', raw))


def _has_pii_context(text, start, end):
    # Limit context to the current clause so adjacent JSON/dict keys like {"phone": ..., "constant": ...}
    # do not bleed PII context into unrelated numeric fields.
    left = text[max(0, start - 60):start]
    right = text[end:end + 60]
    for sep in (',', ';', '\n', '{', '}'):
        if sep in left:
            left = left.rsplit(sep, 1)[1]
        if sep in right:
            right = right.split(sep, 1)[0]
    return bool(_PII_CONTEXT.search(left + ' ' + right))


def _is_degenerate_digits(digits):
    if len(set(digits)) <= 1:
        return True
    nums = [int(c) for c in digits]
    diffs = {nums[i + 1] - nums[i] for i in range(len(nums) - 1)}
    return diffs <= {1} or diffs <= {-1}


def _luhn(digits):
    total = 0
    for i, ch in enumerate(digits[::-1]):
        n = int(ch)
        if i % 2:
            n *= 2
            if n > 9:
                n -= 9
        total += n
    return total % 10 == 0


def _valid_cn_id(value):
    if not re.fullmatch(r'[1-9]\d{5}(?:19|20)\d{2}(?:0[1-9]|1[0-2])(?:0[1-9]|[12]\d|3[01])\d{3}[\dXx]', value):
        return False
    check = sum(int(ch) * w for ch, w in zip(value[:17], _CN_ID_WEIGHTS)) % 11
    return value[17].upper() == _CN_ID_CHECK[check]


def _secret_guard(guard, value, lowered=None):
    if isinstance(guard, str):
        return guard in value
    if guard is _SECRET_PATTERNS[3][0]:  # gh[pousr]_
        return ('ghp_' in value or 'gho_' in value or 'ghu_' in value
                or 'ghs_' in value or 'ghr_' in value)
    if guard is _SECRET_PATTERNS[9][0]:  # (?i:secret|token|key|password|pwd)
        target = lowered if lowered is not None else value.lower()
        return ('secret' in target or 'token' in target or 'key' in target
                or 'password' in target or 'pwd' in target)
    return bool(guard.search(value))


def _line_bounds(text, pos):
    ls = text.rfind('\n', 0, pos) + 1
    le = text.find('\n', pos)
    return ls, len(text) if le < 0 else le


def _iter_email_matches(src, use_lines):
    if '@' not in src:
        return
    if not use_lines:
        yield from EMAIL.finditer(src)
        return
    pos = 0
    while True:
        idx = src.find('@', pos)
        if idx < 0:
            break
        ls, le = _line_bounds(src, idx)
        yield from EMAIL.finditer(src, ls, le)
        pos = le + 1


def _collect_literal_lines(text, lowered, literals):
    """Collect sorted unique (line_start, line_end) pairs containing any literal in lowered."""
    seen = set()
    spans = []
    for lit in literals:
        pos = 0
        while True:
            idx = lowered.find(lit, pos)
            if idx < 0:
                break
            ls, le = _line_bounds(text, idx)
            if ls not in seen:
                seen.add(ls)
                spans.append((ls, le))
            pos = le + 1
    if len(spans) > 1:
        spans.sort()
    return spans


def _iter_literal_line_matches(rx, text, literal):
    pos = 0
    while True:
        idx = text.find(literal, pos)
        if idx < 0:
            break
        ls, le = _line_bounds(text, idx)
        yield from rx.finditer(text, ls, le)
        pos = le + 1


def _iter_secret_matches(index, rx, decoded, use_lines):
    if index == 0:
        yield from _pem_secrets(decoded)
        return
    if not use_lines:
        yield from rx.finditer(decoded)
        return
    if index == 1:
        yield from _iter_literal_line_matches(rx, decoded, 'AKIA')
    elif index == 2:
        yield from _iter_literal_line_matches(rx, decoded, 'ASIA')
    elif index == 3:
        for ls, le in _collect_literal_lines(decoded, decoded, ('ghp_', 'gho_', 'ghu_', 'ghs_', 'ghr_')):
            yield from rx.finditer(decoded, ls, le)
    elif index == 4:
        yield from _iter_literal_line_matches(rx, decoded, 'github_pat_')
    elif index == 5:
        yield from _iter_literal_line_matches(rx, decoded, 'xox')
    elif index == 6:
        yield from _iter_literal_line_matches(rx, decoded, 'hooks.slack.com')
    elif index == 7:
        yield from _iter_literal_line_matches(rx, decoded, 'sk-')
    elif index == 8:
        yield from _iter_literal_line_matches(rx, decoded, 'AIza')
    else:
        for m in _UUID_FAST.finditer(decoded):
            full = rx.match(decoded, m.start())
            if full is not None:
                yield full


_ROFF_EMAIL = re.compile(
    r'\\f[IB](?P<address>[A-Za-z0-9._%+\\-]+@[A-Za-z0-9\\.-]+\\\.[A-Za-z]{2,})\\f[RP]')


def _pii_spans(value, *, pem_spans=None):
    decoded, original = _decoded_view(value)
    found = []
    # Roff font runs escape punctuation inside addresses. Decode only this
    # explicit formatting context; backslashes in source expressions stay code.
    for match in _ROFF_EMAIL.finditer(value):
        identity = re.sub(r'\\([.\-])', r'\1', match['address'])
        if EMAIL.fullmatch(identity):
            left, right = match.span('address')
            found.append((left, right, 'email', identity, False))
    lowered = decoded.lower()
    use_dec_lines = len(decoded) > _PII_LINE_THRESHOLD and len(lowered) == len(decoded)
    use_val_lines = len(value) > _PII_LINE_THRESHOLD
    for pattern, category in ((LABELLED, 'labelled_identifier'), (SOCIAL_LITERAL, 'labelled_identifier'),
                              (CONTACT, 'email'), (SPACED_CONTACT, 'email'), (DOTTED_CONTACT, 'email'),
                              (EMAIL, 'email')):
        if pattern is EMAIL:
            # Recognizable original addresses take precedence over decoded suffixes.
            # Consume connected @ components so one pass cannot leave another address.
            for raw_match in _iter_email_matches(value, use_val_lines):
                if _artifact_path(value, raw_match) or technical_annotation_email(value, raw_match) or _MASKED_EMAIL.fullmatch(raw_match.group()):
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
        if pattern is EMAIL:
            matches = _iter_email_matches(decoded, use_dec_lines)
        elif not use_dec_lines or active is DOTTED_CONTACT:
            matches = active.finditer(decoded)
        elif pattern is LABELLED:
            keys = _LABELLED_EN if decoded.isascii() else _LABELLED_EN + _LABELLED_CN
            spans = _collect_literal_lines(decoded, lowered, keys)
            matches = (m for ls, le in spans
                       if (':' in (line := decoded[ls:le]) or '=' in line or '：' in line)
                       for m in active.finditer(decoded, ls, le))
        elif pattern is SOCIAL_LITERAL:
            keys = _SOCIAL_EN if decoded.isascii() else _SOCIAL_EN + _SOCIAL_CN
            spans = _collect_literal_lines(decoded, lowered, keys)
            matches = (m for ls, le in spans
                       if (':' in (line := decoded[ls:le]) or '=' in line or '：' in line)
                       for m in active.finditer(decoded, ls, le))
        elif pattern is CONTACT:
            spans = _collect_literal_lines(decoded, lowered, ('_at_',))
            matches = (m for ls, le in spans
                       if '_dot_' in lowered[ls:le]
                       for m in active.finditer(decoded, ls, le))
        elif pattern is SPACED_CONTACT:
            spans = _collect_literal_lines(decoded, lowered, ('dot',))
            matches = (m for ls, le in spans
                       if (' ' in (line := decoded[ls:le]) or '\t' in line) and 'at' in lowered[ls:le]
                       for m in active.finditer(decoded, ls, le))
        else:  # DOTTED_LOCAL_CONTACT
            spans = _collect_literal_lines(decoded, lowered, (' at ', ' at\t', '\tat ', '\tat\t', 'dot'))
            matches = (m for ls, le in spans
                       if '.' in (line := decoded[ls:le]) and ('<' in line or '(' in line)
                       and ('at' in lowered[ls:le] or ('@' in line and 'dot' in lowered[ls:le]))
                       for m in active.finditer(decoded, ls, le))
        for match in matches:
            if pattern is EMAIL and (_artifact_path(decoded, match) or technical_annotation_email(decoded, match) or _MASKED_EMAIL.fullmatch(match.group())):
                continue
            if 'value' in match.groupdict():
                a, b = match.span('value')
                identity = match['value']
            elif 'user' in match.groupdict():
                a, b = match.start('user'), match.end('tld')
                domain = re.sub(r'_dot_|[ \t]+dot[ \t]+', '.', match['domain'], flags=re.I)
                user = re.sub(r'[ \t]+dot[ \t]+', '.', match['user'], flags=re.I)
                identity = f"{user}@{domain}.{match['tld']}"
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
    # Core sensitive credential and unlabelled PII coverage shared by default and reference modes.
    for index, (guard, rx) in enumerate(_SECRET_PATTERNS):
        if isinstance(guard, str):
            if guard not in decoded:
                continue
        elif guard is _SECRET_PATTERNS[3][0]:
            if not ('ghp_' in decoded or 'gho_' in decoded or 'ghu_' in decoded
                    or 'ghs_' in decoded or 'ghr_' in decoded):
                continue
        elif guard is _SECRET_PATTERNS[9][0]:
            if not ('secret' in lowered or 'token' in lowered or 'key' in lowered
                    or 'password' in lowered or 'pwd' in lowered):
                continue
        elif not guard.search(decoded):
            continue
        for match in _iter_secret_matches(index, rx, decoded, use_dec_lines):
            a, b = match.span()
            left, right = _original_offset(a, original), _original_offset(b, original)
            if not any(left < y and right > x for x, y, *_ in found):
                if index == 0 and pem_spans is not None:
                    pem_spans.add((left, right))
                found.append((left, right, 'secret', match.group(), '%' in value[left:right]))
    if _HAS_DIGIT.search(decoded):
        if _has_any_pii_context_word(decoded, lowered):
            if not use_dec_lines:
                for rx in (_CN_PHONE, _INTL_PHONE, _LOCAL_PHONE):
                    for match in rx.finditer(decoded):
                        raw = match.group()
                        if not _has_pii_context(decoded, match.start(), match.end()) or _is_placeholder_phone(raw):
                            continue
                        left, right = _original_offset(match.start(), original), _original_offset(match.end(), original)
                        if not any(left < y and right > x for x, y, *_ in found):
                            found.append((left, right, 'phone', raw, '%' in value[left:right]))
                for match in _DIGSEQ.finditer(decoded):
                    raw = match.group()
                    if (not _CARD_IIN.match(raw) or _is_degenerate_digits(raw) or not _luhn(raw)
                            or not _has_pii_context(decoded, match.start(), match.end())):
                        continue
                    left, right = _original_offset(match.start(), original), _original_offset(match.end(), original)
                    if not any(left < y and right > x for x, y, *_ in found):
                        found.append((left, right, 'bank_card', raw, '%' in value[left:right]))
            else:
                ctx_keys = _PII_CONTEXT_EN if decoded.isascii() else _PII_CONTEXT_EN + _PII_CONTEXT_CN
                ctx_lines = [
                    (ls, le, line)
                    for ls, le in _collect_literal_lines(decoded, lowered, ctx_keys)
                    if _HAS_DIGIT.search(line := decoded[ls:le])
                ]
                for ls, le, line in ctx_lines:
                    for match in _CN_PHONE.finditer(decoded, ls, le):
                        raw = match.group()
                        if not _has_pii_context(decoded, match.start(), match.end()) or _is_placeholder_phone(raw):
                            continue
                        left, right = _original_offset(match.start(), original), _original_offset(match.end(), original)
                        if not any(left < y and right > x for x, y, *_ in found):
                            found.append((left, right, 'phone', raw, '%' in value[left:right]))
                dec_len = len(decoded)
                for ls, le, line in ctx_lines:
                    prev_start = max(0, ls - 32)
                    has_prev_plus = '+' in decoded[prev_start:ls]
                    if '+' not in line and not has_prev_plus:
                        continue
                    start = prev_start if has_prev_plus else ls
                    end = min(dec_len, le + 32) if '+' in line[-25:] else le
                    for match in _INTL_PHONE.finditer(decoded, start, end):
                        if match.start() >= le:
                            break
                        raw = match.group()
                        if not _has_pii_context(decoded, match.start(), match.end()) or _is_placeholder_phone(raw):
                            continue
                        left, right = _original_offset(match.start(), original), _original_offset(match.end(), original)
                        if not any(left < y and right > x for x, y, *_ in found):
                            found.append((left, right, 'phone', raw, '%' in value[left:right]))
                for ls, le, line in ctx_lines:
                    prev_start = max(0, ls - 10)
                    start = prev_start if ')' in decoded[prev_start:ls] else ls
                    end = min(dec_len, le + 12) if ')' in line[-6:] else le
                    window = decoded[start:end]
                    if '-' not in window and '.' not in window:
                        continue
                    for match in _LOCAL_PHONE.finditer(decoded, start, end):
                        if match.start() >= le:
                            break
                        raw = match.group()
                        if not _has_pii_context(decoded, match.start(), match.end()) or _is_placeholder_phone(raw):
                            continue
                        left, right = _original_offset(match.start(), original), _original_offset(match.end(), original)
                        if not any(left < y and right > x for x, y, *_ in found):
                            found.append((left, right, 'phone', raw, '%' in value[left:right]))
                for ls, le, line in ctx_lines:
                    for match in _DIGSEQ.finditer(decoded, ls, le):
                        raw = match.group()
                        if (not _CARD_IIN.match(raw) or _is_degenerate_digits(raw) or not _luhn(raw)
                                or not _has_pii_context(decoded, match.start(), match.end())):
                            continue
                        left, right = _original_offset(match.start(), original), _original_offset(match.end(), original)
                        if not any(left < y and right > x for x, y, *_ in found):
                            found.append((left, right, 'bank_card', raw, '%' in value[left:right]))
        dec_len = len(decoded)
        for match in _CN_ID_FAST.finditer(decoded):
            a, b = match.span()
            if ((a > 0 and _CN_ID_EDGE.match(decoded[a - 1]))
                    or (b < dec_len and _CN_ID_EDGE.match(decoded[b]))):
                continue
            raw = match.group()
            if not _valid_cn_id(raw):
                continue
            left, right = _original_offset(a, original), _original_offset(b, original)
            if not any(left < y and right > x for x, y, *_ in found):
                found.append((left, right, 'cn_id', raw, '%' in value[left:right]))
    return found


# Only the local account segment can be identifying. Never scan a relative
# repository path or a URL as an absolute path. Accept JSON-escaped backslashes.
_HOME_PATH = re.compile(
    r'(?<![\w./\\~%-])(?:(?i:file://(?:localhost)?)(?:/(?=[a-zA-Z]:)|(?=/)))?'
    r'(?:/(?:home|Users)/|(?i:[a-z]:[/\\]{1,2}Users[/\\]{1,2}))'
    r'(?P<login>[\w.-]{0,63}[\w-])(?=$|\.(?=\s|$)|[/\\\s"\x27`)>\]},;:!?])'
)
_NONPERSONAL_HOME = frozenset({
    'runner', 'runneradmin', 'build', 'builder', 'ci', 'jenkins', 'travis', 'ubuntu',
    'root', 'admin', 'administrator', 'public', 'shared', 'default', 'user', 'username',
    'yourname', 'yourusername', 'example', 'test', 'testuser', 'vagrant', 'vscode', 'node',
})


def home_paths(value):
    if not any(k in value for k in ('/home/', '/Users/', ':\\', ':/')):
        return
    for match in _HOME_PATH.finditer(value):
        if re.fullmatch(r'ANON_USER_[1-9]\d*', match['login']):
            continue
        prefix = value[max(0, match.start()-256):match.start()]
        if re.search(r'://[^\s<>"\x27]*$', prefix):
            continue
        yield match


def _traceback_home_path_spans(value):
    """Return exact (start, end, 'home_user', login, False) spans for personal traceback homes."""
    found = []
    for match in home_paths(value):
        if match['login'].lower() in _NONPERSONAL_HOME:
            continue
        before = value[max(0, match.start()-80):match.start()]
        after = value[match.end():match.end()+1024]
        if (re.search(r'\bFile\s+\\?["\x27]$', before)
                and re.match(r'[^\n]*?["\x27],\s*line\s+\d+', after)
                or re.search(r'\bat\s+(?:[^\n(]*\()?$|\bin $', before)
                and re.match(r'[^\n]*?:(?:line )?\d+', after)):
            a, b = match.span('login')
            found.append((a, b, 'user', match['login'], False))
    return found


def residual_home_path(value):
    # Without participant identities a bare home path is ambiguous. Require
    # a traceback frame, keeping generic CI/service and example homes intact.
    return bool(_traceback_home_path_spans(value))


def find_pii_candidates(value):
    """Recognized categories only; labelled numbers need contact context, never bare constants."""
    if not isinstance(value, str):
        return set()
    categories = {('encoded_' if encoded else '') + category
                  for _, _, category, _, encoded in _pii_spans(value)}
    if residual_home_path(value):
        categories.add('home_path')
    return categories


def clean(raw, language=None):
    text = raw.decode('utf-8-sig', errors='strict').replace('\r\n', '\n').replace('\r', '\n')
    if not text.strip() or '\x00' in text or unexplained_replacement(text, language):
        raise ValueError('Empty, binary or replacement-character text')
    if text.lstrip().lower().startswith(('<!doctype html', '<html', 'version https://git-lfs.github.com/spec/')):
        raise ValueError('HTML or Git LFS pointer, not the native raw file')
    return anonymize(text, language)


def anonymize(text, language=None, *, aliases=None, plain_prose=False, equal_length=False):
    """Mask already-normalized text. A caller may share the alias map across one sample."""
    replacements = {} if aliases is None else aliases
    events = []
    counts = Counter(category for category, _ in replacements)
    pem_spans = set()
    matches = _pii_spans(text, pem_spans=pem_spans)
    for span in _traceback_home_path_spans(text):
        a, b = span[0], span[1]
        if not any(a < y and b > x for x, y, *_ in matches):
            matches.append(span)
    social_values = {m.span('value') for m in SOCIAL_LITERAL.finditer(text)} if equal_length and matches else set()
    masked, regions, error = context_scan(text, language, include_masked=False) if matches and not plain_prose else ('', [], None)
    starts = offsets(text) if matches else ()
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
        # A string of x's is itself a valid social login. Keep the explicit
        # alias so the final privacy scan can still flag any unmasked login.
        social = category == 'labelled_identifier' and (encoded or (a, b) in social_values)
        if category == 'user':
            replacement = replacements[key]
        elif (a, b) in pem_spans:
            replacement = 'x' * (b - a)
        elif equal_length and category == 'secret':
            replacement = re.sub(r'[A-Za-z0-9+/=]', 'x', text[a:b])
        elif equal_length and not social:
            replacement = 'x' * (b - a)
        else:
            replacement = replacements[key]
        if context == 'code' and category in ('labelled_identifier', 'phone', 'bank_card', 'cn_id') and identity.isdecimal():
            # Unquoted numeric fields must remain numbers in JSON and source code.
            replacement = replacements[key].rsplit('_', 1)[1]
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
    'Lua': re.compile(
        r'(?P<comment>--\[(?P<comment_eq>=*)\[[\s\S]*?\](?P=comment_eq)\]|--[^\n]*)'
        r'|(?P<raw>\[(?P<string_eq>=*)\[[\s\S]*?\](?P=string_eq)\])'
        r'|(?P<string>"(?:\\[\s\S]|[^"\\])*"|\'(?:\\[\s\S]|[^\'\\])*\')'
    ),

}

_HASH_STYLE = re.compile(
    r'(?P<string>"(?:\\[\s\S]|[^"\\])*"|\'(?:\\[\s\S]|[^\'\\])*\'|`[^`]*`)'
    r'|(?P<comment>(?<!\S)\#[^\n]*)')
for _hash_language in ('Shell', 'Ruby', 'Perl', 'YAML', 'TOML'):
    C_STYLE_APOSTROPHES[_hash_language] = _HASH_STYLE


def offsets(text):
    return [0] + [m.end() for m in re.finditer("\n", text)]

def line_at(starts, position):
    return bisect.bisect_right(starts, position)

def context_scan(text, language, *, include_masked=True):
    """Mask comments/strings, preserve every LF and code offset; never evaluate tokens."""
    starts = offsets(text)
    regions, pieces, previous = [], [] if include_masked else None, 0
    error = None
    if language == 'Python':
        tokens = []
        try:
            readline = io.StringIO(text).readline
            if _tokenize is not None and hasattr(_tokenize, 'TokenizerIter'):
                for tok_type, _, start_pos, end_pos, _ in _tokenize.TokenizerIter(readline, extra_tokens=True):
                    if tok_type in (tokenize.COMMENT, tokenize.STRING):
                        a = starts[start_pos[0] - 1] + start_pos[1]
                        b = starts[end_pos[0] - 1] + end_pos[1]
                        tokens.append((a, b, 'comment' if tok_type == tokenize.COMMENT else 'string'))
            else:
                for token in tokenize.generate_tokens(readline):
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
        if include_masked:
            chunk = text[a:b]
            blank = ' ' * len(chunk) if '\n' not in chunk else '\n'.join(' ' * len(s) for s in chunk.split('\n'))
            pieces.extend((text[previous:a], blank))
        region = dict(start=line_at(starts, a), end=line_at(starts, max(a, b - 1)), kind=kind,
                      start_offset=a, end_offset=b)
        if regions and kind == 'comment' and regions[-1]['kind'] == kind and region['start'] <= regions[-1]['end'] + 1 and not text[previous:a].strip():
            regions[-1]['end'] = max(regions[-1]['end'], region['end'])
            regions[-1]['end_offset'] = b
        else:
            regions.append(region)
        previous = b
    if not include_masked:
        return '', regions, error
    pieces.append(text[previous:])
    return ''.join(pieces), regions, error
