"""Bounded full-body lexical pair evidence, never a duplicate decision.

``rename_longest == 0`` means no >=24-token consistent-renaming segment was
found, not that the actual longest segment has length zero. With fewer than
64 effective tokens, lexical failure or exhausted work budget, complete=False;
all numeric fields then describe partial evidence only and cannot release a pair.
Excerpts are bounded original text, kept local by the caller.
"""
from array import array
from collections import OrderedDict
from dataclasses import dataclass
import re
import sys
import threading
import tokenize
import io
import numpy as np
from hashlib import blake2b

from .screening import PAIR_TOKEN, RESERVED
from .text import context_scan

# Keep the frozen offline study's lexical rules.
_IMPORT = re.compile(r'(?m)^[ \t]*(?:(?:import|from|using|package)\b|#\s*include\b).*$')
_KEEP = RESERVED | set(
    'char unsigned typedef bool std pub extern fn func break continue do struct '
    'module sizeof union enum switch false true while switch case void goto '
    'signed inline register volatile restrict nullptr mut let impl as async await '
    'def elif self this constexpr for in static assert extern main crate self '
    'super match macro final extends import use'.split()
)
_MAX_CHARS = 12_000_000
_MAX_TOKENS = 250_000
_MAX_WORK = 1_000_000
_EXCERPT_CHARS = 1800
_EXCERPT_LINES = 18
_CACHE = OrderedDict()
_CACHE_USED = 0
_LOCK = threading.RLock()


@dataclass
class _Features:
    text: str
    literal: list
    literal_pos: array
    shape: list
    shape_pos: array
    prev: list
    following: list
    logic5: object
    literal20: object
    rename24: object
    complete: bool
    reason: str = ''
    size: int = 0


def _blank(match):
    return re.sub(r'[^\n]', ' ', match.group())


def _features(text, language):
    bounded = len(text) <= _MAX_CHARS
    raw = text if bounded else text[:_MAX_CHARS]
    masked, regions, error = context_scan(raw, language)
    if language == 'Python' and not error:
        try:
            if any(t.type == tokenize.ERRORTOKEN and not t.string.isspace()
                   for t in tokenize.generate_tokens(io.StringIO(raw).readline)):
                error = 'InvalidPythonToken'
        except (tokenize.TokenError, IndentationError, SyntaxError):
            error = 'InvalidPythonToken'
    if language in ('C', 'C++', 'Java', 'JavaScript', 'Go', 'Rust') and '/*' in masked:
        error = error or 'UnterminatedBlockComment'
    pieces, start = [], 0
    for region in regions:
        if region['kind'] == 'comment':
            a, b = region['start_offset'], region['end_offset']
            pieces.extend((raw[start:a], re.sub(r'[^\n]', ' ', raw[a:b])))
            start = b
    pieces.append(raw[start:])
    literal_text = _IMPORT.sub(_blank, ''.join(pieces))
    shape_text = _IMPORT.sub(_blank, masked)

    def scan(value):
        tokens, positions = [], array('I')
        for m in PAIR_TOKEN.finditer(value):
            if len(tokens) == _MAX_TOKENS:
                return tokens, positions, False
            tokens.append(sys.intern(m.group()))
            positions.append(m.start())
        return tokens, positions, True

    literal, lp, lc = scan(literal_text)
    shape, sp, sc = scan(shape_text)
    prev, last = [], {}
    for i, token in enumerate(shape):
        if token.isidentifier() and token not in _KEEP:
            prev.append(i - last[token] if token in last else 0)
            last[token] = i
        else:
            prev.append(token)
    following, last = [0] * len(shape), {}
    for i in range(len(shape) - 1, -1, -1):
        token = shape[i]
        if token.isidentifier() and token not in _KEEP:
            following[i] = last[token] - i if token in last else 0
            last[token] = i
        else:
            following[i] = token
    codes = {t: int.from_bytes(blake2b(t.encode(), digest_size=8).digest(), 'big')
             for t in set(literal) | set(shape)}
    values = np.fromiter((codes[t] for t in literal), dtype=np.uint64)
    logic5 = _Index(literal, values, 5)
    literal20 = _Index(literal, values, 20)
    # Fixed tokens are negative, previous distances nonnegative. uint64 overflow
    # is an indexing accelerator only; every shared group is verified exactly.
    encoded = np.fromiter((v if isinstance(v, int) else -(codes[v] & ((1 << 63) - 1)) - 1
                           for v in prev), dtype=np.int64)
    rename24 = _Index(prev, encoded, 24, renamed=True)
    obj = _Features(text, literal, lp, shape, sp, prev, following, logic5, literal20,
                    rename24, bool(bounded and lc and sc and not error and len(shape) >= 64))
    reasons = []
    if not bounded:
        reasons.append('body character budget exceeded')
    if not lc or not sc:
        reasons.append('effective-token budget exceeded')
    if error:
        reasons.append('lexical scan: ' + str(error))
    if len(shape) < 64:
        reasons.append('fewer than 64 effective tokens; no reliable negative evidence')
    obj.reason = '; '.join(reasons)
    obj.size = (sys.getsizeof(text) + sum(sys.getsizeof(x) for x in
                (literal, lp, shape, sp, prev, following))
                + sum(sys.getsizeof(t) for t in set(literal) | set(shape))
                + sum(index.size for index in (logic5, literal20, rename24))
                + len(prev) * 56)
    return obj


def _get(candidate, budget):
    global _CACHE_USED
    language = candidate.source.get('primary_language')
    key = (language, candidate.text)
    with _LOCK:
        while _CACHE and _CACHE_USED > budget:
            _CACHE_USED -= _CACHE.popitem(last=False)[1].size
        if key in _CACHE:
            _CACHE.move_to_end(key)
            return _CACHE[key]
    obj = _features(candidate.text, language)
    with _LOCK:
        if obj.size <= budget:
            while _CACHE and _CACHE_USED + obj.size > budget:
                _CACHE_USED -= _CACHE.popitem(last=False)[1].size
            # Concurrent callers can have computed the same features.
            if key not in _CACHE:
                _CACHE[key] = obj
                _CACHE_USED += obj.size
    return obj


class _Index:
    """Compact hash posting arrays with exact collision verification.

    Hash collisions neither inflate overlap nor reduce the true denominator.
    No window tuples are retained: arrays use at most ~28 bytes per source window.
    """
    def __init__(self, tokens, values, width, renamed=False):
        self.tokens, self.width, self.renamed = tokens, width, renamed
        count = max(0, len(tokens) - width + 1)
        hashes = np.zeros(count, dtype=np.uint64)
        for j in range(width):
            value = values[j:j + count]
            if renamed:
                value = np.where(value > j, 0, value).view(np.uint64)
            hashes *= np.uint64(33421433)
            hashes += value
        self.positions = np.argsort(hashes, kind='stable').astype(np.uint32)
        sorted_hashes = hashes[self.positions]
        self.keys, self.starts, self.counts = np.unique(sorted_hashes, return_index=True, return_counts=True)
        self.distinct = len(self.keys)
        # Only hash groups with repeated windows can hide internal collisions.
        for group in np.flatnonzero(self.counts > 1):
            self.distinct += len(self.group(int(group))) - 1
        self.size = sum(sys.getsizeof(x) for x in
                        (self.positions, self.keys, self.starts, self.counts))

    def canonical(self, p):
        window = self.tokens[p:p + self.width]
        if self.renamed:
            return tuple(0 if isinstance(v, int) and v > j else v for j, v in enumerate(window))
        return tuple(window)

    def group(self, n):
        out = {}
        start, count = int(self.starts[n]), int(self.counts[n])
        for p in self.positions[start:start + count]:
            p = int(p)
            key = self.canonical(p)
            if key not in out:
                out[key] = array('I')
            out[key].append(p)
        return out


def _shared(a, b):
    _, ia, ib = np.intersect1d(a.keys, b.keys, assume_unique=True, return_indices=True)
    for x, y in zip(ia,ib):
        ga, gb = a.group(int(x)), b.group(int(y))
        # Dict insertion order is sorted source offset, independent of hash seed.
        for key, left in ga.items():
            if key in gb:
                yield left, gb[key]


def _longest(a, b):
    if len(a.prev) == len(b.prev) and a.prev == b.prev:
        count = max(0, len(a.prev) - 23)
        return (len(a.prev), (0, 0), count, True) if count else (0, None, 0, True)
    best, point, work, overlap = 0, None, 0, 0
    groups = []
    for left, right in _shared(a.rename24,b.rename24):
        overlap += min(len(left), len(right))
        groups.append((left, right))
    if not groups:
        return 0, None, overlap, True
    best, point = 24, (groups[0][0][0], groups[0][1][0])
    covered = {}
    groups.sort(key=lambda g: (len(g[0]) * len(g[1]), g[0][0], g[1][0]))
    for left, right in groups:
        for p in left:
            for q in right:
                work += 1
                if work > _MAX_WORK:
                    return best, point, overlap, False
                diagonal = q - p
                spans = covered.get(diagonal, ())
                if any(start <= p <= end - 24 for start, end in spans):
                    continue
                n, limit = 24, min(len(a.prev) - p, len(b.prev) - q)
                while n < limit:
                    work += 1
                    if work > _MAX_WORK:
                        return best, point, overlap, False
                    x, y = a.prev[p + n], b.prev[q + n]
                    if isinstance(x, int) and x > n:
                        x = 0
                    if isinstance(y, int) and y > n:
                        y = 0
                    if x != y:
                        break
                    n += 1
                # Reverse previous-occurrence encoding is next-occurrence
                # distance. Extend left too, so hot interior seeds are covered
                # even when hash order visits the middle of a long match first.
                start_p, start_q = p, q
                while start_p and start_q:
                    work += 1
                    if work > _MAX_WORK:
                        return best, point, overlap, False
                    x, y = a.following[start_p - 1], b.following[start_q - 1]
                    if isinstance(x, int) and x > n:
                        x = 0
                    if isinstance(y, int) and y > n:
                        y = 0
                    if x != y:
                        break
                    start_p -= 1
                    start_q -= 1
                    n += 1
                if n > best:
                    best, point = n, (start_p, start_q)
                spans = list(spans)
                spans.append((start_p, start_p + n))
                # Bounded per-diagonal memoization; eviction affects speed only.
                if len(spans) > 32:
                    spans.remove(min(spans,key=lambda v: v[1] - v[0]))
                covered[diagonal] = spans
                if best == min(len(a.prev), len(b.prev)):
                    return best, point, overlap, True
    return best, point, overlap, True


def _excerpt(text, offset):
    # Count LF directly: avoids a document-sized list of lines/offsets per pair.
    start = text.rfind('\n', 0, offset) + 1
    if offset - start > _EXCERPT_CHARS // 2:
        start = offset
    end = min(len(text), start + _EXCERPT_CHARS)
    cursor = start
    for _ in range(_EXCERPT_LINES):
        cursor = text.find('\n', cursor, end)
        if cursor < 0:
            break
        cursor += 1
    if cursor >= 0:
        end = min(end, cursor)
    value = text[start:end].rstrip('\n')
    first = text.count('\n', 0, start) + 1
    return {'start': first, 'end': first + value.count('\n'), 'text': value}


def _difference(a, b):
    # A nonshared effective 5-gram is concrete local difference evidence; no
    # quadratic line alignment and no arbitrary unrelated opening as a match.
    def side(x, other):
        shared_hashes = set(other.logic5.keys.tolist())
        # A missing hash proves this particular literal window is not shared.
        for group, key in enumerate(x.logic5.keys):
            if int(key) not in shared_hashes:
                return x.literal_pos[int(x.logic5.positions[int(x.logic5.starts[group])])]
        # Comments/strings or very short documents can differ outside the flow.
        upto = min(len(a.text), len(b.text))
        for i in range(min(upto, _MAX_CHARS)):
            if a.text[i] != b.text[i]:
                return min(i, max(0, len(x.text) - 1))
        return min(upto, _MAX_CHARS, max(0, len(x.text) - 1))
    return {'kind': 'difference', 'left': _excerpt(a.text, side(a,b)),
            'right': _excerpt(b.text, side(b,a))}


def _logic_overlap(a, b, *, retain_anchor=True):
    """Count exact shared windows and retain one useful, bounded short anchor."""
    if not retain_anchor:
        return sum(1 for _ in _shared(a.logic5, b.logic5)), None
    shared, anchor, best = 0, None, None
    for left, right in _shared(a.logic5, b.logic5):
        shared += 1
        p, q = left[0], right[0]
        identifiers = {token for token in a.literal[p:p + 5]
                       if token.isidentifier() and token not in _KEEP}
        score = (not (len(left) == len(right) == 1), not identifiers,
                 len(left) + len(right), -len(identifiers), p, q)
        if best is not None and score >= best:
            continue
        # A short anchor should actually fit inside its displayed excerpt,
        # including when comments or long string literals separate its tokens.
        fits = True
        for obj, offset in ((a, p), (b, q)):
            start = obj.literal_pos[offset]
            end = obj.literal_pos[offset + 4] + len(obj.literal[offset + 4])
            if end - start > _EXCERPT_CHARS // 2 or obj.text.count('\n', start, end) >= _EXCERPT_LINES:
                fits = False
                break
        if fits:
            best, anchor = score, (p, q)
    return shared, anchor


def measure_pair(left, right, *, cache_bytes=134217728):
    """Return full-body metrics and local original excerpts (no I/O or writes).

    Ratios are in [0,1]. literal20 counts *distinct* shared literal windows;
    rename_overlap24 counts multiset overlap / shorter-side window count.
    Cache budget bounds conservatively charged retained features, not total RSS.
    Work/size caps preserve readable evidence but set complete=False.
    """
    budget = max(0, int(cache_bytes))
    a, b = _get(left, budget), _get(right, budget)
    literal_groups = list(_shared(a.literal20, b.literal20))
    longest, point, overlap, finished = _longest(a, b)
    shared, short_anchor = _logic_overlap(a, b, retain_anchor=not literal_groups and point is None)
    denominator = min(a.logic5.distinct, b.logic5.distinct)
    union = a.logic5.distinct + b.logic5.distinct - shared
    snippets = []
    if literal_groups:
        lp, rp = min(literal_groups, key=lambda g: (not a.literal[g[0][0]][0].isalnum(), g[0][0], g[1][0]))
        snippets.append({'kind': 'literal_match',
                         'left': _excerpt(a.text, a.literal_pos[lp[0]]),
                         'right': _excerpt(b.text, b.literal_pos[rp[0]])})
    if point:
        p, q = point
        snippets.append({'kind': 'rename_match',
                         'left': _excerpt(a.text, a.shape_pos[p]),
                         'right': _excerpt(b.text, b.shape_pos[q])})
    if not snippets and short_anchor:
        p, q = short_anchor
        snippets.append({
            'kind': 'logic5_match',
            'limitation': 'Only a shared five-token literal window; not strong similarity evidence',
            'left': _excerpt(a.text, a.literal_pos[p]),
            'right': _excerpt(b.text, b.literal_pos[q]),
        })
    if a.text != b.text or not snippets:
        snippets.append(_difference(a, b))
    reasons = [side + ': ' + obj.reason for side, obj in (('left', a), ('right', b)) if obj.reason]
    if not finished:
        reasons.append('consistent-renaming search work budget exceeded; longest is a lower bound')
    if reasons and snippets:
        snippets[0]['limitation'] = '; '.join(filter(None, [snippets[0].get('limitation'), *reasons]))
    windows = min(max(0, len(a.shape) - 23), max(0, len(b.shape) - 23))
    return {'complete': bool(a.complete and b.complete and finished),
            'logic_containment': shared / denominator if denominator else 0.0,
            'logic_jaccard': shared / union if union else 0.0,
            'literal20': len(literal_groups), 'rename_longest': longest,
            'rename_overlap24': overlap / windows if windows else 0.0,
            'snippets': snippets}
