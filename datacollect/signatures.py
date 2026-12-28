"""Whole-text logic and locally rare contiguous fingerprints."""
from hashlib import blake2b
from itertools import islice
from pathlib import Path
import re
import tempfile

import numpy as np

from .text import context_scan


PAIR_TOKEN = re.compile(r'"(?:\\.|[^"\\])*"|\'(?:\\.|[^\'\\])*\'|[A-Za-z_$][\w$]*|(?:0[xX][0-9a-fA-F]+|\d+(?:\.\d*)?(?:[eE][-+]?\d+)?)|==|!=|<=|>=|->|::|[^\s]')
# Fixed layout: whole-word logic bands followed by lexical fragments.
SIGNATURE_TAG = b'word5-lf'
STREAM_SIGNATURE_CHARS = 2 * 1024 * 1024
GRAM_BLOCK_VALUES = 16384
WORD_TOKEN = re.compile(r'\w+')


def _grams(tokens, width):
    # Intern tokens per document. Compute all rolling windows as uint64 vectors.
    ids = {t: int.from_bytes(blake2b(t.encode(), digest_size=8).digest(), 'big') for t in set(tokens)}
    values = np.fromiter(map(ids.__getitem__, tokens), dtype=np.uint64)
    n = max(1, len(values) - width + 1)
    out = np.zeros(n, dtype=np.uint64)
    for i in range(min(len(values), width)):
        out *= 1099511628211
        out ^= values[i:i+n]
    return out


_BAND_PARAMS = {}


def _band_params(count):
    params = _BAND_PARAMS.get(count)
    if params is None:
        rng = np.random.default_rng(0)
        raw = rng.bit_generator.random_raw((count * 4, 2))
        params = tuple((int(a | 1), int(b)) for a, b in raw)
        _BAND_PARAMS[count] = params
    return params


def _bands(grams, count):
    # Four independent minima per band, packed into a single 64-bit bucket key.
    with np.errstate(over='ignore'):
        minima = np.array([(grams * np.uint64(a) + np.uint64(b)).min() for a, b in _band_params(count)], dtype='>u8')
    return b''.join(blake2b(band.tobytes(), digest_size=8).digest() for band in minima.reshape(-1, 4))


def _token_digest(text, start, end):
    digest = blake2b(digest_size=8)
    # Long quoted strings and identifiers stay single tokens; only their UTF-8
    # hashing is chunked. Updates are byte-equivalent to one full encode().
    for offset in range(start, end, GRAM_BLOCK_VALUES):
        digest.update(text[offset:min(offset + GRAM_BLOCK_VALUES, end)].encode())
    return int.from_bytes(digest.digest(), 'big')


def _token_fingerprints(text, pattern, *, fallback=None):
    cache, found = {}, False
    for match in pattern.finditer(text):
        found = True
        start, end = match.span()
        if end - start > 1024:
            yield _token_digest(text, start, end)
            continue
        token = match[0]
        value = cache.get(token)
        if value is None:
            value = _token_digest(text, start, end)
            if len(cache) >= GRAM_BLOCK_VALUES:
                cache.clear()
            cache[token] = value
        yield value
    if not found:
        original = text if fallback is None else fallback
        yield _token_digest(original, 0, len(original))


def _gram_blocks(values, width):
    """Keep every rolling window across blocks, including the short-text gram."""
    iterator = iter(values)
    tail, emitted = np.empty(0, dtype=np.uint64), False
    while True:
        chunk = np.fromiter(islice(iterator, GRAM_BLOCK_VALUES), dtype=np.uint64)
        if not len(chunk):
            break
        values = np.concatenate((tail, chunk)) if len(tail) else chunk
        if len(values) >= width:
            n = len(values) - width + 1
            out = np.zeros(n, dtype=np.uint64)
            for offset in range(width):
                out *= 1099511628211
                out ^= values[offset:offset + n]
            yield out
            emitted = True
        tail = values[-(width - 1):].copy() if width > 1 else np.empty(0, dtype=np.uint64)
    if not emitted:
        out = np.zeros(1, dtype=np.uint64)
        for value in tail:
            out *= 1099511628211
            out ^= value
        yield out


def _stream_bands(blocks, count):
    # Repeated windows cannot change a minimum, so no global unique array is
    # needed for the established modular uint64 band permutations.
    params = _band_params(count)
    minima = np.full(len(params), np.iinfo(np.uint64).max, dtype=np.uint64)
    with np.errstate(over='ignore'):
        for grams in blocks:
            for index, (a, b) in enumerate(params):
                minima[index] = min(minima[index], (grams * np.uint64(a) + np.uint64(b)).min())
    packed = minima.astype('>u8').reshape(-1, 4)
    return b''.join(blake2b(band.tobytes(), digest_size=8).digest() for band in packed)


def _rare_sorted(values):
    """The first 32 globally unique uint64s, preserving runs across read blocks."""
    rare, pending, occurrences = [], None, 0
    for offset in range(0, len(values), GRAM_BLOCK_VALUES):
        distinct, counts = np.unique(values[offset:offset + GRAM_BLOCK_VALUES], return_counts=True)
        if pending is not None:
            if int(distinct[0]) == pending:
                counts[0] += occurrences
            elif occurrences == 1:
                rare.append(pending)
        remaining = 32 - len(rare)
        if remaining > 0:
            rare.extend(distinct[:-1][counts[:-1] == 1][:remaining].tolist())
        if len(rare) >= 32:
            return np.asarray(rare[:32], dtype='>u8').tobytes()
        pending, occurrences = int(distinct[-1]), int(counts[-1])
    if pending is not None and occurrences == 1 and len(rare) < 32:
        rare.append(pending)
    return np.asarray(rare, dtype='>u8').tobytes()


def _stream_fragments(blocks):
    # Sorting fixed-width values on disk avoids full token/vocabulary/window
    # arrays. Small samples continue to use the original in-memory path.
    from .store import runtime_work
    staging = runtime_work() / 'signature-staging'
    staging.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=staging, prefix='fragments-') as folder:
        path = Path(folder) / 'fragments.bin'
        count = 0
        with path.open('wb') as stream:
            for values in blocks:
                stream.write(values.tobytes())
                count += len(values)
        if not count:
            return b''
        values = np.memmap(path, mode='r+', dtype=np.uint64, shape=(count,))
        try:
            values.sort(kind='quicksort')
            return _rare_sorted(values)
        finally:
            values._mmap.close()


IMPORT = re.compile(r'(?m)^[ \t]*(?:(?:import|from|using|package)\b|#\s*include\b).*$')


def signature(text, language):
    # Preserve the established logic and fragment keys, including SQL in strings.
    _, regions, _ = context_scan(text, language, include_masked=False)
    pieces, start = [], 0
    for region in regions:
        if region['kind'] == 'comment':
            a, b = region['start_offset'], region['end_offset']
            pieces.extend((text[start:a], ' ' + '\n' * text.count('\n', a, b)))
            start = b
    pieces.append(text[start:])
    cleaned = ''.join(pieces)
    # Release file slices and scanner regions before IMPORT may allocate the
    # next full string, and before the token/window work starts.
    del pieces, regions
    cleaned = IMPORT.sub('', cleaned)
    if len(text) >= STREAM_SIGNATURE_CHARS:
        return (SIGNATURE_TAG
                + _stream_bands(_gram_blocks(_token_fingerprints(text, WORD_TOKEN), 5), 14)
                + _stream_fragments(_gram_blocks(_token_fingerprints(cleaned, PAIR_TOKEN, fallback=text), 20)))
    tokens = PAIR_TOKEN.findall(cleaned) or [text]
    fragments, counts = np.unique(_grams(tokens, 20), return_counts=True)
    rare = fragments[counts == 1][:32]
    return (SIGNATURE_TAG + _bands(np.unique(_grams(words(text) or [text], 5)), 14)
            + rare.astype('>u8').tobytes())


def words(text):
    """Case-sensitive Unicode words, across the entire rendered sample including comments."""
    return re.findall(r'\w+', text)


def overlap(left_text, right_text):
    """Exact five-word sets using shared integer IDs, with no fingerprint collisions."""
    vocabulary = {}

    def token_ids(text):
        for match in re.finditer(r'\w+', text):
            token = match[0]
            number = vocabulary.get(token)
            if number is None:
                number = len(vocabulary) + 1
                if number > np.iinfo(np.uint32).max:
                    raise ValueError('Too many distinct words in a comparison')
                vocabulary[token] = number
            yield number

    def windows(text):
        tokens = np.fromiter(token_ids(text), dtype=np.uint32)
        if len(tokens) < 5:
            return np.empty(0, dtype='V20')
        # Opaque records compare all five IDs exactly. Their byte sort order is immaterial.
        grams = np.lib.stride_tricks.sliding_window_view(tokens, 5)
        return np.unique(np.ascontiguousarray(grams).view('V20').ravel())
    a, b = windows(left_text), windows(right_text)
    common = len(np.intersect1d(a, b, assume_unique=True))
    shorter = min(len(a), len(b))
    union = len(a) + len(b) - common
    return dict(left=len(a), right=len(b), shared=common, jaccard=common / union if union else 0,
                containment=common / shorter if shorter else 0,
                duplicate=bool(shorter and (common * 100 >= 88 * union or common * 10 >= 7 * shorter)))


def same_project_pr(a, b):
    return bool(a.get('kind') == b.get('kind') == 'pr' and a.get('project')
                and a['project'].lower() == (b.get('project') or '').lower()
                and all(re.fullmatch(r'pull/[1-9][0-9]*', r.get('native_key') or '') for r in (a, b))
                and a['native_key'] != b['native_key'])


def pr_comparison_exempt(groups):
    from .repo_policy import grouped
    return grouped() and any(row.get('kind') == 'pr' for aliases in groups for row in aliases)


def exempt_group(groups):
    """Each body must have only PR aliases, with disjoint numbers in a single repository."""
    groups = list(groups)
    if pr_comparison_exempt(groups) and (len(groups) == 2 or
            all(aliases and all(row.get('kind') == 'pr' for row in aliases) for aliases in groups)):
        return True
    seen, project = set(), None
    for aliases in groups:
        if not aliases:
            return False
        for row in aliases:
            key = row.get('native_key') or ''
            owner = (row.get('project') or '').lower()
            if (not owner or (project and project != owner) or row.get('kind') != 'pr'
                    or key in seen or not re.fullmatch(r'pull/[1-9][0-9]*', key)):
                return False
            project = owner
            seen.add(key)
    return len(seen) > 1


def cross_line_group(groups):
    """One unambiguous Repo identity against one unambiguous PR identity."""
    kinds = []
    for aliases in groups:
        if len(aliases) != 1:
            return False
        row = aliases[0]
        project = row.get('project') or ''
        key, kind = row.get('native_key') or '', row.get('kind')
        if not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.-]*/[A-Za-z0-9_.-]+', project):
            return False
        if not ((kind == 'repo' and key == 'repo') or
                (kind == 'pr' and re.fullmatch(r'pull/[1-9][0-9]*', key))):
            return False
        kinds.append(kind)
    return len(kinds) == 2 and set(kinds) == {'pr', 'repo'}


def pair_disposition(metrics, groups, *, exact=False):
    """Classify threshold evidence without changing the measured overlap."""
    groups = list(groups)
    if pr_comparison_exempt(groups):
        return 'pr_policy_exempt'
    if exact:
        return 'duplicate'
    if exempt_group(groups):
        return 'same_project_pr'
    if not metrics['duplicate']:
        return 'independent'
    union = metrics['left'] + metrics['right'] - metrics['shared']
    jaccard_hit = metrics['shared'] * 100 >= 88 * union
    if not jaccard_hit and cross_line_group(groups):
        return 'cross_line_containment_observation'
    return 'duplicate'


def direct_decisions(edges, digests, history=(), protected=(), sources=None):
    """Keep by priority. Only an already kept direct neighbour may eliminate a sample."""
    history, protected = set(history), set(protected)
    neighbours = {key: set() for key in digests}
    for a, b in edges:
        if sources and pr_comparison_exempt((sources.get(a, ()), sources.get(b, ()))):
            continue
        neighbours[a].add(b)
        neighbours[b].add(a)
    siblings = set()
    # If two new, independently eligible PRs both hit an external sample, keep the
    # PRs ahead of the common neighbour. Historical and selected texts still win.
    for group in neighbours.values():
        by_repo = {}
        for n in group:
            aliases = (sources or {}).get(n, [])
            if len(aliases) == 1 and aliases[0].get('kind') == 'pr':
                by_repo.setdefault(aliases[0]['project'].lower(), []).append(n)
        for ids in by_repo.values():
            if len(ids) > 1 and exempt_group(sources[n] for n in ids):
                siblings.update(ids)
    order = sorted(digests, key=lambda n: (n not in protected, n not in history, n not in siblings,
                                           digests[n][:8], digests[n]))
    kept, rejected = {}, {}
    for n in order:
        conflicts = neighbours[n].intersection(kept)
        if conflicts and n not in protected:
            rejected[n] = min(conflicts, key=kept.get)
        else:
            kept[n] = len(kept)
    return rejected
