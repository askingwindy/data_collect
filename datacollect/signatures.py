"""Compact logic, renamed skeleton and locally rare contiguous fingerprints."""
from hashlib import blake2b
import re

import numpy as np

from .screening import PAIR_TOKEN, RESERVED
from .text import context_scan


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


IMPORT = re.compile(r'(?m)^[ \t]*(?:(?:import|from|using|package)\b|#\s*include\b).*$')


def signature(text, language):
    # The lexical skeleton ignores literals, while logic and contiguous excerpts
    # retain e.g. SQL statements embedded in source strings.
    masked, regions, _ = context_scan(text, language)
    pieces, start = [], 0
    for region in regions:
        if region['kind'] == 'comment':
            a, b = region['start_offset'], region['end_offset']
            pieces.extend((text[start:a], ' ' + '\n' * text.count('\n', a, b)))
            start = b
    pieces.append(text[start:])
    tokens = PAIR_TOKEN.findall(IMPORT.sub('', ''.join(pieces))) or [text]
    shape = PAIR_TOKEN.findall(IMPORT.sub('', masked)) or [text]
    skeleton = ['ID' if t.isidentifier() and t not in RESERVED else t for t in shape]
    fragments, counts = np.unique(_grams(tokens, 20), return_counts=True)
    rare = fragments[counts == 1][:32]
    return (_bands(np.unique(_grams(tokens, 5)), 14) + _bands(np.unique(_grams(skeleton, 5)), 16)
            + rare.astype('>u8').tobytes())
