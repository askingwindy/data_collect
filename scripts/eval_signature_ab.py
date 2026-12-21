"""Offline signature comparison. Only original documents contribute to nominations."""
import argparse
from collections import Counter, defaultdict
from concurrent.futures import ProcessPoolExecutor
from functools import lru_cache
from hashlib import blake2b
from itertools import combinations
import json
from pathlib import Path
import random
import sys
from tempfile import TemporaryDirectory
from time import process_time

import numpy as np

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datacollect.screening import PAIR_TOKEN, RESERVED, physical_lines
from datacollect.signature_index import HOT_LIMIT
from datacollect.signatures import IMPORT, _band_params, _bands, _grams, words
from datacollect.text import context_scan

CONFIGS = {
    'baseline_r4': ('logic4', 'skel4', 'global32'),
    'skel_r5': ('logic4', 'skel5', 'global32'),
    'tight_r6': ('logic6', 'skel6', 'window'),
    'fineweb_r8': ('logic8', 'skel8', 'window'),
    'winnow_only_swap': ('logic4', 'skel5', 'window'),
}
LANGUAGES = {'.py': 'Python', '.java': 'Java', '.rs': 'Rust', '.go': 'Go', '.cpp': 'C++',
             '.cc': 'C++', '.cxx': 'C++', '.c': 'C', '.js': 'JavaScript', '.ts': 'TypeScript', '.sql': 'SQL'}
TIMES = ('context_scan', 'pair_token', 'grams', 'bands', 'fragments', 'baseline', 'winnow_selection')
WINDOW = 2048


def winnow(grams, width=WINDOW, cap=32):
    """Sliding minima via block suffix/prefix minima. Ties emit the same hash once."""
    if width < 1 or cap < 1:
        raise ValueError('Positive window and cap required')
    if len(grams) <= width:
        return np.unique(grams)[:1]
    blocks = np.pad(grams, (0, -len(grams) % width)).reshape(-1, width)
    prefix = np.minimum.accumulate(blocks, axis=1).ravel()
    suffix = np.minimum.accumulate(blocks[:, ::-1], axis=1)[:, ::-1].ravel()
    n = len(grams)-width+1
    minima = np.minimum(suffix[:n], prefix[width-1:len(grams)])
    # Bottom-k is deterministic. Once capped, no guarantee for every shared window.
    return np.unique(minima)[:cap]


def tokenize_pair(text, masked, regions):
    pieces, start = [], 0
    for region in regions:
        if region['kind'] == 'comment':
            a, b = region['start_offset'], region['end_offset']
            pieces.extend((text[start:a], ' ' + '\n' * text.count('\n', a, b)))
            start = b
    pieces.append(text[start:])
    tokens = PAIR_TOKEN.findall(IMPORT.sub('', ''.join(pieces))) or [text]
    shape = PAIR_TOKEN.findall(IMPORT.sub('', masked)) or [text]
    return tokens, ['ID' if t.isidentifier() and t not in RESERVED else t for t in shape]


def alternatives(grams, count, widths):
    with np.errstate(over='ignore'):
        minima = np.array([(grams * np.uint64(a) + np.uint64(b)).min()
                           for a, b in _band_params(count*2)], dtype='>u8')
    for width in widths:
        yield b''.join(blake2b(row.tobytes(), digest_size=8).digest()
                       for row in minima[:count*width].reshape(count, width))


def streams(text, language, width=WINDOW, cap=32):
    t0 = process_time()
    masked, regions, error = context_scan(text, language)
    t1 = process_time()
    tokens, skeleton = tokenize_pair(text, masked, regions)
    t2 = process_time()
    logic = np.unique(_grams(words(text) or [text], 5))
    shape = np.unique(_grams(skeleton, 5))
    t3 = process_time()
    out = dict(logic4=_bands(logic, 14), skel4=_bands(shape, 16))
    t4 = process_time()
    grams = _grams(tokens, 20)
    values, counts = np.unique(grams, return_counts=True)
    out['global32'] = values[counts == 1][:32].astype('>u8').tobytes()
    t5 = process_time()
    out['window'] = winnow(grams, width, cap).astype('>u8').tobytes()
    t6 = process_time()
    out['logic6'], out['logic8'] = alternatives(logic, 14, (6, 8))
    out['skel5'], out['skel6'], out['skel8'] = alternatives(shape, 16, (5, 6, 8))
    times = [1000*x for x in (t1-t0, t2-t1, t3-t2, t4-t3, t5-t4, t5-t0, t6-t5)]
    return out, times, logic, error


def encode(text, language, config):
    out = streams(text, language)[0]
    return b''.join(out[name] for name in CONFIGS[config])


def read_doc(job):
    (path, language), width, cap, save = job
    try:
        text = path.read_text(encoding='utf-8')
    except (OSError, UnicodeError):
        return None
    if not text.strip() or '\0' in text:
        return None
    out, times, grams, error = streams(text, language, width, cap)
    if save:
        grams.tofile(save)
    return out, times, len(physical_lines(text)), bool(error)


def perturb(text, donor, language, index):
    lines = text.splitlines(keepends=True)
    n = len(lines)
    prefix = {'Python': '#', 'SQL': '--'}.get(language, '//')
    yield 'comment_import_edit', f'{prefix} Modified header\n' + IMPORT.sub('', text)
    cut = max(1, int(n*.08))
    yield 'edge_trim_16pct', ''.join(lines[cut:n-cut])
    mid = len(donor)//2
    excerpt = ''.join(lines[n//3:n//3+max(1, int(n*.30))])
    yield 'partial_excerpt_30pct', donor[:mid]+'\n'+excerpt+'\n'+donor[mid:]
    # Exactly 3x in characters, using unrelated donor text as padding.
    padding = (donor * (1+2*len(text)//len(donor)))[:2*len(text)]
    yield 'embed_3x', padding[:len(text)]+text+padding[len(text):]
    mapping = {}
    for t in PAIR_TOKEN.findall(text):
        if t.isidentifier() and t not in RESERVED:
            mapping.setdefault(t, f'ren_{index}_{len(mapping)}')
    yield 'extensive_rename', PAIR_TOKEN.sub(lambda m: mapping.get(m[0], m[0]), text)
    for i in range(0, n, 10):
        lines[i] = f'changed_{i} = update_{i}({index})\n'
    yield 'scattered_10pct_edit', ''.join(lines)


def control(job):
    i, (path, lang), (donor, _), width, cap = job
    text = path.read_text(encoding='utf-8')
    return i, {kind: streams(changed, lang, width, cap)[0]
               for kind, changed in perturb(text, donor.read_text(encoding='utf-8'), lang, i)
               if changed.strip() and changed != text}


def grouped(values, ids):
    order = values.argsort()
    sorted_values = values[order]
    starts = np.r_[0, np.flatnonzero(np.diff(sorted_values))+1, len(order)]
    for j in np.flatnonzero(np.diff(starts) > 1):
        a, b = starts[j:j+2]
        yield int(sorted_values[a]), sorted(ids[order[a:b]].tolist())


def buckets(data, name):
    n = len(data)
    if name in ('window', 'global32'):
        # Partition fragment keys by hash, never by position in the document.
        for shard in range(16):
            chunks, owners = [], []
            for start in range(0, n, 32768):
                batch = data[start:start+32768]
                values = batch[name]
                rows, cols = np.nonzero(((values & 15) == shard) &
                                        (np.arange(values.shape[1]) < batch[name+'_size'][:, None]))
                chunks.append(values[rows, cols])
                owners.append(rows+start)
            yield 0, grouped(np.concatenate(chunks), np.concatenate(owners))
    else:
        for col in range(data[name].shape[1]):
            yield col, grouped(data[name][:, col], np.arange(n))


def spill(data, name, folder, languages, errors):
    """Store compact pair numbers by partition, sharing unchanged streams across arms."""
    hot, sources = set(), Counter()
    buffer = []
    n = len(data)

    def flush():
        values = np.asarray(buffer, dtype=np.uint64)
        shards = values % 64
        for shard in np.unique(shards):
            with (folder / f'{name}-{shard}').open('ab') as file:
                values[shards == shard].tofile(file)
        buffer.clear()

    for col, groups in buckets(data, name):
        for value, members in groups:
            if len(members) > HOT_LIMIT:
                hot.add((col, value))
                sources.update(languages[i] for i in members)
                sources['scan_error'] += sum(errors[i] for i in members)
                continue
            buffer.extend(a*n+b for a, b in combinations(members, 2))
            if len(buffer) >= 100000:
                flush()
    flush()
    return hot, sources


def pairs(folder, names, shards=range(64)):
    for shard in shards:
        arrays = []
        for name in names:
            path = folder / f'{name}-{shard}'
            arrays.append(np.fromfile(path, dtype=np.uint64) if path.exists() else np.empty(0, dtype=np.uint64))
        values, counts = np.unique(np.concatenate(arrays), return_counts=True)
        single = (counts == 1) & np.isin(values, arrays[1])
        yield from zip(values.tolist(), single.tolist())


def profile(values):
    return {k: dict(median=round(float(a), 3), p95=round(float(b), 3))
            for k, (a, b) in zip(TIMES, np.percentile(values, [50, 95], axis=0).T)}


def controlled(data, docs, pool, args, hot):
    order = list(range(len(docs)))
    random.Random(args.seed).shuffle(order)
    jobs = []
    for lang in sorted(set(r[1] for r in docs)):
        ids = [i for i in order if docs[i][1] == lang]
        size = min(len(ids)//2, args.samples)
        jobs.extend((i, docs[i], docs[j], args.window, args.cap) for i, j in zip(ids[:size], ids[size:]))
    results = defaultdict(lambda: defaultdict(dict))
    for i, variants in pool.map(control, jobs, buffersize=2*args.workers):
        language = docs[i][1]
        for kind, changed in variants.items():
            hits = {}
            for name, blob in changed.items():
                frag = name in ('global32', 'window')
                a = data[name][i]
                b = np.frombuffer(blob, dtype='>u8')
                if frag:
                    hits[name] = any((0, int(v)) not in hot[name]
                                     for v in set(a[:data[name+'_size'][i]]) & set(b))
                else:
                    hits[name] = any((j, int(a[j])) not in hot[name] for j in np.flatnonzero(a == b))
            for config, names in CONFIGS.items():
                for lang in ('all', language):
                    row = results[config][lang].setdefault(kind, dict(hits=0, total=0))
                    row['total'] += 1
                    row['hits'] += any(hits[k] for k in names)
    return results


class Components:
    def __init__(self, n):
        self.parent = list(range(n))

    def root(self, i):
        while i != self.parent[i]:
            self.parent[i] = self.parent[self.parent[i]]
            i = self.parent[i]
        return i

    def link(self, a, b):
        a, b = self.root(a), self.root(b)
        self.parent[max(a, b)] = min(a, b)


def evaluate(folder, docs, lines, errors, args, hot, controls):
    n = len(docs)
    langs = [lang for _, lang in docs]
    population = Counter(langs)
    population['all'] = n
    totals = {k: defaultdict(Counter) for k in CONFIGS}
    unions = {k: Components(n) for k in CONFIGS}
    union = Components(n)
    samples = defaultdict(list)
    rng = random.Random(args.seed)

    @lru_cache(maxsize=128)
    def grams(i):
        return np.fromfile(folder / f'g{i}', dtype=np.uint64)

    @lru_cache(maxsize=32768)
    def containment(a, b):
        x, y = grams(a), grams(b)
        return len(np.intersect1d(x, y, assume_unique=True))/min(len(x), len(y))

    # Traverse corresponding partitions together to reuse the containment calculation.
    partitions = ((name, pairs(folder, columns, [shard]))
                  for shard in range(64) for name, columns in CONFIGS.items())
    for config, it in partitions:
        for number, single in it:
            a, b = divmod(number, n)
            bounded = lines[a]*lines[b] > 16_000_000
            score = containment(a, b) if args.verify_pairs else None
            if score is not None and score >= .8:
                unions[config].link(a, b)
                union.link(a, b)
            for lang in dict.fromkeys(('all', langs[a], langs[b])):
                row = totals[config][lang]
                row['nominated_pairs'] += 1
                row['single_skel_pairs'] += single
                row['bounded'] += bounded
                row['single_scan_error'] += single and (errors[a] or errors[b])
                if score is not None:
                    row['near_pairs'] += score >= .8
                    row['single_below_threshold'] += single and score < .8
                    row['bounded_zero_grams'] += bounded and not score
                    row['bounded_low'] += bounded and score < .05
                if config == 'baseline_r4' and bounded and lang != 'all':
                    # Uniform reservoir per language for optional line-role replay.
                    j = rng.randrange(row['bounded'])
                    sample = samples[lang]
                    if len(sample) < args.guard_samples:
                        sample.append((a, b, score))
                    elif j < args.guard_samples:
                        sample[j] = (a, b, score)
    result = {}
    for config, names in CONFIGS.items():
        by_lang = {}
        for lang, size in population.items():
            row = totals[config][lang]
            total, single = row['nominated_pairs'], row['single_skel_pairs']
            result_row = dict(row, nominated_pairs=total, single_skel_pairs=single,
                              single_skel_ratio=single/total if total else None,
                              controlled=controls[config].get(lang, {}))
            if args.verify_pairs:
                extra = sum(unions[config].root(i) != i for i in range(n) if lang in ('all', langs[i]))
                result_row.update(extra=extra, p=extra/size,
                                  single_false_rate=row['single_below_threshold']/single if single else None,
                                  near_pair_rate=row['near_pairs']/total if total else None)
            by_lang[lang] = result_row
        result[config] = dict(**by_lang.pop('all'), by_language=by_lang,
                              hot_buckets=sum(len(hot[k]) for k in names))
    extra = sum(union.root(i) != i for i in range(n))
    return dict(configs=result, union_extra=extra if args.verify_pairs else None,
                union_p=extra/n if args.verify_pairs else None, guard_sample=samples)


def run(inputs, folder, args):
    names = sorted({k for columns in CONFIGS.values() for k in columns})
    sizes = dict(global32=32, window=args.cap)
    fields = [(k, 'u8', (sizes.get(k, 14 if k.startswith('logic') else 16),)) for k in names]
    fields += [(k+'_size', 'u1') for k in sizes]
    data = np.memmap(folder/'streams', dtype=fields, mode='w+', shape=(len(inputs),))
    times = np.empty((len(inputs), len(TIMES)))
    docs, lines, errors = [], [], []
    jobs = ((doc, args.window, args.cap, folder/f'g{i}' if args.verify_pairs else None)
            for i, doc in enumerate(inputs))
    with ProcessPoolExecutor(args.workers) as pool:
        for i, result in enumerate(pool.map(read_doc, jobs, chunksize=2, buffersize=2*args.workers)):
            if result is None:
                continue
            parts, timing, length, error = result
            j = len(docs)
            if args.verify_pairs and i != j:
                (folder/f'g{i}').rename(folder/f'g{j}')
            docs.append(inputs[i])
            lines.append(length)
            errors.append(error)
            times[j] = timing
            for name, blob in parts.items():
                values = np.frombuffer(blob, dtype='>u8')
                data[name][j, :len(values)] = values
                if name in sizes:
                    data[name+'_size'][j] = len(values)
        if not docs:
            raise ValueError('No readable documents')
        data = data[:len(docs)]
        languages = [lang for _, lang in docs]
        hot, sources = {}, {}
        for name in names:
            hot[name], sources[name] = spill(data, name, folder, languages, errors)
        controls = controlled(data, docs, pool, args, hot)
    timings = {}
    for lang in ['all', *sorted(set(languages))]:
        indices = [i for i, l in enumerate(languages) if lang in ('all', l)]
        timings[lang] = dict(documents=len(indices), scan_errors=sum(errors[i] for i in indices),
                             cpu_ms=profile(times[indices]))
    return dict(documents=len(docs), skipped=len(inputs)-len(docs), seed=args.seed, hot_limit=HOT_LIMIT,
                window=args.window, cap=args.cap, timing=timings, hot_postings=sources,
                scope='Cross-language pairs count once globally and once per involved language. '
                      'p uses components at logic 5-gram containment >=0.8, keeping first in input. '
                      'Unnominated pairs unknown. Guard sample indices refer to readable documents.',
                **evaluate(folder, docs, lines, errors, args, hot, controls))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('directory', type=Path)
    parser.add_argument('--manifest', type=Path, help='Ordered JSON array of {path, language}')
    parser.add_argument('--samples', type=int, default=20, help='Original/donor pairs per language')
    parser.add_argument('--seed', type=int, default=20261219)
    parser.add_argument('--workers', type=int, default=4)
    parser.add_argument('--cap', type=int, choices=(32, 64), default=32)
    parser.add_argument('--window', type=int, default=WINDOW)
    parser.add_argument('--scratch-dir', type=Path)
    parser.add_argument('--verify-pairs', action='store_true', help='Cache sorted 5-grams on disk to estimate p')
    parser.add_argument('--guard-samples', type=int, default=20)
    args = parser.parse_args()
    if args.manifest:
        inputs = [(args.directory / r['path'], r['language'] or 'Unknown')
                  for r in json.loads(args.manifest.read_text(encoding='utf-8'))]
    else:
        inputs = [(p, LANGUAGES.get(p.suffix.lower(), 'Unknown'))
                  for p in sorted(args.directory.rglob('*')) if p.is_file()]
    if not inputs or min(args.window, args.workers) < 1 or min(args.guard_samples, args.samples) < 0:
        parser.error('Check inputs, window, workers and sample counts')
    with TemporaryDirectory(dir=args.scratch_dir) as scratch:
        print(json.dumps(run(inputs, Path(scratch), args), indent=2))


if __name__ == '__main__':
    main()
