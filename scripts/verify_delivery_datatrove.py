"""Read internal or customer JSONL shards independently. Write only aggregate evidence and sample IDs.

python3 -m venv .venv-verify
.venv-verify/bin/pip install datatrove numpy tokenizers spacy 'xxhash<4'
.venv-verify/bin/python scripts/verify_delivery_datatrove.py delivery/batch/data work/audit
"""
import argparse
from functools import lru_cache
from itertools import combinations, groupby
import re
from collections import Counter, defaultdict
from hashlib import sha256
from importlib.metadata import version
import json
from pathlib import Path, PurePosixPath
import struct
from tempfile import TemporaryDirectory


def _unique_fields(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError('Duplicate JSON key')
    return obj


def _invalid_number(value):
    raise ValueError('Non-finite JSON number')


def _read_row(line):
    return json.loads(line.decode('utf-8'), object_pairs_hook=_unique_fields, parse_constant=_invalid_number)


def records(parts, ids, first, copies, positions=None, identities=None, diagnostics=None):
    for part in parts:
        with part.open('rb') as stream:
            for line_no, line in enumerate(stream, 1):
                row = _read_row(line)
                if (not isinstance(row, dict) or not isinstance(row.get('id'), str)
                        or not row['id'].strip() or (not isinstance(ids, list) and row['id'] in ids)
                        or not isinstance(row.get('text'), str) or not row['text'].strip()):
                    raise ValueError(f'{part.name}:{line_no} invalid text or missing/duplicate ID')
                if positions is not None:
                    if row['id'] != sha256(row['text'].encode()).hexdigest():
                        raise ValueError(f'{part.name}:{line_no} body SHA-256 mismatch')
                    positions.append((part, stream.tell() - len(line)))
                    identities.append(_identity(row))
                    if diagnostics:
                        declared = row['meta'].get('token_count')
                        if (type(declared) is not int or declared < 32000 or
                                len(diagnostics.tokenizer.encode(row['text'], add_special_tokens=False).ids) != declared):
                            raise ValueError(f'{part.name}:{line_no} invalid full body Token count')
                        diagnostics.add(row, identities[-1])
                index = len(ids)
                if isinstance(ids, list):
                    ids.append(row['id'])
                else:
                    ids[row['id']] = index
                original = first.setdefault(sha256(row['text'].encode()).digest(), index)
                if original != index:
                    copies[index] = original
                yield row['id'], row['text']


def summary(edges, ids, top, identities=None):
    # Deterministic maximal independent set. A rejected neighbour cannot reject again.
    neighbors = defaultdict(set)
    for i, j in edges:
        neighbors[i].add(j)
        neighbors[j].add(i)
    rejected = set()
    groups = []
    preferred = set()
    if identities:
        for group in neighbors.values():
            by_project = defaultdict(list)
            for index in group:
                project, number = identities[index]
                if number:
                    by_project[project].append(index)
            for same_project in by_project.values():
                if len(same_project) > 1:
                    preferred.update(same_project)
    for n in sorted(neighbors, key=lambda i: (i not in preferred, ids[i])):
        if n in rejected:
            continue
        direct = neighbors[n] - rejected
        if direct:
            rejected.update(direct)
            groups.append([n, *sorted(direct)])
    ordered = sorted(groups, key=lambda g: (-len(g), min(g)))
    return dict(clusters=len(ordered), largest=len(ordered[0]) if ordered else 0,
                extra=len(rejected), involved=len(neighbors), extra_rate=len(rejected) / len(ids),
                involved_rate=len(neighbors) / len(ids),
                top=[dict(size=len(g), ids=[ids[i] for i in g]) for g in ordered[:top]])


def aggregate(ids, copies, verified, top, identities=None):
    edges = set(map(tuple, verified))
    return dict(rows=len(ids), unique_texts=len(ids)-len(copies), exact_duplicates=len(copies),
                exact_rate=len(copies)/len(ids), minhash=summary(edges, ids, top, identities),
                residual=summary(edges | set(copies.items()), ids, top, identities))


def _identity(row):
    source = row['meta']['source']
    pr = re.fullmatch(r'GitHub PR: ([\w.-]+/[\w.-]+)#([1-9][0-9]*)', source)
    repo = re.fullmatch(r'GitHub: ([\w.-]+/[\w.-]+) \([a-f0-9]{12}\) 仓库级序列', source)
    if not (pr or repo):
        raise ValueError('Invalid repository or PR identity in shard')
    return (pr or repo)[1].lower(), int(pr[2]) if pr else None


def _candidates(path, width):
    # Signature buckets are sorted. Enumerate direct collisions rather than assigning
    # a cluster ID, which would incorrectly imply that every member pair matches.
    record = struct.Struct(f'<{width}sI')
    with path.open('rb') as stream:
        rows = (record.unpack(buf) for buf in iter(lambda: stream.read(record.size), b''))
        for _, group in groupby(rows, key=lambda entry: entry[0]):
            yield from combinations((entry[1] for entry in group), 2)


def _exempt(left, right):
    return left[0] == right[0] and left[1] is not None and right[1] is not None and left[1] != right[1]


def _hit(common, left, right):
    return bool(common and (common * 100 >= 88 * (left + right - common)
                            or common * 10 >= 7 * min(left, right)))


def _cross_line_observation(common, left, right, left_identity, right_identity):
    # Independently apply the scope rule to identities parsed from final files.
    return (left_identity[1] is None) != (right_identity[1] is None) and bool(
        common * 100 < 88 * (left + right - common) and
        common * 10 >= 7 * min(left, right) and min(left, right))


def _overlap_detail(a, b, common, left, right):
    return dict(left_index=a, right_index=b, shared=common, left_windows=left, right_windows=right,
                jaccard=common/(left + right - common) if left + right > common else 0,
                containment=common/min(left, right) if min(left, right) else 0,
                reason='cross_line_containment_observation')


def _check(candidates, positions, identities, observations=None):
    @lru_cache(maxsize=8)
    def windows(index):
        path, offset = positions[index]
        with path.open('rb') as stream:
            stream.seek(offset)
            words = re.findall(r'\w+', _read_row(stream.readline())['text'])
        return {tuple(words[i:i+5]) for i in range(len(words)-4)}

    verified, skipped = set(), 0
    for a, b in candidates:
        if _exempt(identities[a], identities[b]):
            skipped += 1
            continue
        left, right = windows(a), windows(b)
        common = len(left & right)
        if _hit(common, len(left), len(right)):
            if _cross_line_observation(common, len(left), len(right), identities[a], identities[b]):
                if observations is not None:
                    observations[a, b] = _overlap_detail(a, b, common, len(left), len(right))
            else:
                verified.add((a, b))
    return verified, skipped


def _all_pairs(positions, identities, ids, nominated, top, observations=None):
    """Small independent audits only. Count exact shared word tuples, including exempt pairs."""
    vocabulary, postings, sizes = {}, {}, []
    for i, (path, offset) in enumerate(positions):
        with path.open('rb') as stream:
            stream.seek(offset)
            row = _read_row(stream.readline())
        if (row['id'] != ids[i] or _identity(row) != identities[i]
                or sha256(row['text'].encode()).hexdigest() != ids[i]):
            raise ValueError('Shard changed during pair verification')
        # Lossless integer encoding, no truncated fingerprints or probabilistic decisions.
        words = [vocabulary.setdefault(w, len(vocabulary)) for w in re.findall(r'\w+', row['text'])]
        grams = set(zip(words, words[1:], words[2:], words[3:], words[4:]))
        sizes.append(len(grams))
        bit = 1 << i
        for gram in grams:
            postings[gram] = postings.get(gram, 0) | bit
    # Equal posting lists contribute the same number of shared grams to every pair.
    shared = Counter()
    frequencies = Counter(postings.values())
    del vocabulary, postings
    for mask, count in frequencies.items():
        if mask.bit_count() < 2:
            continue
        indices = []
        while mask:
            bit = mask & -mask
            indices.append(bit.bit_length()-1)
            mask ^= bit
        for pair in combinations(indices, 2):
            shared[pair] += count
    hits, exempt_hits, observed, exempt_count = set(), set(), set(), 0
    for a, b in combinations(range(len(ids)), 2):
        exempt = _exempt(identities[a], identities[b])
        exempt_count += exempt
        if _hit(shared[a, b], sizes[a], sizes[b]):
            if exempt:
                exempt_hits.add((a, b))
            elif _cross_line_observation(shared[a, b], sizes[a], sizes[b], identities[a], identities[b]):
                observed.add((a, b))
                if observations is not None:
                    observations[a, b] = _overlap_detail(a, b, shared[a, b], sizes[a], sizes[b])
            else:
                hits.add((a, b))
    total = len(ids) * (len(ids)-1) // 2
    missed = (hits | observed) - nominated

    def diagnostic(pair):
        a, b = pair
        common = shared[pair]
        return dict(left=ids[a], right=ids[b], shared=common, left_windows=sizes[a],
                    right_windows=sizes[b], jaccard=common/(sizes[a]+sizes[b]-common),
                    containment=common/min(sizes[a], sizes[b]), exempt=pair in exempt_hits,
                    nominated=pair in nominated, automatic_duplicate=pair in hits,
                    observation=pair in observed, reason=('cross_line_containment_observation' if pair in observed else
                                                          'same_project_pr' if pair in exempt_hits else 'similarity_threshold'))

    def _pr_overlap_breakdown(hits_set):
        if not hits_set:
            return dict(pairs=0, involved=0, by_project={}, scope='Diagnostic only; not merged or rejected automatically.')
        by_project = defaultdict(list)
        texts = {}
        def split_sections(idx):
            if idx not in texts:
                p, off = positions[idx]
                with p.open('rb') as stream:
                    stream.seek(off)
                    body = _read_row(stream.readline())['text']
                marker = '\n\n## 变更后的文件\n'
                head, sep, tail = body.rpartition(marker)
                def grams(chunk):
                    ws = re.findall(r'\w+', chunk)
                    return {tuple(ws[i:i+5]) for i in range(max(0, len(ws)-4))}
                texts[idx] = (grams(head) if sep else grams(''), grams(tail) if sep else grams(body))
            return texts[idx]
        for a, b in sorted(hits_set):
            proj = identities[a][0]
            h_a, t_a = split_sections(a)
            h_b, t_b = split_sections(b)
            def cont(x, y):
                return len(x & y) / min(len(x), len(y)) if min(len(x), len(y)) else 0.0
            common = shared[a, b]
            by_project[proj].append(dict(
                left=ids[a], right=ids[b],
                left_pr=identities[a][1], right_pr=identities[b][1],
                containment=common / min(sizes[a], sizes[b]),
                jaccard=common / (sizes[a] + sizes[b] - common),
                earlier_sections_containment=round(cont(h_a, h_b), 4),
                post_file_section_containment=round(cont(t_a, t_b), 4),
            ))
        return dict(
            pairs=len(hits_set),
            involved=len({i for pair in hits_set for i in pair}),
            by_project={k: v for k, v in sorted(by_project.items())},
            scope='Diagnostic only; groups same-repo distinct-PR pairs exceeding threshold by section.',
        )

    details = sorted(map(diagnostic, hits | exempt_hits | observed),
                     key=lambda d: (-d['containment'], -d['jaccard'], d['left'], d['right']))
    return hits, dict(possible_pairs=total, compared_pairs=total-exempt_count, exempt_pairs=exempt_count,
                      threshold_hits=len(hits | observed), automatic_duplicate_hits=len(hits),
                      cross_line_observation_hits=len(observed), missed_by_minhash=len(missed),
                      automatic_missed_by_minhash=len(hits - nominated),
                      missed_ids=[[ids[a], ids[b]] for a, b in sorted(missed)[:top]],
                      exempt_threshold_hits=len(exempt_hits),
                      exempt_involved=len({i for pair in exempt_hits for i in pair}),
                      same_project_pr_overlap=_pr_overlap_breakdown(exempt_hits),
                      threshold_pairs=details[:top], omitted_pairs=max(0, len(details)-top),
                      exempt_ids=[[ids[a], ids[b]] for a, b in sorted(exempt_hits)[:top]],
                      without_exemption=summary(hits | exempt_hits | observed, ids, top))


def _file_bodies(row, paths, project, is_pr):
    """Read the exact terminal file sequence backwards, ignoring headings in earlier prose."""
    text = row['text']
    end = len(text)
    if not text.endswith('\n'):
        raise ValueError('missing_final_newline')
    end -= 1
    bodies = []
    for path in reversed(paths):
        start = text.rfind('\n', 0, end)
        ticks = text[start+1:end]
        if start < 0 or not re.fullmatch(r'`{3,}', ticks):
            raise ValueError('unclosed_fence')
        heading = ('### ' if is_pr else '## 文件: ') + path
        ext = PurePosixPath(path).suffix[1:]
        marker = '\n\n' + heading + '\n\n' + ticks + (ext if re.fullmatch(r'[\w+-]+', ext) else '') + '\n'
        pos = text.rfind(marker, 0, start+1)
        if pos < 0:
            raise ValueError('missing_file_heading_or_fence')
        body = text[pos+len(marker):start+1]
        if not body.strip() or ticks in body:
            raise ValueError('ambiguous_fence')
        bodies.append(body)
        end = pos
    if is_pr:
        if not text.endswith('\n\n## 变更后的文件', 0, end):
            raise ValueError('missing_final_file_section')
    else:
        listing = project.split('/')[1] + '/\n' + '\n'.join('    ' + path for path in paths)
        ticks = '`' * max(3, max((len(m[0])+1 for m in re.finditer(r'`+', listing)), default=0))
        expected = (f'# 仓库: {project}\n\n## 目录结构（深度优先遍历顺序，即下文各文件的顺序）'
                    f'\n\n{ticks}\n{listing}\n{ticks}')
        if text[:end] != expected:
            raise ValueError('directory_or_file_order_mismatch')
    return reversed(bodies)


class FileDiagnostics:
    """Count repeated rendered file payloads only. No effect on whole-text decisions."""
    def __init__(self, tokenizer):
        self.tokenizer = tokenizer
        self.bodies = {}
        self.coverage = {line:dict(rows=0, listed_files=0, measured_files=0, unmeasured_files=0,
                                   rows_without_files=0, unmeasured_rows=0) for line in ('repo','pr')}
        self.errors = Counter()

    def add(self, row, identity):
        project, number = identity
        line = 'pr' if number else 'repo'
        role = 'post-file' if number else 'file'
        coverage = self.coverage[line]
        coverage['rows'] += 1
        paths = []
        try:
            assembly = row['meta'].get('assembly') or {}
            if not isinstance(assembly, dict):
                raise ValueError('missing_parts')
            parts = assembly.get('parts')
            if not isinstance(parts, list) or not parts or any(not isinstance(p, dict) for p in parts):
                raise ValueError('missing_parts')
            paths = [p.get('path') for p in parts if p.get('role') == role]
            coverage['listed_files'] += len(paths)
            if (any(not isinstance(p, str) or not p or '\n' in p for p in paths)
                    or sorted(set(paths)) != paths):
                raise ValueError('invalid_paths')
            if number:
                if assembly.get('method') != 'pull-request' or not any(p.get('role') == 'pr-body' for p in parts):
                    raise ValueError('invalid_pr_assembly')
                if not paths:
                    if '\n## 变更后的文件\n' in row['text']:
                        raise ValueError('unlisted_files')
                    coverage['rows_without_files'] += 1
                    return
            elif (assembly.get('method') != 'repo-level' or len(parts) != len(paths)
                  or assembly.get('files_included') != len(paths)):
                raise ValueError('invalid_repo_assembly')
            owner = row['meta']['source'].split(': ', 1)[1].split(' ', 1)[0]
            bodies = _file_bodies(row, paths, owner, bool(number))
        except ValueError as exc:
            coverage['unmeasured_files'] += len(paths)
            coverage['unmeasured_rows'] += 1
            self.errors[str(exc)] += 1
            return
        for body in bodies:
            digest = sha256(body.encode()).digest()
            if digest not in self.bodies:
                count = len(self.tokenizer.encode(body, add_special_tokens=False).ids)
                self.bodies[digest] = [count, project, 0, 0]
            counts = self.bodies[digest]
            if project != counts[1]:
                counts[1] = None
            counts[3 if number else 2] += 1
            coverage['measured_files'] += 1

    def report(self):
        total = tokens = duplicate = repeated = cross_line = cross_pairs = cross_tokens = 0
        across_projects = across_project_files = across_project_tokens = 0
        for cost, project, repos, prs in self.bodies.values():
            n = repos + prs
            total += n
            tokens += cost * n
            duplicate += n - 1
            repeated += cost * (n - 1)
            if repos and prs:
                cross_line += 1
                cross_pairs += repos * prs
                cross_tokens += cost
            if project is None:
                across_projects += 1
                across_project_files += n
                across_project_tokens += cost * n
        return dict(coverage=self.coverage, unmeasured_reasons=dict(self.errors), measured_files=total,
                    unique_files=len(self.bodies), extra_files=duplicate, extra_rate=duplicate/total if total else None,
                    file_tokens=tokens, extra_file_tokens=repeated,
                    extra_file_token_rate=repeated/tokens if tokens else None,
                    cross_line_shared_bodies=cross_line, cross_line_equal_pairs=cross_pairs,
                    cross_line_shared_unique_tokens=cross_tokens, cross_project_shared_bodies=across_projects,
                    cross_project_involved_files=across_project_files, cross_project_involved_tokens=across_project_tokens,
                    scope='Diagnostic only. Exact rendered file payloads including final LF. '
                          'Count one extra per occurrence after the first, including repeats within one sample and '
                          'different PRs. Divide by measured file occurrences or their individually encoded tokens. '
                          'Exclude titles, diffs, fences and unmeasured files. No sample removal or acceptance metric.')


def _pair_scopes(identities, nominated, verified, exact, business, observations=()):
    repos = sum(number is None for _, number in identities)
    prs = len(identities)-repos
    scopes = dict(repo_repo=repos*(repos-1)//2, pr_pr=prs*(prs-1)//2, cross_line=repos*prs)
    result = {line:dict(possible_pairs=n, nominated_pairs=0, exempt_pairs=0, compared_pairs=0,
                        threshold_hits=0, observation_pairs=0, exact_pairs=0, business_duplicate_pairs=0, duplicate_pairs=0)
              for line, n in scopes.items()}
    observations = set(observations)
    for a,b in nominated | exact | business | observations:
        left, right = identities[a], identities[b]
        i, j = left[1], right[1]
        key = 'pr_pr' if i and j else 'cross_line' if i or j else 'repo_repo'
        stats = result[key]
        if (a,b) in nominated:
            stats['nominated_pairs'] += 1
            exempt = left[0] == right[0] and i and j and i != j
            stats['exempt_pairs' if exempt else 'compared_pairs'] += 1
        stats['threshold_hits'] += (a,b) in verified or (a,b) in observations
        stats['observation_pairs'] += (a,b) in observations
        stats['exact_pairs'] += (a,b) in exact
        stats['business_duplicate_pairs'] += (a,b) in business
        stats['duplicate_pairs'] += (a,b) in verified or (a,b) in exact or (a,b) in business
    return result


def _duplicates(values):
    groups = defaultdict(list)
    for index, value in enumerate(values):
        groups[value].append(index)
    return {pair for group in groups.values() if len(group) > 1 for pair in combinations(group, 2)}


def verify(parts, scratch, params, top, tokenizer=None, *, all_pairs=False):
    from datatrove.data import Document
    from datatrove.pipeline.dedup.minhash import MinhashConfig, MinhashDedupSignature

    config = MinhashConfig(**params)
    sig = scratch / 'sig'
    diagnostics = None
    if tokenizer is not None:
        from tokenizers import Tokenizer
        settings = json.loads(Path(tokenizer).read_text(encoding='utf-8'))
        settings.update(truncation=None, padding=None)
        counter = Tokenizer.from_str(json.dumps(settings, ensure_ascii=False))
        diagnostics = FileDiagnostics(counter if hasattr(counter, 'encode') else counter.compile())
    ids, first, copies, positions, identities = [], {}, {}, [], []
    docs = (Document(id=key, text=text) for key, text in
            records(parts, ids, first, copies, positions, identities, diagnostics))
    MinhashDedupSignature(str(sig), config=config).run(docs)
    if not ids:
        raise ValueError('No records in input shards')
    first.clear()
    width = config.hashes_per_bucket * struct.calcsize('<' + config.hash_config.struct_format)
    candidates = set()
    for band in range(config.num_buckets):
        path = sig / f'bucket_{band:03d}/00000.minhash.sig'
        candidates.update((min(a,b), max(a,b)) for a,b in _candidates(path, width))
    exhaustive = None
    observations = {}
    if all_pairs:
        hits, exhaustive = _all_pairs(positions, identities, ids, candidates, top, observations)
        verified = hits & candidates
        skipped = sum(_exempt(identities[a], identities[b]) for a, b in candidates)
    else:
        verified, skipped = _check(candidates, positions, identities, observations)
        hits = verified
    report = aggregate(ids, copies, verified, top, identities)
    exact, business = _duplicates(ids), _duplicates(identities)
    errors = []
    if exact:
        errors.append('duplicate_body_id')
    if business:
        errors.append('duplicate_repository_or_pr')
    report.update(exact=summary(exact, ids, top), business=summary(business, ids, top),
                  invalid=bool(errors), errors=errors,
                  residual=summary(hits | set(observations) | exact | business, ids, top, identities),
                  automatic_residual=summary(hits | exact | business, ids, top, identities),
                  pair_scopes=_pair_scopes(identities, candidates, verified, exact, business, set(observations) & candidates),
                  cross_line_observations=dict(pairs=len(observations),
                      nominated_pairs=sum(pair in candidates for pair in observations),
                      missed_by_minhash=sum(pair not in candidates for pair in observations),
                      evidence=[dict(detail, left=ids[a], right=ids[b], nominated=(a,b) in candidates)
                                for (a,b), detail in sorted(observations.items())[:top]],
                      omitted_pairs=max(0, len(observations)-top)),
                  full_body_tokens_checked=len(ids) if diagnostics else 0,
                  file_diagnostics=diagnostics.report() if diagnostics else None)
    signed = path.stat().st_size // (width+4)
    report.update(parts=len(parts), datatrove=version('datatrove'), config=params, unsigned_rows=len(ids)-signed,
                  nominated_pairs=len(candidates), same_project_pr_exemptions=skipped,
                  verified_pairs=len(verified), scope='Exact body and business identity checks cover all rows. '
                  'Similarity checks cover direct MinHash collisions only. Unrecalled similarities are unmeasured.',
                  metric_definition='Unicode word 5-grams: Jaccard >= .88 or containment >= .70. '
                  'Unambiguous cross-line containment-only hits are observations; same-project distinct PRs are exempt. '
                  'The default 2% acceptance metric is decoded full-body exact duplicate rate.')
    if exhaustive is not None:
        report.update(all_pairs=exhaustive, scope='All rows checked for identity and exact duplicates. '
                      'Residual is the legacy diagnostic of every non-exempt threshold hit; automatic_residual excludes '
                      'cross-line containment-only observations. MinHash pair scopes describe nominations only. '
                      'Same-project distinct PR similarities are diagnostic only.')
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('directory', type=Path)
    parser.add_argument('output', type=Path)
    parser.add_argument('--n-grams', type=int, default=5)
    parser.add_argument('--num-buckets', type=int, default=14)
    parser.add_argument('--hashes-per-bucket', type=int, default=8)
    parser.add_argument('--also', action='append', type=Path, default=[], help='Another shard directory, repeatable')
    parser.add_argument('--tokenizer', type=Path, help='Recount full bodies and diagnose repeated files with local Qwen JSON')
    parser.add_argument('--all-pairs', action='store_true', help='Small audits only. Check every pair with an in-memory word index')
    parser.add_argument('--top-n', type=int, default=20)
    parser.add_argument('--max-dup-rate', type=float, default=.02)
    parser.add_argument('--metric', choices=['exact_rate', 'extra_rate', 'involved_rate'], default='exact_rate')
    args = parser.parse_args(argv)
    requested = [args.directory, *args.also]
    directories = list(dict.fromkeys(path.resolve() for path in requested))
    shards = [sorted(p for p in path.glob('*.jsonl') if p.name.startswith(('part-', '原生代码长文_')))
              for path in directories]
    if not all(shards):
        parser.error('Each input must contain part-*.jsonl or 原生代码长文_*.jsonl')
    parts = list(dict.fromkeys(part.resolve() for group in shards for part in group))
    params = dict(n_grams=args.n_grams, num_buckets=args.num_buckets, hashes_per_bucket=args.hashes_per_bucket)
    if not parts or min(params.values()) < 1 or args.top_n < 0 or not 0 <= args.max_dup_rate <= 1:
        parser.error('Expected delivery shards, positive MinHash dimensions, top-n >= 0 and rate in [0,1]')
    if any(args.output.resolve().is_relative_to(path) for path in directories):
        parser.error('Keep reports outside the shard directory')
    args.output.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=args.output) as tmp:
        report = verify(parts, Path(tmp), params, args.top_n, args.tokenizer, all_pairs=args.all_pairs)
    report.update(input_directories=len(directories), duplicate_directories_skipped=len(requested)-len(directories))
    measured_rate = report['exact_rate'] if args.metric == 'exact_rate' else report['residual'][args.metric]
    exceeded = measured_rate > args.max_dup_rate
    report.update(metric=args.metric, max_dup_rate=args.max_dup_rate, exceeded=exceeded)
    result = json.dumps(report, ensure_ascii=False, indent=2)
    (args.output / 'report.json').write_text(result+'\n', encoding='utf-8')
    print(result)
    return int(exceeded or report.get('invalid', False))


if __name__ == '__main__':
    raise SystemExit(main())
