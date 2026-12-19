"""Read part-*.jsonl independently. Write only aggregate evidence and sample IDs.

python3 -m venv .venv-verify
.venv-verify/bin/pip install datatrove numpy tokenizers spacy 'xxhash<4'
.venv-verify/bin/python scripts/verify_delivery_datatrove.py delivery/batch/data work/audit
"""
import argparse
from collections import defaultdict
from hashlib import sha256
from importlib.metadata import version
import json
from pathlib import Path
import struct
from tempfile import TemporaryDirectory


def records(parts, ids, first, copies):
    for part in parts:
        with part.open(encoding='utf-8') as stream:
            for line_no, line in enumerate(stream, 1):
                row = json.loads(line)
                if (not isinstance(row, dict) or not isinstance(row.get('id'), str)
                        or not row['id'].strip() or row['id'] in ids
                        or not isinstance(row.get('text'), str) or not row['text'].strip()):
                    raise ValueError(f'{part.name}:{line_no} invalid text or missing/duplicate ID')
                index = len(ids)
                ids[row['id']] = index
                original = first.setdefault(sha256(row['text'].encode()).digest(), index)
                if original != index:
                    copies[index] = original
                yield row['id'], row['text']


def summary(groups, ids, top):
    ordered = sorted(groups, key=lambda g: (-len(g), min(g)))
    both = sum(map(len, ordered))
    extra = both - len(ordered)
    return dict(clusters=len(ordered), largest=len(ordered[0]) if ordered else 0,
                extra=extra, involved=both, extra_rate=extra / len(ids), involved_rate=both / len(ids),
                top=[dict(size=len(g), ids=[ids[i] for i in sorted(g)]) for g in ordered[:top]])


def aggregate(ids, copies, clusters, top):
    # Combine exact and MinHash edges once, even for texts without a single shingle.
    parent = {}

    def root(i):
        while i in parent:
            i = parent[i]
        return i

    for members in clusters:
        for i in members[1:]:
            parent[i] = members[0]
    for copy, original in copies.items():
        a, b = root(copy), root(original)
        if a != b:
            parent[a] = b
    merged = defaultdict(list)
    for i in set(parent) | set(parent.values()):
        merged[root(i)].append(i)
    return dict(rows=len(ids), unique_texts=len(ids)-len(copies), exact_duplicates=len(copies),
                exact_rate=len(copies)/len(ids), minhash=summary(clusters, ids, top),
                residual=summary(merged.values(), ids, top))


def verify(parts, scratch, params, top):
    from datatrove.data import Document
    from datatrove.pipeline.dedup.minhash import (
        MinhashConfig, MinhashDedupSignature, MinhashDedupBuckets, MinhashDedupCluster)

    config = MinhashConfig(**params)
    sig, pairs, out = (str(scratch / name) for name in ('sig', 'pairs', 'out'))
    ids, first, copies = {}, {}, {}
    docs = (Document(id=key, text=text) for key, text in records(parts, ids, first, copies))
    MinhashDedupSignature(sig, config=config).run(docs)
    if not ids:
        raise ValueError('No records in input shards')
    first.clear()
    buckets = MinhashDedupBuckets(sig, pairs, config=config)
    for rank in range(config.num_buckets):
        buckets.run(rank=rank, world_size=config.num_buckets)
    MinhashDedupCluster(pairs, out, config=config, save_cluster_id=True).run()
    # One signature worker. Each little-endian pair is (input ordinal, cluster ID).
    groups = defaultdict(list)
    path = Path(out) / '000000.clusters'
    if path.exists():
        for index, group in struct.iter_unpack('<II', path.read_bytes()):
            groups[group].append(index)
    report = aggregate(list(ids), copies, list(groups.values()), top)
    signed = (Path(sig) / 'bucket_000/00000.minhash.sig').stat().st_size // (8*config.hashes_per_bucket+4)
    report.update(parts=len(parts), datatrove=version('datatrove'), config=params, unsigned_rows=len(ids)-signed)
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('directory', type=Path)
    parser.add_argument('output', type=Path)
    parser.add_argument('--n-grams', type=int, default=5)
    parser.add_argument('--num-buckets', type=int, default=14)
    parser.add_argument('--hashes-per-bucket', type=int, default=8)
    parser.add_argument('--top-n', type=int, default=20)
    parser.add_argument('--max-dup-rate', type=float, default=.02)
    parser.add_argument('--metric', choices=['extra_rate', 'involved_rate'], default='extra_rate')
    args = parser.parse_args(argv)
    parts = sorted(args.directory.glob('part-*.jsonl'))
    params = dict(n_grams=args.n_grams, num_buckets=args.num_buckets, hashes_per_bucket=args.hashes_per_bucket)
    if not parts or min(params.values()) < 1 or args.top_n < 0 or not 0 <= args.max_dup_rate <= 1:
        parser.error('Expected part-*.jsonl, positive MinHash dimensions, top-n >= 0 and rate in [0,1]')
    if args.output.resolve().is_relative_to(args.directory.resolve()):
        parser.error('Keep reports outside the shard directory')
    args.output.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=args.output) as tmp:
        report = verify(parts, Path(tmp), params, args.top_n)
    exceeded = report['residual'][args.metric] > args.max_dup_rate
    report.update(metric=args.metric, max_dup_rate=args.max_dup_rate, exceeded=exceeded)
    result = json.dumps(report, ensure_ascii=False, indent=2)
    (args.output / 'report.json').write_text(result+'\n', encoding='utf-8')
    print(result)
    return int(exceeded)


if __name__ == '__main__':
    raise SystemExit(main())
