"""Offline component evidence grouping and unchanged production-signature replay."""
import argparse
import json
from pathlib import Path
import sys

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datacollect.component_review import aggregate_evidence, replay_signatures


def read_jsonl(path):
    with path.open(encoding='utf-8') as stream:
        for line in stream:
            if line.strip():
                yield json.loads(line)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest='command', required=True)
    group = commands.add_parser('group')
    group.add_argument('--evidence', type=Path, required=True)
    group.add_argument('--inventory', type=Path, required=True)
    group.add_argument('--verified-fragments', type=Path)
    replay = commands.add_parser('replay')
    replay.add_argument('--signatures', type=Path, required=True)
    replay.add_argument('--inputs', type=Path, required=True)
    replay.add_argument('--known-positive', type=Path, help='JSON array of 0-based {left,right}')
    replay.add_argument('--workers', type=int, default=1)
    for sub in (group, replay):
        sub.add_argument('--out', type=Path, required=True)
    args = parser.parse_args()
    if args.command == 'group':
        report = aggregate_evidence(read_jsonl(args.evidence), json.loads(args.inventory.read_text()),
            json.loads(args.verified_fragments.read_text()) if args.verified_fragments else ())
    else:
        report = replay_signatures(read_jsonl(args.signatures), json.loads(args.inputs.read_text()),
            known_positive=json.loads(args.known_positive.read_text()) if args.known_positive else (),
            workers=args.workers)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    # Refuse to overwrite evidence or a prior run by accident.
    with args.out.open('x', encoding='utf-8') as stream:
        json.dump(report, stream, ensure_ascii=False, indent=1)
    print(json.dumps({k:v for k,v in report.items() if k not in
        ('observations','tasks','pairs','hot_buckets','source_component_excerpt_clusters','missing_evidence')},
        ensure_ascii=False, indent=1))


if __name__ == '__main__':
    main()
