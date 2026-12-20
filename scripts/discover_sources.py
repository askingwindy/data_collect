#!/usr/bin/env python3
"""Pin GitHub repositories, audit their inventories and optionally register one complete batch."""
import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datacollect.discovery import LIMITS, discover


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--projects', required=True, help='CSV: project,domain[,commit,upstream,tree_source,transport]')
    parser.add_argument('--output', required=True, help='Batch directory, including reusable pinned inventories')
    parser.add_argument('--tree-source', choices=['api', 'archive'], default='api')
    parser.add_argument('--transport', choices=['raw', 'archive', 'auto'],
                        help='Default follows directory source (raw for API, archive for archive trees)')
    parser.add_argument('--strategy', choices=['baseline', 'clean_controls'], default='baseline')
    parser.add_argument('--hinted-controls', type=int, default=1, help='At most this many hinted controls per project and byte band')
    parser.add_argument('--history-objects', action='append', default=[], help='Previous objects.jsonl or discovery directory; exclude selected fixed commit+path')
    parser.add_argument('--register', action='store_true', help='Register after full validation, without consuming')
    for band, count in LIMITS.items():
        parser.add_argument(f'--{band}-limit', type=int, default=count)
    args = parser.parse_args()
    limits = {band: getattr(args, band + '_limit') for band in LIMITS}
    result = discover(args.projects, args.output, transport=args.transport, tree_source=args.tree_source,
                      limits=limits, register=args.register, strategy=args.strategy,
                      hinted_controls=args.hinted_controls, history_objects=args.history_objects)
    projects = result['projects']
    print(json.dumps(dict(projects=len(projects), complete=sum(p['status'] == 'complete' for p in projects),
                          selected=sum(p['selected'] for p in projects), registered=len(result['ids']),
                          register_errors=len(result['register_errors']), report=str(Path(args.output) / 'discovery.json'))))


if __name__ == '__main__':
    main()
