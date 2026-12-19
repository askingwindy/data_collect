"""Discover long native RFC candidates from the official numbered index."""
import argparse
import json
from pathlib import Path
import sys

if not __package__:
    sys.path.insert(0,str(Path(__file__).resolve().parents[1]))

from datacollect.rfc_discovery import discover


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output',type=Path,required=True)
    parser.add_argument('--limit',type=int,default=4,help='Maximum full native texts requested, including failures')
    parser.add_argument('--min-pages',type=int,default=60,help='Discovery ranking hint only')
    parser.add_argument('--min-bytes',type=int,default=128000,help='Discovery size hint only; final token rules are unchanged')
    parser.add_argument('--numbers',type=int,nargs='+',help='Explicit numbered diagnostic probe instead of automatic page ranking')
    parser.add_argument('--exclude-manifest',type=Path,nargs='*',default=[])
    parser.add_argument('--register',action='store_true',help='Explicitly register the resulting manifest in the configured MySQL')
    args = parser.parse_args()
    report = discover(args.output,limit=args.limit,min_pages=args.min_pages,min_bytes=args.min_bytes,
                      numbers=args.numbers,exclude_manifests=args.exclude_manifest,register=args.register)
    print(json.dumps(report,ensure_ascii=False,indent=2))
    return 1 if report['register_errors'] or any(r['status'] in ('error','index_error','index_missing') for r in report['observations']) else 0


if __name__ == '__main__':
    raise SystemExit(main())
