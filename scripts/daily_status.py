"""Reconcile discovery evidence with the current read-only collection ledger."""
import argparse
import csv
import io
import json
from pathlib import Path
import sys

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datacollect.store import Store
from datacollect.supply_report import supply_report
from datacollect.throughput import EFFICIENCY, PROJECT_TRAFFIC, project_yield, throughput


def scancode_unavailable(store):
    """Count current candidate diagnostics, without reading original text or OSS."""
    rows = store.query("""
        SELECT kind,status,COUNT(*) AS candidates,
               SUM(CASE WHEN JSON_EXTRACT(processing_note,
                    '$.machine_screen_summary.diagnostics.scancode_unavailable.count') > 0
                   THEN CAST(JSON_UNQUOTE(JSON_EXTRACT(processing_note,
                    '$.machine_screen_summary.diagnostics.scancode_unavailable.count')) AS UNSIGNED)
                   ELSE 1 END) AS unavailable_scans
        FROM data_candidate
        WHERE JSON_EXTRACT(processing_note,
                  '$.machine_screen_summary.diagnostics.scancode_unavailable.count') > 0
           OR JSON_UNQUOTE(JSON_EXTRACT(processing_note,
                  '$.machine_screen_summary.scancode.status')) = 'unavailable'
        GROUP BY kind,status ORDER BY kind,status
    """)
    for row in rows:
        row['candidates'] = int(row['candidates'])
        row['unavailable_scans'] = int(row['unavailable_scans'])
    return dict(scope='current_candidate_ledger',
                candidates=sum(int(row['candidates']) for row in rows),
                unavailable_scans=sum(int(row['unavailable_scans']) for row in rows),
                groups=rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    scope = parser.add_mutually_exclusive_group(required=True)
    scope.add_argument('--discovery', type=Path, help='Directory containing a two-line manifest.csv')
    scope.add_argument('--registered', action='store_true', help='Count the whole MySQL queue once across batches')
    scope.add_argument('--throughput', action='store_true', help='Aggregate costs and internally verified rows in MySQL')
    scope.add_argument('--project-yield', choices=('pr', 'repo'), help='Write one line of GitHub project yields to CSV per repository')
    scope.add_argument('--scancode-unavailable', action='store_true',
                       help='Count current unavailable scanner diagnostics; no original or OSS reads')
    window = parser.add_mutually_exclusive_group()
    window.add_argument('--hours', type=int, help='Hours of completed attempts for --throughput (default 24)')
    window.add_argument('--since-report', type=Path, help='Prior --throughput reading for net output and cost interval')
    parser.add_argument('--traffic', type=Path, action='append',
                        help='Traffic JSONL or log directory from this database (repeatable; copied events count once)')
    parser.add_argument('--output', type=Path)
    args = parser.parse_args()
    if args.traffic and not (args.throughput or args.project_yield):
        parser.error('Use --traffic with --throughput or --project-yield')
    if not args.throughput and (args.hours is not None or args.since_report):
        parser.error('Use --hours or --since-report with --throughput')
    if args.hours is not None and args.hours <= 0:
        parser.error('--hours must be positive')
    if args.since_report and args.output and args.since_report.resolve() == args.output.resolve():
        parser.error('Use separate files for --since-report and --output')
    previous = json.loads(args.since_report.read_text(encoding='utf-8')) if args.since_report else None
    store = Store()
    try:
        if args.project_yield:
            output = io.StringIO(newline='')
            writer = csv.DictWriter(output, ['project', 'kind', 'scope', 'stars', 'star_band', 'registered', 'finished', 'failed', 'estimate_deferred', 'fetch_deferred', 'process_deferred',
                                             'pending_review', 'reached_min', 'reached_min_pct', 'machine_selected',
                                             'internal_verified', 'internal_verified_pct', *PROJECT_TRAFFIC, *EFFICIENCY,
                                             'traffic_note', 'machine_passed', 'status_counts',
                                             'reason_counts', 'machine_reason_counts',
                                             'machine_selected_languages'], lineterminator='\n')
            writer.writeheader()
            writer.writerows(project_yield(store, args.project_yield, traffic_paths=args.traffic))
        elif args.scancode_unavailable:
            report = scancode_unavailable(store)
        elif args.throughput:
            report = throughput(store, hours=args.hours or 24, previous=previous, traffic_paths=args.traffic)
        else:
            report = supply_report(store, args.discovery)
    finally:
        store.close()
    data = output.getvalue().rstrip('\n') if args.project_yield else json.dumps(report, ensure_ascii=False, indent=2)
    if args.output:
        args.output.write_text(data + '\n', encoding='utf-8')
    else:
        print(data)


if __name__ == '__main__':
    main()
