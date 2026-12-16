"""Directly compare retained originals with same-tag official release members.

No archive is saved or extracted to disk. Member bodies are compared in full
with local raw bytes; only object paths, byte counts and equality evidence are
reported. Published content digests are neither read nor used.
"""
import argparse
from collections import Counter
from datetime import datetime, timezone
import json
from pathlib import Path, PurePosixPath
import sys
import tarfile
from urllib.parse import quote
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
from datacollect.pipeline import manifest
from scripts.sample_sources import PROJECTS

MANIFESTS = tuple(ROOT / 'examples' / name for name in (
    'pilot.csv', 'independent_c.csv', 'source_survey.csv', 'stratified.csv', 'large_remaining.csv'))
EXTRA_IDS = (540, 307, 402, 621, 622, 623, 865, 906, 935)
PROJECT_NAMES = {'python/cpython', 'postgres/postgres', 'redis/redis', 'microsoft/TypeScript', 'golang/go'}


def write_json(path, report):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')


def key(row):
    return (row['channel'], row['project'], row.get('kind', 'code'), row['native_key'])


def prepare_targets(audit, evidence, manifests=MANIFESTS, raw=ROOT / 'work/raw'):
    objects = json.loads(Path(audit).read_text(encoding='utf-8'))['objects']
    review = json.loads(Path(evidence).read_text(encoding='utf-8'))['records']
    required = {int(row['item_id']) for row in review} | set(EXTRA_IDS)
    indexed, errors = {}, []
    for path in manifests:
        for row in manifest(path):
            business_key = key(row)
            if business_key in indexed and indexed[business_key] != row:
                errors.append(dict(kind='conflicting_manifest_mapping', project=row['project'], native_key=row['native_key']))
            indexed[business_key] = row
    specs = {spec['project']: spec for spec in PROJECTS if spec['project'] in PROJECT_NAMES}
    by_project = {name: [] for name in specs}
    seen_ids, seen_keys = set(), set()
    for obj in objects:
        project = obj['project']
        if project not in specs:
            continue
        item_id = int(obj['item_id'])
        identity = key(obj)
        reason = None
        row = indexed.get(identity)
        if item_id in seen_ids or identity in seen_keys:
            reason = 'repeated_registered_id_or_business_key'
        elif row is None:
            reason = 'missing_manifest_mapping'
        elif int(row['expected_bytes']) != int(obj['expected_bytes']):
            reason = 'audit_manifest_byte_count_mismatch'
        else:
            spec = specs[project]
            expected_url = f'https://raw.githubusercontent.com/{project}/{quote(spec["tag"], safe="")}/{quote(obj["native_key"])}'
            expected_rights = f'https://github.com/{project}/blob/{quote(spec["tag"], safe="")}/{spec["rights"]}'
            if row['url'] != expected_url or row['rights_url'] != expected_rights:
                reason = 'manifest_reference_does_not_match_inventory_tag'
            elif not (raw / f'{item_id}.txt').is_file():
                reason = 'local_original_missing'
        seen_ids.add(item_id)
        seen_keys.add(identity)
        if reason:
            errors.append(dict(item_id=item_id, project=project, native_key=obj['native_key'], kind=reason, required=item_id in required))
            continue
        by_project[project].append(dict(item_id=item_id, project=project, native_key=obj['native_key'],
                                       expected_bytes=int(row['expected_bytes']), url=row['url'],
                                       raw_path=str(raw / f'{item_id}.txt'), required=item_id in required))
    mapped = {row['item_id'] for rows in by_project.values() for row in rows}
    for item_id in sorted(required - mapped):
        if not any(error.get('item_id') == item_id for error in errors):
            errors.append(dict(item_id=item_id, kind='required_id_not_found_in_selected_audit_projects', required=True))
    return by_project, required, errors


class CountedStream:
    def __init__(self, stream):
        self.stream = stream
        self.bytes = 0

    def read(self, size=-1):
        data = self.stream.read(size)
        self.bytes += len(data)
        return data


def compare_archive(stream, targets, rights_path, rights_member):
    """Compare complete actual member bytes, and require each matching path once."""
    targets_by_path = {row['native_key']: row for row in targets}
    if len(targets_by_path) != len(targets):
        raise ValueError('Ambiguous target paths')
    seen = Counter()
    roots = set()
    matches = {}
    rights = dict(native_key=rights_member, local_path=str(rights_path), member_occurrences=0,
                  local_exists=rights_path.is_file(), exact_bytes_equal=False)
    wanted = set(targets_by_path) | {rights_member}
    with tarfile.open(fileobj=stream, mode='r|gz') as archive:
        for member in archive:
            parts = PurePosixPath(member.name).parts
            if not parts or member.name.startswith('/') or '..' in parts:
                raise ValueError('Invalid original archive path')
            roots.add(parts[0])
            if len(parts) == 1:
                continue
            path = '/'.join(parts[1:])
            if path not in wanted:
                continue
            seen[path] += 1
            if not member.isfile():
                matches[path] = dict(member_is_regular=False, member_bytes=member.size, exact_bytes_equal=False)
                continue
            upstream = archive.extractfile(member).read()
            local_path = Path(targets_by_path[path]['raw_path']) if path in targets_by_path else rights_path
            local = local_path.read_bytes() if local_path.is_file() else None
            result = dict(member_is_regular=True, member_bytes=member.size, bytes_read=len(upstream),
                          local_bytes=len(local) if local is not None else None,
                          complete_member_read=len(upstream) == member.size,
                          exact_bytes_equal=local is not None and upstream == local)
            matches[path] = result
    records = []
    for target in targets:
        path = target['native_key']
        result = dict(target, member_occurrences=seen[path], **matches.get(path, dict(exact_bytes_equal=False)))
        result['passed'] = (seen[path] == 1 and len(roots) == 1 and result.get('complete_member_read', False)
                            and result['exact_bytes_equal'] and result.get('member_bytes') == target['expected_bytes'])
        records.append(result)
    rights.update(matches.get(rights_member, {}))
    rights['member_occurrences'] = seen[rights_member]
    rights['passed'] = bool(seen[rights_member] == 1 and len(roots) == 1 and rights.get('complete_member_read') and rights['exact_bytes_equal'])
    return dict(archive_root_count=len(roots), records=records, rights=rights)


def verify_project(spec, targets, inventory, rights, output):
    project = spec['project']
    cached = json.loads((inventory / (project.replace('/', '_') + '.json')).read_text(encoding='utf-8'))
    url = f'https://codeload.github.com/{project}/tar.gz/refs/tags/{quote(spec["tag"], safe="")}'
    if (cached['project'], cached['tag'], cached['archive_url']) != (project, spec['tag'], url):
        raise ValueError('Cached inventory reference does not match same-tag official release')
    request = Request(url, headers={'User-Agent': 'DataCollect original-member comparison', 'Accept-Encoding': 'identity'})
    result = dict(project=project, tag=spec['tag'], url=url, requests=1, received_bytes=0,
                  observed_at=datetime.now(timezone.utc).isoformat(), records=[], passed=False)
    try:
        with urlopen(request, timeout=60) as response:
            counted = CountedStream(response)
            length = response.headers.get('Content-Length')
            result.update(http_status=response.status, final_url=response.geturl(), content_length=int(length) if length else None)
            try:
                result.update(compare_archive(counted, targets, rights / (project.split('/')[0] + '.txt'), spec['rights']))
                while counted.read(65536):
                    pass
            finally:
                result['received_bytes'] = counted.bytes
        result['response_length_matches'] = result['content_length'] is None or result['content_length'] == result['received_bytes']
        result['passed'] = (result['http_status'] == 200 and result['archive_root_count'] == 1
                            and result['response_length_matches'] and result['rights']['passed']
                            and all(row['passed'] for row in result['records']))
    except (OSError, ValueError, tarfile.TarError) as error:
        result['failure'] = f'{type(error).__name__}: {error}'
    write_json(output / (project.replace('/', '_') + '.json'), result)
    return result


def run(args):
    output = args.output
    output.mkdir(parents=True, exist_ok=True)
    targets, required, errors = prepare_targets(args.audit, args.review, raw=args.raw)
    write_json(output / 'mapping.json', dict(required_ids=sorted(required), mapping_errors=errors,
                                            target_counts={project: len(rows) for project, rows in targets.items()}))
    projects = []
    for spec in PROJECTS:
        if spec['project'] not in PROJECT_NAMES:
            continue
        try:
            project = verify_project(spec, targets[spec['project']], args.inventory, args.rights, output)
        except (OSError, ValueError, KeyError) as error:
            project = dict(project=spec['project'], requests=0, received_bytes=0, records=[], passed=False,
                           failure=f'{type(error).__name__}: {error}')
            write_json(output / (spec['project'].replace('/', '_') + '.json'), project)
        projects.append(project)
        print(json.dumps({key: project.get(key) for key in ('project', 'requests', 'received_bytes', 'passed', 'failure')}, ensure_ascii=False), flush=True)
    records = [record for project in projects for record in project['records']]
    passed = {record['item_id'] for record in records if record['passed']}
    report = dict(observed_at=datetime.now(timezone.utc).isoformat(), projects=projects, mapping_errors=errors,
                  requests=sum(project['requests'] for project in projects), received_bytes=sum(project['received_bytes'] for project in projects),
                  objects_compared=len(records), objects_passed=len(passed), required_objects=len(required),
                  required_passed=len(required & passed), required_failed_ids=sorted(required - passed),
                  rights_passed=sum(project.get('rights', {}).get('passed', False) for project in projects),
                  passed=not errors and required <= passed and all(project['passed'] for project in projects),
                  limitation='Same-tag original-member and licence-byte identity only. No semantic quality, privacy, rights permission or customer acceptance inferred.')
    write_json(output / 'summary.json', report)
    with (output / 'runs.jsonl').open('a', encoding='utf-8') as stream:
        stream.write(json.dumps(report, ensure_ascii=False) + '\n')
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--audit', type=Path, default=ROOT / 'work/scale/acquisition/audit.json')
    parser.add_argument('--review', type=Path, default=ROOT / 'work/scale/review/logic/evidence.json')
    parser.add_argument('--inventory', type=Path, default=ROOT / 'work/validation/inventory')
    parser.add_argument('--rights', type=Path, default=ROOT / 'work/scale/review/rights')
    parser.add_argument('--raw', type=Path, default=ROOT / 'work/raw')
    parser.add_argument('--output', type=Path, default=ROOT / 'work/scale/review/origin')
    args = parser.parse_args(argv)
    report = run(args)
    print(json.dumps({key: value for key, value in report.items() if key != 'projects'}, ensure_ascii=False, indent=2))
    return int(not report['passed'])


if __name__ == '__main__':
    sys.exit(main())
