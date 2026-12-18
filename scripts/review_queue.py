"""Build a read-only business review queue from completed audit/screening evidence.

No source bodies, database, network or tokenizer are read here. A lack of rule
findings means pending review, never acceptance. Existing exact-text evidence is
reused as reported; this script does not derive content identifiers or scores.
"""
import argparse
import csv
import json
import re
import sys
from collections import Counter, defaultdict
from pathlib import Path


TOKEN_BANDS = ('<32000', '32000-32767', '>=32768')
BYTE_BANDS = ('<32000', '32000-63999', '64000-127999', '>=128000')
GROUPS = ('exact_duplicate_review', 'large_shared_and_rules_review',
          'large_shared_review', 'quality_rules_review', 'pending_review',
          'boundary_length_review', 'short_length')
KEY_FIELDS = ('channel', 'project', 'native_key')
FIELDS = ('item_id', 'channel', 'project', 'native_key', 'primary_language',
          'raw_bytes', 'token_count', 'status', 'token_band', 'queue_group',
          'exact_group', 'exact_group_members', 'exact_duplicate_excess',
          'rule_findings', 'large_shared_partners', 'large_shared_evidence',
          'review_status')


def require(condition, message):
    if not condition:
        raise ValueError(message)


def integer(value, name, minimum=0):
    require(type(value) is int and value >= minimum, f'Invalid {name}')
    return value


def token_band(count):
    return TOKEN_BANDS[0] if count < 32000 else TOKEN_BANDS[1] if count < 32768 else TOKEN_BANDS[2]


def byte_band(count):
    return BYTE_BANDS[0] if count < 32000 else BYTE_BANDS[1] if count < 64000 else BYTE_BANDS[2] if count < 128000 else BYTE_BANDS[3]


def business_key(row):
    # audit.objects exposes these fields, not kind. Ambiguous keys are rejected.
    values = tuple(row[k] for k in KEY_FIELDS)
    require(all(isinstance(v, str) and v for v in values), 'Empty business key')
    return values


def is_rfc(row):
    return row['channel'] == 'RFC Editor' and row['project'] == 'IETF RFC'


def unique(values, name):
    require(len(values) == len(set(values)), f'Duplicate {name}')
    return set(values)


def same_ids(values, expected, name):
    require(unique(values, name) == set(expected), f'{name} source set differs')


def validate_audit(audit):
    require(audit['checks_passed'] is True and not audit['registration_errors'],
            'Audit checks did not all pass')
    objects = audit['objects']
    ids = unique([integer(r['item_id'], 'item ID', 1) for r in objects], 'audit item IDs')
    unique([business_key(r) for r in objects], 'audit business keys')
    for row in objects:
        name = f"Audit item:{row['item_id']}"
        require(row['checks_passed'] is True and row['raw_verified'] is True
                and row['token_count_matches'] is True and not row['errors'], f'{name} checks failed')
        count = integer(row['recomputed_tokens'], f'{name} Tokens')
        raw_bytes = integer(row['raw_bytes'], f'{name} raw bytes')
        require(raw_bytes == integer(row['expected_bytes'], f'{name} expected bytes'), f'{name} incomplete original')
        integer(row['cleaned_bytes'], f'{name} cleaned bytes')
        require(row['token_band'] == token_band(count) and row['byte_band'] == byte_band(raw_bytes), f'{name} bands differ')
    summary = audit['summary']
    same_ids(summary['item_ids'], ids, 'Audit summary IDs')
    expected = dict(objects=len(objects), raw_verified=len(objects), fully_recomputed_and_matching=len(objects),
                    not_counted=0, total_tokens=sum(r['recomputed_tokens'] for r in objects),
                    complete_original_bytes=sum(r['raw_bytes'] for r in objects),
                    statuses=dict(Counter(r['status'] for r in objects)),
                    token_distribution={b: sum(r['token_band'] == b for r in objects) for b in TOKEN_BANDS})
    require(all(summary[k] == v for k, v in expected.items()), 'Audit summary counts differ')
    exact = audit['global_exact_text']
    require(not exact['errors'] and exact['objects'] == len(objects), 'Audit exact-text scope differs')
    members = []
    for group in exact['equal_groups']:
        require(len(group) >= 2, 'Invalid audit exact group')
        same_ids(group, set(group).intersection(ids), 'Audit exact group IDs')
        members.extend(group)
    unique(members, 'audit exact-group members')
    excess = sum(len(g) - 1 for g in exact['equal_groups'])
    require(exact['duplicate_excess'] == excess and exact['unique_bodies'] == len(objects) - excess,
            'Audit exact-text counts differ')
    preview = audit['preview']
    require(preview is not None and preview['checks_passed'] is True and not preview['errors']
            and not preview['missing_ids'] and not preview['unexpected_ids'], 'Audit preview checks failed or absent')
    pending = {r['item_id'] for r in objects if r['status'] == 'pending_review'}
    for group in exact['equal_groups']:
        ordered = sorted(pending.intersection(group))
        pending.difference_update(ordered[1:])
    same_ids(preview['expected_pending_ids'], pending, 'Preview expected IDs')
    same_ids(preview['actual_ids'], pending, 'Preview actual IDs')
    same_ids([r['item_id'] for r in preview['lines']], pending, 'Preview line IDs')
    require(all(r['matches_raw_recomputed_sample'] is True for r in preview['lines']), 'Preview item evidence differs')
    require(preview['readback']['rows'] == len(pending), 'Preview row count differs')
    lookup = {r['item_id']: r for r in objects}
    for group in exact['equal_groups']:
        require(len({(lookup[i]['recomputed_tokens'], lookup[i]['cleaned_bytes']) for i in group}) == 1,
                'Audit exact group per-item counts differ')
    require(preview['readback']['total_tokens'] == sum(lookup[i]['recomputed_tokens'] for i in pending),
            'Preview Token count differs')
    return lookup


def validate_screening(summary, quality, overlap, objects):
    require(summary['scope'] == 'read_only_internal_screening_suggestions' and not summary['errors'],
            'Screening errors or unsupported scope')
    for field in ('database_writes', 'network_requests', 'automatically_rejected', 'quality_accepted'):
        require(summary[field] == 0, f'Screening {field} must be zero')
    require(summary['originals_executed'] is False, 'Screening executed originals')
    unique([r['ref'] for r in quality], 'screening refs')
    by_ref = {r['ref']: r for r in quality}
    code = {r['ref'] for r in quality if r['source']['kind'] == 'mysql_code'}
    rfcs = {r['ref'] for r in quality if r['source']['kind'] == 'mysql_rfc'}
    mysql = code | rfcs
    documents = {r['ref'] for r in quality if r['source']['kind'] == 'local_document'}
    require(mysql | documents == set(by_ref), 'Unexpected screening source kind')
    # Earlier code-only audits may have RFC counterparts in newer screening runs.
    audited = {f'item:{i}': r for i, r in objects.items()}
    expected = {ref for ref, r in audited.items() if r['recomputed_tokens'] >= 32768}
    require(mysql.intersection(audited) == expected and code <= expected,
            'Screening source set differs from audit length candidates')
    source_projects = {}
    project_sources = {}
    for ref in mysql:
        row = by_ref[ref]
        item = audited.get(ref)
        if ref in rfcs:
            require(re.fullmatch(r'item:[1-9][0-9]*', ref) and row['source']['channel'] == 'RFC Editor',
                    'Invalid screening RFC reference')
            integer(row['token_count'], 'RFC Tokens', 32768)
            integer(row['counts']['utf8_bytes'], 'RFC cleaned bytes', 1)
        if item is not None:
            require((ref in rfcs) == is_rfc(item), f'{ref} kind differs')
            require(row['source']['channel'] == item['channel'], f'{ref} channel differs')
            require(row['token_count'] == item['recomputed_tokens'] and row['status'] == item['status']
                    and row['counts']['utf8_bytes'] == item['cleaned_bytes'], f'{ref} count/status differs')
        source_id = integer(row['source']['source_id'], 'screening source ID', 1)
        project = ('RFC Editor', 'IETF RFC') if ref in rfcs else (item['channel'], item['project'])
        require(source_projects.setdefault(source_id, project) == project, 'Screening source/project set differs')
        require(project_sources.setdefault(project, source_id) == source_id, 'Screening project/source set differs')
    expected_documents = set()
    directory_ids = []
    for entry in summary['document_inputs']:
        directory = integer(entry['directory_index'], 'document directory', 1)
        directory_ids.append(directory)
        require(entry['exists'] is True, 'Screening document input missing')
        count = integer(entry['matching_files'], 'document file count')
        expected_documents.update(f'document:{directory}:{n}' for n in range(1, count + 1))
    unique(directory_ids, 'document directories')
    require(documents == expected_documents, 'Screening document source set differs')
    document_paths = []
    for ref in documents:
        row = by_ref[ref]
        source = row['source']
        require(ref == f"document:{source['directory_index']}:{source['sorted_file_index']}", 'Document locator differs')
        document_paths.append(source['relative_file'])
        integer(row['token_count'], 'document Tokens')
    unique(document_paths, 'document file locators')
    require(summary['mysql_rows_selected'] == summary['mysql_bodies_read'] == len(mysql)
            and summary.get('mysql_rfc_rows_selected', 0) == summary.get('mysql_rfc_bodies_read', 0) == len(rfcs)
            and summary['local_documents_read'] == len(documents)
            and summary['objects_screened'] == len(quality), 'Screening object counts differ')
    require(summary['objects_with_quality_suggestions'] == sum(bool(r['findings']) for r in quality)
            and summary['rule_counts'] == dict(Counter(f['rule'] for r in quality for f in r['findings'])),
            'Screening rule counts differ')
    cohort_refs = []
    for cohort in summary['cohorts'].values():
        require(cohort['objects'] == len(cohort['refs']), 'Screening cohort count differs')
        cohort_refs.extend(cohort['refs'])
    same_ids(cohort_refs, by_ref, 'Screening cohort refs')
    for group in overlap['exact_groups']:
        require(group['relation'] == 'full_text_identical' and group['size'] == len(group['members']) >= 2,
                'Invalid screening exact group')
        same_ids(group['members'], set(group['members']).intersection(by_ref), 'Screening exact group refs')
    for pair in overlap['pairs']:
        require(pair['left'] in by_ref and pair['right'] in by_ref and pair['left'] != pair['right'],
                'Overlap counterpart outside screening scope')
        for side in ('left', 'right'):
            require(pair[side + '_source'] == by_ref[pair[side]]['source'], 'Overlap source metadata differs')
    for group in overlap['common_context_groups'] + overlap['evidence_groups']:
        same_ids(group['members'], set(group['members']).intersection(by_ref), 'Overlap group refs')
        require(group['size'] == len(group['members']), 'Overlap group count differs')
    require(overlap['statistics']['objects'] == len(quality)
            and summary['overlap_statistics'] == overlap['statistics']
            and summary['exact_groups'] == len(overlap['exact_groups'])
            and summary['reported_overlap_pairs'] == len(overlap['pairs'])
            and summary['suspected_large_shared_pairs'] == sum(p['relation'] == 'suspected_large_shared_body' for p in overlap['pairs'])
            and summary['frequent_large_shared_groups'] == sum(g['large_shared_content_evidence'] for g in overlap['common_context_groups']),
            'Overlap summary counts differ')
    return by_ref


def validate_exact_scope(audit, overlap, by_ref):
    """Two complete body equality reports must agree within their overlap."""
    audit_refs = {f'item:{item["item_id"]}' for item in audit['objects']}
    reported = [set(g['members']) for g in overlap['exact_groups']]
    audited = [{f'item:{i}' for i in group} for group in audit['global_exact_text']['equal_groups']]
    for group in audited:
        screened = group.intersection(by_ref)
        require(len(screened) < 2 or any(screened <= g for g in reported), 'Screening exact-text group missing')
    for group in reported:
        common = group.intersection(audit_refs)
        require(len(common) < 2 or any(common <= g for g in audited), 'Screening exact-text group differs from audit')
        require(len({(by_ref[ref]['token_count'], by_ref[ref]['counts']['utf8_bytes']) for ref in group}) == 1,
                'Screening exact group per-item counts differ')


def select_manifest(path, objects):
    if path is None:
        return set(objects), {}
    lookup = {business_key(r): i for i, r in objects.items()}
    languages, selected = {}, set()
    with path.open(encoding='utf-8', newline='') as stream:
        reader = csv.DictReader(stream)
        require(set(KEY_FIELDS + ('kind', 'primary_language', 'expected_bytes')).issubset(reader.fieldnames or []),
                'Manifest required columns missing')
        for row in reader:
            require(row['kind'] == ('standard' if is_rfc(row) else 'code'), 'Manifest must contain code or RFC standards')
            key = business_key(row)
            require(key in lookup, 'Manifest business key absent from audited scope')
            item_id = lookup[key]
            require(item_id not in selected, 'Repeated manifest business key')
            require(int(row['expected_bytes']) == objects[item_id]['expected_bytes'], 'Manifest original byte count differs')
            require(bool(row['primary_language']), 'Manifest language missing')
            selected.add(item_id)
            languages[item_id] = row['primary_language']
    require(bool(selected), 'Manifest selects no objects')
    return selected, languages


def exact_memberships(audit, overlap):
    groups = [{f'item:{i}' for i in g} for g in audit['global_exact_text']['equal_groups']]
    groups.extend(set(g['members']) for g in overlap['exact_groups'])
    merged = []
    for group in groups:
        matches = [old for old in merged if old & group]
        for old in matches:
            group |= old
            merged.remove(old)
        merged.append(group)
    result = {}
    for number, group in enumerate(sorted(merged, key=lambda g: sorted(g)), 1):
        # Reporting group number only, not a new object identifier or revision.
        members = sorted(group, key=lambda r: (not r.startswith('item:'), int(r.split(':')[1]), r))
        for ref in members:
            result[ref] = (number, members, ref != members[0])
    return result


def aggregate(rows):
    length = [r for r in rows if r['token_count'] >= 32768]
    quality = {r['item_id'] for r in length if r['rule_findings']}
    large = {r['item_id'] for r in rows if r['large_shared_partners']}
    return dict(objects=len(rows), total_tokens=sum(r['token_count'] for r in rows),
                raw_bytes=sum(r['raw_bytes'] for r in rows),
                token_distribution={b: sum(r['token_band'] == b for r in rows) for b in TOKEN_BANDS},
                byte_distribution={b: sum(byte_band(r['raw_bytes']) == b for r in rows) for b in BYTE_BANDS},
                statuses=dict(Counter(r['status'] for r in rows)),
                queue_groups={g: sum(r['queue_group'] == g for r in rows) for g in GROUPS},
                exact_duplicate_excess=sum(r['exact_duplicate_excess'] for r in rows),
                length_candidate_quality_alerts=len(quality),
                suspected_large_shared_items=len(large),
                quality_and_large_shared_items=len(quality & large),
                quality_or_large_shared_union=len(quality | large),
                length_candidates_without_rule_or_large_shared_alerts=sum(not r['rule_findings'] and not r['large_shared_partners'] for r in length))


def run(audit_path, screening_path, manifest_path=None):
    def read(path):
        return json.loads(path.read_text(encoding='utf-8'))

    audit = read(audit_path)
    objects = validate_audit(audit)
    screening = read(screening_path / 'summary.json')
    quality = read(screening_path / 'quality.json')
    overlap = read(screening_path / 'overlap.json')
    by_ref = validate_screening(screening, quality, overlap, objects)
    validate_exact_scope(audit, overlap, by_ref)
    selected, languages = select_manifest(manifest_path, objects)
    exact = exact_memberships(audit, overlap)
    partners, evidence = defaultdict(set), defaultdict(list)
    for pair in overlap['pairs']:
        if pair['relation'] != 'suspected_large_shared_body':
            continue
        for side, other in (('left', 'right'), ('right', 'left')):
            ref, counterpart = pair[side], pair[other]
            partners[ref].add(counterpart)
            evidence[ref].append(dict(partner=counterpart, relation=pair['relation'],
                                      same_ranges=pair.get(side + '_same_ranges', []),
                                      partner_same_ranges=pair.get(other + '_same_ranges', [])))
    for group in overlap['common_context_groups']:
        if not group['large_shared_content_evidence']:
            continue
        for ref in group['members']:
            others = set(group['members']) - {ref}
            partners[ref].update(others)
            evidence[ref].append(dict(partners=sorted(others), relation=group['relation'],
                                      same_ranges=group.get('line_ranges', {}).get(ref, []),
                                      continuous_alignment_verified=group.get('continuous_alignment_verified', False)))
    rows = []
    for item_id in sorted(selected):
        item = objects[item_id]
        ref = f'item:{item_id}'
        findings = by_ref.get(ref, {}).get('findings', [])
        number, members, excess = exact.get(ref, ('', [], False))
        band = item['token_band']
        if band != '>=32768':
            group = 'short_length' if band == '<32000' else 'boundary_length_review'
        elif excess:
            group = 'exact_duplicate_review'
        elif partners[ref]:
            group = 'large_shared_and_rules_review' if findings else 'large_shared_review'
        else:
            group = 'quality_rules_review' if findings else 'pending_review'
        rows.append(dict(item_id=item_id, channel=item['channel'], project=item['project'], native_key=item['native_key'],
                         primary_language=languages.get(item_id, ''), raw_bytes=item['raw_bytes'],
                         token_count=item['recomputed_tokens'], status=item['status'], token_band=band,
                         queue_group=group, exact_group=number, exact_group_members=members,
                         exact_duplicate_excess=excess, rule_findings=findings,
                         large_shared_partners=sorted(partners[ref]), large_shared_evidence=evidence[ref],
                         review_status='pending_business_review_not_accepted'))
    rows.sort(key=lambda r: (GROUPS.index(r['queue_group']), r['project'], r['native_key'], r['item_id']))
    result = dict(scope='read_only_review_queue_not_acceptance',
                  inputs=dict(audit=str(audit_path), screening=str(screening_path), manifest=str(manifest_path) if manifest_path else None),
                  source_scope=dict(audited_objects=len(objects), screened_objects=len(by_ref), selected_objects=len(rows)),
                  summary=aggregate(rows),
                  by_project={project: aggregate([r for r in rows if r['project'] == project]) for project in sorted({r['project'] for r in rows})},
                  definitions=dict(exact_duplicate_excess='Members after the first reference in known whole-text equality groups; preserves counterparts outside selected manifest; not a write or disposal decision',
                                   length_candidate_quality_alerts='Distinct selected items >=32768 Tokens with actual screening rule findings',
                                   suspected_large_shared_items='Distinct selected items in reported suspected_large_shared_body pairs or explicit large shared-content groups',
                                   quality_or_large_shared_union='Union of the preceding two alert sets, each object counted once',
                                   pending_review='No matching alert is not quality approval; source, rights, privacy, human review and customer acceptance remain separate'),
                  database_writes=0, network_requests=0, originals_executed=False, automatically_accepted=0)
    if manifest_path is not None:
        result['by_language'] = {language: aggregate([r for r in rows if r['primary_language'] == language]) for language in sorted(set(languages.values()))}
    return rows, result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--audit', type=Path, required=True)
    parser.add_argument('--screening', type=Path, required=True)
    parser.add_argument('--manifest', type=Path)
    parser.add_argument('--output', type=Path, default=Path('work/scale/queue'))
    args = parser.parse_args(argv)
    try:
        rows, result = run(args.audit, args.screening, args.manifest)
    except (OSError, ValueError, KeyError, TypeError) as exc:
        print(json.dumps(dict(error=str(exc)), ensure_ascii=False), file=sys.stderr)
        return 1
    args.output.mkdir(parents=True, exist_ok=True)
    with (args.output / 'review.csv').open('w', encoding='utf-8', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=FIELDS)
        writer.writeheader()
        for row in rows:
            writer.writerow({key: json.dumps(value, ensure_ascii=False, separators=(',', ':')) if isinstance(value, (list, dict)) else value for key, value in row.items()})
    (args.output / 'summary.json').write_text(json.dumps(result, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    print(json.dumps(result['summary'], ensure_ascii=False))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
