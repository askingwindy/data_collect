"""One-off migration of the reviewed repository-ID collation and alias mistakes.

Uses only the explicit local socket and reviewed CSV; never loads the dev env or
the application Store. Default mode reads only. DDL commits separately from the
short alias-cleanup transaction, so an interrupted DDL can be safely rerun.
"""
import argparse
from collections import Counter, defaultdict
import csv
from pathlib import Path
import json


FIELDS = ('source_id', '登记仓名', '登记平台ID', '别名', '别名对应的历史平台ID',
          '历史筛选日志比对', '整仓候选号', '候选平台ID', '候选仓名', '整仓候选比对')
CONFLICTS = {107334: 1745309, 112362: 1750709, 175337: 1814507}
ALTER = ('ALTER TABLE data_source_registry MODIFY github_repo_id VARCHAR(64) '
         'CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL')


def require(condition, message):
    if not condition:
        raise ValueError(message)


def read_plan(path):
    with Path(path).open(encoding='utf-8-sig', newline='') as handle:
        reader = csv.DictReader(handle)
        require(tuple(reader.fieldnames or ()) == FIELDS, 'CSV columns differ from the reviewed report')
        rows = list(reader)
    require(len(rows) == 362, 'Expected 362 reviewed alias relations')
    grouped, seen, conflicts = defaultdict(list), set(), {}
    counts = Counter()
    for row in rows:
        require(all(isinstance(row.get(key), str) and row[key] and row[key] == row[key].strip()
                    for key in FIELDS) and None not in row, 'CSV contains missing or extra values')
        source, item = int(row['source_id']), int(row['整仓候选号'])
        require(source > 0 and item > 0, 'CSV identifiers must be positive')
        key = source, row['别名']
        require(key not in seen, f'Duplicate alias relation for source {source}')
        seen.add(key)
        repo, historic, candidate = (row[k] for k in ('登记平台ID', '别名对应的历史平台ID', '候选平台ID'))
        same = repo == historic
        require(same or repo.lower() == historic.lower(), f'Unreviewed ID difference for source {source}')
        require(row['历史筛选日志比对'] == ('同 ID' if same else 'ID 仅大小写不同'),
                f'Historical comparison differs for source {source}')
        require(row['整仓候选比对'] == ('候选与来源 ID 一致' if candidate == repo else '候选与来源 ID 不符'),
                f'Candidate comparison differs for source {source}')
        if candidate != repo:
            require(not same and candidate == historic and
                    row['候选仓名'].lower() == row['别名'].lower(),
                    f'Unreviewed candidate conflict for source {source}')
            conflicts[source] = item
        counts['good' if same else 'bad'] += 1
        grouped[source].append(row)
    require(counts == {'bad': 356, 'good': 6} and len(grouped) == 361,
            'Expected 356 erroneous relations on 355 sources and six normal aliases')
    bad_sources = {source for source, group in grouped.items()
                   if any(r['登记平台ID'] != r['别名对应的历史平台ID'] for r in group)}
    require(len(bad_sources) == 355 and conflicts == CONFLICTS, 'Reviewed source/conflict scope differs')
    for source, group in grouped.items():
        require(len({tuple(r[k] for k in FIELDS if k not in
                           ('别名', '别名对应的历史平台ID', '历史筛选日志比对')) for r in group}) == 1,
                f'Conflicting CSV rows for source {source}')
        require(all((r['登记平台ID'] != r['别名对应的历史平台ID']) == (source in bad_sources)
                    for r in group), f'Mixed alias scope for source {source}')
    return grouped


def query(connection, sql, args=()):
    with connection.cursor() as cursor:
        cursor.execute(sql, args)
        return cursor.fetchall()


def schema_state(connection, database):
    columns = query(connection, 'SELECT COLUMN_TYPE,CHARACTER_SET_NAME,COLLATION_NAME,IS_NULLABLE,'
                    'COLUMN_DEFAULT,EXTRA,COLUMN_COMMENT FROM information_schema.COLUMNS '
                    "WHERE TABLE_SCHEMA=%s AND TABLE_NAME='data_source_registry' AND COLUMN_NAME='github_repo_id'",
                    (database,))
    require(len(columns) == 1, 'github_repo_id column is missing')
    column = columns[0]
    require(column['COLUMN_TYPE'] == 'varchar(64)' and column['CHARACTER_SET_NAME'] == 'utf8mb4'
            and column['COLLATION_NAME'] in ('utf8mb4_0900_ai_ci', 'utf8mb4_bin')
            and column['IS_NULLABLE'] == 'YES' and column['COLUMN_DEFAULT'] is None
            and not column['EXTRA'] and not column['COLUMN_COMMENT'],
            'Column attributes differ; the fixed ALTER would change more than collation')
    indexes = query(connection, 'SELECT INDEX_NAME,NON_UNIQUE,SEQ_IN_INDEX,COLUMN_NAME,SUB_PART,'
                    'COLLATION,INDEX_TYPE FROM information_schema.STATISTICS '
                    "WHERE TABLE_SCHEMA=%s AND TABLE_NAME='data_source_registry' ORDER BY INDEX_NAME,SEQ_IN_INDEX",
                    (database,))
    unique = [row for row in indexes if row['INDEX_NAME'] == 'uq_channel_repo_id']
    require([r['COLUMN_NAME'] for r in unique] == ['channel', 'github_repo_id']
            and all(r['NON_UNIQUE'] == 0 and r['SUB_PART'] is None for r in unique),
            'Expected complete unique key uq_channel_repo_id(channel,github_repo_id)')
    return column['COLLATION_NAME'], indexes


def text(value):
    return value.decode('utf-8') if isinstance(value, bytes) else value


def object_value(value):
    result = json.loads(value) if isinstance(value, (str, bytes)) else value
    require(isinstance(result, dict), 'Expected a JSON object')
    return result


def preflight(connection, plan, *, lock=False):
    sources = sorted(plan)
    items = sorted({int(group[0]['整仓候选号']) for group in plan.values()})
    suffix = ' FOR UPDATE' if lock else ''
    source_rows = query(connection, 'SELECT source_id,channel,project,github_repo_id,repo_meta '
                        'FROM data_source_registry WHERE source_id IN (' + ','.join(['%s'] * len(sources)) +
                        ') ORDER BY source_id' + suffix, sources)
    candidate_rows = query(connection, 'SELECT item_id,source_id,kind,native_key,boundary_note FROM data_candidate '
                           'WHERE item_id IN (' + ','.join(['%s'] * len(items)) + ') ORDER BY item_id' + suffix, items)
    require({r['source_id'] for r in source_rows} == set(sources), 'Reviewed sources are missing')
    candidates = {r['item_id']: r for r in candidate_rows}
    require(set(candidates) == set(items), 'Reviewed candidates are missing')
    pending, done = [], []
    for source in source_rows:
        sid = source['source_id']
        group, row = plan[sid], plan[sid][0]
        require(text(source['channel']) == 'GitHub' and text(source['project']) == row['登记仓名']
                and source['github_repo_id'] == row['登记平台ID'], f'Source identity differs: {sid}')
        meta = object_value(source['repo_meta'])
        aliases = meta.get('aliases', [])
        require(isinstance(aliases, list) and all(isinstance(a, str) for a in aliases)
                and len(aliases) == len(set(aliases)), f'Malformed aliases: {sid}')
        expected = {r['别名'] for r in group}
        bad = row['登记平台ID'] != row['别名对应的历史平台ID']
        if bad and not aliases:
            require('aliases' not in meta, f'Empty aliases were not removed with JSON_REMOVE: {sid}')
            done.append(sid)
        else:
            require(set(aliases) == expected, f'Current aliases differ from the reviewed report: {sid}')
            if bad:
                pending.append(sid)
        if sid in CONFLICTS:
            require(isinstance(meta.get('source_identity'), dict)
                    and meta['source_identity'].get('excluded') is True
                    and meta['source_identity'].get('exclusion_reason') == 'repository_identity_mismatch',
                    f'Conflicting source must remain explicitly excluded: {sid}')
        candidate = candidates[int(row['整仓候选号'])]
        require(candidate['source_id'] == sid and text(candidate['kind']) == 'repo'
                and text(candidate['native_key']) == 'repo',
                f'Candidate binding differs: {sid}')
        inventory = object_value(object_value(candidate['boundary_note']).get('inventory'))
        repository = object_value(inventory.get('repository'))
        require(repository.get('id') == row['候选平台ID']
                and inventory.get('github_repo_id') == row['候选平台ID']
                and repository.get('nameWithOwner') == row['候选仓名'],
                f'Candidate inventory identity differs: {sid}')
    require(not (pending and done), 'Partially cleaned aliases differ from either reviewed pre/post state')
    return pending


def migrate(connection, database, plan, *, apply=False):
    collation, indexes = schema_state(connection, database)
    pending = preflight(connection, plan)
    result = dict(database=database, apply=apply, collation_before=collation,
                  ddl_needed=collation != 'utf8mb4_bin', erroneous_relations=356,
                  normal_aliases_preserved=6, excluded_conflicts_preserved=3,
                  sources_to_clean=len(pending), sources_changed=0, ddl_applied=False)
    if not apply:
        return result
    # MySQL DDL commits implicitly. Do not start the cleanup transaction here.
    if result['ddl_needed']:
        with connection.cursor() as cursor:
            cursor.execute(ALTER)
        result['ddl_applied'] = True
    after_collation, after_indexes = schema_state(connection, database)
    require(after_collation == 'utf8mb4_bin' and indexes == after_indexes,
            'Column migration or preservation of indexes failed')
    connection.begin()
    try:
        locked_pending = preflight(connection, plan, lock=True)
        require(locked_pending == pending, 'Alias state changed after initial preflight')
        if pending:
            with connection.cursor() as cursor:
                cursor.execute("UPDATE data_source_registry SET repo_meta=JSON_REMOVE(repo_meta,'$.aliases'),"
                               'updated_at=updated_at WHERE source_id IN (' +
                               ','.join(['%s'] * len(pending)) + ')', pending)
                require(cursor.rowcount == len(pending), 'Unexpected number of sources changed')
            require(not preflight(connection, plan), 'Alias postcheck failed')
        connection.commit()
    except BaseException:
        connection.rollback()
        raise
    result['sources_changed'] = len(pending)
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--socket', type=Path, required=True)
    parser.add_argument('--database', choices=('datacollect_dev', 'datacollect_rehearsal'), required=True)
    parser.add_argument('--aliases', type=Path, required=True)
    parser.add_argument('--apply', action='store_true', help='Apply DDL and the reviewed alias cleanup')
    args = parser.parse_args(argv)
    if not args.socket.is_absolute():
        parser.error('--socket must be an absolute local Unix socket path')
    plan = read_plan(args.aliases)
    print(json.dumps(dict(socket=str(args.socket), database=args.database, apply=args.apply), ensure_ascii=False),
          flush=True)
    import pymysql
    connection = pymysql.connect(unix_socket=str(args.socket), user='root', database=args.database,
                                 charset='utf8mb4', autocommit=True, cursorclass=pymysql.cursors.DictCursor)
    try:
        print(json.dumps(migrate(connection, args.database, plan, apply=args.apply), ensure_ascii=False))
    finally:
        connection.close()


if __name__ == '__main__':
    main()
