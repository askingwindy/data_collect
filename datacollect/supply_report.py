"""Read-only reconciliation of a discovery directory against one MySQL environment."""
from collections import Counter, defaultdict
import csv
import json
from pathlib import Path

from .pipeline import FIELDS
from .selection import checked_rights, latest_quality, review_state
from .text_review import text_issues

METRICS = """
discovered target registered attempted attempts deferred_attempts retries failed_attempts requests bytes_in
rights_requests rights_bytes_in network_requests network_bytes retry_requests retry_bytes
complete complete_bytes counted below_32000 boundary qualified no_count failed_no_count
screen_passed exact_excess unique_texts pending_merge checked pending_human pending_model
pending_quality pending_rights source_holds quality_passed quality_rejected selected
assigned internal_verified correction_required ready_for_quality
""".split()


def _stats():
    return dict.fromkeys(METRICS, 0) | {
        k: Counter() for k in ('outcomes', 'hints', 'statuses', 'text_states', 'pair_states',
                               'pair_results', 'text_holds', 'external_states', 'stage_seconds', 'rights_issues')
    }


def _attempts(stats, attempts):
    stats['attempted'] += bool(attempts)
    stats['attempts'] += len(attempts)
    previous = False
    for attempt in attempts:
        deferred = attempt['outcome'] == 'deferred'
        stats['deferred_attempts'] += deferred
        stats['retries'] += previous and not deferred
        stats['failed_attempts'] += attempt['outcome'] == 'failed'
        for field in ('requests', 'bytes_in', 'rights_requests', 'rights_bytes_in'):
            stats[field] += attempt[field]
        for field, amount in [('requests', attempt['requests'] + attempt['rights_requests']),
                              ('bytes', attempt['bytes_in'] + attempt['rights_bytes_in'])]:
            stats['network_' + field] += amount
            if previous:
                stats['retry_' + field] += amount
        previous = previous or not deferred


def _candidate(stats, row, attempts, owner, pairs, holds, quality, assignment):
    stats['registered'] += 1
    status, count = row['status'], row['token_count']
    stats['statuses'][status] += 1
    _attempts(stats, attempts)
    note = json.loads(row['processing_note'] or '{}')
    for name, seconds in note.get('stage_metrics', {}).items():
        if name.endswith('_s'):
            stats['stage_seconds'][name] += seconds
    if note.get('semantic_change_review_required'):
        stats['hints']['semantic_change'] += 1
    if row['raw_location'] and row['rights_location']:
        stats['complete'] += 1
        stats['complete_bytes'] += row['expected_bytes']
    if count is None:
        stats['no_count'] += 1
        stats['failed_no_count'] += status == 'failed'
        return status
    stats['counted'] += 1
    if count < 32000:
        stats['below_32000'] += 1
        return 'below_32000'
    if count < 32768:
        stats['boundary'] += 1
        return 'boundary'
    stats['qualified'] += 1
    if not row['text_id']:
        return 'screen:' + (row['reason'] or status)
    stats['screen_passed'] += 1
    stats['source_holds'] += len(holds)
    stats['quality_passed'] += quality == 'passed'
    stats['quality_rejected'] += quality == 'rejected'
    if row.get('_rights_issue'):
        stats['rights_issues'][row['_rights_issue']] += 1
    if quality is None and row['content_status'] != 'rejected':
        # Independent quality covers rights on this exact source. No separate permission inferred.
        stats['pending_rights'] += 1
        stats['pending_quality'] += 1
        if not row['_blocked'] and row['content_status'] in ('pending_review', 'eligible', 'selected'):
            stats['ready_for_quality'] += 1
    stats['selected'] += bool(assignment and assignment['selected'] and quality == 'passed'
                              and row['content_status'] == 'selected' and status == 'selected'
                              and not row['_blocked'])
    if assignment and assignment['batch_id']:
        stats['assigned'] += 1
        stats['internal_verified'] += assignment['status'] == 'internal_verified'
        stats['correction_required'] += assignment['status'] == 'correction_required'
        stats['external_states'][assignment['external_status']] += 1
    if not owner:
        stats['exact_excess'] += 1
        return 'exact_excess'
    stats['unique_texts'] += 1
    stats['checked' if row['dedup_state'] == 'checked' else 'pending_merge'] += 1
    state = row['content_status']
    stats['text_states'][state] += 1
    if state in ('pending_human', 'pending_model'):
        stats[state] += 1
    stats['text_holds'].update(row['_issues'])
    for pair in pairs:
        stats['pair_states'][pair['status']] += 1
        if pair['result']:
            stats['pair_results'][pair['result']] += 1
    return 'unique_text'


def _load_rows(store, directory, discovery):
    """Use original keys and all registration fields. Never match a conflicting old row."""
    with (directory / 'manifest.csv').open(encoding='utf-8', newline='') as stream:
        reader = csv.DictReader(stream)
        if reader.fieldnames != FIELDS:
            raise ValueError('Unexpected manifest columns')
        manifest = list(reader)
    failed = {(r['project'], r['native_key']): r['stage'] for r in discovery.get('register_errors', [])}
    registered = set(discovery['ids']) if discovery.get('registered') else None
    selected, ids = {}, {}
    for obj in manifest:
        key = obj['project'], obj['native_key']
        if key in selected:
            raise ValueError('Repeated discovery target')
        selected[key] = obj
        if key not in failed:
            try:
                item = store.lookup(obj)
                if registered is None or item in registered:
                    ids[item] = key
                else:
                    failed[key] = 'registration_id_mismatch'
            except ValueError:
                failed[key] = 'not_registered'
                continue
    rows = {}
    for row in store.items(ids):
        key = ids[row['item_id']]
        if all(str(row[k]) == selected[key][k] for k in FIELDS):
            rows[key] = row
        else:
            failed[key] = 'registration_conflict'
    return selected, rows, failed


def _read_ledger(store, rows):
    attempts, pairs = defaultdict(list), defaultdict(list)
    owners, assignments, blocked = {}, {}, set()
    if rows:
        ids = [row['item_id'] for row in rows.values()]
        for a in store.query('SELECT * FROM data_collection_attempt WHERE item_id IN %s ORDER BY attempt_id', (ids,)):
            attempts[a['item_id']].append(a)
        for a in store.query('SELECT c.item_id,s.review_id AS selected,d.batch_id,b.status,b.external_status '
                             'FROM data_candidate c LEFT JOIN data_selection s USING(item_id,text_id) '
                             'LEFT JOIN output_delivery_sample d USING(item_id,text_id) '
                             'LEFT JOIN output_delivery_batch b USING(batch_id) WHERE c.item_id IN %s', (ids,)):
            assignments[a['item_id']] = a
        for row in rows.values():
            if row['text_id']:
                owners.setdefault(row['text_id'], row['item_id'])
    if owners:
        numbers = list(owners)
        for pair in store.query('SELECT p.*,r.result FROM data_pair_review_task p LEFT JOIN data_review r '
                                'ON p.result_review_id=r.review_id WHERE text_id_a IN %s OR text_id_b IN %s',
                                (numbers, numbers)):
            a, b = pair['text_id_a'], pair['text_id_b']
            pairs[a if a in owners else b].append(pair)
            if pair['status'] != 'done':
                blocked.update((a, b))
    return attempts, pairs, owners, assignments, blocked


def _reconcile(store, directory, discovery):
    selected, rows, failed = _load_rows(store, directory, discovery)
    attempts, pairs, owners, assignments, blocked = _read_ledger(store, rows)
    projects, channels, languages, bands = (defaultdict(_stats) for _ in range(4))
    total, details, project_rows = _stats(), [], []
    for p in discovery['projects']:
        project = p['project']
        project_rows.append({**p, 'stats': projects[project] if p['blobs'] else _stats()})
        channels[p.get('channel', 'GitHub')]
    issues = {n: text_issues(store, n) for n in owners}
    with (directory / 'objects.jsonl').open(encoding='utf-8') as stream:
        for line in stream:
            obj = json.loads(line)
            project = obj['project']
            if project not in projects:
                raise ValueError('Object outside discovery project list')
            language = obj.get('primary_language') or 'unknown'
            key = project, obj['native_key']
            target = obj['reason'] == 'selected'
            spec = selected.pop(key, None) if target else None
            if target and (not spec or int(spec['expected_bytes']) != obj['expected_bytes']
                           or spec['primary_language'] != language):
                raise ValueError('Target differs from discovery manifest')
            channel = spec['channel'] if spec else obj.get('channel', 'GitHub')
            row = rows.get(key) if target else None
            outcome = failed.get(key, 'not_registered') if target else 'discovery:' + obj['reason']
            if row:
                item, number = row['item_id'], row['text_id']
                holds, quality = [], None
                if number:
                    _, holds, cutoff = review_state(store, item)
                    unresolved, text_cutoff = issues[number]
                    row['_issues'] = [r['check_name'] for r in unresolved]
                    row['_blocked'] = bool(unresolved or holds or number in blocked or row['dedup_state'] != 'checked')
                    q = latest_quality(store, item)
                    if q and (q['result'] == 'rejected' or (not holds and q['review_id'] > max(cutoff, text_cutoff))):
                        quality = q['result']
                    if quality == 'passed':
                        try:
                            checked_rights(store, row, q)
                        except FileNotFoundError:
                            row['_rights_issue'] = 'missing'
                        except OSError:
                            row['_rights_issue'] = 'unreadable'
                        except ValueError:
                            row['_rights_issue'] = 'missing_or_changed_binding'
                        if row.get('_rights_issue'):
                            quality = None
                            row['_blocked'] = True
                    if assignments[item]['selected'] and (not q or assignments[item]['selected'] != q['review_id']):
                        row['_blocked'] = True
            for stats in (total, projects[project], channels[channel], languages[language], bands[obj['band']]):
                stats['discovered'] += 1
                stats['target'] += target
                stats['hints'].update(obj.get('flags', []))
                if row:
                    outcome = _candidate(stats, row, attempts[item], owners.get(number) == item,
                                         pairs[number], holds, quality, assignments[item])
                stats['outcomes'][outcome] += 1
            if target:
                detail = dict(project=project, native_key=key[1], outcome=outcome, channel=channel,
                              primary_language=language, band=obj['band'], expected_bytes=obj['expected_bytes'])
                if row:
                    detail.update({k: row[k] for k in ('item_id', 'text_id', 'status', 'reason', 'token_count',
                                                       'content_status', 'dedup_state')})
                    detail.update(attempts=[{k: a[k] for k in ('attempt_id', 'outcome', 'reason', 'requests',
                                  'bytes_in', 'rights_requests', 'rights_bytes_in')} for a in attempts[item]],
                                  source_holds=[h['review_id'] for h in holds], quality=quality,
                                  rights_issue=row.get('_rights_issue'),
                                  text_holds=[h['review_id'] for h in issues[number][0]] if number else [],
                                  open_pair=number in blocked,
                                  next_run_at=str(row['next_run_at']) if row['status'] == 'queued' else None)
                details.append(detail)
    if selected or any(p['blobs'] != p['stats']['discovered'] or p['selected'] != p['stats']['target']
                       for p in project_rows):
        raise ValueError('Unreconciled discovery object or project totals')
    return dict(environment=store.mode, simulation=store.simulation, database=store.database,
                project_count=len(project_rows), limits=discovery.get('limits'),
                discovery_statuses=Counter(p['status'] for p in project_rows),
                discovery_network={field: sum(p.get(field, 0) for p in project_rows)
                                   for field in ('requests', 'bytes_in', 'git_lookups')},
                zero_target_projects=[p['project'] for p in project_rows if not p['selected'] and p['status'] == 'complete'],
                register_errors=discovery.get('register_errors', []), total=total, projects=project_rows,
                channels=channels, languages=languages, bands=bands, targets=details,
                scope='Discovered blobs and exact manifest registrations. Unique texts assigned to lowest in-scope '
                      'item ID, pairs to first in-scope side, text holds counted per affected body. Shared traffic '
                      'charged to recorded attempt. Internal ledger only. Dev selections and packages are simulations.')


def supply_report(store, directory):
    directory = Path(directory)
    discovery = json.loads((directory / 'discovery.json').read_text(encoding='utf-8'))
    store.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ')
    store.query('START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY')
    try:
        return _reconcile(store, directory, discovery)
    finally:
        store.conn.rollback()
