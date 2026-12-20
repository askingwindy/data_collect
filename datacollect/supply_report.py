"""Read-only reconciliation of a discovery directory against one MySQL environment."""
from collections import Counter, defaultdict
from contextlib import nullcontext
import csv
import json
from pathlib import Path

from .discovery import transport_change
from .pipeline import FIELDS
from .selection import checked_rights, latest_quality, review_state
from .text_review import text_issues

METRICS = """
discovered target registered attempted attempts deferred_attempts retries failed_attempts requests bytes_in
rights_requests rights_bytes_in rights_cache_hits network_requests network_bytes retry_requests retry_bytes
complete complete_bytes counted below_32000 boundary qualified no_count failed_no_count
screen_passed exact_excess unique_texts pending_merge checked pending_human pending_model
pending_quality pending_rights source_holds quality_passed quality_rejected selected
assigned internal_verified correction_required ready_for_quality machine_selected independent_selected machine_deferred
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
        stats['rights_cache_hits'] += attempt['rights_cache_hit']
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
    selected = bool(assignment and assignment['selected'] and quality == 'passed'
                    and row['content_status'] == 'selected' and status == 'selected' and not row['_blocked'])
    stats['selected'] += selected
    if selected:
        stats['machine_selected' if row['_quality_method'] == 'machine_quality' else 'independent_selected'] += 1
    stats['machine_deferred'] += int(row.get('_machine_deferred', False))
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
        same = all(str(row[k]) == selected[key][k] for k in FIELDS)
        if not same and selected[key]['url'] != row['url']:
            events = store.query("SELECT reason FROM data_review WHERE item_id=%s AND "
                                 "check_name='origin_transport' AND result='queued' ORDER BY review_id DESC LIMIT 1",
                                 (row['item_id'],))
            if events:
                same = transport_change(selected[key], row, json.loads(events[0]['reason']))
        if same:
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
            note = json.loads(a['boundary_note'] or '{}')
            a['rights_cache_hit'] = (a['requests'] > 0 and not a['rights_requests']
                                     and note.get('rights_cache_hit') is True)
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
        for pair in store.query('SELECT p.*,r.result,r.check_name FROM data_pair_review_task p LEFT JOIN data_review r '
                                'ON p.result_review_id=r.review_id WHERE text_id_a IN %s OR text_id_b IN %s',
                                (numbers, numbers)):
            a, b = pair['text_id_a'], pair['text_id_b']
            pairs[a if a in owners else b].append(pair)
            if pair['status'] != 'done':
                blocked.update((a, b))
    return attempts, pairs, owners, assignments, blocked


def _review_routes(store, pairs):
    """Count each pair once, using only observations bound to its current evidence."""
    tasks = {p['task_id']: p for group in pairs.values() for p in group}
    observed = {}
    left_ids = sorted({p['text_id_a'] for p in tasks.values()})
    if left_ids:
        for row in store.query("SELECT text_id,related_text_id,reason FROM data_review "
                               "WHERE text_id IN %s AND check_name='pair_triage' ORDER BY review_id", (left_ids,)):
            try:
                proof = json.loads(row['reason'])
            except (ValueError, TypeError):
                continue
            if not isinstance(proof, dict) or type(proof.get('task_id')) is not int:
                continue
            task = tasks.get(proof['task_id'])
            if (task and (row['text_id'], row['related_text_id']) == (task['text_id_a'], task['text_id_b'])
                    and proof.get('evidence_key') == task['evidence_key']):
                observed[task['task_id']] = proof
    routes = Counter()
    complete, recommended, pending = 0, 0, 0
    for number, task in tasks.items():
        proof = observed.get(number, {})
        route = proof.get('review_route')
        if task['status'] in ('queued_cpu', 'running_cpu'):
            route = 'awaiting_cpu'
        elif task['check_name'] == 'pair_alignment':
            route = 'human_alignment'
        elif route not in ('cpu_closed', 'human_incomplete', 'human_source', 'human_audit',
                           'low_overlap', 'llm_candidate'):
            route = 'unmarked'
        elif proof.get('metrics_complete') is True:
            complete += 1
            if route == 'llm_candidate':
                recommended += 1
                pending += task['status'] in ('queued', 'running')
        if task['status'] == 'done' and task['check_name'] == 'pair_cpu' and task.get('result') == 'low_overlap':
            route = 'cpu_closed'
        routes[route] += 1
    return dict(total_pairs=len(tasks), routes=routes, full_comparisons=complete,
                recommended=recommended, pending_recommended=pending,
                recommended_fraction=recommended / complete if complete else None)


def _ledger_inventory(store):
    """Use item IDs across all registrations. Never add overlapping manifest totals."""
    rows = {row['item_id']: row for row in store.items()}
    counts = Counter(r['project'] for r in rows.values())
    projects = [dict(project=p, blobs=n, selected=n, status='registered') for p, n in counts.items()]
    def objects():
        for item, row in rows.items():
            size = row['expected_bytes']
            band = ('rfc' if row['channel'] == 'RFC Editor' else 'below' if size < 64000 else
                    'small' if size < 128000 else 'main' if size < 512000 else 'large')
            yield dict(item_id=item, project=row['project'], native_key=row['native_key'],
                       primary_language=row['primary_language'], expected_bytes=size,
                       reason='selected', band=band, channel=row['channel'])
    return dict(projects=projects), rows, objects()


def _reconcile(store, directory=None, discovery=None):
    if directory is None:
        discovery, rows, objects = _ledger_inventory(store)
        selected, failed = rows.copy(), {}
        source = nullcontext(objects)
    else:
        selected, rows, failed = _load_rows(store, directory, discovery)
        source = (directory / 'objects.jsonl').open(encoding='utf-8')
    attempts, pairs, owners, assignments, blocked = _read_ledger(store, rows)
    projects, channels, languages, bands = (defaultdict(_stats) for _ in range(4))
    total, details, project_rows = _stats(), [], []
    total['llm_recommendation'] = _review_routes(store, pairs)
    for p in discovery['projects']:
        project = p['project']
        project_rows.append({**p, 'stats': projects[project] if p['blobs'] else _stats()})
        channels[p.get('channel', 'GitHub')]
    issues = {n: text_issues(store, n) for n in owners}
    with source as stream:
        for line in stream:
            obj = line if directory is None else json.loads(line)
            project = obj['project']
            if project not in projects:
                raise ValueError('Object outside discovery project list')
            language = obj.get('primary_language') or 'unknown'
            key = obj['item_id'] if directory is None else (project, obj['native_key'])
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
                holds, quality, quality_method = [], None, None
                if number:
                    reviews, holds, cutoff = review_state(store, item)
                    unresolved, text_cutoff = issues[number]
                    row['_issues'] = [r['check_name'] for r in unresolved]
                    row['_blocked'] = bool(unresolved or holds or number in blocked or row['dedup_state'] != 'checked')
                    q = latest_quality(store, item)
                    if q and (q['result'] == 'rejected' or (not holds and q['review_id'] > max(cutoff, text_cutoff))):
                        quality = q['result']
                        quality_method = q['check_name']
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
                    row['_quality_method'] = quality_method
                    row['_machine_deferred'] = quality is None and any(
                        h['check_name'] == 'machine_screen' and h['result'] == 'needs_review'
                        and h['text_id'] == number for h in reviews)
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
                detail = dict(project=project, native_key=obj['native_key'], outcome=outcome, channel=channel,
                              primary_language=language, band=obj['band'], expected_bytes=obj['expected_bytes'])
                if row:
                    detail.update({k: row[k] for k in ('item_id', 'text_id', 'status', 'reason', 'token_count',
                                                       'content_status', 'dedup_state')})
                    detail.update(attempts=[{k: a[k] for k in ('attempt_id', 'outcome', 'reason', 'requests',
                                  'bytes_in', 'rights_requests', 'rights_bytes_in', 'rights_cache_hit')} for a in attempts[item]],
                                  source_holds=[h['review_id'] for h in holds], quality=quality, quality_method=quality_method,
                                  machine_deferred=row.get('_machine_deferred', False),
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
                scope=('All registered MySQL items, including earlier batches. No unregistered discovery totals. '
                       'Local dev selections are internal only.' if directory is None else 'Discovered blobs and exact manifest registrations. Unique texts assigned to lowest in-scope '
                      'item ID, pairs to first in-scope side, text holds counted per affected body. Shared traffic '
                      'charged to recorded attempt. Internal ledger only. Dev selections and packages are simulations.'))


def supply_report(store, directory=None):
    discovery = None
    if directory is not None:
        directory = Path(directory)
        discovery = json.loads((directory / 'discovery.json').read_text(encoding='utf-8'))
    store.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ')
    store.query('START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY')
    try:
        return _reconcile(store, directory, discovery)
    finally:
        store.conn.rollback()
