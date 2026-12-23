"""Read-only reconciliation of a discovery directory against one MySQL environment."""
from collections import Counter, defaultdict
import json
from pathlib import Path

from .pipeline import manifest
from .sample import FILE_CATEGORIES, file_counts
from .selection import checked_rights, latest_quality, review_state
from .text_review import text_issues

METRICS = """
discovered target registered attempted attempts deferred_attempts retries failed_attempts requests bytes_in
rights_requests rights_bytes_in rights_cache_hits network_requests network_bytes retry_requests retry_bytes
complete complete_bytes counted below_32000 over_limit platform_truncated qualified no_count failed_no_count
platform_limit single_file_omitted record_too_big process_budget missing_root_license trivial_pr_change
screen_passed exact_excess unique_texts pending_merge checked pending_human pending_dedup
pending_quality pending_rights source_holds quality_passed quality_rejected selected
assigned internal_verified correction_required ready_for_quality machine_selected independent_selected machine_deferred machine_rejected machine_excluded
""".split()


def _excluded_reasons(screen):
    """Unresolved content leaves this batch. Operational failures still need attention."""
    try:
        proof = json.loads(screen['reason'])
        reasons, metrics = proof['reasons'], proof['metrics']
        if (proof.get('disposition') != 'review' or not isinstance(reasons, list)
                or not set(reasons) <= {'additional_license_review', 'license_conflict',
                                        'unconfirmed_origin_or_third_party', 'privacy_signal'}):
            return []
        scans = [metrics.get('scancode', {}), *metrics.get('scancode_components', [])]
        if any(scan.get('status') in ('unavailable', 'error') for scan in scans):
            return []
        return reasons
    except (KeyError, TypeError, ValueError, AttributeError):
        return []


def _stats():
    return dict.fromkeys(METRICS, 0) | {
        'files_internal_verified': Counter(dict.fromkeys(FILE_CATEGORIES, 0)),
        'files_below_32000': Counter(dict.fromkeys(FILE_CATEGORIES, 0)),
        'file_stats_missing': Counter(),
    } | {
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
    note = row['_note']
    for name, seconds in note.get('stage_metrics', {}).items():
        if name.endswith('_s'):
            stats['stage_seconds'][name] += seconds
    if note.get('semantic_change_review_required'):
        stats['hints']['semantic_change'] += 1
    if row['raw_location'] and row['rights_location']:
        stats['complete'] += 1
        stats['complete_bytes'] += row['expected_bytes']
    omitted_parts = (note.get('assembly') or {}).get('omitted_parts') or []
    if any(isinstance(part, dict) and part.get('why') == 'oversize' for part in omitted_parts):
        stats['single_file_omitted'] += 1
    limit_kind = note.get('limit_kind')
    if limit_kind in ('platform_limit', 'record_too_big', 'process_budget'):
        stats[limit_kind] += 1
    elif note.get('process_budget_exceeded') is True:
        stats['process_budget'] += 1
    if note.get('missing_root_license') is True:
        stats['missing_root_license'] += 1
    if (note.get('over_limit') is True or limit_kind in ('platform_limit', 'record_too_big')
            or (status == 'rejected' and 'record_too_big' in (row.get('reason') or ''))):
        stats['over_limit'] += 1
        stats['counted' if count is not None else 'no_count'] += 1
        return 'over_limit'
    if (note.get('trivial_pr_change') is True
            or (status == 'rejected' and (row.get('reason') or '').startswith(('Trivial PR change', 'Translation-only PR')))):
        stats['trivial_pr_change'] += 1
        stats['counted' if count is not None else 'no_count'] += 1
        return 'trivial_pr_change'
    if note.get('platform_truncated') is True:
        stats['platform_truncated'] += 1
        stats['counted' if count is not None else 'no_count'] += 1
        return 'platform_truncated'
    if count is None:
        stats['no_count'] += 1
        stats['failed_no_count'] += status == 'failed'
        return status
    stats['counted'] += 1
    if count < 32000:
        stats['below_32000'] += 1
        return 'below_32000'
    stats['qualified'] += 1
    machine_rejected = bool(row.get('_machine_rejected'))
    excluded = bool(row.get('_excluded_reasons'))
    if not row['text_id']:
        stats['machine_rejected'] += int(machine_rejected)
        stats['machine_deferred'] += int(row.get('_machine_deferred', False))
        stats['machine_excluded'] += int(excluded)
        if machine_rejected:
            stats['quality_rejected'] += 1
        return 'screen:' + (row['reason'] or status)
    stats['screen_passed'] += 1
    stats['source_holds'] += len(holds)
    stats['quality_passed'] += quality == 'passed'
    stats['quality_rejected'] += quality == 'rejected' or machine_rejected
    if row.get('_rights_issue'):
        stats['rights_issues'][row['_rights_issue']] += 1
    stats['machine_excluded'] += excluded
    if quality is None and not machine_rejected and not excluded and row['content_status'] != 'rejected':
        # Independent quality covers rights on this exact source. No separate permission inferred.
        stats['pending_rights'] += 1
        stats['pending_quality'] += 1
        if (not row['_blocked'] and not row.get('_machine_deferred')
                and row['content_status'] in ('pending_review', 'eligible', 'selected')):
            stats['ready_for_quality'] += 1
    selected = bool(assignment and assignment['selected'] and quality == 'passed'
                    and row['content_status'] == 'selected' and status == 'selected' and not row['_blocked'])
    stats['selected'] += selected
    if selected:
        stats['machine_selected' if row['_quality_method'] == 'machine_quality' else 'independent_selected'] += 1
    stats['machine_deferred'] += int(row.get('_machine_deferred', False))
    stats['machine_rejected'] += int(row.get('_machine_rejected', False))
    if assignment and assignment['batch_id']:
        stats['assigned'] += 1
        stats['internal_verified'] += bool(assignment['verified'])
        stats['correction_required'] += assignment['status'] == 'correction_required'
        stats['external_states'][assignment['external_status']] += 1
    if not owner:
        stats['exact_excess'] += 1
        return 'exact_excess'
    stats['unique_texts'] += 1
    if row['dedup_state'] == 'checked':
        stats['checked'] += 1
    elif not machine_rejected and not row.get('_machine_deferred'):
        stats['pending_merge'] += 1
    state = row['content_status']
    stats['text_states'][state] += 1
    if state in ('pending_human', 'pending_dedup'):
        stats[state] += 1
    stats['text_holds'].update(row['_issues'])
    for pair in pairs:
        stats['pair_states'][pair['status']] += 1
        if pair['result']:
            stats['pair_results'][pair['result']] += 1
    return 'unique_text'


def _load_rows(store, directory):
    """Match native identity and pinned URL, allowing deferred size and labels."""
    if directory is None:
        rows = {r['item_id']: r for r in store.items()
                if r['channel'] == 'GitHub' and r['kind'] in ('repo', 'pr')}
        return rows, rows, {}
    targets, rows, failed, ids = {}, {}, {}, {}
    for obj in manifest(Path(directory) / 'manifest.csv'):
        key = (obj['project'], obj['kind'], obj['native_key'])
        if key in targets:
            raise ValueError('Repeated discovery target')
        targets[key] = obj
        try:
            ids[store.lookup(obj)] = key
        except ValueError:
            failed[key] = 'not_registered'
    for row in store.items(ids):
        key = ids[row['item_id']]
        if row['url'] == targets[key]['url']:
            rows[key] = row
        else:
            failed[key] = 'registration_conflict'
    return targets, rows, failed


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
        scope = 'simulation' if store.simulation else 'real'
        for a in store.query('SELECT c.item_id,s.review_id AS selected,d.batch_id,b.status,b.external_status, '
                             "(b.status='internal_verified' AND b.scope=%s AND p.status='complete' "
                             'AND d.line_no BETWEEN 1 AND p.row_count) AS verified '
                             'FROM data_candidate c LEFT JOIN data_selection s USING(item_id,text_id) '
                             'LEFT JOIN output_delivery_sample d USING(item_id,text_id) '
                             'LEFT JOIN output_delivery_batch b USING(batch_id) '
                             'LEFT JOIN output_delivery_part p ON p.batch_id=d.batch_id AND p.part_no=d.part_no '
                             'WHERE c.item_id IN %s', (scope, ids)):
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
                               "WHERE text_id IN %s AND check_name='pair_overlap' ORDER BY review_id", (left_ids,)):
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
    complete = 0
    for number, task in tasks.items():
        proof = observed.get(number, {})
        if task['status'] in ('queued_cpu', 'running_cpu'):
            route = 'awaiting_cpu'
        elif 'whole_text' in proof:
            complete += 1
            route = {'done': 'cpu_closed', 'verified': 'awaiting_component'}.get(task['status'], 'human_overlap')
        elif task['check_name'] == 'pair_alignment':
            route = 'human_alignment'
        else:
            route = 'unmarked'
        routes[route] += 1
    return dict(total_pairs=len(tasks), routes=routes, full_comparisons=complete)


def _reconcile(store, directory=None):
    targets, rows, failed = _load_rows(store, directory)
    attempts, pairs, owners, assignments, blocked = _read_ledger(store, rows)
    projects, channels, languages, lines = (defaultdict(_stats) for _ in range(4))
    total, details, short_document_repos = _stats(), [], []
    total['pair_comparisons'] = _review_routes(store, pairs)
    issues = {n: text_issues(store, n) for n in owners}
    for key, spec in targets.items():
        project, channel, kind = spec['project'], spec['channel'], spec['kind']
        row = rows.get(key)
        language = (row or spec).get('primary_language') or 'unknown'
        outcome = failed.get(key, 'not_registered')
        file_scope, counts = None, None
        if row:
            item, number = row['item_id'], row['text_id']
            row['_note'] = json.loads(row['processing_note'] or '{}')
            if assignments[item]['verified']:
                file_scope = 'internal_verified'
            elif (row['raw_location'] and row['token_count'] is not None and row['token_count'] < 32000
                  and not row['_note'].get('over_limit')):
                file_scope = 'below_32000'
            if file_scope:
                try:
                    counts = file_counts(row['_note'])
                except ValueError:
                    pass  # Missing evidence is counted separately from a verified zero.
                if file_scope == 'below_32000' and kind == 'repo' and counts and counts['documents']:
                    short_document_repos.append(dict(item_id=item, project=project, url=row['url'],
                                                      token_count=row['token_count'], documents=counts['documents']))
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
                screens = [h for h in reviews if h['check_name'] == 'machine_screen'
                           and h['text_id'] == number]
                screen = screens[-1] if screens else None
                # A resolution of another finding does not clear this rejection.
                row['_machine_rejected'] = any(h['check_name'] == 'machine_screen' and h['result'] == 'rejected'
                                               for h in holds)
                row['_machine_deferred'] = quality is None and not row['_machine_rejected'] and bool(
                    screen and screen['result'] == 'needs_review')
                if row['_machine_deferred'] and not (unresolved or holds or number in blocked) and row['status'] == 'pending_review':
                    row['_excluded_reasons'] = _excluded_reasons(screen)
                if assignments[item]['selected'] and (not q or assignments[item]['selected'] != q['review_id']):
                    row['_blocked'] = True
            else:
                screens = store.query(
                    "SELECT review_id,result,reason FROM data_review WHERE item_id=%s "
                    "AND check_name='machine_screen' ORDER BY review_id DESC LIMIT 1", (item,))
                screen = screens[0] if screens else None
                row['_machine_rejected'] = bool(screen and screen['result'] == 'rejected')
                row['_machine_deferred'] = bool(screen and screen['result'] == 'needs_review')
                if row['_machine_deferred'] and row['status'] == 'pending_review':
                    row['_excluded_reasons'] = _excluded_reasons(screen)
        for stats in (total, projects[project], channels[channel], languages[language], lines[kind]):
            stats['discovered'] += 1
            stats['target'] += 1
            if row:
                if file_scope:
                    if counts is None:
                        stats['file_stats_missing'][file_scope] += 1
                    else:
                        stats['files_' + file_scope].update(counts)
                outcome = _candidate(stats, row, attempts[item], owners.get(number) == item,
                                     pairs[number], holds, quality, assignments[item])
            stats['outcomes'][outcome] += 1
        detail = dict(project=project, kind=kind, native_key=spec['native_key'], outcome=outcome, channel=channel,
                      primary_language=language, expected_bytes=(row or spec)['expected_bytes'])
        if row:
            detail.update({k: row[k] for k in ('item_id', 'text_id', 'status', 'reason', 'token_count',
                                               'content_status', 'dedup_state')})
            detail.update(attempts=[{k: a[k] for k in ('attempt_id', 'outcome', 'reason', 'requests',
                          'bytes_in', 'rights_requests', 'rights_bytes_in', 'rights_cache_hit')} for a in attempts[item]],
                          source_holds=[h['review_id'] for h in holds], quality=quality, quality_method=quality_method,
                          machine_deferred=row.get('_machine_deferred', False),
                          excluded_reasons=row.get('_excluded_reasons', []),
                          machine_rejected=row.get('_machine_rejected', False),
                          rights_issue=row.get('_rights_issue'),
                          text_holds=[h['review_id'] for h in issues[number][0]] if number else [],
                          open_pair=number in blocked,
                          next_run_at=str(row['next_run_at']) if row['status'] == 'queued' else None)
        details.append(detail)
    return dict(environment=store.mode, simulation=store.simulation, database=store.database,
                project_count=len(projects), projects=[dict(project=k, stats=v) for k, v in projects.items()],
                total=total, channels=channels, languages=languages, lines=lines, targets=details,
                short_document_repos=short_document_repos,
                file_scope='Ledger counts of retained Repo file and PR post-file occurrences. '
                           'Internally verified batches and retained samples below 32000 tokens are separate. '
                           'Documents are format-based candidates, not verified official documentation. '
                           'Patches, omissions and missing category evidence are excluded.',
                scope=('Registered GitHub repository and PR records across batches' if directory is None
                       else 'Distinct GitHub repository and PR targets in manifest.csv') +
                      '. One count per registered identity. Internal ledger only. No customer acceptance implied.')


def supply_report(store, directory=None):
    store.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ')
    store.query('START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY')
    try:
        return _reconcile(store, directory)
    finally:
        store.conn.rollback()
