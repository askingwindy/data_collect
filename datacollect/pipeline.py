import csv
import errno
from concurrent.futures import ThreadPoolExecutor
import json
import os
import re
import tempfile
import time
from hashlib import sha256
from itertools import islice
from threading import Event
from pathlib import Path
from pymysql import err
from pymysql.constants import ER

from . import reference, repo_policy
from .git_material import RepoCostDeferred, git_selective_enabled
from .engineering import SourceRejected
from .github_native import (FIELDS, PullLimit, LocalGitRejected, collect, normalize, license_url,
                            prefetch_details, prescreen_metadata, prescreen_details, pr_batch_size)
from .generated import generated_header
from .http_client import MAX_WAIT, HostDeferred, github_wait, retry_delay
from .objects import text_key
from .resources import ResourceLimitError, check_bytes, repo_body_byte_limit
from .signatures import signature
from .source_filter import PR_COMMIT_LIMIT, PR_CHANGED_FILE_LIMIT
from .store import Store, TaskOwnershipError, SourceUnavailable, collection_kind
from .text import length_status, same_text, utf8_digest
from .worker import raise_schema_error


def _manifest_error(line, row, stage, error):
    key = {name: row.get(name) for name in ('channel', 'project', 'kind', 'native_key')}
    return dict(line=line, **key, stage=stage, reason=str(error)[:500])


def _manifest_rows(path, errors=None):
    # Defer invalid UTF-8 to the individual record, not the stream's read-ahead buffer.
    with Path(path).open(newline='', encoding='utf-8', errors='surrogateescape') as stream:
        reader = csv.reader(iter(stream.readline, ''), strict=True)
        if next(reader, None) != FIELDS:
            raise ValueError('Manifest header must match the documented columns')
        offset = 0
        while True:
            line = offset + reader.line_num + 1
            start = stream.tell() if errors is not None else None
            try:
                values = next(reader, None)
            except csv.Error as exc:
                if errors is None:
                    raise
                errors.append(_manifest_error(line, {}, 'validate', exc))
                # A broken quote can consume later rows. Resume just after the bad line.
                stream.seek(start)
                stream.readline()
                offset = line
                reader = csv.reader(iter(stream.readline, ''), strict=True)
                continue
            if values is None:
                return
            if not values:
                continue
            row = {}
            try:
                # Reject surrogate-escaped bytes before any values reach MySQL or logs.
                ''.join(values).encode('utf-8')
                row = dict(zip(FIELDS, values))
                if len(values) != len(FIELDS) or not all(values[:5]):
                    raise ValueError('Incomplete manifest row or unexpected extra column')
                if row['expected_bytes'] and int(row['expected_bytes']) <= 0:
                    raise ValueError('expected_bytes must be positive')
                row = normalize({k: v or None for k, v in row.items()})
            except ValueError as exc:
                if errors is None:
                    raise
                errors.append(_manifest_error(line, row, 'validate', exc))
                continue
            yield line, row


def manifest(path):
    """Require the complete scope for inspection, reconciliation and export."""
    return [row for _, row in _manifest_rows(path)]


def _shard_ids():
    raw = os.getenv('DATACOLLECT_SHARD_IDS', '').strip()
    if not raw:
        return (1,)
    try:
        values = tuple(int(part) for part in raw.split(',') if part.strip())
    except ValueError as exc:
        raise ValueError('DATACOLLECT_SHARD_IDS must be comma-separated positive integers') from exc
    if not values or any(value < 1 or value > 65535 for value in values):
        raise ValueError('DATACOLLECT_SHARD_IDS must be comma-separated positive integers')
    return values


def register_rows(store, rows, shard_ids=None):
    """Isolate page-local failures without retrying a broken connection or a partial commit."""
    if shard_ids is None:
        shard_ids = _shard_ids()
    recoverable = (ValueError, err.DataError, err.IntegrityError, err.OperationalError)

    def check_error(exc):
        if isinstance(exc, err.OperationalError) and (
                not exc.args or exc.args[0] not in (ER.LOCK_WAIT_TIMEOUT, ER.LOCK_DEADLOCK)):
            raise exc

    try:
        result = (store.register_group(rows) if tuple(shard_ids) == (1,)
                  else store.register_group(rows, shard_ids=shard_ids))
        return result, {}
    except recoverable as exc:
        check_error(exc)
    # The page was rolled back. Keep the exact input positions, including failures.
    ids, failed = [], {}
    for index, row in enumerate(rows):
        try:
            ids.append(store.register(row) if tuple(shard_ids) == (1,)
                       else store.register(row, shard_ids=shard_ids))
        except recoverable as exc:
            check_error(exc)
            failed[index] = str(exc)[:500]
            ids.append(None)
    return ids, failed


def register_manifest(store, path, shard_ids=None):
    ids, errors = [], []
    remaining = _manifest_rows(path, errors)
    while page := list(islice(remaining, 100)):
        registered, failed = register_rows(store, [r for _, r in page], shard_ids=shard_ids)
        ids.extend(i for i in registered if i is not None)
        for index, reason in failed.items():
            errors.append(_manifest_error(*page[index], 'register', reason))
    errors.sort(key=lambda e: e['line'])
    return ids, errors


def validate_origin(row):
    return normalize(row)['kind']


def local_git_prescreen_enabled():
    return os.getenv('DATACOLLECT_LOCAL_GIT_PRESCREEN', '0') == '1'


def write_once(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    # Publish only a fully flushed file; interruption cannot leave a final half-file.
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(dir=path.parent, prefix='.writing-', delete=False) as stream:
            temporary = Path(stream.name)
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        try:
            os.link(temporary, path)
        except FileExistsError:
            if not same_text(path.read_bytes(), data):
                raise ValueError(f'Existing file differs; preserve it and review: {path}')
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def _raw_digest(raw):
    from .repo_stream import StagedRepoRaw
    return raw.sha256 if isinstance(raw, StagedRepoRaw) else sha256(raw).hexdigest()


def fetch(store, row):
    validate_origin(row)
    if not row.get('raw_location') and not row.get('rights_location'):
        return collect(store, row)
    from .selection import check_evidence
    if row['kind'] == 'pr':
        check_bytes(row['expected_bytes'])
        # Both objects must belong to one published attempt of this exact item.
        pair = re.fullmatch(rf"raw/{row['item_id']}/([1-9][0-9]*)\.bin", row.get('raw_location') or '')
        if not pair or row.get('rights_location') != f"rights/{row['item_id']}/{pair[1]}.txt":
            raise ValueError('Retained PR object pair changed')
    from .objects import supports_file_io
    if (row['kind'] == 'repo' and row.get('_stream_repo_raw')
            and supports_file_io(store.objects, 'materialize_file')):
        rights = store.objects.read(row['rights_location'])
        note = check_evidence(row, rights, None)
        from .repo_stream import stage_source_json
        with store.objects.materialize_file(row['raw_location']) as path:
            raw = stage_source_json(path, store.work)
    else:
        raw = store.objects.read(row['raw_location'])
        rights = store.objects.read(row['rights_location'])
        note = check_evidence(row, rights, None)
    if note['raw_sha256'] != _raw_digest(raw) or row['expected_bytes'] != len(raw):
        from .repo_stream import StagedRepoRaw
        if isinstance(raw, StagedRepoRaw):
            raw.close()
        raise ValueError('Retained source or rights evidence changed')
    note.update(retrieval='reuse saved full original; no network request',
                graphql_cost=0, graphql_requests=0, graphql_unknown=0, git_fetches=0)
    return raw, rights, note


def screen(row, text, rights, *, check_generated=True):
    if not rights.strip() or b'\0' in rights:
        return 'Missing licence material'
    if re.search(rb'(?im)^\s*(?:proprietary and confidential|no redistribution permitted|'
                 rb'redistribution (?:is )?(?:strictly )?prohibited|for internal use only)[.!\s]*$', rights):
        return 'Explicitly restricted source licence'
    header = text[:4096]
    if re.search(r'(?im)^[\s/*#-]*(?:proprietary and confidential|confidential [–-] internal use only)\b', header):
        return 'Explicit confidential source header'
    if check_generated and (generated := generated_header(row['native_key'], text)):
        return generated
    if re.search(r'(?im)^[ \t]*(?:#|//|/\*)[ \t]*(?:malware payload|ransomware payload|credential stealer)'
                 r'[ \t]*[:=-][ \t]*(?:deploy|infect|exfiltrate)\b', header):
        return 'Explicit malicious payload declaration'
    if len(text) > 32000 and (len(set(text)) < 4 or re.fullmatch(r'[\s\d,.;\[\]{}+-]+', text)):
        return 'Constant padding or numeric data without logic'
    return None


def limit_reason(kind, text_bytes, token_count=None):
    """Compare complete final bodies; the Repo byte budget is a worker resource policy."""
    if kind not in ('repo', 'pr'):
        raise ValueError('Expected repo or pr for whole-sample limits')
    if kind == 'repo':
        limit = repo_body_byte_limit()
        if limit and text_bytes > limit:
            return ('Repo body resource limit: complete final UTF-8 body exceeds '
                    f'DATACOLLECT_REPO_BODY_MAX_BYTES: {text_bytes} > {limit}; '
                    'skip the whole original ID without truncation')
        return None
    for metric, actual in (('BYTES', text_bytes), ('TOKENS', token_count)):
        name = f'DATACOLLECT_{kind.upper()}_MAX_{metric}'
        value = os.getenv(name)
        if value is None:
            continue
        if not value.isdecimal() or int(value) < 1:
            raise ValueError(f'{name} must be a positive integer')
        if actual is not None and actual > int(value):
            return f'Complete {kind} body exceeds {name}: {actual} > {int(value)}'
    return None


def prepare(store, row, text, rights, counter, *, compute_signature=True, recount=False):
    if repo_policy.grouped() and row['kind'] == 'pr':
        compute_signature = False
    start = time.perf_counter()
    # Stream the encoding into one digest, avoiding a second full body during tokenization.
    digest, size = utf8_digest(text)
    hashed = time.perf_counter()
    ceiling = limit_reason(row['kind'], size)
    match = None if ceiling else store.find_text(digest)
    found = time.perf_counter()
    count = None
    if not ceiling:
        count = match['token_count'] if match and not recount else counter.count(text)
        ceiling = limit_reason(row['kind'], size, count)
    timing = dict(hash_s=hashed-start, exact_lookup_s=found-hashed, tokenize_s=time.perf_counter()-found,
                  tokenization_calls=int(count is not None and (not match or recount)),
                  same_body_count_reused=bool(match and not recount),
                  candidate_body_reads=0, candidate_body_read_bytes=0)
    metrics = dict(text_bytes=size, line_breaks=text.count('\n'), token_count=count)
    status = 'rejected' if ceiling else length_status(count)
    reason = ceiling or {'rejected': 'Final body below 32000 tokens',
                         'pending_review': 'Source and content reviews pending'}[status]
    if status == 'pending_review':
        reject = screen(row, text, rights, check_generated=False)
        if not reject and (gate := reference.checks()):
            meta = dict(primary_language=row['primary_language'], token_count=count,
                        assembly=dict(method='repo-level' if row['kind'] == 'repo' else 'pull-request'))
            issue = reference.post_issue(gate, dict(meta=meta, text=text), min_tok=32000)
            if issue:
                reject = 'Reference quality: ' + issue
        if reject:
            status, reason = 'rejected', reject
    note = dict(stage_metrics=timing, count_s=timing['tokenize_s'])
    if signal := reference.density_signal(text, count, size=size):
        note['observed_token_density'] = signal
    plan = None
    if ceiling:
        note['over_limit'] = True
        note['limit_kind'] = 'local_resource_limit' if row['kind'] == 'repo' else 'record_too_big'
        if row['kind'] == 'repo':
            note['resource_skip'] = dict(kind='repo_final_body_bytes', actual=size, limit=repo_body_byte_limit())
    if status != 'pending_review':
        note['screened_out'] = metrics
    elif match:
        if any(match[k] != v for k, v in metrics.items()) or match['text_location'] != text_key(digest):
            raise ValueError('Stored text metadata conflicts with digest')
        plan = dict(match)
    else:
        plan = dict(metrics, text_sha256=digest, text_location=text_key(digest))
        if compute_signature:
            started = time.perf_counter()
            plan['sig_blob'] = signature(text, row['primary_language'])
            timing['signature_s'] = time.perf_counter() - started
    if plan and repo_policy.grouped() and row['kind'] == 'pr':
        plan.pop('sig_blob', None)
    return status, reason, plan, note


def build_boundary(row, raw, rights, boundary, *, raw_key=None, rights_key=None):
    url = license_url(row['project'], boundary['sha'], boundary['license_path'])
    boundary.update(project=row['project'], kind=row['kind'], native_key=row['native_key'], url=row['url'],
                    expected_bytes=len(raw), received_bytes=len(raw), rights_location=rights_key,
                    rights_url=url, rights_bytes=len(rights), raw_sha256=_raw_digest(raw),
                    rights_sha256=sha256(rights).hexdigest(), rights_status='candidate_unreviewed')
    return dict(raw_location=raw_key, rights_location=rights_key, expected_bytes=len(raw),
                rights_url=url, boundary_note=json.dumps(boundary, ensure_ascii=False))


def retain(store, row, raw, rights, boundary):
    item, attempt = row['item_id'], row['attempt_id']
    from .objects import supports_file_io
    from .repo_stream import StagedRepoRaw
    if isinstance(raw, StagedRepoRaw):
        raw_key = (store.objects.put_file(f'raw/{item}/{attempt}.bin', raw.path)
                   if supports_file_io(store.objects, 'put_file')
                   else store.objects.put(f'raw/{item}/{attempt}.bin', raw.path.read_bytes()))
    else:
        raw_key = store.objects.put(f'raw/{item}/{attempt}.bin', raw)
    rights_key = store.objects.put(f'rights/{item}/{attempt}.txt', rights)
    row['_retained'] = build_boundary(row, raw, rights, boundary, raw_key=raw_key, rights_key=rights_key)


def process(store, row, counter, fetcher=None, *, pending=(), prime=False, recheck=False, preview=False,
            fetch_source=None, on_built=None):
    return _process(store, row, counter, fetcher, pending if prime else (), recheck=recheck, preview=preview,
                    fetch_source=fetch_source, on_built=on_built)


def prefetch_single_commit_git(store, rows, *, blobs_only=False):
    """Batch leased PR endpoints, then optionally warm grouped PR body unions."""
    from .github_native import SHA, changed_paths, pr_slim_mode, public_project
    from .git_material import GitObjects

    if os.getenv('DATACOLLECT_GIT_BATCH', '0') != '1' or not pr_slim_mode():
        return
    if blobs_only:
        from .repo_policy import grouped
        if not grouped():
            return
    eligible, commits, project, repository_id = [], [], None, None
    for row in rows:
        if row.get('kind') != 'pr' or row.get('raw_location') or row.get('rights_location'):
            continue
        if row.get('_detail_prescreen', {}).get('reject') is True:
            continue
        detail = row.get('_detail')
        if not isinstance(detail, tuple) or len(detail) != 2 or row.get('_detail_error'):
            continue
        repo, pr = detail
        try:
            if (not isinstance(repo, dict) or not isinstance(pr, dict)
                    or public_project(repo) != row['project'] or not repo.get('id')
                    or type(pr.get('number')) is not int or row['native_key'] != f"pull/{pr['number']}"
                    or not pr.get('id') or pr.get('merged') is not True
                    or not pr.get('mergedAt') or pr.get('state') != 'MERGED'
                    or type((pr.get('commits') or {}).get('totalCount')) is not int
                    or not 1 <= pr['commits']['totalCount'] <= PR_COMMIT_LIMIT
                    or not all(isinstance(pr.get(key), str) and SHA.fullmatch(pr[key])
                               for key in ('baseRefOid', 'headRefOid'))):
                continue
            oids = [pr['baseRefOid'], pr['headRefOid']]
            if pr['commits']['totalCount'] != 1:
                if not git_selective_enabled():
                    continue
                # Only already complete platform pages can supply extra tips.
                # Partial or malformed inventories keep the individual path.
                pages = [pr['commits'], pr.get('files') or {}]
                if any(not isinstance(page.get('nodes'), list)
                       or (page.get('pageInfo') or {}).get('hasNextPage') is not False
                       or type(page.get('totalCount')) is not int
                       or page['totalCount'] != len(page['nodes']) for page in pages):
                    continue
                nodes = [node['commit'] for node in pages[0]['nodes']]
                extra = [node['oid'] for node in nodes]
                if (len(set(extra)) != len(extra) or extra[-1] != pr['headRefOid']
                        or any(not isinstance(oid, str) or not SHA.fullmatch(oid) for oid in extra)
                        or any(not isinstance(node.get('message'), str) for node in nodes)
                        or type(pr.get('changedFiles')) is not int or not 0 <= pr['changedFiles'] <= PR_CHANGED_FILE_LIMIT
                        or any(not isinstance(f.get('path'), str) or not f['path']
                               or f.get('changeType') not in
                               ('ADDED', 'CHANGED', 'COPIED', 'DELETED', 'MODIFIED', 'RENAMED', 'UNCHANGED')
                               for f in pages[1]['nodes'])):
                    continue
                changed_paths(pages[1]['nodes'], pr['changedFiles'])
                oids.extend(extra)
            note = json.loads(row.get('boundary_note') or '{}')
            expected = note.get('repository_id')
            if (expected is not None and expected != repo['id']) or (
                    project is not None and (row['project'], repo['id']) != (project, repository_id)):
                continue
            store.check_fetch_owner(row)
            if blobs_only:
                if (row.get('_registry_github_repo_id')
                        and row['_registry_github_repo_id'] != repo['id']):
                    continue
                if type(pr.get('changedFiles')) is not int or not 0 <= pr['changedFiles'] <= PR_CHANGED_FILE_LIMIT:
                    continue
                from .repository_licenses import license_hint
                if license_hint((repo.get('licenseInfo') or {}).get('spdxId')) == 'block':
                    continue
        except (ValueError, TypeError, KeyError, AttributeError):
            continue
        project, repository_id = row['project'], repo['id']
        eligible.append(row)
        commits.extend(oids)
    if len(eligible) < 2:
        return
    started = time.perf_counter()
    git = GitObjects(store.work, project)
    before_fetches = git.fetches
    git.select_pr_cache()
    try:
        # Depth five retains the single-commit reconstruction warm path and
        # supplies immediate merge parents for every complete commit inventory.
        # ensure() caps each request at 100 objects; each PR still verifies Git.
        if blobs_only:
            git.prefetch_pr_bodies(
                [row['_detail'][1] for row in eligible],
                check_owner=lambda index: store.check_fetch_owner(eligible[index]),
            )
        else:
            git.ensure(commits, depth=5)
    except (ConnectionError, TimeoutError, ValueError, OSError):
        pass  # An unavailable peer SHA must not prevent individual fixed-SHA recovery.
    finally:
        fetches = git.fetches - before_fetches
        if fetches:
            store.record_traffic(
                eligible[0], fetches, 0,
                usage=dict(graphql_cost=0, graphql_requests=0, graphql_unknown=0,
                           git_batch_fetches=fetches, bytes_complete=False,
                           elapsed_s=time.perf_counter() - started),
            )


def _load_repo_label(store, row):
    from .assembly import DOMAINS
    if (row['kind'] == 'pr' and not row.get('raw_location') and row.get('source_id')
            and row.get('domain') not in DOMAINS):
        label = store.repo_label(row['source_id'])
        if label and label['domain'] in DOMAINS:
            row['_repo_label'] = label


def _process(store, row, counter, fetcher, batch_tail, *, recheck=False, preview=False,
             fetch_source=None, on_built=None):
    if row['kind'] != 'repo':
        return _process_item(store, row, counter, fetcher, batch_tail, recheck=recheck,
                             preview=preview, fetch_source=fetch_source, on_built=on_built)
    from .repo_stream import StagedRepoRaw
    staged = []
    previous = row.get('_stream_repo_raw')
    had_flag = '_stream_repo_raw' in row
    row['_stream_repo_raw'] = True

    def source(store, row):
        result = (fetch_source or fetcher or fetch)(store, row)
        if isinstance(result[0], StagedRepoRaw):
            staged.append(result[0])
        return result

    try:
        if fetch_source is None:
            _load_repo_label(store, row)
        return _process_item(store, row, counter, fetcher, batch_tail, recheck=recheck,
                             preview=preview, fetch_source=source, on_built=on_built)
    except (ResourceLimitError, MemoryError, OSError) as exc:
        if isinstance(exc, OSError) and exc.errno not in (errno.ENOSPC, errno.EDQUOT):
            raise
        from .resources import byte_budget
        mode = 'recheck' if recheck else 'collection'
        reason = f'Repo {mode} resources unavailable ({type(exc).__name__}); retry original ID: {exc}'
        if preview:
            return dict(status='cost_deferred', reasons=[reason], reason_code='repo_process_deferred')
        if recheck:
            # The explicit recheck caller restores needs_review with its original
            # evidence on tool failures; do not replace that state with collection deferral.
            raise
        store.defer_repo_cost(row, reason, budget_kind='process_resources', budget_limit=byte_budget())
        return
    finally:
        for material in staged:
            material.close()
        if had_flag:
            row['_stream_repo_raw'] = previous
        else:
            row.pop('_stream_repo_raw', None)


def _process_item(store, row, counter, fetcher, batch_tail, *, recheck=False, preview=False,
                  fetch_source=None, on_built=None):
    from .assembly import AssemblyRejected, MissingPRFile, build, build_parsed
    start = time.perf_counter()
    if fetch_source is None:
        _load_repo_label(store, row)
    try:
        if fetcher is None:
            store.check_fetch_owner(row)
        if batch_tail:
            prefetch_details((row, *batch_tail))
            # The shared request may have outlived the lease. Do not start
            # per-PR pagination, Git or fallback reads for an old attempt.
            store.check_fetch_owner(row)
            prescreen_metadata(store, (row, *batch_tail))
            prefetch_single_commit_git(store, (row, *batch_tail))
            prescreen_details(store, (row, *batch_tail))
            prefetch_single_commit_git(store, (row, *batch_tail), blobs_only=True)
        raw, rights, boundary = (fetch_source or fetcher or fetch)(store, row)
    except SourceUnavailable as exc:
        store.cancel_unavailable_source(row, reason=exc.reason)
        return
    except SourceRejected as exc:
        if preview:
            return dict(status='rejected', reasons=[str(exc)], reason_code=exc.reason)
        rejection = {'source_rejection': exc.reason, 'early_skip': True}
        if getattr(exc, 'evidence', None):
            rejection['source_rejection_evidence'] = exc.evidence
        store.finish(row, 'rejected', str(exc), reason_code=exc.reason,
                     processing_note=json.dumps(rejection))
        return
    except LocalGitRejected as exc:
        store.finish(row, 'rejected', str(exc), reason_code=exc.verdict['reason_code'],
                     processing_note=json.dumps({'local_git_prescreen': exc.verdict}))
        return
    except PullLimit as exc:
        limit_kind = 'platform_truncated' if exc.reason == 'platform_truncated' else 'local_resource_limit'
        store.finish(row, 'rejected', str(exc),
                     processing_note=json.dumps({exc.reason: True, 'limit_kind': limit_kind}))
        return
    except RepoCostDeferred as exc:
        if preview:
            code = 'repo_estimate_deferred' if exc.budget_kind == 'estimate' else 'repo_cost_deferred'
            return dict(status='cost_deferred', reasons=[str(exc)], reason_code=code)
        store.defer_repo_cost(row, str(exc), budget_kind=exc.budget_kind, budget_limit=exc.budget_limit)
        return
    if row.get('_repo_label'):
        boundary['repo_label'] = row['_repo_label']
    fetched = time.perf_counter()
    if row.get('expected_bytes') is not None and len(raw) != row['expected_bytes']:
        raise ValueError('Retained original differs from registered length')
    pre_screen_enabled = recheck or (
        (fetcher is None and os.getenv('DATACOLLECT_PRE_SCREEN', '1') != '0')
        or (fetcher is not None and os.getenv('DATACOLLECT_PRE_SCREEN') == '1')
    )
    had_retained = bool(row.get('raw_location') and row.get('rights_location'))
    if had_retained and (recheck or (row['kind'] == 'pr' and not fetcher)):
        # fetch() verified both immutable inputs. Only this attempt's traffic changes.
        row['_retained'] = dict(raw_location=row['raw_location'], rights_location=row['rights_location'],
                                expected_bytes=len(raw), rights_url=row['rights_url'],
                                boundary_note=json.dumps(boundary, ensure_ascii=False))
    elif pre_screen_enabled and not had_retained:
        # Defer all object uploads until build + prepare + pre-screen pass.
        row['_retained'] = build_boundary(row, raw, rights, boundary)
    else:
        retain(store, row, raw, rights, boundary)
        if row['kind'] == 'pr':
            store.retain_pr(row, **row['_retained'])
    row.update(row['_retained'])
    from .repo_stream import StagedRepoRaw
    if row['kind'] == 'pr':
        check_bytes(len(raw))
    parsed_raw = None
    try:
        try:
            if isinstance(raw, StagedRepoRaw):
                parsed_raw = raw.source
                text, note = build_parsed(row, parsed_raw)
            elif pre_screen_enabled and getattr(build, '__module__', None) == 'datacollect.assembly':
                parsed_raw = json.loads(raw.decode('utf-8'))
                text, note = build_parsed(row, parsed_raw)
            else:
                text, note = build(row, raw)
        except MissingPRFile:
            from .git_material import GitObjects
            if recheck or 'upstream_restore' in boundary:
                raise
            if parsed_raw is None:
                parsed_raw = json.loads(raw)
            boundary['upstream_restore'] = GitObjects(store.work, row['project']).restore_evidence(parsed_raw)
            row['_retained']['boundary_note'] = row['boundary_note'] = json.dumps(boundary, ensure_ascii=False)
            if pre_screen_enabled and getattr(build, '__module__', None) == 'datacollect.assembly':
                text, note = build_parsed(row, parsed_raw)
            else:
                text, note = build(row, raw)
    except AssemblyRejected as exc:
        del raw, parsed_raw
        message = str(exc)
        extra_fields = dict(row['_retained'])
        if exc.reason_code:
            extra_fields['reason_code'] = exc.reason_code
        rejection_note = dict(assembly_rejection=True, diagnostics=exc.diagnostics) if exc.diagnostics else {}
        if 'record_too_big' in message:
            rejection_note.update(over_limit=True, limit_kind='record_too_big')
        elif message.startswith(('Trivial PR change', 'Translation-only PR')):
            rejection_note['trivial_pr_change'] = True
        if rejection_note:
            extra_fields['processing_note'] = json.dumps(rejection_note)
        if preview:
            return dict(status='rejected', reasons=[message], **rejection_note)
        store.finish(row, 'rejected', message, **extra_fields)
        return
    if not pre_screen_enabled:
        del raw, parsed_raw  # Already retained. Release the original before allocating token IDs.
    # Git restoration is complete; only CPU checks and publication remain.
    if on_built is not None:
        on_built()
    cleaned = time.perf_counter()
    metadata = {key: note[key] for key in ('domain', 'primary_language', 'type', 'author', 'public_date')}
    row.update(metadata)
    compatibility = (reference.collection_issues(dict(text=text, meta=note))
                     if not pre_screen_enabled and row['kind'] in ('repo', 'pr') else [])
    status, reason, plan, stats = prepare(store, row, text, rights, counter,
                                        compute_signature=not pre_screen_enabled and not compatibility, recount=recheck)
    pre_review = None
    retain_objects = not pre_screen_enabled or had_retained or bool(stats.get('resource_skip'))
    if status == 'pending_review' and pre_screen_enabled:
        from .machine_checks import assess
        pre_started = time.perf_counter()
        assess_row = dict(row, token_count=plan['token_count'], **metadata,
                          boundary_note=row['_retained']['boundary_note'])
        if getattr(assess, '__module__', None) == 'datacollect.machine_checks':
            scan_context = getattr(store, '_license_scan_window', None)
            scan_window = (scan_context[1] if row['kind'] == 'pr' and not recheck
                           and isinstance(scan_context, tuple) else None)
            proof = assess(assess_row, text, rights, note, raw, parsed=parsed_raw,
                           scan_window=scan_window)
        else:
            proof = assess(assess_row, text, rights, note, raw)
        del parsed_raw
        stats['stage_metrics']['pre_screen_s'] = time.perf_counter() - pre_started
        proof['rights_sha256'] = boundary.get('rights_sha256')
        proof['raw_sha256'] = boundary.get('raw_sha256')
        proof['rights_url'] = row['rights_url']
        proof['token_count'] = plan['token_count']
        if plan.get('text_sha256'):
            proof['text_sha256'] = plan['text_sha256'].hex()
        reference_hold = bool(proof.get('reference_delivery_issues'))
        if proof['passed'] is not True or reference_hold:
            summary = {
                'disposition': proof.get('disposition'),
                'reasons': proof.get('reasons'),
                'license_family': proof.get('license_family'),
                'license_scope': proof.get('license_scope'),
                'repository_spdx': (proof.get('metrics') or {}).get('repository_spdx'),
            }
            scancode_summary = (proof.get('metrics') or {}).get('scancode')
            if scancode_summary is not None:
                summary['scancode'] = scancode_summary
            if proof.get('diagnostics'):
                summary['diagnostics'] = proof['diagnostics']
            if reference_hold:
                summary['reference_delivery_issues'] = proof['reference_delivery_issues']
                summary['quality_passed'] = proof['passed'] is True
            stats['machine_screen_summary'] = summary
        if proof['passed'] is True and reference_hold:
            status, reason = 'pending_review', 'reference_delivery_incompatible: quality passed; reference export deferred'
            pre_review = ('machine_screen', 'needs_review', proof)
            retain_objects = True
            plan.pop('sig_blob', None)
        elif proof['passed'] is True:
            retain_objects = True
            pre_review = ('machine_screen', 'passed', proof)
            if not (repo_policy.grouped() and row['kind'] == 'pr') and not plan.get('sig_blob') and (recheck or not plan.get('text_id') or plan.get('dedup_state', 'pending') == 'pending'):
                sig_started = time.perf_counter()
                plan['sig_blob'] = signature(text, row['primary_language'])
                stats['stage_metrics']['signature_s'] = time.perf_counter() - sig_started
        elif proof.get('disposition') == 'reject':
            status, reason = 'quality_rejected', 'machine_screen: rejected'
            pre_review = ('machine_screen', 'rejected', proof)
            stats['screened_out'] = dict(text_bytes=plan['text_bytes'], line_breaks=plan['line_breaks'],
                                         token_count=plan['token_count'])
            if not retain_objects:
                plan = None
            else:
                plan.pop('sig_blob', None)
        else:
            status, reason = 'pending_review', 'machine_screen: needs_review'
            pre_review = ('machine_screen', 'needs_review', proof)
            retain_objects = True
            plan.pop('sig_blob', None)
    elif pre_screen_enabled:
        del parsed_raw
    elif status == 'pending_review' and compatibility:
        # The unscreened/manual lane has no quality pass to claim. Defer it
        # before publishing a signature; an explicit same-ID recheck can resume.
        status, reason = 'needs_review', 'reference_delivery_incompatible: reference export deferred; quality pending'
        stats['machine_screen_summary'] = dict(quality_passed=None, reference_delivery_issues=compatibility)
        plan.pop('sig_blob', None)
    if preview:
        disposition = pre_review[1] if pre_review else status
        evidence = pre_review[2] if pre_review else {}
        reasons = list(evidence.get('reasons') or [])
        if evidence.get('passed') is True and evidence.get('reference_delivery_issues'):
            reasons.extend(issue['reason_code'] for issue in evidence['reference_delivery_issues'])
        outcome = dict(status={'passed': 'would_recheck_pass', 'needs_review': 'needs_review'}.get(
            disposition, disposition), reasons=reasons if pre_review else [reason])
        if stats.get('resource_skip'):
            outcome.update(reason_code='repo_body_resource_limit', resource_skip=stats['resource_skip'])
        return outcome
    before = time.perf_counter()
    if pre_screen_enabled:
        if retain_objects and not had_retained:
            retain(store, row, raw, rights, boundary)
        del raw
    if retain_objects and plan and not plan.get('text_id'):
        from .objects import supports_file_io
        if row['kind'] == 'repo' and supports_file_io(store.objects, 'put_text'):
            store.objects.put_text(plan['text_location'], text)
        else:
            store.objects.put(plan['text_location'], text.encode())
    stats['stage_metrics'].update(fetch_s=fetched-start, clean_s=cleaned-fetched, text_publish_s=time.perf_counter()-before)
    note.update(stats)
    store.finish(row, status, reason, plan=plan, pre_review=pre_review,
                 processing_note=json.dumps(note, ensure_ascii=False),
                 **metadata, **row['_retained'])


class _PROverlap:
    """One next fetch, with a thread-owned connection and normal fetch rules."""
    def __init__(self, store, stop):
        self.store, self.stop = store, stop
        self.executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix='pr-fetch')
        self.pending = None

    def _fetch(self, row):
        worker_store = Store()
        try:
            if (worker_store.work != self.store.work
                    or worker_store.database != self.store.database):
                raise ValueError('PR overlap store environment changed')
            worker_store.check_fetch_owner(row)
            _load_repo_label(worker_store, row)
            return fetch(worker_store, row), row
        finally:
            worker_store.close()

    def source(self, store, row):
        if self.pending is None:
            _load_repo_label(store, row)
            return fetch(store, row)
        item_id, future = self.pending
        if item_id != row['item_id']:
            raise ValueError('PR overlap order changed')
        self.pending = None
        result, fetched_row = future.result()
        store.check_fetch_owner(row)
        # The fetch owns a row copy; apply its consumed metadata only after it
        # finishes, preserving the label looked up by the main processing stage.
        label = row.get('_repo_label')
        row.clear()
        row.update(fetched_row)
        if label is not None:
            row['_repo_label'] = label
        return result

    def start(self, row):
        if self.pending is None and not self.stop.is_set():
            self.pending = (row['item_id'], self.executor.submit(self._fetch, dict(row)))

    def close(self):
        # Drain before changing interrupted ownership or finishing the batch.
        self.executor.shutdown(wait=True, cancel_futures=True)


def interrupt_batch(store, rows):
    for pending in rows:
        try:
            store.finish(pending, 'interrupted', 'Operator interrupt', **pending.get('_retained', {}))
        except SourceUnavailable as exc:
            store.cancel_unavailable_source(pending, reason=exc.reason)
        except TaskOwnershipError:
            pass


def download_failed(store, rows, error):
    kind = type(error).__name__
    reason = f'{kind}: {str(error)[:500]}'
    deferred = isinstance(error, HostDeferred) and error.no_request
    counts = {} if deferred or retry_delay(error, 1) is None else store.failed_download_counts(rows)
    delays = {r['item_id']: retry_delay(error, counts.get(r['item_id'], 0) + 1) for r in rows}
    return store.fail_downloads(rows, reason, delays, deferred=deferred)


def run(store, ids, worker, counter, fetcher=None, *, once=False, stop=None, refill=True):
    from . import pr_refill
    from .repository_licenses import ScanWindow

    # single_machine keeps this Store alive across inventory batches and refill.
    # A fresh worker/store starts a fresh window; explicit rechecks bypass it.
    scan_context = getattr(store, '_license_scan_window', None)
    if not isinstance(scan_context, tuple) or scan_context[0] != worker:
        scan_context = (worker, ScanWindow())
        store._license_scan_window = scan_context

    results = []
    stop = stop or Event()
    # Repo workers share process configuration with PR workers but always claim
    # one repository; PR-only settings must not constrain that independent lane.
    batch_size = (1 if fetcher or collection_kind() == 'repo' else
                  pr_batch_size() if 'DATACOLLECT_PR_BATCH' in os.environ else None)
    replenish = pr_refill.callback(store, worker, stop=stop) if pr_refill.enabled(
        ids, fetcher, allowed=refill) else None
    while not stop.is_set():
        cooldown = 0 if fetcher else github_wait('graphql')
        claim_options = dict(bundle=fetcher is None, local_only=cooldown > 0,
                             pr_limit=1 if cooldown else batch_size)
        if replenish is not None and not cooldown:
            claim_options['refill'] = replenish
        rows = store.claim_batch(ids, worker, **claim_options)
        if not rows:
            if replenish is not None and getattr(store, '_refill_progress', False) is True:
                if once:
                    break
                continue
            delay = store.queued_delay(ids) if ids and not once else None
            if cooldown and (not ids or once or delay is not None):
                delay = cooldown
            if delay is None or not 0 < delay <= MAX_WAIT:
                break
            stop.wait(min(2, delay) if cooldown else delay)
            continue
        if fetcher is None and local_git_prescreen_enabled() and rows:
            unretained_prs = [
                r for r in rows
                if r.get('kind') == 'pr' and not r.get('raw_location') and not r.get('rights_location')
            ]
            if unretained_prs and len({r['project'] for r in unretained_prs}) == 1:
                from .git_material import GitObjects
                git = None
                prescreen_started = time.perf_counter()
                try:
                    for row in unretained_prs:
                        store.check_fetch_owner(row)
                    git = GitObjects(store.work, unretained_prs[0]['project'])
                    verdicts = git.prescreen_pr_batch(unretained_prs)
                except KeyboardInterrupt:
                    interrupt_batch(store, rows)
                    if once:
                        raise
                    return results
                except Exception as exc:
                    raise_schema_error(exc)
                    verdicts = {}
                if git is not None:
                    store.record_traffic(
                        unretained_prs[0], git.fetches, 0,
                        usage=dict(graphql_cost=0, graphql_requests=0, graphql_unknown=0,
                                   local_git_before_candidates=len(unretained_prs),
                                   local_git_before_checked=len(verdicts),
                                   local_git_before_rejected=sum(
                                       v.get('reject') is True for v in verdicts.values()),
                                   git_fetches=git.fetches, bytes_complete=git.fetches == 0,
                                   elapsed_s=time.perf_counter() - prescreen_started),
                    )
                if verdicts:
                    unretained_ids = {r['item_id'] for r in unretained_prs}
                    remaining_rows = []
                    for row in rows:
                        match = re.fullmatch(r'pull/([1-9][0-9]*)', str(row.get('native_key') or ''))
                        verdict = verdicts.get(int(match[1])) if match and row['item_id'] in unretained_ids else None
                        if verdict and verdict.get('reject') is True:
                            superseded = False
                            try:
                                store.finish(
                                    row, 'rejected', verdict['reason'],
                                    reason_code=verdict['reason_code'],
                                    processing_note=json.dumps({'local_git_prescreen': dict(
                                        verdict, stage='before_details')}, ensure_ascii=False),
                                )
                            except SourceUnavailable as exc:
                                store.cancel_unavailable_source(row, reason=exc.reason)
                            except TaskOwnershipError:
                                superseded = True
                            result = store.items([row['item_id']])[0]
                            results.append({
                                'item_id': row['item_id'],
                                'status': 'superseded' if superseded else result['status'],
                                'token_count': None if superseded else result['token_count'],
                            })
                            print(json.dumps(results[-1], ensure_ascii=False), flush=True)
                        else:
                            remaining_rows.append(row)
                    rows = remaining_rows
        overlap = (_PROverlap(store, stop) if fetcher is None
                   and os.getenv('DATACOLLECT_PR_OVERLAP') == '1'
                   and len(rows) > 1 and all(r.get('kind') == 'pr' for r in rows) else None)
        if overlap is not None:
            for row in rows:
                row['_prefetch_ids'] = ids
        try:
            for index, row in enumerate(rows):
                superseded = False
                try:
                    if fetcher:
                        process(store, row, counter, fetcher)
                    else:
                        row['_prefetch_ids'] = ids
                        overlap_options = {}
                        if overlap is not None:
                            overlap_options['fetch_source'] = overlap.source
                            if index + 1 < len(rows):
                                overlap_options['on_built'] = lambda: overlap.start(rows[index + 1])
                        if len(rows) > 1:
                            # Earlier rows may have taken longer than a lease. An
                            # individual takeover need not invalidate its siblings.
                            store.check_fetch_owner(row)
                            process(store, row, counter, pending=rows[index + 1:], prime=index == 0, **overlap_options)
                        else:
                            process(store, row, counter, **overlap_options)
                except SourceUnavailable as exc:
                    store.cancel_unavailable_source(row, reason=exc.reason)
                except TaskOwnershipError:
                    superseded = True
                except KeyboardInterrupt:
                    if overlap is not None:
                        overlap.close()
                    interrupt_batch(store, rows[index:])
                    if once:
                        raise
                    return results
                except Exception as exc:
                    raise_schema_error(exc)
                    try:
                        if not (row.get('_retained') or {}).get('raw_location') and retry_delay(exc, 1) is not None:
                            superseded = row['item_id'] in download_failed(store, [row], exc)
                        else:
                            extra = dict(row.get('_retained', {}))
                            if isinstance(exc, ResourceLimitError):
                                extra['processing_note'] = json.dumps(
                                    {'limit_kind': 'process_budget', 'process_budget_exceeded': True})
                            elif type(exc).__name__ == 'MissingRootLicense':
                                extra['processing_note'] = json.dumps(
                                    {'missing_root_license': True})
                            store.finish(row, 'failed', f'{type(exc).__name__}: {str(exc)[:500]}', **extra)
                    except SourceUnavailable as exc:
                        store.cancel_unavailable_source(row, reason=exc.reason)
                    except TaskOwnershipError:
                        superseded = True
                if overlap is not None and overlap.pending is not None and overlap.pending[0] == row['item_id']:
                    try:
                        overlap.pending[1].result()
                    except Exception as exc:
                        raise_schema_error(exc)
                        pass
                    overlap.pending = None
                result = store.items([row['item_id']])[0]
                results.append({'item_id': row['item_id'], 'status': 'superseded' if superseded else result['status'],
                                'token_count': None if superseded else result['token_count']})
                print(json.dumps(results[-1], ensure_ascii=False), flush=True)
        finally:
            if overlap is not None:
                overlap.close()
        if once:
            break
    return results
