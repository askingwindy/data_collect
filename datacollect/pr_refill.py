"""Collector-owned, one-page PR replenishment under the source inventory lock."""
import json
import sys
import time
from urllib.error import HTTPError

import pymysql
import urllib3

from . import github_auth, github_native, http_client
from .store import TaskOwnershipError, collection_kind
from .repo_policy import grouped


def enabled(ids, fetcher=None, *, allowed=True):
    """Explicit scopes and offline/custom collection never grow the input queue."""
    return (allowed and ids is None and fetcher is None and (collection_kind() == 'pr' or (grouped() and collection_kind() is None))
            and github_auth.has_credentials())


def callback(store, worker, *, stop=None):
    def refill(source_id):
        if (stop is not None and stop.is_set()) or http_client.github_wait('graphql'):
            return False
        started = time.perf_counter()
        before = http_client.stats(local=True)
        state = page = None
        info = {}
        retry_after, error, error_type, cleanup_error_type = 0, None, None, None
        success, unavailable, quota, status = False, False, False, 'skipped'
        try:
            state = store.claim_refill_source(source_id, worker)
            if state is not None and not state.get('exhausted') and state.get('channel') == 'GitHub':
                direction = state.get('direction', 'DESC')
                store._require_refill_owner(source_id, worker)
                page = github_native.merged_pr_page(
                    state['project'], state.get('cursor'), repository_id=state.get('github_repo_id'),
                    direction=direction, request_info=info,
                    **({'cached_screen': lambda pairs: github_native.cached_pr_rejections(store.work, pairs)}
                       if grouped() else {}),
                    **({'merged_before': state['merged_before']} if state.get('merged_before') else {}))
                if stop is not None and stop.is_set():
                    status = 'interrupted'
                else:
                    commit_kwargs = dict(repo_id=page['repo_id'], project=page['project'],
                                         total=page['total'], direction=direction)
                    if page.get('boundary'):
                        commit_kwargs['boundary'] = page['boundary']
                    store.commit_refill_page(
                        source_id, worker, state.get('cursor'), page['rows'], page['next_cursor'], page['exhausted'],
                        **commit_kwargs)
                    success, status = True, 'published'
        except TaskOwnershipError as exc:
            status, error_type = 'ownership_lost', type(exc).__name__
            error = str(exc)[:400]
        except (OSError, ValueError, KeyError, TypeError, urllib3.exceptions.HTTPError) as exc:
            status, error_type = 'failed', type(exc).__name__
            unavailable = isinstance(exc, github_native.RefillUnavailable)
            quota = isinstance(exc, HTTPError) and (exc.code == 429 or (
                exc.code == 403 and getattr(exc, 'retry_after', None) is not None))
            if quota:
                status = 'deferred' if getattr(exc, 'no_request', False) else 'rate_limited'
            retry_after = max(21600 if unavailable else 60, http_client.github_wait('graphql'),
                              (getattr(exc, 'retry_after', None) or 0) if quota else 0)
            error = str(exc)[:400]
        except BaseException as exc:
            status = 'interrupted' if isinstance(exc, (KeyboardInterrupt, SystemExit)) else 'failed'
            error_type, error = type(exc).__name__, str(exc)[:400]
            raise
        finally:
            primary = sys.exc_info()[1]
            try:
                if state is not None:
                    options = dict(retry_after=retry_after, error=error, unavailable=unavailable)
                    if quota:
                        options['failure'] = False
                    released = store.release_refill_source(
                        source_id, worker, **options)
                    if released is False:
                        success = False
                        cleanup_error_type = 'TaskOwnershipError'
                        if primary is None:
                            status = 'ownership_lost'
                            if error_type is None:
                                error_type = 'TaskOwnershipError'
                                error = 'PR inventory lock no longer owned during cleanup'
                    elif type(released) in (int, float):
                        retry_after = released
            except (TaskOwnershipError, OSError, pymysql.Error) as exc:
                # Cleanup cannot mask an interrupted page or take down a worker
                # solely because this source's advisory lock disappeared.
                success = False
                cleanup_error_type = type(exc).__name__
                if primary is None:
                    status = 'ownership_lost'
                    if error_type is None:
                        error_type, error = type(exc).__name__, str(exc)[:400]
            except BaseException:
                if primary is None:
                    raise
            finally:
                if state is not None or error_type is not None:
                    after = http_client.stats(local=True)
                    delta = {key: after[key] - before[key] for key in before}
                    attempts = info.get('page_attempts', 0)
                    usage = dict(elapsed_s=time.perf_counter() - started, bytes_complete=True,
                                 graphql_requests=delta['graphql_requests'], graphql_cost=delta['graphql_cost'],
                                 graphql_unknown=max(0, delta['graphql_requests'] - delta['graphql_priced']),
                                 status=status, page_attempts=attempts, retries=max(0, attempts - 1),
                                 retry_after_s=retry_after,
                                 direction=(state or {}).get('direction', 'DESC'),
                                 cursor=(state or {}).get('cursor'),
                                 listed_prs=len((page or {}).get('rows', ())),
                                 over_limit_prs=sum((row.get('_refill_rejection') or {}).get('reason_code') == 'over_limit'
                                                    for row in (page or {}).get('rows', ())),
                                 cached_short_prs=sum((row.get('_refill_rejection') or {}).get('reason_code') == 'token_short'
                                                      for row in (page or {}).get('rows', ())),
                                 bot_prs=sum((row.get('_refill_rejection') or {}).get('reason_code') == 'trivial_pr_change'
                                             for row in (page or {}).get('rows', ())))
                    if page is not None:
                        usage.update(next_cursor=page['next_cursor'], exhausted=page['exhausted'],
                                     after_cutoff_prs=page.get('after_cutoff', 0))
                        if page.get('asc_cutoff_reached'):
                            usage['asc_cutoff_reached'] = True
                        if page.get('boundary'):
                            usage['boundary'] = page['boundary']
                    if error_type:
                        usage.update(error_type=error_type, unavailable=unavailable)
                        print(json.dumps(dict(stage='pr_refill', source_id=source_id, status=status,
                                              error_type=error_type, error=error), ensure_ascii=False), flush=True)
                    if cleanup_error_type:
                        usage['cleanup_error_type'] = cleanup_error_type
                    try:
                        store.record_traffic(dict(item_id=None, source_id=source_id, stage='pr_refill', worker=worker),
                                             delta['requests'], delta['bytes_in'], usage=usage)
                    except BaseException:
                        if primary is None:
                            raise

        return success

    return refill
