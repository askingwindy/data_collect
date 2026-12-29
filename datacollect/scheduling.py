"""Small, resumable page feedback policy; no I/O or collection side effects."""
import os


DEFAULT_PREFETCH_THRESHOLD = 300
MAX_PREFETCH_THRESHOLD = 2000


def _setting(name, default, maximum, minimum=1):
    value = os.getenv('DATACOLLECT_' + name, str(default))
    if not value.isdecimal() or not minimum <= int(value) <= maximum:
        raise ValueError(f'DATACOLLECT_{name} must be from {minimum} to {maximum}')
    return int(value)


def bidirectional():
    return os.getenv('DATACOLLECT_PR_BIDIRECTIONAL', '1') != '0'


def settings():
    return dict(page_size=_setting('PR_PAGE_SIZE', 100, 100),
                validation_pages=_setting('PR_VALIDATION_PAGES', 5, 100),
                rolling_pages=_setting('PR_ROLLING_PAGES', 5, 100),
                reevaluate_pages=_setting('PR_REEVALUATE_PAGES', 1, 100),
                reprobe_seconds=_setting('PR_REPROBE_SECONDS', 86400, 31536000),
                prefetch_threshold=_setting('PR_PREFETCH_THRESHOLD', DEFAULT_PREFETCH_THRESHOLD,
                                            MAX_PREFETCH_THRESHOLD, minimum=0))


def star_band(stars):
    if type(stars) is not int or stars < 0:
        return None
    return next((band for threshold, band in ((100000, 'S'), (50000, 'A'),
                 (10000, 'B'), (1000, 'C')) if stars >= threshold), 'D')


def merged_band(count):
    if type(count) is not int or count < 0:
        return 5  # Unknown has its own exploratory position, never zero.
    return next((index for index, threshold in enumerate((20000, 10000, 5000, 1000, 0))
                 if count > threshold), 6)


def page_feedback(rows, *, provisional=False):
    """One distinct native PR once; only independently verified packages are output.

    Collection faults and unresolved machine/human/package review stay separate
    from valid negatives. A partial tail uses the actual distinct row count.
    """
    unique = {row['item_id']: row for row in rows}
    accepted = rejected = pending = failed = awaiting_package = 0
    for row in unique.values():
        status = row.get('status')
        if (status == 'selected' and row.get('winner_item_id') == row['item_id']
                and row.get('dedup_state') == 'checked' and row.get('content_status') == 'selected'
                and (provisional or row.get('batch_status') == 'internal_verified')):
            accepted += 1
        elif status in ('failed', 'interrupted', 'error') or (status == 'queued' and row.get('last_error')):
            failed += 1
        elif status in ('rejected', 'quality_rejected', 'duplicate') or row.get('content_status') in (
                'rejected', 'dup_rejected'):
            rejected += 1
        else:
            pending += 1
            if (status == 'selected' and row.get('winner_item_id') == row['item_id']
                    and row.get('dedup_state') == 'checked' and row.get('content_status') == 'selected'
                    and row.get('batch_status') in (None, 'planning', 'writing')):
                awaiting_package += 1
    effective = accepted + rejected
    return dict(size=len(unique), accepted=accepted, rejected=rejected, pending=pending, failed=failed,
                effective=effective, awaiting_package=awaiting_package,
                rate=100 * accepted / effective if effective else None)


def evaluate(stars, pages, *, pages_seen, exhausted=False, previous=None, now=0, config=None):
    """Return scheduling hints only, never change candidate quality decisions."""
    config = config or settings()
    previous = previous or {}
    band = star_band(stars)
    observed = list(pages)[-config['rolling_pages']:]
    totals = {name: sum(page.get(name, 0) for page in observed)
              for name in ('size', 'accepted', 'rejected', 'pending', 'failed', 'effective', 'awaiting_package')}
    result = dict(totals, band=band, pages=pages_seen, state='validation', priority=0,
                  continuous=True, retry_at=0, evaluated_at=now, rate=None)
    # Neither queue completions nor unverified texts stand in for five pages.
    if pages_seen < config['validation_pages'] and not exhausted:
        return result
    if not observed or not totals['effective']:
        result.update(state='awaiting_feedback', priority=1, continuous=False)
        return _package_grace(result, observed, previous, config)
    effective_rate = 100 * totals['accepted'] / totals['effective']
    rate = 100 * totals['accepted'] / totals['size']
    unresolved = totals['pending'] + totals['failed']
    upper = 100 * (totals['accepted'] + unresolved) / totals['size']
    result.update(rate=rate if totals['accepted'] or not unresolved else None,
                  effective_rate=effective_rate, rate_lower=rate, rate_upper=upper)
    # Unresolved work is neither an output nor a negative. Its upper bound
    # prevents a premature downgrade while allowing 499/500 valid conclusions
    # to inform ordinary scheduling. It never creates a deep-output decision.
    if unresolved and not totals['accepted']:
        rate = min(upper, 4.999)
    elif unresolved:
        rate = max(rate, min(upper, 4.999))
    if rate >= 15:
        state, priority, continuous = 'deep', 0, True
    elif rate >= 10:
        state, priority, continuous = ('deep', 0, True) if band in ('S', 'A', 'B') else ('priority', 1, False)
    elif rate >= 5:
        state, priority, continuous = ('deep', 0, True) if band in ('S', 'A') else (
            ('priority', 1, False) if band == 'B' else ('normal', 2, False))
    elif rate > 0:
        state, priority, continuous = ('priority', 1, False) if band in ('S', 'A') else (
            ('normal', 2, False) if band == 'B' else ('later', 3, False))
    elif band in ('S', 'A') and not exhausted:
        probation = previous.get('zero_probe_until')
        if type(probation) is not int:
            probation = pages_seen + config['validation_pages']
        result['zero_probe_until'] = probation
        if pages_seen < probation:
            state, priority, continuous = 'extra_validation', 0, True
        else:
            state, priority, continuous = 'paused', 5, False
    else:
        state, priority, continuous = ('later', 4, False) if band == 'B' else ('paused', 5, False)
    result.update(state=state, priority=priority, continuous=continuous)
    if state in ('later', 'paused'):
        # Positive low output rotates; zero output receives a recoverable cooldown.
        if rate == 0:
            result['retry_at'] = now + config['reprobe_seconds']
    return _package_grace(result, observed, previous, config)


def _package_grace(result, pages, previous, config):
    """Bound continuation by completed pages; never count provisional output as accepted."""
    verified_page = max((page.get('page', 0) for page in pages if page.get('accepted')), default=0)
    # Keep progress even after an older verified page leaves the rolling window.
    verified_page = max(verified_page, previous.get('verified_page', 0))
    result['verified_page'] = verified_page
    waiting = result.get('awaiting_package', 0)
    if not waiting or result['state'] == 'deep':
        result.update(package_wait_since=None, verification_lag_pages=0)
        return result
    anchor = previous.get('package_wait_since')
    if type(anchor) is not int:
        anchor = result['pages']
    lag = max(0, result['pages'] - anchor)
    result.update(package_wait_since=anchor, verification_lag_pages=lag)
    threshold = 5 if result['band'] in ('S', 'A') else 10 if result['band'] == 'B' else 15
    potential_rate = 100 * (result['accepted'] + waiting) / result['size'] if result['size'] else 0
    if potential_rate >= threshold and lag < config['rolling_pages']:
        result.update(state='awaiting_package', priority=0, continuous=True, retry_at=0)
    return result
