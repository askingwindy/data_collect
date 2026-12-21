"""Finite public repository queries. Progress belongs to the feeder's existing search.json."""
from dataclasses import dataclass
from itertools import zip_longest

from .discovery import LANGUAGES

TOPICS = (
    ('database', 'Storage'), ('compiler', 'Developer Tools'), ('data-processing', 'Data Processing'),
    ('distributed-systems', 'Distributed Systems'), ('scientific-computing', 'Scientific Computing'),
    ('image-processing', 'Image Processing'), ('networking', 'Networking'), ('web-framework', 'Web Engineering'),
    ('operating-system', 'Operating Systems'), ('virtual-machine', 'Language Runtime'),
    ('storage-engine', 'Storage'), ('query-engine', 'Data Processing'), ('graphics', 'Graphics'),
    ('simulation', 'Scientific Computing'), ('observability', 'Developer Tools'), ('parser', 'Developer Tools'),
    ('file-system', 'Storage'), ('stream-processing', 'Data Processing'), ('computer-vision', 'Image Processing'),
    ('build-system', 'Developer Tools'), ('interpreter', 'Language Runtime'), ('game-engine', 'Graphics'),
    ('numerical-methods', 'Scientific Computing'), ('messaging', 'Distributed Systems'),
)
LANGUAGE_TERMS = [('language:' + name, 'Software Engineering') for name in sorted(set(LANGUAGES.values()))]
TOPIC_TERMS = [('topic:' + topic, domain) for topic, domain in TOPICS]
# Interleave languages and topics so a small run does not sample a single family.
TERMS = [term for pair in zip_longest(TOPIC_TERMS, LANGUAGE_TERMS) for term in pair if term]
RANGES = [(f'{term} stars:{stars} size:{size}', domain)
          for stars in ('>=500', '100..499', '30..99')
          for size in ('30000..89999', '5000..29999', '90000..180000')
          for term, domain in TERMS]
PAGE_SIZE = 50
MAX_PAGES = 20
REFRESH_SECONDS = 24 * 3600


@dataclass(frozen=True)
class Request:
    index: int
    query: str
    domain: str
    page: int


@dataclass
class Page:
    projects: list
    more: bool


def validate(state):
    """Never overwrite unreadable search progress or let it stall other upstreams."""
    if (not isinstance(state, dict) or type(state['cursor']) is not int
            or not isinstance(state['retry_at'], (int, float))
            or type(state.get('next_range', 0)) is not int or type(state.get('empty_pages', 0)) is not int
            or not isinstance(state['pending'], list) or not isinstance(state.get('ranges', {}), dict)):
        raise ValueError('Invalid search state')
    for row in state['pending']:
        if (not isinstance(row, dict) or not isinstance(row['project'], str)
                or not isinstance(row.get('spdx', ''), str) or not isinstance(row.get('language', ''), str)
                or not isinstance(row.get('domain', ''), str)):
            raise ValueError('Invalid pending search project')
    for entry in state.get('ranges', {}).values():
        if (not isinstance(entry, dict) or type(entry['page']) is not int or not 1 <= entry['page'] <= MAX_PAGES
                or not isinstance(entry.get('retry_at', 0), (int, float))):
            raise ValueError('Invalid search range')


def next_request(state, now):
    """Rotate eligible queries and remember the earliest refresh when all have ended."""
    progress = state.setdefault('ranges', {})
    for step in range(len(RANGES)):
        index = (state.get('next_range', 0) + step) % len(RANGES)
        query, domain = RANGES[index]
        current = progress.get(query, {})
        if current.get('retry_at', 0) <= now:
            return Request(index, query, domain, current.get('page', 1))
    state['retry_at'] = min(progress[q]['retry_at'] for q, _ in RANGES)
    return None


def completed(state, request, more, new_count, now):
    """Only successful, complete pages advance. Short pages finish their own range."""
    finished = not more or request.page >= MAX_PAGES
    state['ranges'][request.query] = (dict(page=1, retry_at=now + REFRESH_SECONDS) if finished
                                      else dict(page=request.page + 1))
    state['next_range'] = (request.index + 1) % len(RANGES)
    state['cursor'] += 1
    misses = 0 if new_count else state.get('empty_pages', 0) + 1
    state['empty_pages'] = misses
    # Duplicate-only pages also cost quota. Slow down if successive ranges produce no usable leads.
    # Give unseen ranges a chance before applying the long cooldown to repeat exploration.
    ceiling = 30 if any(q not in state['ranges'] for q, _ in RANGES) else 1800
    delay = 10 if misses < 8 else min(ceiling, 60 * 2 ** min(5, misses // 8 - 1))
    state['retry_at'] = now + delay


def failed(state, request, error, now):
    """Keep the page for retry. A broken query must not indefinitely block other ranges."""
    code = getattr(error, 'code', None)
    delay = max(60, getattr(error, 'retry_after', None) or 0)
    state['retry_at'] = now + delay
    if code in (401, 403, 429) or getattr(error, 'retry_after', None):
        return
    # Rotate after a query-specific failure without consuming its cursor.
    state['ranges'][request.query] = dict(page=request.page, retry_at=now + max(1800, delay))
    state['next_range'] = (request.index + 1) % len(RANGES)
