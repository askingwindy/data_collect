"""Local processing budget, independent of procurement length requirements."""
import os


class ResourceLimitError(ValueError):
    pass


DEFAULT_REPO_BODY_MAX_BYTES = 1024 * 1024 * 1024


def repo_body_byte_limit():
    """Worker budget for the complete cleaned, assembled and anonymized Repo body."""
    name = 'DATACOLLECT_REPO_BODY_MAX_BYTES'
    value = os.getenv(name, str(DEFAULT_REPO_BODY_MAX_BYTES)).strip()
    if not value.isdecimal():
        raise ValueError(f'{name} must be a nonnegative integer (0 disables)')
    return int(value)


def byte_budget():
    name = 'DATACOLLECT_PROCESS_MAX_BYTES'
    value = os.getenv(name, str(64 * 1024 * 1024))
    if not value.isdecimal() or int(value) < 1:
        raise ValueError(f'{name} must be a positive integer')
    return int(value)


def check_bytes(size):
    limit = byte_budget()
    if size > limit:
        raise ResourceLimitError(f'Local processing budget exceeded: {size} > {limit} bytes; '
                                 'preserve this item for a larger worker and retry the same ID')
