"""Let command-line workers finish their current unit of work on shutdown."""
from contextlib import contextmanager
import signal
import sys
from threading import Event


def raise_schema_error(error):
    """Stop a polling worker on a confirmed schema mismatch, preserving its ledger.

    Transient connection, lock and per-object errors retain their normal retry
    behavior. Inspect explicit causes because scheduling adds a useful message
    around the original MySQL error.
    """
    from pymysql.err import MySQLError

    seen = set()
    while error is not None and id(error) not in seen:
        seen.add(id(error))
        if isinstance(error, MySQLError) and error.args and error.args[0] in (1054, 1146, 1176):
            print('Database schema does not match this worker; stop retries and apply the '
                  'documented schema update before restarting. Existing records are preserved.',
                  file=sys.stderr, flush=True)
            raise SystemExit(78) from None
        error = error.__cause__


@contextmanager
def stop_on_signal():
    stop = Event()
    previous = {}
    try:
        for sig in (signal.SIGINT, signal.SIGTERM):
            previous[sig] = signal.signal(sig, lambda *_: stop.set())
        yield stop
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)
