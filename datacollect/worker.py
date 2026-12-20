"""Let command-line workers finish their current unit of work on shutdown."""
from contextlib import contextmanager
import signal
from threading import Event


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
