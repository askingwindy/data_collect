"""Offline synthetic index-only benchmark. No business tables or network."""
import argparse
import json
from pathlib import Path
import random
import sys
import tempfile
import threading
import time

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datacollect.signature_index import stage, publish, BUCKETS
from datacollect.signatures import SIGNATURE_TAG


def benchmark(count, workers, root):
    import psutil
    process = psutil.Process()
    peak = 0
    stop = threading.Event()

    def sample():
        nonlocal peak
        while not stop.is_set():
            total = 0
            for child in [process, *process.children(recursive=True)]:
                try:
                    total += child.memory_info().rss
                except psutil.NoSuchProcess:
                    pass
            peak = max(peak, total)
            stop.wait(.02)

    monitor = threading.Thread(target=sample, daemon=True)
    monitor.start()
    try:
        rng = random.Random(20261219)
        rows = []
        for n in range(count):
            blob = SIGNATURE_TAG + rng.randbytes(368)
            if n < 201:
                blob = SIGNATURE_TAG + bytes(8) + blob[16:]
            if 201 <= n < 401 and n % 2 == 0:
                blob = rows[-1][1][:24] + blob[24:]
            rows.append((n + 1, blob))
        bitmap = bytes([255]) * (count // 8 + 1)
        report = dict(scope='synthetic signatures only, no SQL, alignment, model or OSS',
                      workers=workers, signatures=count, input_bytes=count * 376, runs=[])
        with tempfile.TemporaryDirectory(dir=root) as tmp:
            folder = Path(tmp)
            for operation in ('initial', 'replay'):
                start = time.perf_counter()
                state, pairs, hot = stage(folder, rows, bitmap, workers)
                staged = time.perf_counter()
                publish(folder, state)
                end = time.perf_counter()
                disk = sum((folder / name).stat().st_size for name in BUCKETS)
                assert disk == state['disk_bytes'] == 16 * 46 * count
                assert set(pairs) == {(n, n+1) for n in range(202, min(count, 401), 2)}
                assert all(h == dict(logic=2, skel=0, frag=0) for h in pairs.values())
                if count >= 201:
                    assert len(hot) == 1 and len(hot[0][2]) == 201
                if operation == 'initial':
                    original = state
                else:
                    assert state == original
                report['runs'].append(dict(operation=operation, stage_s=staged-start, total_s=end-start,
                                           **{k:v for k,v in state.items() if k != 'checksums'}))
        report.update(peak_rss_sum_bytes=peak, sample_interval_ms=20, replay_identical=True)
        return report
    finally:
        stop.set()
        monitor.join()


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--count', type=int, default=100000)
    parser.add_argument('--workers', type=int, default=2)
    parser.add_argument('--root', type=Path)
    args = parser.parse_args()
    print(json.dumps(benchmark(args.count, args.workers, args.root), indent=2))
