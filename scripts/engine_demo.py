#!/usr/bin/env python3
"""Offline CLI demonstration: reject first source, select qualified duplicate, export two parts."""
import json
import os
import subprocess
import sys
import time
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from benchmark_engine import offline_fetch
from datacollect.pipeline import process, write_once
from datacollect.store import ROOT, Store, WORK
from datacollect.text import CounterTokens, clean


def main():
    if os.environ.get('DATACOLLECT_DB_NAME') != 'datacollect_engine_test':
        raise ValueError('This synthetic demonstration only permits datacollect_engine_test')
    db = Store()
    try:
        db.init()
        label = f'engine-demo-{time.time_ns()}'
        folder = db.work / 'demos' / label
        counter = CounterTokens(WORK / 'models/qwen2.5.json')
        ids = []
        for n, word in enumerate(('alpha', 'alpha', 'bravo'), 1):
            raw = (f'# {label}\n' + (word + ' ') * 33000).encode()
            assert clean(raw)[0].encode() == raw
            item_id = db.register(dict(channel='Test', project=label, kind='code', native_key=f'{n}.py',
                                       url=f'https://example.invalid/{label}/{n}', rights_url='https://example.invalid/simulation',
                                       domain='Simulation', primary_language='Python', type='synthetic', expected_bytes=len(raw)), 'test')
            path = folder / f'{item_id}.raw'
            write_once(path, raw)
            db.execute('UPDATE data_candidate SET raw_location=%s WHERE item_id=%s', (str(path), item_id))
            row = db.claim([item_id], 'offline-cli-demo')
            with patch('datacollect.pipeline.fetch', side_effect=offline_fetch):
                process(db, row, counter)
            ids.append(item_id)
        write_once(folder / 'ids.json', (json.dumps(ids) + '\n').encode())
        calls = []

        def cli(*args):
            result = subprocess.run([sys.executable, '-m', 'datacollect', *args], cwd=ROOT,
                                    check=True, capture_output=True, text=True)
            calls.append({'args': args, 'result': json.loads(result.stdout)})

        for item_id, decision in ((ids[0], 'passed'), (ids[1], 'passed'), (ids[0], 'rejected'), (ids[2], 'passed')):
            cli('quality', '--item', str(item_id), '--decision', decision, '--reviewer', 'independent-demo-reviewer',
                '--reason', 'Synthetic CLI flow only; no real quality acceptance')
        arguments = ('delivery', '--batch', label, '--ids-file', str(folder / 'ids.json'),
                     '--directory', str(folder / 'delivery'), '--rows-per-part', '1')
        cli(*arguments)
        cli('delivery-verify', '--batch', label)
        cli(*arguments)
        selected = [r['item_id'] for r in db.items(ids) if r['status'] == 'selected']
        assert selected == ids[1:]
        report = {'scope': 'simulation only', 'batch': label, 'ids': ids, 'selected': selected,
                  'raw_executed': False, 'network_requests': 0, 'cli_calls': calls}
        write_once(folder / 'results.json', (json.dumps(report, ensure_ascii=False, indent=2) + '\n').encode())
        print(json.dumps({'result': str(folder / 'results.json'), 'batch': label,
                          'selected': selected, 'parts': 2, 'requests': 0}, ensure_ascii=False))
    finally:
        db.close()


if __name__ == '__main__':
    main()
