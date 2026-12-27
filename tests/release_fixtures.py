"""Synthetic materials for isolated tests. Never contact a remote source."""
from hashlib import sha256
import json
from pathlib import Path

from datacollect.assembly import build
from datacollect.github_native import candidate, license_url
from datacollect.pipeline import process
from tests.assembly_fixtures import independent_commit, material, row_for


def register_material(store, counter, project, text, rights=b'Fixture licence', kind='repo', number=42):
    assert store.simulation and (store.database == 'datacollect_engine_test' or store.database.startswith('datacollect_supply_test_'))
    data = material(kind=kind, project=project.lower(), text=text, number=number,
                    sha=independent_commit(project))
    item = store.register(candidate(project, data['sha'], number if kind == 'pr' else None))
    raw = json.dumps(data).encode()
    proof = dict(sha=data['sha'], license_path='LICENSE')
    process(store, store.claim([item], 'fixture'), counter, lambda db, row: (raw, rights, proof))
    store.execute("UPDATE data_text JOIN data_candidate USING(text_id) SET dedup_state='checked' WHERE item_id=%s",
                  (item,))
    return item


def local_row(root, item, data, rights=b'Fixture licence', tokens=32000):
    raw = json.dumps(data).encode()
    row = row_for(data)
    text, note = build(row, raw)
    body = text.encode()
    sha = data['sha']
    for key, blob in [('raw', raw), ('text', body), ('rights', rights)]:
        path = Path(root) / f'{item}.{key}'
        path.write_bytes(blob)
        row[key + '_location'] = str(path)
    for key in ('primary_language', 'domain', 'type', 'public_date', 'author'):
        row[key] = note[key]
    row.update(item_id=item, token_count=tokens, status='pending_review', expected_bytes=len(raw),
               processing_note=json.dumps(note), rights_url=license_url(row['project'], sha, 'LICENSE'),
               text_sha256=sha256(body).digest(), text_bytes=len(body), line_breaks=text.count('\n'))
    row['boundary_note'] = json.dumps(dict(sha=sha, project=row['project'], kind=row['kind'],
        native_key=row['native_key'], url=row['url'], rights_url=row['rights_url'], license_path='LICENSE',
        rights_location=row['rights_location'], rights_bytes=len(rights), received_bytes=len(raw),
        expected_bytes=len(raw), raw_sha256=sha256(raw).hexdigest(), rights_sha256=sha256(rights).hexdigest()))
    return row
