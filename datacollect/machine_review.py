"""Independent rule-based screening and internal selection. No model or human attestation."""
from collections import Counter, defaultdict
from hashlib import sha256
from itertools import chain
import json
from pathlib import Path

from . import selection
from .pair_review import open_pair, transaction
from .signature_index import BUCKETS, POSTING, split
from .sample import decode, validate_sample
from .signatures import overlap, same_project_pr, signature


class History:
    """Optional small, read-only two-line reference sets. The live ledger handles production history."""

    def __init__(self, roots):
        self.exact = set()
        self.identities = set()
        self.by_project_kind = defaultdict(list)
        self.by_bucket = [defaultdict(list) for _ in BUCKETS]
        self.counts = []
        for root in roots:
            count = 0
            for path in sorted(p for p in Path(root).glob('*.jsonl')
                               if p.name.startswith(('part-', '原生代码长文_'))):
                with path.open('rb') as stream:
                    while True:
                        offset = stream.tell()
                        line = stream.readline()
                        if not line:
                            break
                        obj = validate_sample(decode(line.decode('utf-8')), formal=True, check_limits=False)
                        meta = obj['meta']
                        project = '/'.join(meta['url'].split('/')[3:5]).lower()
                        pr = meta['assembly']['method'] == 'pull-request'
                        key = 'pull/' + meta['url'].rsplit('/', 1)[-1] if pr else 'repo'
                        self.exact.add(bytes.fromhex(obj['id']))
                        self.identities.add((project, key))
                        source = dict(project=project, kind='pr' if pr else 'repo', native_key=key)
                        record = (path, offset, obj['id'], source)
                        self.by_project_kind[project, source['kind']].append(record)
                        for bucket, value in self.keys(obj['text'], meta['primary_language']):
                            bucket[value].append(record)
                        count += 1
            if not count:
                raise ValueError('No two-line delivery parts in the reference directory')
            self.counts.append(count)

    def keys(self, text, language):
        packed = signature(text, language)
        for bucket, entries in zip(self.by_bucket, split([(1, packed)]), strict=True):
            for value, _ in POSTING.iter_unpack(entries):
                yield bucket, value

    def matches(self, row, text):
        if row['text_sha256'] in self.exact:
            return ['exact']
        if (row['project'].lower(), row['native_key']) in self.identities:
            return ['native_identity']
        if not self.counts:
            return []
        # As in the live merge, a PR can be contained in a repo without a shared band.
        other_kind = 'repo' if row['kind'] == 'pr' else 'pr'
        cross_line = self.by_project_kind.get((row['project'].lower(), other_kind), ())
        hits = (record for bucket, value in self.keys(text, row['primary_language'])
                for record in bucket.get(value, ()))
        seen = set()
        for path, offset, digest, source in chain(cross_line, hits):
            if digest in seen or same_project_pr(row, source):
                continue
            seen.add(digest)
            with path.open('rb') as stream:
                stream.seek(offset)
                other = decode(stream.readline().decode('utf-8'))
            if sha256(other['text'].encode()).hexdigest() != digest:
                raise ValueError('Historical comparison source has changed')
            if overlap(text, other['text'])['duplicate']:
                return [digest]
        return []


def candidates(store, limit, *, shards=1, shard=0, finalize_only=False):
    """Skip open relations and processed rows before reading any large object."""
    if not 0 <= shard < shards:
        raise ValueError('Expected a shard index in [0, shards)')
    partition = 'AND MOD(c.item_id,%s)=%s ' if shards > 1 else ''
    prescreen = (
        "AND EXISTS (SELECT 1 FROM data_review r WHERE r.item_id=c.item_id AND r.text_id=c.text_id "
        "AND r.check_name='machine_screen' AND r.result='passed') "
        if finalize_only else ''
    )
    return [r['item_id'] for r in store.query(
        "SELECT c.item_id FROM data_candidate c JOIN data_text t USING(text_id) "
        "WHERE c.kind IN ('repo','pr') AND c.status='pending_review' AND t.content_status='pending_review' AND t.dedup_state='checked' "
        "AND NOT EXISTS (SELECT 1 FROM data_selection s WHERE s.text_id=t.text_id) "
        "AND NOT EXISTS (SELECT 1 FROM data_pair_review_task p WHERE p.text_id_a=t.text_id AND p.status<>'done') "
        "AND NOT EXISTS (SELECT 1 FROM data_pair_review_task p WHERE p.text_id_b=t.text_id AND p.status<>'done') "
        "AND NOT EXISTS (SELECT 1 FROM data_review r WHERE r.item_id=c.item_id AND r.text_id=c.text_id "
        "AND (r.check_name IN ('independent_quality','human_quality','human_license') "
        "OR (r.check_name='machine_screen' AND r.result<>'passed'))) "
        f"{prescreen}{partition}ORDER BY c.item_id LIMIT %s", (shards, shard, limit) if partition else (limit,))]


def suspend_blocked(store):
    """An incoming direct pair can make a previously accepted source ineligible."""
    removed = 0
    rows = store.query(
        "SELECT s.* FROM data_selection s JOIN data_review r USING(review_id) JOIN data_text t ON t.text_id=s.text_id "
        "WHERE r.check_name='machine_quality' AND (t.content_status<>'selected' OR t.dedup_state<>'checked' "
        "OR EXISTS (SELECT 1 FROM data_pair_review_task p WHERE p.text_id_a=s.text_id AND p.status<>'done') "
        "OR EXISTS (SELECT 1 FROM data_pair_review_task p WHERE p.text_id_b=s.text_id AND p.status<>'done') "
        "OR EXISTS (SELECT 1 FROM data_review h WHERE h.item_id=s.item_id AND h.review_id>s.review_id "
        "AND (h.result IN ('hold','rights_hold','deferred','privacy_conflict','conflict','technical_hold',"
        "'technical_exclusion_suggested','near_dup_hold') OR RIGHT(h.result,9)='_conflict' "
        "OR h.check_name='hold_resolution')))")
    for selected in rows:
        tid = selected['text_id']
        with transaction(store):
            text = store.query('SELECT * FROM data_text WHERE text_id=%s FOR UPDATE', (tid,))[0]
            store.query('SELECT item_id FROM data_candidate WHERE item_id=%s FOR UPDATE', (selected['item_id'],))
            if not store.query('SELECT * FROM data_selection WHERE text_id=%s AND review_id=%s FOR UPDATE',
                               (tid, selected['review_id'])):
                continue
            if text['content_status'] == 'selected' and text['dedup_state'] == 'checked':
                try:
                    selection.require_resolved(store, selected, True)
                except selection.QualityHoldError:
                    pass
                else:
                    # Open CPU work already blocks delivery verification. Preserve the
                    # original assignment until a finding actually requires correction.
                    if not store.query(
                        "SELECT 1 FROM data_pair_review_task WHERE (text_id_a=%s OR text_id_b=%s) "
                        "AND status<>'done' AND (status NOT IN ('queued_cpu','running_cpu','verified') "
                        "OR NOT EXISTS (SELECT 1 FROM output_delivery_sample WHERE text_id=%s AND item_id=%s)) LIMIT 1",
                        (tid, tid, tid, selected['item_id'])):
                        continue
            selection.suspend_selection(store, selected)
            removed += 1
    return removed


def _source_unchanged(store, source, recheck):
    row = store.items([source['item_id']])[0]
    statuses = ('pending_review', 'quality_rejected') if recheck else ('pending_review',)
    if (selection.binding(row) != selection.binding(source) or row['status'] not in statuses
            or store.query('SELECT item_id FROM data_selection WHERE text_id=%s', (row['text_id'],))):
        raise selection.QualityHoldError('Source no longer awaiting machine review')
    decisions = store.query("SELECT check_name,result FROM data_review WHERE item_id=%s AND text_id=%s "
                            "AND check_name IN ('independent_quality','human_quality','human_license','machine_screen') "
                            "ORDER BY review_id DESC", (row['item_id'], row['text_id']))
    if any(r['check_name'] != 'machine_screen' for r in decisions):
        raise selection.QualityHoldError('Separate decision already recorded')
    screens = [r for r in decisions if r['check_name'] == 'machine_screen']
    if screens and not recheck and screens[0]['result'] != 'passed':
        raise selection.QualityHoldError('Separate decision already recorded')


def _latest_pre_screen(store, source, replay):
    """Return validated collector-side machine_screen/passed proof, or None."""
    rows = store.query(
        "SELECT review_id,result,reason FROM data_review WHERE item_id=%s AND text_id=%s "
        "AND check_name='machine_screen' ORDER BY review_id DESC LIMIT 1",
        (source['item_id'], source['text_id']))
    if not rows or rows[0]['result'] != 'passed':
        return None
    try:
        proof = json.loads(rows[0]['reason'])
    except (ValueError, TypeError):
        return None
    if not isinstance(proof, dict):
        return None
    expected_sha = source['text_sha256'].hex() if isinstance(source.get('text_sha256'), (bytes, bytearray)) else source.get('text_sha256')
    if (proof.get('passed') is not True
            or proof.get('reasons')
            or proof.get('rights_sha256') != replay.boundary['rights_sha256']
            or (proof.get('text_sha256') and proof['text_sha256'] != expected_sha)):
        return None
    return proof


def review_one(store, item, history, counter, *, apply=False, recheck=False, finalize_only=False):
    sources = store.items([item])
    if not sources:
        return dict(item_id=item, status='not_found')
    source = sources[0]
    statuses = ('pending_review', 'quality_rejected') if recheck else ('pending_review',)
    if not source['text_id'] or source['status'] not in statuses:
        return dict(item_id=item, status='ineligible')
    _source_unchanged(store, source, recheck)
    if recheck and source.get('dedup_state') == 'pending':
        from types import SimpleNamespace
        from .objects import text_key
        body_bytes = store.objects.read(source['text_location'])
        digest = sha256(body_bytes).digest()
        if (digest != source['text_sha256'] or source['text_location'] != text_key(digest)
                or len(body_bytes) != source['text_bytes']):
            raise selection.QualityHoldError('Stored text changed')
        rights_bytes = store.objects.read(source['rights_location'])
        boundary = selection.checked_boundary(source, rights_bytes)
        replay = SimpleNamespace(
            text=body_bytes.decode('utf-8'),
            rights=rights_bytes,
            note=json.loads(source['processing_note'] or '{}'),
            boundary=boundary,
        )
    else:
        replay = selection.check_eligibility(store, source, require_fresh_quality=False)

    # Zero-ScanCode fast path: trust verified collector-side machine_screen/passed evidence.
    if not recheck:
        pre_proof = _latest_pre_screen(store, source, replay)
        if pre_proof is not None:
            hits = history.matches(source, replay.text)
            proof = dict(pre_proof)
            if hits:
                proof['reasons'] = list(proof.get('reasons') or []) + [
                    'historical_exact' if hits == ['exact'] else 'historical_pair']
            proof.update(item_id=item, text_id=source['text_id'], rights_sha256=replay.boundary['rights_sha256'],
                         historical_documents=history.counts, historical_hits=hits,
                         passed=proof.get('passed') is True and not proof.get('reasons'))
            result = dict(item_id=item, text_id=source['text_id'], reasons=proof['reasons'],
                          status='would_select' if proof['passed'] else 'needs_review')
            if not apply:
                return result
            if not proof['passed']:
                with transaction(store):
                    store.query('SELECT item_id FROM data_candidate WHERE item_id=%s FOR UPDATE', (item,))
                    _source_unchanged(store, source, recheck)
                    result['status'] = 'needs_review'
                    result['review_id'] = store.event(item, 'machine_screen', 'needs_review',
                                                      json.dumps(proof, ensure_ascii=False))
                return result
            outcome = selection.record_quality(
                store, item, 'passed', 'machine_checks', 'Automated source, content, license and duplication checks',
                counter, review_precondition=lambda: _source_unchanged(store, source, recheck),
                machine_evidence=proof, checked=replay)
            return dict(result, **outcome, status='selected' if outcome['selected_item_id'] == item else 'reviewed')
        if finalize_only:
            return dict(item_id=item, text_id=source['text_id'], status='blocked', reasons=['pre_screen_required'])

    from .machine_checks import assess

    raw = store.objects.read(source['raw_location'])
    if len(raw) != source['expected_bytes'] or sha256(raw).hexdigest() != replay.boundary['raw_sha256']:
        raise selection.QualityHoldError('Original material changed')
    proof = assess(source, replay.text, replay.rights, replay.note, raw)
    stale = False
    if recheck:
        # A prior screen may predate changes in cleaning or assembly.
        try:
            selection.rebuild(store, source, body=raw, text=replay.text)
            stale = counter.count(replay.text) != source['token_count']
        except ValueError:
            stale = True
    del raw
    hits = history.matches(source, replay.text)
    if hits:
        proof['reasons'].append('historical_exact' if hits == ['exact'] else 'historical_pair')
    proof.update(item_id=item, text_id=source['text_id'], rights_sha256=replay.boundary['rights_sha256'],
                 historical_documents=history.counts, historical_hits=hits,
                 passed=proof['passed'] is True and not proof['reasons'])
    result = dict(item_id=item, text_id=source['text_id'], reasons=proof['reasons'],
                  status='would_select' if proof['passed'] else 'needs_review')
    if stale:
        return dict(result, status='blocked', screen=result['status'], screen_reasons=result['reasons'],
                    reasons=['rebuild_required'])
    if not apply:
        return result
    if not proof['passed']:
        outcome = 'rejected' if proof.get('disposition') == 'reject' else 'needs_review'
        with transaction(store):
            store.query('SELECT item_id FROM data_candidate WHERE item_id=%s FOR UPDATE', (item,))
            _source_unchanged(store, source, recheck)
            result['status'] = 'rejected' if outcome == 'rejected' else 'needs_review'
            result['review_id'] = store.event(item, 'machine_screen', outcome,
                                              json.dumps(proof, ensure_ascii=False))
            if outcome == 'rejected':
                # Reject this source only. Another independently licensed source
                # may legitimately share its exact text.
                store.execute("UPDATE data_candidate SET status='quality_rejected',reason='machine_screen: rejected' "
                              "WHERE item_id=%s", (item,))
            elif source['status'] == 'quality_rejected':
                store.execute("UPDATE data_candidate SET status='pending_review',reason='machine_screen: needs_review' "
                              "WHERE item_id=%s", (item,))
        return result
    if recheck and source.get('dedup_state') == 'pending':
        # Never bypass central dedup on a previously un-buffered text. Record
        # machine_screen/passed, enqueue its signature, and let merge + finalize run.
        sig_blob = signature(replay.text, source['primary_language'])
        expected_sha = source['text_sha256'].hex() if isinstance(source.get('text_sha256'), (bytes, bytearray)) else source.get('text_sha256')
        proof['text_sha256'] = expected_sha
        with transaction(store):
            store.query('SELECT item_id FROM data_candidate WHERE item_id=%s FOR UPDATE', (item,))
            _source_unchanged(store, source, recheck)
            store.execute('INSERT IGNORE INTO data_text_signature(text_id,sig_blob) VALUES(%s,%s)',
                          (source['text_id'], sig_blob))
            result['review_id'] = store.event(item, 'machine_screen', 'passed',
                                              json.dumps(proof, ensure_ascii=False))
            if source['status'] == 'quality_rejected':
                store.execute("UPDATE data_candidate SET status='pending_review',reason='machine_screen: passed' "
                              "WHERE item_id=%s", (item,))
            result['status'] = 'queued_for_dedup'
        return result
    outcome = selection.record_quality(
        store, item, 'passed', 'machine_checks', 'Automated source, content, license and duplication checks',
        counter, review_precondition=lambda: _source_unchanged(store, source, recheck),
        machine_evidence=proof, checked=replay)
    return dict(result, **outcome, status='selected' if outcome['selected_item_id'] == item else 'reviewed')


def run_batch(store, history, counter, stop, *, apply=False, items=None, limit=100, recheck=False,
              shards=1, shard=0, finalize_only=False):
    if (recheck and items is None) or (items is not None and (shard or shards != 1)) or not 0 <= shard < shards:
        raise ValueError('Rechecks require explicit items. Only queue scans can use shards.')
    if recheck and finalize_only:
        raise ValueError('Cannot combine --recheck with --finalize-only.')
    # Explicit rechecks must not suspend selections in unrelated historical batches.
    removed = suspend_blocked(store) if apply and not recheck else 0
    ids = candidates(store, limit, shards=shards, shard=shard, finalize_only=finalize_only) if items is None else items
    rows = []
    for item in ids:
        if stop.is_set():
            break
        try:
            result = review_one(store, item, history, counter, apply=apply, recheck=recheck,
                                finalize_only=finalize_only)
        except (selection.QualityHoldError, FileNotFoundError, ValueError) as exc:
            result = dict(item_id=item, status='blocked', error=type(exc).__name__)
            if apply and items is None:
                # A concurrent pairing is temporary. Let the existing CPU queue finish instead.
                current = store.items([item])
                if current and current[0]['status'] == 'pending_review' and not open_pair(store, current[0]['text_id']):
                    result['reasons'] = ['unresolved_or_missing_evidence']
                    result['review_id'] = store.event(item, 'machine_screen', 'needs_review', json.dumps(result))
        except Exception as exc:
            result = dict(item_id=item, status='error', error=type(exc).__name__)
        rows.append(result)
    return dict(counts=Counter(row['status'] for row in rows), suspended=removed, items=rows)
