"""Independent rule-based screening and internal selection. No model or human attestation."""
from collections import Counter, defaultdict
from hashlib import sha256
import json
from pathlib import Path

from . import selection
from .pair_review import open_pair, transaction
from .text_review import text_issues
from .signature_index import BUCKETS, POSTING, split
from .sample import decode, validate_sample
from .signatures import overlap, same_project_pr, signature


class History:
    """Optional small, read-only two-line reference sets. The live ledger handles production history."""

    def __init__(self, roots):
        self.exact = set()
        self.identities = set()
        self.by_bucket = [defaultdict(list) for _ in BUCKETS]
        self.counts = []
        for root in roots:
            count = 0
            for path in sorted(Path(root).glob('part-*.jsonl')):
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
        seen = set()
        for bucket, value in self.keys(text, row['primary_language']):
            for path, offset, digest, source in bucket.get(value, ()):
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


def candidates(store, limit):
    """Skip open relations and processed rows before reading any large object."""
    return [r['item_id'] for r in store.query(
        "SELECT c.item_id FROM data_candidate c JOIN data_text t USING(text_id) "
        "WHERE c.kind IN ('repo','pr') AND c.status='pending_review' AND t.content_status='pending_review' AND t.dedup_state='checked' "
        "AND NOT EXISTS (SELECT 1 FROM data_selection s WHERE s.text_id=t.text_id) "
        "AND NOT EXISTS (SELECT 1 FROM data_pair_review_task p WHERE p.text_id_a=t.text_id AND p.status<>'done') "
        "AND NOT EXISTS (SELECT 1 FROM data_pair_review_task p WHERE p.text_id_b=t.text_id AND p.status<>'done') "
        "AND NOT EXISTS (SELECT 1 FROM data_review r WHERE r.item_id=c.item_id AND r.text_id=c.text_id "
        "AND r.check_name IN ('independent_quality','machine_screen','human_quality','human_license')) "
        "ORDER BY c.item_id LIMIT %s", (limit,))]


def suspend_blocked(store):
    """An incoming direct pair can make a previously accepted source ineligible."""
    removed = 0
    rows = store.query(
        "SELECT s.* FROM data_selection s JOIN data_review r USING(review_id) JOIN data_text t ON t.text_id=s.text_id "
        "WHERE r.check_name='machine_quality' AND (t.content_status<>'selected' OR t.dedup_state<>'checked' "
        "OR EXISTS (SELECT 1 FROM data_pair_review_task p WHERE p.text_id_a=s.text_id AND p.status<>'done') "
        "OR EXISTS (SELECT 1 FROM data_pair_review_task p WHERE p.text_id_b=s.text_id AND p.status<>'done') "
        "OR EXISTS (SELECT 1 FROM data_review h WHERE h.item_id=s.item_id AND h.review_id>s.review_id "
        "AND h.result IN ('hold','rights_hold','deferred','privacy_conflict','conflict','technical_hold',"
        "'technical_exclusion_suggested','near_dup_hold')))")
    for selected in rows:
        tid = selected['text_id']
        with transaction(store):
            text = store.query('SELECT * FROM data_text WHERE text_id=%s FOR UPDATE', (tid,))[0]
            store.query('SELECT item_id FROM data_candidate WHERE item_id=%s FOR UPDATE', (selected['item_id'],))
            if not store.query('SELECT * FROM data_selection WHERE text_id=%s AND review_id=%s FOR UPDATE',
                               (tid, selected['review_id'])):
                continue
            if (text['content_status'] == 'selected' and text['dedup_state'] == 'checked'
                    and not open_pair(store, tid) and not selection.review_state(store, selected['item_id'])[1]
                    and not text_issues(store, tid)[0]):
                continue
            store.execute('DELETE FROM data_selection WHERE text_id=%s', (tid,))
            store.execute("UPDATE data_candidate SET status='pending_review',reason='New review required' "
                          "WHERE item_id=%s AND status='selected'", (selected['item_id'],))
            store.execute("UPDATE data_text SET content_status='pending_review' "
                          "WHERE text_id=%s AND content_status='selected'", (tid,))
            store.execute("UPDATE output_delivery_batch b JOIN output_delivery_sample s USING(batch_id) "
                          "SET b.status='correction_required',b.reason='New evidence after machine selection' "
                          "WHERE s.text_id=%s", (tid,))
            store.event(selected['item_id'], 'selection', 'pending_review',
                        json.dumps(dict(previous_review_id=selected['review_id'], reason='new_blocker')))
            removed += 1
    return removed


def _source_unchanged(store, source, recheck):
    row = store.items([source['item_id']])[0]
    if (selection.binding(row) != selection.binding(source) or row['status'] != 'pending_review'
            or store.query('SELECT item_id FROM data_selection WHERE text_id=%s', (row['text_id'],))):
        raise selection.QualityHoldError('Source no longer awaiting machine review')
    decisions = store.query("SELECT check_name FROM data_review WHERE item_id=%s AND text_id=%s "
                            "AND check_name IN ('independent_quality','human_quality','human_license','machine_screen') "
                            "ORDER BY review_id DESC", (row['item_id'],row['text_id']))
    if any(r['check_name'] != 'machine_screen' for r in decisions) or (decisions and not recheck):
        raise selection.QualityHoldError('Separate decision already recorded')


def review_one(store, item, history, counter, *, apply=False, recheck=False):
    from .machine_checks import assess

    sources = store.items([item])
    if not sources:
        return dict(item_id=item, status='not_found')
    source = sources[0]
    if not source['text_id'] or source['status'] != 'pending_review':
        return dict(item_id=item, status='ineligible')
    _source_unchanged(store, source, recheck)
    replay = selection.check_eligibility(store, source, require_fresh_quality=False)
    rights = store.objects.read(source['rights_location'])
    if sha256(rights).hexdigest() != replay.rights_sha256:
        raise selection.QualityHoldError('License material changed')
    proof = assess(source, replay.text, rights, replay.note, replay.raw)
    hits = history.matches(source, replay.text)
    if hits:
        proof['reasons'].append('historical_exact' if hits == ['exact'] else 'historical_pair')
    if counter.count(replay.text) != source['token_count']:
        proof['reasons'].append('token_count_changed')
    proof.update(item_id=item, text_id=source['text_id'], rights_sha256=replay.rights_sha256,
                 historical_documents=history.counts, historical_hits=hits,
                 passed=proof['passed'] is True and not proof['reasons'])
    result = dict(item_id=item, text_id=source['text_id'], reasons=proof['reasons'],
                  status='would_select' if proof['passed'] else 'needs_review')
    if not apply:
        return result
    if not proof['passed']:
        with transaction(store):
            store.query('SELECT item_id FROM data_candidate WHERE item_id=%s FOR UPDATE', (item,))
            _source_unchanged(store, source, recheck)
            result['review_id'] = store.event(item, 'machine_screen', 'needs_review',
                                              json.dumps(proof, ensure_ascii=False))
        return result
    outcome = selection.record_quality(
        store, item, 'passed', 'machine_checks', 'Automated source, content, license and duplication checks',
        counter, review_precondition=lambda: _source_unchanged(store, source, recheck),
        machine_evidence=proof)
    return dict(result, **outcome, status='selected' if outcome['selected_item_id'] == item else 'reviewed')


def run_batch(store, history, counter, stop, *, apply=False, items=None, limit=100, recheck=False):
    removed = suspend_blocked(store) if apply else 0
    ids = candidates(store, limit) if items is None else items
    rows = []
    for item in ids:
        if stop.is_set():
            break
        try:
            result = review_one(store, item, history, counter, apply=apply, recheck=recheck)
        except (selection.QualityHoldError, FileNotFoundError, ValueError) as exc:
            result = dict(item_id=item, status='blocked', error=type(exc).__name__)
            if apply and items is None:
                # A concurrent pairing is temporary. Let the existing CPU queue finish instead.
                current = store.items([item])
                if current and current[0]['status'] == 'pending_review' and not open_pair(store, current[0]['text_id']):
                    result['reasons'] = ['unresolved_or_missing_evidence']
                    store.event(item, 'machine_screen', 'needs_review', json.dumps(result))
        except Exception as exc:
            result = dict(item_id=item, status='error', error=type(exc).__name__)
        rows.append(result)
    return dict(counts=Counter(row['status'] for row in rows), suspended=removed, items=rows)
