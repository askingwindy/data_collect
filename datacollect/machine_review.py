"""Independent rule-based screening and internal selection. No model or human attestation."""
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path

from . import selection
from .objects import text_key
from .pair_review import open_pair, transaction
from .text_review import text_issues
from .preview import sample, validate_sample
from .signature_index import BASE, BUCKETS, POSTING, old_postings, split
from .signatures import signature


class History:
    """Small, fixed, read-only reference collections outside this MySQL environment."""

    def __init__(self, roots):
        self.exact = set()
        self.by_bucket = [set() for _ in BUCKETS]
        self.counts = []
        for path in roots:
            root = Path(path)
            folder = root / BASE
            checks = json.loads((folder / 'state.json').read_text())['checksums']
            if set(checks) != set(BUCKETS):
                raise ValueError('Incomplete historical signature index')
            seen = set()
            for bucket, name in zip(self.by_bucket, BUCKETS):
                for value, number in old_postings(folder / name, checks[name]):
                    seen.add(number)
                    bucket.add(value)
            bodies = list((root / 'text').glob('*/*.txt'))
            if not bodies or len(seen) != len(bodies):
                raise ValueError('Historical texts and signatures differ in count')
            for body in bodies:
                digest = sha256(body.read_bytes()).digest()
                if body != root / text_key(digest):
                    raise ValueError('Invalid historical text')
                self.exact.add(digest)
            self.counts.append(len(bodies))

    def matches(self, row, text):
        if row['text_sha256'] in self.exact:
            return ['exact']
        if not self.counts:
            return []
        packed = signature(text, row['primary_language'])
        return [name for name, keys, entries in zip(BUCKETS, self.by_bucket, split([(1, packed)]), strict=True)
                if any(value in keys for value, _ in POSTING.iter_unpack(entries))]


def candidates(store, limit):
    """Skip open relations and processed rows before reading any large object."""
    return [r['item_id'] for r in store.query(
        "SELECT c.item_id FROM data_candidate c JOIN data_text t USING(text_id) "
        "WHERE c.status='pending_review' AND t.content_status='pending_review' AND t.dedup_state='checked' "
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
    keys = ('text_id','text_sha256','status','channel','project','primary_language','native_key','url',
            'raw_location','rights_location','rights_url','boundary_note','metadata_note','domain','type',
            'author','public_date','vuln_related','token_count','expected_bytes','text_location','text_bytes',
            'line_breaks','processing_note')
    if (any(row[k] != source[k] for k in keys) or row['status'] != 'pending_review'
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
    proof = assess(source, replay.text, rights, replay.note)
    hits = history.matches(source, replay.text)
    if hits:
        proof['reasons'].append('historical_exact' if hits == ['exact'] else 'historical_pair')
    try:
        validate_sample(sample(source, replay.text))
    except ValueError:
        proof['reasons'].append('metadata_or_privacy')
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
