"""Independent rule-based screening and internal selection. No model or human attestation."""
from collections import Counter, defaultdict
from hashlib import sha256
from itertools import chain
import json
from pathlib import Path

from . import selection
from .repo_policy import grouped
from .pair_review import open_pair, transaction
from .signature_index import BUCKETS, POSTING, split
from .sample import decode, validate_sample
from .store import Store
from .signatures import overlap, same_project_pr, signature, pair_disposition


class History:
    """Optional small, read-only two-line reference sets. The live ledger handles production history."""

    def __init__(self, roots):
        self.exact = set()
        self.observed_matches = []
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
                        self.identities.add((project, key))
                        if grouped() and pr:
                            count += 1
                            continue
                        self.exact.add(bytes.fromhex(obj['id']))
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
        self.observed_matches = []
        if (row['project'].lower(), row['native_key']) in self.identities:
            return ['native_identity']
        if grouped() and row['kind'] == 'pr':
            return []
        if row['text_sha256'] in self.exact:
            return ['exact']
        if not self.counts:
            return []
        # As in the live merge, a PR can be contained in a repo without a shared band.
        other_kind = 'repo' if row['kind'] == 'pr' else 'pr'
        cross_line = self.by_project_kind.get((row['project'].lower(), other_kind), ())
        hits = (record for bucket, value in self.keys(text, row['primary_language'])
                for record in bucket.get(value, ()))
        seen = set()
        for path, offset, digest, source in chain(cross_line, hits):
            if digest in seen or same_project_pr(row, source) or (grouped() and source['kind'] == 'pr'):
                continue
            seen.add(digest)
            with path.open('rb') as stream:
                stream.seek(offset)
                other = decode(stream.readline().decode('utf-8'))
            if sha256(other['text'].encode()).hexdigest() != digest:
                raise ValueError('Historical comparison source has changed')
            metrics = overlap(text, other['text'])
            relation = pair_disposition(metrics, ([row], [source]), exact=text == other['text'])
            if relation == 'cross_line_containment_observation':
                self.observed_matches.append(dict(path=str(path), offset=offset, sha256=digest,
                                                  metrics=metrics, reason=relation))
            elif relation == 'duplicate':
                return [digest]
        return []


def _candidate_page(store, limit, *, shards=1, shard=0, finalize_only=False, after_text_id=0):
    """Return the winner item ids awaiting zero-ScanCode finalization or a review pass."""
    if not 0 <= shard < shards:
        raise ValueError('Expected a shard index in [0, shards)')
    partition = 'AND MOD(t.text_id,%s)=%s ' if shards > 1 else ''
    if finalize_only:
        condition = ("t.content_status='pending_dedup' AND t.dedup_state='checked' "
                     "AND t.proof_location IS NOT NULL ")
    else:
        # The legacy unscreened path still exists for small manual runs.
        condition = "t.content_status='pending_review' AND t.dedup_state='checked' "
    sql = ("SELECT t.winner_item_id,t.text_id FROM data_text t "
           "JOIN data_source_registry s ON s.source_id=t.source_id WHERE t.text_id>%s AND " + condition +
           "AND NOT (" + Store._source_excluded_sql('s') + ") " +
           "AND NOT EXISTS (SELECT 1 FROM data_pair_review_task p WHERE p.text_id_a=t.text_id AND p.status<>'done') "
           "AND NOT EXISTS (SELECT 1 FROM data_pair_review_task p WHERE p.text_id_b=t.text_id AND p.status<>'done') " +
           partition + "ORDER BY t.text_id LIMIT %s")
    args = (after_text_id, shards, shard, limit) if partition else (after_text_id, limit)
    return store.query(sql, args)


def candidates(store, limit, *, shards=1, shard=0, finalize_only=False, after_text_id=0):
    return [r['winner_item_id'] for r in _candidate_page(
        store, limit, shards=shards, shard=shard, finalize_only=finalize_only, after_text_id=after_text_id)]


def suspend_blocked(store):
    """The five-table state machine has no selected-rewind scan."""
    return 0


def review_one(store, item, history=None, counter=None, *, apply=False, recheck=False,
               finalize_only=False):
    rows = store.items([item])
    if not rows:
        return dict(item_id=item, status='not_found')
    source = rows[0]
    if recheck:
        from . import pipeline
        if source.get('status') != 'needs_review':
            return dict(item_id=item, status='ineligible')
        if not source.get('raw_location') or not source.get('rights_location'):
            return dict(item_id=item, status='blocked', reasons=['retained_original_required'])
        if counter is None:
            raise ValueError('Recheck requires the configured token counter')
        if not apply:
            outcome = pipeline.process(store, dict(source), counter, pipeline.fetch, recheck=True, preview=True)
            return dict(outcome, item_id=item)
        claimed = store.begin_recheck(item, 'machine-recheck')
        try:
            pipeline.process(store, claimed, counter, pipeline.fetch, recheck=True)
        except Exception as exc:
            from .worker import raise_schema_error
            # Keep the original evidence and allow another explicit recheck of
            # a tool failure; a stopped process retains normal working ownership.
            try:
                store.event(item, 'machine_recheck', 'failed', type(exc).__name__)
                recovery = dict(claimed)
                recovery.pop('_recheck', None)
                store.finish(recovery, 'needs_review', source.get('reason') or 'Machine recheck failed',
                             last_error=type(exc).__name__)
            finally:
                raise_schema_error(exc)
            raise
        current = store.items([item])[0]
        store.event(item, 'machine_recheck', current['status'], json.dumps({
            key: current.get(key) for key in ('text_id', 'reason', 'processing_note')}, default=str))
        # Successful rechecks enqueue signatures. Merge and direct-pair CPU
        # checks, then the normal finalizer, are the only route to selection.
        result = dict(item_id=item, text_id=current.get('text_id'), status=(
            'queued_for_dedup' if current['status'] == 'passed' else current['status']))
        if current.get('reason_code') == 'reference_delivery_incompatible':
            note = decode(current.get('processing_note') or '{}')
            result['reasons'] = [issue['reason_code'] for issue in
                (note.get('machine_screen_summary') or {}).get('reference_delivery_issues', [])]
        return result
    text_id = source.get('text_id')
    if not text_id:
        return dict(item_id=item, status='ineligible')
    if source.get('winner_item_id') != item:
        return dict(item_id=item, text_id=text_id, status='duplicate')
    if finalize_only and source.get('content_status') != 'pending_dedup':
        return dict(item_id=item, text_id=text_id, status='blocked', reasons=['pre_screen_required'])
    result = dict(item_id=item, text_id=text_id)
    if history is not None and history.counts:
        checked = selection.checked_source(store, source, None)
        hits = history.matches(source, checked.text)
        if history.observed_matches:
            result['historical_overlap_observations'] = list(history.observed_matches)
        if hits:
            return dict(result, status='blocked', reasons=['historical_match:' + hits[0]])
    if not finalize_only and source.get('content_status') == 'pending_review':
        from . import pr_checks, repo_checks
        from .objects import proof_key
        checked = selection.checked_source(store, source, None)
        from .objects import supports_file_io
        if source['kind'] == 'repo' and supports_file_io(store.objects, 'materialize_file'):
            from .repo_stream import stage_source_json
            with store.objects.materialize_file(source['raw_location']) as path:
                raw = stage_source_json(path, store.work)
            try:
                if raw.sha256 != checked.boundary.get('raw_sha256') or len(raw) != source['expected_bytes']:
                    raise ValueError('Retained source changed during machine review')
                proof = repo_checks.assess(source, checked.text, checked.rights, checked.note,
                                           raw, parsed=raw.source)
            finally:
                raw.close()
        else:
            raw = store.objects.read(source['raw_location'])
            rules = repo_checks if source['kind'] == 'repo' else pr_checks
            proof = rules.assess(source, checked.text, checked.rights, checked.note, raw)
        proof['rights_sha256'] = checked.boundary.get('rights_sha256')
        proof['text_sha256'] = source['text_sha256'].hex()
        proof['raw_sha256'] = checked.boundary.get('raw_sha256')
        proof['rights_url'] = source['rights_url']
        proof['token_count'] = source['token_count']
        compatibility = proof.get('reference_delivery_issues') or []
        reference_hold = proof['passed'] is True and bool(compatibility)
        if proof['passed'] is not True or reference_hold:
            disposition = 'needs_review' if reference_hold else (proof.get('disposition') or 'needs_review')
            held_proof = None
            if apply and reference_hold:
                held_proof = store._proof(None, ('machine_screen', 'needs_review', proof), item)
            if apply:
                new_status = 'rejected' if disposition == 'reject' else 'held'
                with transaction(store):
                    if reference_hold:
                        try:
                            sealed_batch = selection._lock_selection_source(store, source)
                        except selection.QualityHoldError as exc:
                            return dict(result, status='blocked', reasons=[exc.reason_code])
                        if sealed_batch:
                            return dict(result, status='blocked', reasons=['repository_group_sealed'])
                        current = store.query('SELECT content_status,winner_item_id FROM data_text '
                                              'WHERE text_id=%s FOR UPDATE', (text_id,))
                        if (not current or current[0]['content_status'] != 'pending_review'
                                or current[0]['winner_item_id'] != item):
                            return dict(result, status='ineligible')
                    store.execute('UPDATE data_text SET content_status=%s WHERE text_id=%s '
                                  "AND content_status='pending_review'", (new_status, text_id))
                    store.execute('UPDATE data_candidate SET status=%s WHERE item_id=%s',
                                  ('rejected' if disposition == 'reject' else 'needs_review', item))
                    if reference_hold:
                        note = dict(decode(source.get('processing_note') or '{}'))
                        summary = dict(note.get('machine_screen_summary') or {})
                        summary.update(quality_passed=True, reference_delivery_issues=compatibility)
                        note['machine_screen_summary'] = summary
                        store.execute('UPDATE data_text SET proof_location=%s,proof_sha256=%s,sig_blob=NULL WHERE text_id=%s',
                                      (held_proof['location'], held_proof['sha256'], text_id))
                        store.execute("UPDATE data_candidate SET reason_code='reference_delivery_incompatible',"
                                      "reason='Quality passed; reference export deferred',processing_note=%s WHERE item_id=%s",
                                      (json.dumps(note, ensure_ascii=False), item))
                        if source['kind'] == 'pr':
                            store.refresh_repo_priority([source['source_id']])
                        else:
                            store._refresh_source(source['source_id'], refresh_priority=False)
                    elif source['kind'] == 'pr':
                        store.refresh_repo_priority([source['source_id']])
            return dict(result, status='rejected' if disposition == 'reject' else 'needs_review',
                        reasons=([issue['reason_code'] for issue in compatibility] if reference_hold
                                 else list(proof.get('reasons') or [])))
        if not apply:
            return dict(result, status='would_select')
        payload = json.dumps(dict(proof, item_id=item), ensure_ascii=False, sort_keys=True).encode()
        digest = sha256(payload).digest()
        key = proof_key(digest)
        store.objects.put(key, payload)
        with transaction(store):
            store.execute("UPDATE data_text SET content_status='pending_dedup',proof_location=%s,"
                          "proof_sha256=%s WHERE text_id=%s AND content_status='pending_review'",
                          (key, digest, text_id))
            store.execute("UPDATE data_candidate SET status='passed' WHERE item_id=%s "
                          "AND status='pending_review'", (item,))
            if source['kind'] == 'pr':
                store.refresh_repo_priority([source['source_id']])
    if not apply:
        eligible = (source.get('content_status') == 'pending_dedup'
                    and source.get('dedup_state') == 'checked' and bool(source.get('proof_location')))
        if eligible:
            checked = selection.checked_source(store, source, None)
            compatibility = selection.reference_collection_issues(source, checked)
            if compatibility:
                return dict(result, status='needs_review', reasons=[issue['reason_code'] for issue in compatibility])
        return dict(result, status='would_select' if eligible else 'blocked')
    outcome = selection.finalize_text(store, text_id)
    if outcome.get('status') == 'selected':
        return dict(result, status='selected', item_id=outcome['item_id'])
    return dict(result, status=outcome.get('status', 'blocked'),
                reasons=outcome.get('reasons') or ['not_ready'],
                **({'error': outcome['error']} if outcome.get('error') else {}))


def run_batch(store, history, counter, stop, *, apply=False, items=None, limit=100, recheck=False,
              shards=1, shard=0, finalize_only=False, after_text_id=0):
    if (recheck and items is None) or (items is not None and (shard or shards != 1)) or not 0 <= shard < shards:
        raise ValueError('Rechecks require explicit items. Only queue scans can use shards.')
    if recheck and finalize_only:
        raise ValueError('Cannot combine --recheck with --finalize-only.')
    page = (_candidate_page(store, limit, shards=shards, shard=shard, finalize_only=finalize_only,
                            after_text_id=after_text_id) if items is None else None)
    ids = [row['winner_item_id'] for row in page] if page is not None else items
    rows = []
    for item in ids:
        if stop.is_set():
            break
        try:
            result = review_one(store, item, history, counter, apply=apply, recheck=recheck,
                                finalize_only=finalize_only)
        except (selection.QualityHoldError, FileNotFoundError, ValueError) as exc:
            from .worker import raise_schema_error
            raise_schema_error(exc)
            result = dict(item_id=item, status='blocked', error=type(exc).__name__,
                          reasons=[getattr(exc, 'reason_code', 'source_validation_failed')])
        except Exception as exc:
            from .worker import raise_schema_error
            raise_schema_error(exc)
            result = dict(item_id=item, status='error', error=type(exc).__name__)
        rows.append(result)
    result = dict(counts=Counter(row['status'] for row in rows), suspended=0, items=rows)
    if page is not None:
        complete = len(page) < limit
        result.update(scan_after_text_id=after_text_id, scan_complete=complete,
                      next_text_id=page[len(rows)-1]['text_id'] if rows and not complete else 0)
    return result
