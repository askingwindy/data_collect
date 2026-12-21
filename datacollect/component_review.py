"""Offline component review scheduling. No transitive decisions or queue writes."""
from collections import Counter, defaultdict
import json
from pathlib import Path
import tempfile

from .pair_triage import valid_snippets
from .signatures import exempt_group
from .signature_index import BUCKETS, HOT_LIMIT, stage, valid_blob


def inventory_by_text(inventory):
    """Inventory keys are item IDs; aliases are preserved instead of overwritten."""
    result = defaultdict(list)
    for row in inventory.values() if isinstance(inventory, dict) else inventory:
        if row.get('text_id') is not None:
            result[row['text_id']].append(row)
    return result


def origin(rows):
    projects = {r.get('project') for r in rows}
    bodies = {r.get('text_sha256') for r in rows}
    if len(projects) != 1 or None in projects or len(bodies) != 1 or None in bodies:
        return None
    return next(iter(projects)), next(iter(bodies))


def aggregate_evidence(records, inventory, verified=()):
    """Reuse a local observation only for identical component, body and line text.

    A verified record is deliberately local: component/text_id/body_sha256/start/
    end/text/reviewer/basis/conclusion. It cannot certify a pair or other ranges.
    """
    indexed = inventory_by_text(inventory)
    observations, tasks, missing = {}, [], []
    exact_bilateral_excerpts = 0
    used_tasks = set()
    for record in records:
        number = record.get('task', record.get('task_id'))
        if type(number) is not int or number in used_tasks:
            raise ValueError('Expected unique integer pair task IDs')
        used_tasks.add(number)
        ids = record['text_id_a'], record['text_id_b']
        task = dict(task_id=number, pair=list(ids), observation_ids=[], status='individual_review_required')
        snippets = record.get('snippets')
        if not valid_snippets(snippets):
            missing.append(dict(task_id=number, reason='missing_readable_line_evidence'))
            tasks.append(task)
            continue
        for position, snippet in enumerate(snippets):
            if snippet['kind'] == 'context':
                continue
            exact_bilateral_excerpts += snippet['left']['text'] == snippet['right']['text']
            for side, text_id in zip(('left', 'right'), ids):
                scope = origin(indexed.get(text_id, ()))
                if scope is None:
                    missing.append(dict(task_id=number, text_id=text_id, reason='missing_or_ambiguous_source'))
                    continue
                project, digest = scope
                part = snippet[side]
                # Exact same body and original range: no filename or edge propagation.
                key = project, text_id, digest, part['start'], part['end'], part['text']
                if key not in observations:
                    observations[key] = dict(observation_id=len(observations)+1, component=project,
                        text_id=text_id, body_sha256=digest, start=part['start'], end=part['end'], text=part['text'],
                        occurrences=[], verified_local_basis=None, decision='unresolved')
                item = observations[key]
                item['occurrences'].append(dict(task_id=number, side=side, snippet_index=position,
                                                kind=snippet['kind']))
                task['observation_ids'].append(item['observation_id'])
        tasks.append(task)
    invalid_verified = []
    for i, proof in enumerate(verified):
        try:
            key = tuple(proof[k] for k in ('component', 'text_id', 'body_sha256', 'start', 'end', 'text'))
            if (not isinstance(proof['reviewer'], str) or not proof['reviewer'].strip()
                    or not isinstance(proof['basis'], str) or not proof['basis'].strip()
                    or not isinstance(proof['conclusion'], str) or not proof['conclusion'].strip()):
                raise ValueError('Missing local reviewer/basis/conclusion')
            item = observations[key]
            if item['verified_local_basis'] is not None:
                raise ValueError('Conflicting or repeated local proof')
            item['verified_local_basis'] = {k: proof[k] for k in ('reviewer', 'basis', 'conclusion')}
        except (KeyError, ValueError, TypeError):
            invalid_verified.append(dict(index=i, reason='proof_not_bound_to_exact_source_body_and_range'))
    groups = defaultdict(list)
    for item in observations.values():
        # Same component and same actual text may be shown together; distinct body
        # ranges retain separate local observations and do not inherit conclusions.
        groups[item['component'], item['text']].append(item['observation_id'])
    values = list(observations.values())
    lookup = {item['observation_id']: item for item in values}
    clusters, basis_suggestions = [], []
    for key, ids in groups.items():
        if len(ids) < 2:
            continue
        clusters.append(dict(component=key[0], observation_ids=ids, status='shared_exact_excerpt_only'))
        verified_ids = [i for i in ids if lookup[i]['verified_local_basis']]
        for target in ids:
            if not lookup[target]['verified_local_basis'] and verified_ids:
                basis_suggestions.append(dict(target_observation_id=target,
                    basis_observation_ids=verified_ids, status='human_local_confirmation_required',
                    limitation='Same component hint and exact excerpt only; no pair conclusion transferred'))
    occurrences = sum(len(r['occurrences']) for r in values)
    reused = sum(len(r['occurrences'])-1 for r in values)
    verified_reused = sum(len(r['occurrences'])-1 for r in values if r['verified_local_basis'])
    return dict(mode='offline_advice_only', auto_closed=0, pair_count=len(tasks),
                generated_pair_count=len(tasks), individual_pair_reviews_required=len(tasks),
                fragment_occurrences=occurrences, unique_fragment_observations=len(values),
                repeat_fragment_reads_avoided=reused, verified_local_observation_reuses=verified_reused,
                repeat_cross_task_fragment_reads_avoided=sum(max(0, len({x['task_id'] for x in r['occurrences']})-1) for r in values),
                exact_bilateral_excerpt_occurrences=exact_bilateral_excerpts,
                verified_local_observations=sum(bool(r['verified_local_basis']) for r in values),
                source_component_excerpt_clusters=clusters, missing_evidence=missing,
                cross_body_local_basis_suggestions=basis_suggestions,
                invalid_verified=invalid_verified, observations=values, tasks=tasks)


def replay_signatures(records, inputs, *, known_positive=(), workers=1):
    """Production 46-bucket dispatch on disposable files, preserving every pair.

    Input i is zero-based; temporary IDs are i+1. Full-body SHA reuse runs first,
    exactly as the collector does before introducing signatures into the index.
    """
    rows, by_id, canonical, bodies, seen = [], {}, {}, {}, set()
    for record in records:
        i = record['i']
        if type(i) is not int or i < 0 or i >= len(inputs) or i in seen:
            raise ValueError('Invalid/duplicate zero-based signature index')
        seen.add(i)
        blob = bytes.fromhex(record['signature'])
        if not valid_blob(blob) or not isinstance(record.get('body'), str) or len(record['body']) != 64:
            raise ValueError('Invalid production signature or body digest')
        number = i+1
        digest = record['body']
        if digest in bodies:
            first, previous = bodies[digest]
            if previous != blob:
                raise ValueError('Identical body has inconsistent production signatures')
            canonical[i] = first
            continue
        canonical[i] = number
        bodies[digest] = number, blob
        rows.append((number, blob))
        by_id[number] = inputs[i]
    if not rows:
        raise ValueError('No signature rows')
    bits = bytearray(1 + max(by_id)//8)
    for number in by_id:
        bits[number >> 3] |= 1 << (number & 7)
    with tempfile.TemporaryDirectory(prefix='component-review-') as folder:
        state, pairs, hot = stage(Path(folder), rows, bytes(bits), workers)
    original_count = len(pairs)
    aliases = defaultdict(list)
    for i, number in canonical.items():
        aliases[number].append(inputs[i])
    pairs = {(a, b): h for (a, b), h in pairs.items() if not exempt_group((aliases[a], aliases[b]))}
    hot = [(bucket, key, members) for bucket, key, members in hot
           if not exempt_group(aliases[n] for n in members)]
    pending_ids = {number for _, _, members in hot for number in members}
    hot_records = []
    for bucket, key, members in hot:
        projects = Counter(by_id[n].get('project') or 'unknown' for n in members)
        languages = Counter(by_id[n].get('language') or 'unknown' for n in members)
        concentrated = max(projects.values()) / len(members)
        classification = ('same_upstream_component_candidate' if concentrated >= .8 and 'unknown' not in projects
                          else 'high_frequency_skeleton_candidate' if bucket.startswith('skel_')
                          else 'unresolved_hot_bucket')
        hot_records.append(dict(bucket=bucket, hash_u64=key, members=[n-1 for n in members],
             projects=dict(projects), languages=dict(languages), classification=classification,
             basis='actual bucket members and source project distribution; not filename evidence',
             actual_overlap_intervals_verified=False, disposition='preserve_member_holds'))
    positives = []
    for proof in known_positive:
        left, right = proof['left'], proof['right']
        if type(left) is not int or type(right) is not int or left == right:
            raise ValueError('Expected distinct zero-based known-positive indices')
        if left not in canonical or right not in canonical:
            outcome = 'not_replayed'
        else:
            a, b = sorted((canonical[left], canonical[right]))
            outcome = ('exact_body_reuse' if a == b else 'same_project_pr' if exempt_group((aliases[a], aliases[b]))
                       else 'nominated' if (a, b) in pairs
                       else 'hot_member_unresolved' if a in pending_ids or b in pending_ids else 'missed')
        positives.append(dict(left=left, right=right, baseline=outcome, governed=outcome,
                              positive_retained=outcome in ('exact_body_reuse', 'nominated'),
                              unresolved=outcome == 'hot_member_unresolved'))
    # Governance changes presentation only. Do not suppress pair tasks or expand hot
    # cliques. Hot member holds are not a confirmed positive pair nomination.
    return dict(mode='offline_advice_only', buckets=len(BUCKETS), hot_limit=HOT_LIMIT,
         source_inputs=len(inputs), replayed=len(seen), complete_input_coverage=len(seen)==len(inputs),
         exact_body_reuses=len(seen)-len(rows), unique_bodies=len(rows), baseline=state,
         baseline_generated_pairs=original_count, governed_generated_pairs=len(pairs),
         individual_pair_reviews_required=len(pairs), hot_bucket_count=len(hot),
         hot_member_holds=len(pending_ids), hot_member_hold_occurrences=sum(len(m) for _, _, m in hot),
         hot_unexpanded_pair_occurrences=sum(len(m)*(len(m)-1)//2 for _, _, m in hot),
         governed_hot_member_holds=len(pending_ids), auto_closed=0,
         pairs=[dict(left=a-1, right=b-1, hits=hits, disposition='individual_review_required')
                for (a,b),hits in sorted(pairs.items())], hot_buckets=hot_records,
         known_positive=positives, known_positive_counts=dict(Counter(p['baseline'] for p in positives)))
