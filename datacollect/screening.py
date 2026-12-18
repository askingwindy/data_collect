"""Readable evidence only. No body excerpts, automatic rejection or acceptance."""
import re
import sqlite3
import json
import tempfile
from contextlib import closing, contextmanager
from functools import lru_cache
from pathlib import Path
import difflib
import keyword
import io
import tokenize
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from itertools import combinations, groupby
from datacollect.text import context_scan


@dataclass
class Candidate:
    ref: str
    text: str = field(repr=False)
    source: dict = field(default_factory=dict)
    tokens: int | None = None
    status: str | None = None
    native_path: str | None = field(default=None, repr=False)
    verified_upstream: str | None = field(default=None, repr=False)


NUMBER = re.compile(r'(?<![\w.])[-+]?(?:0[xX][0-9a-fA-F]+(?:\.[0-9a-fA-F]*)?(?:[pP][-+]?\d+)?|(?:\d+\.\d*|\.\d+|\d+)(?:[eE][-+]?\d+)?)[fFdDlLuU]*(?![\w.])')
LONG_HEX = re.compile(r'(?i)(?<![\w.])(?:0x[0-9a-f]{24,}|(?=[0-9a-f]*[a-f])[0-9a-f]{24,})(?![\w.]|[-+]\d)')
DECIMAL_DUMP_ROW = re.compile(r'^\s*(?P<value>[0-9]{24,})\s*[,;]?\s*$')
GENERATED = re.compile(
    r'(?i)\b(?:code generated.*do not edit|automatically generated (?:file|code)\b|'
    r'(?:file|code) (?:was |is )?automatically generated|'
    r'this (?:file|code) (?:was |is )?generated|generated (?:file|code).*do not edit|'
    r'do not edit.*generated)\b|^[\s/*#!-]*(?:file\s+(?:auto[- ]?)?generated\s+(?:by|from)\b|'
    r'automatically generated(?=\s+(?:by|from)\b|[.!,\s*/-]*$))'
)
TEST_DRIVER = re.compile(r'\b(?:func\s+Test\w*\s*\(|def\s+test_\w*\s*\(|testing\.T\b|@Test\b|void\s+test\w*\s*\()')
DOC_REGISTRATION = re.compile(r'^\s*(?:add_newdoc(?:_ufunc)?\s*\(|PyDoc_STRVAR\s*\()')
FUNCTION = re.compile(r'^\s*(?:def\s+\w+\s*\(|(?:func\s+(?:\([^)]*\)\s*)?\w+\s*\())')


def ranges(positions):
    result = []
    for position in sorted(set(positions)):
        if result and position == result[-1][1] + 1:
            result[-1][1] = position
        else:
            result.append([position, position])
    return result


def complement(total, intervals):
    result, end = [], 0
    for start, stop in intervals:
        if start > end + 1:
            result.append([end + 1, start - 1])
        end = max(end, stop)
    if end < total:
        result.append([end + 1, total])
    return result


def physical_lines(text, keepends=False):
    """Use physical LF lines; RFC form feeds remain characters, not extra line numbers."""
    if not text:
        return []
    result = text.split('\n')
    trailing = text.endswith('\n')
    if trailing:
        result.pop()
    if keepends:
        return [line + ('\n' if n < len(result) - 1 or trailing else '') for n, line in enumerate(result)]
    return result


def inspect_quality(candidate):
    lines = physical_lines(candidate.text, keepends=True)
    python_class = re.compile(r'^\s*class\s+[^\W\d]\w*(?=\s*[:\[(])')
    python_def = re.compile(r'^\s*(?:async\s+)?def\s+[^\W\d]\w*(?=\s*[\[(])')
    mapping_start = re.compile(r'^\s*(?:[^\W\d]\w*(?:\.[^\W\d]\w*)*(?:\s*:\s*[^=]+)?\s*=\s*)?\{')
    mapping_key = re.compile(r'''(?:^|[,{])\s*(?:"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*')\s*:''')
    class_lines, def_lines, mapping_lines = [], [], []
    mapping_key_markers = mapping_bytes = longest_line_bytes = 0
    numeric_lines, hex_lines, generated, tests, registrations, functions = [], [], [], [], [], []
    literal_count = literal_chars = dense_bytes = 0
    hex_runs = hex_chars = hex_bytes = 0
    possible_hex_digits = {}
    for number, line in enumerate(lines, 1):
        line_bytes = len(line.encode('utf-8'))
        longest_line_bytes = max(longest_line_bytes, line_bytes)
        if python_class.search(line):
            class_lines.append(number)
        if python_def.search(line):
            def_lines.append(number)
        # Only scan quoted-key delimiters on an actual long literal-mapping line.
        # No AST, evaluation, key strings or values are retained in the evidence.
        if line_bytes >= 64000 and mapping_start.search(line) and line.rstrip().rstrip(';').endswith('}'):
            key_count = sum(1 for _ in mapping_key.finditer(line))
            if key_count >= 1000:
                mapping_lines.append(number)
                mapping_key_markers += key_count
                mapping_bytes += line_bytes
        literals = list(NUMBER.finditer(line))
        chars = sum(len(m.group()) for m in literals)
        literal_count += len(literals)
        literal_chars += chars
        pure_numeric_row = bool(literals) and not NUMBER.sub('', line).strip(' \t\r\n,;{}[]()+-')
        if pure_numeric_row or (len(literals) >= 2 and chars >= 20 and chars >= len(line.strip()) * 0.45):
            numeric_lines.append(number)
            dense_bytes += len(line.encode('utf-8'))
        runs = list(LONG_HEX.finditer(line))
        run_chars = sum(len(m.group()) for m in runs)
        hex_runs += len(runs)
        hex_chars += run_chars
        if run_chars >= 24 and run_chars >= len(line.strip()) * 0.45:
            hex_lines.append(number)
            hex_bytes += len(line.encode('utf-8'))
        elif pure_digits := DECIMAL_DUMP_ROW.fullmatch(line):
            possible_hex_digits[number] = (len(pure_digits['value']), len(line.encode('utf-8')))
        if GENERATED.search(line):
            generated.append(number)
        if TEST_DRIVER.search(line):
            tests.append(number)
        if DOC_REGISTRATION.search(line):
            registrations.append(number)
        if FUNCTION.search(line):
            functions.append(number)
    # All-digit dump rows are ambiguous alone. Include them only in a contiguous region
    # anchored by explicit/pure hex-letter evidence; decimal fractions never enter this path.
    pending, included = list(hex_lines), set(hex_lines)
    while pending:
        position = pending.pop()
        for neighbor in (position - 1, position + 1):
            if neighbor in possible_hex_digits and neighbor not in included:
                chars, line_bytes = possible_hex_digits[neighbor]
                included.add(neighbor)
                pending.append(neighbor)
                hex_lines.append(neighbor)
                hex_runs += 1
                hex_chars += chars
                hex_bytes += line_bytes
    size = len(candidate.text.encode('utf-8'))
    share = dense_bytes / size if size else 0
    counts = dict(lines=len(lines), utf8_bytes=size, numeric_literals=literal_count,
                  numeric_literal_characters=literal_chars, numeric_dense_lines=len(numeric_lines),
                  numeric_dense_line_bytes=dense_bytes, numeric_dense_byte_share=share,
                  long_hex_runs=hex_runs, long_hex_characters=hex_chars, long_hex_dense_lines=len(hex_lines),
                  long_hex_region_bytes=hex_bytes, long_hex_byte_share=hex_bytes / size if size else 0,
                  test_marker_lines=len(tests), documentation_registration_calls=len(registrations),
                  explicit_generated_marker_lines=len(generated), python_go_function_declarations=len(functions),
                  python_class_declarations=len(class_lines), python_function_declarations=len(def_lines),
                  longest_physical_line_bytes=longest_line_bytes,
                  long_mapping_lines=len(mapping_lines), long_mapping_quoted_key_markers=mapping_key_markers,
                  long_mapping_line_bytes=mapping_bytes, long_mapping_byte_share=mapping_bytes / size if size else 0)
    findings = []

    def add(rule, evidence, reason):
        findings.append(dict(rule=rule, line_ranges=ranges(evidence), reason=reason,
                             action='manual_review_suggested'))

    if literal_count >= 100 and share >= 0.35:
        add('numeric_table_dominance', numeric_lines,
            'At least 100 numeric literals and numeric-dense lines account for >=35% of final UTF-8 bytes; includes pure single-number rows, inspect table/logic balance, not a rejection rule')
        if tests:
            add('test_driver_with_dense_data', numeric_lines + tests,
                'Test-driver markers coexist with dominant numeric lines; distinguish test fixture volume from implementation depth')
    if len(hex_lines) >= 8 and hex_chars >= 512:
        add('long_hex_constant_region', hex_lines,
            'At least 8 hex-dense lines and 512 characters in literal hexadecimal runs of >=24 characters; adjacent all-digit dump rows need hex-region context, byte share includes complete matching lines, inspect dictionary/table versus explanatory content, do not remove automatically')
    if generated:
        add('explicit_generated_marker', generated,
            'Explicit generation wording found; verify whether it describes this original or a quoted example')
    if len(registrations) >= 20:
        add('documentation_registration', registrations,
            'At least 20 direct documentation registration calls; assess as documentation/template material rather than assume algorithm implementation')
    if len(class_lines) >= 100 and not def_lines:
        add('many_class_declarations_without_def', class_lines,
            'At least 100 Python-style class declaration lines and zero lexical def/async def declarations; inspect model/schema registration versus implementation depth, runtime methods are not inferred')
    if mapping_lines and mapping_bytes * 2 >= size:
        add('single_line_mapping_data', mapping_lines,
            'Each indicated literal-mapping line is >=64000 UTF-8 bytes with >=1000 quoted key-colon markers; together they cover >=50% of body bytes. Counts are lexical, not AST parsing; inspect dictionary/data versus technical implementation, never auto-reject')
    return dict(ref=candidate.ref, source=candidate.source, token_count=candidate.tokens,
                token_count_provenance='input_record_or_local_tokenizer', status=candidate.status,
                counts=counts, findings=findings, result='manual_review_suggested' if findings else 'no_rule_hit_not_quality_pass')


def _blocks(left, right, seeds, min_lines, min_chars, *, ordered=False):
    diagonals = defaultdict(list)
    result = []
    for a, b in (seeds if ordered else sorted(seeds)):
        offset = b - a
        if any(start <= a <= stop for start, stop in diagonals[offset]):
            continue
        start_a, start_b = a, b
        while start_a and start_b and left[start_a - 1] == right[start_b - 1]:
            start_a -= 1
            start_b -= 1
        stop_a, stop_b = a, b
        while stop_a + 1 < len(left) and stop_b + 1 < len(right) and left[stop_a + 1] == right[stop_b + 1]:
            stop_a += 1
            stop_b += 1
        diagonals[offset].append((start_a, stop_a))
        common = left[start_a:stop_a + 1]
        chars = sum(len(line) for line in common)
        if len(common) >= min_lines and chars >= min_chars and sum(bool(line.strip()) for line in common) >= 3:
            result.append(dict(left=[start_a + 1, stop_a + 1], right=[start_b + 1, stop_b + 1],
                               lines=len(common), characters=chars))
    return sorted(result, key=lambda r: (r['left'], r['right']))


def compare_candidates(candidates, min_anchor_chars=24, min_block_lines=4, min_block_chars=160,
                       max_anchor_documents=8, max_anchor_occurrences=64, separate_context=False):
    """Index actual raw lines; expand exact runs only for pairs sharing useful original lines.

    High-fanout original lines become shared-context groups instead of all-pairs expansion.
    All omissions are counted. Connected evidence groups do not imply duplicate equivalence.
    """
    if min_anchor_chars < 1 or min_block_lines < 1 or min_block_chars < 1 or max_anchor_documents < 2 or max_anchor_occurrences < 2:
        raise ValueError('Positive line/block limits and at least two anchor documents/occurrences required')
    if len({c.ref for c in candidates}) != len(candidates):
        raise ValueError('Candidate references must be unique')
    lines = [physical_lines(c.text) for c in candidates]
    body_groups, body_buckets = [], defaultdict(list)
    index = defaultdict(lambda: defaultdict(list))
    for n, candidate in enumerate(candidates):
        # Full original strings are keys, never summaries or derived comparison values.
        bucket = (len(candidate.text.encode('utf-8')), candidate.text.count('\n'))
        members = next((g for g in body_buckets[bucket] if candidates[g[0]].text == candidate.text), None)
        if members is None:
            members = []
            body_buckets[bucket].append(members)
            body_groups.append(members)
        members.append(n)
        for position, line in enumerate(lines[n]):
            if len(line.strip()) >= min_anchor_chars:
                index[line][n].append(position)
    exact_group = {n: members[0] for members in body_groups for n in members}
    seeds = defaultdict(set)
    shared_groups = {}
    suppressed_lines = suppressed_occurrences = 0
    for postings in index.values():
        if len(postings) < 2:
            continue
        occurrences = sum(map(len, postings.values()))
        if len(postings) > max_anchor_documents or occurrences > max_anchor_occurrences:
            suppressed_lines += 1
            suppressed_occurrences += occurrences
            members = tuple(sorted(postings))
            group = shared_groups.setdefault(members, dict(raw_line_values=0, positions=defaultdict(set)))
            group['raw_line_values'] += 1
            for n, positions in postings.items():
                group['positions'][n].update(p + 1 for p in positions)
            continue
        for a, b in combinations(sorted(postings), 2):
            if exact_group[a] == exact_group[b]:
                continue
            seeds[a, b].update((p, q) for p in postings[a] for q in postings[b])
    roles = [_candidate_roles(c) for c in candidates]
    exact = _exact_report(candidates, lines, body_groups, lambda n: len(candidates[n].text.encode('utf-8')))
    return _literal_report(candidates, lines, roles, exact, sorted(seeds.items()), len(seeds), len(index),
                           shared_groups, suppressed_lines, suppressed_occurrences, min_anchor_chars,
                           min_block_lines, min_block_chars, max_anchor_documents, max_anchor_occurrences,
                           separate_context)


def _exact_report(candidates, lines, groups, size_bytes):
    return [dict(members=[candidates[n].ref for n in members], size=len(members),
                 relation='full_text_identical', lines=len(lines[members[0]]),
                 utf8_bytes=size_bytes(members[0]))
            for members in groups if len(members) > 1]


def _literal_report(candidates, lines, roles, exact, seeds, candidate_pairs, distinct_lines, shared_groups,
                    suppressed_lines, suppressed_occurrences, min_anchor_chars, min_block_lines,
                    min_block_chars, max_anchor_documents, max_anchor_occurrences, separate_context,
                    *, ordered=False, common_reports=None):
    pairs = []
    edges = []
    for (a, b), positions in seeds:
        blocks = _blocks(lines[a], lines[b], positions, min_block_lines, min_block_chars, ordered=ordered)
        if not blocks:
            continue
        left_ranges = ranges(n for block in blocks for n in range(block['left'][0], block['left'][1] + 1))
        right_ranges = ranges(n for block in blocks for n in range(block['right'][0], block['right'][1] + 1))
        matched_a = sum(stop - start + 1 for start, stop in left_ranges)
        matched_b = sum(stop - start + 1 for start, stop in right_ranges)
        large = ((matched_a >= 100 and matched_a * 2 >= len(lines[a])) or
                 (matched_b >= 100 and matched_b * 2 >= len(lines[b])))
        relation = 'suspected_large_shared_body' if large else 'local_shared_content'
        if left_ranges == right_ranges and len(left_ranges) == 1 and left_ranges[0][0] == 1 and left_ranges[0][1] <= 80:
            relation = 'shared_header_context'
        context = overlap_context(roles[a], roles[b], left_ranges, right_ranges)
        baseline_relation = relation
        if separate_context and large and not context['large_logic_overlap']:
            relation = 'shared_comment_template_context' if context['relation'] == 'shared_context_only' else 'local_shared_content'
        pairs.append(dict(baseline_relation=baseline_relation, context_evidence=context, left=candidates[a].ref, right=candidates[b].ref, relation=relation,
                          left_source=candidates[a].source, right_source=candidates[b].source,
                          blocks=blocks, left_lines=len(lines[a]), right_lines=len(lines[b]),
                          matched_left_lines=matched_a, matched_right_lines=matched_b,
                          left_same_ranges=left_ranges, right_same_ranges=right_ranges,
                          left_difference_ranges=complement(len(lines[a]), left_ranges),
                          right_difference_ranges=complement(len(lines[b]), right_ranges),
                          action='inspect_context_and_differences_not_auto_reject'))
        edges.append((a, b))
    adjacency = defaultdict(set)
    for a, b in edges:
        adjacency[a].add(b)
        adjacency[b].add(a)
    groups, visited = [], set()
    for start in sorted(adjacency):
        if start in visited:
            continue
        pending, members = [start], set()
        while pending:
            n = pending.pop()
            if n in members:
                continue
            members.add(n)
            pending.extend(adjacency[n] - members)
        visited.update(members)
        groups.append(dict(members=[candidates[n].ref for n in sorted(members)], size=len(members),
                           relation='connected_evidence_only_not_duplicate_equivalence'))
    common = [_common_group(candidates, lines, roles, group['raw_line_values'],
                            sorted(group['positions'].items()), separate_context)
              for group in shared_groups.values()] if common_reports is None else list(common_reports)
    return dict(exact_groups=exact, pairs=pairs, evidence_groups=groups, common_context_groups=common,
                statistics=dict(objects=len(candidates), indexed_distinct_original_lines=distinct_lines,
                                candidate_pairs=candidate_pairs, compared_pairs=candidate_pairs, reported_pairs=len(pairs),
                                possible_pairs=len(candidates) * (len(candidates) - 1) // 2,
                                suppressed_high_fanout_line_values=suppressed_lines,
                                suppressed_high_fanout_occurrences=suppressed_occurrences,
                                maximum_evidence_group=max((g['size'] for g in groups + exact + common), default=0)),
                parameters=dict(min_anchor_characters=min_anchor_chars, min_block_lines=min_block_lines,
                                min_block_characters=min_block_chars, max_anchor_documents=max_anchor_documents,
                                max_anchor_occurrences=max_anchor_occurrences),
                limitations=['No renamed-line or paraphrase comparison: extensive renaming can be missed',
                             'Changed wrapping or indentation can break literal runs',
                             'Short shared material below anchor/block thresholds is not reported',
                             'Frequent/repeated raw-line groups are listed without all-pairs expansion',
                             'Counts and line coverage explain evidence; they do not establish procurement similarity or acceptance'])


def _common_group(candidates, lines, roles, raw_line_values, postings, separate_context):
    relatives, covered, line_ranges, differences = [], {}, {}, {}
    baseline_large = logic_large = False
    for n, positions in postings:
        # Consume one document at a time, including oversized posting groups.
        positions = list(positions)
        ref = candidates[n].ref
        relatives.append(ref)
        intervals = ranges(positions)
        covered[ref], line_ranges[ref] = len(positions), intervals
        differences[ref] = complement(len(lines[n]), intervals)
        baseline_large |= len(positions) >= 100 and len(positions) * 2 >= len(lines[n])
        role = roles[n]
        logic = sum(role[p - 1] == 'logic_or_unclassified' for p in positions)
        logic_large |= logic >= 100 and logic * 2 >= role.count('logic_or_unclassified')
    large = logic_large if separate_context else baseline_large
    return dict(baseline_large_shared_content_evidence=baseline_large, large_logic_content_evidence=logic_large,
                members=relatives, size=len(relatives),
                distinct_shared_original_lines=raw_line_values,
                covered_lines=covered, line_ranges=line_ranges, difference_ranges=differences,
                large_shared_content_evidence=large, continuous_alignment_verified=False,
                relation='frequent_large_shared_content_requires_group_review' if large else
                         'frequent_or_repeated_raw_lines_not_expanded_all_pairs')


@contextmanager
def external_comparison(candidates, min_anchor_chars=24, min_block_lines=4, min_block_chars=160,
                        max_anchor_documents=8, max_anchor_occurrences=64, separate_context=False,
                        *, scratch_dir=None):
    """Spill original bodies, literal-line B-tree and ordered pair seeds to private scratch.

    Input is a one-pass iterator. Bodies are scoped to one record or pair, without hashes
    or inferred mappings. Returned report metadata still scales with the emitted evidence.
    """
    if min_anchor_chars < 1 or min_block_lines < 1 or min_block_chars < 1 or max_anchor_documents < 2 or max_anchor_occurrences < 2:
        raise ValueError('Positive line/block limits and at least two anchor documents/occurrences required')
    with tempfile.TemporaryDirectory(prefix='literal-overlap-', dir=scratch_dir) as temp:
        with closing(sqlite3.connect(Path(temp) / 'comparison.sqlite')) as db:
            db.executescript("""
                PRAGMA cache_size=-8192;
                PRAGMA temp_store=FILE;
                PRAGMA journal_mode=OFF;
                CREATE TABLE data_compare_body(n INTEGER PRIMARY KEY, ref TEXT UNIQUE, body BLOB,
                                  bytes INTEGER, lf INTEGER, representative INTEGER,
                                  source TEXT, tokens INTEGER, status TEXT, native TEXT, upstream TEXT, role BLOB);
                CREATE INDEX bucket ON data_compare_body(bytes, lf, representative);
                CREATE TABLE data_compare_line(id INTEGER PRIMARY KEY, literal TEXT UNIQUE);
                CREATE TABLE data_compare_posting(line INTEGER, n INTEGER, pos INTEGER,
                                     PRIMARY KEY(line, n, pos)) WITHOUT ROWID;
                CREATE TABLE data_compare_group(id INTEGER PRIMARY KEY, members TEXT UNIQUE, line_values INTEGER);
                CREATE TABLE data_compare_membership(group_id INTEGER, n INTEGER, pos INTEGER,
                                            PRIMARY KEY(group_id,n,pos)) WITHOUT ROWID;
                CREATE TABLE data_compare_seed(a INTEGER, b INTEGER, p INTEGER, q INTEGER,
                                  PRIMARY KEY(a,b,p,q)) WITHOUT ROWID;
            """)
            for n, candidate in enumerate(candidates):
                body = candidate.text.encode('utf-8')
                raw_lines = physical_lines(candidate.text)
                bucket = (len(body), candidate.text.count('\n'))
                rep = db.execute('SELECT n FROM data_compare_body WHERE bytes=? AND lf=? AND representative=n AND body=?',
                                 (*bucket, body)).fetchone()
                role = bytes(r == 'logic_or_unclassified' for r in _candidate_roles(candidate))
                try:
                    db.execute('INSERT INTO data_compare_body VALUES (?,?,?,?,?,?,?,?,?,?,?,?)',
                               (n, candidate.ref, body, *bucket, rep[0] if rep else n, json.dumps(candidate.source),
                                candidate.tokens, candidate.status, candidate.native_path, candidate.verified_upstream, role))
                except sqlite3.IntegrityError as exc:
                    raise ValueError('Candidate references must be unique') from exc
                anchors = ((line, n, pos) for pos, line in enumerate(raw_lines)
                           if len(line.strip()) >= min_anchor_chars)
                for line, number, position in anchors:
                    cur = db.execute('INSERT OR IGNORE INTO data_compare_line(literal) VALUES (?)', (line,))
                    line_id = (cur.lastrowid if cur.rowcount else
                               db.execute('SELECT id FROM data_compare_line WHERE literal=?', (line,)).fetchone()[0])
                    db.execute('INSERT INTO data_compare_posting VALUES (?,?,?)', (line_id, number, position))
                del candidate, body, raw_lines
                if n % 64 == 63:
                    db.commit()
            db.commit()

            metadata_columns = 'ref,source,tokens,status,native,upstream'
            total, = db.execute('SELECT count(*) FROM data_compare_body').fetchone()

            def from_metadata(row, body=''):
                ref, source, tokens, status, native, upstream = row
                return Candidate(ref, body, json.loads(source), tokens, status, native, upstream)

            class Members:
                def __len__(self):
                    return total

                def __getitem__(self, n):
                    record = db.execute(f'SELECT {metadata_columns} FROM data_compare_body WHERE n=?', (n,)).fetchone()
                    if record is None:
                        raise IndexError(n)
                    return from_metadata(record)

                def __iter__(self):
                    for record in db.execute(f'SELECT {metadata_columns} FROM data_compare_body ORDER BY n'):
                        yield from_metadata(record)

            metadata = Members()

            def load(ref):
                record = db.execute(f'SELECT body,{metadata_columns} FROM data_compare_body WHERE ref=?', (ref,)).fetchone()
                if record is None:
                    raise KeyError(ref)
                return from_metadata(record[1:], record[0].decode('utf-8'))

            @lru_cache(maxsize=2)
            def prepared(n):
                body, role = db.execute('SELECT body,role FROM data_compare_body WHERE n=?', (n,)).fetchone()
                # Pair evidence needs only membership in the logic role.
                return physical_lines(body.decode('utf-8')), ['logic_or_unclassified' if value else '' for value in role]

            class Side:
                def __init__(self, part):
                    self.part = part

                def __getitem__(self, n):
                    return prepared(n)[self.part]

            lines, roles = Side(0), Side(1)
            exact_rows = db.execute("""
                SELECT representative, n FROM data_compare_body
                 WHERE representative IN (SELECT representative FROM data_compare_body GROUP BY representative HAVING count(*)>1)
                 ORDER BY representative,n
            """)
            exact = _exact_report(metadata, lines,
                                  ([n for _, n in members] for _, members in groupby(exact_rows, key=lambda r: r[0])),
                                  lambda n: db.execute('SELECT bytes FROM data_compare_body WHERE n=?', (n,)).fetchone()[0])
            distinct_lines = suppressed_lines = suppressed_occurrences = 0
            for line_id, documents, occurrences in db.execute("""
                SELECT line, count(DISTINCT n), count(*) FROM data_compare_posting GROUP BY line ORDER BY line
            """):
                distinct_lines += 1
                if documents < 2:
                    continue
                if documents > max_anchor_documents or occurrences > max_anchor_occurrences:
                    suppressed_lines += 1
                    suppressed_occurrences += occurrences
                    members = ','.join(str(n) for n, in db.execute(
                        'SELECT DISTINCT n FROM data_compare_posting WHERE line=? ORDER BY n', (line_id,)))
                    group_id, = db.execute("""
                        INSERT INTO data_compare_group(members,line_values) VALUES (?,1)
                        ON CONFLICT(members) DO UPDATE SET line_values=line_values+1 RETURNING id
                    """, (members,)).fetchone()
                    db.execute("""
                        INSERT OR IGNORE INTO data_compare_membership
                        SELECT ?,n,pos+1 FROM data_compare_posting WHERE line=?
                    """, (group_id, line_id))
                    continue
                db.execute("""
                    INSERT OR IGNORE INTO data_compare_seed
                    SELECT l.n, r.n, l.pos, r.pos FROM data_compare_posting l
                    JOIN data_compare_posting r ON r.line=l.line AND r.n>l.n
                    JOIN data_compare_body a ON a.n=l.n JOIN data_compare_body b ON b.n=r.n
                    WHERE l.line=? AND a.representative<>b.representative
                """, (line_id,))
            db.commit()
            candidate_pairs = db.execute('SELECT count(*) FROM (SELECT a,b FROM data_compare_seed GROUP BY a,b)').fetchone()[0]
            pair_seeds = (
                (pair, ((p, q) for _, _, p, q in hits))
                for pair, hits in groupby(db.execute('SELECT a,b,p,q FROM data_compare_seed ORDER BY a,b,p,q'),
                                          key=lambda r: r[:2])
            )
            def report_common():
                for group_id, raw_line_values in db.execute('SELECT id,line_values FROM data_compare_group ORDER BY id'):
                    rows = db.execute('SELECT n,pos FROM data_compare_membership WHERE group_id=? ORDER BY n,pos',
                                      (group_id,))
                    yield _common_group(metadata, lines, roles, raw_line_values,
                                        ((n, (pos for _, pos in hits))
                                         for n, hits in groupby(rows, key=lambda r: r[0])),
                                        separate_context)

            report = _literal_report(metadata, lines, roles, exact, pair_seeds, candidate_pairs, distinct_lines,
                                     None, suppressed_lines, suppressed_occurrences, min_anchor_chars,
                                     min_block_lines, min_block_chars, max_anchor_documents, max_anchor_occurrences,
                                     separate_context, ordered=True, common_reports=report_common())
            prepared.cache_clear()
            yield report, metadata, load


def compare_candidates_on_disk(candidates, **options):
    """Compare a streaming cohort without keeping its bodies or ordinary postings in RAM."""
    with external_comparison(candidates, **options) as (report, _, _):
        return report


def known_case_validation():
    """Fixed semantic controls, with an intentional measured miss for extensive renaming."""
    base = [f'    output_{n:03d} = source_{n:03d} * factor_{n:03d} + adjustment_{n:03d}' for n in range(140)]
    cases = [
        ('full_equal', base, base, True),
        ('changed_comment', base[:70] + ['# original calculation comment'] + base[70:],
         base[:70] + ['# revised explanatory comment'] + base[70:], True),
        ('repost_added_removed_edges', ['# original title'] + base + ['# original footer'],
         ['# republished preface', '# additional context'] + base + ['# new footer'], True),
        ('few_variable_changes', base, base[:70] + [base[70].replace('source_', 'input_')] + base[71:], True),
        ('extensive_renaming', base, [line.replace('output_', 'result_').replace('source_', 'input_')
                                      .replace('factor_', 'weight_').replace('adjustment_', 'offset_') for line in base], True),
        ('template_only_independent_logic', ['# Shared library license paragraph number %02d' % n for n in range(16)] + base,
         ['# Shared library license paragraph number %02d' % n for n in range(16)] +
         [f'    independent_{n:03d} = validate_record_{n:03d}(configuration_{n:03d})' for n in range(140)], False),
        ('long_template_independent_logic', ['# Shared license/template explanatory sentence number %03d' % n for n in range(140)] + base,
         ['# Shared license/template explanatory sentence number %03d' % n for n in range(140)] +
         [f'    independent_{n:03d} = validate_record_{n:03d}(configuration_{n:03d})' for n in range(140)], False),
        ('independent', base, [f'    other_{n:03d} = parse_message_{n:03d}(network_buffer_{n:03d})' for n in range(140)], False),
    ]
    result = []
    for name, left, right, expected in cases:
        comparison = compare_candidates([Candidate('left', '\n'.join(left)), Candidate('right', '\n'.join(right))])
        actual = bool(comparison['exact_groups'] or any(p['relation'] == 'suspected_large_shared_body' for p in comparison['pairs']))
        result.append(dict(case=name, expected_near_review=expected, actual_near_review=actual,
                           shared_content_found=bool(comparison['exact_groups'] or comparison['pairs']),
                           false_positive=actual and not expected, missed=expected and not actual,
                           relations=[p['relation'] for p in comparison['pairs']] +
                           [g['relation'] for g in comparison['exact_groups']]))
    automatic = []
    within_pair = []
    for name, left, right, expected in cases:
        a, b = Candidate('left', '\n'.join(left)), Candidate('right', '\n'.join(right))
        report = compare_candidates([a, b])
        hit = bool(report['exact_groups'] or any(p['context_evidence']['large_logic_overlap'] for p in report['pairs']))
        automatic.append(dict(case=name, expected=expected, detected=hit))
        pair = compare_candidate_pair(a, b)
        within_pair.append(dict(case=name, expected=expected, detected=pair['body_relationship_evidence']))
    return dict(automatic_retrieval=evaluation_counts(automatic),
                supplied_pair_recognition=evaluation_counts(within_pair),
                cases=result, actual_hits=sum(c['actual_near_review'] for c in result),
                true_positive_hits=sum(c['actual_near_review'] and c['expected_near_review'] for c in result),
                false_positives=sum(c['false_positive'] for c in result), misses=sum(c['missed'] for c in result),
                note='Synthetic controls test literal evidence discovery; not an estimate of corpus error rate. Large templates can trigger a review false positive; extensive renaming can be missed.')


def _candidate_roles(candidate):
    # RFC prose such as "from ..." must not be discounted as code imports.
    if candidate.source.get('kind') == 'mysql_rfc':
        return ['logic_or_unclassified' if line.strip() else 'blank' for line in physical_lines(candidate.text)]
    return line_roles(candidate.text, candidate.source.get('primary_language'))


def line_roles(text, language=None):
    """Read-only lexical contexts. Unknown prose is unclassified, never discarded."""
    masked, regions, error = context_scan(text, language)
    lines, code = physical_lines(text), physical_lines(masked)
    result = []
    for n, (raw, visible) in enumerate(zip(lines, code), 1):
        value = visible.strip()
        if not raw.strip():
            role = 'blank'
        elif re.match(r'^(?:import|from|package|using)\b|^#\s*(?:include|pragma)\b', value):
            role = 'declaration_context'
        elif not value or (raw.lstrip().startswith('#') and not re.match(r'^#\s*(?:define|if|ifdef|ifndef|elif|else|endif|error)\b', raw.lstrip())):
            role = 'comment_or_header'
        elif not value.strip('{}[]();,:'):
            role = 'delimiter'
        else:
            role = 'logic_or_unclassified'
        result.append(role)
    return result


def overlap_context(left_roles, right_roles, left_ranges, right_ranges):
    def side(roles, intervals):
        matched = {n for a, b in intervals for n in range(a, b + 1)}
        logic = {n for n, role in enumerate(roles, 1) if role == 'logic_or_unclassified'}
        shared_logic = logic & matched
        return dict(total_lines=len(roles), total_matched_lines=len(matched),
                    total_logic_or_unclassified_lines=len(logic), logic_matched_lines=len(shared_logic),
                    logic_same_ranges=ranges(shared_logic),
                    context_same_ranges=ranges(matched - shared_logic),
                    logic_uncovered_ranges=ranges(logic - matched))
    left, right = side(left_roles, left_ranges), side(right_roles, right_ranges)
    large = any(v['logic_matched_lines'] >= 100 and
                v['logic_matched_lines'] * 2 >= v['total_logic_or_unclassified_lines'] for v in (left, right))
    return dict(left=left, right=right, large_logic_overlap=large,
                relation='large_literal_logic_evidence' if large else
                         'shared_context_only' if not left['logic_matched_lines'] and not right['logic_matched_lines'] else
                         'local_literal_logic_evidence',
                limitation='Lexical roles only: shared test scaffolding, APIs and prose can remain unclassified; no automatic duplicate decision')


PAIR_TOKEN = re.compile(r'"(?:\\.|[^"\\])*"|\'(?:\\.|[^\'\\])*\'|[A-Za-z_$][\w$]*|(?:0[xX][0-9a-fA-F]+|\d+(?:\.\d*)?(?:[eE][-+]?\d+)?)|==|!=|<=|>=|->|::|[^\s]')
RESERVED = set(keyword.kwlist) | set('public private protected static final class interface struct const void int long double float boolean return if else while for switch case null true false new try catch throw throws package import using include'.split())


def _python_atoms(text):
    """Index actual Python tokens by starting line, retaining source columns."""
    by_line = defaultdict(list)
    try:
        for tok in tokenize.generate_tokens(io.StringIO(text).readline):
            if tok.type == tokenize.ERRORTOKEN:
                return None
            if tok.type not in (tokenize.ENDMARKER, tokenize.NEWLINE, tokenize.NL):
                by_line[tok.start[0] - 1].append((tok.string, tok.start[1], tok.type))
    except (tokenize.TokenError, IndentationError, SyntaxError):
        return None
    return by_line


def _pair_atoms(line, index, python):
    if python is None:
        return [(t.group(), t.start(), None) for t in PAIR_TOKEN.finditer(line)]
    return python.get(index, ())


def _renameable(value, kind):
    if kind is None:
        return value.isidentifier() and value not in RESERVED
    return kind == tokenize.NAME and not (keyword.iskeyword(value) or keyword.issoftkeyword(value))


def compare_candidate_pair(left, right, candidate_basis='explicit_original_pair'):
    """Explain a supplied original pair; never generate normalized retrieval keys or similarity scores."""
    report = compare_candidates([left, right])
    left_lines, right_lines = physical_lines(left.text), physical_lines(right.text)
    left_roles, right_roles = _candidate_roles(left), _candidate_roles(right)
    literal_only = any(c.source.get('kind') == 'mysql_rfc' for c in (left, right))
    python_pair = not literal_only and left.source.get('primary_language') == right.source.get('primary_language') == 'Python'
    lp, rp = (_python_atoms(left.text), _python_atoms(right.text)) if python_pair else (None, None)
    if lp is None or rp is None:
        lp, rp = None, None
    mappings, reverse, conflicts, differences, occurrences = {}, {}, [], [], []
    changed_logic_lines, unchanged_names, equal_runs = set(), [], []
    for tag, a, b, c, d in difflib.SequenceMatcher(None, left_lines, right_lines, autojunk=False).get_opcodes():
        if tag == 'equal':
            equal_runs.append((a, b, c, d))
            continue
        if literal_only or tag != 'replace' or b - a != d - c:
            differences.append(dict(kind='unpaired_original_lines', left=[a + 1, b] if a < b else None,
                                    right=[c + 1, d] if c < d else None))
            continue
        for x, y in zip(range(a, b), range(c, d)):
            if lp is None and left_roles[x] != 'logic_or_unclassified' and right_roles[y] != 'logic_or_unclassified':
                differences.append(dict(kind='context_change', left=[x + 1, x + 1], right=[y + 1, y + 1]))
                continue
            lt, rt = _pair_atoms(left_lines[x], x, lp), _pair_atoms(right_lines[y], y, rp)
            if [t[2] for t in lt] != [t[2] for t in rt]:
                differences.append(dict(kind='changed_token_sequence', left=[x + 1, x + 1], right=[y + 1, y + 1],
                                        left_original=left_lines[x], right_original=right_lines[y]))
                continue
            for (lv, lcol, kind), (rv, rcol, _) in zip(lt, rt):
                # Changed comments are context only, including inline comments.
                if kind == tokenize.COMMENT:
                    if lv != rv:
                        differences.append(dict(kind='context_change', left=[x + 1, x + 1], right=[y + 1, y + 1]))
                    continue
                if lv == rv:
                    if _renameable(lv, kind):
                        unchanged_names.append(dict(left_original=lv, right_original=rv, left_line=x + 1, right_line=y + 1))
                    continue
                location = dict(left_line=x + 1, right_line=y + 1, left_column=lcol + 1,
                                right_column=rcol + 1, left_original=lv, right_original=rv)
                if _renameable(lv, kind) and _renameable(rv, kind):
                    if (lv in mappings and mappings[lv] != rv) or (rv in reverse and reverse[rv] != lv):
                        conflicts.append(location)
                    else:
                        mappings[lv], reverse[rv] = rv, lv
                        if 'logic_or_unclassified' in (left_roles[x], right_roles[y]):
                            changed_logic_lines.add(x + 1)
                    occurrences.append(location)
                else:
                    differences.append(dict(kind='number_string_operator_or_keyword_change', **location))
    # An equal physical line can start a changed multiline token. Check its
    # full token even without a name map; unchanged names also constrain maps.
    if lp is not None or mappings:
        for a, b, c, d in equal_runs:
            for x, y in zip(range(a, b), range(c, d)):
                if lp is None and left_roles[x] != 'logic_or_unclassified' and right_roles[y] != 'logic_or_unclassified':
                    continue
                lt, rt = _pair_atoms(left_lines[x], x, lp), _pair_atoms(right_lines[y], y, rp)
                if lp is not None and [(v, k) for v, _, k in lt] != [(v, k) for v, _, k in rt]:
                    differences.append(dict(kind='changed_token_sequence',
                                            left=[x + 1, x + 1 + max((v.count('\n') for v, _, _ in lt), default=0)],
                                            right=[y + 1, y + 1 + max((v.count('\n') for v, _, _ in rt), default=0)]))
                    continue
                if not mappings:
                    continue
                for word, _, kind in lt:
                    if _renameable(word, kind) and (mappings.get(word, word) != word or reverse.get(word, word) != word):
                        conflicts.append(dict(left_original=word, right_original=word,
                                              left_line=x + 1, right_line=y + 1,
                                              kind='unchanged_name_conflicts_with_mapping'))
    for location in unchanged_names:
        word = location['left_original']
        if word in mappings and mappings[word] != word or word in reverse and reverse[word] != word:
            conflicts.append(dict(location, kind='unchanged_name_conflicts_with_mapping'))
    renamed = bool((not python_pair or lp is not None) and occurrences and not conflicts and not any(d['kind'] != 'context_change' for d in differences) and len(changed_logic_lines) >= 100)
    literal = bool(report['exact_groups'] or any(p['context_evidence']['large_logic_overlap'] for p in report['pairs']))
    return dict(left=left.ref, right=right.ref, candidate_basis=candidate_basis,
                identifier_correspondences=[dict(left_original=k, right_original=v) for k, v in mappings.items()],
                identifier_occurrences=occurrences, mapping_conflicts=conflicts,
                key_differences=differences, consistent_rename_evidence=renamed,
                lexical_mode=('literal_text' if literal_only else 'python_whole_file' if lp is not None else
                              'python_unresolved' if python_pair else 'line_lexical'),
                body_relationship_evidence=literal or renamed, literal_evidence=report,
                action='manual_context_review_required_not_auto_reject',
                limitations=['Only explicitly supplied pairs are aligned; this does not improve automatic rename retrieval',
                             'Equal-length replacement runs align by line position; reordered or wrapped code remains unresolved',
                             'Lexical identifier correspondence is not semantic equivalence: API and binding name changes may alter behavior; non-name differences stay explicit'])


def evaluation_counts(cases, *, scope='Eight synthetic development pairs only; not corpus performance or procurement acceptance'):
    tp = sum(c['detected'] and c['expected'] for c in cases)
    fp = sum(c['detected'] and not c['expected'] for c in cases)
    fn = sum(not c['detected'] and c['expected'] for c in cases)
    tn = sum(not c['detected'] and not c['expected'] for c in cases)
    return dict(cases=cases, true_positives=tp, false_positives=fp, false_negatives=fn, true_negatives=tn,
                precision=tp / (tp + fp) if tp + fp else None,
                recall=tp / (tp + fn) if tp + fn else None,
                scope=scope)


SOURCE_LINK_KINDS = frozenset({'upstream_repository', 'release_build_mapping', 'dependency_mapping', 'project_family'})


def retrieve_source_pairs(candidates, *, max_bucket=12, max_pairs=200, load=None, source_links=()):
    """Use intact repository paths or evidenced upstream+path tails to propose pairs.

    Bounded discovery only; path agreement is not near-duplicate evidence.
    Report references and positions, never repository names or source snippets.
    """
    if max_bucket < 2 or max_pairs < 1:
        raise ValueError('Require max_bucket >= 2 and max_pairs >= 1')
    buckets = defaultdict(list)
    by_ref = {} if source_links else None
    for item in candidates:
        if by_ref is not None:
            by_ref[item.ref] = item
        path = item.native_path
        if not isinstance(path, str):
            continue
        parts = tuple(path.split('/'))
        if len(parts) < 3 or any(part in ('', '.', '..') for part in parts):
            continue
        bucket = buckets[('same_original_path', parts)]
        if len(bucket) <= max_bucket:
            bucket.append(item)
        upstream = item.verified_upstream
        if isinstance(upstream, str) and upstream:
            bucket = buckets[('same_verified_upstream_path_tail', (upstream, *parts[-3:]))]
            if len(bucket) <= max_bucket:
                bucket.append(item)
    proposed = {}
    supplied_unavailable = supplied_over_budget = 0
    for left, right, basis in source_links:
        if basis not in SOURCE_LINK_KINDS or left == right:
            raise ValueError('Unknown source-link basis or identical references')
        key = tuple(sorted((left, right)))
        if any(ref not in by_ref for ref in key):
            supplied_unavailable += 1
            continue
        if key not in proposed and len(proposed) >= max_pairs:
            supplied_over_budget += 1
            continue
        pair = proposed.setdefault(key, (by_ref[key[0]], by_ref[key[1]], set()))
        pair[2].add('supplied_' + basis)
    oversized = 0
    for (reason, _), members in sorted(buckets.items()):
        if len(members) > max_bucket:
            oversized += 1
            continue
        for left, right in combinations(sorted(members, key=lambda x: x.ref), 2):
            if left.ref == right.ref:
                continue
            key = (left.ref, right.ref)
            if key not in proposed and len(proposed) >= max_pairs:
                continue
            pair = proposed.setdefault(key, (left, right, set()))
            pair[2].add(reason)
    results = []
    for left, right, reasons in proposed.values():
        pair = compare_candidate_pair(load(left.ref) if load else left, load(right.ref) if load else right,
                                      '+'.join(sorted(reasons)))
        results.append(dict(
            left=left.ref, right=right.ref, reasons=sorted(reasons),
            literal_body_evidence=bool(pair['literal_evidence']['exact_groups'] or
                any(p['context_evidence']['large_logic_overlap'] for p in pair['literal_evidence']['pairs'])),
            consistent_rename_evidence=pair['consistent_rename_evidence'],
            mapping_conflicts=len(pair['mapping_conflicts']),
            differing_regions=[dict(kind=d['kind'], left=d.get('left', d.get('left_line')),
                                    right=d.get('right', d.get('right_line'))) for d in pair['key_differences']],
            action='review_only' if pair['body_relationship_evidence'] else 'path_only_no_body_evidence',
        ))
    return dict(pairs=results, assessed_pairs=len(results), oversized_buckets=oversized,
                supplied_links_unavailable=supplied_unavailable, supplied_links_over_budget=supplied_over_budget,
                pair_budget_reached=len(results) == max_pairs,
                mapped_review_suggestions=sum(r['consistent_rename_evidence'] for r in results),
                limitation='Path and explicitly supplied source candidates only; undocumented unrelated paths and over-budget groups are not covered. A supplied relationship is a nomination, not proof of provenance or duplication.')
