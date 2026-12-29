"""Complete finished-record checks beside the untouched customer scripts, without MySQL."""
import argparse
import json
import os
from pathlib import Path
import runpy
import sys

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datacollect import reference, pr_checks, repo_checks
from datacollect.sample import decode
from datacollect.text import CounterTokens


def audit(folder, pack, tokenizer, report):
    # A fresh process prevents the supplied pack's top-level pipeline namespace
    # from interfering with DataCollect's private reference module namespace.
    if Path(report).resolve().parent == Path(folder).resolve():
        raise ValueError('Keep audit evidence outside the JSONL input directory')
    pack = Path(pack).resolve()
    os.environ['DATACOLLECT_REFERENCE_PACK'] = str(pack)
    os.environ['QWEN_TOKENIZER'] = str(tokenizer)
    sys.path.insert(0, str(pack))
    original = runpy.run_path(str(pack / 'lt_qc.py'))
    verifier = runpy.run_path(str(pack / 'lt_verify.py'))
    gate, counter = reference.checks(), CounterTokens(tokenizer)
    n = blocked = observed_records = 0
    with Path(report).open('x', encoding='utf-8') as output:
        for path in sorted(Path(folder).glob('*.jsonl')):
            with path.open(encoding='utf-8') as stream:
                for line_no, line in enumerate(stream, 1):
                    record = decode(line)
                    checks = original['check_one'](record, counter, exact=True)
                    uncounted_checks = original['check_one'](record, counter, exact=False)
                    rules = repo_checks if (record['meta'].get('assembly') or {}).get('method') == 'repo-level' else pr_checks
                    findings = rules.reservation_issues(gate, record)
                    failures = []
                    observations = []
                    workflow_spans = reference.finished_workflow_spans(record)
                    exact_passed = all(ok for name, ok, _ in checks
                                       if name == '≥32K token' or name.startswith('token_count 实算一致'))
                    for name, ok, detail in checks + uncounted_checks:
                        if ok:
                            continue
                        # Full corrected checks run even when the original
                        # short-circuits at a density or placeholder observation.
                        explained = (((name == '信息密度（低熵）' or name.startswith('单块占比/碎片化'))
                                      and rules.diagnostic_issue(detail))
                                     or (name == '语言/格式可归档' and detail == record['meta']['primary_language']
                                         and rules.post_issue(gate, record) is None)
                                     or (name == '残留噪声' and any(
                                         f['reason_code'] == 'reference_image_placeholder_heavy'
                                         and not f['blocking'] for f in findings)
                                         and not rules.noise_issues(gate, record['text'], record['meta']))
                                     or (name == '内容判据' and rules.explained_issue(
                                         gate, record['text'], detail, workflow_spans=workflow_spans,
                                         language=record['meta'].get('primary_language')))
                                     or (name.startswith('token_count 落在实测非空白字节/token 区间')
                                         and exact_passed))
                        target = observations if explained else failures
                        finding = dict(name=name, detail=detail)
                        if finding not in target:
                            target.append(finding)
                    # lt_verify deliberately omits lang and scans the entire
                    # body. Reproduce that input too, without relying on its
                    # sample or first matching content rule. These original
                    # verifier results are diagnostics, not procurement gates.
                    meta = record['meta']
                    assembly = meta.get('assembly') or {}
                    kind = {'module-level': 'module', 'repo-level': 'repo', 'pull-request': 'repo'}.get(
                        assembly.get('method'), 'single')
                    verify_reason = gate.Q.record_reject(record['text'], kind,
                        n_files=len(assembly.get('parts') or []) or 1)
                    if verify_reason:
                        observations.append(dict(name='lt_verify content input', detail=verify_reason,
                            reference_only=True, explained=rules.explained_issue(
                                gate, record['text'], verify_reason, workflow_spans=workflow_spans,
                                language=meta.get('primary_language'))))
                    # Reproduce every original hard reverse-mask occurrence,
                    # including its location. Only the known mailto collision
                    # has an independently checkable explanation here. Finished
                    # file verification independently enforces real source damage.
                    reverse_hits = []
                    for name, pattern, context_only in verifier['_OVERMASK']:
                        if context_only:
                            continue  # The original reports these as observations.
                        for match in pattern.finditer(record['text']):
                            mailto = (name == '18位数字被掩' and
                                      record['text'][max(0, match.start() - 7):match.start()].lower() == 'mailto:')
                            hit = dict(name=name, start=match.start(), end=match.end(),
                                       match=match[0], explained=mailto)
                            reverse_hits.append(hit)
                            observations.append(dict(
                                name='lt_verify reverse mask', detail=name, reference_only=True,
                                start=match.start(), end=match.end()))
                    failures.extend(f for f in findings if f.get('blocking', True))
                    n += 1
                    blocked += bool(failures)
                    observed_records += bool(observations)
                    output.write(json.dumps(dict(file=path.name, line=line_no, id=record['id'],
                        original_checks=checks, original_unrecounted_checks=uncounted_checks,
                        findings=findings, original_overmask=reverse_hits,
                        observations=observations, failures=failures), ensure_ascii=False) + '\n')
                    output.flush()
                    print(f'checked {n}: {record["id"][:12]} blocked={bool(failures)}', file=sys.stderr, flush=True)
    print(json.dumps(dict(records=n, blocked_records=blocked, observation_records=observed_records,
                         exact_recount_records=n, content_scan='all finished rows; all corrected content checks'),
                     ensure_ascii=False))
    return 1 if blocked or not n else 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--dir', required=True, type=Path)
    parser.add_argument('--pack', required=True, type=Path)
    parser.add_argument('--tokenizer', required=True, type=Path)
    parser.add_argument('--report', required=True, type=Path)
    args = parser.parse_args()
    return audit(args.dir, args.pack, args.tokenizer, args.report)


if __name__ == '__main__':
    raise SystemExit(main())
