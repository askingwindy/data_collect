"""Read human sampling evidence. Only decoded, in-batch texts supply denominators."""
from collections import Counter
import csv
import json
from pathlib import Path
import re

FIELDS = ('batch', 'id', 'method', 'reviewer', 'basis', 'generated_chars', 'news_log_chars',
          'prompt_chars', 'prompt_license', 'result', 'remediation', 'recheck')
COUNTS = ('generated_chars', 'news_log_chars', 'prompt_chars')
METHODS = {'random': '随机抽检', 'targeted': '风险定向抽检'}


def _validate(row, batch):
    if set(row) != set(FIELDS) or any(not isinstance(v, str) for v in row.values()):
        raise ValueError('incomplete_fields')
    if row['batch'] != batch or not re.fullmatch('[0-9a-f]{64}', row['id']):
        raise ValueError('invalid_batch_or_hash')
    if row['method'] not in METHODS or not row['reviewer'].strip() or not row['basis'].strip():
        raise ValueError('missing_sampling_basis')
    if not all(re.fullmatch('[0-9]{1,18}', row[k]) for k in COUNTS):
        raise ValueError('invalid_character_counts')
    if int(row['prompt_chars']) and not row['prompt_license'].strip():
        raise ValueError('missing_prompt_license')
    if row['result'] == 'issue':
        if row['recheck'] not in ('passed', 'pending', 'failed') or (
                row['recheck'] == 'passed' and not row['remediation'].strip()):
            raise ValueError('missing_recheck_evidence')
    elif row['result'] != 'pass' or row['recheck'] or row['remediation']:
        raise ValueError('invalid_result')


class Sampling:
    def __init__(self, batch, rows):
        self.batch = batch
        self.pending, self.accepted, self.errors = {}, {}, {}
        for number, row in rows:
            try:
                _validate(row, batch)
                key = row['id'], row['method']
                self.pending.setdefault(key, []).append((number, row))
            except ValueError as exc:
                self.errors[number] = str(exc)

    @classmethod
    def read(cls, batch, path):
        with Path(path).open(encoding='utf-8-sig', newline='') as stream:
            reader = csv.DictReader(stream)
            if not reader.fieldnames or sorted(reader.fieldnames) != sorted(FIELDS):
                raise ValueError('Expected sampling CSV columns: ' + ','.join(FIELDS))
            return cls(batch['name'], enumerate(reader, 2))

    @classmethod
    def from_ledger(cls, store, batch):
        raw = batch.get('sampling_records') if isinstance(batch, dict) else None
        records = json.loads(raw) if isinstance(raw, (str, bytes, bytearray)) and raw else (raw or [])
        if not isinstance(records, list):
            raise ValueError('Batch sampling records must be a JSON list')
        audit = cls(batch['name'] if isinstance(batch, dict) else batch, enumerate(records, 2))
        return audit

    def bind(self, obj, item):
        for method in METHODS:
            pair = obj['id'], method
            for number, row in self.pending.pop(pair, ()):
                length = len(obj['text'])
                if pair in self.accepted:
                    self.errors[number] = 'duplicate_sample'
                elif max(int(row[k]) for k in COUNTS) > length:
                    self.errors[number] = 'count_exceeds_body'
                else:
                    self.accepted[pair] = (item, row, length, obj['meta']['assembly']['method'])

    def summary(self):
        self.errors.update({n: 'not_in_batch' for entries in self.pending.values() for n, _ in entries})
        result = {}
        for method in METHODS:
            totals = Counter()
            strata = Counter()
            for (_, mode), (_, row, length, line) in self.accepted.items():
                if method != mode:
                    continue
                strata[line] += 1
                totals['rows'] += 1
                totals['characters'] += length
                totals.update({k: int(row[k]) for k in COUNTS})
                totals['issues'] += row['result'] == 'issue'
                totals['prompt_items'] += int(row['prompt_chars']) > 0
                if row['recheck']:
                    totals[row['recheck']] += 1
            result[method] = {k: totals[k] for k in ('rows', 'characters', 'issues', 'prompt_items', 'passed',
                                                      'pending', 'failed', *COUNTS)}
            result[method]['strata'] = dict(strata)
        return result

    def save(self, store, *, summary=None):
        """Persist the validated records on the batch row (the old per-row review ledger is gone)."""
        name = self.batch if isinstance(self.batch, str) else self.batch.get('name')
        rows = [row for _, row, _, _ in self.accepted.values()]
        store.conn.begin()
        try:
            store.execute("UPDATE output_delivery_batch SET sampling_records=%s,sampling_summary=%s "
                          "WHERE name=%s AND status='writing' AND sampling_summary IS NULL",
                          (json.dumps(rows, ensure_ascii=False), json.dumps(summary) if summary else None,
                           name.encode()))
            store.conn.commit()
        except BaseException:
            store.conn.rollback()
            raise


def report(summary):
    text = ['## 人工抽检\n', '按提交的抽检记录汇总，定向复核不外推全批。分母为各组实读正文 Unicode 字符数。\n']
    for method, label in METHODS.items():
        s = summary[method]
        n = s['characters']
        if not n:
            text.append(f'\n{label} 0 条，未提供可核实记录。\n')
            continue
        text.append(f'\n{label} {s["rows"]} 条（整仓 {s["strata"].get("repo-level",0)}，'
                    f'PR {s["strata"].get("pull-request",0)}），问题 {s["issues"]} 条，整改复查通过 {s["passed"]}，'
                    f'待查 {s["pending"]}，复查未通过 {s["failed"]}。\n')
        for field, title in zip(COUNTS, ('生成物及发行包残留', '无关新闻及日志', '成品提示词集')):
            text.append(f'- {title} {s[field]}/{n} 字符（{s[field]/n:.4%}）\n')
        text.append(f'- 含成品提示词集 {s["prompt_items"]} 条，相关许可依据留在抽检账。\n')
        if s['generated_chars'] * 100 > n * 2:
            text.append('生成物残留超过 2%，需要讨论加强清理。\n')
        if s['news_log_chars'] * 100 > n:
            text.append('新闻日志超过暂按字符计算的 1% 监测目标。\n')
    return ''.join(text)
