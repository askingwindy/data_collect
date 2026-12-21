"""Small local fixtures for the offline reviewer worksheet."""
from contextlib import redirect_stderr, redirect_stdout
import csv
from hashlib import sha256
import io
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from datacollect.assembly import build
from datacollect.objects import text_key
from scripts import review_packet as packet
from tests.assembly_fixtures import material, row_for


class ReviewPacketTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        data = material()
        data['licenses'] = [dict(path='LICENSE', text='fixture')]
        raw = json.dumps(data).encode()
        new, _ = build(row_for(data), raw)
        old = new.replace('print(1)', 'print(2)')
        digest = sha256(old.encode())
        target = self.root / text_key(digest.digest())
        target.parent.mkdir(parents=True)
        target.write_text(old)
        (self.root / 'new').write_text(new)
        (self.root / 'raw').write_bytes(raw)
        (self.root / 'rights').write_text('fixture')
        row = dict(仓库='demo/cache', 原生键='repo', 分层='1', 定向样本='1', 待核内容='核许可',
                   独立扫描线索与行号='{"key":[2]}', 字符串标记='0', 署名清单='0', 讨论区未匹配片段='0',
                   原机审信号='example', 原Token='32000', 现Token='32000', 当前许可='MIT', 许可路径='LICENSE',
                   脱敏事件按位置='{}', 原件='raw', 许可原件='rights', 待核正文='new')
        detail = dict(project='demo/cache', native_key='repo', outcome='body_changed', unresolved_reviews=[21],
                      ledger_digest=digest.hexdigest(), replay_digest=sha256(new.encode()).hexdigest(),
                      ledger_tokens=32000, replay_tokens=32000, review=dict(screen='would_select'))
        sample = dict(priority=1, random_items=[1, 2], random_population=2, random_in_priority=1, random_seed=0)
        report = dict(manifest=str(self.root / 'input.csv'), summary=dict(sampling=sample),
                      items=[dict(detail, item_id=i) for i in (1, 2)])
        (self.root / '原账衔接核对.json').write_text(json.dumps(report))
        focus = [dict(row, 原账编号=1)]
        draw = [dict(row, 原账编号=i, 随机抽检序号=i, 同时入选重点=int(i == 1),
                     原件='raw' if i == 1 else 'missing') for i in (1, 2)]
        for name, rows in (('重点抽检.csv', focus), ('随机抽检.csv', draw)):
            with (self.root / name).open('w', newline='') as stream:
                writer = csv.DictWriter(stream, rows[0])
                writer.writeheader()
                writer.writerows(rows)
        self.counter = self.enterContext(patch.object(packet, 'CounterTokens')).return_value
        self.counter.count.return_value = 32000

    def test_distinct_membership_local_failure_and_blank_human_fields(self):
        args = ['--audit-dir', str(self.root), '--ledger-root', str(self.root),
                '--output-dir', str(self.root / 'out')]
        with redirect_stdout(io.StringIO()):
            self.assertEqual(packet.main(args), 1)
        report = json.loads((self.root / 'out/复核统计.json').read_bytes())
        self.assertEqual((report['重点'], report['随机'], report['不重复对象']), (1, 2, 2))
        self.assertEqual(report['重合原账编号'], [1])
        self.assertEqual(report['核对失败编号'], [2])
        rows = packet.read_rows(self.root / 'out/人工复核.csv')
        self.assertIn('旧', rows[1]['新旧差异行'])
        self.assertIn('行2', rows[1]['独立扫描位置'])
        self.assertTrue(all(r[key] == '' for r in rows.values() for key in ('人工复核人', '人工结论', '依据')))
        with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            packet.main(args)

    def test_replaced_text_is_flagged_even_if_token_count_matches(self):
        (self.root / 'new').write_text('changed')
        rows, status = packet.prepare(self.root, self.root, self.counter)
        self.assertEqual(status['核对失败编号'], [1, 2])
        self.assertIn('摘要不符', rows[0]['一致性核对'])
