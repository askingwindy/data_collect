import csv
import hashlib
import json
import os
from pathlib import Path
import tempfile
import unittest

from datacollect.verify_package import META_ORDER, author_attribution_findings, main, verify_directory

_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_QWEN_TOK = os.path.join(_REPO_ROOT, "work", "models", "qwen2.5.json")


def _make_repo_record(
    project="org/demo",
    commit="a" * 40,
    lang="Python",
    domain="General Library",
    typ="开源项目源码长文件",
    token_count=32500,
    body_extra="def f():\n    return 1\n" * 6000,
    omitted_parts=None,
    description="仓库级源码序列",
    author=None,
    public_date="2025-01-01",
    vuln_related=False,
):
    path = "src/main.py"
    text = f"# 仓库: {project}\n\n## 文件: {path}\n\n```python\n{body_extra}\n```\n"
    sha = hashlib.sha256(text.encode("utf-8")).hexdigest()
    asm = {
        "method": "repo-level",
        "description": description,
        "order": "depth-first",
        "files_included": 1,
        "parts": [
            {
                "role": "file",
                "path": path,
                "url": f"https://github.com/{project}/blob/{commit}/{path}",
            }
        ],
        "coverage": 1.0 if not omitted_parts else 0.8,
        "coverage_text": 1.0,
        "asset_bytes": 0,
        "omitted_total": len(omitted_parts) if omitted_parts else 0,
        "omitted_counts": {"size": len(omitted_parts)} if omitted_parts else {},
    }
    if omitted_parts:
        asm["omitted_parts"] = list(omitted_parts)
    meta = {
        "source": f"GitHub: {project} ({commit[:12]}) 仓库级序列",
        "domain": domain,
        "primary_language": lang,
        "token_count": token_count,
        "type": typ,
        "public_date": public_date,
        "url": f"https://github.com/{project}/tree/{commit}",
        "author": author if author is not None else f"{project.split('/')[0]} Contributors",
        "vuln_related": vuln_related,
        "is_truncated": bool(omitted_parts),
        "cleaning_status": {
            "deduplicated": True,
            "denoised": True,
            "format_normalized": True,
        },
        "assembly": asm,
    }
    return {"id": sha, "text": text, "meta": {k: meta[k] for k in META_ORDER}}


def _make_pr_record(
    project="org/pr-demo",
    number=12,
    lang="Rust",
    domain="Developer Tooling",
    token_count=33000,
    body_extra="fn main() { println!(\"hi\"); }\n" * 4500,
    with_patch=True,
):
    commit = "b" * 40
    blob = "c" * 40
    text = f"# PR: {project}#{number} — Fix bug\n\n{body_extra}\n"
    sha = hashlib.sha256(text.encode("utf-8")).hexdigest()
    parts = [
        {"role": "pr-body", "path": f"pull/{number}", "url": f"https://github.com/{project}/pull/{number}"},
        {"role": "discussion", "path": f"pull/{number}/comments", "n": 1},
        {"role": "commit", "path": commit, "desc": "fix"},
    ]
    if with_patch:
        parts.append({"role": "patch", "path": commit, "n": 1})
    parts.append({"role": "post-file", "path": "src/lib.rs", "blob": blob})
    asm = {
        "method": "pull-request",
        "description": "PR 迭代过程记录",
        "merged_date": "2025-02-01",
        "parts": parts,
    }
    if with_patch:
        asm["change_kinds"] = {"substantive": 1}
    meta = {
        "source": f"GitHub PR: {project}#{number}",
        "domain": domain,
        "primary_language": lang,
        "token_count": token_count,
        "type": "开源项目完整迭代记录",
        "public_date": "2025-01-15",
        "url": f"https://github.com/{project}/pull/{number}",
        "author": "ANON_USER_1",
        "vuln_related": None,
        "is_truncated": False,
        "cleaning_status": {
            "deduplicated": True,
            "denoised": True,
            "format_normalized": True,
        },
        "assembly": asm,
    }
    return {"id": sha, "text": text, "meta": {k: meta[k] for k in META_ORDER}}


def _write_customer_package(root: str, records: list[dict], *, batch_tag: str = "b000001", with_manifest: bool = True) -> str:
    pkg_dir = os.path.join(root, batch_tag, "03_native_code_longtext") if batch_tag else os.path.join(root, "03_native_code_longtext")
    os.makedirs(pkg_dir, exist_ok=True)
    jsonl_name = "原生代码长文_00001.jsonl"
    jsonl_path = os.path.join(pkg_dir, jsonl_name)
    with open(jsonl_path, "w", encoding="utf-8") as fh:
        for r in records:
            fh.write(json.dumps(r, ensure_ascii=False) + "\n")

    suf = f"_{batch_tag}" if batch_tag else ""
    meta_name = f"metadata{suf}.csv"
    qc_name = f"qc_report{suf}.md"
    readme_name = f"README{suf}.md"
    man_name = f"manifest{suf}.csv"
    sha_name = f"SHA256SUMS{suf}"

    tok_sum = sum(r["meta"]["token_count"] for r in records)
    tok_min = min(r["meta"]["token_count"] for r in records)
    tok_max = max(r["meta"]["token_count"] for r in records)
    jbytes = os.path.getsize(jsonl_path)

    with open(os.path.join(pkg_dir, meta_name), "w", encoding="utf-8", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["指标", "值"])
        w.writerow(["总样本条数", str(len(records))])
        w.writerow(["总磁盘存储空间(字节)", str(jbytes)])
        w.writerow(["总磁盘存储空间", f"{jbytes / (1024*1024):.2f} MiB"])
        w.writerow(["每条数据平均Token数", f"{tok_sum / len(records):.2f}"])
        w.writerow(["总Tokens量", f"{tok_sum:,}"])
        w.writerow(["单条Token区间", f"{tok_min:,} – {tok_max:,}"])
        w.writerow(["全局文本重复率(精确层 sha256)", "0.0000%"])
        w.writerow(["隐私匿名化处理策略", "统一脱敏"])
        langs = {}
        doms = {}
        for r in records:
            langs[r["meta"]["primary_language"]] = langs.get(r["meta"]["primary_language"], 0) + 1
            doms[r["meta"]["domain"]] = doms.get(r["meta"]["domain"], 0) + 1
        for k, v in sorted(langs.items()):
            w.writerow([f"语言/格式[{k}] 条数/占比", f"{v} / {100.0 * v / len(records):.1f}%"])
        w.writerow(["数据源渠道[GitHub] 条数/占比", f"{len(records)} / 100.0%"])
        for k, v in sorted(doms.items()):
            w.writerow([f"技术领域[{k}] 条数", str(v)])

    with open(os.path.join(pkg_dir, qc_name), "w", encoding="utf-8") as fh:
        fh.write("# QC Report\n\nAll checked.\n")

    listed = [jsonl_name, meta_name, qc_name, readme_name]
    if with_manifest:
        listed.extend([man_name, sha_name])
    with open(os.path.join(pkg_dir, readme_name), "w", encoding="utf-8") as fh:
        fh.write("# 原生代码长文\n\n## 来源\nGitHub\n\n## 加工过程\n清洗与脱敏。\n\n## 文件清单\n")
        for fn in listed:
            fh.write(f"- `{fn}`\n")

    if with_manifest:
        man_rows = []
        sha_lines = []
        for fn in [readme_name, meta_name, qc_name, jsonl_name]:
            p = os.path.join(pkg_dir, fn)
            with open(p, "rb") as fh:
                data = fh.read()
            digest = hashlib.sha256(data).hexdigest()
            man_rows.append((fn, len(data), digest))
            sha_lines.append(f"{digest}  {fn}\n")
        with open(os.path.join(pkg_dir, man_name), "w", encoding="utf-8", newline="") as fh:
            w = csv.writer(fh)
            w.writerow(["relative_path", "size_bytes", "sha256"])
            w.writerows(man_rows)
        with open(os.path.join(pkg_dir, sha_name), "w", encoding="utf-8") as fh:
            fh.writelines(sha_lines)

    return pkg_dir


def _write_internal_package(root: str, records: list[dict]) -> str:
    pkg_dir = os.path.join(root, "internal-batch")
    os.makedirs(pkg_dir, exist_ok=True)
    part_path = os.path.join(pkg_dir, "part-000001.jsonl")
    with open(part_path, "w", encoding="utf-8") as fh:
        for r in records:
            fh.write(json.dumps(r, ensure_ascii=False) + "\n")

    n = len(records)
    jbytes = os.path.getsize(part_path)
    tok_sum = sum(r["meta"]["token_count"] for r in records)
    tok_min = min(r["meta"]["token_count"] for r in records)
    mean_tok = tok_sum / n

    with open(os.path.join(pkg_dir, "metadata.csv"), "w", encoding="utf-8", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["dimension", "category", "metric", "value", "unit", "note"])
        w.writerow(["overall", "simulation", "rows", str(n), "items", "note"])
        w.writerow(["overall", "simulation", "parts", "1", "items", "note"])
        w.writerow(["overall", "simulation", "file_bytes", str(jbytes), "bytes", "note"])
        w.writerow(["overall", "simulation", "total_tokens", str(tok_sum), "tokens", "note"])
        w.writerow(["overall", "simulation", "mean_tokens", str(mean_tok), "tokens", "note"])
        w.writerow(["overall", "simulation", "min_tokens", str(tok_min), "tokens", "note"])
        w.writerow(["duplicate", "simulation", "exact_duplicate_excess", "0", "items", "note"])
        w.writerow(["duplicate", "simulation", "exact_duplicate_rate", "0", "ratio", "note"])

        dims = {"language": {}, "domain": {}, "source": {}, "project": {}, "line": {}, "type": {}, "is_truncated": {}}
        for r in records:
            m = r["meta"]
            dims["language"][m["primary_language"]] = dims["language"].get(m["primary_language"], 0) + 1
            dims["domain"][m["domain"]] = dims["domain"].get(m["domain"], 0) + 1
            dims["source"]["GitHub"] = dims["source"].get("GitHub", 0) + 1
            proj = m["url"].split("github.com/")[1].split("/")[0] + "/" + m["url"].split("github.com/")[1].split("/")[1]
            dims["project"][proj] = dims["project"].get(proj, 0) + 1
            dims["line"][m["assembly"]["method"]] = dims["line"].get(m["assembly"]["method"], 0) + 1
            dims["type"][m["type"]] = dims["type"].get(m["type"], 0) + 1
            dims["is_truncated"][str(m["is_truncated"])] = dims["is_truncated"].get(str(m["is_truncated"]), 0) + 1
        for dim, counts in dims.items():
            for cat, cnt in sorted(counts.items()):
                w.writerow([dim, cat, "count", str(cnt), "items", "note"])

    with open(os.path.join(pkg_dir, "README.md"), "w", encoding="utf-8") as fh:
        fh.write("# 内部核验包\n\n来源为 GitHub，经过清洗和脱敏。\n")
    with open(os.path.join(pkg_dir, "质检抽检报告.md"), "w", encoding="utf-8") as fh:
        fh.write(f"# 分片内部质检记录\n\n逐行实读 {n} 条。\n\n## 批次监测（文档二 §8，观察项）\n\n| 编号 |\n|---|\n")
        for r in records:
            fh.write(f"| {r['id']} |\n")
    return pkg_dir


class TestVerifyPackage(unittest.TestCase):
    def _balanced_records(self):
        return [
            _make_repo_record(project="org/r1", lang="Python"),
            _make_repo_record(project="org/r2", lang="Go"),
            _make_pr_record(project="org/p1", number=1, lang="Rust"),
            _make_pr_record(project="org/p2", number=2, lang="TypeScript"),
        ]

    def _attribution_record(self, path, language, body):
        record = _make_repo_record(body_extra=body)
        record['text'] = record['text'].replace('src/main.py', path).replace('```python', '```' + language)
        record['meta']['assembly']['parts'][0]['path'] = path
        record['meta']['assembly']['parts'][0]['url'] = 'https://github.com/org/demo/blob/' + 'a' * 40 + '/' + path
        record['id'] = hashlib.sha256(record['text'].encode()).hexdigest()
        return record

    def test_independent_attribution_scan_finds_manifest_manpage_and_markdown_names(self):
        for path, language, body in [
            ('PACKAGE.JSON', 'JsOn', '{"name":"demo", "author":"Jane Doe", "contributors":["John Smith"]}'),
            ('Cargo.toml', 'tOmL', '[package]\nname="demo"\nauthors=["J. Doe <ANON_EMAIL_1>"]\n'),
            ('doc/tool.1', 'TEXT', '.SH AUTHOR\nWritten by Jane Doe <ANON_EMAIL_1>\n.SH COPYRIGHT\nCopyright 2026 Jane Doe\n'),
            ('History.MD', 'MarkDown', 'Written by Jane Doe <ANON_EMAIL_1>\n'),
        ]:
            with self.subTest(path=path), tempfile.TemporaryDirectory() as tmp:
                record = self._attribution_record(path, language, body)
                self.assertTrue(author_attribution_findings(record))
                package = _write_customer_package(tmp, [record], with_manifest=False)
                gates, summary = verify_directory(package, recount_sample=0, max_lang_share=1)
                self.assertEqual(summary['attribution_records'], 1)
                self.assertIn('非版权署名匿名化（清单及文档署名语境）', [r[1] for r in gates.failed])

    def test_independent_attribution_scan_preserves_copyright_organizations_and_source_literals(self):
        for path, language, body in [
            ('package.json', 'JSON', '{"name":"demo", "author":"Example Foundation", "contributors":["Example Team"]}'),
            ('CARGO.TOML', 'TOML', '[package]\nname="demo"\nauthors=["Example Foundation"]\n'),
            ('doc/tool.1', 'Text', '.SH COPYRIGHT\nCopyright 2026 Jane Doe\n'),
            ('README.md', 'Markdown', 'Author: Example Foundation\nCopyright 2026 Jane Doe\n'),
            ('src/main.py', 'Python', 'value = "Author: Jane Doe"\n'),
            ('test/fixture.json', 'JSON', '{"name":"fixture", "author":"Jane Doe"}'),
            ('History.md', 'Markdown', 'Author: ANON_USER_1\n'),
        ]:
            with self.subTest(path=path):
                record = self._attribution_record(path, language, body)
                self.assertEqual(author_attribution_findings(record), [])

    def test_repo_exceeds_pr_byte_limit_without_exempting_pr_or_bad_assembly(self):
        for maker, is_repo in ((_make_repo_record, True), (_make_pr_record, False)):
            with self.subTest(repo=is_repo), tempfile.TemporaryDirectory() as tmp:
                rec = maker()
                pkg = _write_customer_package(tmp, [rec])
                gate, _ = verify_directory(pkg, recount_sample=0, max_lang_share=1.0, max_bytes=1)
                byte_failures = [failure for failure in gate.failed if 'PR 单条正文' in failure[1]]
                self.assertEqual(bool(byte_failures), not is_repo)
        with tempfile.TemporaryDirectory() as tmp:
            rec = _make_repo_record()
            rec['meta']['assembly']['files_included'] = 2
            pkg = _write_customer_package(tmp, [rec])
            gate, _ = verify_directory(pkg, recount_sample=0, max_lang_share=1.0, max_bytes=1)
            self.assertTrue(any('assembly' in failure[1] for failure in gate.failed))

    def test_customer_format_pass(self):
        with tempfile.TemporaryDirectory() as tmp:
            pkg = _write_customer_package(tmp, self._balanced_records())
            g, summary = verify_directory(pkg, recount_sample=0)
            self.assertEqual(g.failed, [], msg=g.failed)
            self.assertEqual(summary["format"], "customer")
            self.assertEqual(summary["records"], 4)

    def test_internal_format_pass(self):
        with tempfile.TemporaryDirectory() as tmp:
            pkg = _write_internal_package(tmp, self._balanced_records())
            g, summary = verify_directory(pkg, recount_sample=0)
            self.assertEqual(g.failed, [], msg=g.failed)
            self.assertEqual(summary["format"], "internal")
            self.assertEqual(summary["records"], 4)

    def test_manifest_and_sha256sums_tamper_detection(self):
        with tempfile.TemporaryDirectory() as tmp:
            pkg = _write_customer_package(tmp, self._balanced_records())
            with open(os.path.join(pkg, "qc_report_b000001.md"), "a", encoding="utf-8") as fh:
                fh.write("tampered\n")
            g, _ = verify_directory(pkg, recount_sample=0)
            failed_names = {r[1] for r in g.failed}
            self.assertIn("manifest.csv 字节数与 SHA-256 校验", failed_names)
            self.assertIn("SHA256SUMS 校验", failed_names)

    def test_language_share_exact_fraction_and_doc_exclusion(self):
        with tempfile.TemporaryDirectory() as tmp:
            # 4 Python + 1 Go => 4/5 == 0.80 -> PASS
            recs_4_5 = [
                _make_repo_record(project=f"org/r{i}", lang="Python") for i in range(4)
            ] + [_make_repo_record(project="org/r4", lang="Go")]
            pkg1 = _write_customer_package(os.path.join(tmp, "p1"), recs_4_5, with_manifest=False)
            g1, _ = verify_directory(pkg1, recount_sample=0)
            self.assertEqual(g1.failed, [], msg=g1.failed)

            # 5 Python + 1 Go => 5/6 > 0.80 -> FAIL
            recs_5_6 = [
                _make_repo_record(project=f"org/s{i}", lang="Python") for i in range(5)
            ] + [_make_repo_record(project="org/s5", lang="Go")]
            pkg2 = _write_customer_package(os.path.join(tmp, "p2"), recs_5_6, with_manifest=False)
            g2, _ = verify_directory(pkg2, recount_sample=0)
            self.assertTrue(any("单一编程语言占比" in r[1] for r in g2.failed))

            # Procurement uses the whole batch denominator; programming-only is observational.
            recs_doc = [
                _make_repo_record(project="org/d0", lang="Python")
            ] + [
                _make_repo_record(project=f"org/d{i}", lang="Markdown", typ="软件工程全生命周期长文档")
                for i in range(1, 5)
            ]
            pkg3 = _write_customer_package(os.path.join(tmp, "p3"), recs_doc, with_manifest=False)
            g3, _ = verify_directory(pkg3, recount_sample=0)
            self.assertEqual(g3.failed, [], msg=g3.failed)
            self.assertTrue(any("仅编程分母，观察" in r[1] for r in g3.rows))

    def test_cross_batch_also_catches_dup_and_biz_id(self):
        with tempfile.TemporaryDirectory() as tmp:
            recs1 = self._balanced_records()
            recs2 = [_make_repo_record(project="org/r1", lang="Python")]
            # A corrupted historical ID cannot hide an identical body.
            recs2[0]["id"] = "0" * 64
            pkg1 = _write_customer_package(os.path.join(tmp, "b1"), recs1, with_manifest=False)
            pkg2 = _write_customer_package(os.path.join(tmp, "b2"), recs2, with_manifest=False)
            g, _ = verify_directory(pkg1, also_dirs=[pkg2], recount_sample=0)
            failed_names = {r[1] for r in g.failed}
            self.assertIn("跨批业务身份唯一性（repo/PR）", failed_names)
            self.assertIn("附加目录 JSONL/Schema 合法", failed_names)
            self.assertTrue(any("输入目录正文精确重复率" in x for x in failed_names))

    def test_overmasking_true_positive_vs_doc_comment_false_positive(self):
        with tempfile.TemporaryDirectory() as tmp:
            # Doc comment explaining masking -> PASS
            rec_doc = _make_repo_record(
                project="org/doc",
                body_extra="# 示例：`0x7FF0000000000000` → `0x7FFxxxxxxxxxxxxx` 脱敏规则\n" + ("x = 1\n" * 16000),
            )
            pkg_ok = _write_customer_package(os.path.join(tmp, "ok"), [rec_doc], with_manifest=False)
            g_ok, _ = verify_directory(pkg_ok, recount_sample=0, max_lang_share=1.0)
            self.assertEqual(g_ok.failed, [], msg=g_ok.failed)

            # Real corrupted hex constant -> FAIL
            rec_bad = _make_repo_record(
                project="org/bad",
                body_extra="const MASK = 0x7FFxxxxxxxxxxxxx;\n" + ("x = 1\n" * 16000),
            )
            pkg_bad = _write_customer_package(os.path.join(tmp, "bad"), [rec_bad], with_manifest=False)
            g_bad, _ = verify_directory(pkg_bad, recount_sample=0, max_lang_share=1.0)
            self.assertTrue(any("反向闸门" in r[1] for r in g_bad.failed))

    def test_mailto_collision_only_explains_masked_contact_not_source_constants(self):
        for body, blocked in [
            ('[contact](mailto:' + 'x' * 18 + ')\n', False),
            ('mailto:0x7FFxxxxxxxxxxxxx;\n', True),
            ('mailto:0b101xxxxxxxxxxxxx;\n', True),
            ('[contact](mailto:' + 'x' * 18 + ')\nconst MASK = 0x7FFxxxxxxxxxxxxx;\n', True),
        ]:
            with self.subTest(body=body), tempfile.TemporaryDirectory() as tmp:
                record = _make_repo_record(body_extra=body + 'x = 1\n' * 16000)
                package = _write_customer_package(tmp, [record], with_manifest=False)
                gates, _ = verify_directory(package, recount_sample=0, max_lang_share=1.0)
                self.assertEqual(any('反向闸门' in row[1] for row in gates.failed), blocked)

    def test_finished_pr_history_rechecks_real_changes_with_shared_rule(self):
        from tests.test_pr_history_and_reviews import history_record
        for path, before, after, blocked in [
            ('package.json', '"version": "1.0.0",', '"version": "1.1.0",', True),
            ('src/cache.py', 'return cached', 'return refresh()', False),
            ('tests/test_cache.py', 'assert old', 'assert fresh', False),
            ('README.md', 'Previous behavior', 'New behavior', True),
        ]:
            with self.subTest(path=path), tempfile.TemporaryDirectory() as tmp:
                native = history_record(path, before, after)
                record = _make_pr_record(project='org/demo', number=1)
                record['text'] = native['text'].replace('# PR: org/demo#1\n', '# PR: org/demo#1 — Release\n', 1)
                record['id'] = hashlib.sha256(record['text'].encode()).hexdigest()
                assembly = record['meta']['assembly']
                assembly['parts'] = [p for p in assembly['parts'] if p['role'] != 'post-file']
                assembly['parts'][-1]['n'] = 2
                assembly['change_kinds'] = {'substantive': 2}
                assembly['parts'].extend(dict(p, blob='c' * 40) for p in
                    sorted(native['meta']['assembly']['parts'], key=lambda p: p['path']))
                package = _write_customer_package(tmp, [record], with_manifest=False)
                gates, summary = verify_directory(package, recount_sample=0, max_lang_share=1)
                self.assertEqual(summary['pr_history_records'], int(blocked))
                self.assertEqual(any('history_without_engineering_change' in row[3]
                                     for row in gates.failed), blocked)
                if not blocked:
                    self.assertFalse(gates.failed, gates.failed)

    def test_local_stack_frames_are_detected_without_original_participant_names(self):
        for location in ("text", "meta", "masked"):
            with self.subTest(location=location), tempfile.TemporaryDirectory() as tmp:
                frame = 'File "/home/sample-reviewer/app/run.py", line 19'
                if location == "masked":
                    frame = frame.replace("sample-reviewer", "ANON_USER_4")
                rec = _make_pr_record(body_extra=(frame if location != "meta" else "") + "\n" + "fn f() {}\n" * 6000)
                if location == "meta":
                    rec["meta"]["assembly"]["description"] = frame
                pkg = _write_customer_package(tmp, [rec], with_manifest=False)
                g, _ = verify_directory(pkg, recount_sample=0, max_lang_share=1.0)
                self.assertEqual(any("明文 PII/凭据" in r[1] for r in g.failed), location != "masked")
                self.assertNotIn("sample-reviewer", g.render_markdown())

    def test_private_key_fragments_are_reread_on_both_lines(self):
        for build in (_make_repo_record, _make_pr_record):
            for masked in (False, True):
                body = '-----BEGIN RSA PRIVATE KEY-----\n' + ('x' * 24 + '\n') * 2 + '-----END RSA PRIVATE KEY-----'
                if not masked:
                    body = body.replace('x', 'A', 1)
                with tempfile.TemporaryDirectory() as tmp:
                    pkg = _write_customer_package(tmp, [build(body_extra=body)], with_manifest=False)
                    checks, _ = verify_directory(pkg, recount_sample=0, max_lang_share=1.0)
                    self.assertEqual(any("明文 PII/凭据" in r[1] for r in checks.failed), not masked)

    def test_pii_and_secrets_in_text_and_nested_meta(self):
        with tempfile.TemporaryDirectory() as tmp:
            rec = _make_repo_record(
                project="org/pii",
                body_extra="contact alice@example.com\n" + ("x = 1\n" * 6000),
            )
            rec["meta"]["assembly"]["description"] = "token ghp_" + ("A" * 36)
            pkg = _write_customer_package(tmp, [rec], with_manifest=False)
            g, _ = verify_directory(pkg, recount_sample=0, max_lang_share=1.0)
            self.assertTrue(any("明文 PII/凭据" in r[1] for r in g.failed))
            self.assertNotIn("alice@", g.render_markdown())
            self.assertNotIn("ghp_", g.render_markdown())

    def test_schema_truncation_and_json_edge_cases(self):
        with tempfile.TemporaryDirectory() as tmp:
            rec = _make_repo_record(
                project="org/trunc",
                omitted_parts=["a.py"],
                description="包含全部 10 个模块完整覆盖",
            )
            pkg = _write_customer_package(tmp, [rec], with_manifest=False)
            g, _ = verify_directory(pkg, recount_sample=0, max_lang_share=1.0)
            self.assertTrue(any("description 中声称完整" in r[1] for r in g.failed))

            # Duplicate JSON key
            with open(os.path.join(pkg, "原生代码长文_00001.jsonl"), "w", encoding="utf-8") as fh:
                fh.write('{"id":"a","id":"b","text":"x","meta":{}}\n')
            g2, _ = verify_directory(pkg, recount_sample=0, max_lang_share=1.0)
            self.assertTrue(any("JSONL 无坏行" in r[1] for r in g2.failed))
            with open(os.path.join(pkg, "原生代码长文_00001.jsonl"), "wb") as fh:
                fh.write(b"\n\xff\n")
                fh.write(json.dumps(rec).encode() + b"\n")
            g3, summary = verify_directory(pkg, recount_sample=0)
            self.assertEqual(summary["records"], 1)
            self.assertTrue(any("JSONL 无坏行" in r[1] and "2 行失败" in r[3] for r in g3.failed))

    def test_qwen_ctrl_token_neutralized_vs_raw(self):
        if not os.path.isfile(_QWEN_TOK):
            self.skipTest("Qwen2.5 tokenizer not present")
        with tempfile.TemporaryDirectory() as tmp:
            rec_neut = _make_repo_record(
                project="org/neut",
                body_extra="# <|endoftext#NEUTRALIZED|>\n" + ("x = 1\n" * 16000),
            )
            pkg_ok = _write_customer_package(os.path.join(tmp, "ok"), [rec_neut], with_manifest=False)
            g_ok, _ = verify_directory(pkg_ok, recount_sample=0, max_lang_share=1.0, qwen_tokenizer=_QWEN_TOK)
            self.assertEqual(g_ok.failed, [], msg=g_ok.failed)

            rec_raw = _make_repo_record(
                project="org/raw",
                body_extra="# <|endoftext|>\n" + ("x = 1\n" * 16000),
            )
            pkg_bad = _write_customer_package(os.path.join(tmp, "bad"), [rec_raw], with_manifest=False)
            g_bad, _ = verify_directory(pkg_bad, recount_sample=0, max_lang_share=1.0, qwen_tokenizer=_QWEN_TOK)
            self.assertTrue(any("未中性化 Qwen 控制 token" in r[1] for r in g_bad.failed))

    def test_manifest_incomplete_coverage_fails(self):
        with tempfile.TemporaryDirectory() as tmp:
            pkg = _write_customer_package(tmp, self._balanced_records())
            # Drop qc_report from manifest & SHA256SUMS
            for fn in ("manifest_b000001.csv", "SHA256SUMS_b000001"):
                p = os.path.join(pkg, fn)
                with open(p, encoding="utf-8") as fh:
                    lines = [ln for ln in fh if "qc_report" not in ln]
                with open(p, "w", encoding="utf-8") as fh:
                    fh.writelines(lines)
            g, _ = verify_directory(pkg, recount_sample=0)
            failed_names = {r[1] for r in g.failed}
            self.assertIn("manifest.csv 字节数与 SHA-256 校验", failed_names)
            self.assertIn("SHA256SUMS 校验", failed_names)

    def test_customer_metadata_distribution_and_mean_reconciliation(self):
        with tempfile.TemporaryDirectory() as tmp:
            pkg = _write_customer_package(tmp, self._balanced_records(), with_manifest=False)
            mp = os.path.join(pkg, "metadata_b000001.csv")
            with open(mp, encoding="utf-8") as fh:
                content = fh.read()
            # Tamper language count and mean tokens
            tampered = content.replace("语言/格式[Go] 条数/占比,1 / 25.0%", "语言/格式[Go] 条数/占比,2 / 50.0%")
            tampered = tampered.replace("每条数据平均Token数,32750.00", "每条数据平均Token数,99999.00")
            with open(mp, "w", encoding="utf-8") as fh:
                fh.write(tampered)
            g, _ = verify_directory(pkg, recount_sample=0)
            failed_names = {r[1] for r in g.failed}
            self.assertIn("metadata.csv 每条数据平均Token数 与实际一致", failed_names)
            self.assertIn("metadata.csv 分项分布与 JSONL 实算一致", failed_names)

    def test_config_format_excluded_from_programming_cap(self):
        with tempfile.TemporaryDirectory() as tmp:
            recs = [_make_repo_record(project=f"org/c{i}", lang="JSON") for i in range(4)]
            pkg = _write_customer_package(tmp, recs, with_manifest=False)
            g, summary = verify_directory(pkg, recount_sample=0)
            self.assertEqual(g.failed, [], msg=g.failed)
            self.assertEqual(summary["config_formats"], {"JSON": 4})
            self.assertEqual(summary["programming_languages"], {})

    def test_two_lines_require_complete_assembly(self):
        records = self._balanced_records()
        del records[0]["meta"]["assembly"]["files_included"]
        records[1]["meta"]["assembly"]["method"] = "module-level"
        records[2] = _make_pr_record(with_patch=False)
        with tempfile.TemporaryDirectory() as tmp:
            pkg = _write_customer_package(tmp, records)
            g, _ = verify_directory(pkg, recount_sample=0)
            details = next(row[3] for row in g.failed if "assembly" in row[1])
            for record in records[:3]:
                self.assertIn(record["id"][:8], details)

    def test_readme_listing_is_informational_but_qc_must_have_content(self):
        with tempfile.TemporaryDirectory() as tmp:
            pkg = Path(_write_customer_package(tmp, self._balanced_records(), batch_tag="", with_manifest=False))
            (pkg / "README.md").write_text("来源 GitHub，说明加工过程与新增内容。", encoding="utf-8")
            self.assertEqual(verify_directory(str(pkg), recount_sample=0)[0].failed, [])
            (pkg / "qc_report.md").write_text("  \n", encoding="utf-8")
            g, _ = verify_directory(str(pkg), recount_sample=0)
            self.assertTrue(any("质检抽检报告非空" in row[1] for row in g.failed))

    def test_channel_and_share_match_rows_even_when_totals_are_correct(self):
        with tempfile.TemporaryDirectory() as tmp:
            pkg = Path(_write_customer_package(tmp, self._balanced_records(), batch_tag="", with_manifest=False))
            mp = pkg / "metadata.csv"
            content = mp.read_text(encoding="utf-8").replace("[GitHub]", "[Other]").replace("25.0%", "24.0%")
            mp.write_text(content, encoding="utf-8")
            g, _ = verify_directory(str(pkg), recount_sample=0)
            details = next(row[3] for row in g.failed if "分项分布" in row[1])
            self.assertIn("数据源渠道", details)
            self.assertIn("语言/格式", details)

    def test_also_dedup_self_and_detect_bad_also_jsonl(self):
        with tempfile.TemporaryDirectory() as tmp:
            pkg = _write_customer_package(os.path.join(tmp, "b1"), self._balanced_records(), with_manifest=False)
            # Passing same dir in --also must not self-collide
            g_same, _ = verify_directory(pkg, also_dirs=[pkg], recount_sample=0)
            self.assertEqual(g_same.failed, [], msg=g_same.failed)

            # Corrupted --also JSONL must fail HARD
            bad_also = os.path.join(tmp, "b2")
            os.makedirs(bad_also, exist_ok=True)
            with open(os.path.join(bad_also, "part-000001.jsonl"), "w", encoding="utf-8") as fh:
                fh.write("{not valid json\n")
            g_bad, _ = verify_directory(pkg, also_dirs=[bad_also], recount_sample=0)
            self.assertTrue(any("附加目录 JSONL/Schema 合法" in r[1] for r in g_bad.failed))

    def test_overmask_multiline_doc_comment_vs_unrelated_backtick_comment(self):
        with tempfile.TemporaryDirectory() as tmp:
            # Two-line masking doc comment (as in lt_verify.py lines 50-51) -> PASS
            rec_ok = _make_repo_record(
                project="org/doc2",
                body_extra="# 脱敏器把 `0x7FF0000000000000` 改成\n# `0x7FFxxxxxxxxxxxxx`，而闸门只会确认\n" + ("x = 1\n" * 16000),
            )
            pkg_ok = _write_customer_package(os.path.join(tmp, "ok"), [rec_ok], with_manifest=False)
            g_ok, _ = verify_directory(pkg_ok, recount_sample=0, max_lang_share=1.0)
            self.assertEqual(g_ok.failed, [], msg=g_ok.failed)

            # Unrelated comment with backticked corrupted hex literal -> FAIL
            rec_bad = _make_repo_record(
                project="org/bad2",
                body_extra="# default mask value is `0x7FFxxxxxxxxxxxxx`\n" + ("x = 1\n" * 16000),
            )
            pkg_bad = _write_customer_package(os.path.join(tmp, "bad"), [rec_bad], with_manifest=False)
            g_bad, _ = verify_directory(pkg_bad, recount_sample=0, max_lang_share=1.0)
            self.assertTrue(any("反向闸门" in r[1] for r in g_bad.failed))

    def test_internal_report_missing_sample_id_fails(self):
        with tempfile.TemporaryDirectory() as tmp:
            pkg = _write_internal_package(tmp, self._balanced_records())
            rp = os.path.join(pkg, "质检抽检报告.md")
            with open(rp, encoding="utf-8") as fh:
                lines = fh.readlines()
            with open(rp, "w", encoding="utf-8") as fh:
                fh.writelines(lines[:-1])  # drop last sample ID
            g, _ = verify_directory(pkg, recount_sample=0)
            self.assertTrue(any("质检抽检报告.md" in r[1] for r in g.failed))

    def test_cli_exit_code_and_reports(self):
        with tempfile.TemporaryDirectory() as tmp:
            pkg = _write_customer_package(tmp, self._balanced_records())
            md_out = os.path.join(tmp, "out.md")
            json_out = os.path.join(tmp, "out.json")
            rc = main(["--internal", "--dir", pkg, "--recount-sample", "0", "--report", md_out, "--json-report", json_out])
            self.assertEqual(rc, 0)
            self.assertTrue(os.path.isfile(md_out))
            self.assertTrue(os.path.isfile(json_out))


if __name__ == "__main__":
    unittest.main()
