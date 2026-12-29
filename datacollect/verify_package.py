"""Standalone, streaming delivery verification for DataCollect (zero MySQL, zero request/*_pack)."""
from __future__ import annotations

import argparse
from collections import Counter
import csv
from datetime import date
from fractions import Fraction
import hashlib
import json
import math
import os
import random
import re
import sys
import time

from . import pr_checks, repo_checks
from .assembly import DOMAINS, TYPES
from .pr_checks import pr_history_evidence, pr_test_data_evidence
from .text import residual_home_path
from .sample import META_FIELDS as META_ORDER, validate_assembly
from .source_filter import CONFIG_FORMATS, DOCUMENTS, LANGUAGES, find_residual_author_names
from .repo_checks import image_placeholder_heavy

# The supplied reference format also names types and languages outside our two producers.
ALLOWED_TYPES = TYPES | {"官方标准协议文档+配套工程实现", "社区深度技术长文"}
DOC_FORMATS = DOCUMENTS | {"IPYNB"}
KNOWN_LANGUAGES = LANGUAGES | CONFIG_FORMATS | DOC_FORMATS | {
    "Ada", "Arduino", "Assembly (x86-64)", "Astro", "Batchfile", "ClojureScript",
    "Coq", "DreamMaker", "Jac", "Less", "MATLAB", "Prolog", "Protocol Buffers",
    "Rebol", "SCSS", "Solidity", "Thrift", "VHDL", "Verilog",
}

_PROJECT_RE = r"[A-Za-z0-9][A-Za-z0-9_.-]*/[A-Za-z0-9_.-]+"
_REPORT_ID_RE = re.compile(r"\b[0-9a-f]{64}\b")
_DATE_YMD_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_BATCH_DIR_RE = re.compile(r"^b\d+$")
_INTERNAL_PART_RE = re.compile(r"^part-\d+\.jsonl$")

_REPO_SOURCE_RE = re.compile(rf"^GitHub: ({_PROJECT_RE}) \(([0-9a-f]{{12}})\) 仓库级序列$")
_PR_SOURCE_RE = re.compile(rf"^GitHub PR: ({_PROJECT_RE})#([1-9][0-9]*)$")
_TRUNC_CLAIM_RE = re.compile(r"全部\s*\d+\s*个模块|各模块源码|完整覆盖|完整迭代记录")

_CTRL_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")
_EXOTIC_RE = re.compile(
    "[" + re.escape("".join([
        "\ufeff", "\u200b", "\u200c", "\u200d", "\u2060",
        "\u0085", "\u2028", "\u2029",
        "\u00a0", "\u2000", "\u2001", "\u2002", "\u2003", "\u2004",
        "\u2005", "\u2006", "\u2007", "\u2008", "\u2009", "\u200a",
        "\u202f", "\u205f",
    ])) + "]"
)

# PII & secrets (aligned with request/pr_pack/pipeline/clean.py & lt_verify.py)
_REAL_EMAIL_RE = re.compile(
    r"(?<![A-Za-z0-9._%+\-])([A-Za-z0-9._%+\-]+)@([A-Za-z0-9.\-]+)\.([A-Za-z]{2,})"
)
_NON_X_LETTER_RE = re.compile(r"[a-wyzA-WYZ]")
_ASSET_AT_RE = re.compile(r"@[1-9]\d?x\.(?:png|jpe?g|gif|webp|svg|ico|bmp|avif|tiff?)$", re.I)

_PII_CONTEXT_RE = re.compile(
    r"(?i)card|visa|master[-_ ]?card|amex|american express|discover|unionpay|jcb|"
    r"credit|debit|\bpan\b|ccnum|cc_num|账号|卡号|银行卡|信用卡|储蓄卡|"
    r"phone|mobile|\btel\b|telephone|contact|whatsapp|手机|电话|联系方式|号码",
    re.I,
)
_CONTEXT_WINDOW = 60

_CN_PHONE_RE = re.compile(r"(?<![0-9A-Za-z_])1[3-9]\d{9}(?![0-9A-Za-z_])")
_CN_ID_RE = re.compile(r"(?<![\dA-Za-z])[1-9]\d{5}(?:19|20)\d{2}(?:0[1-9]|1[0-2])(?:0[1-9]|[12]\d|3[01])\d{3}[\dXx](?![\dA-Za-z])")
_DIGSEQ_RE = re.compile(r"(?<![0-9A-Za-z_.])\d{13,19}(?![0-9A-Za-z_.])")
_CARD_IIN_RE = re.compile(r"^(?:4\d{12}(?:\d{3})?(?:\d{3})?|5[1-5]\d{14}|2(?:2[2-9]|7[01]|720)\d{12}|3[47]\d{13}|6(?:011|2\d{2}|4[4-9]\d|5\d{2})\d{12,15}|35(?:2[89]|[3-8]\d)\d{12,15})$")

_VALID_PROVINCES = frozenset({
    "11", "12", "13", "14", "15",
    "21", "22", "23",
    "31", "32", "33", "34", "35", "36", "37",
    "41", "42", "43", "44", "45", "46",
    "50", "51", "52", "53", "54",
    "61", "62", "63", "64", "65",
    "71", "81", "82",
})
_CN_ID_WEIGHTS = (7, 9, 10, 5, 8, 4, 2, 1, 6, 3, 7, 9, 10, 5, 8, 4, 2)
_CN_ID_CHECK = "10X98765432"

_SECRET_CHECKS = (
    ("AWS AccessKey", re.compile(r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b")),
    ("GitHub token", re.compile(r"\b(?:gh[pousr]_[A-Za-z0-9]{36,255}|github_pat_[A-Za-z0-9_]{22,255})\b")),
    ("Slack token", re.compile(r"\bxox[baprs]-[A-Za-z0-9-]{10,}\b")),
    ("Google API key", re.compile(r"\bAIza[0-9A-Za-z_\-]{35}\b")),
)

_OVERMASK = (
    ("十六进制常量被掩", re.compile(r"0[xX][0-9a-fA-F]+x{10,}"), False),
    ("二进制常量被掩", re.compile(r"0[bB][01]+x{10,}"), False),
    ("数值被掩(11位)", re.compile(r"(?<![\w])x{11}(?=\.\d)|(?<=\d)x{11}(?![\w])"), False),
    ("18位数字被掩", re.compile(r"(?<![\w])x{18}(?![\w])\s*[,;)\]}]"), False),
    ("长数字字面量被掩", re.compile(r"(?<![\w])x{13,19}(?![\w])\s*[uUlL]*\s*[,;)\]}]"), True),
    ("电话形态被掩", re.compile(r"(?<![@.\w-])(?:\+)?x{2,4}-x{3}-x{3,4}(?![\w-])|\(x{3}\)\s?x{3}-x{4}"), True),
)

_DOC_MASK_HINT_RE = re.compile(
    r"脱敏|掩码|被掩|被毁|Luhn|改写为|改成|闸门|OVERMASK|mask_pii|overmask|"
    r"`0[xXbB][0-9a-fA-F]+`\s*(?:→|->)\s*`0[xXbB][0-9a-fA-F]+x{10,}`",
    re.I,
)

_RESTRICTED_LICENSE_RE = re.compile(
    r"(?im)^[ \t]*(?:#|//|\*)?[ \t]*(?:Server Side Public License|SSPL\b|Business Source License|BUSL\b|BSL[- ]1\.1\b|Elastic License 2\.0|Elastic-2\.0\b)"
)
_NO_TRAINING_RE = re.compile(
    r"(?im)^[ \t]*(?:#|//|\*)?[ \t]*(?:(?:AI|LLM|ML|model)\s+training\s+(?:is\s+)?prohibited|do\s+not\s+use\s+(?:for|to\s+train)\s+(?:AI|LLM|models)|禁止用于模型训练|禁止模型训练)"
)
_COPYRIGHT_RE = re.compile(r"(?im)^[ \t]*(?:#|//|\*|--)?[ \t]*Copyright\s+(?:\(c\)|©|\d{4})")


def content_shape(text):
    """Recompute statistical observations from the finished text, never a verdict."""
    nonblank = [line.strip() for line in text.splitlines() if line.strip()]
    unique = len(set(nonblank))
    return dict(nonblank_lines=len(nonblank), unique_nonblank_lines=unique,
                unique_line_share=unique / len(nonblank) if nonblank else 0.0)


def author_attribution_findings(record):
    """Read attribution contexts in finished native file blocks, never the whole body."""
    from .reference import finished_source_spans
    findings = []
    manifests = {'package.json': 'JSON', 'cargo.toml': 'TOML', 'pyproject.toml': 'TOML'}
    for path, begin, end, fence_language in finished_source_spans(record):
        if not path:
            continue
        lower = path.lower()
        name = lower.rsplit('/', 1)[-1]
        language = manifests.get(name)
        if language is None:
            # A native document or manpage can carry ordinary attribution;
            # source literals containing an author's name are not bylines.
            document = (lower.endswith(('.md', '.markdown', '.rst', '.txt', '.adoc'))
                        or bool(re.search(r'\.[1-9](?:[a-z]*)$', name))
                        or name in {'changelog', 'history', 'authors', 'contributors', 'readme'})
            if not document:
                continue
            language = 'Text'
        if find_residual_author_names(record['text'][begin:end], code_language=language):
            findings.append(dict(path=path, kind='manifest_attribution' if name in manifests else 'document_attribution'))
    return findings


def _is_blank(val) -> bool:
    return not isinstance(val, str) or not val.strip() or val.strip().lower() == "null"


def _is_valid_date(val) -> bool:
    if not isinstance(val, str) or not _DATE_YMD_RE.fullmatch(val):
        return False
    try:
        return date.fromisoformat(val).isoformat() == val
    except ValueError:
        return False


def _is_valid_rel_path(val) -> bool:
    if not isinstance(val, str) or not val.strip():
        return False
    if any(c in val for c in ("\n", "\r", "\0")):
        return False
    parts = val.split("/")
    return not any(p in ("", ".", "..") for p in parts)


def _has_pii_context(text: str, start: int, end: int) -> bool:
    lo = max(0, start - _CONTEXT_WINDOW)
    hi = min(len(text), end + _CONTEXT_WINDOW)
    return bool(_PII_CONTEXT_RE.search(text[lo:hi]))


def _valid_cn_id(s: str) -> bool:
    if len(s) != 18 or s[:2] not in _VALID_PROVINCES:
        return False
    try:
        date(int(s[6:10]), int(s[10:12]), int(s[12:14]))
    except ValueError:
        return False
    total = sum(int(s[i]) * _CN_ID_WEIGHTS[i] for i in range(17))
    return _CN_ID_CHECK[total % 11] == s[17].upper()


def _is_degenerate_digits(s: str) -> bool:
    if len(set(s)) <= 1:
        return True
    digits = [int(c) for c in s]
    diffs = {digits[i + 1] - digits[i] for i in range(len(digits) - 1)}
    return diffs <= {1} or diffs <= {-1}


def _luhn(s: str) -> bool:
    tot, alt = 0, False
    for ch in reversed(s):
        d = ord(ch) - 48
        if alt:
            d *= 2
            if d > 9:
                d -= 9
        tot += d
        alt = not alt
    return tot % 10 == 0


def _is_doc_mask_comment(text: str, pos: int) -> bool:
    ls = text.rfind("\n", 0, pos) + 1
    le = text.find("\n", pos)
    if le == -1:
        le = len(text)
    line = text[ls:le]
    stripped = line.lstrip()
    comment_prefixes = ("#", "//", "/*", "*", "<!--")
    if stripped.startswith(comment_prefixes):
        if _DOC_MASK_HINT_RE.search(line):
            return True
        if ls > 0:
            prev_end = ls - 1
            prev_start = text.rfind("\n", 0, prev_end) + 1
            prev_line = text[prev_start:prev_end]
            if prev_line.lstrip().startswith(comment_prefixes) and _DOC_MASK_HINT_RE.search(prev_line):
                return True
    if "→" in line and "`" in line and _DOC_MASK_HINT_RE.search(line):
        return True
    return False


def _batch_tag(outdir: str) -> str:
    parent = os.path.basename(os.path.dirname(os.path.abspath(outdir or ".")))
    return parent if _BATCH_DIR_RE.match(parent or "") else ""


def _tagged(base: str, tag: str) -> str:
    if not tag:
        return base
    stem, ext = os.path.splitext(base)
    return f"{stem}_{tag}{ext}"


def _resolve_companion(outdir: str, base: str) -> str | None:
    tag = _batch_tag(outdir)
    candidates = [_tagged(base, tag), base] if tag else [base]
    for name in candidates:
        p = os.path.join(outdir, name)
        if os.path.isfile(p):
            return p
    return None


def _strict_json_loads(raw: str):
    def _no_dup_pairs(pairs):
        d = {}
        for k, v in pairs:
            if k in d:
                raise ValueError(f"Duplicate JSON key: {k}")
            d[k] = v
        return d

    def _no_nonfinite(const):
        raise ValueError(f"Non-finite JSON constant: {const}")

    return json.loads(raw, object_pairs_hook=_no_dup_pairs, parse_constant=_no_nonfinite)


def _iter_jsonl(paths: list[str]):
    for p in paths:
        with open(p, "rb") as fh:
            for ln_no, raw in enumerate(fh, 1):
                try:
                    rec = _strict_json_loads(raw.decode("utf-8"))
                except ValueError:
                    rec = None
                yield rec, (p, ln_no)


def _resolve_tokenizer_path(explicit: str = "") -> str | None:
    candidates = []
    if explicit:
        return explicit if os.path.isfile(explicit) else None
    env_p = os.environ.get("QWEN_TOKENIZER", "")
    if env_p:
        candidates.append(env_p)
    repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    candidates.append(os.path.join(repo_root, "work", "models", "qwen2.5.json"))
    candidates.append(os.path.join(repo_root, "request", "pr_pack", ".cache", "qwen_tokenizer.json"))
    for p in candidates:
        if p and os.path.isfile(p):
            return p
    return None


def _load_added_ctrl_tokens(tok_path: str) -> list[str]:
    with open(tok_path, encoding="utf-8") as fh:
        data = json.load(fh)
    return sorted(
        {t["content"] for t in (data.get("added_tokens") or []) if t.get("content")},
        key=len,
        reverse=True,
    )


def _load_qwen_tokenizer(tok_path: str):
    try:
        from tokenizers import Tokenizer
    except ImportError as exc:
        raise RuntimeError("`tokenizers` package is not installed") from exc
    with open(tok_path, encoding="utf-8") as fh:
        data = json.load(fh)
    added = sorted(
        {t["content"] for t in (data.get("added_tokens") or []) if t.get("content")},
        key=len,
        reverse=True,
    )
    # Never allow tokenizer-side silent truncation or padding on long texts.
    data["truncation"] = None
    data["padding"] = None
    tok = Tokenizer.from_str(json.dumps(data, ensure_ascii=False))
    from .text import qwen_chunk_safe
    return tok, added, qwen_chunk_safe(data)


def _sha256_file(path: str) -> tuple[int, str]:
    h = hashlib.sha256()
    size = 0
    with open(path, "rb") as fh:
        while True:
            chunk = fh.read(1024 * 1024)
            if not chunk:
                break
            size += len(chunk)
            h.update(chunk)
    return size, h.hexdigest()


def _detect_format(d: str, fmt: str) -> str:
    if fmt in ("customer", "internal"):
        return fmt
    files = os.listdir(d)
    if any(_INTERNAL_PART_RE.match(f) for f in files) or "质检抽检报告.md" in files:
        return "internal"
    return "customer"


class Gate:
    """Verification result collector."""

    def __init__(self):
        self.rows: list[tuple[str, str, bool, str]] = []

    def hard(self, name: str, ok: bool, detail: str = ""):
        self.rows.append(("H", name, bool(ok), detail))

    def report(self, name: str, detail: str):
        self.rows.append(("R", name, True, detail))

    @property
    def failed(self):
        return [r for r in self.rows if r[0] == "H" and not r[2]]

    def render_markdown(self) -> str:
        out = ["| | 检查项 | 结论 | 详情 |", "|---|---|---|---|"]
        for kind, name, ok, detail in self.rows:
            mark = ("✅" if ok else "🔴") if kind == "H" else "ℹ️"
            status = ("通过" if ok else "**不通过**") if kind == "H" else "报告"
            out.append(f"| {mark} | {name} | {status} | {str(detail).replace('|', r'\|')[:300]} |")
        return "\n".join(out)


def _iter_strings(obj):
    if isinstance(obj, str):
        yield obj
    elif isinstance(obj, dict):
        for k, v in obj.items():
            if isinstance(k, str):
                yield k
            yield from _iter_strings(v)
    elif isinstance(obj, (list, tuple)):
        for item in obj:
            yield from _iter_strings(item)


def _parse_int(val: str) -> int | None:
    cleaned = re.sub(r"[,\s_]", "", (val or "").strip())
    if re.fullmatch(r"\d+", cleaned):
        return int(cleaned)
    return None


def _matches_percent(value: str, count: int, total: int) -> bool:
    """Allow rounding to the number of decimal places shown in the CSV."""
    match = re.fullmatch(r"(\d+)(?:\.(\d+))?%", value.strip())
    if not match or not total:
        return False
    decimals = match[2] or ""
    stated = int(match[1] + decimals)
    return 2 * abs(stated * total - 100 * count * 10 ** len(decimals)) <= total


def _parse_range(val: str) -> tuple[int, int] | None:
    parts = re.split(r"\s*[–\-~]\s*", (val or "").strip())
    if len(parts) != 2:
        return None
    lo, hi = _parse_int(parts[0]), _parse_int(parts[1])
    if lo is None or hi is None:
        return None
    return lo, hi


def verify_directory(
    directory: str,
    *,
    also_dirs: list[str] | None = None,
    fmt: str = "auto",
    dataset_dir: str = "03_native_code_longtext",
    min_tok: int = 32000,
    max_bytes: int = 16 * 1024 * 1024,
    min_bpt: float = 2.5,
    max_dup_rate: float = 0.02,
    max_lang_share: float = 0.80,
    recount_sample: float = 0.02,
    qwen_tokenizer: str = "",
    seed: int = 20261012,
    grouped: bool | None = None,
) -> tuple[Gate, dict]:
    if grouped is None:
        from .repo_policy import grouped as grouped_policy
        grouped = grouped_policy()
    t0 = time.time()
    d = os.path.abspath(directory.rstrip("/"))
    g = Gate()
    if not os.path.isdir(d):
        g.hard("交付目录存在", False, f"目录不存在：{d}")
        return g, {"format": "unknown", "failed_count": len(g.failed)}

    detected_fmt = _detect_format(d, fmt)
    g.report("检测格式", detected_fmt)

    # 1. Directory & Companion File Checks
    if detected_fmt == "customer":
        g.hard(f"交付目录末级名为 {dataset_dir}", os.path.basename(d) == dataset_dir, os.path.basename(d))
        parts = sorted(f for f in os.listdir(d) if f.endswith(".jsonl") and os.path.isfile(os.path.join(d, f)))
        g.hard("有数据文件（*.jsonl）", bool(parts), f"{len(parts)} 个")
        for req in ("metadata.csv", "README.md", "qc_report.md"):
            rp = _resolve_companion(d, req)
            g.hard(f"配套文件 {req}", rp is not None, os.path.basename(rp) if rp else "缺失")
        opt_info = []
        manifest_path = _resolve_companion(d, "manifest.csv")
        sha_path = _resolve_companion(d, "SHA256SUMS")
        opt_info.append(f"manifest.csv={'有' if manifest_path else '缺'}")
        opt_info.append(f"SHA256SUMS={'有' if sha_path else '缺'}")
        g.report("可选配套文件", ", ".join(opt_info))

        # Integrity checks for manifest.csv / SHA256SUMS when present
        actual_hashes: dict[str, tuple[int, str]] = {}

        def _get_file_digest(rel: str) -> tuple[int, str] | None:
            if not _is_valid_rel_path(rel):
                return None
            full = os.path.realpath(os.path.join(d, rel))
            if not full.startswith(os.path.realpath(d) + os.sep) or not os.path.isfile(full):
                return None
            if rel not in actual_hashes:
                actual_hashes[rel] = _sha256_file(full)
            return actual_hashes[rel]

        expected_manifest_files = sorted(
            f for f in os.listdir(d)
            if os.path.isfile(os.path.join(d, f))
            and not f.endswith((".bak", ".tmp"))
            and f not in {
                os.path.basename(manifest_path) if manifest_path else "",
                os.path.basename(sha_path) if sha_path else "",
            }
        )

        if manifest_path:
            man_bad = []
            man_count = 0
            seen_rel = set()
            with open(manifest_path, encoding="utf-8-sig", newline="") as fh:
                reader = csv.DictReader(fh)
                if not reader.fieldnames or not {"relative_path", "size_bytes", "sha256"} <= set(reader.fieldnames):
                    man_bad.append("manifest.csv 缺少必要列")
                else:
                    for row in reader:
                        man_count += 1
                        rel = (row.get("relative_path") or "").strip()
                        if not rel or rel in seen_rel:
                            man_bad.append(f"重复或空路径:{rel}")
                            continue
                        seen_rel.add(rel)
                        dig = _get_file_digest(rel)
                        if dig is None:
                            man_bad.append(f"文件缺失:{rel}")
                            continue
                        try:
                            exp_size = int(row["size_bytes"])
                        except (TypeError, ValueError):
                            man_bad.append(f"无效字节数:{rel}")
                            continue
                        exp_sha = (row.get("sha256") or "").strip().lower()
                        if dig[0] != exp_size or dig[1] != exp_sha:
                            man_bad.append(f"校验不匹配:{rel}")
                    missing_in_man = [f for f in expected_manifest_files if f not in seen_rel]
                    if missing_in_man:
                        man_bad.append("未覆盖文件:" + ",".join(missing_in_man[:4]))
            g.hard("manifest.csv 字节数与 SHA-256 校验", man_count > 0 and not man_bad,
                   f"{man_count} 项全部匹配" if (man_count > 0 and not man_bad) else "; ".join(man_bad[:6]))

        if sha_path:
            sha_bad = []
            sha_count = 0
            seen_sha_rel = set()
            with open(sha_path, encoding="utf-8") as fh:
                for ln in fh:
                    s = ln.strip()
                    if not s:
                        continue
                    sha_count += 1
                    m = re.fullmatch(r"([0-9a-fA-F]{64})\s+\*?(.+)", s)
                    if not m:
                        sha_bad.append(f"格式错误:{s[:40]}")
                        continue
                    exp_sha, rel = m.group(1).lower(), m.group(2).strip()
                    if rel in seen_sha_rel:
                        sha_bad.append(f"重复路径:{rel}")
                        continue
                    seen_sha_rel.add(rel)
                    dig = _get_file_digest(rel)
                    if dig is None:
                        sha_bad.append(f"文件缺失:{rel}")
                    elif dig[1] != exp_sha:
                        sha_bad.append(f"SHA256不匹配:{rel}")
            missing_in_sha = [f for f in expected_manifest_files if f not in seen_sha_rel]
            if missing_in_sha:
                sha_bad.append("未覆盖文件:" + ",".join(missing_in_sha[:4]))
            g.hard("SHA256SUMS 校验", sha_count > 0 and not sha_bad,
                   f"{sha_count} 项全部匹配" if (sha_count > 0 and not sha_bad) else "; ".join(sha_bad[:6]))
    else:
        parts = sorted(f for f in os.listdir(d) if _INTERNAL_PART_RE.match(f) and os.path.isfile(os.path.join(d, f)))
        g.hard("有内部分片文件（part-*.jsonl）", bool(parts), f"{len(parts)} 个")
        for req in ("metadata.csv", "质检抽检报告.md", "README.md"):
            rp = os.path.join(d, req)
            g.hard(f"配套文件 {req}", os.path.isfile(rp), req if os.path.isfile(rp) else "缺失")

    if not parts:
        return g, {"format": detected_fmt, "failed_count": len(g.failed)}

    # 2. Tokenizer Setup
    tok_obj, tok_chunk_safe = None, False
    added_ctrl_tokens: list[str] = []
    tok_path = _resolve_tokenizer_path(qwen_tokenizer)
    if tok_path:
        if recount_sample > 0:
            try:
                tok_obj, added_ctrl_tokens, tok_chunk_safe = _load_qwen_tokenizer(tok_path)
            except Exception as exc:
                g.hard("加载 Qwen2.5 分词器", False, str(exc))
                try:
                    added_ctrl_tokens = _load_added_ctrl_tokens(tok_path)
                except Exception:
                    pass
        else:
            try:
                added_ctrl_tokens = _load_added_ctrl_tokens(tok_path)
            except Exception:
                pass
    elif recount_sample > 0:
        g.hard("加载 Qwen2.5 分词器", False, "未找到 Qwen2.5 tokenizer.json（请传 --qwen-tokenizer 或设置 QWEN_TOKENIZER）")

    # 3. Streaming JSONL Scan (primary + --also)
    part_paths = [os.path.join(d, p) for p in parts]
    jsonl_bytes = sum(os.path.getsize(p) for p in part_paths)

    rnd = random.Random(seed)
    n = 0
    bad_json = 0
    also_bad_json = 0
    also_schema_bad: list[str] = []
    ids: set[str] = set()
    exact_dup = 0
    business_ids: set[str] = set()
    biz_dup: list[str] = []

    tok_sum = 0
    tok_min: int | None = None
    tok_max: int | None = None
    text_bytes = 0
    recounted = 0
    last_unrecounted: tuple[str, str, int] | None = None

    schema_bad = []
    id_bad = []
    req_empty = []
    domain_bad = []
    type_bad = []
    lang_bad = []
    date_bad = []
    vuln_bad = []
    cs_bad = []
    image_noise_bad = []
    pr_history_bad = []
    pr_history_records = 0
    pr_test_data_bad = []
    pr_test_data_records = 0
    attribution_bad = []
    attribution_records = 0
    claim_bad = []
    asm_bad = []
    under_tok = []
    over_bytes = []
    low_bpt = []
    tc_bad = []
    ctrl_bad = []
    qwen_ctrl_bad = []

    pii = Counter()
    overmask = Counter()
    overmask_obs = Counter()
    overmask_eg = {}
    license_clues = Counter()
    copyright_lines = 0
    non_null_authors = 0

    lang_counts = Counter()
    prog_lang_counts = Counter()
    doc_format_counts = Counter()
    config_format_counts = Counter()
    dom_counts = Counter()
    typ_counts = Counter()
    asm_counts = Counter()
    source_counts = Counter()
    project_counts = Counter()
    group_counts = {}
    prior_projects = set()
    trunc_counts = Counter()
    shape_observations = []

    from .text import count_encoded_tokens, utf8_digest

    def _scan_record(rec, where, is_primary: bool):
        nonlocal n, bad_json, also_bad_json, exact_dup
        nonlocal tok_sum, tok_min, tok_max, text_bytes, recounted, last_unrecounted
        nonlocal copyright_lines, non_null_authors, attribution_records, pr_history_records, pr_test_data_records
        if rec is None:
            if is_primary:
                bad_json += 1
            else:
                also_bad_json += 1
            return
        meta = rec.get("meta") if isinstance(rec, dict) else None
        text = rec.get("text") if isinstance(rec, dict) else None
        if (not isinstance(meta, dict) or set(rec) != {"id", "text", "meta"} or tuple(meta) != META_ORDER
                or not isinstance(text, str) or any(not isinstance(meta[k], str)
                                                    for k in ("source", "domain", "type", "primary_language"))
                or (meta["author"] is not None and _is_blank(meta["author"]))
                or (meta["public_date"] is not None and not isinstance(meta["public_date"], str))):
            errors = schema_bad if is_primary else also_schema_bad
            if len(errors) < 8:
                errors.append(f"{os.path.basename(where[0])}:{where[1]}")
            return

        rec_id = rec.get("id")
        try:
            body_hash, body_size = utf8_digest(text)
        except UnicodeEncodeError:
            if is_primary:
                bad_json += 1
            else:
                also_bad_json += 1
            return
        actual_sha = body_hash.hex()
        if rec_id != actual_sha:
            errors = id_bad if is_primary else also_schema_bad
            if len(errors) < 8:
                errors.append(f"{os.path.basename(where[0])}:{where[1]}:bad_id")
        if is_primary:
            n += 1
            text_bytes += body_size
        # Never trust a declared ID for counting duplicate bodies.
        if actual_sha in ids:
            exact_dup += 1
        else:
            ids.add(actual_sha)

        # Identity is repository-wide for Repo and repository + number for PR.
        src = meta["source"]
        repo = _REPO_SOURCE_RE.fullmatch(src)
        pr = _PR_SOURCE_RE.fullmatch(src)
        if repo or pr:
            project = (repo or pr).group(1)
            biz_key = f"repo:{project.lower()}" if repo else f"pr:{project.lower()}#{pr.group(2)}"
            if biz_key in business_ids and len(biz_dup) < 8:
                biz_dup.append(biz_key)
            business_ids.add(biz_key)
            if is_primary:
                group_counts.setdefault(project.lower(), Counter())["repo" if repo else "pr"] += 1
                source_counts["GitHub"] += 1
                project_counts[project] += 1
        elif not is_primary and len(also_schema_bad) < 8:
            also_schema_bad.append(f"{os.path.basename(where[0])}:{where[1]}:source")
        if not is_primary:
            if repo or pr:
                prior_projects.add(project.lower())
            return

        # Required non-blank strings
        if _is_blank(text) and len(req_empty) < 8:
            req_empty.append((str(rec_id)[:8], "text"))
        for rk in ("source", "domain"):
            if _is_blank(meta.get(rk)) and len(req_empty) < 8:
                req_empty.append((str(rec_id)[:8], rk))

        # Domain, type, primary_language
        dom_v = meta.get("domain")
        if dom_v not in DOMAINS and len(domain_bad) < 8:
            domain_bad.append((str(rec_id)[:8], str(dom_v)))
        dom_counts[dom_v or "?"] += 1

        typ_v = meta.get("type")
        if typ_v not in ALLOWED_TYPES and len(type_bad) < 8:
            type_bad.append((str(rec_id)[:8], str(typ_v)))
        typ_counts[typ_v or "?"] += 1

        lang_v = meta.get("primary_language")
        if lang_v not in KNOWN_LANGUAGES and len(lang_bad) < 8:
            lang_bad.append((str(rec_id)[:8], str(lang_v)))
        lang_counts[lang_v or "?"] += 1
        if lang_v in DOC_FORMATS:
            doc_format_counts[lang_v] += 1
        elif lang_v in CONFIG_FORMATS:
            config_format_counts[lang_v] += 1
        else:
            prog_lang_counts[lang_v or "?"] += 1

        # public_date & vuln_related
        pd = meta.get("public_date")
        if pd is not None and not _is_valid_date(pd):
            if len(date_bad) < 8:
                date_bad.append((str(rec_id)[:8], str(pd)[:24]))

        vr = meta.get("vuln_related")
        if vr is not None and type(vr) is not bool:
            if len(vuln_bad) < 8:
                vuln_bad.append((str(rec_id)[:8], repr(vr)))

        if meta.get("author") is not None:
            non_null_authors += 1

        # cleaning_status
        cs = meta.get("cleaning_status")
        if not isinstance(cs, dict) or set(cs.keys()) != {"deduplicated", "denoised", "format_normalized"} or not all(
            type(v) is bool and v is True for v in cs.values()
        ):
            if len(cs_bad) < 8:
                cs_bad.append(str(rec_id)[:8])
        # Statistical shape is a disclosure, distinct from actual image noise.
        shape = content_shape(text)
        if (shape['nonblank_lines'] < 40 or shape['unique_line_share'] < .35) and len(shape_observations) < 8:
            shape_observations.append(dict(id=str(rec_id)[:8], **shape))
        # Re-read actual image noise; declared denoised=true is not sufficient.
        if (images := image_placeholder_heavy(text, meta)) and len(image_noise_bad) < 8:
            image_noise_bad.append((str(rec_id)[:8], images, len(text)))

        # Same assembly rules as export. Recompute counters from each actual row.
        trunc_counts[str(meta["is_truncated"])] += 1
        valid_repo_assembly = False
        valid_assembly = False
        try:
            validate_assembly(meta, text)
        except ValueError as exc:
            if len(asm_bad) < 8:
                asm_bad.append(f"{str(rec_id)[:8]} {exc}")
            if str(exc) == 'Invalid history_without_engineering_change':
                pr_history_records += 1
                if len(pr_history_bad) < 8:
                    pr_history_bad.append(dict(file=os.path.basename(where[0]), line=where[1],
                        id=str(rec_id)[:8], evidence=pr_history_evidence(rec)))
            if str(exc) == 'Invalid PR test_data_or_download_index':
                pr_test_data_records += 1
                if len(pr_test_data_bad) < 8:
                    pr_test_data_bad.append(dict(file=os.path.basename(where[0]), line=where[1],
                        id=str(rec_id)[:8], evidence=pr_test_data_evidence(rec)))
        else:
            valid_assembly = True
            asm = meta["assembly"]
            valid_repo_assembly = asm["method"] == "repo-level"
            asm_counts[asm["method"]] += 1
            if meta["is_truncated"] and _TRUNC_CLAIM_RE.search(asm["description"]) and len(claim_bad) < 8:
                claim_bad.append(str(rec_id)[:8])

        if valid_assembly and (attribution := author_attribution_findings(rec)):
            attribution_records += 1
            if len(attribution_bad) < 8:
                attribution_bad.append(dict(file=os.path.basename(where[0]), line=where[1],
                    id=str(rec_id)[:8], findings=attribution))

        # Token count, bytes, bpt, recount
        tc = meta.get("token_count")
        if type(tc) is not int or tc <= 0:
            tc_int = 0
            if len(under_tok) < 8:
                under_tok.append((str(rec_id)[:8], tc))
        else:
            tc_int = tc
            if tc_int < min_tok and len(under_tok) < 8:
                under_tok.append((str(rec_id)[:8], tc_int))
        tok_sum += tc_int
        tok_min = tc_int if tok_min is None else min(tok_min, tc_int)
        tok_max = tc_int if tok_max is None else max(tok_max, tc_int)

        if not valid_repo_assembly and max_bytes > 0 and body_size > max_bytes and len(over_bytes) < 8:
            over_bytes.append((str(rec_id)[:8], body_size))

        if tc_int > 0 and (body_size / tc_int) < min_bpt:
            if len(low_bpt) < 8:
                low_bpt.append((str(rec_id)[:8], round(body_size / tc_int, 3)))

        if tok_obj is not None and recount_sample > 0:
            if recount_sample >= 1.0 or rnd.random() < recount_sample:
                recounted += 1
                last_unrecounted = None
                real_tok = count_encoded_tokens(tok_obj, text, chunk_safe=tok_chunk_safe)
                if real_tok != tc_int or real_tok < min_tok:
                    if len(tc_bad) < 8:
                        tc_bad.append((str(rec_id)[:8], tc_int, real_tok))
            elif recounted == 0:
                last_unrecounted = (str(rec_id)[:8], text, tc_int)

        # Control / exotic characters
        if _CTRL_RE.search(text) or _EXOTIC_RE.search(text):
            if len(ctrl_bad) < 8:
                ctrl_bad.append(str(rec_id)[:8])

        # Un-neutralized Qwen added control tokens in text & meta
        if added_ctrl_tokens:
            hit_ctrl = False
            for s_val in _iter_strings({"text": text, "meta": meta}):
                if "<" not in s_val:
                    continue
                for k in added_ctrl_tokens:
                    if k in s_val:
                        if len(qwen_ctrl_bad) < 8:
                            qwen_ctrl_bad.append((str(rec_id)[:8], k))
                        hit_ctrl = True
                        break
                if hit_ctrl:
                    break

        # PII & secrets across text + meta
        blob = text + "\n" + json.dumps(meta, ensure_ascii=False)
        if residual_home_path(blob):
            pii["本机用户目录"] += 1
        if "@" in blob:
            for m in _REAL_EMAIL_RE.finditer(blob):
                if not (_NON_X_LETTER_RE.search(m.group(1)) and _NON_X_LETTER_RE.search(m.group(2))):
                    continue
                ev = m.group(0)
                if _ASSET_AT_RE.search(ev):
                    continue
                pii["邮箱"] += 1
                break
        for m in _CN_PHONE_RE.finditer(blob):
            if _has_pii_context(blob, m.start(), m.end()):
                pii["手机号"] += 1
                break
        for m in _CN_ID_RE.finditer(blob):
            if _valid_cn_id(m.group(0)):
                pii["身份证"] += 1
                break
        for m in _DIGSEQ_RE.finditer(blob):
            v = m.group(0)
            if _luhn(v) and not _is_degenerate_digits(v) and _CARD_IIN_RE.match(v) and _has_pii_context(blob, m.start(), m.end()):
                pii["银行卡(Luhn)"] += 1
                break
        assembly_info = meta.get('assembly')
        rules = (pr_checks if isinstance(assembly_info, dict) and assembly_info.get('method') == 'pull-request'
                 else repo_checks)
        if rules._private_key_block(blob):
            pii["私钥块"] += 1
        for nm, pat in _SECRET_CHECKS:
            m = pat.search(blob)
            if m:
                pii[nm] += 1

        # Overmasking reverse gate
        for nm, pat, need_ctx in _OVERMASK:
            for m in pat.finditer(text):
                if nm == "18位数字被掩" and text[max(0, m.start() - 7):m.start()].lower() == "mailto:":
                    continue
                if need_ctx and _has_pii_context(text, m.start(), m.end()):
                    continue
                if not need_ctx and _is_doc_mask_comment(text, m.start()):
                    continue
                overmask_eg.setdefault(nm, m.group(0)[:24])
                if need_ctx:
                    overmask_obs[nm] += 1
                else:
                    overmask[nm] += 1

        # License / training / copyright review clues
        if _RESTRICTED_LICENSE_RE.search(text):
            license_clues["限制性许可证声明"] += 1
        if _NO_TRAINING_RE.search(text):
            license_clues["禁止模型训练声明"] += 1
        if _COPYRIGHT_RE.search(text):
            copyright_lines += 1

    for rec, where in _iter_jsonl(part_paths):
        _scan_record(rec, where, is_primary=True)

    # Guarantee at least 1 record recounted when recount_sample > 0 and n > 0.
    if tok_obj is not None and recount_sample > 0 and recounted == 0 and last_unrecounted is not None:
        rid_short, fallback_text, fallback_tc = last_unrecounted
        recounted += 1
        real_tok = count_encoded_tokens(tok_obj, fallback_text, chunk_safe=tok_chunk_safe)
        if real_tok != fallback_tc or real_tok < min_tok:
            if len(tc_bad) < 8:
                tc_bad.append((rid_short, fallback_tc, real_tok))
    last_unrecounted = None

    # Only internal reports need a separate primary ID set when history is added.
    primary_exact_dup = exact_dup
    primary_ids = ids.copy() if detected_fmt == "internal" and also_dirs else ids

    # Scan --also directories for cross-batch duplicate / identity checks
    also_records = 0
    seen_dirs = {os.path.realpath(d)}
    skipped_dup_dirs = 0
    also_empty_dirs: list[str] = []
    for ad in (also_dirs or ()):
        ad_abs = os.path.abspath(ad.rstrip("/"))
        ad_real = os.path.realpath(ad_abs)
        if ad_real in seen_dirs:
            skipped_dup_dirs += 1
            continue
        seen_dirs.add(ad_real)
        if not os.path.isdir(ad_abs):
            g.hard("附加目录存在", False, f"目录不存在：{ad_abs}")
            continue
        ad_parts = sorted(
            os.path.join(ad_abs, f)
            for f in os.listdir(ad_abs)
            if f.endswith(".jsonl") and os.path.isfile(os.path.join(ad_abs, f))
        )
        if not ad_parts:
            also_empty_dirs.append(ad_abs)
            continue
        for rec, where in _iter_jsonl(ad_parts):
            also_records += 1
            _scan_record(rec, where, is_primary=False)
    if also_dirs:
        if also_empty_dirs:
            g.hard("附加目录包含数据文件（*.jsonl）", False, "; ".join(also_empty_dirs[:4]))
        if also_bad_json or also_schema_bad:
            g.hard("附加目录 JSONL/Schema 合法", False, f"坏行={also_bad_json}, schema异常={also_schema_bad}")
        if skipped_dup_dirs:
            g.report("附加目录去重", f"跳过 {skipped_dup_dirs} 个重复目录")

    # 4. Record-level & Batch-level Hard Gates
    g.hard("JSONL 无坏行/重复键/非有限数", bad_json == 0, f"{bad_json} 行失败")
    g.hard("两线 schema 字段与顺序", not schema_bad, str(schema_bad))
    g.hard("id = sha256(text)", not id_bad, str(id_bad))
    g.hard("§7 必填字段非空（text/source/domain）", not req_empty, str(req_empty))
    g.hard("两线 domain 取值在允许词表内", not domain_bad, str(domain_bad) if domain_bad else f"{len(dom_counts)} 档全部在表内")
    g.hard("两线 type 取值在允许词表内", not type_bad, str(type_bad))
    g.hard("两线 primary_language 在已知词表内", not lang_bad, str(lang_bad))
    g.hard("§7 public_date 为 YYYY-MM-DD 或 null", not date_bad, str(date_bad))
    g.hard("§7 vuln_related 为 bool 或 null", not vuln_bad, str(vuln_bad))
    g.hard("cleaning_status 三项均为 true", not cs_bad, str(cs_bad))
    g.hard("Repo 图片占位密度", not image_noise_bad, str(image_noise_bad))
    g.hard("截断记录不得在 description 中声称完整", not claim_bad, str(claim_bad))
    g.hard("两线 assembly 结构与 is_truncated 省略标记", not asm_bad, str(asm_bad))

    g.hard(f"§9 每条 ≥{min_tok} token", not under_tok, str(under_tok))
    if max_bytes > 0:
        g.hard(f"PR 单条正文 UTF-8 字节 ≤{max_bytes}", not over_bytes, str(over_bytes))
    g.report(f"字节/Token 密度观察（低于 {min_bpt}）", str(low_bpt))
    g.report("正文行数/唯一行比例观察（不据数字判退）", str(shape_observations))

    if recount_sample > 0 and tok_obj is not None:
        g.hard(f"Qwen2.5 token 实算一致（抽 {recounted} 条）", not tc_bad, str(tc_bad))
    elif recount_sample == 0:
        g.report("Qwen2.5 token 实算", "已跳过（--recount-sample 0）")

    g.hard("无控制字符/异常分隔符", not ctrl_bad, str(ctrl_bad))
    if added_ctrl_tokens:
        g.hard("无未中性化 Qwen 控制 token", not qwen_ctrl_bad, str(qwen_ctrl_bad))

    g.hard(
        "§8/§9 全字段无明文 PII/凭据（含 meta）",
        not pii,
        "、".join(f"{k}×{v}" for k, v in pii.items()),
    )
    g.hard("非版权署名匿名化（清单及文档署名语境）", not attribution_records,
           f"{attribution_records} 条；定位示例 {attribution_bad}")
    g.report("PR 历史记录占正文 ≥85% 且零源码变更（共享组装规则判退）",
           f"{pr_history_records} 条；定位示例 {pr_history_bad}")
    g.report("PR 纯测试数据或下载索引表残留（从成品重读）",
           f"{pr_test_data_records} 条；定位示例 {pr_test_data_bad}")
    _eg_fmt = lambda c: "; ".join(f"{k}×{v} 例如 {overmask_eg.get(k, '')}" for k, v in c.items())
    g.hard("反向闸门：脱敏未误伤源码常量（不可伪造锚）", not overmask, _eg_fmt(overmask))
    g.report("反向闸门观察项（歧义占位符，不判红）", _eg_fmt(overmask_obs) if overmask_obs else "无")

    # Duplicate rate & business identity uniqueness
    total_checked = n + also_records
    dup_rate = (exact_dup / float(total_checked)) if total_checked else 0.0
    g.hard(
        f"输入目录正文精确重复率 ≤{max_dup_rate * 100:.0f}%（实算 {dup_rate * 100:.3f}%）",
        dup_rate <= max_dup_rate,
        f"{exact_dup} 条重复 / {total_checked}",
    )
    if grouped:
        incomplete = {project: dict(counts) for project, counts in group_counts.items()
                      if counts['repo'] != 1 or counts['pr'] < 1}
        g.hard("同仓整组结构（唯一整仓及至少一条 PR）", bool(group_counts) and not incomplete, str(incomplete))
        g.hard("同仓禁止跨批追加", not set(group_counts).intersection(prior_projects),
               str(sorted(set(group_counts).intersection(prior_projects))))
        g.hard("客户正文 ID 全局唯一", exact_dup == 0, f"冲突 {exact_dup} 条")
        g.report("同仓收录范围", "成品仅核组结构。截止时点、收口原因与入选成员由内部原件和业务账复验。")
    g.hard("跨批业务身份唯一性（repo/PR）", not biz_dup, str(biz_dup))

    # Language limits apply to this batch only. Historical inputs only extend deduplication.
    limit = Fraction(str(max_lang_share))
    top_prog, count = prog_lang_counts.most_common(1)[0] if prog_lang_counts else ("无", 0)
    g.hard(
        f"单一编程语言占比 ≤{max_lang_share * 100:.0f}%（全批分母）",
        n > 0 and count * limit.denominator <= n * limit.numerator,
        f"{top_prog} {count}/{n}",
    )
    programming_total = sum(prog_lang_counts.values())
    g.report("单一编程语言占比（仅编程分母，观察）",
             f"{top_prog} {count}/{programming_total}" if programming_total else "无编程语言样本")

    # 5. Companion File Content Checks
    if detected_fmt == "customer":
        mp = _resolve_companion(d, "metadata.csv")
        if mp:
            kv = {}
            with open(mp, encoding="utf-8-sig", newline="") as fh:
                for row in csv.reader(fh):
                    if len(row) >= 2:
                        kv[row[0]] = row[1]
            need_exact = ["总样本条数", "总磁盘存储空间", "每条数据平均Token数", "总Tokens量", "隐私匿名化处理策略"]
            need_prefix = {
                "各编程语言/文档格式数量及占比": "语言/格式[",
                "各数据源渠道分布": "数据源渠道[",
                "各技术领域细分数量": "技术领域[",
                "全局重复率检测结果": "全局文本重复率(",
            }
            miss = [k for k in need_exact
                    if not any((kk == k or kk.startswith(k + "(")) and kv[kk].strip() for kk in kv)]
            miss += [nm for nm, pre in need_prefix.items() if not any(kk.startswith(pre) and kv[kk].strip() for kk in kv)]
            g.hard("§10 metadata.csv 含规范列明的统计维度", not miss, ("缺 " + "、".join(miss)) if miss else f"维度齐全（{len(kv)} 行）")

            decl_n = _parse_int(kv.get("总样本条数", ""))
            g.hard("metadata.csv 总样本条数与实际一致", decl_n == n, f"声明 {decl_n} / 实际 {n}")

            if "总磁盘存储空间(字节)" in kv:
                decl_bytes = _parse_int(kv["总磁盘存储空间(字节)"])
                g.hard("metadata.csv 总磁盘存储空间(字节) 与实际一致", decl_bytes == jsonl_bytes, f"声明 {decl_bytes} / 实际 {jsonl_bytes}")

            if "总Tokens量" in kv:
                decl_tok = _parse_int(kv["总Tokens量"])
                g.hard("metadata.csv 总Tokens量 与实际一致", decl_tok == tok_sum, f"声明 {decl_tok} / 实际 {tok_sum}")

            if "每条数据平均Token数" in kv and n > 0:
                raw_mean = re.sub(r"[,\s]", "", (kv["每条数据平均Token数"] or "").strip())
                try:
                    decl_mean = float(raw_mean)
                    exp_mean = tok_sum / float(n)
                    mean_ok = math.isfinite(decl_mean) and abs(decl_mean - exp_mean) <= 1.0
                except ValueError:
                    decl_mean = None
                    exp_mean = tok_sum / float(n)
                    mean_ok = False
                g.hard("metadata.csv 每条数据平均Token数 与实际一致", mean_ok, f"声明 {decl_mean} / 实际 {exp_mean:.2f}")

            if "单条Token区间" in kv and n > 0:
                rng = _parse_range(kv["单条Token区间"])
                g.hard("metadata.csv 单条Token区间 与实际一致", rng == (tok_min, tok_max), f"声明 {rng} / 实际 {(tok_min, tok_max)}")

            # Compare reported counts and shares, never rank platforms or domains.
            line_counts = {"PR" if k == "pull-request" else "Repo": v for k, v in asm_counts.items()}
            dim_mismatches = []
            for label, counts in (("语言/格式", lang_counts), ("技术领域", dom_counts),
                                  ("数据源渠道", source_counts), ("产线", line_counts),
                                  ("数据类型", typ_counts), ("组织方式", asm_counts)):
                entries = {key: value for key, value in kv.items() if key.startswith(label + "[")}
                if not entries and label not in ("语言/格式", "技术领域", "数据源渠道"):
                    continue
                share = label not in ("技术领域", "组织方式")
                if len(entries) != len(counts):
                    dim_mismatches.append(label)
                    continue
                for name, number in counts.items():
                    key = f"{label}[{name}] 条数" + ("/占比" if share else "")
                    value, _, pct = entries.get(key, "").partition("/")
                    if _parse_int(value) != number or (share and not _matches_percent(pct, number, n)):
                        dim_mismatches.append(key)
            rate = kv.get("全局文本重复率(精确层 sha256)")
            if rate is not None and not _matches_percent(rate, primary_exact_dup, n):
                dim_mismatches.append("精确重复率")
            g.hard("metadata.csv 分项分布与 JSONL 实算一致", not dim_mismatches,
                   "全部一致" if not dim_mismatches else "不一致 " + "、".join(dim_mismatches[:6]))

        qp = _resolve_companion(d, "qc_report.md")
        if qp:
            with open(qp, encoding="utf-8-sig") as fh:
                g.hard("质检抽检报告非空", any(line.strip() for line in fh))

        rp = _resolve_companion(d, "README.md")
        if rp:
            with open(rp, encoding="utf-8") as fh:
                rb = fh.read()
            rmiss = [k for k in ("来源", "加工过程") if k not in rb]
            g.hard("§9 README 说明了来源与加工过程", not rmiss, ("缺 " + "、".join(rmiss)) if rmiss else "两项齐")
            have_files = sorted(
                f for f in os.listdir(d)
                if os.path.isfile(os.path.join(d, f)) and not f.endswith((".bak", ".tmp"))
            )
            unlisted = [f for f in have_files if f not in rb]
            g.report("README 文件清单",
                   ("未列出：" + "、".join(unlisted)) if unlisted else f"{len(have_files)} 个文件逐个对上")
    else:
        mp = os.path.join(d, "metadata.csv")
        if os.path.isfile(mp):
            meta_rows = []
            with open(mp, encoding="utf-8-sig", newline="") as fh:
                reader = csv.DictReader(fh)
                if not reader.fieldnames or set(reader.fieldnames) != {"dimension", "category", "metric", "value", "unit", "note"}:
                    g.hard("内部 metadata.csv 表头正确", False, f"实际表头：{reader.fieldnames}")
                else:
                    meta_rows = list(reader)
                    g.hard("内部 metadata.csv 有统计记录", bool(meta_rows))
            if meta_rows:
                lookup = {(r["dimension"], r["category"], r["metric"]): r["value"] for r in meta_rows}
                overall_cat = next((r["category"] for r in meta_rows if r["dimension"] == "overall"), "")
                mismatches = []
                exp_overall = {
                    ("overall", overall_cat, "rows"): str(n),
                    ("overall", overall_cat, "parts"): str(len(parts)),
                    ("overall", overall_cat, "file_bytes"): str(jsonl_bytes),
                    ("overall", overall_cat, "total_tokens"): str(tok_sum),
                    ("overall", overall_cat, "min_tokens"): str(tok_min or 0),
                    ("duplicate", overall_cat, "exact_duplicate_excess"): str(primary_exact_dup),
                }
                for key, exp_val in exp_overall.items():
                    if lookup.get(key) != exp_val:
                        mismatches.append(f"{key[2]}: {lookup.get(key)} != {exp_val}")
                try:
                    mean_val = float(lookup.get(("overall", overall_cat, "mean_tokens"), "nan"))
                    exp_mean = (tok_sum / float(n)) if n else 0.0
                    if not math.isfinite(mean_val) or abs(mean_val - exp_mean) > 1e-2:
                        mismatches.append(f"mean_tokens: {mean_val} != {exp_mean:.2f}")
                except ValueError:
                    mismatches.append("mean_tokens invalid")
                try:
                    dup_v = float(lookup.get(("duplicate", overall_cat, "exact_duplicate_rate"), "nan"))
                    exp_dr = (primary_exact_dup / float(n)) if n else 0.0
                    if not math.isfinite(dup_v) or abs(dup_v - exp_dr) > 1e-6:
                        mismatches.append(f"exact_duplicate_rate: {dup_v} != {exp_dr}")
                except ValueError:
                    mismatches.append("exact_duplicate_rate invalid")

                dim_actual = {
                    "language": lang_counts,
                    "domain": dom_counts,
                    "source": source_counts,
                    "project": project_counts,
                    "line": asm_counts,
                    "type": typ_counts,
                    "is_truncated": trunc_counts,
                }
                for dim, actual_counter in dim_actual.items():
                    csv_counts = {
                        r["category"]: r["value"]
                        for r in meta_rows
                        if r["dimension"] == dim and r["metric"] == "count"
                    }
                    exp_counts = {str(k): str(v) for k, v in actual_counter.items()}
                    if csv_counts != exp_counts:
                        mismatches.append(f"{dim} count mismatch")
                    csv_shares = {
                        r["category"]: r["value"]
                        for r in meta_rows
                        if r["dimension"] == dim and r["metric"] == "share"
                    }
                    if csv_shares and n > 0:
                        for cat, cnt in actual_counter.items():
                            raw_s = csv_shares.get(str(cat))
                            try:
                                if raw_s is None or abs(float(raw_s) - (cnt / float(n))) > 1e-6:
                                    mismatches.append(f"{dim}[{cat}] share mismatch")
                            except ValueError:
                                mismatches.append(f"{dim}[{cat}] share invalid")
                g.hard("内部 metadata.csv 指标与 JSONL 实算一致", not mismatches, "; ".join(mismatches[:6]))

        rp = os.path.join(d, "README.md")
        if os.path.isfile(rp):
            with open(rp, encoding="utf-8") as fh:
                rb = fh.read()
            ok_readme = bool(rb.strip()) and ("来源" in rb or "GitHub" in rb) and ("加工" in rb or "清洗" in rb)
            g.hard("内部 README.md 非空且说明来源与清洗过程", ok_readme, f"{len(rb)} 字符")

        qp = os.path.join(d, "质检抽检报告.md")
        if os.path.isfile(qp):
            has_count = False
            with open(qp, encoding="utf-8") as fh:
                for line in fh:
                    has_count |= bool(re.search(rf"(?<!\d){n}\s*条", line))
                    primary_ids.difference_update(_REPORT_ID_RE.findall(line))
            g.hard("内部 质检抽检报告.md 非空且关联实算条数与全部样本 ID", has_count and not primary_ids,
                   f"row_count={has_count}, 缺样本ID={len(primary_ids)}")
            with open(qp, encoding="utf-8") as fh:
                report_text = fh.read()
            g.hard("内部报告含 §8 批次监测栏位（观察披露）", "## 批次监测（文档二 §8" in report_text,
                   "含 §8 观察项" if "## 批次监测（文档二 §8" in report_text else "缺 §8 批次监测")

    # 6. Summary Reports
    g.report("核验范围", "仅核输入目录。精确重复率不含近重，许可、原件、抽检与采购验收须另核。")
    g.report("规模", f"{n:,} 条 / {tok_sum:,} token / {text_bytes / 1e9:.4f} GB 正文 / {len(parts)} 个分片")
    if n:
        g.report("token 均值与区间", f"均值 {tok_sum // n:,}，区间 {tok_min:,} – {tok_max:,}")
    g.report("平台与产线", f"渠道={dict(source_counts)} / 产线={dict(asm_counts)}")
    g.report("编程语言分布", dict(prog_lang_counts.most_common(10)))
    g.report("文档格式分布（不计入 80% 上限）", dict(doc_format_counts.most_common(10)) or "无")
    g.report("配置/数据格式分布（不计入 80% 上限）", dict(config_format_counts.most_common(10)) or "无")
    g.report("数据类型分布", dict(typ_counts))
    g.report("技术领域 top10", dict(dom_counts.most_common(10)))
    g.report("许可/版权线索", f"线索={dict(license_clues) or '无'} / 版权行={copyright_lines} / 非空author={non_null_authors}")
    g.report("耗时", f"{time.time() - t0:.2f}s")

    summary = {
        "directory": d,
        "format": detected_fmt,
        "records": n,
        "also_records": also_records,
        "parts": len(parts),
        "jsonl_bytes": jsonl_bytes,
        "text_bytes": text_bytes,
        "total_tokens": tok_sum,
        "min_tokens": tok_min,
        "max_tokens": tok_max,
        "recounted": recounted,
        "shape_observations": shape_observations,
        "attribution_records": attribution_records,
        "attribution_examples": attribution_bad,
        "pr_history_records": pr_history_records,
        "pr_history_examples": pr_history_bad,
        "pr_test_data_records": pr_test_data_records,
        "pr_test_data_examples": pr_test_data_bad,
        "primary_exact_duplicates": primary_exact_dup,
        "exact_duplicates": exact_dup,
        "failed_count": len(g.failed),
        "failed_gates": [r[1] for r in g.failed],
        "programming_languages": dict(prog_lang_counts),
        "document_formats": dict(doc_format_counts),
        "config_formats": dict(config_format_counts),
        "domains": dict(dom_counts),
        "types": dict(typ_counts),
        "assembly_methods": dict(asm_counts),
    }
    return g, summary


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="独立核验交付文件，无需 MySQL 或参考包")
    ap.add_argument("--internal", action="store_true", help="历史内部诊断，明确关闭正式整组校验")
    ap.add_argument("--dir", required=True, help="交付目录")
    ap.add_argument("--also", action="append", default=[], help="附加对比目录（跨批查重与业务身份唯一性）")
    ap.add_argument("--format", choices=("auto", "customer", "internal"), default="auto")
    ap.add_argument("--dataset-dir", default="03_native_code_longtext", help="客户格式交付目录期望末级名")
    ap.add_argument("--min-tok", type=int, default=32000)
    ap.add_argument("--max-bytes", type=int, default=16 * 1024 * 1024, help="PR 正文上限；Repo 无正文上限")
    ap.add_argument("--min-bpt", type=float, default=2.5)
    ap.add_argument("--max-dup-rate", type=float, default=0.02)
    ap.add_argument("--max-lang-share", type=float, default=0.80)
    ap.add_argument("--recount-sample", type=float, default=0.02)
    ap.add_argument("--recount-all", action="store_true", help="等价于 --recount-sample 1.0")
    ap.add_argument("--qwen-tokenizer", default="")
    ap.add_argument("--seed", type=int, default=20261012)
    ap.add_argument("--report", default="", help="输出 Markdown 报告路径")
    ap.add_argument("--json-report", default="", help="输出 JSON 报告路径")
    args = ap.parse_args(argv)

    recount_sample = 1.0 if args.recount_all else args.recount_sample
    g, summary = verify_directory(
        args.dir,
        also_dirs=args.also,
        fmt=args.format,
        dataset_dir=args.dataset_dir,
        min_tok=args.min_tok,
        max_bytes=args.max_bytes,
        min_bpt=args.min_bpt,
        max_dup_rate=args.max_dup_rate,
        max_lang_share=args.max_lang_share,
        recount_sample=recount_sample,
        qwen_tokenizer=args.qwen_tokenizer,
        seed=args.seed,
        grouped=not args.internal,
    )

    body = g.render_markdown()
    print(body)
    nf = len(g.failed)
    tail = f"\n{nf} 项文件检查未通过。\n" if nf else "\n输入文件检查通过。此结果不代表全局去重或采购验收通过。\n"
    print(tail)

    if args.report:
        with open(args.report, "w", encoding="utf-8") as fh:
            fh.write("# 原生代码长文 · 交付文件复验报告\n\n")
            fh.write(f"目录：`{os.path.abspath(args.dir)}`\n\n")
            fh.write(body + "\n" + tail)
    if args.json_report:
        payload = dict(summary, gates=[
            {"kind": k, "name": nm, "ok": ok, "detail": dt}
            for k, nm, ok, dt in g.rows
        ])
        with open(args.json_report, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, ensure_ascii=False, indent=2)

    return 1 if nf else 0


if __name__ == "__main__":
    sys.exit(main())
