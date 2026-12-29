"""Default-path text normalization and post-cleaning measurement.

This module deliberately does not require the optional reference pack. Source-file
content remains byte-faithful except for format normalization; platform/prose
entities are decoded only by clean_prose() in the discussion path.
"""
import json
import os
from pathlib import Path
import re

_EXOTIC_DROP = ("\ufeff", "\u200b", "\u200c", "\u200d", "\u2060")
_EXOTIC_TO_NL = ("\u0085", "\u2028", "\u2029", "\x0b", "\x0c")
_EXOTIC_TO_SP = ("\u00a0", "\u2007", "\u202f", "\u205f", "\u2000", "\u2001",
                 "\u2002", "\u2003", "\u2004", "\u2005", "\u2006", "\u2008", "\u2009", "\u200a")
_ANSI = re.compile(r"\x1b\[[0-9;?]*[ -/]*[@-~]")
_CTRL_DROP = re.compile(r"[\x00-\x08\x0e-\x1f\x7f]")
CTRL = re.compile(r"[\x00-\x08\x0e-\x1f\x7f]")
EXOTIC = re.compile("[" + "".join(_EXOTIC_TO_NL) + "".join(_EXOTIC_TO_SP) + "".join(_EXOTIC_DROP) + "]")


def clean_text(text):
    """The non-reference canonical form (newlines, spaces, controls, trailing whitespace)."""
    text = text.replace("\r\n", "\n").replace("\r", "\n")
    for value in _EXOTIC_DROP:
        text = text.replace(value, "")
    for value in _EXOTIC_TO_NL:
        text = text.replace(value, "\n")
    for value in _EXOTIC_TO_SP:
        text = text.replace(value, " ")
    text = _ANSI.sub("", text)
    text = text.translate({0x0b: "\n", 0x0c: "\n"})
    text = _CTRL_DROP.sub("", text)
    text = "\n".join(line.rstrip() for line in text.split("\n"))
    text = re.sub(r"\n{4,}", "\n\n\n", text)
    return text.lstrip("\n").rstrip("\n") + "\n"


def normalize_chars(text):
    """The zero-width / line-separator subset safe to apply before anonymization."""
    text = text.replace("\r\n", "\n").replace("\r", "\n")
    for value in _EXOTIC_DROP:
        text = text.replace(value, "")
    for value in _EXOTIC_TO_NL:
        text = text.replace(value, "\n")
    for value in _EXOTIC_TO_SP:
        text = text.replace(value, " ")
    return text


def profile_for_meta(meta):
    source = (meta or {}).get('source') or ''
    if 'Stack Overflow' in source or 'GitHub Issue' in source or 'Stack Exchange' in source:
        return 'platform'
    if ((meta or {}).get('primary_language') or '').lower() in ('markdown', 'text', 'rst'):
        return 'prose'
    return 'code'


def format_issues(text, profile='code'):
    bad = {}
    if clean_text(text) != text:
        bad['clean_not_idempotent'] = 1
    if '\r' in text:
        bad['crlf'] = text.count('\r')
    if EXOTIC.search(text):
        bad['exotic_separator'] = len(EXOTIC.findall(text))
    if not text.endswith('\n') or text.endswith('\n\n'):
        bad['trailing_newline'] = 1
    if re.search(r'\n{4,}', text):
        bad['blank_run'] = len(re.findall(r'\n{4,}', text))
    if profile == 'platform' and '\xa0' in text:
        bad['nbsp'] = text.count('\xa0')
    return bad


NEUT_MARK = "#NEUTRALIZED"
_CTRL_TOKENS = None
_FALLBACK_CTRL_TOKENS = (
    "<|object_ref_start|>", "<|object_ref_end|>", "<|box_start|>", "<|box_end|>",
    "<|quad_start|>", "<|quad_end|>", "<|vision_start|>", "<|vision_end|>",
    "<|vision_pad|>", "<|image_pad|>", "<|video_pad|>", "<|fim_prefix|>",
    "<|fim_middle|>", "<|fim_suffix|>", "<|fim_pad|>", "<|repo_name|>",
    "<|file_sep|>", "<|endoftext|>", "<|im_start|>", "<|im_end|>",
)


def ctrl_tokens():
    """Return literal added_tokens from the configured Qwen2.5 tokenizer (longest first)."""
    global _CTRL_TOKENS
    if _CTRL_TOKENS is not None:
        return _CTRL_TOKENS
    candidates = []
    env_tok = os.getenv("QWEN_TOKENIZER", "").strip()
    if env_tok:
        candidates.append(Path(env_tok))
    candidates.append(Path(__file__).resolve().parent.parent / "work/models/qwen2.5.json")
    for path in candidates:
        if path.is_file():
            try:
                data = json.loads(path.read_text(encoding="utf-8"))
                tokens = [t.get("content") for t in (data.get("added_tokens") or []) if t.get("content")]
                if tokens:
                    _CTRL_TOKENS = tuple(sorted(set(tokens), key=len, reverse=True))
                    return _CTRL_TOKENS
            except (OSError, ValueError):
                pass
    _CTRL_TOKENS = tuple(sorted(set(_FALLBACK_CTRL_TOKENS), key=len, reverse=True))
    return _CTRL_TOKENS


def neutralize_ctrl(text):
    """Neutralize literal Qwen2.5 special control tokens (idempotent, reversible)."""
    if "<" not in text:
        return text
    for token in ctrl_tokens():
        if token not in text:
            continue
        rep = (token[:-1] + NEUT_MARK + ">") if token.endswith(">") else (token + NEUT_MARK)
        text = text.replace(token, rep)
    return text


def neutralize_all(obj):
    if isinstance(obj, str):
        return neutralize_ctrl(obj)
    if isinstance(obj, list):
        return [neutralize_all(x) for x in obj]
    if isinstance(obj, dict):
        return {k: neutralize_all(v) for k, v in obj.items()}
    return obj
