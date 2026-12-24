"""Default-path text normalization and post-cleaning measurement.

This module deliberately does not require the optional reference pack. Source-file
content remains byte-faithful except for format normalization; platform/prose
entities are decoded only by clean_prose() in the discussion path.
"""
import html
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


# conservative set for discussion prose; keep &amp;/&lt;/&gt; examples as they
# are overwhelmingly code literals in comments and issue bodies.
_HTML_ENTITY = re.compile(r"&(?:#\d+|#x[0-9a-fA-F]+|quot|apos|nbsp|mdash|ndash|hellip|"
                          r"rsquo|lsquo|ldquo|rdquo|middot|bull|copy|reg|times);")
_MAIL_FOOTER = re.compile(r"(?i)you are receiving this because|reply to this email directly|"
                          r"view it on github\b|(?:or )?mute the thread|notifications/unsubscribe-auth|"
                          r"email_source=notifications|email_token=")
_MAIL_REPLY = re.compile(r"(?m)^\s*(?:On .{1,500} wrote[:：]|在.{1,500}写道[:：]|"
                         r"-{2,}\s*Original Message\s*-{2,}|From:\s*.+)$", re.I)
_BOT = re.compile(r"(?im)^\*\*(?:gopherbot|dependabot(?:\[bot\])?|codecov(?:-commenter|\[bot\])?|"
                  r"k8s-ci-robot|github-actions(?:\[bot\])?|renovate(?:\[bot\])?|"
                  r"stale(?:\[bot\])?|coveralls|[A-Za-z0-9_.-]+\[bot\])\*\* \(")
_IMG = re.compile(r"\[?!\[[^\]\n]*\](?:\([^)\n]*\)|\[\d+\])(?:\]?(?:\([^)\n]*\)|\[\d+\]))?")
_TAG = re.compile(r"</?(?:html|head|body|div|span|p|article|main|section|br|nav|footer|header|"
                  r"table|tr|td|th|ul|ol|li|pre|code)\b[^>]*>", re.I)


def profile_for_meta(meta):
    source = (meta or {}).get('source') or ''
    if 'Stack Overflow' in source or 'GitHub Issue' in source or 'Stack Exchange' in source:
        return 'platform'
    if ((meta or {}).get('primary_language') or '').lower() in ('markdown', 'text', 'rst'):
        return 'prose'
    return 'code'


def residual_noise(text, profile='code'):
    hits = {
        'control_char': len(CTRL.findall(text)),
        'exotic_separator': len(EXOTIC.findall(text)),
        'crlf': text.count('\r'),
        'trailing_space': len(re.findall(r'(?m)[ \t]+$', text)),
    }
    if profile == 'platform':
        hits.update({
            'html_entity': len(_HTML_ENTITY.findall(text)),
            'mail_footer': len(_MAIL_FOOTER.findall(text)),
            'mail_reply_header': len(_MAIL_REPLY.findall(text)),
            'bot_notice': len(_BOT.findall(text)),
            'image_placeholder': len(_IMG.findall(text)),
            'html_tag': len(_TAG.findall(text)),
            'nbsp': text.count('\xa0'),
        })
    return {k: v for k, v in hits.items() if v}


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


def measure_cleaning_status(meta, text, *, deduplicated):
    profile = profile_for_meta(meta)
    return dict(deduplicated=bool(deduplicated), denoised=not residual_noise(text, profile),
                format_normalized=not format_issues(text, profile))
