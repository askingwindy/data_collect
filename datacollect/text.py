"""Conservative raw-code processing. Pending semantic reviews are never marked passed."""
import re
from collections import Counter

from tokenizers import Tokenizer


class CounterTokens:
    def __init__(self, path):
        self.tokenizer = Tokenizer.from_file(str(path))
        self.tokenizer.no_truncation()
        self.tokenizer.no_padding()

    def count(self, text):
        return len(self.tokenizer.encode(text, add_special_tokens=False).ids)


def length_status(count):
    if count < 32000:
        return 'rejected'
    if count < 32768:
        return 'boundary'
    return 'pending_review'


EMAIL = re.compile(r'(?<![\w.+-])[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}(?![\w-]|\.[A-Za-z0-9])')
# Require contact context. A bare foo_at_bar_dot_baz can be a source identifier.
CONTACT = re.compile(
    r'(?P<label>(?<!\w)\(|\b(?:contact|e-?mail):[ \t]*)'
    r'(?P<user>[a-z0-9._%+-]+?)_at_(?P<domain>[a-z0-9.-]+(?:_dot_[a-z0-9-]+)*)'
    r'_dot_(?P<tld>[a-z]{2,})(?![\w-])', re.I | re.ASCII
)


def has_email(value):
    return bool(EMAIL.search(value) or CONTACT.search(value))


# Context is required for number-like privacy candidates; ordinary code constants stay intact.
LABELLED = re.compile(
    r"""(?i)(?P<label>\b(?:phone|mobile|telephone|id_card|bank_card)\b[ \t]*"""
    r"""(?:[:=][ \t]*['"]|:[ \t]*|=[ \t]*(?=\+?[0-9]{7,19}X?[ \t]*(?:[\n,#]|$))))"""
    r"""(?P<value>\+?[0-9][0-9 ()-]{4,35}[0-9X])(?![\w-])"""
)
SOCIAL_LITERAL = re.compile(
    r"""(?i)(?P<label>\bsocial_account[ \t]*(?:[:=][ \t]*['"]|:[ \t]*(?=@)))"""
    r"""(?P<value>@?[\w.-]{3,40})(?![\w@.-])"""
)


def clean(raw):
    text = raw.decode('utf-8-sig', errors='strict').replace('\r\n', '\n').replace('\r', '\n')
    if not text.strip() or '\x00' in text or '\ufffd' in text:
        raise ValueError('Empty, binary or replacement-character text')
    if text.lstrip().lower().startswith(('<!doctype html', '<html', 'version https://git-lfs.github.com/spec/')):
        raise ValueError('HTML or Git LFS pointer, not the native raw file')
    replacements = {}
    counts = Counter()

    def replace(value, category):
        key = (category, value)
        if key not in replacements:
            counts[category] += 1
            replacements[key] = f'ANON_{category.upper()}_{counts[category]}'
        return replacements[key]

    for pattern in (LABELLED, SOCIAL_LITERAL):
        text = pattern.sub(lambda m: m['label'] + replace(m['value'], 'labelled_identifier'), text)
    def contact_alias(match):
        domain = re.sub(r'_dot_', '.', match['domain'], flags=re.I)
        address = f"{match['user']}@{domain}.{match['tld']}"
        return match['label'] + replace(address, 'email')

    text = CONTACT.sub(contact_alias, text)
    text = EMAIL.sub(lambda m: replace(m.group(), 'email'), text)
    return text, {'normalization': 'UTF-8, BOM removed, CRLF/CR to LF; indentation preserved',
                  'denoising': 'raw file: no navigation extraction; reject HTML/LFS/binary',
                  'anonymized_unique_values': dict(counts),
                  'pending': ['unlabelled phone/identity/bank/social identifiers',
                              'code semantics and attribution after anonymization',
                              'prohibited content, depth, rights, dependencies, near duplicates']}


def same_text(left, right):
    return left == right
