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


EMAIL = re.compile(r'(?<![\w.+-])[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}(?![\w.-])')
# Context is required for number-like privacy candidates; ordinary code constants stay intact.
LABELLED = re.compile(r'(?i)(?P<label>\b(?:phone|mobile|telephone|id_card|bank_card|social_account)\b\s*[:=]\s*[\'\"]?)(?P<value>\+?[\w@. -]{5,40})')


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

    text = EMAIL.sub(lambda m: replace(m.group(), 'email'), text)
    text = LABELLED.sub(lambda m: m['label'] + replace(m['value'], 'labelled_identifier'), text)
    return text, {'normalization': 'UTF-8, BOM removed, CRLF/CR to LF; indentation preserved',
                  'denoising': 'raw file: no navigation extraction; reject HTML/LFS/binary',
                  'anonymized_unique_values': dict(counts),
                  'pending': ['unlabelled phone/identity/bank/social identifiers',
                              'code semantics and attribution after anonymization',
                              'prohibited content, depth, rights, dependencies, near duplicates']}


def same_text(left, right):
    return left == right
