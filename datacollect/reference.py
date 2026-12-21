"""Shared customer checks. The supplied pack and Qwen tokenizer stay outside Git."""
from functools import lru_cache
from importlib import import_module
from importlib.util import module_from_spec, spec_from_file_location
import os
from pathlib import Path
import sys


@lru_cache(maxsize=1)
def _load():
    # Load relative imports in a private namespace, without shadowing pipeline.py.
    root = os.environ['DATACOLLECT_REFERENCE_PACK']
    tokenizer = os.getenv('QWEN_TOKENIZER', '')
    if not Path(tokenizer).is_file():
        raise ValueError('Set QWEN_TOKENIZER to the local tokenizer JSON')
    location = Path(root).resolve() / 'pipeline' / '__init__.py'
    if not location.is_file():
        raise ValueError('DATACOLLECT_REFERENCE_PACK must point to the supplied pr_pack or repo_pack')
    spec = spec_from_file_location('_native_checks', location)
    package = module_from_spec(spec)
    sys.modules[spec.name] = package
    spec.loader.exec_module(package)
    gate = import_module(spec.name + '.gate')
    if Path(gate.__file__).resolve().parent != location.parent:
        raise ValueError('Use a new process when changing the supplied checking package')
    gate.C.ctrl_tokens()
    return root, tokenizer, gate


def checks():
    root = os.getenv('DATACOLLECT_REFERENCE_PACK')
    if root:
        # The supplied modules cache both the tokenizer and its control tokens.
        loaded, tokenizer, gate = _load()
        if (root, os.getenv('QWEN_TOKENIZER', '')) != (loaded, tokenizer):
            raise ValueError('Use a new process when changing the reference pack or tokenizer')
        return gate


def record_issue(gate, text, meta, part_sizes, size):
    if size > gate.MAX_RECORD_BYTES:
        return 'record_too_big'
    # PR parts also include discussions, patches and commits. Only post-files count.
    # After key-omission checks run in assembly, <2 post-files on a PR is a review
    # hint rather than a hard reject so single-file, doc-only and delete-only PRs
    # are judged on completeness, logic and length.
    pr = meta['assembly']['method'] == 'pull-request'
    count = max(2, len(part_sizes)) if pr else max(1, len(part_sizes))
    reason = gate.pre_reject(text, 'repo', count, meta['primary_language'], min_tok=32000,
                             part_sizes=() if pr else part_sizes, measure='bytes')
    if not reason and len(text) > gate.JUDGE_SCAN:
        reason = gate.Q.record_reject(text, 'repo', count, meta['primary_language'])
    if reason:
        return reason
    return gate.sampled_density_reject(text, min_bpt_sampled=gate.MIN_BPT_SAMPLED,
                                       over_bytes=gate.SAMPLE_OVER, slice_bytes=gate.SAMPLE_SLICE)


def measured(meta, text, *, deduplicated):
    gate = checks()
    return gate.NZ.cleaning_status(text, gate.NZ.profile_for_meta(meta), deduplicated=deduplicated)


def mask(value, gate):
    """Preserve technical filenames such as icon@2x.png, including in blob URLs."""
    from .text import EMAIL, _artifact_path
    masked = gate.C.mask_pii(value)
    if masked == value or '@' not in value:
        return masked
    parts, start = [], 0
    for match in EMAIL.finditer(value):
        if _artifact_path(value, match):
            parts.extend((masked[start:match.start()], match.group()))
            start = match.end()
    return ''.join(parts) + masked[start:]
