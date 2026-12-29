"""File-based engineering boundaries for grouped repository collection.

This is a source-unit check, independent of token length. Documentation in an
engineering project remains eligible; a documentation-only PR does not.
"""
from pathlib import PurePosixPath
import re

from .source_filter import language_for, language_category, language_needs_text, path_reason

class SourceRejected(ValueError):
    """Confirmed source-unit rejection, not a retrieval failure to retry."""
    def __init__(self, reason, message=None):
        super().__init__(message or reason)
        self.reason = reason


# These directories describe the role of the material, not the repository name.
_STUDY = re.compile(r'(?i)^(?:lessons?|tutorials?|exercises?|homework|interviews?|'
                    r'leetcode|chapters?|assignments?|study[-_]?notes?|research[-_]?notes?|'
                    r'experiments?|notebooks?|labs?|实验|学习|面试|笔记)(?:[-_\d].*)?$')
_AUXILIARY = {'docs', 'doc', 'documentation', 'examples', 'example', 'samples', 'sample',
              'tests', 'test', 'testing', 'benchmarks', 'benchmark', '.github'}
_MANIFESTS = {'pyproject.toml', 'setup.py', 'setup.cfg', 'cargo.toml', 'go.mod', 'package.json',
              'pom.xml', 'build.gradle', 'build.gradle.kts', 'cmakelists.txt', 'makefile',
              'meson.build', 'configure.ac', 'mix.exs', 'gemfile', 'composer.json', 'build.zig'}


def documentation_path(path):
    if path.lower().endswith('.ipynb'):
        return False
    language = language_for(path)
    # Docs directory may contain an actual runtime module; classify that as code.
    return bool(language and language_category(language) == 'document')


def learning_collection_evidence(introductions, product):
    """Require stated teaching/collection purpose plus independent example roots.

    A real product with tutorials and examples is still engineering. Neither a
    repository name, an examples directory nor file size establishes this rule.
    """
    purpose = re.compile(
        r'(?i)\b(?:collection|compilation)\s+of\s+(?:(?:[a-z]+|and|&)\s+){0,6}'
        r'(?:algorithms?|design patterns?|(?:type|coding|programming) (?:challenges|exercises)|examples?)\b|'
        r'\b(?:algorithms?|design patterns?)\s+(?:and\s+data structures?\s+)?'
        r'(?:implemented|implementations?|examples?|for (?:learning|educational))\b|'
        r'\bsample codes? for\s+(?:\w+\s+){0,4}design patterns?\b|'
        r'\blearn(?:ing)?\s+[a-z+#.]+\s+(?:by|with)\s+(?:writing\s+)?tests\b|'
        r'\b(?:type|coding|programming)\s+challenges\s+(?:to|for)\s+(?:learn|practice|help)\b')
    teaching = re.compile(r'(?i)\beducat\w*|\blearn\w*|\bteach\w*|\bsample codes?\b|'
                          r'\b(?:type|coding|programming) challenges\b|\bpractice\b|\bstudy\b')
    matched = [path for path, intro in introductions if purpose.search(intro) and teaching.search(intro)]
    if not matched:
        return None
    roots = {PurePosixPath(path).parts[0].lower() for path in product if '/' in path}
    # Product source roots and a root executable contradict the interpretation
    # of a tree as independent lessons. Keep their ordinary engineering review.
    if roots & {'src', 'lib', 'app', 'apps', 'pkg', 'cmd', 'internal', 'server', 'client'}:
        return None
    standalone = [path for path in product if '/' not in path and PurePosixPath(path).stem.lower()
                  in {'main', 'index', 'app', 'server', 'client'} and not path.lower().endswith('.d.ts')]
    if standalone:
        return None
    if len(roots) < 2 and not roots & {'questions', 'challenges', 'exercises', 'lessons', 'chapters'}:
        return None
    return dict(readme_paths=matched, independent_source_roots=sorted(roots))


def repository_evidence(files, *, body_for=None):
    """Assess complete retained file inventory; never infer eligibility from name/stars."""
    code, product, study, manifests, tests, config_data = [], [], [], [], [], []
    paths, introductions = [], []
    notebooks = []
    for entry in files:
        path = entry['path']
        if entry.get('why') or path_reason(path) or entry.get('mode') in ('120000', '160000'):
            continue
        paths.append(path)
        def body():
            return (body_for(path) if body_for is not None else entry.get('text')) or ''
        if '/' not in path and PurePosixPath(path).stem.lower() == 'readme':
            introductions.append((path, body()[:8192]))
        if path.lower().endswith('.ipynb'):
            notebooks.append(path)
        parts = PurePosixPath(path).parts
        lower = tuple(p.lower() for p in parts)
        if parts[-1].lower() in _MANIFESTS or parts[-1].lower().endswith(('.csproj', '.sln', '.gemspec')):
            manifests.append(path)
        language = language_for(path, body() if language_needs_text(path) else None)
        if not language:
            continue
        category = language_category(language)
        if category == 'config':
            config_data.append(path)
            continue
        if category != 'programming':
            continue
        code.append(path)
        if (any(_STUDY.fullmatch(p) for p in parts[:-1])
                or re.fullmatch(r'(?i)(?:chapter|lesson|exercise)[-_]?\d+', PurePosixPath(path).stem)
                or path.lower().endswith('.ipynb')):
            study.append(path)
        elif any(p in _AUXILIARY for p in lower[:-1]) or parts[-1].lower().startswith('test_'):
            if any(p in {'test', 'tests', 'testing'} for p in lower[:-1]) or parts[-1].lower().startswith('test_'):
                tests.append(path)
        elif parts[-1].lower() != 'setup.py':
            product.append(path)
    evidence = dict(programming_files=code, product_files=product, study_files=study,
                    build_files=manifests, test_files=tests, notebook_files=notebooks,
                    config_files=config_data)
    if not code:
        return dict(passed=False, reason='non_engineering_documentation_only', **evidence)
    if not product:
        reason = 'non_engineering_learning_or_experiments' if study else 'non_engineering_examples_only'
        return dict(passed=False, reason=reason, **evidence)
    if ((len(config_data) >= 10 and len(product) <= 3
            and len(code) * 20 <= len(config_data)
            and not any(language_for(p) not in {'Shell', 'PowerShell', 'Batchfile', 'AWK'}
                        and PurePosixPath(p).parent != PurePosixPath('.')
                        for p in product))
            or (len(config_data) >= 50 and len(code) * 50 <= len(config_data)
                and len(product) <= 3 and not manifests and not tests)):
        return dict(passed=False, reason='non_engineering_data_or_config_only', **evidence)
    if collection := learning_collection_evidence(introductions, product):
        return dict(passed=False, reason='non_engineering_learning_collection',
                    learning_collection=collection, **evidence)
    # Packaging conventions are corroborating evidence, never requirements.
    # Real software may be a standalone JS library or a Go main plus an
    # arbitrarily named package directory. Only positive collection-role
    # evidence can overturn the actual runtime source inventory.
    if not tests and len(study) > len(product):
        return dict(passed=False, reason='non_engineering_learning_or_experiments', **evidence)
    return dict(passed=True, reason='engineering_source_tree', **evidence)


def documentation_only_pr(data):
    # Include temporary/deleted changes, not just the surviving HEAD files.
    paths = {p['path'] for c in data.get('commits', ()) for p in c.get('patches', ())}
    paths.update(f['path'] for f in data.get('files', ()))
    relevant = [p for p in paths if not path_reason(p, pr=True)]
    return bool(relevant) and all(documentation_path(p) for p in relevant)
