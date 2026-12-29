"""Internal review of fixed Git evidence, not approval to redistribute a package.

The reference commit locates the inspected root and accompanying notices. Reuse is
conditional on the same Git blob contents and paths in the candidate's own tree.
"""
from collections import OrderedDict
from concurrent.futures import Future
from hashlib import sha256
import atexit
import html
import json
import os
from pathlib import Path
import queue
import re
import shutil
import select
import signal
import socket
import subprocess
import sys
import threading
import time
from tempfile import TemporaryDirectory
from typing import NamedTuple

LICENSE = re.compile(r'(?:licen[cs]es?|copying|copyright|notice)(?:[-._].*)?$', re.I)


def license_catalog(path):
    return path.lower().startswith(('licenses/', 'licences/'))


def license_file(path):
    return license_catalog(path) or bool(LICENSE.fullmatch(path.rsplit('/', 1)[-1]))


class Grant(NamedTuple):
    commit: str
    family: str
    root: str
    blobs: dict[str, str]
    # When a PR did not change Cargo.toml, require evidence for its own HEAD.
    cargo_manifests: dict[str, str] | None = None


# These immutable Rust implementation/test files contain no grant. A file
# change, a different path or different bytes still requires a separate review.
LICENSE_SOURCE = {
    'crates/cabin/tests/cli/license.rs': '8a28e38deaf67016246829790c03d9cfe24e1595',
    'crates/cabin-core/src/license.rs': '5d920d39f72e2b1ae077e36d855be6b59120ee42',
}


GRANTS = {
    # The root Cargo.toml at each of these exact commits was independently
    # read from Git. [workspace.package].license = "MIT OR Apache-2.0".
    # Values are Cargo.toml blob IDs. This does not cover vendored notices.
    'maplibre/martin': Grant('2e927f3899fdcb153abbe33e3787f546cc712c99', 'Apache-2.0 OR MIT', 'LICENSE-APACHE', {
        'LICENSE-APACHE': '11069edd79019f7dafbe3138841cf289209270dd',
        'LICENSE-MIT': '0c6d52ad85ed1c7a2aca17775881e8f26fc9cf3e',
    }, {
        'f4c841d2cd312e026fdeab833f888948b5cd8eb1': 'baaaf032c54157c75d3be8579573d930da87a289',
        'cbb77eb4fb8cc85e7eb0e0b859a23baf3113c4ed': 'f02fdedf904a164157742cf05e22e745a87e9f73',
        'd41ab018b7a9756690be697b46f8d2e9c24a375e': 'ddb5f2bbfb2d63c2f24388cb498a99400ca0a28b',
        'caae5db7ca7dd8bfe4f7682d3a89fa17de319c35': 'd6f43827587149128478e104181df29324f0114f',
        '2e69ef6a2922350df5415c263ae001d87373080d': 'f02fdedf904a164157742cf05e22e745a87e9f73',
        'd0559fe5de39380c855eccb45331e0057473456a': 'f02fdedf904a164157742cf05e22e745a87e9f73',
        'baeef65965fb68dd80da4f21283ddae04c6f283e': '545997cf15885f490fdf12e713ec22046fb658c6',
        '21d204638340d9c7cc2ef0e5914fbdc355842687': '1da488b3b99f57cb7b919a1f9a337aaec1b819c2',
        '108d7426ac22a746e97e7e61b631029a5d4496d0': 'baaaf032c54157c75d3be8579573d930da87a289',
        '9838bd0e89fbd78f96d7d37fb271637a44641816': '1da488b3b99f57cb7b919a1f9a337aaec1b819c2',
        '0251956eee6ec574c5bdd0ff5c2b4fc844179132': 'baaaf032c54157c75d3be8579573d930da87a289',
        '2e927f3899fdcb153abbe33e3787f546cc712c99': 'dcbd1f3c0a8827e4c852ce2d2eefeb21095a3044',
    }),
    # Each subtree has a distinct MIT attribution. Keep both notices when
    # that subtree is in scope, including temporary patches and review hunks.
    'jdx/mise': Grant('7709b0d1815f1ff7f5735734b439b412f3c44ea9', 'MIT', 'LICENSE', {
        'LICENSE': '5333824e7fed856d37c22a975e3b323b8bbdf1f7',
        'docs/LICENSE': 'a548a770b3fed638e6da3a3eddbff32c69a60296',
    }),
    'ggml-org/llama.cpp': Grant('c2b1ee30eabf7ea02a1ee32e245ea810540c9f43', 'MIT', 'LICENSE', {
        'LICENSE': 'e7dca554bcb802f98408383a864404e3aa4eacca',
        'gguf-py/LICENSE': '76f67efdc6470081b512a8db5bf2b1d4962d9c3c',
    }),
    'prometheus/prometheus': Grant('ba3dc9f4835ffc94baa8e9b463f574ce9c2e9cd1', 'Apache-2.0', 'LICENSE', {
        'LICENSE': '261eeb9e9f8b2b4b0d119366dda99c6fd7d35c64',
        # Project attribution and third-party notices. No blanket grant for bundled dependencies.
        'NOTICE': 'b82d284fb1990d45cc1a8f567e0f54580b75fd37',
    }),
    'django/django': Grant('bcdfe9c1bb03e7ecf78051d11269df06dfc867f3', 'BSD-3-Clause', 'LICENSE', {
        'LICENSE': '5f4f225dd282aa7e4361ec3c2750bbbaaed8ab1f',
        # Preserve the Python standard library attribution and terms alongside Django's BSD grant.
        'LICENSE.python': '2fc28e876fa1fc8c536f46b81789e2bb51b323c0',
        # Separate BSD attribution, applicable only in the respective subtrees.
        'django/contrib/gis/geos/LICENSE': '0479b0773e4d90505e27a87e17806499274175db',
        'django/contrib/gis/gdal/LICENSE': '30d410ecfe813cdbe1e274114d6eae003543ebb6',
        'django/dispatch/license.txt': '505090dff94ed39b6d6689cb6af1f9b8b48e53c1',
    }),
    'pytest-dev/pytest': Grant('16f87a7f364a7362fbfbb204c79a47ad567b4fbd', 'MIT', 'LICENSE', {
        'LICENSE': 'c3f1657fce94589bd1ec7cead810639047f3d359',
        'doc/en/license.rst': 'acbfb8bdb110e96798813a1b96fc4f871d74f826',  # Reprints root MIT terms.
    }),
    'kubernetes/kubernetes': Grant('b65b6ff10ec41428e38aa995a45a1b36d1f69312', 'Apache-2.0', 'LICENSE', {
        'LICENSE': 'd645695673349e3947e8e5ae42332d0ac3164cd7',
    }),
    'tokio-rs/tokio': Grant('b3604d13834bc04d3c1b72d83279f35f35efb549', 'MIT', 'LICENSE', {
        'LICENSE': 'f0dbcf4b45d6acca6f7f5d88dc86683c6f360d76',
    }),
    'expressjs/express': Grant('43fca52d28a422c8be48fd489cbd4f2d6152bab6', 'MIT', 'LICENSE', {
        # Parenthesized MIT title and three attributions. Keep credits, anonymize contacts.
        'LICENSE': 'aa927e44e31d486f807634887662efa39256bf84',
    }),
    # Both documentation pages include the repository's own BSD license by relative path.
    'pallets/flask': Grant('49943b5a94413a530761350f04e896f76e8d620e', 'BSD-3-Clause', 'LICENSE.txt', {
        'LICENSE.txt': '9d227a0cc43c3268d15722b763bd94ad298645a1',
        'docs/license.rst': '2a445f9c62843f5205e3e4a920fd49c1808a399e',
    }),
    'pallets/click': Grant('656c391b60c93f2cb052967f7e9c66a8d678900d', 'BSD-3-Clause', 'LICENSE.txt', {
        'LICENSE.txt': 'd12a849186982399c537c5b9a8fd77bf2edd5eab',
        'docs/license.md': 'dd761fd120dff321af0f8877b34017564513aa06',
    }),
}


# Reference list from pr_collect; all current hints use evaluate_spdx below.
# Neither list is a grant for a particular revision or path.
OPEN_SPDX = frozenset("""
mit apache-2.0 bsd-2-clause bsd-3-clause bsd-4-clause isc 0bsd
gpl-2.0 gpl-3.0 lgpl-2.1 lgpl-3.0 agpl-3.0 mpl-2.0 epl-1.0 epl-2.0
unlicense cc0-1.0 cc-by-4.0 cc-by-sa-4.0 zlib artistic-2.0 ms-pl ms-rl
bsl-1.0 ncsa postgresql python-2.0 ofl-1.1 wtfpl upl-1.0 eupl-1.2
osl-3.0 afl-3.0 cecill-2.1 lppl-1.3c odbl-1.0 mulanpsl-2.0
""".split())

# Additional standard versions/variants explicitly covered by the families named in 补充.md.
ALLOWED_SPDX = OPEN_SPDX | frozenset("""
mit-0 mit-modern-variant mit-open-group apache-1.0 apache-1.1
bsd-1-clause bsd-2-clause-patent bsd-2-clause-freebsd bsd-2-clause-netbsd
bsd-3-clause-clear bsd-3-clause-no-nuclear-warranty
mpl-1.0 mpl-1.1 gpl-1.0 lgpl-2.0 agpl-1.0 ofl-1.0
cc-by-1.0 cc-by-2.0 cc-by-2.5 cc-by-3.0
cc-by-sa-1.0 cc-by-sa-2.0 cc-by-sa-2.5 cc-by-sa-3.0
artistic-1.0 eupl-1.1 mulanpsl-1.0 blueoak-1.0.0 zpl-2.1
cdla-permissive-1.0 cdla-permissive-2.0 psf-2.0
""".split())

BLOCKED_SPDX = frozenset("""
sspl sspl-1.0 busl busl-1.0 busl-1.1 elastic-2.0 elastic-license-2.0 elv2
commons-clause commons-clause-1.0 rsalv2 rsal-2.0 redis-source-available-2.0 spl-1.0
polyform-noncommercial-1.0.0 polyform-small-business-1.0.0 polyform-strict-1.0.0
polyform-internal-use-1.0.0 polyform-free-trial-1.0.0 polyform-shield-1.0.0
proprietary commercial unlicensed all-rights-reserved none
bsd-3-clause-no-nuclear-license bsd-3-clause-no-nuclear-license-2014
""".split())

_ALLOWED_EXCEPTIONS = frozenset("""
classpath-exception-2.0 gcc-exception-3.1 llvm-exception autoconf-exception-2.0
autoconf-exception-3.0 bison-exception-2.2 font-exception-2.0 freertos-exception-2.0
libtool-exception openvpn-openssl-exception universal-foss-exception-1.0
qt-gpl-exception-1.0 swift-exception wxwindows-exception-3.1
""".split())

# Ordinary (non-SPDX) names for explicitly prohibited licenses.
# Note: "All rights reserved" is standard boilerplate inside BSD/MIT/ISC preambles,
# so it is only treated as prohibited when explicitly declared as a standalone license
# (via BLOCKED_SPDX / no-grant check), never via substring scan of full grant texts.
PROHIBITED_LICENSE_NAME = re.compile(
    r'\b(?:bsd[- ]3[- ]clause[- ]no[- ]nuclear[- ]license(?:[- ]2014)?|'
    r'sspl(?:[- ]?1\.0)?|server[- ]side[- ]public[- ]license|'
    r'busl(?:[- ]?1\.[01])?|business[- ]source[- ]license(?:[ ]+1\.[01])?|'
    r'elastic[- ]?(?:license[- ]?)?2\.0|elv2|'
    r'commons[- ]clause(?:[- ]?1\.0)?|'
    r'polyform[- ]?(?:noncommercial|small[- ]business|strict|internal[- ]use|free[- ]trial|shield)(?:[- ]?1\.0\.0)?|'
    r'redis[- ]source[- ]available[- ]license(?:[- ]?2\.0)?|rsalv2|rsal[- ]2\.0|'
    r'cc[- ]?by[- ]?nc(?:[- ]?(?:sa|nd))?(?:[- ]?[1-4]\.0)?|'
    r'cc[- ]?by[- ]?nd(?:[- ]?[1-4]\.0)?|'
    r'proprietary[- ]+(?:and[- ]+confidential|commercial|licen[cs]e)|'
    r'commercial[- ]licen[cs]e)\b',
    re.I,
)

_SPDX_TOKEN = re.compile(r'\(|\)|[A-Za-z0-9._+-]+')
_ORDINARY_ALIAS = (
    (re.compile(r'^ASL[- ]?2\.0$', re.I), 'Apache-2.0'),
    (re.compile(r'^BSD[- ]3[- ]Clause[- ]No[- ]Nuclear[- ]License[- ]2014$', re.I), 'BSD-3-Clause-No-Nuclear-License-2014'),
    (re.compile(r'^BSD[- ]3[- ]Clause[- ]No[- ]Nuclear[- ]License$', re.I), 'BSD-3-Clause-No-Nuclear-License'),
    (re.compile(r'^BSD[- ]3[- ]Clause[- ]No[- ]Nuclear[- ]Warranty$', re.I), 'BSD-3-Clause-No-Nuclear-Warranty'),
    (re.compile(r'^(?:the )?apache(?: licen[cs]e)?(?:,? (?:version|v))?[- ]?v?2\.0(?: \(apache[- ]2\.0\))?$', re.I), 'Apache-2.0'),
    (re.compile(r'^(?:the )?apache(?: licen[cs]e)?(?:,? (?:version|v))?[- ]?v?1\.1$', re.I), 'Apache-1.1'),
    (re.compile(r'^(?:the )?mit(?: licen[cs]e)?(?: \(mit\))?$', re.I), 'MIT'),
    (re.compile(r'^(?:the )?bsd[- ]?2[- ]clause(?: licen[cs]e)?(?: \(bsd[- ]2[- ]clause\))?$', re.I), 'BSD-2-Clause'),
    (re.compile(r'^(?:the )?bsd[- ]?3[- ]clause(?: licen[cs]e)?(?: \(bsd[- ]3[- ]clause\))?$', re.I), 'BSD-3-Clause'),
    (re.compile(r'^(?:the )?isc(?: licen[cs]e)?$', re.I), 'ISC'),
    (re.compile(r'^(?:the )?mpl[- ]?2\.0|mozilla public licen[cs]e(?:,? version)?[- ]?2\.0$', re.I), 'MPL-2.0'),
    (re.compile(r'^(?:the )?(?:gnu )?gpl[- ]?v?2(?:\.0)?(\+|[- ]only|[- ]or[- ]later)?$', re.I), 'GPL-2.0'),
    (re.compile(r'^(?:the )?(?:gnu )?gpl[- ]?v?3(?:\.0)?(\+|[- ]only|[- ]or[- ]later)?$', re.I), 'GPL-3.0'),
    (re.compile(r'^(?:the )?(?:gnu )?lgpl[- ]?v?2\.1(\+|[- ]only|[- ]or[- ]later)?$', re.I), 'LGPL-2.1'),
    (re.compile(r'^(?:the )?(?:gnu )?lgpl[- ]?v?3(?:\.0)?(\+|[- ]only|[- ]or[- ]later)?$', re.I), 'LGPL-3.0'),
    (re.compile(r'^(?:the )?(?:gnu )?agpl[- ]?v?3(?:\.0)?(\+|[- ]only|[- ]or[- ]later)?$', re.I), 'AGPL-3.0'),
    (re.compile(r'^ms[- ]?pl$', re.I), 'MS-PL'),
    (re.compile(r'^ms[- ]?rl$', re.I), 'MS-RL'),
    (re.compile(r'^(?:sil )?ofl[- ]?1\.1$', re.I), 'OFL-1.1'),
    (re.compile(r'^cc[- ]?by[- ]?4\.0$', re.I), 'CC-BY-4.0'),
    (re.compile(r'^cc[- ]?by[- ]?sa[- ]?4\.0$', re.I), 'CC-BY-SA-4.0'),
    (re.compile(r'^server[- ]side[- ]public[- ]license(?:[- ]?1\.0)?$|^sspl(?:[- ]?1\.0)?$', re.I), 'SSPL-1.0'),
    (re.compile(r'^business[- ]source[- ]license(?:[- ]?1\.[01])?$|^busl(?:[- ]?1\.[01])?$', re.I), 'BUSL-1.1'),
    (re.compile(r'^elastic[- ]?(?:license[- ]?)?2\.0$|^elv2$', re.I), 'Elastic-2.0'),
)


def canonical_spdx(token):
    raw = (token or '').strip().rstrip('.')
    for rx, canonical in _ORDINARY_ALIAS:
        if rx.fullmatch(raw):
            return canonical
    return raw


def _spdx_key(token):
    key = (token or '').strip().lower()
    if key.endswith('+'):
        key = key[:-1]
    return key.removesuffix('-only').removesuffix('-or-later')


def _atom_status(token, allowed):
    raw = token.strip()
    key = _spdx_key(raw)
    if not key or key == 'noassertion' or key.startswith('licenseref-'):
        return 'defer'
    if (key in BLOCKED_SPDX or key.startswith(('sspl-', 'busl-', 'cc-by-nc', 'cc-by-nd', 'polyform-'))
            or key in ('elastic-2.0', 'elastic-license-2.0', 'elv2')):
        return 'block'
    if key in allowed:
        return 'allow'
    return 'defer'


def _combine_and(left, right):
    selected = list(dict.fromkeys(left['selected'] + right['selected']))
    blocked = list(dict.fromkeys(left['blocked'] + right['blocked']))
    deferred = list(dict.fromkeys(left['deferred'] + right['deferred']))
    if left['status'] == 'block' or right['status'] == 'block':
        status = 'block'
    elif left['status'] == 'allow' and right['status'] == 'allow':
        status = 'allow'
    else:
        status = 'defer'
    return dict(status=status, selected=selected if status == 'allow' else [],
                blocked=blocked, deferred=deferred,
                all_ids=list(dict.fromkeys(left['all_ids'] + right['all_ids'])))


def _combine_or(left, right, preferred):
    # Prefer an allowed option matching the repository root license when available.
    candidates = [branch for branch in (left, right) if branch['status'] == 'allow']
    if candidates:
        pick = next((b for b in candidates if preferred and set(map(_spdx_key, b['selected'])) <= preferred),
                    candidates[0])
        return dict(status='allow', selected=list(pick['selected']), blocked=[], deferred=[],
                    all_ids=list(dict.fromkeys(left['all_ids'] + right['all_ids'])))
    blocked = list(dict.fromkeys(left['blocked'] + right['blocked']))
    deferred = list(dict.fromkeys(left['deferred'] + right['deferred']))
    status = 'block' if left['status'] == 'block' and right['status'] == 'block' else 'defer'
    return dict(status=status, selected=[], blocked=blocked, deferred=deferred,
                all_ids=list(dict.fromkeys(left['all_ids'] + right['all_ids'])))


def evaluate_spdx(expr, *, allowed=None, repo_families=()):
    """Evaluate a general SPDX expression with parentheses, WITH, AND, and OR."""
    text = (expr or '').strip()
    if not text:
        return dict(status='defer', selected=[], blocked=[], deferred=[''], all_ids=[], normalized='')
    allowed_set = ALLOWED_SPDX if allowed is None else frozenset(_spdx_key(x) for x in allowed)
    preferred = frozenset(_spdx_key(x) for x in repo_families if x)
    tokens = _SPDX_TOKEN.findall(text)
    if not tokens or ''.join(tokens) != re.sub(r'\s+', '', text):
        return dict(status='defer', selected=[], blocked=[], deferred=[text], all_ids=[], normalized=text)
    pos = 0

    def peek():
        return tokens[pos] if pos < len(tokens) else None

    def parse_primary():
        nonlocal pos
        tok = peek()
        if tok == '(':
            pos += 1
            node = parse_or()
            if peek() != ')':
                raise ValueError('Unclosed parenthesis')
            pos += 1
            return node
        if not tok or tok in (')', 'AND', 'OR', 'WITH') or tok.upper() in ('AND', 'OR', 'WITH'):
            raise ValueError('Expected license identifier')
        pos += 1
        norm = canonical_spdx(tok)
        st = _atom_status(norm, allowed_set)
        return dict(status=st, selected=[norm] if st == 'allow' else [],
                    blocked=[norm] if st == 'block' else [],
                    deferred=[norm] if st == 'defer' else [],
                    all_ids=[norm])

    def parse_with():
        nonlocal pos
        grouped = peek() == '('
        node = parse_primary()
        if peek() and peek().upper() == 'WITH':
            if grouped or len(node['all_ids']) != 1:
                raise ValueError('WITH requires a single license identifier')
            pos += 1
            exc = peek()
            if not exc or exc in ('(', ')') or exc.upper() in ('AND', 'OR', 'WITH'):
                raise ValueError('Expected exception identifier')
            pos += 1
            exc_key = exc.lower()
            label = f"{node['all_ids'][0]} WITH {exc}"
            if ('commons-clause' in exc_key or 'noncommercial' in exc_key
                    or 'proprietary' in exc_key or 'no-train' in exc_key):
                return dict(status='block', selected=[], blocked=[label], deferred=[], all_ids=[label])
            if node['status'] == 'allow' and exc_key in _ALLOWED_EXCEPTIONS:
                return dict(status='allow', selected=[label], blocked=[], deferred=[], all_ids=[label])
            if node['status'] == 'block':
                return dict(status='block', selected=[], blocked=[label], deferred=[], all_ids=[label])
            return dict(status='defer', selected=[], blocked=[], deferred=[label], all_ids=[label])
        return node

    def parse_and():
        nonlocal pos
        node = parse_with()
        while peek() and peek().upper() == 'AND':
            pos += 1
            node = _combine_and(node, parse_with())
        return node

    def parse_or():
        nonlocal pos
        node = parse_and()
        while peek() and peek().upper() == 'OR':
            pos += 1
            node = _combine_or(node, parse_and(), preferred)
        return node

    try:
        result = parse_or()
        if pos != len(tokens):
            raise ValueError('Unexpected trailing tokens')
    except ValueError:
        return dict(status='defer', selected=[], blocked=[], deferred=[text], all_ids=[], normalized=text)
    result['normalized'] = ' AND '.join(result['selected']) if result['status'] == 'allow' and result['selected'] else text
    return result


def allowed_spdx_options(options):
    """Check actual selected obligations with the shared whitelist and WITH rules."""
    return (isinstance(options, (list, tuple)) and bool(options)
            and all(isinstance(option, str) and evaluate_spdx(option)['status'] == 'allow'
                    for option in options))


def license_hint(spdx):
    """Platform metadata only; a deferred hint still needs fixed-commit evidence."""
    return evaluate_spdx(spdx)['status']


_SCANCODE_MEMORY = OrderedDict()
_SCANCODE_MEMORY_LOCK = threading.Lock()
_SCANCODE_MEMORY_MAX = 4096
_SCANCODE_WORKER = None
_SCANCODE_LOCK = threading.Lock()


class ScanWindow:
    """Short, bounded reuse of raw scan attempts during one collector's work.

    A failed attempt remains uncertain and expires so a long-lived worker can
    retry. Nothing here is persisted or represents a licensing decision.
    """

    def __init__(self, *, max_age=300, max_entries=128):
        self.max_age = max_age
        self.max_entries = max_entries
        self._attempts = OrderedDict()
        self._lock = threading.Lock()

    def capture(self, key, scan):
        with self._lock:
            entry = self._attempts.get(key)
            if entry is not None and entry.done() and time.monotonic() - entry.result()[0] >= self.max_age:
                del self._attempts[key]
                entry = None
            leader = entry is None
            if leader:
                entry = Future()
                self._attempts[key] = entry
                while len(self._attempts) > self.max_entries:
                    self._attempts.popitem(last=False)
            else:
                self._attempts.move_to_end(key)
        if leader:
            try:
                try:
                    payload, error = scan(), None
                except (OSError, subprocess.SubprocessError, ValueError) as exc:
                    payload, error = None, type(exc).__name__
                entry.set_result((time.monotonic(), payload, error))
            except BaseException as exc:
                # Release concurrent waiters; unexpected failures are retryable.
                entry.set_exception(exc)
                with self._lock:
                    if self._attempts.get(key) is entry:
                        del self._attempts[key]
                raise
        _, payload, error = entry.result()
        return payload, error


class _RunnerIdentity:
    # Retain the callable to prevent id reuse, including unhashable callables.
    def __init__(self, runner):
        self.runner = runner

    def __hash__(self):
        return id(self.runner)

    def __eq__(self, other):
        return isinstance(other, _RunnerIdentity) and self.runner is other.runner


def _capture_scan(window, key, scan):
    if window is not None:
        return window.capture(key, scan)
    try:
        return scan(), None
    except (OSError, subprocess.SubprocessError, ValueError) as exc:
        return None, type(exc).__name__


def clear_scan_cache():
    with _SCANCODE_MEMORY_LOCK:
        _SCANCODE_MEMORY.clear()


def _mem_cache_get(key):
    with _SCANCODE_MEMORY_LOCK:
        value = _SCANCODE_MEMORY.get(key)
        if value is not None:
            _SCANCODE_MEMORY.move_to_end(key)
        return value


def _mem_cache_put(key, value):
    with _SCANCODE_MEMORY_LOCK:
        _SCANCODE_MEMORY[key] = value
        _SCANCODE_MEMORY.move_to_end(key)
        while len(_SCANCODE_MEMORY) > _SCANCODE_MEMORY_MAX:
            _SCANCODE_MEMORY.popitem(last=False)


def _close_scancode_worker():
    global _SCANCODE_WORKER
    worker, _SCANCODE_WORKER = _SCANCODE_WORKER, None
    if worker is None or worker[0] != os.getpid():
        return
    process = worker[2]
    if process.poll() is None:
        process.kill()
    process.wait()
    process.stdin.close()
    process.stdout.close()


atexit.register(_close_scancode_worker)


def _reset_scancode_after_fork():
    global _SCANCODE_WORKER, _SCANCODE_LOCK, _SCANCODE_MEMORY_LOCK
    # A forked collector must never use or terminate its parent's scanner.
    if _SCANCODE_WORKER is not None:
        _SCANCODE_WORKER[2].stdin.close()
        _SCANCODE_WORKER[2].stdout.close()
    _SCANCODE_WORKER = None
    _SCANCODE_LOCK = threading.Lock()
    _SCANCODE_MEMORY_LOCK = threading.Lock()


if hasattr(os, 'register_at_fork'):
    os.register_at_fork(after_in_child=_reset_scancode_after_fork)


def _scancode_python(binary):
    """Recognize the ordinary Python entry point; custom wrappers keep their CLI."""
    if os.name != 'posix':
        return None
    try:
        with binary.open('rb') as stream:
            launcher = stream.read(4096).decode('utf-8')
        first = launcher.splitlines()[0]
        python = first[2:] if first.startswith('#!') else ''
        # Match the unmodified pip/uv entry point, not a custom scanner wrapper
        # which might apply its own options or environment before calling CLI.
        source = '\n'.join(line.strip() for line in launcher.splitlines()[1:]
                           if line.strip() and not line.lstrip().startswith('#'))
        standard = '''import sys
from scancode.cli import scancode
if __name__ == "__main__":
if sys.argv[0].endswith("-script.pyw"):
sys.argv[0] = sys.argv[0][:-11]
elif sys.argv[0].endswith(".exe"):
sys.argv[0] = sys.argv[0][:-4]
sys.exit(scancode())'''
        if (source == standard
                and Path(python).is_absolute() and Path(python).is_file()
                and Path(python).name.startswith('python')):
            # Do not resolve this symlink: its directory selects the virtualenv.
            return python
    except (OSError, UnicodeError, IndexError):
        pass
    return None


def _scancode_socket_request(sock_path, request, timeout):
    """Exchange one small response; scanner output remains in its own file."""
    payload = (json.dumps(request) + '\n').encode()
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
        client.settimeout(timeout + 5)
        client.connect(sock_path)
        client.sendall(payload)
        chunks = []
        while True:
            data = client.recv(4096)
            if not data:
                break
            chunks.append(data)
            if b'\n' in data:
                break
        response = b''.join(chunks).splitlines()
        return response[0] if response else b''


def _scancode_socket_identity(sock_path, timeout):
    scanner = json.loads(_scancode_socket_request(sock_path, {'identity': True}, timeout))
    if not isinstance(scanner, dict) or scanner.get('engine') != 'scancode':
        raise ValueError('invalid_scancode_service_identity')
    if not scanner.get('cli_path') or not scanner.get('python'):
        raise ValueError('invalid_scancode_service_identity')
    return scanner


def _run_scancode_socket(sock_path, binary, args, timeout, *, digest=None, output=None, scanner=None):
    """Send one independent single-file scan request to a shared local Unix socket server."""
    request = dict(args=args, timeout=timeout)
    if digest and output is not None:
        request['digest'] = digest
        request['output'] = str(output)
    if scanner is not None:
        request['scanner'] = scanner
    try:
        response = _scancode_socket_request(sock_path, request, timeout)
    except (socket.timeout, TimeoutError) as exc:
        raise subprocess.TimeoutExpired(str(binary), timeout) from exc
    if response != b'0':
        raise subprocess.CalledProcessError(1, str(binary))


def _run_scancode(binary, output, target, timeout, *, digest=None, scanner=None):
    """Run complete, independent one-file CLI scans, retaining warm initialization."""
    global _SCANCODE_WORKER
    args = ['--license', '--license-text', '--license-references', '--quiet',
            '--json-pp', str(output), str(target)]
    sock_path = os.getenv('DATACOLLECT_SCANCODE_SOCKET')
    if sock_path:
        _run_scancode_socket(sock_path, binary, args, timeout, digest=digest, output=output, scanner=scanner)
        return
    python = _scancode_python(binary)
    if python is None:
        subprocess.run([str(binary), *args], check=True, timeout=timeout,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        return
    with _SCANCODE_LOCK:
        stat = binary.stat()
        identity = (str(binary), stat.st_size, stat.st_mtime_ns,
                    tuple(sorted(os.environ.items())))
        if _SCANCODE_WORKER is not None and _SCANCODE_WORKER[1] != identity:
            _close_scancode_worker()
        try:
            if _SCANCODE_WORKER is None:
                process = subprocess.Popen(
                    [python, '-u', str(Path(__file__).resolve()), '--scancode-worker'],
                    stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
                _SCANCODE_WORKER = (os.getpid(), identity, process)
            process = _SCANCODE_WORKER[2]
            # Only paths cross the pipe; full scanner JSON stays in the output file.
            process.stdin.write((json.dumps(args) + '\n').encode())
            process.stdin.flush()
            if not select.select([process.stdout], [], [], timeout)[0]:
                raise subprocess.TimeoutExpired(str(binary), timeout)
            response = process.stdout.readline()
            if response != b'0\n':
                raise subprocess.CalledProcessError(1, str(binary))
        except (OSError, subprocess.SubprocessError, ValueError):
            # Failed scans do not poison later files or populate the evidence cache.
            _close_scancode_worker()
            raise


def _scancode_worker_main():
    from contextlib import redirect_stderr, redirect_stdout
    from importlib.metadata import PackageNotFoundError, version
    from scancode import cli

    cli_path = Path(cli.__file__).resolve()
    stat = cli_path.stat()
    try:
        scanner_version = version('scancode-toolkit')
    except PackageNotFoundError:
        scanner_version = None
    scanner = dict(engine='scancode', version=scanner_version, python=sys.executable,
                   prefix=sys.prefix, cli_path=str(cli_path), cli_size=stat.st_size,
                   cli_mtime_ns=stat.st_mtime_ns)
    protocol = sys.stdout
    with open(os.devnull, 'w') as silent:
        for line in sys.stdin:
            try:
                args = json.loads(line)
                if args == {'identity': True}:
                    protocol.write(json.dumps(scanner) + '\n')
                    protocol.flush()
                    continue
                with redirect_stdout(silent), redirect_stderr(silent):
                    # Each invocation creates its own Codebase and full JSON. Only
                    # scheduling changes: no per-file pool; thread timeout remains.
                    code = cli.scancode.main(args=['--processes', '0', *args], standalone_mode=False)
                protocol.write('0\n' if code == 0 else '1\n')
            except (Exception, SystemExit):
                protocol.write('1\n')
            protocol.flush()


def _license_lines(text):
    """Remove comment decoration only, preserving every word of the terms."""
    return [re.sub(r'^(?://|/\*+|\*+/?|[#;]|--)[ \t]?', '', line.strip()).strip()
            for line in text.splitlines()]


_ATTRIBUTION_TERMS = re.compile(
    r'(?i)\b(?:except|unless|only|under|for|licen[cs]\w*|terms?|conditions?|must|shall|'
    r'may|not|no|use[sd]?|restrict\w*|grant\w*|permission\w*|(?:re)?distribut\w*|'
    r'commercial|sale|additional|extra|obligations?|apply|private|prohibit\w*|forbid\w*|requir\w*|fees?|payments?)\b|'
    r'禁止|商业|付费|仅限|不得|限制|协议|条款|许可')


def _attribution_holder(line):
    """Recognize a whole attribution, never a sentence containing extra terms."""
    line = re.sub(r'\[([^\]]+)\]\(https?://[^)]+\)', r'\1', line)
    line = re.sub(r'<[^<>\s]+@[^<>\s]+>|<https?://[^<>]+>', '', line).strip()
    match = re.fullmatch(
        r'(?i)(?:copyright|版权所有)\s*(?:\(c\)|©)?\s*'
        r'(?:\d{4}(?:[ \t]*(?:-|–|to|,)[ \t]*(?:\d{4}|present|now))*[, \t]*)?'
        r'(?:by[ \t]+)?(.+)',
        line,
    )
    if not match:
        return None
    holder = match[1].strip()
    holder = re.sub(r'(?i)(?:[.,]?[ \t]+all rights reserved\.?)$', '', holder).strip().rstrip('.')
    holder = re.sub(r'(?i)\b(inc|ltd|corp|co)\.(?=\s+and\b|$)', r'\1', holder)
    holder = re.sub(r'(?i)(?<![\w.])([a-z])\.(?= +[a-z\u00c0-\u024f])', r'\1', holder)
    # An unindented/wrapped operative copyright clause is not a holder.
    if (not holder or re.search(r'(?i)\b(?:notice|license|licence|statement)\b', holder)
            or _ATTRIBUTION_TERMS.search(holder)
            or ';' in holder or re.search(r'\.[ \t]+', holder)):
        return None
    return holder


_BARE_COPYRIGHT_YEAR = re.compile(
    r'(?i)^(?:copyright|版权所有)\s*(?:\(c\)|©)?\s*'
    r'\d{4}(?:[ \t]*(?:-|–|to|,)[ \t]*(?:\d{4}|present|now))*\.?$'
)
_UNCOVERED_CODE_SYNTAX = re.compile(
    r'(?:\(\)\s*;?|=>|::|\{|\}|#!?\[|'
    r'^[ \t]*(?:import|export|from|def|fn|func|class|struct|enum|const|let|var|return|package|module|use|pub|public|private|protected)\b)'
)
_UNCOVERED_DISALLOWED = re.compile(
    r'(?i)\b(?:except|unless|only|must|shall|not|no|restrict\w*|grant\w*|permission\w*|'
    r'(?:re)?distribut\w*|commercial|sale|additional|extra|obligations?|apply|private|'
    r'prohibit\w*|forbid\w*|requir\w*|fees?|payments?|warrant\w*|liabilit\w*|patents?|'
    r'proprietary|confidential|[al]?gpl\w*|sspl\w*|busl\w*|cc[- ]?by[- ]?n[cd]|'
    r'train\w*|clauses?|terms?|conditions?|sublicens\w*|terminat\w*|revok\w*)\b|'
    r'禁止|商业|付费|仅限|不得|限制|协议|条款|许可'
)
_BENIGN_PROVENANCE_BLOCK = re.compile(
    r'(?i)^(?:'
    r'https?://\S+|'
    r'(?:all|some)\s+rights\s+reserved\.?|'
    r'see\s+(?:authors?|contributors?|credits?|notice|git\s+history)\b[^\n]{0,80}|'
    r'(?:portions?\s+of\b|files?\s+(?:under|in)\b|'
    r'this\s+(?:file|package|directory|module|project|library|code)\s+'
    r'(?:contains|originated|(?:is|was)\s+(?:derived|adapted|based|copied|ported))|'
    r'originally\s+(?:forked|derived|adapted|copied|ported|from)\b|'
    r'(?:derived|based|adapted|copied|ported)\s+from\b|'
    r'the\s+[\w`\'".-]+\s+licen[cs]e\s+is\s+reproduced\s+below\.?)'
    r'[\s\S]*)$'
)


def _benign_uncovered_block(block_lines):
    """Allow strictly benign provenance/attribution/URL headers in verified permissive grants."""
    if not block_lines or len(block_lines) > 6:
        return False
    joined = ' '.join(line.strip() for line in block_lines if line.strip())
    if not joined or len(joined) > 600:
        return False
    if any(_UNCOVERED_CODE_SYNTAX.search(line) for line in block_lines):
        return False
    if _UNCOVERED_DISALLOWED.search(joined):
        return False
    # A bare permalink identifies the original source. It supplies no grant
    # itself; the scanner still has to cover every operative term.
    if re.fullmatch(r'(?i)modified from https://[a-z0-9.-]+/[\w.-]+/[\w.-]+/blob/[a-f0-9]{40}/[\w./-]+',
                    joined):
        return True
    if _BENIGN_PROVENANCE_BLOCK.fullmatch(joined):
        return True
    # Allow a copyright attribution line immediately followed by a benign "See AUTHORS ..." pointer.
    see_split = re.match(r'(?i)^(.+?)\.[ \t]+(see\s+(?:authors?|contributors?|credits?|notice)\b.+)$', joined)
    if see_split and _attribution_holder(see_split[1]):
        return True
    return False


def _license_words(text):
    text = html.unescape(text)
    lines = [re.sub(r'^(?:[123]\.|[*-])[ \t]+', '', line) for line in _license_lines(text)]
    # Attribution is checked independently. Rule reference texts also contain
    # placeholders in example copyright lines; these are not operative grants.
    lines = [line for line in lines if not _attribution_holder(line)
             and not re.fullmatch(r'(?i)copyright \[yyyy\] \[name of copyright owner\]', line)]
    words = ' '.join(re.findall(r'[^\W_]+', ' '.join(lines).lower()))
    # BSD clause 3 parameterizes the name but keeps the entire prohibition.
    def holder(match):
        name = match[1].strip()
        if name and (_ATTRIBUTION_TERMS.search(name) or len(name.split()) > 12):
            return match[0]
        return 'neither the name of nor the names of its contributors'
    words = re.sub(r'neither the name of (.*?)nor the names of its contributors', holder, words)
    # BSD disclaimers name the owner in this one fixed grammatical slot.
    # Never normalize statements carrying obligations or restrictions as names.
    def disclaimer_owner(match):
        name = match[1].strip()
        if name and (_ATTRIBUTION_TERMS.search(name) or len(name.split()) > 12):
            return match[0]
        return 'in no event shall be liable'
    words = re.sub(r'in no event shall (.*?)be liable', disclaimer_owner, words)
    return words


def _scancode_result(payload, digest, rights_bytes):
    """Verify complete grant segments against the scanner's actual rule texts."""
    def result(status, expression=None, evaluation=None, reason=None, **extra):
        return dict(status=status, expression=expression, evaluation=evaluation,
                    reason=reason, sha256=digest, **extra)

    if isinstance(payload, str):
        return result('defer', payload.strip() or None, reason=(
            'scancode_evidence_unconfirmed' if payload.strip() and payload.strip().upper() != 'NONE' else 'scancode_no_detection'))
    if not isinstance(payload, dict):
        return result('error', reason='invalid_scancode_payload')
    files = payload.get('files')
    if files is not None:
        if not isinstance(files, list) or len(files) != 1 or not isinstance(files[0], dict):
            return result('error', reason='invalid_scancode_files')
        entry = files[0]
    else:
        entry = payload
    headers = payload.get('headers') or []
    if not isinstance(headers, list) or any(not isinstance(h, dict) for h in headers):
        return result('error', reason='invalid_scancode_headers')
    if entry.get('scan_errors') or any(h.get('errors') for h in headers):
        return result('error', reason='scancode_scan_errors')
    expr = entry.get('detected_license_expression_spdx') or entry.get('detected_license_expression') or ''
    if not isinstance(expr, str):
        return result('error', reason='invalid_scancode_expression')
    expr = expr.strip()
    if not expr or expr.upper() == 'NONE':
        return result('defer', expr or None, reason='scancode_no_detection')
    ev = evaluate_spdx(expr)
    if entry.get('license_clues'):
        return result('defer', expr, ev, 'scancode_unresolved_license_clues')
    detections = entry.get('license_detections') or []
    if (not isinstance(detections, list) or any(
            not isinstance(d, dict) or not isinstance(d.get('matches'), list)
            or any(not isinstance(m, dict) for m in d['matches']) for d in detections)):
        return result('error', expr, ev, 'invalid_scancode_detections')
    references = payload.get('license_rule_references') or []
    if not isinstance(references, list) or any(not isinstance(r, dict) for r in references):
        return result('error', expr, ev, 'invalid_scancode_rule_references')
    rules = {r.get('identifier'): r for r in references if r.get('identifier')}
    license_references = payload.get('license_references') or []
    if not isinstance(license_references, list) or any(not isinstance(r, dict) for r in license_references):
        return result('error', expr, ev, 'invalid_scancode_license_references')
    complete_licenses = {_spdx_key(r.get('spdx_license_key')): r.get('text') for r in license_references
                         if r.get('spdx_license_key') and r.get('text')
                         and not r.get('is_unknown') and not r.get('is_generic')}
    matches = [m for d in detections for m in d['matches']]
    if not matches or not rules:
        return result('defer', expr, ev, 'scancode_rule_evidence_unconfirmed')
    try:
        text = rights_bytes.decode('utf-8-sig')
    except UnicodeDecodeError:
        return result('defer', expr, ev, 'scancode_text_encoding_unconfirmed')
    original_lines = text.splitlines()
    lines = _license_lines(text)
    covered, grants, evidenced = set(), [], set()
    for match in matches:
        rule = rules.get(match.get('rule_identifier'))
        start, end = match.get('start_line'), match.get('end_line')
        if (not rule or not rule.get('text') or not isinstance(start, int) or not isinstance(end, int)
                or not 1 <= start <= end <= len(lines)):
            return result('defer', expr, ev, 'scancode_match_extent_unconfirmed')
        # A confidence floor alone does not authorize anything. The complete
        # operative words must independently match the identified rule below.
        score, cov, rel = match.get('score'), match.get('match_coverage'), match.get('rule_relevance')
        if not all(isinstance(v, (int, float)) for v in (score, cov, rel)):
            return result('defer', expr, ev, 'scancode_low_confidence_match')
        is_grant_rule = bool(rule.get('is_license_text') or rule.get('is_license_notice'))
        words = _license_words('\n'.join(original_lines[start - 1:end]))
        rule_words = _license_words(rule['text'])
        if not words:
            return result('defer', expr, ev, 'scancode_unconfirmed_grant_words')
        if words != rule_words:
            # Non-grant reference/intro matches (e.g. "Apache-2.0 or MIT. See below" or
            # "The MIT License" on a copyright line) span whole lines that can include adjacent
            # license names or attribution. Allow sub-line containment ONLY for non-grant matches
            # inside a whitelisted expression when no disallowed legal terms appear on those lines.
            seg_text = '\n'.join(original_lines[start - 1:end])
            non_grant_subline = (
                not is_grant_rule
                and ev['status'] == 'allow'
                and bool(rule_words)
                and f' {rule_words} ' in f' {words} '
                and not _UNCOVERED_DISALLOWED.search(seg_text)
                and not _UNCOVERED_CODE_SYNTAX.search(seg_text)
            )
            if not non_grant_subline:
                return result('defer', expr, ev, 'scancode_unconfirmed_grant_words')
        # Standard full-length permissive notices such as ScanCode's 87-word mit_17.RULE
        # carry static rule_relevance=80 (capping score at 80.0 even at 100% exact word match).
        exact_full_notice = (
            ev['status'] == 'allow'
            and cov == 100
            and score >= 80
            and rel >= 80
            and is_grant_rule
            and len(words.split()) >= 40
        )
        # Benign non-grant intro match ("This software is licensed under either of ...")
        # carries low relevance (e.g. 50) by design in ScanCode when paired with full grants below.
        benign_intro_ref = (
            not is_grant_rule
            and ev['status'] == 'allow'
            and cov == 100
            and score >= 50
            and rel >= 50
            and not _UNCOVERED_DISALLOWED.search('\n'.join(original_lines[start - 1:end]))
            and not _UNCOVERED_CODE_SYNTAX.search('\n'.join(original_lines[start - 1:end]))
        )
        if not exact_full_notice and not benign_intro_ref and any(v < 90 for v in (score, cov, rel)):
            return result('defer', expr, ev, 'scancode_low_confidence_match')
        covered.update(range(start - 1, end))
        if rule.get('is_license_text') or rule.get('is_license_notice'):
            expression = match.get('license_expression_spdx')
            if not expression:
                return result('defer', expr, ev, 'scancode_grant_expression_unconfirmed')
            ids = evaluate_spdx(expression)['all_ids']
            if not ids:
                return result('defer', expr, ev, 'scancode_grant_expression_unconfirmed')
            if rule.get('is_license_text') and (
                    match['match_coverage'] < 100
                    or not re.search(r'[.!?][\"\')\]]*\s*$', lines[end - 1])):
                # Some text rules end mid-sentence (observed in BSD fragments).
                # For these suspicious/incomplete matches only, verify against
                # the full standard text; do not make this a blanket variant gate.
                def complete_words(identifier):
                    reference = complete_licenses.get(_spdx_key(identifier))
                    if not reference:
                        return False
                    reference_words = _license_words(reference)
                    if words == reference_words:
                        return True
                    # Apache's application appendix is illustrative. All nine
                    # operative sections must still match the complete reference.
                    return (identifier == 'Apache-2.0' and match['match_coverage'] == 100
                            and words == reference_words.partition(
                                ' appendix how to apply the apache license to your work')[0])
                if not ids or not all(map(complete_words, ids)):
                    return result('defer', expr, ev, 'scancode_incomplete_license_text')
            grants.append(dict(start_line=start, end_line=end, rule_identifier=match['rule_identifier']))
            evidenced.update(ids)
    if not grants:
        return result('defer', expr, ev, 'scancode_reference_without_grant')
    # Each operative alternative/conjunct must be evidenced by an actual grant,
    # rather than solely by a title, reference, tag, or introductory fragment.
    needed = ev['selected'] if ev['status'] == 'allow' else ev['all_ids']
    if not set(needed) <= evidenced:
        return result('defer', expr, ev, 'scancode_incomplete_grant_expression')
    # Compare against all declared branches, not only the selected OR arm.
    # An extra grant omitted from the file-level result is unresolved evidence.
    if len(grants) > 1 and ev['status'] == 'allow' and evidenced.difference(ev['all_ids']):
        return result('defer', expr, ev, 'scancode_unlisted_grant')
    holders = {holder.casefold() for line in lines if (holder := _attribution_holder(line))}
    uncovered_blocks = []
    current_block = []
    for index, line in enumerate(lines):
        if (index in covered or not line or re.fullmatch(r'[-=*_# \t]+', line)
                or _attribution_holder(line) or line.casefold().rstrip('.') in holders
                or _BARE_COPYRIGHT_YEAR.fullmatch(line)
                or re.fullmatch(r'(?i)(?:(?:all|some) rights reserved\.?|licen[cs]ing|licen[cs]e|copyright|attributions?)', line)):
            if current_block:
                uncovered_blocks.append(current_block)
                current_block = []
            continue
        current_block.append(line)
    if current_block:
        uncovered_blocks.append(current_block)
    if uncovered_blocks:
        if ev['status'] != 'allow' or not all(_benign_uncovered_block(block) for block in uncovered_blocks):
            return result('defer', expr, ev, 'scancode_uncovered_terms')
    return result(ev['status'], expr, ev, matched_grants=grants)


def scan_license(rights_bytes, *, cache_dir=None, runner=None, timeout=60, scan_window=None, project=None):
    """Scan exact license bytes; cache evidence, re-evaluate policy on each use."""
    digest = sha256(rights_bytes).hexdigest()
    if not rights_bytes.strip():
        return dict(status='no_license', expression=None, evaluation=None,
                    reason='empty_license_material', sha256=digest)
    cache_path = None
    cache_key = None
    # Repository identity is supplied by assessment, never inferred from a path.
    window = scan_window if project else None
    window_key = ((project or '').lower(), digest, timeout)
    if runner is not None:
        payload, error = _capture_scan(window, (*window_key, _RunnerIdentity(runner), str(cache_dir or '')),
                                       lambda: runner(rights_bytes))
        if error:
            return dict(status='error', expression=None, evaluation=None,
                        reason=error, sha256=digest)
    else:
        socket_path = os.getenv('DATACOLLECT_SCANCODE_SOCKET')
        if socket_path:
            # Ask the live service which scanner its worker actually imported.
            # Socket inodes change on restart; client executables may be unrelated.
            binary_path = None
            try:
                scanner = _scancode_socket_identity(socket_path, timeout)
            except (OSError, ValueError):
                return dict(status='unavailable', expression=None, evaluation=None,
                            reason='scancode_socket_unavailable', sha256=digest)
        else:
            binary = os.getenv('DATACOLLECT_SCANCODE_BIN') or shutil.which('scancode')
            if not binary:
                return dict(status='unavailable', expression=None, evaluation=None,
                            reason='scancode_not_installed', sha256=digest)
            binary_path = Path(shutil.which(binary) or binary).resolve()
            try:
                stat = binary_path.stat()
                scanner = dict(path=str(binary_path), size=stat.st_size, mtime_ns=stat.st_mtime_ns)
            except OSError as exc:
                return dict(status='error', expression=None, evaluation=None,
                            reason=type(exc).__name__, sha256=digest)
        if cache_dir is None:
            cache_dir = os.getenv('DATACOLLECT_SCANCODE_CACHE')
        if cache_dir is not None:
            cache_path = Path(cache_dir) / (digest + '.json')
        cache_key = (digest, tuple(sorted(scanner.items())), str(cache_dir) if cache_dir else '')
        cached = _mem_cache_get(cache_key)
        from_disk = False
        if cached is None and cache_path is not None:
            try:
                cached = json.loads(cache_path.read_text(encoding='utf-8'))
                from_disk = True
            except (OSError, ValueError):
                pass
        # Old decision-only caches cannot certify match completeness.
        if (isinstance(cached, dict) and cached.get('sha256') == digest
                and cached.get('scanner') == scanner and isinstance(cached.get('payload'), dict)
                and 'license_rule_references' in cached['payload']
                and 'license_references' in cached['payload']):
            if from_disk:
                _mem_cache_put(cache_key, cached)
            return _scancode_result(cached['payload'], digest, rights_bytes)
        def scan():
            with TemporaryDirectory() as tmp:
                target = Path(tmp) / 'LICENSE'
                output = Path(tmp) / 'scancode.json'
                target.write_bytes(rights_bytes)
                _run_scancode(binary_path, output, target, timeout, digest=digest,
                              scanner=scanner if socket_path else None)
                return json.loads(output.read_text(encoding='utf-8'))

        payload, error = _capture_scan(window, (*window_key, cache_key), scan)
        if error:
            if socket_path and error in ('ConnectionRefusedError', 'ConnectionResetError',
                                         'BrokenPipeError', 'FileNotFoundError', 'PermissionError'):
                return dict(status='unavailable', expression=None, evaluation=None,
                            reason='scancode_socket_unavailable', sha256=digest)
            return dict(status='error', expression=None, evaluation=None,
                        reason=error, sha256=digest)
    result = _scancode_result(payload, digest, rights_bytes)
    if runner is None and result['status'] != 'error':
        evidence = dict(sha256=digest, scanner=scanner, payload=payload)
        _mem_cache_put(cache_key, evidence)
        if cache_path is not None:
            # A cache write failure must not change this object's assessment.
            try:
                cache_path.parent.mkdir(parents=True, exist_ok=True)
                with TemporaryDirectory(dir=cache_path.parent) as tmp:
                    temp = Path(tmp) / 'cache.json'
                    temp.write_text(json.dumps(evidence, ensure_ascii=False), encoding='utf-8')
                    temp.replace(cache_path)
            except OSError:
                pass
    return result


def scan_component(component_bytes, *, cache_dir=None, runner=None, timeout=60, scan_window=None, project=None):
    """Scan a complete licensing comment block from an actual component file.

    The caller must keep adjacent terms and every statement in the block. Never
    pass only the lines that happen to look like a standard license. Source-code
    comment decoration is accepted; unrelated executable code stays outside the
    block, while any unrecognized extra words within it require review.
    """
    return scan_license(component_bytes, cache_dir=cache_dir, runner=runner, timeout=timeout,
                        scan_window=scan_window, project=project)


def _scancode_server_main(socket_path, workers=1, python_bin=None):
    """Serve shared persistent ScanCode workers over a local Unix domain socket."""
    if workers < 1:
        raise ValueError('workers must be >= 1')
    sock_file = Path(socket_path)
    sock_file.parent.mkdir(parents=True, exist_ok=True)
    sock_file.unlink(missing_ok=True)
    exe = python_bin
    if not exe:
        binary = os.getenv('DATACOLLECT_SCANCODE_BIN') or shutil.which('scancode')
        if binary:
            exe = _scancode_python(Path(shutil.which(binary) or binary).resolve())
    exe = exe or sys.executable
    script = str(Path(__file__).resolve())
    pool = queue.Queue()
    live = set()
    live_lock = threading.Lock()
    inflight = {}
    inflight_lock = threading.Lock()
    stop_event = threading.Event()

    scanner = None

    def spawn_worker():
        proc = subprocess.Popen(
            [exe, '-u', script, '--scancode-worker'],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
        with live_lock:
            live.add(proc)
        try:
            proc.stdin.write(b'{"identity": true}\n')
            proc.stdin.flush()
            if not select.select([proc.stdout], [], [], 60)[0]:
                raise RuntimeError('ScanCode worker identity timed out')
            identity = json.loads(proc.stdout.readline())
            if not isinstance(identity, dict) or identity.get('engine') != 'scancode':
                raise RuntimeError('ScanCode worker identity unavailable')
            if scanner is not None and identity != scanner:
                raise RuntimeError('ScanCode installation changed; restart the service')
        except (OSError, ValueError, RuntimeError):
            kill_worker(proc)
            raise
        return proc, identity

    def kill_worker(proc):
        if proc is None:
            return
        with live_lock:
            live.discard(proc)
        try:
            if proc.poll() is None:
                proc.kill()
            proc.wait(timeout=5)
        except (OSError, subprocess.SubprocessError):
            pass
        for stream in (proc.stdin, proc.stdout):
            if stream:
                try:
                    stream.close()
                except OSError:
                    pass

    try:
        first, scanner = spawn_worker()
        pool.put(first)
        for _ in range(workers - 1):
            pool.put(spawn_worker()[0])
    except (OSError, ValueError, RuntimeError):
        for proc in list(live):
            kill_worker(proc)
        raise

    def handle_client(conn):
        ok = False
        identity_response = None
        try:
            conn.settimeout(30)
            buf = bytearray()
            while b'\n' not in buf:
                chunk = conn.recv(65536)
                if not chunk:
                    break
                buf.extend(chunk)
            if not buf:
                return
            req = json.loads(buf.splitlines()[0].decode('utf-8'))
            if req == {'identity': True}:
                identity_response = (json.dumps(scanner) + '\n').encode()
                return
            # A restart between identity lookup and scan must never save a new
            # scanner's evidence under the previous scanner's cache identity.
            if req.get('scanner', scanner) != scanner:
                return
            args = req['args']
            timeout = float(req.get('timeout', 60))
            if not isinstance(args, list) or not all(isinstance(a, str) for a in args):
                return
            req_digest = req.get('digest')
            req_output = req.get('output')
            use_sf = isinstance(req_digest, str) and bool(req_digest) and isinstance(req_output, str) and bool(req_output)
            while True:
                entry = None
                is_leader = True
                if use_sf:
                    with inflight_lock:
                        existing = inflight.get(req_digest)
                        if existing is not None:
                            entry = existing
                            is_leader = False
                        else:
                            entry = {'event': threading.Event(), 'ok': False, 'payload': None}
                            inflight[req_digest] = entry
                if not is_leader:
                    entry['event'].wait(timeout)
                    if entry['ok'] and entry['payload'] is not None:
                        try:
                            Path(req_output).write_bytes(entry['payload'])
                            ok = True
                            return
                        except OSError:
                            pass
                    # Leader failed or timed out; fall through to run an independent scan.
                    use_sf = False
                    continue
                try:
                    proc = pool.get()
                    try:
                        if proc is None or proc.poll() is not None:
                            kill_worker(proc)
                            proc = spawn_worker()[0]
                        proc.stdin.write((json.dumps(args) + '\n').encode())
                        proc.stdin.flush()
                        if select.select([proc.stdout], [], [], timeout)[0]:
                            response = proc.stdout.readline()
                            ok = response == b'0\n'
                            if not response:
                                kill_worker(proc)
                                proc = None
                        else:
                            kill_worker(proc)
                            proc = None
                    except (OSError, subprocess.SubprocessError, ValueError, RuntimeError):
                        kill_worker(proc)
                        proc = None
                    finally:
                        pool.put(proc)
                    if entry is not None and ok:
                        try:
                            entry['payload'] = Path(req_output).read_bytes()
                            entry['ok'] = True
                        except OSError:
                            pass
                finally:
                    if entry is not None:
                        with inflight_lock:
                            if inflight.get(req_digest) is entry:
                                inflight.pop(req_digest, None)
                        entry['event'].set()
                break
        except (OSError, ValueError, KeyError, TypeError):
            ok = False
        finally:
            try:
                conn.sendall(identity_response if identity_response is not None else (b'0\n' if ok else b'1\n'))
            except OSError:
                pass
            conn.close()

    def _handle_stop(signum, frame):
        stop_event.set()

    signal.signal(signal.SIGINT, _handle_stop)
    signal.signal(signal.SIGTERM, _handle_stop)
    server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        server.bind(str(sock_file))
        server.listen(max(16, workers * 8))
        server.settimeout(0.5)
        while not stop_event.is_set():
            try:
                conn, _ = server.accept()
            except (socket.timeout, TimeoutError):
                continue
            except OSError:
                if stop_event.is_set():
                    break
                raise
            t = threading.Thread(target=handle_client, args=(conn,), daemon=True)
            t.start()
    finally:
        server.close()
        with live_lock:
            procs = list(live)
        for proc in procs:
            kill_worker(proc)
        try:
            sock_file.unlink()
        except OSError:
            pass


if __name__ == '__main__':
    if sys.argv[1:] == ['--scancode-worker']:
        _scancode_worker_main()
    elif len(sys.argv) >= 3 and sys.argv[1] == '--scancode-server':
        import argparse
        parser = argparse.ArgumentParser(description='Shared local ScanCode Unix socket server')
        parser.add_argument('--scancode-server', required=True, help='Unix domain socket path')
        parser.add_argument('--workers', type=int, default=1, help='Number of persistent ScanCode worker processes')
        args = parser.parse_args()
        _scancode_server_main(args.scancode_server, workers=args.workers)
