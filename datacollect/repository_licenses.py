"""Internal review of fixed Git evidence, not approval to redistribute a package.

The reference commit locates the inspected root and accompanying notices. Reuse is
conditional on the same Git blob contents and paths in the candidate's own tree.
"""
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
from tempfile import TemporaryDirectory
from typing import NamedTuple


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


# Repository discovery hint from pr_collect. Never a grant for a particular revision or path.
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
bsd-3-clause-clear bsd-3-clause-no-nuclear-license bsd-3-clause-no-nuclear-warranty
mpl-1.0 mpl-1.1 gpl-1.0 lgpl-2.0 agpl-1.0 ofl-1.0
cc-by-1.0 cc-by-2.0 cc-by-2.5 cc-by-3.0
cc-by-sa-1.0 cc-by-sa-2.0 cc-by-sa-2.5 cc-by-sa-3.0
artistic-1.0 eupl-1.1 mulanpsl-1.0 blueoak-1.0.0 zpl-2.1
cdla-permissive-1.0 cdla-permissive-2.0
""".split())

BLOCKED_SPDX = frozenset("""
sspl sspl-1.0 busl busl-1.0 busl-1.1 elastic-2.0 elastic-license-2.0 elv2
commons-clause commons-clause-1.0 rsalv2 rsal-2.0 redis-source-available-2.0 spl-1.0
polyform-noncommercial-1.0.0 polyform-small-business-1.0.0 polyform-strict-1.0.0
polyform-internal-use-1.0.0 polyform-free-trial-1.0.0 polyform-shield-1.0.0
proprietary commercial unlicensed all-rights-reserved none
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
    r'\b(?:sspl(?:[- ]?1\.0)?|server[- ]side[- ]public[- ]license|'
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
    (re.compile(r'^(?:the )?apache(?: licen[cs]e)?(?:,? version)?[- ]?2\.0$', re.I), 'Apache-2.0'),
    (re.compile(r'^(?:the )?apache(?: licen[cs]e)?(?:,? version)?[- ]?1\.1$', re.I), 'Apache-1.1'),
    (re.compile(r'^(?:the )?mit(?: licen[cs]e)?$', re.I), 'MIT'),
    (re.compile(r'^(?:the )?bsd[- ]?2[- ]clause(?: licen[cs]e)?$', re.I), 'BSD-2-Clause'),
    (re.compile(r'^(?:the )?bsd[- ]?3[- ]clause(?: licen[cs]e)?$', re.I), 'BSD-3-Clause'),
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
        pick = next((b for b in candidates if preferred and set(map(_spdx_key, b['all_ids'])) <= preferred),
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
        node = parse_primary()
        if peek() and peek().upper() == 'WITH':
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


def license_hint(spdx):
    raw = (spdx or '').strip()
    key = raw.lower()
    if not key or key == 'none':
        return 'block'
    if key == 'noassertion' or key.startswith('licenseref-'):
        return 'defer' if key == 'noassertion' else 'block'
    if ' ' in raw or '(' in raw:
        return evaluate_spdx(raw)['status']
    return 'allow' if _spdx_key(key) in OPEN_SPDX else ('block' if _atom_status(key, OPEN_SPDX) == 'block' else 'block')


_SCANCODE_MEMORY = {}


def scan_license(rights_bytes, *, cache_dir=None, runner=None, timeout=60):
    """Identify an unrecognized license blob with ScanCode, cached by SHA-256."""
    digest = sha256(rights_bytes).hexdigest()
    if runner is None and digest in _SCANCODE_MEMORY:
        return _SCANCODE_MEMORY[digest]
    cache_path = None
    if cache_dir is None and os.getenv('DATACOLLECT_SCANCODE_CACHE'):
        cache_dir = Path(os.environ['DATACOLLECT_SCANCODE_CACHE'])
    if cache_dir is not None and runner is None:
        cache_path = Path(cache_dir) / (digest + '.json')
        if cache_path.is_file():
            data = json.loads(cache_path.read_text(encoding='utf-8'))
            _SCANCODE_MEMORY[digest] = data
            return data
    if runner is not None:
        payload = runner(rights_bytes)
    else:
        binary = os.getenv('DATACOLLECT_SCANCODE_BIN') or shutil.which('scancode')
        if not binary:
            return dict(status='unavailable', expression=None, evaluation=None,
                        reason='scancode_not_installed', sha256=digest)
        with TemporaryDirectory() as tmp:
            target = Path(tmp) / 'LICENSE'
            output = Path(tmp) / 'scancode.json'
            target.write_bytes(rights_bytes)
            try:
                subprocess.run([binary, '--license', '--quiet', '--json-pp', str(output), str(target)],
                               check=True, timeout=timeout, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                payload = json.loads(output.read_text(encoding='utf-8'))
            except (OSError, subprocess.SubprocessError, ValueError) as exc:
                return dict(status='error', expression=None, evaluation=None,
                            reason=type(exc).__name__, sha256=digest)
    if isinstance(payload, str):
        expr = payload.strip()
    elif isinstance(payload, dict):
        files = payload.get('files') or []
        entry = files[0] if files else payload
        expr = (entry.get('detected_license_expression_spdx')
                or entry.get('detected_license_expression') or '').strip()
    else:
        expr = ''
    if not expr or expr.upper() == 'NONE':
        result = dict(status='no_license', expression=expr or None, evaluation=None, sha256=digest)
    else:
        ev = evaluate_spdx(expr)
        result = dict(status=ev['status'], expression=expr, evaluation=ev, sha256=digest)
    if runner is None:
        _SCANCODE_MEMORY[digest] = result
        if cache_path is not None:
            cache_path.parent.mkdir(parents=True, exist_ok=True)
            temp = cache_path.with_name(f'.{cache_path.name}.{os.getpid()}')
            temp.write_text(json.dumps(result, ensure_ascii=False), encoding='utf-8')
            temp.replace(cache_path)
    return result
