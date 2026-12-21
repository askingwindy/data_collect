"""Internal review of fixed Git evidence, not approval to redistribute a package.

The reference commit locates the inspected root and accompanying notices. Reuse is
conditional on the same Git blob contents and paths in the candidate's own tree.
"""
from typing import NamedTuple


class Grant(NamedTuple):
    commit: str
    family: str
    root: str
    blobs: dict[str, str]


GRANTS = {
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
