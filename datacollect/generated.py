"""Generated path hints for discovery."""
import re


# Keep versioned package exports and embedded GPU binaries distinct from normal platform sources.
GENERATED_PATH = re.compile(
    r'(^|[/_.-])(generated|autogen|min|pb|g|gen)([/_.-]|$)|\.d\.ts$|'
    r'(?:^|/)pkg/(?:[^/]+/)+go1[0-9]{2}_export(?:_[a-z0-9]+_[a-z0-9]+)?\.go$|'
    r'(?:^|/)fused_multihead_attention_(?:v\d+_)?(?:il_)?(?:fp|int)\d+_\d+_\d+_kernel\.sm\d+\.(?:cc|cpp)$')


HINTS = {
    'test': re.compile(r'(^|[/_.-])(tests?|testing|testdata|fixtures?|specs?|benchmarks?)([/_.-]|$)|tests?\.\w+$'),
    'vendor': re.compile(r'(^|/)(vendor|third[_-]?party|node_modules|deps|external|vendored)/'),
    'generated': GENERATED_PATH,
    # Hint on distributed browser scripts, not every source file under e.g. Unity's Assets/.
    'static_asset': re.compile(r'(?:^|/)(?:(?:_?static|assets|public/js|ace-builds)/.+|'
                               r'dist/plotly(?:-basic|-cartesian|-finance|-geo(?:-assets)?|-gl[23]d|-map)?|'
                               r'swagger-ui/swagger-ui(?:-es-bundle(?:-core)?|-bundle|-standalone-preset)?|'
                               r'ace/(?:ace|(?:mode|worker|theme|ext|keybinding)-[^/]+))\.m?js$'),
    'header': re.compile(r'\.h(h|pp|xx)?$'),
}
