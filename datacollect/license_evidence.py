"""Find local licensing declarations for review, never infer permission."""
import re
from pathlib import Path, PurePosixPath
from urllib.parse import urlsplit

RIGHTS_NAME = re.compile(
    r'^(?:licen[cs]e(?:s|[_-].*)?|copying(?:\..*)?|copyright|notice(?:[-_.].*)?|patents|thirdpartynoticetext)(?:\.[^.]+)?$',
    re.I,
)


def native_path(value):
    path = PurePosixPath(value)
    if not path.parts or path.is_absolute() or '..' in path.parts or '\\' in value:
        raise ValueError('invalid native path')
    return path


def member_scope(member, declaration, *, meta_inf=False):
    source = native_path(member)
    parent = native_path(declaration).parent
    if parent == PurePosixPath('.'):
        return 'root'
    if parent in source.parents:
        return 'ancestor'
    if meta_inf and parent == PurePosixPath('META-INF'):
        return 'archive_declaration'
    return None


def local_file(root, value, *, within=None):
    root = Path(root).resolve()
    path = root / value
    scope = Path(within).resolve() if within is not None else root
    resolved = path.resolve()
    if (not resolved.is_relative_to(root) or not resolved.is_relative_to(scope)
            or within is not None and path.is_symlink()):
        raise ValueError('material path outside evidence root')
    if not resolved.is_file():
        raise FileNotFoundError(path.name)
    return resolved


def declared_materials(root, member, references, *, within=None, meta_inf=False):
    """Map recorded material paths to native ancestry, keeping unavailable evidence explicit."""
    decisions = []
    for ref in references:
        scope = member_scope(member, ref['path'], meta_inf=meta_inf)
        if not RIGHTS_NAME.fullmatch(native_path(ref['path']).name) or scope is None:
            continue
        item = {'native_path': ref['path'], 'scope': scope}
        try:
            path = local_file(root, ref['local_path'], within=within)
            if ref.get('bytes') is not None and path.stat().st_size != int(ref['bytes']):
                raise ValueError('retained byte count differs from acquisition record')
            if not path.stat().st_size:
                raise ValueError('empty declaration')
            item.update(local_path=path.relative_to(Path(root).resolve()).as_posix(), status='located_unreviewed')
        except (OSError, ValueError) as error:
            item.update(status='unavailable', reason=type(error).__name__)
        decisions.append(item)
    return sorted(decisions, key=lambda row: row['native_path'])


def directory_materials(root, member, evidence_root):
    """Inspect only immediate files beside the object and in its ancestors."""
    evidence_root = Path(evidence_root)
    if evidence_root.is_symlink():
        raise ValueError('evidence directory points outside the recorded tree')
    evidence_root = evidence_root.resolve()
    refs = []
    for parent in native_path(member).parents:
        folder = evidence_root / parent
        if folder.resolve() != folder or not folder.is_dir():
            continue
        for file in folder.iterdir():
            if RIGHTS_NAME.fullmatch(file.name):
                refs.append({'path': (parent / file.name).as_posix(), 'local_path': file})
    return declared_materials(root, member, refs, within=evidence_root)


def origin(url):
    part = urlsplit(url)
    if part.scheme != 'https' or not part.hostname or part.username or part.password:
        raise ValueError('evidence requires an explicit HTTPS origin')
    return part.hostname, part.port or 443


def publisher_terms(root, source_url, reference):
    """Record local terms with an explicit exact object binding and same publisher origin."""
    if reference['source_url'] != source_url or origin(reference['terms_url']) != origin(source_url):
        raise ValueError('publisher terms do not match object and origin')
    path = local_file(root, reference['local_path'])
    if not path.stat().st_size:
        raise ValueError('empty publisher terms')
    return dict(native_path=reference['terms_url'], scope='publisher_terms',
                local_path=path.relative_to(Path(root).resolve()).as_posix(), status='located_unreviewed')
