"""Read local Debian Sources.xz and Homebrew formula.json for upstream GitHub project leads."""
import argparse
import csv
from itertools import chain
import json
import lzma
from pathlib import Path
import re
import sys

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from datacollect.search_plan import NON_ENGINEERING, PROHIBITED


# Use the binary package sections, as the source section is often just "misc".
DOMAINS = {
    'database': 'Storage', 'interpreters': 'Language Runtime', 'math': 'Scientific Computing',
    'graphics': 'Graphics', 'gnome': 'User Interfaces', 'kde': 'User Interfaces', 'x11': 'User Interfaces',
    'devel': 'Developer Tools', 'libdevel': 'System Libraries',
}
GITHUB = r'https://github\.com/([a-zA-Z0-9_-][a-zA-Z0-9_.-]*/[a-zA-Z0-9_-][a-zA-Z0-9_.-]*)'
ROOT = re.compile(GITHUB + '/?')
# GitHub's generated source archive identifies the upstream repo. Do not infer one from a
# bottle, release attachment, tap, raw file, subdirectory or arbitrary download URL.
ARCHIVE = re.compile(GITHUB + r'/archive/(?:refs/tags/)?[\w.%+-]+\.(?:tar\.gz|zip)')
ORIGINAL = re.compile(r'[a-f0-9]{64}\s+(\d+)\s+\S+\.orig\.tar\.(?:gz|xz|bz2|lzma|zst)')
ASSETS = re.compile(
    r'(?:^|[-_./])(?:themes?|icons?|datasets?|fixtures?|wallpapers?|binary|binaries|fonts?|'
    r'assets?|mirrors?|dist|distributions?|releases|downloads|homebrew|linuxbrew|static|demos?)'
    r'(?:$|[-_./])|\.github\.io$')
EXCLUDED_FORMULA = re.compile(
    r'\b(?:pentest\w*|penetration testing|brute[- ]force|crack(?:er|ing)?|exploitation|'
    r'reverse shell|(?:vulnerability|port|network) scann(?:er|ing)|(?:attack|offensive) (?:framework|toolkit))\b', re.I)


def project_key(project):
    name = project.casefold().removesuffix('.git')
    return 'react/react' if name == 'facebook/react' else name


def excluded_project(key):
    return any(rule.search(key) for rule in (PROHIBITED, NON_ENGINEERING, ASSETS))


def catalog_rows(path, excluded):
    """Use compressed size for discovery priority only. Never treat a package as a sample."""
    projects = {}
    with lzma.open(path, 'rt', encoding='utf-8') as stream:
        homepage, sizes, sections, field = '', [], set(), ''
        for line in chain(stream, ('',)):
            if not line.strip():
                match = ROOT.fullmatch(homepage)
                domain = next((d for section, d in DOMAINS.items() if section in sections), None)
                if match and domain and len(sizes) == 1 and 2_000_000 <= sizes[0] <= 50_000_000:
                    project = re.sub(r'\.git$', '', match[1], flags=re.I)
                    key = project_key(project)
                    if key not in excluded and not excluded_project(key):
                        if key not in projects or sizes[0] > projects[key][0]:
                            projects[key] = sizes[0], project, domain
                homepage, sizes, sections, field = '', [], set(), ''
            elif not line[0].isspace():
                field, _, value = line.partition(':')
                if field == 'Homepage':
                    homepage = value.strip()
            elif field == 'Checksums-Sha256':
                match = ORIGINAL.fullmatch(line.strip())
                if match:
                    sizes.append(int(match[1]))
            elif field == 'Package-List':
                fields = line.split()
                if len(fields) >= 3 and fields[1] == 'deb':
                    sections.add(fields[2])
    for _, project, domain in sorted(projects.values(), reverse=True):
        yield project, domain


# Descriptions provide discovery hints, not per-file classification or licence approval.
FORMULA_DOMAINS = {
    'Storage': r'database|databases|sql|key-value|filesystem',
    'Compiler': r'compiler|compilers|toolchain|assembler',
    'Language Runtime': r'interpreter|language runtime|virtual machine',
    'Distributed Systems': r'distributed|kubernetes|cluster',
    'Networking': r'network|networking|http|dns|tcp|udp|proxy',
    'Scientific Computing': r'scientific|mathematical|numerical|simulation',
    'Graphics': r'graphics|rendering|3d',
    'Image Processing': r'image|images|jpeg|png',
    'Multimedia': r'audio|video|multimedia',
    'Data Processing': r'data processing|analytics|spreadsheet|csv|json|xml',
    'System Libraries': r'library|libraries',
    'Developer Tools': r'cli|command[- ]line|debugger|linter|build tool|git|test runner',
}


def formula_rows(path):
    """Return only repository names, never the package sources or formula contents."""
    formulas = json.loads(Path(path).read_bytes())
    if not isinstance(formulas, list):
        raise ValueError('Expected a Homebrew formula array')
    for row in formulas:
        if not isinstance(row, dict) or row.get('disabled') or row.get('deprecated'):
            continue
        homepage = row.get('homepage')
        match = ROOT.fullmatch(homepage) if isinstance(homepage, str) else None
        if not match:
            urls = row.get('urls')
            stable = urls.get('stable') if isinstance(urls, dict) else None
            url = stable.get('url') if isinstance(stable, dict) else None
            if not isinstance(url, str):
                continue
            match = ROOT.fullmatch(url) or ARCHIVE.fullmatch(url)
        if not match:
            continue
        project = re.sub(r'\.git$', '', match[1], flags=re.I)
        desc = row.get('desc') if isinstance(row.get('desc'), str) else ''
        if excluded_project(project_key(project)) or PROHIBITED.search(desc) or EXCLUDED_FORMULA.search(desc):
            continue
        domain = next((domain for domain, words in FORMULA_DOMAINS.items()
                       if re.search(r'\b(?:' + words + r')\b', desc, re.I)), 'Software Engineering')
        lead = dict(project=project, domain=domain, catalog_source='homebrew')
        if isinstance(row.get('license'), str) and row['license'].strip():
            lead['spdx'] = row['license'].strip()
        yield lead


def load_catalogs(paths):
    """Merge in input order. Keep one upstream identity across catalogues and aliases."""
    leads, errors = {}, []
    for path in dict.fromkeys(map(Path, paths)):
        try:
            if path.suffix.casefold() == '.json':
                rows = formula_rows(path)
            else:
                rows = (dict(project=p, domain=d, catalog_source='debian') for p, d in catalog_rows(path, set()))
            for row in rows:
                lead = leads.setdefault(project_key(row['project']), row)
                if row.get('spdx') and not lead.get('spdx'):
                    lead['spdx'] = row['spdx']
        except (OSError, ValueError, lzma.LZMAError, EOFError) as exc:
            errors.append(dict(source=str(path), reason=str(exc)[:300]))
    return list(leads.values()), errors


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument('sources', type=Path, nargs='?')
    parser.add_argument('--catalog', type=Path, action='append', default=[],
                        help='Local Debian Sources.xz or Homebrew formula.json (repeatable)')
    parser.add_argument('--seeds', type=Path, default=Path(__file__).resolve().parents[1]/'examples/feeder_projects.csv')
    parser.add_argument('--feeder', type=Path, help='Exclude projects already scanned under this feeder output')
    args = parser.parse_args()
    paths = ([args.sources] if args.sources else []) + args.catalog
    if not paths:
        parser.error('Supply at least one catalogue')
    with args.seeds.open(encoding='utf-8-sig', newline='') as stream:
        excluded = {project_key(r['project']) for r in csv.DictReader(stream)}
    if args.feeder:
        folder = args.feeder/'inventory'
        excluded.update(project_key(p.parent.relative_to(folder).as_posix())
                        for p in folder.glob('*/*/discovery.json'))
    rows, errors = load_catalogs(paths)
    for error in errors:
        print(json.dumps(error, ensure_ascii=False), file=sys.stderr)
    writer = csv.writer(sys.stdout, lineterminator='\n')
    writer.writerow(['project', 'domain'])
    writer.writerows((r['project'], r['domain']) for r in rows if project_key(r['project']) not in excluded)
    return int(bool(errors) and not rows)


if __name__ == '__main__':
    raise SystemExit(main())
