"""Read an existing Debian Sources.xz for GitHub project leads. No network or task registration."""
import argparse
import csv
from itertools import chain
import lzma
from pathlib import Path
import re
import sys

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from datacollect.supply_feeder import NON_ENGINEERING, PROHIBITED


# Use the binary package sections, as the source section is often just "misc".
DOMAINS = {
    'database': 'Storage', 'interpreters': 'Language Runtime', 'math': 'Scientific Computing',
    'graphics': 'Graphics', 'gnome': 'User Interfaces', 'kde': 'User Interfaces', 'x11': 'User Interfaces',
    'devel': 'Developer Tools', 'libdevel': 'System Libraries',
}
ROOT = re.compile(r'https://github\.com/([a-zA-Z0-9_-][a-zA-Z0-9_.-]*/[a-zA-Z0-9_-][a-zA-Z0-9_.-]*)/?')
ORIGINAL = re.compile(r'[a-f0-9]{64}\s+(\d+)\s+\S+\.orig\.tar\.(?:gz|xz|bz2|lzma|zst)')
ASSETS = re.compile(r'(?:^|[-_./])(?:themes?|icons?|datasets?|fixtures?|wallpapers?|binaries)(?:$|[-_./])')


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
                    key = project.casefold()
                    if key not in excluded and not any(rule.search(key) for rule in (PROHIBITED, NON_ENGINEERING, ASSETS)):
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


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument('sources', type=Path)
    parser.add_argument('--seeds', type=Path, default=Path(__file__).resolve().parents[1]/'examples/feeder_projects.csv')
    parser.add_argument('--feeder', type=Path, help='Exclude projects already scanned under this feeder output')
    args = parser.parse_args()
    with args.seeds.open(encoding='utf-8-sig', newline='') as stream:
        excluded = {r['project'].casefold().removesuffix('.git') for r in csv.DictReader(stream)}
    if args.feeder:
        folder = args.feeder/'inventory'
        excluded.update(p.parent.relative_to(folder).as_posix().casefold()
                        for p in folder.glob('*/*/discovery.json'))
    writer = csv.writer(sys.stdout, lineterminator='\n')
    writer.writerow(['project', 'domain'])
    writer.writerows(catalog_rows(args.sources, excluded))


if __name__ == '__main__':
    main()
