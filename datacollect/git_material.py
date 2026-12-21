"""Read immutable Git trees and patch objects without checking out or running repository code."""
from collections import defaultdict
from contextlib import contextmanager
import fcntl
import os
import re
import subprocess
import tempfile
import time
from hashlib import sha1
from datetime import datetime, timezone
from pathlib import PurePosixPath

from .github_native import SHA, project_name
from .source_filter import PR_FILE_LIMIT, path_reason
from .resources import check_bytes


LICENSE = re.compile(r'(?:licen[cs]es?|copying|copyright|notice)(?:[-._].*)?$', re.I)


class _MissingPullRef(ConnectionError):
    """Git rejected a named pull ref before it fetched the rest of the group."""


def _directory_groups(ancestors):
    """A trailing slash asks ls-tree for that directory's immediate children."""
    group, size = {}, 0
    for path in sorted(ancestors | {'.'}):
        spec = '.' if path == '.' else path + '/'
        cost = len(spec.encode()) + 1
        if group and size + cost > 65536:
            yield group
            group, size = {}, 0
        group[path] = spec
        size += cost
    yield group


class GitObjects:
    def __init__(self, work, project):
        project = project_name(project)
        self.root = work / 'git' / (project + '.git')
        self.remote = f'https://github.com/{project}.git'
        self.fetches = 0

    def git(self, *args, data=None):
        cmd = ['git', '--literal-pathspecs', *args]
        try:
            # Bound output before materializing a diff or batch of blobs in memory.
            with tempfile.TemporaryFile() as output, tempfile.TemporaryFile() as errors, \
                    tempfile.TemporaryFile() as input_file:
                input_file.write(data or b'')
                input_file.seek(0)
                with subprocess.Popen(cmd, cwd=self.root, stdin=input_file, stdout=output, stderr=errors,
                                      env=dict(os.environ, GIT_TERMINAL_PROMPT='0', LC_ALL='C')) as child:
                    started = time.monotonic()
                    try:
                        while child.poll() is None:
                            check_bytes(os.fstat(output.fileno()).st_size + os.fstat(errors.fileno()).st_size)
                            if time.monotonic() - started > 1800:
                                raise subprocess.TimeoutExpired(cmd, 1800)
                            try:
                                child.wait(timeout=0.02)
                            except subprocess.TimeoutExpired:
                                pass
                        check_bytes(os.fstat(output.fileno()).st_size + os.fstat(errors.fileno()).st_size)
                    except BaseException:
                        child.kill()
                        child.wait()
                        raise
                    output.seek(0)
                    errors.seek(0)
                    result = subprocess.CompletedProcess(cmd, child.returncode, output.read(), errors.read())
        except subprocess.TimeoutExpired as error:
            raise TimeoutError(f'Git {args[0]} timed out') from error
        if result.returncode:
            if args[0] == 'fetch':
                missing = re.search(rb"(?m)^fatal: couldn't find remote ref (refs/pull/[0-9]+/head)$",
                                    result.stderr)
                if missing:
                    raise _MissingPullRef(missing[1].decode())
                raise ConnectionError('Cannot fetch pinned Git objects')
            raise ValueError(f'Git {args[0]} failed: {result.stderr.decode(errors="replace")[:240]}')
        return result.stdout

    @contextmanager
    def _locked_cache(self):
        self.root.mkdir(parents=True, exist_ok=True)
        with (self.root / 'fetch.lock').open('a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            if not (self.root / 'HEAD').exists():
                self.git('init', '--bare')
            yield

    def prefetch(self, numbers, *, head=None):
        """Warm one repository. Exact commit and parent verification still runs in read()."""
        if not 1 <= len(numbers) <= 100 or any(type(n) is not int or n <= 0 for n in numbers):
            raise ValueError('Expected 1..100 positive PR numbers')
        with self._locked_cache():
            if head and b' commit ' in self.git('cat-file', '--batch-check', data=(head + '\n').encode()):
                return 0
            # Another worker may have warmed an overlapping set while we waited.
            # Refresh the current ref if its expected head is still absent.
            names = [f'refs/cache/pull/{n}' for n in numbers]
            cached = self.git('cat-file', '--batch-check', data=('\n'.join(names) + '\n').encode())
            refs = [f'+refs/pull/{n}/head:{name}'
                    for n, name, line in zip(numbers, names, cached.splitlines(), strict=True)
                    if b' commit ' not in line or (head and n == numbers[0])]
            if not refs:
                return 0
            args = ('fetch', '--no-tags', '--no-auto-gc', '--depth=6', self.remote)
            self.fetches += 1
            try:
                self.git(*args, *refs)
            except _MissingPullRef as exc:
                # One bounded salvage attempt for peers. Preserve the original
                # failure for the attempt log and normal pinned-object fallback.
                peers = [ref for ref in refs if ref.partition(':')[0] != '+' + str(exc)]
                if 0 < len(peers) < len(refs):
                    self.fetches += 1
                    self.git(*args, *peers)
                raise
            return 1

    def ensure(self, commits):
        ids = sorted(set(commits))
        if not ids or not all(SHA.fullmatch(oid) for oid in ids):
            raise ValueError('Invalid Git commit id')
        with self._locked_cache():
            known = self.git('cat-file', '--batch-check', data=('\n'.join(ids) + '\n').encode())
            missing = [oid for oid, line in zip(ids, known.decode().splitlines(), strict=True)
                       if ' commit ' not in line]
            for i in range(0, len(missing), 100):
                self.fetches += 1
                # Advertise local tips during subsequent fetches so the server can omit shared trees.
                refs = [f'{oid}:refs/cache/{oid}' for oid in missing[i:i + 100]]
                self.git('fetch', '--no-tags', '--no-auto-gc', '--depth=1', self.remote, *refs)

    def sizes(self, ids):
        if not ids:
            return {}
        result = self.git('cat-file', '--batch-check', data=('\n'.join(ids) + '\n').encode())
        sizes = {}
        for oid, line in zip(ids, result.decode().splitlines(), strict=True):
            actual, kind, size = line.split()
            if actual != oid or kind != 'blob':
                raise ValueError('Incomplete Git blob inventory')
            sizes[oid] = int(size)
        return sizes

    def _contents(self, ids, kind):
        for i in range(0, len(ids), 128):
            group = ids[i:i + 128]
            data = self.git('cat-file', '--batch', data=('\n'.join(group) + '\n').encode())
            cursor = 0
            for expected in group:
                end = data.index(b'\n', cursor)
                oid, actual, size = data[cursor:end].decode().split()
                start = end + 1
                cursor = start + int(size) + 1
                raw = data[start:cursor - 1]
                digest = sha1(f'{kind} {size}\0'.encode() + raw).hexdigest()
                if (oid != expected or actual != kind or len(raw) != int(size)
                        or digest != oid or data[cursor - 1:cursor] != b'\n'):
                    raise ValueError(f'Git {kind} differs from requested object or size')
                yield raw
            if cursor != len(data):
                raise ValueError('Unexpected Git batch result')

    def blobs(self, files):
        contents = self._contents([f['blob'] for f in files], 'blob')
        for entry, raw in zip(files, contents, strict=True):
            if len(raw) != entry['size']:
                raise ValueError('Git file differs from registered blob or size')
            try:
                if b'\0' in raw:
                    entry['why'] = 'binary'
                else:
                    entry['text'] = raw.decode()
            except UnicodeDecodeError:
                entry['why'] = 'encoding'

    def patches(self, sha, parent):
        args = ('--raw', '-z', '--patch', '--full-index', '--no-abbrev', '--no-color',
                '--no-ext-diff', '--no-textconv', '--no-renames', '--ignore-submodules=none',
                '--submodule=short')
        raw = (self.git('diff', *args, parent, sha) if parent else
               self.git('diff-tree', '--root', '-r', '--no-commit-id', *args, sha))
        if not raw:
            return []
        entries, content = raw.split(b'\0\0', 1)
        fields = entries.split(b'\0')
        chunks = iter(re.split(rb'(?m)(?=^diff --git )', content)[1:])
        changes, blobs = [], set()
        for meta, name in zip(fields[::2], fields[1::2], strict=True):
            old_mode, mode, old, new, status = meta.decode().lstrip(':').split()
            diff = next(chunks, None)
            if diff is None:
                raise ValueError('Missing Git file patch')
            if status == 'T':
                # One raw type-change record has two patches, a delete and an add.
                added = next(chunks, b'')
                if (diff.partition(b'\n')[0] != added.partition(b'\n')[0]
                        or b'\ndeleted file mode ' + old_mode.encode() + b'\n' not in diff
                        or b'\nnew file mode ' + mode.encode() + b'\n' not in added):
                    raise ValueError('Unpaired Git type change')
                diff += added
            path = name.decode()
            change = dict(path=path, status={'A': 'added', 'D': 'removed'}.get(status, 'modified'),
                          before=old, after=new)
            why = path_reason(path)
            if '160000' in (old_mode, mode):
                why = 'submodule'
            else:
                if '120000' in (old_mode, mode):
                    why = 'symlink'
                blobs.update(oid for oid in (old, new) if oid != '0' * 40)
            if b'\nBinary files ' in diff:
                why = 'binary'
            if not why:
                try:
                    change['diff'] = diff.decode()
                except UnicodeDecodeError:
                    why = 'encoding'
            if why:
                change.update(why=why, diff='')
            changes.append(change)
        if next(chunks, None) is not None:
            raise ValueError('Unexpected extra Git file patch')
        sizes = self.sizes(sorted(blobs))
        for patch in changes:
            patch['size'] = max(sizes.get(patch[k], 0) for k in ('before', 'after'))
            if patch['size'] > PR_FILE_LIMIT:
                patch.update(why='oversize', diff='')
        return changes

    def first_dates(self, source, files):
        # A shallow boundary looks like a mass file addition. Never date files from it.
        if self.git('rev-parse', '--is-shallow-repository').strip() != b'false':
            source['first_date_basis'] = 'unverified: shallow Git history'
            return
        history = self.git('log', '--format=%x00%ct %H', '--root', '--no-renames', '--diff-filter=A',
                           '-z', '--name-only', source['sha'])
        for block in history.strip(b'\0').split(b'\0\0'):
            header, _, paths = block.partition(b'\0\n')
            if not paths:
                continue
            ts, commit = header.decode().split()
            when = datetime.fromtimestamp(int(ts), timezone.utc).date().isoformat()
            for path in paths.split(b'\0'):
                record = files.get(path.decode(errors='replace'))
                if record is not None and when < record.get('first_date', '9999-12-31'):
                    record.update(first_date=when, first_commit=commit)
        source['first_date_basis'] = 'earliest UTC commit adding each path in full reachable Git history'

    def tree_entries(self, head, ancestors):
        if ancestors is None:
            yield from self.git('ls-tree', '-r', '-z', head).split(b'\0')
            return
        # Request all needed directories together, including their license siblings.
        # Regroup the result to keep the original root-first, last-child-first order.
        folders = defaultdict(list)
        for group in _directory_groups(ancestors):
            raw = self.git('ls-tree', '-t', '-z', head, '--', *group.values())
            for entry in raw.split(b'\0'):
                if not entry:
                    continue
                path = entry.partition(b'\t')[2]
                parent = path.rpartition(b'/')[0].decode() or '.'
                if parent in group:
                    folders[parent].append(entry)
        pending = ['.']
        while pending:
            for entry in folders.pop(pending.pop(), ()):
                if entry.startswith(b'040000 tree '):
                    path = entry.partition(b'\t')[2].decode()
                    if path in ancestors:
                        pending.append(path)
                else:
                    yield entry

    def root_readme(self, commit):
        """Use the already fetched pre-PR tree. Only the root directory and one blob are needed."""
        for entry in self.git('ls-tree', '-z', commit).split(b'\0'):
            if not entry:
                continue
            meta, name = entry.split(b'\t', 1)
            mode, kind, oid = meta.decode().split()
            path = name.decode()
            if kind == 'blob' and mode.startswith('100') and PurePosixPath(path).stem.lower() == 'readme':
                raw, = self._contents([oid], 'blob')
                if raw and b'\0' not in raw:
                    try:
                        return dict(sha=commit, path=path, blob=oid, excerpt=raw.decode()[:4096])
                    except UnicodeDecodeError:
                        continue
        return None

    def restore_evidence(self, data):
        """Prove an upstream-equivalent final path using only the cached Git trees."""
        from .assembly import patch_inventory

        commits, head = data['commits'], data['sha']
        index = next((i for i in reversed(range(len(commits))) if commits[i].get('second_parent')), None)
        _, missing = patch_inventory(data)
        if index is None or not missing or commits[-1]['sha'] != head:
            raise ValueError('Missing PR file at HEAD')
        base = commits[index]['second_parent']
        later = {p['path'] for c in commits[index+1:] for p in c['patches']}
        earlier = missing.keys() - later
        if not SHA.fullmatch(base) or (earlier and (
                not earlier <= {p['path'] for c in commits[:index] for p in c['patches']}
                or any(p['path'] in earlier for p in commits[index]['patches']))):
            raise ValueError('Missing PR file at HEAD')
        # A change already present on both parents can disappear from the net
        # inventory at the merge. Require the actual first-parent chain back
        # through the original rounds in this case, including the merge itself.
        start = 0 if earlier else index
        headers = self._contents([c['sha'] for c in commits[start:]], 'commit')
        for n, raw in enumerate(headers, start):
            parents = [line[7:].decode() for line in raw.partition(b'\n\n')[0].splitlines()
                       if line.startswith(b'parent ')]
            first = commits[n]['parent']
            # Prior rounds can also be two-parent merges. Check each against
            # its own recorded upstream, keeping the last merge as the net base.
            second = commits[n].get('second_parent')
            expected = [first, second] if second else ([first] if first else [])
            if parents != expected or (n > start and first != commits[n-1]['sha']):
                raise ValueError('Restored path merge ancestry disagrees with Git')
        if earlier:
            changed = self.git('diff', '--name-only', '-z', '--no-renames', '--ignore-submodules=none',
                               commits[index]['parent'], head, '--').split(b'\0')
            if earlier.intersection(path.decode() for path in changed):
                raise ValueError('Pre-merge path differs from first parent')

        changes = {}
        fields = self.git('diff', '--raw', '-z', '--no-renames', '--no-abbrev',
                          '--ignore-submodules=none', base, head, '--').split(b'\0')[:-1]
        for meta, path in zip(fields[::2], fields[1::2], strict=True):
            status = meta.split()[-1]
            changes[path.decode()] = {b'A': 'added', b'D': 'removed', b'M': 'modified'}.get(status)
        if None in changes.values() or changes != {f['path']: f['status'] for f in data['files']}:
            raise ValueError('PR net change inventory disagrees with Git')

        # Absence from the full diff proves identical mode and object in both trees.
        restored = {}
        for path, oid in missing.items():
            entry = self.git('ls-tree', '-z', head, '--', path)
            meta, _, name = entry.partition(b'\t')
            if name != path.encode() + b'\0':
                raise ValueError('Missing PR file at HEAD')
            mode, kind, blob = meta.decode().split()
            if mode not in ('100644', '100755') or kind != 'blob' or blob != oid:
                raise ValueError('Restored path differs from final patch')
            restored[path] = dict(mode=mode, blob=blob)
        return dict(head=head, base=base, changes=changes, restored=restored)

    def read(self, source, commits, changed):
        head = source['sha']
        self.ensure([head] + [c['oid'] for c in commits])
        if changed is not None:
            targets = {f['path']: f['changeType'].lower() for f in changed}
            # Read the underlying commit headers: shallow revision walks hide parents.
            parents = []
            contents = self._contents([c['oid'] for c in commits], 'commit')
            for raw, commit in zip(contents, commits, strict=True):
                header = raw.split(b'\n\n', 1)[0]
                ids = [line[7:].decode() for line in header.splitlines() if line.startswith(b'parent ')]
                supplied = commit.get('parents')
                if supplied is not None and (ids[0] if ids else None) != (
                        supplied['nodes'][0]['oid'] if supplied['nodes'] else None):
                    raise ValueError('PR commit parent evidence disagrees with Git')
                parents.append(ids)
            first = [ids[0] if ids else None for ids in parents]
            extra = [oid for ids in parents for oid in ids]
            if extra:
                self.ensure(extra)
            if not source.get('domain') and first and first[0]:
                source['repository_readme'] = self.root_readme(first[0])
            source['commits'] = []
            patch_bytes = 0
            for commit, ids in zip(commits, parents, strict=True):
                sha = commit['oid']
                parent = ids[0] if ids else None
                patches = self.patches(sha, parent)
                patch_bytes += sum(len(p.get('diff', '').encode()) for p in patches)
                check_bytes(patch_bytes)
                for other in ids[1:]:
                    # A non-net path identical to another parent (mode, blob, or
                    # absence) is a sync, not evidence of independent PR work.
                    different = set(self.git('diff', '--name-only', '-z', '--no-renames',
                                             '--ignore-submodules=none', other, sha).split(b'\0'))
                    for change in patches:
                        if change['path'] not in targets and change['path'].encode() not in different:
                            change.update(merge_parent_sync=other, diff='')
                source['commits'].append(dict(sha=sha, parent=parent, message=commit['message'], patches=patches))
                if len(ids) == 2:
                    source['commits'][-1]['second_parent'] = ids[1]
            # Walk HEAD once, including directories of temporary, deleted and reviewed paths.
            # A grant changed at any intermediate commit is checked from the patch inventory.
            paths = set(targets)
            paths.update(p['path'] for c in source['commits'] for p in c['patches'] if p['diff'])
            paths.update(c['path'] for c in source.get('review_comments', []) if c.get('diff_hunk'))
            ancestors = {str(p) for path in paths for p in PurePosixPath(path).parents}
        else:
            targets = ancestors = None
            patch_bytes = 0

        files, licenses, load = {}, [], []
        for entry in self.tree_entries(head, ancestors):
            if not entry:
                continue
            meta, name = entry.split(b'\t', 1)
            mode, kind, oid = meta.decode().split()
            path = name.decode()
            selected = targets is None or path in targets
            is_license = (kind == 'blob' and LICENSE.fullmatch(path.rsplit('/', 1)[-1])
                          and (ancestors is None or str(PurePosixPath(path).parent) in ancestors))
            if not selected and not is_license:
                continue
            record = dict(path=path, blob=oid, mode=mode)
            if selected:
                files[path] = record
            if is_license:
                licenses.append(record)
            if kind != 'blob':
                record.update(why='submodule', size=0)
            elif mode == '120000':
                record['why'] = 'symlink'
            elif not is_license and (why := path_reason(path)):
                record['why'] = why
            if kind == 'blob':
                load.append(record)
        sizes = self.sizes(sorted({e['blob'] for e in load}))
        for entry in load:
            entry['size'] = sizes[entry['blob']]
            if targets is not None and entry['size'] > PR_FILE_LIMIT and entry not in licenses:
                entry['why'] = 'oversize'
        retained = [e for e in load if 'why' not in e]
        check_bytes(patch_bytes + sum(e['size'] for e in retained))
        self.blobs(retained)
        if targets is not None:
            for path, status in targets.items():
                if status == 'deleted':
                    if path in files:
                        raise ValueError('Deleted PR path still present at HEAD')
                    files[path] = dict(path=path, status='removed')
                else:
                    if path not in files:
                        raise ValueError('Missing PR file at HEAD')
                    files[path]['status'] = status
        else:
            self.first_dates(source, files)
        licenses.sort(key=lambda e: ('/' in e['path'], not e['path'].lower().startswith(('license', 'licence', 'copying')),
                                     e['path'].lower() != 'license', e['path']))
        if (not licenses or '/' in licenses[0]['path'] or not licenses[0].get('text', '').strip()
                or not licenses[0]['path'].lower().startswith(('license', 'licence', 'copying'))):
            raise ValueError('Missing root license at fixed Git commit')
        source.update(files=list(files.values()), licenses=licenses)
