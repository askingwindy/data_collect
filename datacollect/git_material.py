"""Read immutable Git trees and patch objects without checking out or running repository code."""
from collections import defaultdict
from contextlib import contextmanager
import fcntl
import json
import os
import posixpath
import re
import subprocess
import tempfile
import time
from hashlib import sha1, sha256
from datetime import datetime, timezone
from pathlib import PurePosixPath

from . import reference
from .github_native import SHA, project_name
from .source_filter import (PR_FILE_LIMIT, PR_COMMIT_LIMIT, PR_CHANGED_FILE_LIMIT,
                            PR_FETCH_DEPTH_LIMIT, path_reason)
from .resources import check_bytes
from .engineering import SourceRejected


LICENSE = re.compile(r'(?:licen[cs]es?|copying|copyright|notice)(?:[-._].*)?$', re.I)
LOCAL_GIT_SHORT_BYTE_LIMIT = 56_000


def license_catalog(path):
    return path.lower().startswith(('licenses/', 'licences/'))


def license_file(path):
    return license_catalog(path) or bool(LICENSE.fullmatch(path.rsplit('/', 1)[-1]))


class MissingRootLicense(ValueError):
    """Root grant evidence is unresolved; confirmed complete-tree absence is typed separately."""


class ConfirmedMissingRootLicense(MissingRootLicense, SourceRejected):
    """A complete fixed tree/archive proves that no root license grant exists."""

    def __init__(self, message='Missing root license at fixed Git commit', *, sha=None, scope='complete_fixed_git_tree'):
        SourceRejected.__init__(self, 'no_root_license', message)
        self.evidence = dict(scope=scope, sha=sha, root_grant_files=0)


class ReconstructionMismatch(ValueError):
    """Local Git history cannot uniquely match platform PR commit/file counts."""


class RepoCostDeferred(ValueError):
    """A reversible Repo retrieval cost policy, independent of source quality."""

    def __init__(self, message, *, budget_kind='fetch_bytes', budget_limit=None):
        super().__init__(message)
        self.budget_kind = budget_kind
        self.budget_limit = budget_limit


def repo_disk_kb_limit():
    """GitHub diskUsage is an estimate in KiB; zero disables this prescreen."""
    raw = os.getenv('DATACOLLECT_REPO_MAX_DISK_KB', '0').strip()
    if not raw.isdecimal():
        raise ValueError('DATACOLLECT_REPO_MAX_DISK_KB must be a nonnegative integer (0 disables)')
    return int(raw)


def prescreen_repo_cost(row):
    if row.get('kind') != 'repo' or row.get('raw_location') or row.get('rights_location'):
        return
    limit = repo_disk_kb_limit()
    estimate = row.get('repo_disk_kb')
    if limit and type(estimate) is int and estimate > limit:
        raise RepoCostDeferred(f'Repo cost policy: estimated disk_kb={estimate} > {limit}; '
                               'GitHub estimate, not final text size; retry same ID after raising the limit',
                               budget_kind='estimate', budget_limit=limit)


def repo_fetch_byte_limit():
    """Actual retrieval budget, distinct from GitHub disk estimate and final UTF-8 cap."""
    raw = os.getenv('DATACOLLECT_REPO_FETCH_MAX_BYTES', '0').strip()
    if not raw.isdecimal():
        raise ValueError('DATACOLLECT_REPO_FETCH_MAX_BYTES must be a nonnegative integer (0 disables)')
    return int(raw)


def git_selective_enabled():
    from .repo_policy import grouped
    if grouped():
        return True
    return os.getenv('DATACOLLECT_GIT_SELECTIVE',
                     '1' if os.getenv('DATACOLLECT_MODE') == 'prod' else '0') == '1'


def _prescreen_diff_limit(gate):
    raw = os.getenv('DATACOLLECT_LOCAL_GIT_PRESCREEN_DIFF_LIMIT', '').strip()
    if raw:
        return int(raw) if raw.isdecimal() else 0
    return 64_000 if gate is not None else 0


def _prescreen_timeout():
    raw = os.getenv('DATACOLLECT_LOCAL_GIT_PRESCREEN_TIMEOUT', '').strip()
    if not raw:
        return 45.0
    try:
        val = float(raw)
    except ValueError:
        return 45.0
    return val if val > 0 else 45.0


def resolve_default_head(project, *, timeout=30):
    """Zero-GraphQL default branch HEAD resolution using git ls-remote --symref."""
    name = project_name(project)
    cmd = ['git', 'ls-remote', '--symref', f'https://github.com/{name}.git', 'HEAD']
    try:
        proc = subprocess.run(
            cmd, capture_output=True, timeout=timeout,
            env=dict(os.environ, GIT_TERMINAL_PROMPT='0', LC_ALL='C'),
        )
    except subprocess.TimeoutExpired as exc:
        raise TimeoutError(f'git ls-remote timed out for {name}') from exc
    if proc.returncode != 0:
        raise ConnectionError(f'git ls-remote failed for {name}: {proc.stderr.decode(errors="replace")[:200]}')
    branch, sha = None, None
    for line in proc.stdout.decode('utf-8', errors='replace').splitlines():
        if line.startswith('ref: '):
            target = line[5:].split('\t', 1)[0].strip()
            if target.startswith('refs/heads/'):
                branch = target[len('refs/heads/'):]
        elif '\tHEAD' in line:
            candidate = line.split('\t', 1)[0].strip()
            if SHA.fullmatch(candidate):
                sha = candidate
    if not sha:
        raise ValueError(f'Empty or headless repository: {name}')
    return dict(project=name, default_branch=branch, sha=sha)


def fetch_codeload_repo(work, project, sha, *, max_compressed_bytes=None,
                        max_extracted_bytes=None, opener=None, git=None, staged=False):
    """Stream a fixed-tree verified archive to SSD; explicit budgets remain reversible."""
    if not SHA.fullmatch(sha or ''):
        raise ValueError('Invalid commit SHA for codeload fetch')
    from .repo_stream import read_codeload
    loaded = read_codeload(git or GitObjects(work, project), sha, opener=opener,
                           max_compressed_bytes=max_compressed_bytes,
                           max_extracted_bytes=max_extracted_bytes)
    if staged:
        return loaded
    owner = loaded.pop('_staging')
    try:
        loaded['files'] = [dict(record.items()) for record in loaded['files']]
        return loaded
    finally:
        owner.cleanup()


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
        self.project = project
        self.work = work
        self.selective = False
        self.root = work / 'git' / (project + '.git')
        self.remote = f'https://github.com/{project}.git'
        self.fetches = 0
        self._repo_fetch_baseline = None
        self._repo_fetch_limit = None

    def select_pr_cache(self, *, offline_sha=None):
        """Keep optional PR partial objects separate from complete repository caches."""
        from .repo_policy import grouped
        if grouped():
            self.selective = True
            self.root = self.work / 'git-grouped' / (self.project + '.git')
            return
        if git_selective_enabled():
            # Retained originals may predate the switch. Offline evidence reads
            # can still use their complete cache without migrating or fetching.
            if offline_sha and not self.selective and (self.root / 'HEAD').exists():
                known = self.git('cat-file', '--batch-check', data=(offline_sha + '\n').encode())
                if b' commit ' in known:
                    return
            self.selective = True
            self.root = self.work / 'git-selective' / (self.project + '.git')

    def select_repo_cache(self, *, offline_sha=None, transport=None):
        from .repo_policy import grouped
        if offline_sha and self.selective:
            return
        transport = transport or os.getenv('DATACOLLECT_REPO_TRANSPORT', 'codeload' if grouped() else
                                           'selective' if os.getenv('DATACOLLECT_MODE') == 'prod' else 'git')
        if transport == 'git':
            if self.selective:
                self.root = self.work / 'git' / (self.project + '.git')
            self.selective = False
            return
        if grouped():
            self.selective = True
            self.root = self.work / 'git-grouped' / (self.project + '.git')
            return
        if transport not in ('selective', 'codeload'):
            return
        if offline_sha and not self.selective and (self.root / 'HEAD').exists():
            known = self.git('cat-file', '--batch-check', data=(offline_sha + '\n').encode())
            if b' commit ' in known:
                return
        self.selective = True
        self.root = self.work / 'git-repo-selective' / (self.project + '.git')

    def _prescreen_root_training(self, roots):
        """Reuse the existing root-grant prohibition before source body I/O.

        Unknown/dual grants and symlinks retain the complete normal review;
        this prescreen never supplies a positive license decision.
        """
        ordered = sorted(roots, key=lambda f: (not f['path'].lower().startswith(('license', 'licence', 'copying')),
                                              f['path'].lower() != 'license', f['path']))
        if not ordered or ordered[0].get('mode') == '120000':
            return
        from .machine_checks import _training_clause
        raw, = self._contents([ordered[0]['blob']], 'blob')
        if _training_clause(raw.decode('utf-8-sig', errors='ignore')):
            raise SourceRejected('no_training_clause', 'Root license prohibits training (no_training_clause)')

    def _object_bytes(self):
        # Repo fetches retain incoming packs (fetch.unpackLimit=1), so scanning
        # just this directory bounds retrieval without walking cached blobs.
        # This measures pack cache growth, not exact network traffic.
        total = 0
        try:
            entries = os.scandir(self.root / 'objects' / 'pack')
        except FileNotFoundError:
            return 0
        with entries:
            for entry in entries:
                try:
                    total += entry.stat().st_size
                except FileNotFoundError:
                    pass  # index-pack may rename its temporary pack concurrently.
        return total

    def _check_repo_fetch_budget(self):
        if self._repo_fetch_baseline is not None:
            received = max(0, self._object_bytes() - self._repo_fetch_baseline)
            if self._repo_fetch_limit and received > self._repo_fetch_limit:
                raise RepoCostDeferred(f'Repo cost policy: actual Git object cache growth={received} '
                                       f'> {self._repo_fetch_limit} bytes; retry same ID with a larger budget',
                                       budget_limit=self._repo_fetch_limit)

    def git(self, *args, data=None, timeout=1800):
        if self.selective and args[0] == 'fetch' and not any(a.startswith('--filter=') for a in args):
            args = (args[0], '--filter=blob:none', *args[1:])
        # A filtered commit in this cache does not imply its blobs are present.
        # Do not advertise such commits as "have" when explicitly fetching
        # blobs: servers may otherwise omit the very objects being requested.
        blob_fetch = self.selective and args[0] == 'fetch' and '--stdin' in args
        config = ['-c', 'fetch.negotiationAlgorithm=noop'] if blob_fetch else []
        if args[0] == 'fetch' and self._repo_fetch_baseline is not None:
            config.extend(['-c', 'fetch.unpackLimit=1'])
        cmd = ['git', '--literal-pathspecs', *config, *args]
        try:
            # Bound output before materializing a diff or batch of blobs in memory.
            with tempfile.TemporaryFile() as output, tempfile.TemporaryFile() as errors, \
                    tempfile.TemporaryFile() as input_file:
                input_file.write(data or b'')
                input_file.seek(0)
                with subprocess.Popen(cmd, cwd=self.root, stdin=input_file, stdout=output, stderr=errors,
                                      env=dict(os.environ, GIT_TERMINAL_PROMPT='0', GIT_NO_LAZY_FETCH='1', LC_ALL='C')) as child:
                    started = time.monotonic()
                    next_budget_check = started
                    try:
                        while child.poll() is None:
                            if args[0] == 'fetch' and time.monotonic() >= next_budget_check:
                                self._check_repo_fetch_budget()
                                next_budget_check = time.monotonic() + 0.1
                            check_bytes(os.fstat(output.fileno()).st_size + os.fstat(errors.fileno()).st_size)
                            if time.monotonic() - started > timeout:
                                raise subprocess.TimeoutExpired(cmd, timeout)
                            try:
                                child.wait(timeout=0.02)
                            except subprocess.TimeoutExpired:
                                pass
                        if args[0] == 'fetch':
                            self._check_repo_fetch_budget()
                        check_bytes(os.fstat(output.fileno()).st_size + os.fstat(errors.fileno()).st_size)
                    except BaseException:
                        if child.poll() is None:
                            try:
                                child.terminate()
                                child.wait(timeout=2.0)
                            except subprocess.TimeoutExpired:
                                child.kill()
                                child.wait()
                            except OSError:
                                if child.poll() is None:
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

    def root_commit(self, sha):
        """Return the unique root commit reachable from the pinned commit, when known."""
        try:
            values = self.git('rev-list', '--max-parents=0', sha).decode().split()
        except (ValueError, OSError):
            return None
        if len(values) != 1 or not SHA.fullmatch(values[0]):
            return None
        # rev-list treats shallow boundaries as roots. Actual commit headers
        # retain the parent IDs and distinguish them from a genuine root.
        try:
            raw, = self._contents(values, 'commit')
        except (ValueError, OSError):
            return None
        if any(line.startswith(b'parent ') for line in raw.partition(b'\n\n')[0].splitlines()):
            return None
        return values[0]

    def source_identity(self, sha):
        """Pinned Git identity; a shared root alone never proves a clone."""
        raw, = self._contents([sha], 'commit')
        header = raw.partition(b'\n\n')[0].splitlines()
        trees = [line[5:].decode() for line in header if line.startswith(b'tree ')]
        if len(trees) != 1 or not SHA.fullmatch(trees[0]):
            raise ValueError('Invalid pinned Git tree')
        return dict(commit_sha=sha, tree_sha=trees[0], root_commit_sha=self.root_commit(sha))

    def _cleanup_stale_locks(self):
        for name in ('shallow.lock', 'HEAD.lock', 'packed-refs.lock'):
            (self.root / name).unlink(missing_ok=True)
        pack_dir = self.root / 'objects' / 'pack'
        if pack_dir.is_dir():
            for tmp in pack_dir.glob('tmp_pack_*'):
                tmp.unlink(missing_ok=True)

    @contextmanager
    def _locked_cache(self):
        self.root.mkdir(parents=True, exist_ok=True)
        with (self.root / 'fetch.lock').open('a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            if not (self.root / 'HEAD').exists():
                self.git('init', '--bare')
            self._cleanup_stale_locks()
            failed = False
            try:
                yield
            except BaseException:
                failed = True
                raise
            finally:
                if failed:
                    self._cleanup_stale_locks()

    def prefetch(self, numbers, *, head=None, timeout=1800):
        """Warm one repository. Exact commit and parent verification still runs in read()."""
        if not 1 <= len(numbers) <= 100 or any(type(n) is not int or n <= 0 for n in numbers):
            raise ValueError('Expected 1..100 positive PR numbers')
        self.select_pr_cache()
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
                self.git(*args, *refs, timeout=timeout)
            except _MissingPullRef as exc:
                # One bounded salvage attempt for peers. Preserve the original
                # failure for the attempt log and normal pinned-object fallback.
                peers = [ref for ref in refs if ref.partition(':')[0] != '+' + str(exc)]
                if 0 < len(peers) < len(refs):
                    self.fetches += 1
                    self.git(*args, *peers, timeout=timeout)
                raise
            return 1

    def ensure(self, commits, *, timeout=1800, depth=1):
        ids = sorted(set(commits))
        if not ids or not all(SHA.fullmatch(oid) for oid in ids):
            raise ValueError('Invalid Git commit id')
        if type(depth) is not int or not 1 <= depth <= PR_FETCH_DEPTH_LIMIT:
            raise ValueError('Invalid Git fetch depth')
        with self._locked_cache():
            known = self.git('cat-file', '--batch-check', data=('\n'.join(ids) + '\n').encode())
            missing = [oid for oid, line in zip(ids, known.decode().splitlines(), strict=True)
                       if ' commit ' not in line]
            for i in range(0, len(missing), 100):
                self.fetches += 1
                # Advertise local tips during subsequent fetches so the server can omit shared trees.
                refs = [f'{oid}:refs/cache/{oid}' for oid in missing[i:i + 100]]
                self.git('fetch', '--no-tags', '--no-auto-gc', f'--depth={depth}', self.remote, *refs, timeout=timeout)

    def fetch_blobs(self, ids, *, timeout=1800):
        """Fetch missing known blobs in one explicit request; never lazy-fetch reads."""
        ids = sorted(set(ids))
        if not ids:
            return
        if not all(isinstance(oid, str) and SHA.fullmatch(oid) for oid in ids):
            raise ValueError('Invalid Git blob id')
        with self._locked_cache():
            raw = self.git('cat-file', '--batch-check', data=('\n'.join(ids) + '\n').encode())
            missing = []
            for oid, line in zip(ids, raw.decode().splitlines(), strict=True):
                fields = line.split()
                if fields == [oid, 'missing']:
                    missing.append(oid)
                elif len(fields) != 3 or fields[:2] != [oid, 'blob']:
                    raise ValueError('Incomplete Git blob inventory')
            if missing:
                self.fetches += 1
                self.git('fetch', '--no-tags', '--no-auto-gc', '--no-write-fetch-head',
                         '--stdin', self.remote, data=('\n'.join(missing) + '\n').encode(), timeout=timeout)
            self.sizes(ids)

    def _plan_pr_blobs(self, source, commits, parents, changed):
        """Describe PR body objects using only verified commit/tree metadata."""
        from .repo_policy import grouped
        ids, paths = set(), {f['path'] for f in changed}
        for commit, parent_ids in zip(commits, parents, strict=True):
            sha = commit['oid']
            args = ('--raw', '-z', '--no-abbrev', '--no-renames', '--no-ext-diff', '--no-textconv',
                    '--ignore-submodules=none')
            raw = (self.git('diff', *args, parent_ids[0], sha) if parent_ids else
                   self.git('diff-tree', '--root', '-r', '--no-commit-id', *args, sha))
            fields = raw.rstrip(b'\0').split(b'\0') if raw else []
            for meta, name in zip(fields[::2], fields[1::2], strict=True):
                old_mode, mode, old, new, _ = meta.decode().lstrip(':').split()
                paths.add(name.decode())
                # Path-filtered assets have no textual context to inspect. Keep
                # their Git IDs and explicit unknown byte sizes, without bodies.
                if grouped() and path_reason(name.decode(), pr=True) and not license_file(name.decode()):
                    continue
                ids.update(oid for file_mode, oid in ((old_mode, old), (mode, new))
                           if file_mode != '160000' and oid != '0' * 40)
        if grouped():
            from .engineering import documentation_path
            relevant = [path for path in paths if not path_reason(path, pr=True)]
            if relevant and all(documentation_path(path) for path in relevant):
                raise SourceRejected('documentation_only_pr', 'Documentation-only PR')
        paths.update(c['path'] for c in source.get('review_comments', []) if c.get('diff_hunk'))
        ancestors = {str(p) for path in paths for p in PurePosixPath(path).parents}
        licenses = []
        for entry in self.tree_entries(source['sha'], ancestors):
            if not entry:
                continue
            meta, name = entry.split(b'\t', 1)
            mode, kind, oid = meta.decode().split()
            path = name.decode()
            is_license = license_file(path)
            if kind == 'blob' and ((path in paths and (not grouped() or not path_reason(path, pr=True))) or is_license or PurePosixPath(path).name == 'Cargo.toml'):
                ids.add(oid)
                if is_license and mode == '120000':
                    licenses.append((path, oid))
        if parents and parents[0]:
            for entry in self.git('ls-tree', '-z', parents[0][0]).split(b'\0'):
                if not entry:
                    continue
                meta, name = entry.split(b'\t', 1)
                mode, kind, oid = meta.decode().split()
                if kind == 'blob' and mode.startswith('100') and PurePosixPath(name.decode()).stem.lower() == 'readme':
                    ids.add(oid)
        # Read the pinned root grant before any source/diff body transfer.
        root_entries = self.git('ls-tree', '-z', source['sha']).split(b'\0')
        roots = []
        for entry in root_entries:
            if not entry:
                continue
            meta, name = entry.split(b'\t', 1)
            mode, kind, oid = meta.decode().split()
            path = name.decode()
            if kind == 'blob' and path.lower().startswith(('license', 'licence', 'copying')) and LICENSE.fullmatch(path):
                roots.append(dict(path=path, blob=oid, mode=mode))
        if grouped() and not roots:
            raise ConfirmedMissingRootLicense(sha=source['sha'])
        return dict(source=source, ids=ids, roots=roots, licenses=licenses)

    def _pr_license_targets(self, plan):
        """Resolve the existing one-hop, tree-local license evidence links."""
        destinations = set()
        for path, oid in plan['licenses']:
            raw, = self._contents([oid], 'blob')
            target = raw.decode()
            resolved = posixpath.normpath(posixpath.join(posixpath.dirname(path), target))
            if target.startswith('/') or resolved == '..' or resolved.startswith('../'):
                continue
            entry = self.git('ls-tree', '-z', plan['source']['sha'], '--', resolved)
            if entry:
                meta, name = entry.rstrip(b'\0').split(b'\t', 1)
                mode, kind, target_oid = meta.decode().split()
                if name.decode() != resolved or kind != 'blob':
                    raise ValueError('Ambiguous license evidence path')
                destinations.add(target_oid)
        return destinations

    def _prefetch_pr_blobs(self, source, commits, parents, changed):
        """Plan from trees/raw metadata, then fetch required PR bodies together."""
        from .repo_policy import grouped
        plan = self._plan_pr_blobs(source, commits, parents, changed)
        if grouped():
            self.fetch_blobs([f['blob'] for f in plan['roots']])
            self._prescreen_root_training(plan['roots'])
        self.fetch_blobs(plan['ids'])
        destinations = self._pr_license_targets(plan)
        self.fetch_blobs(destinations)

    def _pr_parents(self, commits):
        """Verify parent evidence against immutable underlying commit headers."""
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
        return parents

    def prefetch_pr_bodies(self, prs, *, check_owner=None):
        """Warm leased grouped PRs; individual read() remains authoritative.

        Only existing detail pages are inspected. Missing pagination and unseen
        review paths remain on the normal read path. An invalid peer never
        supplies a positive decision or prevents another PR from warming.
        """
        from .repo_policy import grouped
        if not grouped():
            return
        self.select_pr_cache()
        failures = (ConnectionError, TimeoutError, ValueError, OSError, KeyError,
                    TypeError, AttributeError, StopIteration)
        materials = []
        for index, pr in enumerate(prs):
            try:
                if check_owner is not None:
                    check_owner(index)
                count, file_count = pr['commits']['totalCount'], pr['changedFiles']
                if (type(count) is not int or not 1 <= count <= PR_COMMIT_LIMIT
                        or type(file_count) is not int or not 0 <= file_count <= PR_CHANGED_FILE_LIMIT):
                    continue
                pages = [pr['commits'], pr.get('files') or {}]
                complete = all(isinstance(page.get('nodes'), list)
                               and (page.get('pageInfo') or {}).get('hasNextPage') is False
                               and type(page.get('totalCount')) is int
                               and page['totalCount'] == len(page['nodes']) for page in pages)
                if complete:
                    # Reuse the same flat inventory as pull_material(); do not
                    # deepen a history whose platform pages are already complete.
                    commits = [node['commit'] for node in pr['commits']['nodes']]
                    oids = [commit['oid'] for commit in commits]
                    if (len(commits) != count or len(set(oids)) != count
                            or oids[-1] != pr['headRefOid']
                            or any(not isinstance(oid, str) or not SHA.fullmatch(oid) for oid in oids)
                            or any(not isinstance(commit.get('message'), str) for commit in commits)):
                        continue
                    from .github_native import changed_paths
                    changed, _ = changed_paths(pr['files']['nodes'], file_count)
                elif count == 1:
                    # Local-only slim fast path. Missing or nonlinear ancestry
                    # keeps normal reconstruction/pagination on the item path.
                    raw, = self._contents([pr['headRefOid']], 'commit')
                    header, _, body = raw.partition(b'\n\n')
                    first = [line[7:].decode() for line in header.splitlines() if line.startswith(b'parent ')]
                    if len(first) != 1:
                        continue
                    next(self._contents([first[0]], 'commit'))
                    commits = [dict(oid=pr['headRefOid'], message=body.decode('utf-8', errors='replace'))]
                    changed = self._pr_net_files(first[0], pr['headRefOid'], file_count)
                else:
                    continue
                parents = self._pr_parents(commits)
                inline = [dict(path=comment['path'], diff_hunk=comment['diffHunk'])
                          for thread in (pr.get('reviewThreads') or {}).get('nodes', [])
                          for comment in (thread.get('comments') or {}).get('nodes', [])
                          if comment.get('path') and comment.get('diffHunk')]
                source = dict(sha=pr['headRefOid'], review_comments=inline)
                materials.append((index, source, commits, changed, parents))
            except failures:
                continue
        if not materials:
            return
        # Include every actual parent (including merge parents), not just the
        # current base branch or the platform's first-parent hints.
        extra = {oid for _, _, _, _, parents in materials for ids in parents for oid in ids}
        if extra:
            try:
                self.ensure(extra)
            except failures:
                pass
        plans = []
        for index, source, commits, changed, parents in materials:
            try:
                if check_owner is not None:
                    check_owner(index)
                extra = [oid for ids in parents for oid in ids]
                if extra:
                    # The shared parent fetch can fail for one peer. Never fan
                    # that failure out into per-PR network retries here.
                    list(self._contents(sorted(set(extra)), 'commit'))
                plan = self._plan_pr_blobs(source, commits, parents, changed)
                plan['index'] = index
                plans.append(plan)
            except failures:
                continue

        def warm(plans, field):
            active = []
            for plan in plans:
                try:
                    if check_owner is not None:
                        check_owner(plan['index'])
                    active.append(plan)
                except failures:
                    continue
            if not active:
                return []
            try:
                self.fetch_blobs({oid for plan in active for oid in plan[field]})
                return active
            except failures:
                # Keep peers already transferred by the shared request. Missing
                # bodies retry only on the normal per-item path, without an
                # extra batch-wide fan-out during a network failure.
                ready = []
                for plan in active:
                    try:
                        if check_owner is not None:
                            check_owner(plan['index'])
                        self.sizes(sorted(set(plan[field])))
                        ready.append(plan)
                    except failures:
                        continue
                return ready

        for plan in plans:
            plan['root_ids'] = [entry['blob'] for entry in plan['roots']]
        permitted = []
        for plan in warm(plans, 'root_ids'):
            try:
                self._prescreen_root_training(plan['roots'])
                permitted.append(plan)
            except failures:
                continue
        linked = []
        for plan in warm(permitted, 'ids'):
            try:
                plan['destinations'] = self._pr_license_targets(plan)
                linked.append(plan)
            except failures:
                continue
        warm(linked, 'destinations')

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

    def patches(self, sha, parent, *, _paths=None):
        from .repo_policy import grouped
        if self.selective and grouped() and _paths is None:
            args = ('--raw', '-z', '--no-abbrev', '--no-renames', '--ignore-submodules=none')
            raw = (self.git('diff', *args, parent, sha) if parent else
                   self.git('diff-tree', '--root', '-r', '--no-commit-id', *args, sha))
            fields = raw.rstrip(b'\0').split(b'\0') if raw else []
            omitted, retained = [], []
            for meta, name in zip(fields[::2], fields[1::2], strict=True):
                old_mode, mode, old, new, status = meta.decode().lstrip(':').split()
                path = name.decode()
                why = path_reason(path, pr=True)
                if not why or license_file(path):
                    retained.append(path)
                else:
                    omitted.append(dict(path=path, status={'A': 'added', 'D': 'removed'}.get(status, 'modified'),
                                        before=old, after=new, why=why, diff='', size=0, size_known=False))
            kept = self.patches(sha, parent, _paths=retained) if retained else []
            return sorted(kept + omitted, key=lambda p: p['path'].encode())
        args = ('--raw', '-z', '--patch', '--full-index', '--no-abbrev', '--no-color',
                '--no-ext-diff', '--no-textconv', '--no-renames', '--ignore-submodules=none',
                '--submodule=short')
        tail = ('--', *_paths) if _paths is not None else ()
        raw = (self.git('diff', *args, parent, sha, *tail) if parent else
               self.git('diff-tree', '--root', '-r', '--no-commit-id', *args, sha, *tail))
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
            why = path_reason(path, pr=True)
            if not why and not license_file(path) and (gate := reference.checks()):
                why = reference.file_issue(gate, path)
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
                    if '/' not in path and license_catalog(path + '/'):
                        # The pinned root listing supplies the actual spelling.
                        # Read that subtree once even when the PR never touched it.
                        raw = self.git('ls-tree', '-r', '-z', head, '--', path + '/')
                        yield from (record for record in raw.split(b'\0') if record)
                    elif path in ancestors:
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

    def license_evidence(self, source, *, manifest_entries=None):
        """Supplement terms from the cached fixed tree without changing delivered files.

        This deliberately never calls ensure/fetch, so original PRs can be replayed
        offline into an isolated workspace using the same immutable Git objects.
        """
        if source.get('kind') == 'pr':
            self.select_pr_cache(offline_sha=source['sha'])
        else:
            self.select_repo_cache(offline_sha=source['sha'])
        head = source['sha']
        if not SHA.fullmatch(head):
            raise ValueError('Invalid license evidence commit')

        def entry(path):
            raw = self.git('ls-tree', '-z', head, '--', path)
            if not raw:
                return None
            meta, _, name = raw.partition(b'\t')
            if name != path.encode() + b'\0':
                raise ValueError('Ambiguous license evidence path')
            mode, kind, oid = meta.decode().split()
            if kind != 'blob':
                raise ValueError('Non-file license evidence')
            record = dict(path=path, mode=mode, blob=oid, sha=head)
            raw, = self._contents([oid], 'blob')
            record.update(text=raw.decode(), size=len(raw))
            return record

        if manifest_entries is None and source['kind'] == 'pr':
            paths = {f['path'] for f in source['files']}
            paths.update(p['path'] for c in source.get('commits', []) for p in c['patches'] if p.get('diff'))
            paths.update(c['path'] for c in source.get('review_comments', []) if c.get('diff_hunk'))
            folders = {str(p) for path in paths for p in PurePosixPath(path).parents}
            manifest_entries = self.tree_entries(head, folders)
        manifests = []
        for raw in manifest_entries or ():
            if not raw:
                continue
            meta, path = raw.split(b'\t', 1)
            if PurePosixPath(path.decode()).name != 'Cargo.toml':
                continue
            mode, kind, oid = meta.decode().split()
            if kind == 'blob':
                manifests.append(dict(path=path.decode(), mode=mode, blob=oid, sha=head))
        sizes = self.sizes(sorted({m['blob'] for m in manifests}))
        for manifest in manifests:
            manifest['size'] = sizes[manifest['blob']]
        if manifests:
            check_bytes(sum(m['size'] for m in manifests))
            self.blobs(manifests)
            source['license_manifests'] = sorted(manifests, key=lambda m: m['path'])
        for license in source.get('licenses', []):
            if license.get('mode') != '120000':
                continue
            link = entry(license['path'])
            if not link or link['blob'] != license['blob'] or link['mode'] != '120000':
                raise ValueError('License link differs from fixed Git tree')
            target = link['text']
            resolved = posixpath.normpath(posixpath.join(posixpath.dirname(link['path']), target))
            # One tree-local link to a regular file is sufficient. Unresolved,
            # external or chained links remain explicit incomplete evidence.
            if target.startswith('/') or resolved == '..' or resolved.startswith('../'):
                continue
            destination = entry(resolved)
            if destination and destination['mode'] in ('100644', '100755'):
                license.update(link_target=target, resolved=destination)

    def restore_evidence(self, data):
        """Prove an upstream-equivalent final path using only the cached Git trees."""
        from .assembly import patch_inventory

        self.select_pr_cache(offline_sha=data['sha'])
        commits, head = data['commits'], data['sha']
        index = next((i for i in reversed(range(len(commits))) if commits[i].get('second_parent')), None)
        _, missing = patch_inventory(data)
        if index is None or not missing or commits[-1]['sha'] != head:
            raise ValueError('Missing PR file at HEAD')
        base = commits[index]['second_parent']
        bases = [(base, {})]
        # A PR-internal merge can import another feature branch rather than
        # the upstream comparison base. The platform's actual merge first
        # parent is usable when its link to this HEAD is verifiable locally.
        merge_sha = data.get('merge_sha')
        if SHA.fullmatch(merge_sha or '') and merge_sha in self._local_commits([merge_sha]):
            merge_raw, head_raw = self._contents([merge_sha, head], 'commit')
            merge_header = merge_raw.partition(b'\n\n')[0].splitlines()
            merge_parents = [line[7:].decode() for line in merge_header if line.startswith(b'parent ')]
            same_tree = merge_header[0] == head_raw.partition(b'\n\n')[0].splitlines()[0]
            if ((len(merge_parents) == 1 and same_tree)
                    or (len(merge_parents) == 2 and merge_parents[1] == head)):
                bases.append((merge_parents[0], dict(merge_sha=merge_sha)))
        later = {p['path'] for c in commits[index+1:] for p in c['patches']}
        earlier = missing.keys() - later
        if not SHA.fullmatch(base) or (earlier and (
                not earlier <= {p['path'] for c in commits[:index] for p in c['patches']}
                or any(p['path'] in earlier for p in commits[index]['patches']))):
            raise ValueError('Missing PR file at HEAD')
        # Platform order can interleave both sides of a merge. Authenticate
        # the actual DAG instead of requiring adjacent first-parent commits.
        shas = [c['sha'] for c in commits]
        if len(set(shas)) != len(shas) or any(not SHA.fullmatch(oid) for oid in shas):
            raise ValueError('Restored path merge ancestry disagrees with Git')
        edges = {}
        headers = self._contents(shas, 'commit')
        for commit, raw in zip(commits, headers, strict=True):
            parents = [line[7:].decode() for line in raw.partition(b'\n\n')[0].splitlines()
                       if line.startswith(b'parent ')]
            first, second = commit.get('parent'), commit.get('second_parent')
            expected = [first, second] if second else ([first] if first else [])
            if parents != expected:
                raise ValueError('Restored path merge ancestry disagrees with Git')
            edges[commit['sha']] = parents
        reachable, todo = set(), [head]
        while todo:
            oid = todo.pop()
            if oid not in reachable:
                reachable.add(oid)
                todo.extend(edges.get(oid, ()))
        if not edges.keys() <= reachable:
            raise ValueError('Restored path merge ancestry disagrees with Git')
        # A missing branch tip can leave the other side connected to HEAD.
        # Its already-cached header must not reconnect to a retained PR round;
        # that would be an omitted internal commit, not an upstream boundary.
        boundary = sorted({oid for parents in edges.values() for oid in parents} - edges.keys())
        for raw in self._contents(boundary, 'commit'):
            if any(line[7:].decode() in edges for line in raw.partition(b'\n\n')[0].splitlines()
                   if line.startswith(b'parent ')):
                raise ValueError('Restored path merge ancestry disagrees with Git')
        if earlier:
            changed = self.git('diff', '--name-only', '-z', '--no-renames', '--ignore-submodules=none',
                               commits[index]['parent'], head, '--').split(b'\0')
            if earlier.intersection(path.decode() for path in changed):
                raise ValueError('Pre-merge path differs from first parent')

        expected_changes = {f['path']: f['status'] for f in data['files']}
        for base, merge_proof in bases:
            if base in edges or not SHA.fullmatch(base):
                continue
            changes = {}
            fields = self.git('diff', '--raw', '-z', '--no-renames', '--no-abbrev',
                              '--ignore-submodules=none', base, head, '--').split(b'\0')[:-1]
            for meta, path in zip(fields[::2], fields[1::2], strict=True):
                status = meta.split()[-1]
                changes[path.decode()] = {b'A': 'added', b'D': 'removed', b'M': 'modified', b'T': 'modified'}.get(status)
            if None not in changes.values() and changes == expected_changes:
                break
        else:
            raise ValueError('PR net change inventory disagrees with Git')

        # Absence from the full diff proves identical mode and object in both trees.
        restored, paths = {}, sorted(missing)
        for start in range(0, len(paths), 128):
            group = paths[start:start + 128]
            entries = self.git('ls-tree', '-z', head, '--', *group).split(b'\0')[:-1]
            for entry in entries:
                meta, _, name = entry.partition(b'\t')
                path = name.decode()
                if path not in group or path in restored:
                    raise ValueError('Missing or duplicate restored path at HEAD')
                mode, kind, blob = meta.decode().split()
                if mode not in ('100644', '100755') or kind != 'blob' or blob != missing[path]:
                    raise ValueError('Restored path differs from final patch')
                restored[path] = dict(mode=mode, blob=blob)
            if not set(group) <= restored.keys():
                raise ValueError('Missing PR file at HEAD')
        return dict(head=head, base=base, changes=changes, restored=restored, **merge_proof)

    def reconstruct_pr(self, base_oid, head_oid, merge_oid, expected_commits, expected_files, *, first_commit=None):
        """Reconstruct PR commit list and net changed files from local Git with strict count verification."""
        if not SHA.fullmatch(base_oid or '') or not SHA.fullmatch(head_oid or ''):
            raise ReconstructionMismatch('Missing baseRefOid or headRefOid')
        if type(expected_commits) is not int or expected_commits < 1 or expected_commits > PR_COMMIT_LIMIT:
            raise ReconstructionMismatch('Unexpected PR commit count')
        if type(expected_files) is not int or expected_files < 0 or expected_files > PR_CHANGED_FILE_LIMIT:
            raise ReconstructionMismatch('Unexpected PR changed file count')
        self.select_pr_cache()
        depth = min(expected_commits + 4, PR_FETCH_DEPTH_LIMIT)
        need = list(dict.fromkeys((base_oid, head_oid)))
        with self._locked_cache():
            # Reconstruction uses the PR base/head only. The platform's merge
            # commit can be unavailable without affecting either source object.
            known = self.git('cat-file', '--batch-check', data=('\n'.join(need) + '\n').encode())
            missing = [oid for oid, line in zip(need, known.decode().splitlines(), strict=True)
                       if ' commit ' not in line]
            if missing:
                self.fetches += 1
                refs = [f'{oid}:refs/cache/{oid}' for oid in missing]
                self.git('fetch', '--no-tags', '--no-auto-gc', f'--depth={depth}', self.remote, *refs)
        deepened = len(missing) == len(need)

        def _deepen_once():
            nonlocal deepened
            if deepened:
                return False
            deepened = True
            with self._locked_cache():
                self.fetches += 1
                refs = [f'{oid}:refs/cache/{oid}' for oid in need]
                self.git('fetch', '--no-tags', '--no-auto-gc', f'--depth={depth}', self.remote, *refs)
            return True

        # The platform's first commit anchors a linear PR independently of the
        # current base branch and shallow revision boundaries. A single-commit
        # PR is anchored by the verified head and count alone.
        anchor = head_oid if expected_commits == 1 else first_commit
        if anchor and SHA.fullmatch(anchor):
            try:
                chain = []
                oid = head_oid
                for _ in range(expected_commits):
                    raw = next(self._contents([oid], 'commit'))
                    header, _, body = raw.partition(b'\n\n')
                    parents = [line[7:].decode() for line in header.splitlines()
                               if line.startswith(b'parent ')]
                    if len(parents) != 1:
                        break
                    chain.append(dict(oid=oid, message=body.decode('utf-8', errors='replace')))
                    if oid == anchor:
                        if len(chain) != expected_commits:
                            break
                        boundary = parents[0]
                        self.ensure([boundary])
                        return list(reversed(chain)), self._pr_net_files(boundary, head_oid, expected_files)
                    oid = parents[0]
            except (ValueError, OSError, StopIteration):
                # Nonlinear, absent or inconsistent local evidence uses the
                # existing merge-base walk, then the platform API if needed.
                pass

        try:
            rev_raw = self.git('rev-list', '--reverse', '--topo-order', f'{base_oid}..{head_oid}')
            shas = [line.decode() for line in rev_raw.splitlines() if line]
        except ValueError as exc:
            if deepened:
                raise ReconstructionMismatch(str(exc)) from exc
            try:
                _deepen_once()
                rev_raw = self.git('rev-list', '--reverse', '--topo-order', f'{base_oid}..{head_oid}')
                shas = [line.decode() for line in rev_raw.splitlines() if line]
            except (ConnectionError, TimeoutError, ValueError, OSError) as exc2:
                raise ReconstructionMismatch(str(exc2)) from exc2
        if (len(shas) != expected_commits or not shas or shas[-1] != head_oid) and not deepened:
            try:
                _deepen_once()
                rev_raw = self.git('rev-list', '--reverse', '--topo-order', f'{base_oid}..{head_oid}')
                shas = [line.decode() for line in rev_raw.splitlines() if line]
            except (ConnectionError, TimeoutError, ValueError, OSError):
                pass
        if len(shas) != expected_commits or not shas or shas[-1] != head_oid:
            raise ReconstructionMismatch(
                f'Commit chain mismatch: git={len(shas)} expected={expected_commits}')
        commits = []
        for raw in self._contents(shas, 'commit'):
            header, _, body = raw.partition(b'\n\n')
            oid = sha1(f'commit {len(raw)}\0'.encode() + raw).hexdigest()
            message = body.decode('utf-8', errors='replace')
            commits.append(dict(oid=oid, message=message))
        try:
            bases = self.git('merge-base', '--all', base_oid, head_oid).decode().split()
        except ValueError as exc:
            raise ReconstructionMismatch(str(exc)) from exc
        if len(bases) != 1:
            raise ReconstructionMismatch('Ambiguous PR merge base')
        return commits, self._pr_net_files(bases[0], head_oid, expected_files)

    def _pr_net_files(self, base, head, expected):
        """Verify net paths, preserving only unambiguous exact-blob renames."""
        raw = self.git('diff', '--raw', '-z', '--no-renames', '--no-abbrev',
                       '--ignore-submodules=none', base, head, '--')
        fields = raw.split(b'\0')[:-1]
        if len(fields) % 2:
            raise ReconstructionMismatch('Malformed Git net path inventory')
        mapping = {'A': 'ADDED', 'D': 'DELETED', 'M': 'MODIFIED', 'T': 'MODIFIED'}
        files, added, deleted = {}, {}, {}
        for meta, path_raw in zip(fields[::2], fields[1::2], strict=True):
            old_mode, new_mode, old_oid, new_oid, status = meta.decode().lstrip(':').split()
            path = path_raw.decode('utf-8')
            if status not in mapping or path in files:
                raise ReconstructionMismatch('Unsupported Git net path status')
            files[path] = dict(path=path, changeType=mapping[status])
            if status == 'A':
                added.setdefault((new_mode, new_oid), []).append(path)
            elif status == 'D':
                deleted.setdefault((old_mode, old_oid), []).append(path)
        if len(files) != expected:
            for key in added.keys() & deleted.keys():
                # Blob identity and mode prove a full-content move. Duplicate
                # candidates cannot identify the old/new path pairing.
                if len(added[key]) != 1 or len(deleted[key]) != 1:
                    raise ReconstructionMismatch('Ambiguous exact rename paths')
                old, new = deleted[key][0], added[key][0]
                del files[old]
                files[new]['changeType'] = 'RENAMED'
        if len(files) != expected:
            raise ReconstructionMismatch(f'Changed file count mismatch: git={len(files)} expected={expected}')
        return sorted(files.values(), key=lambda item: item['path'].encode('utf-8'))

    def read(self, source, commits, changed):
        if changed is None:
            from .repo_stream import read_git_repo
            owner = read_git_repo(self, source)
            try:
                source['files'] = [dict(record.items()) for record in source['files']]
            finally:
                owner.cleanup()
            return
        self.select_pr_cache()
        self._repo_fetch_baseline = self._repo_fetch_limit = None
        head = source['sha']
        self._repo_head = head
        self.ensure([head] + [c['oid'] for c in commits])
        targets = {f['path']: f['changeType'].lower() for f in changed}
        # Read the underlying commit headers: shallow revision walks hide parents.
        parents = self._pr_parents(commits)
        first = [ids[0] if ids else None for ids in parents]
        extra = [oid for ids in parents for oid in ids]
        if extra:
            self.ensure(extra)
        if self.selective:
            self._prefetch_pr_blobs(source, commits, parents, changed)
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

        gate = reference.checks()
        files, licenses, load, manifest_entries = {}, [], [], []
        for entry in self.tree_entries(head, ancestors):
            if not entry:
                continue
            meta, name = entry.split(b'\t', 1)
            mode, kind, oid = meta.decode().split()
            path = name.decode()
            if targets is not None and path.rsplit('/', 1)[-1] == 'Cargo.toml':
                manifest_entries.append(entry)
            selected = targets is None or path in targets
            is_license = kind == 'blob' and license_file(path)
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
            elif not is_license and (why := path_reason(path, pr=targets is not None) or (gate and reference.file_issue(gate, path))):
                record['why'] = why
            if kind == 'blob':
                load.append(record)
        from .repo_policy import grouped
        known = [e for e in load if not (self.selective and grouped()) or 'why' not in e or e in licenses]
        sizes = self.sizes(sorted({e['blob'] for e in known}))
        for entry in load:
            if entry['blob'] not in sizes:
                entry.update(size=0, size_known=False)
                continue
            entry['size'] = sizes[entry['blob']]
            if targets is not None and entry['size'] > PR_FILE_LIMIT and entry not in licenses:
                entry['why'] = 'oversize'
        retained = [e for e in load if 'why' not in e]
        check_bytes(patch_bytes + sum(e['size'] for e in retained))
        self.blobs(retained)
        for path, status in targets.items():
            if status == 'deleted':
                if path in files:
                    raise ValueError('Deleted PR path still present at HEAD')
                files[path] = dict(path=path, status='removed')
            else:
                if path not in files:
                    raise ValueError('Missing PR file at HEAD')
                files[path]['status'] = status

        licenses.sort(key=lambda e: ('/' in e['path'], not e['path'].lower().startswith(('license', 'licence', 'copying')),
                                     e['path'].lower() != 'license', e['path']))
        if not any('/' not in entry['path'] and entry['path'].lower().startswith(('license', 'licence', 'copying'))
                   for entry in licenses):
            raise ConfirmedMissingRootLicense(sha=source['sha'])
        if not licenses[0].get('text', '').strip():
            raise MissingRootLicense('Root license exists but its readable grant is unconfirmed')
        source.update(files=list(files.values()), licenses=licenses)
        self.license_evidence(source, manifest_entries=manifest_entries)

    def _local_commits(self, refs_or_oids):
        """Return mapping ref/oid -> resolved 40-hex commit SHA for locally present commits."""
        if not refs_or_oids or not (self.root / 'HEAD').exists():
            return {}
        unique = list(dict.fromkeys(refs_or_oids))
        try:
            out = self.git('cat-file', '--batch-check', data=('\n'.join(unique) + '\n').encode())
        except (ValueError, OSError):
            return {}
        found = {}
        for key, line in zip(unique, out.decode('utf-8', errors='replace').splitlines()):
            parts = line.split()
            if len(parts) >= 2 and parts[1] == 'commit' and SHA.fullmatch(parts[0]):
                found[key] = parts[0]
        return found

    def cached_pr_source(self, pr):
        """Rebuild a tiny current inventory PR from already present objects only.

        This deliberately never calls read(), ensure(), or fetch_blobs(): a
        filtered cache can contain commits while still missing required blobs.
        """
        if not (self.root / 'HEAD').exists():
            return None
        from .github_native import cached_pr_eligible
        if not cached_pr_eligible(pr):
            return None
        head = pr['headRefOid']
        raw = next(self._contents([head], 'commit'))
        header, separator, message = raw.partition(b'\n\n')
        parents = [line[7:].decode('ascii') for line in header.splitlines() if line.startswith(b'parent ')]
        encodings = [line[9:].lower() for line in header.splitlines() if line.startswith(b'encoding ')]
        if (not separator or len(parents) != 1 or not SHA.fullmatch(parents[0])
                or encodings not in ([], [b'utf-8'])):
            return None
        message = message.decode('utf-8')
        parent = parents[0]
        # Verify the parent object itself, independently of shallow rev walks.
        next(self._contents([parent], 'commit'))
        changes = self.git('diff', '--name-status', '-z', '--no-renames',
                           '--ignore-submodules=none', parent, head).split(b'\0')
        fields = [part.decode('utf-8') for part in changes if part]
        if len(fields) != 2 * pr['changedFiles'] or any(code not in ('A', 'M') for code in fields[::2]):
            return None  # Includes rename-as-delete/add, deletions and type changes.
        paths = fields[1::2]
        if len(set(paths)) != len(paths):
            return None
        entries = self.git('ls-tree', '-z', head, '--', *paths)
        files = []
        for entry in entries.split(b'\0'):
            if not entry:
                continue
            meta, name = entry.split(b'\t', 1)
            mode, kind, oid = meta.decode('ascii').split()
            if kind != 'blob' or mode not in ('100644', '100755'):
                return None
            files.append(dict(path=name.decode('utf-8'), blob=oid, mode=mode))
        if set(paths) != {entry['path'] for entry in files} or len(files) != len(paths):
            return None
        sizes = self.sizes(sorted({entry['blob'] for entry in files}))
        gate = reference.checks()
        if (sum(sizes[entry['blob']] for entry in files) > LOCAL_GIT_SHORT_BYTE_LIMIT
                or any(sizes[entry['blob']] > PR_FILE_LIMIT or path_reason(entry['path'], pr=True)
                       or (gate and reference.file_issue(gate, entry['path'])) for entry in files)):
            return None
        for entry in files:
            entry.update(size=sizes[entry['blob']], status=dict(zip(paths, fields[::2]))[entry['path']])
            entry['status'] = {'A': 'added', 'M': 'modified'}[entry['status']]
        self.blobs(files)
        patches = self.patches(head, parent)
        if {patch['path'] for patch in patches} != set(paths):
            return None
        return dict(kind='pr', project=self.project, sha=head, number=pr['number'], title=pr['title'],
                    body=pr['body'], author=(pr.get('author') or {}).get('login'), merged=True,
                    merged_at=pr['mergedAt'], created_at=None, comments=[], reviews=[],
                    review_comments=[], issues=[], files=files,
                    commits=[dict(sha=head, parent=parent, message=message, patches=patches)])

    def prescreen_pr_batch(self, rows, *, byte_limit=LOCAL_GIT_SHORT_BYTE_LIMIT, fetch_depth=5,
                           housekeeping_only=False):
        """Screen clearly short or housekeeping-only PRs using local Git before GraphQL."""
        from .assembly import _is_housekeeping_file

        self.select_pr_cache()
        entries = []
        for row in rows:
            match = re.fullmatch(r'pull/([1-9][0-9]*)', str(row.get('native_key') or ''))
            if not match:
                continue
            number = int(match[1])
            note = row.get('boundary_note') or {}
            if isinstance(note, str):
                try:
                    note = json.loads(note)
                except (ValueError, TypeError):
                    note = {}
            if not isinstance(note, dict):
                note = {}
            base_sha = note.get('base_sha') or note.get('baseRefOid')
            head_sha = note.get('head_sha') or note.get('headRefOid') or note.get('head')
            if not (isinstance(base_sha, str) and SHA.fullmatch(base_sha)):
                base_sha = None
            if not (isinstance(head_sha, str) and SHA.fullmatch(head_sha)):
                head_sha = None
            counts = note.get('pull_counts') if isinstance(note.get('pull_counts'), dict) else {}
            if counts.get('source') == 'gharchive':
                continue  # Historical zeros do not describe current discussion boundaries.
            # Git cannot bound discussion text or issue bodies. In particular,
            # GH Archive REST review_comments is not a GraphQL thread count.
            if (any(type(counts.get(k)) is not int or counts[k] != 0
                    for k in ('comments', 'reviews', 'reviewThreads', 'closingIssuesReferences'))
                    or type(counts.get('commits')) is not int or counts['commits'] != 1
                    or type(counts.get('body_bytes')) is not int or counts['body_bytes'] < 0):
                continue
            entries.append((number, base_sha, head_sha, counts))
        if not entries:
            return {}

        # Step A: Warm missing PR refs/commits (0 GraphQL points); fail open on any error.
        probe_refs = [f'refs/cache/pull/{n}' for n, *_ in entries]
        for _, base_sha, head_sha, _ in entries:
            if base_sha:
                probe_refs.append(base_sha)
            if head_sha:
                probe_refs.append(head_sha)
        local = self._local_commits(probe_refs)

        prescreen_timeout = _prescreen_timeout()
        need_prefetch = [
            n for n, base_sha, head_sha, _ in entries
            if not (base_sha and head_sha)
            and f'refs/cache/pull/{n}' not in local
        ]
        for i in range(0, len(need_prefetch), 100):
            try:
                self.prefetch(need_prefetch[i:i + 100], timeout=prescreen_timeout)
            except (ConnectionError, TimeoutError, _MissingPullRef, ValueError, OSError):
                pass

        need_ensure = []
        for _, base_sha, head_sha, _ in entries:
            if base_sha and head_sha:
                if base_sha not in local:
                    need_ensure.append(base_sha)
                if head_sha not in local:
                    need_ensure.append(head_sha)
        need_ensure = list(dict.fromkeys(need_ensure))
        for i in range(0, len(need_ensure), 100):
            try:
                self.ensure(need_ensure[i:i + 100], timeout=prescreen_timeout, depth=fetch_depth)
            except (ConnectionError, TimeoutError, ValueError, OSError):
                pass

        if need_prefetch or need_ensure:
            local = self._local_commits(probe_refs)
        if not local:
            return {}

        # Step B: Pure local SSD checks (fail open on any unknown/incomplete case).
        gate = reference.checks()
        verdicts = {}
        for n, base_sha, head_sha, counts in entries:
            body_bytes = counts['body_bytes']
            base_oid = head_oid = mode = None
            if base_sha and head_sha and base_sha in local and head_sha in local:
                base_oid, head_oid, mode = local[base_sha], local[head_sha], 'base_head'
            else:
                candidate_head = local.get(head_sha) if head_sha else None
                if not head_sha:
                    candidate_head = local.get(f'refs/cache/pull/{n}')
                if candidate_head:
                    try:
                        (raw_commit,) = self._contents([candidate_head], 'commit')
                    except (ValueError, OSError):
                        continue
                    header = raw_commit.split(b'\n\n', 1)[0]
                    parents = [
                        line[7:].decode() for line in header.splitlines()
                        if line.startswith(b'parent ')
                    ]
                    if len(parents) == 1 and SHA.fullmatch(parents[0]):
                        parent_check = self._local_commits([parents[0]])
                        if parents[0] in parent_check:
                            base_oid, head_oid, mode = parent_check[parents[0]], candidate_head, 'single_commit'
            if not base_oid or not head_oid:
                continue

            # The live PR base branch may have advanced. A verified single PR
            # commit is bounded by its actual unique parent, not a newer base.
            # Historical/unmarked hints cannot establish that current boundary.
            try:
                (raw_commit,) = self._contents([head_oid], 'commit')
                parents = [line[7:].decode() for line in raw_commit.partition(b'\n\n')[0].splitlines()
                           if line.startswith(b'parent ')]
                if len(parents) != 1 or not SHA.fullmatch(parents[0]):
                    continue
                if parents[0] != base_oid:
                    if counts.get('source') != 'graphql' or parents[0] not in self._local_commits(parents):
                        continue
                    base_oid = parents[0]
            except (ValueError, OSError):
                continue

            try:
                diff_raw = self.git(
                    'diff', '--name-status', '-z', '--no-renames', '--ignore-submodules=none',
                    base_oid, head_oid,
                )
            except (ValueError, OSError):
                continue
            fields = [f.decode('utf-8', errors='replace') for f in diff_raw.split(b'\0') if f]
            if len(fields) % 2:
                continue
            changed = list(zip(fields[::2], fields[1::2]))
            if counts.get('source') == 'graphql' and (
                    type(counts.get('changed_files')) is not int or len(changed) != counts['changed_files']):
                continue
            if len(changed) > PR_CHANGED_FILE_LIMIT:
                verdicts[n] = dict(
                    reject=True,
                    reason_code='over_limit',
                    reason=f'over_limit: local resource limit: files > {PR_CHANGED_FILE_LIMIT} (local_git_prescreen)',
                    file_count=len(changed),
                    mode=mode,
                )
                continue

            sampled = int(sha256(f'{self.project}#{n}'.encode()).hexdigest(), 16) % 100 == 0
            if changed and all(_is_housekeeping_file(path) for _, path in changed):
                if sampled:
                    verdicts[n] = dict(
                        reject=False, audit=True, reason_code='audit',
                        file_count=len(changed), mode=mode,
                    )
                else:
                    verdicts[n] = dict(
                        reject=True,
                        reason_code='trivial_pr_change',
                        reason='Trivial PR change (ci_or_housekeeping_only, local_git_prescreen)',
                        file_count=len(changed),
                        mode=mode,
                    )
                continue

            if housekeeping_only:
                verdicts[n] = dict(reject=False, file_count=len(changed), mode=mode)
                continue

            eligible = [
                path for code, path in changed
                if not code.startswith('D')
                and not path_reason(path, pr=True)
                and not (gate and reference.file_issue(gate, path))
            ]
            seen_paths = {}
            failed = False
            i = 0
            while i < len(eligible):
                chunk, size = [], 0
                while i < len(eligible):
                    p = eligible[i]
                    cost = len(p.encode('utf-8')) + 1
                    if chunk and size + cost > 65536:
                        break
                    chunk.append(p)
                    size += cost
                    i += 1
                try:
                    tree_raw = self.git('ls-tree', '-z', head_oid, '--', *chunk)
                except (ValueError, OSError):
                    failed = True
                    break
                for entry in tree_raw.split(b'\0'):
                    if not entry:
                        continue
                    meta, name = entry.split(b'\t', 1)
                    fmode, kind, oid = meta.decode().split()
                    seen_paths[name.decode('utf-8', errors='replace')] = (fmode, kind, oid)
            if failed or any(p not in seen_paths for p in eligible):
                continue

            blob_oids = sorted({
                oid for fmode, kind, oid in seen_paths.values()
                if kind == 'blob' and fmode != '120000'
            })
            try:
                blob_sizes = self.sizes(blob_oids)
            except (ValueError, OSError):
                continue
            post_bytes = 0
            for path in eligible:
                fmode, kind, oid = seen_paths[path]
                if kind != 'blob' or fmode == '120000':
                    continue
                bsize = blob_sizes.get(oid)
                if bsize is None:
                    failed = True
                    break
                if bsize <= PR_FILE_LIMIT:
                    post_bytes += bsize
            if failed:
                continue

            # A tiny final file may replace or delete a large body. Include the
            # actual diff even in the <=56 KB branch before discarding a PR.
            diff_limit = _prescreen_diff_limit(gate)
            limit = max(byte_limit, diff_limit) if post_bytes <= byte_limit else diff_limit
            verdict = dict(reject=False, post_bytes=post_bytes, mode=mode)
            if post_bytes <= min(limit, 72_000) and len(changed) <= 20:
                try:
                    diff_bytes = len(self.git('diff', '--no-ext-diff', '--no-color', base_oid, head_oid))
                except (ValueError, OSError):
                    continue
                verdict['diff_bytes'] = diff_bytes
                if post_bytes + diff_bytes + body_bytes <= limit:
                    if sampled:
                        verdict.update(audit=True, reason_code='audit')
                    else:
                        # This omits title, commit message and rendering overhead,
                        # and bytes alone do not prove the 32,000-token boundary.
                        # Keep it as a scheduling diagnostic, never a rejection.
                        verdict.update(short_signal=True)
            verdicts[n] = verdict
        return verdicts
