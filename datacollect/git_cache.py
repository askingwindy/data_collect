"""Explicit single-project reclamation of completed grouped Git object caches."""
import fcntl
import json
import os
from pathlib import Path
import shutil

from .github_native import project_name


def _object(value):
    return json.loads(value) if isinstance(value, str) else (value or {})


def grouped_cache_path(work, project):
    """Only the new grouped cache may be removed; reject symlink redirection."""
    project = project_name(project)
    work = Path(work).resolve()
    root = work / 'git-grouped'
    owner, name = project.split('/')
    target = root / owner / (name + '.git')
    for path in (root, root / owner, target):
        if path.is_symlink():
            raise ValueError('Grouped cache path contains a symlink')
    if target.resolve() != target or not target.is_relative_to(root):
        raise ValueError('Grouped cache path escapes its fixed directory')
    return target


def reclaim_grouped_cache(store, project, batch_name, *, apply=False):
    """Preview by default; require ledger-confirmed whole-group completion.

    The source/candidate locks prevent a simultaneous collection claim while
    deleting. The fetch lock prevents removal during an active Git operation.
    No raw objects, proof, ledger records, or historical caches are changed.
    """
    project = project_name(project)
    target = grouped_cache_path(store.work, project)
    report = dict(project=project, batch=batch_name, path=str(target), exists=target.is_dir(),
                  eligible=False, removed=False, reasons=[])
    store.conn.begin()
    try:
        sources = store.query("SELECT source_id,queue_state,repo_meta FROM data_source_registry "
                              "WHERE channel='GitHub' AND project=%s FOR UPDATE", (project,))
        if not sources:
            report['reasons'].append('source_missing')
            return report
        source = sources[0]
        sid = source['source_id']
        batches = store.query('SELECT batch_id,status FROM output_delivery_batch WHERE name=%s FOR UPDATE',
                              (batch_name,))
        if not batches or batches[0]['status'] != 'internal_verified':
            report['reasons'].append('batch_not_internally_verified')
            return report
        state = store.repo_group_state(sid, batch_id=batches[0]['batch_id'], lock=True)
        report['group'] = state
        if not state['ready']:
            report['reasons'].append(state['reason'])
        meta = _object(source.get('repo_meta'))
        if source.get('queue_state') == 'active' or _object(meta.get('pr_inventory')).get('worker'):
            report['reasons'].append('active_source_task')
        # worker is historical provenance on terminal rows. Working status
        # remains active even without a lease (strict ownership), and an
        # unreleased lease is independently active.
        workers = store.query('SELECT item_id FROM data_candidate WHERE source_id=%s '
                              "AND (status='working' OR lease_until IS NOT NULL) LIMIT 1 FOR UPDATE", (sid,))
        if workers:
            report['reasons'].append('active_candidate_task')
        pairs = store.query('SELECT p.task_id FROM data_pair_review_task p '
                            'JOIN data_text a ON a.text_id=p.text_id_a JOIN data_text b ON b.text_id=p.text_id_b '
                            "WHERE (a.source_id=%s OR b.source_id=%s) AND (p.status!='done' OR p.decision='hold') "
                            'LIMIT 1 FOR UPDATE', (sid, sid))
        if pairs:
            report['reasons'].append('unresolved_pair_task')
        report['eligible'] = not report['reasons']
        if not report['eligible'] or not report['exists']:
            return report
        # Opening without O_CREAT leaves no new filesystem state in preview or
        # when a supposed cache is missing its ordinary Git fetch lock.
        lockpath = target / 'fetch.lock'
        try:
            fd = os.open(lockpath, os.O_RDWR | os.O_NOFOLLOW)
        except FileNotFoundError:
            report.update(eligible=False, reasons=['cache_lock_missing'])
            return report
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                report.update(eligible=False, reasons=['active_git_operation'])
                return report
            # Recheck containment after database and Git locks are held.
            if grouped_cache_path(store.work, project) != target:
                raise ValueError('Grouped cache path changed')
            if apply:
                shutil.rmtree(target)
                report['removed'] = True
        finally:
            os.close(fd)
        return report
    finally:
        # This operation never writes the ledger, including on apply.
        store.conn.rollback()


def evict_sealed_grouped_cache(store, source_id, *, apply=False):
    """Safely evict the local grouped Git cache for a sealed/completed repository.

    Preview by default (apply=False). Refuses eviction if the repository is not
    sealed or has active/working/processing candidates, an active refill lock
    (:desc, :asc, or legacy), or an active Git fetch.lock.
    """
    report = dict(source_id=source_id, project=None, path=None, exists=False,
                  eligible=False, removed=False, reasons=[])
    store.conn.begin()
    try:
        sources = store.query("SELECT source_id,channel,project,queue_state,repo_meta "
                              "FROM data_source_registry WHERE source_id=%s FOR UPDATE", (source_id,))
        if not sources:
            report['reasons'].append('source_missing')
            return report
        source = sources[0]
        if source.get('channel') != 'GitHub':
            report['reasons'].append('not_github_source')
            return report
        project = project_name(source['project'])
        target = grouped_cache_path(store.work, project)
        report.update(project=project, path=str(target), exists=target.is_dir())
        meta = _object(source.get('repo_meta'))
        inv = _object(meta.get('pr_inventory'))
        if not inv.get('sealed'):
            report['reasons'].append('repository_not_sealed')
        if source.get('queue_state') == 'active' or inv.get('worker'):
            report['reasons'].append('active_source_task')
        if store._refill_lock_busy(source_id):
            report['reasons'].append('active_refill_lock')
        active = store.query(
            'SELECT item_id FROM data_candidate WHERE source_id=%s '
            "AND (status IN ('working','queued','passed','pending_dedup','queued_for_dedup','pending_review') "
            'OR lease_until IS NOT NULL) LIMIT 1 FOR UPDATE', (source_id,))
        if active:
            report['reasons'].append('active_candidate_task')
        report['eligible'] = not report['reasons']
        if not report['eligible'] or not report['exists']:
            return report
        lockpath = target / 'fetch.lock'
        try:
            fd = os.open(lockpath, os.O_RDWR | os.O_NOFOLLOW)
        except FileNotFoundError:
            report.update(eligible=False, reasons=['cache_lock_missing'])
            return report
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                report.update(eligible=False, reasons=['active_git_operation'])
                return report
            if grouped_cache_path(store.work, project) != target:
                raise ValueError('Grouped cache path changed')
            if apply:
                shutil.rmtree(target)
                report['removed'] = True
        finally:
            os.close(fd)
        return report
    finally:
        store.conn.rollback()
