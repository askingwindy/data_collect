"""Explicit local originals and crates archive members for offline engine trials."""
import json
from pathlib import Path, PurePosixPath
import tarfile
from urllib.parse import urlsplit, unquote

from .pipeline import validate_origin
from datacollect.archive import StrictGzipReader


def register_cached(store, records):
    if not store.simulation:
        raise ValueError('Cached source registration is limited to the isolated engine trial')
    results=[]
    for record in records:
        try:
            identity={k:record[k] for k in ('channel','project','kind','native_key','url','rights_url','domain',
                                           'primary_language','type','expected_bytes')}
            validate_cached(identity,record)
            item_id=store.register(identity)
            inputs={k:record[k] for k in ('raw_path','archive_path','archive_member','evidence_path','rights_path','rights_member') if record.get(k)}
            store.conn.begin()
            try:
                row=store.query('SELECT boundary_note FROM data_candidate WHERE item_id=%s FOR UPDATE',(item_id,))[0]
                note=json.loads(row['boundary_note']) if row['boundary_note'] else {}
                if note.get('local_input') and note['local_input']!=inputs:
                    raise ValueError('Existing cached input differs; preserve original registration')
                if not note:
                    store.execute('UPDATE data_candidate SET boundary_note=%s WHERE item_id=%s',
                                  (json.dumps(dict(local_input=inputs)),item_id))
                elif not note.get('local_input'):
                    raise ValueError('Existing object has other origin evidence; explicit reconciliation required')
                store.conn.commit()
            except BaseException:
                store.conn.rollback();raise
            results.append(dict(item_id=item_id,status='registered'))
        except (ValueError,KeyError,OSError) as error:
            results.append(dict(status='failed',business_key=[record.get(k) for k in
                                ('channel','project','kind','native_key')],reason=str(error)))
    return results


def validate_cached(row,record):
    if row['channel']=='GitHub':
        if validate_origin(row) != 'github_raw':
            raise ValueError('Cached GitHub inputs must be original raw files, not source archives')
        if not record.get('raw_path'): raise ValueError('Missing local GitHub original')
    elif row['channel']=='crates.io':
        parsed=urlsplit(row['url'])
        member=record.get('archive_member','')
        path=PurePosixPath(member)
        if (row['kind']!='code' or parsed.scheme!='https' or parsed.netloc!='static.crates.io'
                or not parsed.path.startswith('/crates/'+row['project']+'/')
                or unquote(parsed.fragment)!=member or path.is_absolute() or '..' in path.parts
                or '/'.join(path.parts[1:])!=row['native_key']):
            raise ValueError('Crates source URL/member/native identity differs')
        for field in ('archive_path','evidence_path','rights_path','rights_member','raw_path'):
            if not record.get(field): raise ValueError('Missing archive evidence: '+field)
        rights=PurePosixPath(record['rights_member'])
        if (rights.is_absolute() or '..' in rights.parts or rights.parts[0]!=path.parts[0]
                or rights.parent not in path.parents):
            raise ValueError('Licence is outside native member ancestor scope')
    else:
        raise ValueError('Only explicit GitHub originals and crates members supported')


def fetch_cached(store,row):
    if not store.simulation:
        raise ValueError('Cached fetching is limited to isolated test objects')
    note=json.loads(row['boundary_note'] or '{}')
    inputs=note.get('local_input',{})
    validate_cached(row,inputs)
    raw=Path(inputs['raw_path']).read_bytes()
    if len(raw)!=row['expected_bytes']: raise ValueError('Cached original size differs')
    evidence=dict(note,semantic_completeness='pending_review',retrieval='offline cached original; zero network requests')
    if row['channel']=='crates.io':
        receipt=json.loads(Path(inputs['evidence_path']).read_text())
        archive_path=Path(inputs['archive_path'])
        source=urlsplit(row['url'])._replace(fragment='').geturl()
        if (receipt['url']!=source or receipt.get('final_url',source)!=source
                or int(receipt['bytes'])!=archive_path.stat().st_size):
            raise ValueError('Archive receipt URL/size differs')
        if not Path(inputs['rights_path']).is_file(): raise ValueError('Missing retained rights evidence')
        member_body=None
        rights_body=None
        with archive_path.open('rb') as stream:
            decoded=StrictGzipReader(stream)
            with tarfile.open(fileobj=decoded,mode='r|') as archive:
                for member in archive:
                    if member.name==inputs['rights_member']:
                        if rights_body is not None or not member.isfile():
                            raise ValueError('Repeated/nonregular licence archive member')
                        rights_body=archive.extractfile(member).read()
                    if member.name==inputs['archive_member']:
                        if member_body is not None or not member.isfile() or member.size!=len(raw):
                            raise ValueError('Repeated/nonregular/incomplete native archive member')
                        member_body=archive.extractfile(member).read()
            decoded.finish()
        if rights_body!=Path(inputs['rights_path']).read_bytes():
            raise ValueError('Retained licence differs from same-release ancestor member')
        if member_body!=raw: raise ValueError('Archive member differs from retained whole original')
        evidence.update(archive_integrity='gzip_crc_and_tar_end_validated',rights_evidence=inputs['rights_path'])
    return raw, Path(inputs['rights_path']).read_bytes() if inputs.get('rights_path') else row['rights_url'].encode(), evidence


def retained_crate_records(field):
    """Build engine inputs from existing field receipts, members and licence files.

    This reads retained material only and does not register or process anything.
    Paths remain exactly those recorded by the original field collector.
    """
    import csv
    field=Path(field)
    with (field/'native/items.csv').open(newline='',encoding='utf-8') as stream:
        items=list(csv.DictReader(stream))
    records=[]
    for item in items:
        if not item['project'].startswith('crates.io/'):
            continue
        project=item['project'].removeprefix('crates.io/')
        folder=field/'native/projects'/item['project'].replace('/','__')
        report_error=''
        try:
            report=json.loads((folder/'report.json').read_text())
        except (OSError,ValueError) as error:
            report={'license_files':[]}
            report_error='Missing or invalid retained project report: '+type(error).__name__
        native=PurePosixPath(item['path'])
        candidates=[r for r in report['license_files']
                    if Path(r['path']).name.lower().startswith(('license','copying'))
                    and PurePosixPath(r['path']).parent in native.parents]
        rights=max(candidates,key=lambda r:len(PurePosixPath(r['path']).parts)) if candidates else None
        member=unquote(urlsplit(item['url']).fragment)
        records.append(dict(channel='crates.io',project=project,kind='code',native_key=item['path'],
                            url=item['url'],rights_url=urlsplit(item['url'])._replace(fragment=(member.split('/')[0]+'/'+rights['path']) if rights else '').geturl(),
                            domain='Software Engineering',primary_language=item['primary_language'],type='完整源码',
                            expected_bytes=int(item['raw_bytes']),raw_path=item['raw_path'],
                            archive_path=str(folder/'source.tar.gz'),archive_member=member,
                            evidence_path=str(folder/'source.json'),rights_path=rights['local_path'] if rights else '',
                            rights_member=member.split('/')[0]+'/'+rights['path'] if rights else '',
                            unresolved='; '.join(reason for missing,reason in [
                                (not rights,'No retained root/ancestor licence evidence'),
                                (not item.get('raw_path'),'Missing retained original'),
                                (bool(report_error),report_error),
                                (not (folder/'source.json').is_file(),'Missing archive receipt'),
                                (not (folder/'source.tar.gz').is_file(),'Missing retained archive')] if missing)))
    return records
