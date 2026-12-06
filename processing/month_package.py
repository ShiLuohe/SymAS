"""Portable, minimal sessions/path-candidates package, with covariates and audit."""
import hashlib
import json
import shutil
import tarfile
from pathlib import Path

import duckdb
import pyarrow.parquet as pq

from processing.month_sources import COVARIATE_SCHEMA


SESSION_FIELDS=['day','session_id','download_uuid','upload_uuid','download_mbps','upload_mbps',
    'client_ip','server_ip','download_start','download_end','upload_start','upload_end',
    'start_gap','transition_gap','download_has_revtr','upload_has_revtr','throughput_valid',
    'has_bidirectional_as_paths','analysis_eligible']


def sha256(path):
    h=hashlib.sha256()
    with Path(path).open('rb') as f:
        for block in iter(lambda:f.read(1024*1024),b''):h.update(block)
    return h.hexdigest()


def write_json(path,value):
    path=Path(path);path.parent.mkdir(parents=True,exist_ok=True)
    tmp=path.with_suffix(path.suffix+'.tmp')
    tmp.write_text(json.dumps(value,ensure_ascii=False,indent=2)+'\n')
    tmp.replace(path)


def package_day(day,work,output,report):
    work=Path(work);output=Path(output)
    generation=(work/'datasets'/day/'current').resolve()
    if json.loads((generation/'manifest.json').read_text())['build_id']!=report['build_id']:
        raise ValueError('Generation changed during package assembly')
    con=duckdb.connect();con.execute("SET memory_limit='2GB'");con.execute('SET threads=2')
    con.execute("SET TimeZone='UTC'")
    con.from_parquet(str(generation/'sessions.parquet')).create_view('sessions')
    con.from_parquet(str(generation/'session_paths.parquet')).create_view('paths')
    metadata=work/'metadata'/day
    con.from_parquet(str(metadata/'covariates.parquet')).create_view('covariates')
    bad=con.sql('SELECT count(*)-count(DISTINCT uuid) FROM covariates').fetchall()[0][0]
    if bad:raise ValueError('Duplicate covariate metadata UUIDs')
    missing=con.sql('''SELECT count(*) FROM sessions s
        LEFT JOIN covariates d ON s.download_uuid=d.uuid
        LEFT JOIN covariates u ON s.upload_uuid=u.uuid
        WHERE d.uuid IS NULL OR u.uuid IS NULL''').fetchall()[0][0]
    if missing:raise ValueError(f'{missing} sessions missing metadata joins')
    ds='struct_pack('+','.join(f'{f.name}:=d.{f.name}' for f in COVARIATE_SCHEMA)+')'
    us='struct_pack('+','.join(f'{f.name}:=u.{f.name}' for f in COVARIATE_SCHEMA)+')'
    session_sql='SELECT '+','.join('s.'+f for f in SESSION_FIELDS)+f''',
        {ds} AS download_metadata,{us} AS upload_metadata FROM sessions s
        JOIN covariates d ON s.download_uuid=d.uuid
        JOIN covariates u ON s.upload_uuid=u.uuid'''
    path_fields=[f.name for f in pq.read_schema(generation/'session_paths.parquet') if f.name!='ip_path']
    queries={
        'sessions':session_sql,
        'paths':'SELECT '+','.join(path_fields)+' FROM paths',
        'audit_retained':'''SELECT c.client_asn,c.client_country,c.server_site,
            hour(start_time) AS utc_hour,count(*) AS retained_connections,
            count(*) FILTER(WHERE analysis_eligible) AS eligible_session_connections,
            count(*) FILTER(WHERE throughput_valid) AS valid_speed_session_connections
            FROM (SELECT download_uuid AS uuid,download_start AS start_time,analysis_eligible,throughput_valid
                  FROM sessions UNION ALL SELECT upload_uuid,upload_start,analysis_eligible,throughput_valid FROM sessions) x
            JOIN covariates c USING(uuid) GROUP BY ALL''',
        'audit_revtr':'''SELECT stop_reason,is_fallback,
            coalesce(len(list_filter(hops,lambda h:h.hop_type=12))>0,FALSE) AS has_type12,
            coalesce(len(list_filter(hops,lambda h:h.hop_type=4))>0,FALSE) AS has_type4,
            count(*) AS records,count(DISTINCT uuid) AS uuids FROM revtr GROUP BY ALL''',
    }
    con.from_parquet(str(work/'paths'/day/'revtr.parquet')).create_view('revtr')
    info={}
    for name,query in queries.items():
        if name in ('sessions','paths'):target=output/name/f'day={day}'/'data.parquet'
        else:target=output/'audit'/f'day={day}'/(name+'.parquet')
        target.parent.mkdir(parents=True,exist_ok=True)
        tmp=target.with_suffix('.tmp.parquet');con.sql(query).write_parquet(str(tmp),compression='zstd')
        tmp.replace(target)
        info[name]=pq.read_metadata(target).num_rows
    if info['sessions']!=report['counts']['sessions']:raise ValueError('Session output count mismatch')
    if info['paths']!=pq.read_metadata(generation/'session_paths.parquet').num_rows:
        raise ValueError('Path output count mismatch')
    audit=output/'audit'/f'day={day}'
    shutil.copyfile(metadata/'coverage.parquet',audit/'source_coverage.parquet')
    annotation=con.sql('''SELECT count(*) AS connections,
        count(*) FILTER(WHERE client_asn IS NULL OR client_asn<=0 OR client_network_missing)
            AS client_asn_missing,
        count(*) FILTER(WHERE client_country IS NULL OR client_geo_missing) AS client_geo_missing,
        count(*) FILTER(WHERE server_site IS NULL OR server_site='') AS server_site_missing
        FROM covariates''').fetchall()[0]
    con.close()
    result={'day':day,'build_id':report['build_id'],**info,
            'eligible_sessions':report['counts']['analysis_eligible_sessions'],
            'annotation_coverage':dict(zip(['connections','client_asn_missing','client_geo_missing','server_site_missing'],annotation))}
    write_json(audit/'source_manifest.json',report)
    write_json(audit/'day.json',result)
    return result


def finalize_package(month,days,output,preflight,config,archive=None,archive_root=None):
    output=Path(output)
    actual=sorted(p.parent.name.removeprefix('day=') for p in (output/'sessions').glob('day=*/data.parquet'))
    if actual!=days:raise ValueError('Cannot publish incomplete month: missing or extra day partitions')
    summaries=[]
    for day in days:
        info=json.loads((output/'audit'/f'day={day}'/'day.json').read_text())
        if info['day']!=day:raise ValueError('Day manifest mismatch')
        if pq.read_metadata(output/'sessions'/f'day={day}'/'data.parquet').num_rows!=info['sessions']:
            raise ValueError('Partition row count changed')
        if pq.read_metadata(output/'paths'/f'day={day}'/'data.parquet').num_rows!=info['paths']:
            raise ValueError('Path partition row count changed')
        summaries.append(info)
    files={}
    for p in sorted(output.rglob('*')):
        if p.is_file() and p.name not in ['manifest.json','SHA256SUMS']:
            files[str(p.relative_to(output))]={'bytes':p.stat().st_size,'sha256':sha256(p)}
    manifest={'schema_version':'month-minimal-v1','status':'complete','month':month,'days':days,
        'config':config,'preflight':preflight,'daily':summaries,
        'sessions':sum(x['sessions'] for x in summaries),
        'eligible_sessions':sum(x['eligible_sessions'] for x in summaries),
        'path_candidates':sum(x['paths'] for x in summaries),'files':files,
        'limitations':[
            'Research-ready measurements, not a completed causal or route-change analysis.',
            'Pairing is mutual-unique on each full-day NDT universe, then quality RevTr anchored; no cross-day session pairing.',
            f"RevTr timestamp correction is {config['association']['revtr_time_correction_seconds']:g} seconds; a nonzero correction is an explicit assumption, not an established upstream cause.",
            'Same-site server proxy and inferred forward source ASN remain flagged.',
            'AS labels reuse source RevTr labels and an observed daily IP map; no independent dated prefix-to-AS map.',
            'NDT network/geo annotations are source-provided, may be missing or change; underlying annotation DB version is not supplied.',
            'All associated path candidates retained, including failures; full raw IP routes/topology are in local source archive, not this package.',
            'Scamper export is preselected by quality RevTr UUID, not the full original scamper population.',
            'IP endpoints support repeated-endpoint comparisons, not guaranteed stable device identities.',
            'Network/geo/site metadata is stored separately per upload/download connection; do not assume agreement.',
        ]}
    write_json(output/'manifest.json',manifest)
    checksum_lines=[f'{meta["sha256"]}  {name}' for name,meta in files.items()]
    checksum_lines.append(f'{sha256(output/"manifest.json")}  manifest.json')
    (output/'SHA256SUMS').write_text('\n'.join(checksum_lines)+'\n')
    archive=Path(archive) if archive is not None else output.with_suffix('.tar')
    tmp=archive.with_suffix('.tar.tmp')
    # Parquet already uses ZSTD; avoid expensive, low-value double compression.
    with tarfile.open(tmp,'w') as tar:tar.add(output,arcname=archive_root or output.name)
    tmp.replace(archive)
    write_json(archive.with_suffix('.tar.json'),{'archive':archive.name,'bytes':archive.stat().st_size,
        'sha256':sha256(archive),'month':month,'sessions':manifest['sessions'],
        'eligible_sessions':manifest['eligible_sessions'],'path_candidates':manifest['path_candidates']})
    return manifest,archive
