"""Local daily session assembly with explicit path provenance and association checks."""
import hashlib
import json
import uuid as uuidlib
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from processing.export_paths_day import write_pages


ROOT=Path(__file__).resolve().parents[1]
OBS_SCHEMA=pa.schema([
    ('path_id',pa.string()),('uuid',pa.string()),('direction',pa.string()),
    ('source_table',pa.string()),('source_id',pa.string()),('measured_at',pa.float64()),
    ('measurement_src_ip',pa.string()),('measurement_dst_ip',pa.string()),
    ('first_hop_ip',pa.string()),('last_hop_ip',pa.string()),
    ('ip_path',pa.list_(pa.string())),('asn_path',pa.list_(pa.int64())),
    ('hop_count',pa.int64()),('mapped_hop_count',pa.int64()),
    ('fully_mapped',pa.bool_()),('is_linear',pa.bool_()),('reaches_endpoint',pa.bool_()),
    ('has_type4',pa.bool_()),('has_type12',pa.bool_()),('has_repeated_asn',pa.bool_()),
    ('cached_result',pa.bool_()),('cached_uuid',pa.string()),
    ('uuid_consistent',pa.bool_()),('parse_status',pa.string()),
    ('head_asn_inferred',pa.int64()),('head_asn_inference',pa.string()),
    ('head_asn_donor_ips',pa.list_(pa.string())),
])


def collapse_asns(values):
    result=[]
    for value in values:
        if not result or value!=result[-1]:result.append(value)
    return result


def linear_forward_path(raw,max_nodes):
    """Follow a uniquely determined graph chain; never use discovery order as a path."""
    nodes=raw.get('nodes') or []
    path=[]
    def result(status,linear=False):
        return {'ip_path':path,'is_linear':linear,'parse_status':status,
                'reaches_endpoint':bool(linear and path and path[-1]==raw.get('dst'))}
    if not nodes:return result('empty_graph')
    if len(nodes)>max_nodes:return result('graph_limit')
    graph={}
    for node in nodes:
        ip=node.get('ip')
        if not ip:return result('unknown_graph_node')
        choices=graph.setdefault(ip,set())
        for link in node.get('links') or []:
            steps=tuple(step.get('ip') for step in link.get('steps') or [])
            if steps:choices.add(steps)
    children={ip for choices in graph.values() for steps in choices for ip in steps if ip}
    roots=set(graph)-children
    source=raw.get('src')
    if source in graph:current=source
    elif len(roots)==1:current=next(iter(roots))
    else:return result('ambiguous_graph_root')
    if source and current!=source:
        path.append(source)
        if raw.get('firsthop') is None or raw['firsthop']>1:path.append(None)
    visited=set()
    while True:
        if current in visited:return result('cyclic_graph')
        visited.add(current)
        if not path or path[-1]!=current:path.append(current)
        choices=graph.get(current,set())
        if not choices:return result('complete' if current==raw.get('dst') else 'incomplete',True)
        if len(choices)>1:return result('branched_graph')
        steps=next(iter(choices))
        # Intermediate positions are exported link steps, including unknowns.
        for step in steps[:-1]:
            if step and step in visited:return result('cyclic_graph')
            path.append(step)
            if step:visited.add(step)
        current=steps[-1]
        if current is None:
            path.append(None)
            return result('unknown_terminal_hop',True)


def observation(raw,mapping,config,reverse,server_head=None):
    inferred=None;inference=None;donor_ips=None
    if reverse:
        hops=raw.get('hops') or []
        path=[];asns=[];previous=None;linear=True
        for hop in hops:
            number=hop.get('hop_number')
            if number is None or (previous is not None and number<=previous):linear=False
            if previous is not None and number is not None and number>previous+1:
                path.append(None);asns.append(None)
            path.append(hop.get('hop_ip'))
            asn=hop.get('asn');asns.append(asn if asn and asn>0 else None)
            previous=number
        status='complete' if raw.get('stop_reason')=='REACHES' else 'incomplete'
        if not hops:linear=False;status='empty_path'
        if not linear and hops:status='invalid_hop_order'
        shape={'ip_path':path,'is_linear':linear,'parse_status':status,
               'reaches_endpoint':bool(path and raw.get('stop_reason')=='REACHES'
                                       and path[-1]==raw.get('src'))}
        source='measurement-lab.revtr_raw.revtr1';source_id=str(raw.get('measurement_id'))
    else:
        shape=linear_forward_path(raw,config['paths']['max_graph_nodes'])
        path=shape['ip_path'];asns=[mapping.get(ip) if ip else None for ip in path]
        if (shape['is_linear'] and path and path[0]==raw.get('src') and asns[0] is None
                and server_head and (raw['src'] in server_head['server_ips']
                    or config['association']['allow_revtr_site_proxy'])):
            inferred=server_head['asn'];donor_ips=server_head['server_ips']
            inference=('paired_revtr_exact_server' if raw['src'] in donor_ips
                       else 'paired_revtr_site_proxy')
            asns[0]=inferred
        source='measurement-lab.ndt_raw.scamper1';source_id=raw.get('metadata_uuid') or raw['uuid']
    asn_path=collapse_asns(asns) if shape['is_linear'] else None
    known=[asn for asn in asn_path or [] if asn is not None]
    result={
        'uuid':raw['uuid'],'direction':'client_to_server' if reverse else 'server_to_client',
        'source_table':source,'source_id':source_id,'measured_at':raw.get('measured_at'),
        'measurement_src_ip':raw.get('src'),'measurement_dst_ip':raw.get('dst'),
        'first_hop_ip':path[0] if path else None,'last_hop_ip':path[-1] if path else None,
        'ip_path':path,'asn_path':asn_path,'hop_count':len(path),
        'mapped_hop_count':sum(asn is not None for asn in asns),
        'fully_mapped':bool(shape['is_linear'] and asns and all(asn is not None for asn in asns)),
        'has_type4':bool(reverse and any(h.get('hop_type')==4 for h in raw['hops'])),
        'has_type12':bool(reverse and any(h.get('hop_type')==12 for h in raw['hops'])),
        'has_repeated_asn':len(known)>len(set(known)),
        'cached_result':None if reverse else raw.get('cached_result'),
        'cached_uuid':None if reverse else raw.get('cached_uuid'),
        'uuid_consistent':bool(reverse or raw.get('metadata_uuid')==raw['uuid']),
        'head_asn_inferred':inferred,'head_asn_inference':inference,
        'head_asn_donor_ips':donor_ips,
        **shape,
    }
    result['path_id']=hashlib.sha256(json.dumps(result,sort_keys=True).encode()).hexdigest()
    return result


def _record(con,sql,params=None):
    result=con.execute(sql,params or {})
    columns=[f[0] for f in result.description]
    return dict(zip(columns,result.fetchall()[0]))


def _file_hash(path):
    digest=hashlib.sha256()
    with path.open('rb') as stream:
        for block in iter(lambda:stream.read(1024*1024),b''):digest.update(block)
    return digest.hexdigest()


def build_dataset(day,config,data_dir,inputs):
    data_dir=Path(data_dir)
    source_paths={'ndt':data_dir/'ndt'/f'{day}.parquet',
                  'revtr':data_dir/'paths'/day/'revtr.parquet',
                  'scamper':data_dir/'paths'/day/'scamper.parquet'}
    fingerprints={name:{'sha256':_file_hash(path),'bytes':path.stat().st_size,
                        'rows':pq.read_metadata(path).num_rows} for name,path in source_paths.items()}
    code_files=[Path(__file__),ROOT/'processing/dataset_config.py',ROOT/'sql/pair_sessions.sql']
    signature=hashlib.sha256(json.dumps({'day':day,'config':config,'inputs':fingerprints,
        'code':{str(p.relative_to(ROOT)):_file_hash(p) for p in code_files}},sort_keys=True).encode()).hexdigest()
    output=data_dir/'datasets'/day
    current=output/'current'
    if (current/'manifest.json').exists():
        previous=json.loads((current/'manifest.json').read_text())
        if previous.get('build_signature')==signature and all(
            (current/name).exists() and (current/name).stat().st_size==meta['bytes']
            and pq.read_metadata(current/name).num_rows==meta['rows']
            for name,meta in previous['artifacts'].items()):
            print('Reusing complete daily dataset with identical inputs/configuration',flush=True)
            return previous
    build_id=signature[:12]+'-'+uuidlib.uuid4().hex[:8]
    staging=output/('.building-'+build_id);staging.mkdir(parents=True)
    con=duckdb.connect()
    con.execute(f"SET memory_limit='{config['local']['memory_limit_gib']}GB'").fetchall()
    con.execute('SET threads=?',[config['local']['threads']]).fetchall()
    con.execute("SET TimeZone='UTC'").fetchall()
    con.from_parquet(str(source_paths['ndt'])).create_view('ndt')
    con.from_parquet(str(source_paths['revtr'])).create_view('revtr_paths')
    con.from_parquet(str(source_paths['scamper'])).create_view('scamper_paths')
    con.execute('''CREATE TEMP TABLE selected_revtr AS SELECT * FROM revtr_paths
        WHERE uuid IS NOT NULL AND (NOT $require_reaches OR stop_reason='REACHES')
          AND ($allow_fallback OR is_fallback=FALSE)
          AND len(list_filter(hops,lambda h: list_contains($exclude_hop_types,h.hop_type)))=0''',
        config['revtr']).fetchall()
    con.execute('CREATE TEMP TABLE anchors AS SELECT DISTINCT uuid FROM selected_revtr').fetchall()
    print('Pairing upload/download connections with configured v1 windows',flush=True)
    con.execute('CREATE TEMP TABLE paired AS '+(ROOT/'sql/pair_sessions.sql').read_text(),config['pairing']).fetchall()
    counts={'ndt_rows':fingerprints['ndt']['rows'],'revtr_rows':fingerprints['revtr']['rows'],
            **_record(con,'SELECT count(*) AS selected_revtr_rows,count(DISTINCT uuid) AS selected_revtr_uuids FROM selected_revtr'),
            **_record(con,'SELECT count(*) AS sessions,count(*) FILTER(WHERE throughput_valid) AS valid_throughput_sessions FROM paired')}
    legacy=data_dir/f'paired_{day}.parquet'
    v1_pairing={'start_gap_min_seconds':3,'start_gap_max_seconds':20,
                'transition_gap_min_seconds':0,'transition_gap_max_seconds':5}
    v1_quality={'require_reaches':True,'allow_fallback':False,'exclude_hop_types':[12]}
    if legacy.exists() and config['pairing']==v1_pairing and config['revtr']==v1_quality:
        con.from_parquet(str(legacy)).create_view('legacy_pairs')
        differences=_record(con,'''SELECT count(*) AS differences FROM (
            (SELECT download_uuid,upload_uuid FROM paired EXCEPT ALL
             SELECT download_uuid,upload_uuid FROM legacy_pairs)
            UNION ALL
            (SELECT download_uuid,upload_uuid FROM legacy_pairs EXCEPT ALL
             SELECT download_uuid,upload_uuid FROM paired))''')['differences']
        counts['legacy_pair_differences']=differences
        if differences:raise ValueError('Daily default pairing differs from existing v1 UUID pairs')
    con.execute('''CREATE TEMP TABLE connections AS
        SELECT session_id,'download' AS connection_direction,download_uuid AS uuid,
          download_start AS start_time,client_ip,server_ip FROM paired
        UNION ALL SELECT session_id,'upload',upload_uuid,upload_start,client_ip,server_ip FROM paired''').fetchall()
    if _record(con,'SELECT count(*)-count(DISTINCT uuid) AS duplicates FROM connections')['duplicates']:
        raise ValueError('A connection UUID occurs in multiple paired sessions')
    print('Building unambiguous observed IP-to-AS lookup',flush=True)
    pairs=con.execute('''SELECT h.hop_ip,min(h.asn) FROM revtr_paths r,UNNEST(r.hops) u(h)
        WHERE h.hop_ip IS NOT NULL AND h.asn>0 GROUP BY h.hop_ip HAVING count(DISTINCT h.asn)=1''').fetchall()
    mapping=dict(pairs)
    counts['unambiguous_mapping_ips']=len(mapping)
    # Only actual reached server endpoints, from the same connection UUID.
    # Conflicting positive endpoint labels leave the source ASN unknown.
    heads=con.execute('''SELECT uuid,min(hops[-1].asn),list_sort(list(DISTINCT src))
        FROM selected_revtr WHERE stop_reason='REACHES' AND len(hops)>0
          AND hops[-1].hop_ip=src AND hops[-1].asn>0
        GROUP BY uuid HAVING count(DISTINCT hops[-1].asn)=1''').fetchall()
    server_heads={uid:{'asn':asn,'server_ips':ips} for uid,asn,ips in heads}
    counts['unique_paired_revtr_server_asns']=len(server_heads)
    raw_observations=staging/'observations_raw.parquet'
    forward_count=_record(con,'SELECT count(*) AS n FROM scamper_paths')['n']
    expected=counts['selected_revtr_rows']+forward_count
    def pages():
        for table,reverse in [('selected_revtr',True),('scamper_paths',False)]:
            reader=con.sql('SELECT * FROM '+table).to_arrow_reader(batch_size=5000)
            for batch in reader:
                yield [observation(raw,mapping,config,reverse,
                                   None if reverse else server_heads.get(raw['uuid']))
                       for raw in batch.to_pylist()]
    print(f'Normalizing {expected:,} path records',flush=True)
    write_pages(pages(),OBS_SCHEMA,raw_observations,expected)
    con.from_parquet(str(raw_observations)).create_view('raw_observations')
    con.execute('CREATE TEMP TABLE observations AS SELECT DISTINCT * FROM raw_observations').fetchall()
    con.execute('''CREATE TEMP TABLE associations AS WITH base AS (
        SELECT o.*,c.session_id,c.connection_direction,
          o.measured_at-epoch(c.start_time) AS ndt_time_gap_seconds,
          CASE WHEN o.direction='client_to_server' THEN $revtr_time_correction_seconds
            ELSE 0.0 END AS time_correction_seconds,
          coalesce(o.measurement_src_ip=c.server_ip,FALSE) AS server_ip_match,
          coalesce(o.measurement_dst_ip=c.client_ip OR
            (o.direction='client_to_server' AND o.first_hop_ip=c.client_ip),FALSE) AS client_ip_match,
          CASE WHEN o.direction='client_to_server' THEN 'revtr_site_proxy' ELSE 'ndt_server' END AS endpoint_scope,
          o.is_linear AND len(list_filter(o.asn_path,lambda a: a IS NOT NULL))>0 AS usable_as_path
        FROM observations o JOIN connections c USING(uuid)
    ), checks AS (
        SELECT *,measured_at+time_correction_seconds AS adjusted_measured_at,
          ndt_time_gap_seconds+time_correction_seconds AS adjusted_ndt_time_gap_seconds,
          coalesce(abs(ndt_time_gap_seconds)<=$max_time_gap_seconds,FALSE) AS raw_time_match,
          coalesce(abs(ndt_time_gap_seconds+time_correction_seconds)<=$max_time_gap_seconds,FALSE) AS time_match
        FROM base
    ) SELECT *,coalesce(usable_as_path AND uuid_consistent AND client_ip_match AND time_match
        AND (server_ip_match OR (direction='client_to_server' AND $allow_revtr_site_proxy))
        AND (NOT $require_complete_as_paths OR fully_mapped),FALSE) AS association_checks_pass
      FROM checks''',config['association']).fetchall()
    con.execute('''CREATE TEMP TABLE groups AS SELECT uuid,direction,
        count(*) AS observation_count,count(*) FILTER(WHERE usable_as_path) AS usable_count,
        count(*) FILTER(WHERE association_checks_pass) AS passing_count,
        list(struct_pack(path_id:=path_id,asn_path:=asn_path,ip_path:=ip_path,
          measured_at:=measured_at,source_table:=source_table,source_id:=source_id,
          adjusted_measured_at:=adjusted_measured_at,time_correction_seconds:=time_correction_seconds,
          measurement_src_ip:=measurement_src_ip,measurement_dst_ip:=measurement_dst_ip,
          endpoint_scope:=endpoint_scope,ndt_time_gap_seconds:=ndt_time_gap_seconds,
          adjusted_ndt_time_gap_seconds:=adjusted_ndt_time_gap_seconds,raw_time_match:=raw_time_match,
          server_ip_match:=server_ip_match,client_ip_match:=client_ip_match,time_match:=time_match,
          fully_mapped:=fully_mapped,is_linear:=is_linear,reaches_endpoint:=reaches_endpoint,
          head_asn_inferred:=head_asn_inferred,head_asn_inference:=head_asn_inference,
          head_asn_donor_ips:=head_asn_donor_ips,
          has_type4:=has_type4,has_type12:=has_type12,has_repeated_asn:=has_repeated_asn,
          cached_result:=cached_result,cached_uuid:=cached_uuid,parse_status:=parse_status,
          uuid_consistent:=uuid_consistent,association_checks_pass:=association_checks_pass)
          ORDER BY path_id) AS paths
        FROM associations GROUP BY uuid,direction''').fetchall()
    con.execute('''CREATE TEMP TABLE sessions AS SELECT $day AS day,p.*,
        abs(p.log_upload_download) AS abs_log_upload_download,
        df.paths AS download_forward_paths,dr.paths AS download_reverse_paths,
        uf.paths AS upload_forward_paths,ur.paths AS upload_reverse_paths,
        ((coalesce(df.usable_count,0)>0 AND coalesce(dr.usable_count,0)>0)
          OR (coalesce(uf.usable_count,0)>0 AND coalesce(ur.usable_count,0)>0)) AS has_bidirectional_as_paths,
        p.throughput_valid AND ((df.passing_count=1 AND dr.passing_count=1)
          OR (uf.passing_count=1 AND ur.passing_count=1)) IS TRUE AS analysis_eligible
      FROM paired p
      LEFT JOIN groups df ON p.download_uuid=df.uuid AND df.direction='server_to_client'
      LEFT JOIN groups dr ON p.download_uuid=dr.uuid AND dr.direction='client_to_server'
      LEFT JOIN groups uf ON p.upload_uuid=uf.uuid AND uf.direction='server_to_client'
      LEFT JOIN groups ur ON p.upload_uuid=ur.uuid AND ur.direction='client_to_server' ''',{'day':day}).fetchall()
    counts.update(_record(con,'''SELECT count(*) AS output_sessions,count(DISTINCT session_id) AS unique_sessions,
        count(*) FILTER(WHERE has_bidirectional_as_paths) AS bidirectional_sessions,
        count(*) FILTER(WHERE analysis_eligible) AS analysis_eligible_sessions FROM sessions'''))
    if counts['output_sessions']!=counts['sessions'] or counts['unique_sessions']!=counts['sessions']:
        raise ValueError('Path attachment changed session cardinality')
    counts.update(_record(con,'''SELECT count(*) AS path_observations,
        count(*) FILTER(WHERE direction='server_to_client') AS forward_observations,
        count(*) FILTER(WHERE direction='client_to_server') AS reverse_observations,
        count(*) FILTER(WHERE NOT is_linear) AS nonlinear_observations FROM observations'''))
    counts.update(_record(con,'''SELECT count(*) FILTER(WHERE head_asn_inferred IS NOT NULL)
        AS forward_heads_inferred FROM observations'''))
    result=con.execute('''SELECT direction,count(*) AS rows,
        count(*) FILTER(WHERE raw_time_match) AS raw_time_matches,
        count(*) FILTER(WHERE time_match) AS time_matches,
        count(*) FILTER(WHERE client_ip_match) AS client_matches,
        count(*) FILTER(WHERE association_checks_pass) AS passing_rows,
        median(ndt_time_gap_seconds) AS median_time_gap_seconds,
        median(adjusted_ndt_time_gap_seconds) AS adjusted_median_time_gap_seconds
        FROM associations GROUP BY direction ORDER BY direction''')
    columns=[f[0] for f in result.description]
    association_counts=[dict(zip(columns,row)) for row in result.fetchall()]
    result=con.execute('''SELECT direction,parse_status,count(*) AS rows FROM observations
        GROUP BY direction,parse_status ORDER BY direction,parse_status''')
    columns=[f[0] for f in result.description]
    path_status_counts=[dict(zip(columns,row)) for row in result.fetchall()]
    artifacts={}
    for name,query in [
        ('sessions.parquet','SELECT * FROM sessions'),
        ('path_observations.parquet','SELECT * FROM observations'),
        ('session_paths.parquet','SELECT * FROM associations'),
        ('bidirectional_sessions.parquet','SELECT * FROM sessions WHERE has_bidirectional_as_paths'),
        ('analysis_eligible_sessions.parquet','SELECT * FROM sessions WHERE analysis_eligible'),
    ]:
        target=staging/name;con.sql(query).write_parquet(str(target),compression='zstd')
        artifacts[name]={'rows':pq.read_metadata(target).num_rows,'bytes':target.stat().st_size}
    raw_observations.unlink()
    con.close()
    manifest={'day':day,'build_id':build_id,'build_signature':signature,'config':config,
              'time_correction':{
                  'formula':'adjusted_measured_at = measured_at + time_correction_seconds',
                  'revtr_seconds':config['association']['revtr_time_correction_seconds'],
                  'forward_seconds':0,
                  'basis':'User-configured systematic-offset assumption; upstream root cause unconfirmed'
                    if config['association']['revtr_time_correction_seconds'] else 'No correction',
              },
              'inputs':inputs,'input_fingerprints':fingerprints,'counts':counts,'artifacts':artifacts,
              'association_counts':association_counts,
              'path_status_counts':path_status_counts,
              'limitations':[
                  'Heuristic session pairing; archive-day boundary pairs are not recovered.',
                  'Bidirectional availability is distinct from passing endpoint/time checks.',
                  'RevTr uses a same-site proxy; exact NDT server IP equality is not assumed.',
                  'Raw timestamps are preserved; configured RevTr correction is an explicit assumption.',
                  'No nearest-path selection or arbitrary branch selection.',
                  'Forward mapping reuses unambiguous same-day RevTr labels; mapping provenance/date remains unvalidated.',
                  'Unknown forward source ASNs may be inferred from a unique paired RevTr server ASN; same-site proxy inference is explicitly flagged and does not prove identical server ASNs.',
                  'Paths may be incomplete; null ASN barriers and quality flags must be respected.',
              ]}
    (staging/'manifest.json').write_text(json.dumps(manifest,indent=2,default=str)+'\n')
    (staging/'resolved_config.json').write_text(json.dumps(config,indent=2)+'\n')
    generations=output/'builds';generations.mkdir(exist_ok=True)
    staging.rename(generations/build_id)
    pointer=output/('.current-'+build_id)
    pointer.symlink_to(Path('builds')/build_id,target_is_directory=True)
    pointer.replace(current)
    return manifest
