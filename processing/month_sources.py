"""Bounded, resumable cloud exports for the research month package."""
import calendar
from concurrent.futures import ThreadPoolExecutor
import datetime as dt
import json
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
from google.cloud import bigquery
from google.api_core.exceptions import Forbidden,PermissionDenied,NotFound

from processing.export_query import SCHEMA as NDT_SCHEMA
from processing.daily_exports import ROOT, Source, cached_source, sources
from processing.export_paths_day import write_pages


COVARIATE_SCHEMA=pa.schema([
    ('client_asn',pa.int64()),('client_network_missing',pa.bool_()),
    ('client_country',pa.string()),('client_region',pa.string()),('client_geo_missing',pa.bool_()),
    ('server_site',pa.string()),('server_machine',pa.string()),('server_asn',pa.int64()),
    ('server_network_missing',pa.bool_()),('server_country',pa.string()),
    ('server_region',pa.string()),('server_geo_missing',pa.bool_()),
    ('test_version',pa.string()),('test_commit',pa.string()),
])
CONNECTION_SCHEMA=pa.schema(list(NDT_SCHEMA)+list(COVARIATE_SCHEMA))
COVERAGE_SCHEMA=pa.schema([
    ('client_asn',pa.int64()),('client_country',pa.string()),('server_site',pa.string()),
    ('utc_hour',pa.int64()),('source_connections',pa.int64()),
    ('directional_connections',pa.int64()),('unique_pair_connections',pa.int64()),
    ('retained_connections',pa.int64()),
])
CLOUD_SCHEMA=pa.schema([
    ('record_type',pa.string()),('ndt',pa.struct(CONNECTION_SCHEMA)),
    ('coverage',pa.struct(COVERAGE_SCHEMA)),
])


def month_days(month):
    try:
        start=dt.date.fromisoformat(month+'-01')
        if start.strftime('%Y-%m')!=month:raise ValueError()
    except (ValueError,TypeError):raise ValueError('Month must be YYYY-MM') from None
    return [(start+dt.timedelta(days=i)).isoformat()
            for i in range(calendar.monthrange(start.year,start.month)[1])]


def connection_source(day,config,work):
    params=sources(day,config,work)[2].parameters.copy()
    pairing=config['pairing']
    for key,field in [('start_min_us','start_gap_min_seconds'),('start_max_us','start_gap_max_seconds'),
                      ('transition_min_us','transition_gap_min_seconds'),('transition_max_us','transition_gap_max_seconds')]:
        value=pairing[field]*1e6
        if value!=int(value):raise ValueError('Monthly cloud pairing supports microsecond precision')
        params.append(bigquery.ScalarQueryParameter(key,'INT64',int(value)))
    return Source('connections',work/'cloud'/day/'connections.parquet',
                  (ROOT/'sql/export_month_connections.sql').read_text(),CLOUD_SCHEMA,params)


def plan_sources(day,config,work,existing_data):
    result=[connection_source(day,config,work)]
    for s in sources(day,config,existing_data)[1:]:
        if cached_source(s,day):result.append(s)
        else:
            s.output=work/'paths'/day/(s.name+'.parquet')
            result.append(s)
    return result


def preflight(client,days,config,work,existing_data):
    def one_day(day):
        daily={};total=0
        for s in plan_sources(day,config,work,existing_data):
            cache=cached_source(s,day)
            if cache:daily[s.name]={'cached':True,'rows':cache['rows']};continue
            job=client.query(s.sql,job_config=bigquery.QueryJobConfig(
                dry_run=True,use_query_cache=False,query_parameters=s.parameters))
            estimate=job.total_bytes_processed or 0
            charged=max(10*2**20,((estimate+2**20-1)//2**20)*2**20)
            total+=charged
            daily[s.name]={'cached':False,'estimated_bytes':estimate,'budget_bytes':charged}
        if total>config['bigquery']['max_scan_gib']*2**30:
            raise ValueError(f'{day}: estimated {total/2**30:.2f} GiB exceeds daily budget')
        print(f'{day}: new scans {total/2**30:.3f} GiB',flush=True)
        return day,{'sources':daily,'new_query_budget_bytes':total}
    with ThreadPoolExecutor(max_workers=4) as executor:
        return dict(executor.map(one_day,days))


def fetch(client,s,day,page_size,max_bytes):
    cached=cached_source(s,day)
    if cached:return {**cached,'signature':s.signature,'path':str(s.output),'new_billed_bytes':0}
    s.output.parent.mkdir(parents=True,exist_ok=True)
    query_file=s.output.with_name(s.name+'_query.json')
    previous=json.loads(query_file.read_text()) if query_file.exists() else {}
    if previous.get('signature')==s.signature:
        try:
            job=client.get_job(previous['job_id'],location=previous.get('location'))
            if job.error_result:job=None
        except NotFound:job=None
    else:job=None
    new_query=job is None or job.state!='DONE'
    if job is None:
        job=client.query(s.sql,job_config=bigquery.QueryJobConfig(
            query_parameters=s.parameters,maximum_bytes_billed=max_bytes))
        query_file.write_text(json.dumps({'job_id':job.job_id,'location':job.location,
            'signature':s.signature,'day':day,'sql':s.sql,
            'parameters':[p.to_api_repr() for p in s.parameters]},indent=2)+'\n')
    print(f'{day} {s.name}: job {job.job_id}',flush=True)
    rows=job.result(page_size=page_size)
    expected=rows.total_rows
    try:
        from google.cloud import bigquery_storage_v1
        storage=bigquery_storage_v1.BigQueryReadClient(credentials=client._credentials)
        tmp=s.output.with_name(s.output.name+'.tmp')
        count=0
        try:
            with pq.ParquetWriter(tmp,s.schema,compression='zstd') as writer:
                for batch in rows.to_arrow_iterable(bqstorage_client=storage,max_queue_size=2,max_stream_count=2):
                    table=pa.Table.from_batches([batch]).cast(s.schema)
                    writer.write_table(table);count+=table.num_rows
            if count!=expected:raise ValueError(f'Incomplete Arrow export: {count} != {expected}')
            tmp.replace(s.output)
        finally:
            storage.transport.close()
            tmp.unlink(missing_ok=True)
    except (ImportError,Forbidden,PermissionDenied) as exc:
        print(f'{day} {s.name}: Arrow unavailable ({type(exc).__name__}), using REST pages',flush=True)
        rows=job.result(page_size=page_size)
        pages=([plain_row(row) for row in page] for page in rows.pages)
        count=write_pages(pages,s.schema,s.output,expected)
    record={'day':day,'signature':s.signature,'job_id':job.job_id,'rows':count,
            'processed_bytes':job.total_bytes_processed,'billed_bytes':job.total_bytes_billed,
            'new_billed_bytes':(job.total_bytes_billed or 0) if new_query else 0,
            'cache_hit':job.cache_hit,'file_bytes':s.output.stat().st_size,'path':str(s.output)}
    s.metadata.write_text(json.dumps(record,indent=2)+'\n')
    print(f'{day} {s.name}: saved {count:,} rows, {record["file_bytes"]/2**20:.1f} MiB',flush=True)
    return record


def plain_row(value):
    """Nested BigQuery STRUCT values may be Row, not native dicts."""
    if hasattr(value,'keys'):return {k:plain_row(value[k]) for k in value.keys()}
    if isinstance(value,(list,tuple)):return [plain_row(v) for v in value]
    return value


def split_connections(cloud_path,day,work):
    """Derive the original 8-column NDT schema; preserve labels and audit separately."""
    folder=work/'metadata'/day;folder.mkdir(parents=True,exist_ok=True)
    (work/'ndt').mkdir(exist_ok=True)
    con=duckdb.connect();con.execute('SET threads=2')
    con.from_parquet(str(cloud_path)).create_view('cloud')
    bad=con.sql("SELECT count(*) FROM cloud WHERE record_type NOT IN ('connection','coverage') OR record_type IS NULL").fetchall()[0][0]
    if bad:raise ValueError('Unknown monthly source row type')
    outputs=[(work/'ndt'/f'{day}.parquet','SELECT '+','.join('ndt.'+f.name for f in NDT_SCHEMA)+" FROM cloud WHERE record_type='connection'"),
             (folder/'covariates.parquet',"SELECT ndt.uuid,"+','.join('ndt.'+f.name for f in COVARIATE_SCHEMA)+" FROM cloud WHERE record_type='connection'"),
             (folder/'coverage.parquet',"SELECT coverage.* FROM cloud WHERE record_type='coverage'")]
    for target,sql in outputs:
        tmp=target.with_suffix('.tmp.parquet')
        con.sql(sql).write_parquet(str(tmp),compression='zstd')
        tmp.replace(target)
    n,unique=con.sql("SELECT count(*),count(DISTINCT ndt.uuid) FROM cloud WHERE record_type='connection'").fetchall()[0]
    if n!=unique:raise ValueError('Monthly NDT export contains duplicate connection UUIDs')
    expected=con.sql("SELECT coalesce(sum(coverage.retained_connections),0) FROM cloud WHERE record_type='coverage'").fetchall()[0][0]
    if expected!=n:raise ValueError('Coverage and retained connection rows disagree')
    con.close()
    return n
