"""Plan and cache the minimal cloud inputs for a daily dataset build."""
import hashlib
import json
import time
from dataclasses import dataclass
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from google.cloud import bigquery
from tqdm import tqdm

from processing.export_query import SCHEMA as NDT_SCHEMA
from processing.export_paths_day import SCHEMAS, write_pages


ROOT=Path(__file__).resolve().parents[1]
SCAMPER_SCHEMA=pa.schema([
    ('uuid',pa.string()),('metadata_uuid',pa.string()),('cached_result',pa.bool_()),
    ('cached_uuid',pa.string()),('src',pa.string()),('dst',pa.string()),
    ('measured_at',pa.float64()),('firsthop',pa.float64()),
    ('nodes',pa.list_(pa.struct([
        ('ip',pa.string()),('hop_id',pa.string()),
        ('links',pa.list_(pa.struct([
            ('steps',pa.list_(pa.struct([('ip',pa.string())])))
        ])))
    ])))
])


@dataclass
class Source:
    name:str
    output:Path
    sql:str
    schema:pa.Schema
    parameters:list

    @property
    def signature(self):
        payload=[self.sql,str(self.schema),[p.to_api_repr() for p in self.parameters]]
        return hashlib.sha256(json.dumps(payload,sort_keys=True).encode()).hexdigest()

    @property
    def metadata(self):
        if self.name=='ndt':return self.output.with_suffix('.export.json')
        return self.output.with_name(self.name+'_export.json')


def sources(day,config,data_dir):
    day_param=bigquery.ScalarQueryParameter('day','DATE',day)
    quality=[bigquery.ScalarQueryParameter('require_reaches','BOOL',config['revtr']['require_reaches']),
             bigquery.ScalarQueryParameter('allow_fallback','BOOL',config['revtr']['allow_fallback']),
             bigquery.ArrayQueryParameter('exclude_hop_types','INT64',config['revtr']['exclude_hop_types'])]
    ndt_sql=(ROOT/'sql/export_ndt_day.sql').read_text()
    return [
        Source('ndt',data_dir/'ndt'/f'{day}.parquet',ndt_sql,NDT_SCHEMA,[day_param]),
        Source('revtr',data_dir/'paths'/day/'revtr.parquet',
               (ROOT/'sql/export_revtr_paths_day.sql').read_text(),SCHEMAS['revtr'],[day_param]),
        Source('scamper',data_dir/'paths'/day/'scamper.parquet',
               (ROOT/'sql/export_scamper_paths_day.sql').read_text(),SCAMPER_SCHEMA,[day_param]+quality),
    ]


def cached_source(source,day):
    if not source.output.exists():return None
    try:
        info=pq.ParquetFile(source.output)
        # Schema equality prevents accepting an unrelated or partially typed file.
        if not info.schema_arrow.equals(source.schema,check_metadata=False):
            raise ValueError(f'Schema mismatch in {source.output}')
        metadata=json.loads(source.metadata.read_text()) if source.metadata.exists() else {}
        legacy_signature=hashlib.sha256((day+source.sql+str(source.schema)).encode()).hexdigest()
        signature_ok=(metadata.get('signature')==source.signature or
                      (source.name=='revtr' and metadata.get('signature')==legacy_signature))
        if metadata and (not signature_ok or metadata.get('rows')!=info.metadata.num_rows
                         or metadata.get('file_bytes')!=source.output.stat().st_size):
            return None
        # NDT's original exporter had no sidecar; retain provenance as an import.
        if not metadata and source.name!='ndt':return None
        return {**metadata,'rows':info.metadata.num_rows,
                'file_bytes':source.output.stat().st_size,
                'origin':'cached_export' if metadata else 'preexisting_local_ndt',
                'path':str(source.output)}
    except (OSError,pa.ArrowException,json.JSONDecodeError) as exc:
        raise ValueError(f'Unreadable cached export {source.output}: {exc}') from exc


def ensure_sources(day,config,data_dir,offline=False,dry_run=False):
    planned=sources(day,config,data_dir)
    reused={s.name:cached_source(s,day) for s in planned}
    missing=[s for s in planned if reused[s.name] is None]
    for s in planned:
        if reused[s.name]:print(f'{s.name}: reuse {reused[s.name]["rows"]:,} local rows',flush=True)
    if offline and missing:
        raise FileNotFoundError('Offline build needs matching source exports: '+', '.join(str(s.output) for s in missing))
    if not missing:return reused
    client=bigquery.Client(project=config['bigquery']['project'])
    estimates={}
    for s in missing:
        job=client.query(s.sql,job_config=bigquery.QueryJobConfig(
            dry_run=True,use_query_cache=False,query_parameters=s.parameters))
        estimates[s.name]=job.total_bytes_processed or 0
        print(f'{s.name}: dry-run {estimates[s.name]/1024**3:.3f} GiB',flush=True)
    budget=int(config['bigquery']['max_scan_gib']*1024**3)
    rounded=sum(max(10*1024**2,((b+1024**2-1)//1024**2)*1024**2) for b in estimates.values())
    if rounded>budget:raise ValueError(f'New-query estimate {rounded/1024**3:.3f} GiB exceeds configured budget')
    if dry_run:
        return {**{k:v for k,v in reused.items() if v},
                **{s.name:{'estimated_bytes':estimates[s.name],'download_pending':True} for s in missing}}
    for s in missing:
        s.output.parent.mkdir(parents=True,exist_ok=True)
        started=time.monotonic()
        job=client.query(s.sql,job_config=bigquery.QueryJobConfig(
            query_parameters=s.parameters,maximum_bytes_billed=budget))
        print(f'{s.name}: job {job.job_id}',flush=True)
        query_record={'job_id':job.job_id,'day':day,'sql':s.sql,
                      'parameters':[p.to_api_repr() for p in s.parameters],'signature':s.signature}
        query_path=(s.output.with_suffix('.query.json') if s.name=='ndt'
                    else s.output.with_name(s.name+'_query.json'))
        query_path.write_text(json.dumps(query_record,indent=2)+'\n')
        result=job.result(page_size=config['bigquery']['page_size'])
        print(f'{s.name}: downloading {result.total_rows:,} rows',flush=True)
        with tqdm(total=result.total_rows,desc=s.name,unit='rows',mininterval=10) as progress:
            count=write_pages(result.pages,s.schema,s.output,result.total_rows,progress)
        budget-=job.total_bytes_billed or 0
        record={'day':day,'signature':s.signature,'job_id':job.job_id,'rows':count,
                'processed_bytes':job.total_bytes_processed,'billed_bytes':job.total_bytes_billed,
                'estimated_bytes':estimates[s.name],'cache_hit':job.cache_hit,
                'file_bytes':s.output.stat().st_size,'elapsed_seconds':round(time.monotonic()-started,2)}
        s.metadata.write_text(json.dumps(record,indent=2)+'\n')
        reused[s.name]={**record,'origin':'downloaded','path':str(s.output)}
    return reused
