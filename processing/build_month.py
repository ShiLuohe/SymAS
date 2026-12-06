"""Download, validate and package a research month; all queries stay within daily limits."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import shutil
import sys


import duckdb
from google.cloud import bigquery

from processing.dataset_config import load_config
from processing.month_sources import month_days,preflight,plan_sources,fetch,split_connections
from processing.month_package import package_day,finalize_package,write_json,sha256
from processing.session_dataset import build_dataset


ROOT=Path(__file__).resolve().parents[1]


def fetch_day(day,config,work,existing):
    client=bigquery.Client(project=config['bigquery']['project'])
    remaining=int(config['bigquery']['max_scan_gib']*2**30)
    records={}
    for s in plan_sources(day,config,work,existing):
        record=fetch(client,s,day,config['bigquery']['page_size'],remaining)
        records[s.name]=record
        remaining-=record.get('new_billed_bytes') or 0
        if remaining<0:raise ValueError('Daily actual query budget exceeded')
        if s.name in ('revtr','scamper'):
            target=work/'paths'/day/(s.name+'.parquet');target.parent.mkdir(parents=True,exist_ok=True)
            if target.absolute()!=s.output.absolute():
                if target.exists() and target.resolve()!=s.output.resolve():
                    raise ValueError('Existing monthly input points to a different source')
                if not target.exists():target.symlink_to(s.output.resolve())
    split_connections(Path(records['connections']['path']),day,work)
    records['ndt']={'scope':'full-universe mutual-unique RevTr-anchored pairs only',
                    'derived_from':records['connections'],'path':str(work/'ndt'/f'{day}.parquet')}
    return records


def write_readme(output,month,config):
    text=f'''# {month} minimal research dataset

Two Parquet/ZSTD tables, partitioned by UTC archive day:

- `sessions/day=YYYY-MM-DD/data.parquet`: one paired NDT session per row, original speeds,
  UUIDs, raw IP endpoints (stable-endpoint comparisons only), UTC timestamps, pairing/eligibility
  flags, and separate `download_metadata` / `upload_metadata` structs containing client ASN,
  geography, NDT server site/machine/network and test version/commit.
- `paths/day=YYYY-MM-DD/data.parquet`: all associated path candidates, including failed checks;
  same schema as original `session_paths.parquet` except full `ip_path` is omitted. Keep
  `connection_direction` distinct from route `direction`. Do not take the first candidate.
- `audit/day=.../source_coverage.parquet`: full valid-ID/IP NDT universe grouped by client ASN,
  country, server site, UTC hour, with directional/unique-pair/retained counts.
- `audit/day=.../audit_retained.parquet`: retained connection counts with final session eligibility
  in the same strata. Eligible-session connections are not counts of independently usable paths.
- `audit/day=.../audit_revtr.parquet`: raw RevTr quality/provenance coverage by stop/fallback/type flags.
- `audit/day=.../source_manifest.json`: original build provenance/config/source jobs and limitations;
  original artifact sizes refer to the source build, not this reduced package.
- `manifest.json`, `SHA256SUMS`: completion, exact date coverage, file sizes/checksums and assumptions.

`day` is stored inside sessions and in Hive-style paths. For DuckDB scans use
`read_parquet('sessions/day=*/data.parquet', hive_partitioning=false)` to preserve the stored
string day type; path-day can instead be derived from the directory with Hive partitioning enabled.
AS arrays are ordered lists of int64 with NULL unknown segments. Metadata NULLs are retained;
source-provided annotations are not replaced by inferred path labels. Protocol is NDT7, recorded
at dataset level; raw test version and commit remain per connection.

This package supports the proposal's analysis inputs; it does not constitute completed matched,
predictive or route-change analyses. Original raw paths/topology are retained locally outside the
package. Independent dated IP-to-AS mapping is not available: AS paths still use source RevTr
annotations plus an observed daily IP map. The configured RevTr timestamp correction is
{config["association"]["revtr_time_correction_seconds"]:g} seconds; any nonzero correction and proxy-head
inference are explicit assumptions. Repeated IP endpoints do not establish stable device identities.

Full field dictionary and metadata caveats are in `data-format.md` and `analysis-metadata.md`.
Cloud preselection preserves current full-universe uniqueness but prevents arbitrary re-pairing
under new windows without re-querying original NDT. Session pairing does not span days.
'''
    (output/'README.md').write_text(text)
    for name in ['data-format.md','analysis-metadata.md']:
        shutil.copyfile(ROOT/'docs'/name,output/name)
    provenance=output/'provenance';provenance.mkdir(exist_ok=True)
    for name in ['export_month_connections.sql','export_revtr_paths_day.sql','export_scamper_paths_day.sql','pair_sessions.sql']:
        shutil.copyfile(ROOT/'sql'/name,provenance/name)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--month',default='2026-09')
    parser.add_argument('--config',type=Path,default=ROOT/'config/revtr_4h_assumption.toml')
    parser.add_argument('--execute',action='store_true',help='Execute bounded queries, build and package')
    parser.add_argument('--preflight-file',type=Path,help='Previously saved full-month estimates from this run')
    args=parser.parse_args()
    days=month_days(args.month);config=load_config(args.config)
    work=ROOT/'data/monthly_work'/args.month;work.mkdir(parents=True,exist_ok=True)
    existing=ROOT/'data'
    final=ROOT/'data/packages'/(args.month+'-minimal');final.parent.mkdir(parents=True,exist_ok=True)
    output=work/'package';output.mkdir(parents=True,exist_ok=True)
    if (final/'manifest.json').exists():
        completed=json.loads((final/'manifest.json').read_text())
        if completed['config']!=config or completed['days']!=days:raise ValueError('Existing complete package uses a different configuration')
        for name,meta in completed['files'].items():
            path=final/name
            if not path.exists() or sha256(path)!=meta['sha256']:raise ValueError('Existing completed package failed checksum verification')
        archive=final.with_suffix('.tar');archive_info=archive.with_suffix('.tar.json')
        if not archive_info.exists() or sha256(archive)!=json.loads(archive_info.read_text())['sha256']:
            raise ValueError('Existing package archive failed checksum verification')
        print('Reusing verified complete package: '+str(archive),flush=True);return
    if args.preflight_file:
        estimates=json.loads(args.preflight_file.read_text())
        if sorted(estimates)!=days:raise ValueError('Preflight does not cover the exact month')
        for day in days:
            if estimates[day]['new_query_budget_bytes']>config['bigquery']['max_scan_gib']*2**30:
                raise ValueError('Preflight exceeds daily budget')
    else:
        estimates=preflight(bigquery.Client(project=config['bigquery']['project']),days,config,work,existing)
    write_json(work/'approved_preflight.json',estimates)
    if not args.execute:return
    progress={}
    executor=ThreadPoolExecutor(max_workers=2)
    pending={}
    def submit(index):
        if index<len(days):
            day=days[index]
            pending[day]=executor.submit(fetch_day,day,config,work,existing)
    submit(0);submit(1)
    try:
        for index,day in enumerate(days):
            records=pending.pop(day).result()
            submit(index+2)
            print(f'{day}: building local daily dataset',flush=True)
            report=build_dataset(day,config,work,records)
            info=package_day(day,work,output,report)
            progress[day]=info;write_json(work/'progress.json',progress)
            print(f'{day}: PACKAGED {info["sessions"]:,} sessions, {info["eligible_sessions"]:,} eligible',flush=True)
    finally:
        executor.shutdown(wait=True,cancel_futures=True)
    write_readme(output,args.month,config)
    manifest,archive=finalize_package(args.month,days,output,estimates,config,
        archive=final.with_suffix('.tar'),archive_root=final.name)
    if final.exists():raise ValueError('Refusing to replace an existing package directory')
    output.rename(final)
    print(json.dumps({'status':'complete','archive':str(archive),'archive_bytes':archive.stat().st_size,
        'sessions':manifest['sessions'],'eligible_sessions':manifest['eligible_sessions'],
        'path_candidates':manifest['path_candidates']},indent=2),flush=True)


if __name__=='__main__':main()
