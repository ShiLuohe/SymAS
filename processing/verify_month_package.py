"""Verify portable month-package checksums, foreign keys, eligibility and coverage."""
import argparse
import json
from pathlib import Path
import sys


import duckdb

from processing.month_package import sha256
from processing.month_sources import month_days


def verify(root):
    root=Path(root).resolve();manifest=json.loads((root/'manifest.json').read_text())
    days=month_days(manifest['month'])
    if manifest['status']!='complete' or manifest['days']!=days:
        raise ValueError('Month manifest is incomplete')
    for name,info in manifest['files'].items():
        path=(root/name).resolve();path.relative_to(root)
        if path.stat().st_size!=info['bytes'] or sha256(path)!=info['sha256']:
            raise ValueError('File checksum mismatch: '+name)
    for table in ['sessions','paths']:
        found=sorted(p.parent.name.removeprefix('day=') for p in (root/table).glob('day=*/data.parquet'))
        if found!=days:raise ValueError('Wrong date partitions: '+table)
    con=duckdb.connect();con.execute("SET memory_limit='2GB'");con.execute('SET threads=2')
    con.execute("SET TimeZone='UTC'")
    con.from_parquet(str(root/'sessions/day=*/data.parquet'),hive_partitioning=False).create_view('s')
    con.from_parquet(str(root/'paths/day=*/data.parquet'),hive_partitioning=False).create_view('p')
    def count(sql):return con.sql(sql).fetchall()[0][0]
    checks={
        'duplicate_session_ids':'''SELECT count(*)-count(DISTINCT session_id) FROM s''',
        'invalid_path_foreign_keys':'''SELECT count(*) FROM p LEFT JOIN s USING(session_id)
            WHERE s.session_id IS NULL OR NOT ((connection_direction='download' AND uuid=download_uuid)
                OR (connection_direction='upload' AND uuid=upload_uuid))''',
        'duplicate_path_associations':'''SELECT count(*) FROM (SELECT session_id,uuid,direction,path_id
            FROM p GROUP BY ALL HAVING count(*)>1)''',
        'incorrect_speed_validity':'''SELECT count(*) FROM s WHERE throughput_valid IS DISTINCT FROM
            coalesce(isfinite(download_mbps) AND download_mbps>0 AND isfinite(upload_mbps) AND upload_mbps>0,FALSE)''',
        'incorrect_eligibility':'''WITH g AS (
            SELECT session_id,uuid,count(*) FILTER(WHERE direction='server_to_client' AND association_checks_pass) f,
                count(*) FILTER(WHERE direction='client_to_server' AND association_checks_pass) r
            FROM p GROUP BY session_id,uuid), passing AS (
            SELECT DISTINCT session_id FROM g WHERE f=1 AND r=1)
            SELECT count(*) FROM s LEFT JOIN passing x USING(session_id)
            WHERE analysis_eligible IS DISTINCT FROM (throughput_valid AND x.session_id IS NOT NULL)''',
        'invalid_time_corrections':'''SELECT count(*) FROM p WHERE
            adjusted_measured_at IS DISTINCT FROM measured_at+time_correction_seconds
            OR abs(adjusted_ndt_time_gap_seconds-(ndt_time_gap_seconds+time_correction_seconds))>1e-6''',
    }
    for name,query in checks.items():
        result=count(query)
        if result:raise ValueError(f'{name}: {result}')
        print(name+': 0',flush=True)
    n=count('SELECT count(*) FROM s');paths=count('SELECT count(*) FROM p')
    eligible=count('SELECT count(*) FROM s WHERE analysis_eligible')
    if (n,paths,eligible)!=(manifest['sessions'],manifest['path_candidates'],manifest['eligible_sessions']):
        raise ValueError('Global manifest row counts disagree')
    for day in days:
        source_count=con.execute('SELECT coalesce(sum(retained_connections),0) FROM read_parquet(?)',
            [str(root/'audit'/f'day={day}'/'source_coverage.parquet')]).fetchall()[0][0]
        local=con.execute('SELECT count(*) FROM s WHERE day=?',[day]).fetchall()[0][0]
        if source_count!=2*local:raise ValueError('Source coverage disagrees on '+day)
    con.close()
    result={'status':'verified','days':len(days),'sessions':n,'eligible_sessions':eligible,'path_candidates':paths}
    print(json.dumps(result,indent=2),flush=True)
    return result


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('package',type=Path)
    verify(parser.parse_args().package)
