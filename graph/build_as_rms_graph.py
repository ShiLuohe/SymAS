"""Persist an observed directed AS graph with online RMS throughput weights.

.venv/bin/python -m graph.build_as_rms_graph --month 2026-09
Only measured directions are inserted. No synthetic reverse edges or NULL-gap bridges.
"""
import argparse
import calendar
from datetime import date
import hashlib
import inspect
import json
import math
from pathlib import Path
import sqlite3
import time

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from graph.analyze_as_graph import USABLE_ASN_SQL, records, sha256

ROOT=Path(__file__).resolve().parents[1]


def aggregate_day(con):
    """s/p views are source sessions/paths. One sample per session, arc, speed kind."""
    con.execute('CREATE OR REPLACE MACRO usable_asn(x) AS '+USABLE_ASN_SQL)
    con.execute('''CREATE OR REPLACE TEMP TABLE unique_paths AS
        WITH passing AS (
            SELECT p.*,s.download_mbps,s.upload_mbps,
                count(*) OVER(PARTITION BY p.session_id,connection_direction,direction) slot_count
            FROM p JOIN s USING(session_id)
            WHERE s.analysis_eligible AND p.association_checks_pass
                AND isfinite(download_mbps) AND download_mbps>0
                AND isfinite(upload_mbps) AND upload_mbps>0)
        SELECT * FROM passing WHERE slot_count=1''')
    nodes=[row[0] for row in con.execute('''WITH a AS (SELECT unnest(asn_path) asn FROM unique_paths)
        SELECT DISTINCT asn FROM a WHERE usable_asn(asn) ORDER BY asn''').fetchall()]
    con.execute('''CREATE OR REPLACE TEMP TABLE samples AS
        WITH steps AS (
            SELECT session_id,asn_path[position] src_asn,asn_path[position+1] dst_asn,
                CASE direction WHEN 'server_to_client' THEN 'download' ELSE 'upload' END speed_kind,
                CASE direction WHEN 'server_to_client' THEN download_mbps ELSE upload_mbps END speed
            FROM unique_paths,UNNEST(range(1,len(asn_path))) AS positions(position)
            WHERE direction IN ('server_to_client','client_to_server')
                AND usable_asn(asn_path[position]) AND usable_asn(asn_path[position+1])
                AND asn_path[position]<>asn_path[position+1])
        SELECT DISTINCT session_id,src_asn,dst_asn,speed_kind,speed FROM steps''')
    rows=records(con,'''SELECT src_asn,dst_asn,sum(speed*speed) sum_sq,count(*) sample_count,
        count(*) FILTER(WHERE speed_kind='download') download_count,
        count(*) FILTER(WHERE speed_kind='upload') upload_count
        FROM samples GROUP BY src_asn,dst_asn ORDER BY src_asn,dst_asn''')
    stats=records(con,'''SELECT count(*) unique_passing_paths,
        count(DISTINCT session_id) sessions FROM unique_paths''')[0]
    stats.update(nodes=len(nodes),edges=len(rows),samples=sum(r['sample_count'] for r in rows))
    return nodes,rows,stats


def open_store(path,policy):
    path=Path(path);path.parent.mkdir(parents=True,exist_ok=True)
    db=sqlite3.connect(path,timeout=30)
    db.execute('PRAGMA journal_mode=WAL')
    db.execute('PRAGMA foreign_keys=ON')
    db.executescript('''
        CREATE TABLE IF NOT EXISTS metadata(key TEXT PRIMARY KEY,value TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS nodes(
            asn INTEGER PRIMARY KEY,first_day TEXT NOT NULL,last_day TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS edges(
            src_asn INTEGER NOT NULL REFERENCES nodes(asn),
            dst_asn INTEGER NOT NULL REFERENCES nodes(asn),
            sum_sq REAL NOT NULL CHECK(sum_sq>0 AND sum_sq<=1.7976931348623157e308),
            sample_count INTEGER NOT NULL CHECK(sample_count>0),
            download_count INTEGER NOT NULL CHECK(download_count>=0),
            upload_count INTEGER NOT NULL CHECK(upload_count>=0),
            days INTEGER NOT NULL CHECK(days>0),first_day TEXT NOT NULL,last_day TEXT NOT NULL,
            PRIMARY KEY(src_asn,dst_asn),CHECK(src_asn<>dst_asn),
            CHECK(sample_count=download_count+upload_count));
        CREATE INDEX IF NOT EXISTS edges_by_destination ON edges(dst_asn,src_asn);
        CREATE TABLE IF NOT EXISTS batches(
            day TEXT PRIMARY KEY,input_signature TEXT NOT NULL,summary_json TEXT NOT NULL);
    ''')
    text=json.dumps(policy,sort_keys=True,separators=(',',':'))
    existing=db.execute("SELECT value FROM metadata WHERE key='policy'").fetchone()
    if existing is not None and existing[0]!=text:
        db.close();raise ValueError('Graph policy differs from existing store; use a separate --db')
    with db:db.execute("INSERT OR IGNORE INTO metadata VALUES('policy',?)",[text])
    return db


def apply_batch(db,day,signature,nodes,rows,summary):
    """Atomic additive update and checkpoint; changed/replayed input never double counts."""
    db.execute('BEGIN IMMEDIATE')
    try:
        old=db.execute('SELECT input_signature FROM batches WHERE day=?',[day]).fetchone()
        if old:
            if old[0]!=signature:raise ValueError('Changed source for already applied day: '+day)
            db.rollback();return False
        pairs=set()
        for r in rows:
            if not math.isfinite(r['sum_sq']) or r['sum_sq']<=0 or r['sample_count']<=0:
                raise ValueError('Nonfinite or invalid squared-speed aggregate')
            if r['download_count']<0 or r['upload_count']<0 or r['sample_count']!=r['download_count']+r['upload_count']:
                raise ValueError('Invalid sample counts')
            pair=(r['src_asn'],r['dst_asn'])
            if pair in pairs:raise ValueError('Duplicate edge aggregate in one batch')
            pairs.add(pair)
        db.executemany('''INSERT INTO nodes VALUES(?,?,?) ON CONFLICT(asn) DO UPDATE SET
            first_day=min(nodes.first_day,excluded.first_day),last_day=max(nodes.last_day,excluded.last_day)''',
            [(int(a),day,day) for a in nodes])
        db.executemany('''INSERT INTO edges VALUES(?,?,?,?,?,?,1,?,?)
            ON CONFLICT(src_asn,dst_asn) DO UPDATE SET
                sum_sq=edges.sum_sq+excluded.sum_sq,
                sample_count=edges.sample_count+excluded.sample_count,
                download_count=edges.download_count+excluded.download_count,
                upload_count=edges.upload_count+excluded.upload_count,
                days=edges.days+1,first_day=min(edges.first_day,excluded.first_day),
                last_day=max(edges.last_day,excluded.last_day)''',
            [(r['src_asn'],r['dst_asn'],r['sum_sq'],r['sample_count'],r['download_count'],r['upload_count'],day,day) for r in rows])
        db.execute('INSERT INTO batches VALUES(?,?,?)',[day,signature,json.dumps(summary,sort_keys=True)])
        db.commit();return True
    except BaseException:
        db.rollback();raise


def export_graph(db,folder):
    """Publish analysis snapshots. SQLite remains the authoritative mutable state."""
    folder=Path(folder)
    with db:
        db.execute('BEGIN')
        nodes=db.execute('SELECT * FROM nodes ORDER BY asn').fetchall()
        edges=db.execute('SELECT * FROM edges ORDER BY src_asn,dst_asn').fetchall()
        batches=db.execute('SELECT day,input_signature,summary_json FROM batches ORDER BY day').fetchall()
        policy=json.loads(db.execute("SELECT value FROM metadata WHERE key='policy'").fetchone()[0])
    node_schema=pa.schema([('asn',pa.int64()),('first_day',pa.string()),('last_day',pa.string())])
    edge_schema=pa.schema([(n,t) for n,t in [
        ('src_asn',pa.int64()),('dst_asn',pa.int64()),('sum_sq',pa.float64()),
        ('sample_count',pa.int64()),('download_count',pa.int64()),('upload_count',pa.int64()),
        ('days',pa.int64()),('first_day',pa.string()),('last_day',pa.string()),('weight_mbps',pa.float64())]])
    for filename,data,schema in [('nodes.parquet',nodes,node_schema),
                                  ('edges.parquet',[(*r,math.sqrt(r[2]/r[3])) for r in edges],edge_schema)]:
        table=pa.Table.from_pylist([dict(zip(schema.names,row)) for row in data],schema=schema)
        tmp=folder/(filename+'.tmp');pq.write_table(table,tmp,compression='zstd');tmp.replace(folder/filename)
    report={'schema_version':'as-rms-observed-v1','status':'complete_snapshot','policy':policy,
        'nodes':len(nodes),'directed_edges':len(edges),'samples':sum(r[3] for r in edges),
        'days':len(batches),'batches':[{'day':d,'input_signature':s,'summary':json.loads(j)} for d,s,j in batches],
        'units':{'speed':'Mbps','sum_sq':'Mbps^2','weight_mbps':'sqrt(sum_sq/sample_count)'},
        'files':{f:{'bytes':(folder/f).stat().st_size,'sha256':sha256(folder/f)} for f in ['nodes.parquet','edges.parquet']}}
    tmp=folder/'manifest.json.tmp'
    tmp.write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n');tmp.replace(folder/'manifest.json')
    (folder/'README.md').write_text('''# 有向 AS 图：吞吐量 RMS 权重

`graph.sqlite` 是可增量更新的主存储；`nodes.parquet` / `edges.parquet` 是分析快照。

- 只保留实测路径的相邻 AS 转换，不自动补反向边；未知和特殊 ASN 是断边屏障。
- 沿用有效 session + 每个连接/路由方向唯一通过检查的路径；无 k 限制。
- server_to_client 的边使用 download_mbps；client_to_server 使用 upload_mbps，独立于连接的 upload/download 标签。
- 每个 (session_id, src_asn, dst_asn, 速度种类) 计一次，避免重复路径、重复 AS 转换和两条连接重复计入同一速度。
- 若同一有向边在同一 session 的两个实际路由方向中均出现，可分别贡献一个下载样本和一个上传样本。
- 每条边存 sum_sq、sample_count；weight_mbps = sqrt(sum_sq/sample_count)。sum_sq 单位为 Mbps²。
- download_count / upload_count 保存速度来源计数；days、first_day、last_day 保存时间覆盖。
- batches 记录已提交的日分区及输入签名。每日更新与 checkpoint 在同一事务中提交；重跑会跳过，输入变化则拒绝混用。
- snapshots 可重新导出；SQLite 是权威状态。manifest 的校验和可识别快照文件是否成套。

在线更新采用：sum_sq += 新速度²，sample_count += 1；批量更新则加入批次平方和与样本数。
已有两个图若样本互不重叠，可分别相加平方和与计数；不可直接平均 RMS 值。

```python
import sqlite3, math
con = sqlite3.connect('graph.sqlite')
for src, dst, ss, n in con.execute('SELECT src_asn,dst_asn,sum_sq,sample_count FROM edges'):
    weight_mbps = math.sqrt(ss / n)
```

```bash
# 原仓库内运行；增量加入某一天，已加入的日期不会重复累加
.venv/bin/python -m graph.build_as_rms_graph --day 2026-09-16 --db data/graphs/2026-09-rms/graph.sqlite
```

这些是经过该 AS 转换的 session 端到端吞吐量的 RMS，不是独立测得的 AS 链路容量。
沿用来源包的 RevTr 时间校正、ASN 映射及代理头 AS 推断假设；部分路径的已知片段也保留。
''')
    db.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchall()
    return report


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    group=parser.add_mutually_exclusive_group()
    group.add_argument('--month',help='YYYY-MM; defaults to 2026-09')
    group.add_argument('--day',help='Only update one archive partition')
    parser.add_argument('--package',type=Path)
    parser.add_argument('--db',type=Path)
    args=parser.parse_args()
    month=args.day[:7] if args.day else (args.month or '2026-09')
    first=date.fromisoformat(month+'-01')
    if first.strftime('%Y-%m')!=month:parser.error('Expected YYYY-MM')
    days=[first.replace(day=i).isoformat() for i in range(1,calendar.monthrange(first.year,first.month)[1]+1)]
    if args.day and args.day not in days:parser.error('Invalid --day')
    package=(args.package or ROOT/'data/packages'/f'{month}-minimal').resolve(strict=True)
    manifest=json.loads((package/'manifest.json').read_text())
    if manifest['status']!='complete' or manifest['month']!=month or manifest['days']!=days:
        raise ValueError('Incomplete month package')
    policy={'schema_version':'as-rms-observed-v1','observed_directions_only':True,
        'deduplication':['session_id','src_asn','dst_asn','speed_kind'],
        'speed_assignment':{'server_to_client':'download_mbps','client_to_server':'upload_mbps'},
        'cohort':'analysis_eligible sessions, unique passing path per connection and route direction',
        'asn_filter':USABLE_ASN_SQL,'config':{k:manifest['config'][k] for k in ['pairing','revtr','association','paths']},
        'aggregation_sql_sha256':hashlib.sha256(inspect.getsource(aggregate_day).encode()).hexdigest()}
    destination=(args.db or ROOT/'data/graphs'/f'{month}-rms'/'graph.sqlite').resolve()
    db=open_store(destination,policy)
    con=duckdb.connect();con.execute("SET memory_limit='2GB'");con.execute('SET threads=2')
    started=time.monotonic();added=skipped=0
    try:
        for day in ([args.day] if args.day else days):
            names=[f'sessions/day={day}/data.parquet',f'paths/day={day}/data.parquet',f'audit/day={day}/source_manifest.json']
            for name in names:
                info=manifest['files'][name]
                if (package/name).stat().st_size!=info['bytes'] or sha256(package/name)!=info['sha256']:
                    raise ValueError('Source checksum mismatch: '+name)
            source=json.loads((package/names[2]).read_text())
            if any(source['config'][k]!=manifest['config'][k] for k in policy['config']):
                raise ValueError('Source configuration mismatch: '+day)
            fingerprints={name:manifest['files'][name]['sha256'] for name in names}
            signature=hashlib.sha256(json.dumps(fingerprints,sort_keys=True).encode()).hexdigest()
            old=db.execute('SELECT input_signature FROM batches WHERE day=?',[day]).fetchone()
            if old:
                if old[0]!=signature:raise ValueError('Changed source for already applied day: '+day)
                skipped+=1;print(day+': already applied; skip',flush=True);continue
            con.from_parquet(str(package/names[0]),hive_partitioning=False).create_view('s',replace=True)
            con.from_parquet(str(package/names[1]),hive_partitioning=False).create_view('p',replace=True)
            nodes,rows,stats=aggregate_day(con)
            summary={**stats,'package':str(package),'source_files':fingerprints,
                     'source_manifest_sha256':sha256(package/'manifest.json')}
            added+=int(apply_batch(db,day,signature,nodes,rows,summary))
            print(f"{day}: {stats['edges']:,} directed edges; {stats['samples']:,} deduplicated speed samples",flush=True)
        result=export_graph(db,destination.parent)
        print(json.dumps({'database':str(destination),'nodes':result['nodes'],'directed_edges':result['directed_edges'],
            'samples':result['samples'],'days':result['days'],'added_days':added,'skipped_days':skipped,
            'seconds':round(time.monotonic()-started,2)},indent=2),flush=True)
    finally:
        con.close();db.close()


if __name__=='__main__':main()
