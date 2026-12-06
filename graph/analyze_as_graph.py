"""Count observed ASNs and construct an AS observation graph from a local month package.

.venv/bin/python -m graph.analyze_as_graph --month 2026-09
Requires only existing DuckDB/NumPy dependencies; never downloads data or infers missing links.
"""
import argparse
import calendar
from datetime import date
import hashlib
import json
from pathlib import Path
import time

import duckdb
import numpy as np

ROOT=Path(__file__).resolve().parents[1]
COHORTS=['all_paired_passing_unique','eligible_passing_unique','eligible_complete_unique']
MAIN='eligible_passing_unique'
# A numerical/special-use screen, NOT proof of registration or independent mapping validity.
USABLE_ASN_SQL='''x BETWEEN 1 AND 4294967294 AND x<>23456
    AND x NOT BETWEEN 64496 AND 131071 AND x NOT BETWEEN 4200000000 AND 4294967294'''
SOURCES={
    'asn_registry':'https://www.iana.org/assignments/as-numbers/',
    'csr':'https://docs.scipy.org/doc/scipy/reference/generated/scipy.sparse.csr_array.html',
    'graph_algorithms':'https://docs.scipy.org/doc/scipy/reference/sparse.csgraph.html',
    'dijkstra':'https://docs.scipy.org/doc/scipy/reference/generated/scipy.sparse.csgraph.dijkstra.html',
}


def sha256(path):
    result=hashlib.sha256()
    with path.open('rb') as stream:
        for block in iter(lambda:stream.read(1024*1024),b''):result.update(block)
    return result.hexdigest()


def records(con,sql):
    result=con.execute(sql)
    names=[x[0] for x in result.description]
    return [dict(zip(names,row)) for row in result.fetchall()]


def create_adjacencies(con):
    con.execute('CREATE OR REPLACE MACRO usable_asn(x) AS '+USABLE_ASN_SQL)
    con.execute('''CREATE OR REPLACE TEMP TABLE adjacencies AS
        SELECT cohort,session_id,path_id,direction,position,
            asn_path[position] u,asn_path[position+1] v,
            position=1 AND head_asn_inferred IS NOT NULL AS inferred_head_edge
        FROM cohort_paths, UNNEST(range(1,len(asn_path))) AS positions(position)
        WHERE usable_asn(asn_path[position]) AND usable_asn(asn_path[position+1])
            AND asn_path[position]<>asn_path[position+1]''')


def make_csr(nodes,edges):
    """An undirected binary CSR with dense node indices; union-find keeps isolates."""
    asns=np.array(sorted(set(nodes)),dtype=np.int64)
    n=len(asns)
    index={int(asn):i for i,asn in enumerate(asns)}
    pairs=sorted({tuple(sorted((index[a],index[b]))) for a,b in edges if a!=b})
    parent=list(range(n));size=[1]*n
    def find(x):
        while parent[x]!=x:
            parent[x]=parent[parent[x]];x=parent[x]
        return x
    for a,b in pairs:
        a,b=find(a),find(b)
        if a!=b:
            if size[a]<size[b]:a,b=b,a
            parent[b]=a;size[a]+=size[b]
    roots=[find(i) for i in range(n)]
    unique=sorted(set(roots),key=lambda r:(-size[r],int(asns[r])))
    label_of={r:i for i,r in enumerate(unique)}
    labels=np.array([label_of[r] for r in roots],dtype=np.int32)
    ordered=sorted([(a,b) for a,b in pairs]+[(b,a) for a,b in pairs])
    degrees=np.bincount([a for a,b in ordered],minlength=n).astype(np.int32)
    indptr=np.zeros(n+1,dtype=np.int32)
    indptr[1:]=np.cumsum(degrees,dtype=np.int64)
    indices=np.array([b for a,b in ordered],dtype=np.int32)
    component_sizes=[size[r] for r in unique]
    e=len(pairs)
    stats={'nodes':n,'undirected_edges':e,'density':2*e/(n*(n-1)) if n>1 else 0,
        'mean_degree':2*e/n if n else 0,'median_degree':float(np.median(degrees)) if n else 0,
        'max_degree':int(max(degrees,default=0)),'components':len(unique),
        'largest_component_nodes':max(component_sizes,default=0),
        'largest_component_fraction':max(component_sizes,default=0)/n if n else 0,
        'isolated_nodes':int(np.count_nonzero(degrees==0)),
        'reachable_unordered_pair_fraction':sum(s*(s-1) for s in component_sizes)/(n*(n-1)) if n>1 else 0,
        'csr_binary_bytes':int(indptr.nbytes+indices.nbytes+len(indices)),
        'csr_float64_bytes':int(indptr.nbytes+indices.nbytes+8*len(indices)),
        'dense_bool_bytes':n*n,'dense_float64_bytes':8*n*n,
        'all_pairs_float64_distance_bytes':8*n*n,'clique_edges':n*(n-1)//2}
    return asns,indptr,indices,labels,stats


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--month',default='2026-09')
    parser.add_argument('--package',type=Path)
    args=parser.parse_args()
    start=time.monotonic()
    first=date.fromisoformat(args.month+'-01')
    if first.strftime('%Y-%m')!=args.month:parser.error('Expected YYYY-MM')
    days=[first.replace(day=i).isoformat() for i in range(1,calendar.monthrange(first.year,first.month)[1]+1)]
    package=(args.package or ROOT/'data/packages'/f'{args.month}-minimal').resolve(strict=True)
    manifest=json.loads((package/'manifest.json').read_text())
    if manifest['status']!='complete' or manifest['month']!=args.month or manifest['days']!=days:
        raise ValueError('Incomplete month package')
    # Every consumed table is verified, so cached graphs cannot silently mix builds.
    for day in days:
        for name in [f'sessions/day={day}/data.parquet',f'paths/day={day}/data.parquet',f'audit/day={day}/source_manifest.json']:
            info=manifest['files'][name]
            if (package/name).stat().st_size!=info['bytes'] or sha256(package/name)!=info['sha256']:
                raise ValueError('Source checksum mismatch: '+name)
        cfg=json.loads((package/'audit'/f'day={day}'/'source_manifest.json').read_text())['config']
        for key in ['pairing','revtr','association','paths']:
            if cfg[key]!=manifest['config'][key]:raise ValueError('Daily configuration mismatch: '+day)
    output=ROOT/'results'/f'as_graph_{args.month}'
    output.mkdir(parents=True,exist_ok=True)
    con=duckdb.connect()
    con.execute("SET memory_limit='2GB'")
    con.execute('SET threads=2')
    daily=[]
    for day_index,day in enumerate(days):
        con.from_parquet(str(package/'sessions'/f'day={day}'/'data.parquet'),hive_partitioning=False).create_view('s',replace=True)
        con.from_parquet(str(package/'paths'/f'day={day}'/'data.parquet'),hive_partitioning=False).create_view('p',replace=True)
        con.execute('''CREATE OR REPLACE TEMP TABLE passing AS
            SELECT p.*,s.analysis_eligible,
                count(*) OVER(PARTITION BY p.session_id,connection_direction,direction) slot_count
            FROM p JOIN s USING(session_id) WHERE association_checks_pass''')
        con.execute('''CREATE OR REPLACE TEMP TABLE cohort_paths AS
            SELECT 'all_paired_passing_unique' cohort,* FROM passing WHERE slot_count=1
            UNION ALL SELECT 'eligible_passing_unique',* FROM passing WHERE slot_count=1 AND analysis_eligible
            UNION ALL SELECT 'eligible_complete_unique',* FROM passing
                WHERE slot_count=1 AND analysis_eligible AND fully_mapped AND reaches_endpoint''')
        create_adjacencies(con)
        # Store only aggregate evidence; support counts are distinct sessions, not independent devices.
        con.execute('''CREATE OR REPLACE TEMP TABLE nd AS
            WITH elements AS (SELECT cohort,session_id,path_id,unnest(asn_path) asn FROM cohort_paths)
            SELECT cohort,asn,count(DISTINCT path_id) paths,count(DISTINCT session_id) sessions
            FROM elements WHERE asn>0 GROUP BY cohort,asn''')
        con.execute('''CREATE OR REPLACE TEMP TABLE ed AS
            SELECT cohort,least(u,v) a,greatest(u,v) b,
                count(DISTINCT path_id) paths,count(DISTINCT session_id) sessions,
                count(DISTINCT path_id) FILTER(WHERE NOT inferred_head_edge) non_inferred_head_paths,
                count(DISTINCT path_id) FILTER(WHERE direction='server_to_client') forward_paths,
                count(DISTINCT path_id) FILTER(WHERE direction='client_to_server') reverse_paths
            FROM adjacencies GROUP BY cohort,a,b''')
        con.execute('''CREATE OR REPLACE TEMP TABLE dd AS
            SELECT cohort,u,v,count(DISTINCT path_id) paths,count(DISTINCT session_id) sessions
            FROM adjacencies GROUP BY cohort,u,v''')
        con.execute('''CREATE OR REPLACE TEMP TABLE md AS
            WITH endpoints AS (
                SELECT download_metadata.client_asn asn FROM s WHERE analysis_eligible AND download_metadata.client_network_missing IS NOT TRUE
                UNION SELECT upload_metadata.client_asn FROM s WHERE analysis_eligible AND upload_metadata.client_network_missing IS NOT TRUE
                UNION SELECT download_metadata.server_asn FROM s WHERE analysis_eligible AND download_metadata.server_network_missing IS NOT TRUE
                UNION SELECT upload_metadata.server_asn FROM s WHERE analysis_eligible AND upload_metadata.server_network_missing IS NOT TRUE)
            SELECT asn FROM endpoints WHERE usable_asn(asn)''')
        for name,table in [('node_daily','nd'),('edge_daily','ed'),('directed_daily','dd'),('metadata_nodes','md')]:
            if day_index==0:con.execute(f'CREATE TEMP TABLE {name} AS SELECT ?,* FROM {table}',[day])
            else:con.execute(f'INSERT INTO {name} SELECT ?,* FROM {table}',[day])
        stats=records(con,'''SELECT cohort,count(*) path_observations,count(DISTINCT session_id) sessions,
            count(*) FILTER(WHERE NOT fully_mapped) partially_mapped_paths,
            count(*) FILTER(WHERE NOT reaches_endpoint) not_reached_paths,
            count(*) FILTER(WHERE head_asn_inferred IS NOT NULL) inferred_head_paths FROM cohort_paths GROUP BY cohort''')
        for row in stats:
            row['day']=day
            row['nodes']=con.execute('SELECT count(*) FROM nd WHERE cohort=? AND usable_asn(asn)',[row['cohort']]).fetchall()[0][0]
            row['edges']=con.execute('SELECT count(*) FROM ed WHERE cohort=?',[row['cohort']]).fetchall()[0][0]
        daily.extend(stats)
        print(day+': '+', '.join(f"{r['cohort']}={r['nodes']:,} AS/{r['edges']:,} links" for r in stats),flush=True)
    # Rename parameter-derived date column once, to make generated tables easy to audit.
    for name in ['node_daily','edge_daily','directed_daily','metadata_nodes']:
        column=con.execute(f'DESCRIBE {name}').fetchall()[0][0]
        con.execute(f'ALTER TABLE {name} RENAME COLUMN "{column}" TO day')
    con.execute('''CREATE TEMP TABLE nodes AS SELECT cohort,asn,sum(paths)::BIGINT paths,
        sum(sessions)::BIGINT sessions,count(*) AS days,min(day) first_day,max(day) last_day
        FROM node_daily WHERE usable_asn(asn) GROUP BY cohort,asn''')
    con.execute('''CREATE TEMP TABLE edges AS SELECT cohort,a,b,sum(paths)::BIGINT paths,
        sum(sessions)::BIGINT sessions,count(*) AS days,min(day) first_day,max(day) last_day,
        sum(non_inferred_head_paths)::BIGINT non_inferred_head_paths,
        sum(forward_paths)::BIGINT forward_paths,sum(reverse_paths)::BIGINT reverse_paths
        FROM edge_daily GROUP BY cohort,a,b''')
    con.execute('''CREATE TEMP TABLE directed_edges AS SELECT cohort,u,v,sum(paths)::BIGINT paths,
        sum(sessions)::BIGINT sessions,count(*) AS days FROM directed_daily GROUP BY cohort,u,v''')
    graphs={};node_rows=[];component_rows=[]
    for cohort in COHORTS:
        nodes=[r[0] for r in con.execute('SELECT asn FROM nodes WHERE cohort=?',[cohort]).fetchall()]
        edges=con.execute('SELECT a,b FROM edges WHERE cohort=?',[cohort]).fetchall()
        asns,indptr,indices,labels,stats=make_csr(nodes,edges)
        extra=records(con,f"SELECT count(*) directed_edges FROM directed_edges WHERE cohort='{cohort}'")[0]
        extra.update(records(con,f'''SELECT count(*) FILTER(WHERE non_inferred_head_paths=0) edges_supported_only_by_inferred_head,
            count(*) FILTER(WHERE sessions=1) edges_with_one_session,
            count(*) FILTER(WHERE days=1) edges_with_one_day FROM edges WHERE cohort='{cohort}' ''')[0])
        stats.update(extra)
        stats['positive_asn_count_including_special']=con.execute('SELECT count(DISTINCT asn) FROM node_daily WHERE cohort=?',[cohort]).fetchall()[0][0]
        stats['excluded_asns']=[r[0] for r in con.execute('SELECT DISTINCT asn FROM node_daily WHERE cohort=? AND NOT usable_asn(asn) ORDER BY asn',[cohort]).fetchall()]
        graphs[cohort]=stats
        if cohort==MAIN:
            np.savez_compressed(output/'adjacency_csr.npz',asns=asns,indptr=indptr,indices=indices,
                                data=np.ones(len(indices),dtype=np.bool_),shape=np.array([len(asns),len(asns)]))
            lookup={int(a):(int(i),int(labels[i]),int(indptr[i+1]-indptr[i])) for i,a in enumerate(asns)}
            for r in records(con,f"SELECT * EXCLUDE(cohort) FROM nodes WHERE cohort='{cohort}' ORDER BY asn"):
                i,label,degree=lookup[r['asn']]
                node_rows.append({**r,'node_index':i,'component':label,'degree':degree})
            for label in sorted(set(labels.tolist())):
                component_rows.append({'component':label,'nodes':int(np.count_nonzero(labels==label))})
    metadata_count=con.execute('SELECT count(DISTINCT asn) FROM metadata_nodes').fetchall()[0][0]
    metadata_only=con.execute('''SELECT count(*) FROM (SELECT DISTINCT asn FROM metadata_nodes
        EXCEPT SELECT asn FROM nodes WHERE cohort=?)''',[MAIN]).fetchall()[0][0]
    # Counts remain aggregate, with no UUIDs, session IDs or IP addresses in exported tables.
    import pyarrow as pa
    con.register('node_rows',pa.Table.from_pylist(node_rows))
    con.execute('COPY node_rows TO ? (HEADER, FORMAT CSV)',[str(output/'nodes.csv')])
    for table in ['edges','directed_edges']:
        con.execute(f'COPY (SELECT * FROM {table} ORDER BY cohort,1,2,3) TO ? (FORMAT PARQUET, COMPRESSION ZSTD)',[str(output/(table+'.parquet'))])
    for name,rows in [('daily.csv',daily),('components.csv',component_rows)]:
        import csv
        with (output/name).open('w',newline='') as stream:
            writer=csv.DictWriter(stream,fieldnames=list(rows[0]));writer.writeheader();writer.writerows(rows)
    con.execute('''COPY (SELECT day,count(*) nodes,count(*) FILTER(WHERE first_day=day) new_nodes
        FROM (SELECT *,min(day) OVER(PARTITION BY asn) first_day FROM node_daily WHERE cohort=? AND usable_asn(asn)) GROUP BY day ORDER BY day)
        TO ? (HEADER,FORMAT CSV)''',[MAIN,str(output/'node_growth.csv')])
    totals={key:sum(r[key] for r in daily if r['cohort']==MAIN) for key in
            ['path_observations','partially_mapped_paths','not_reached_paths','inferred_head_paths']}
    report={'month':args.month,'days':days,'source_package':str(package),'source_manifest_sha256':sha256(package/'manifest.json'),
        'source_tables_sha256_verified':2*len(days),'config':manifest['config'],
        'definitions':{'main':MAIN,
            'valid_asn':'Positive 32-bit known ASN, excluding AS_TRANS and fixed special-use/documentation/private/reserved ranges. This is not independent registration validation.',
            'unique_path':'Exactly one passing candidate per (session_id, connection_direction, route direction), counted before additional completeness filters.',
            'main_cohort':'Paths of eligible sessions with a unique passing candidate in their slot; no k restriction. Known segments of partial paths retained.',
            'strict_cohort':'Main-cohort paths additionally fully_mapped and reaches_endpoint; does not require bidirectional endpoint-AS agreement.',
            'edge':'Two consecutive usable and different ASNs in the ORIGINAL path. NULL/special ASNs are barriers, never removed before adjacency extraction.',
            'direction':'Undirected topology plus separate observed directed transitions. Traversal direction is not a commercial AS relationship.',
            'support':'Distinct path_id and session_id per edge per day, then summed across disjoint-day sessions; caches and repeated endpoints are not independent evidence.',
            'inferred_head':'Edge at sequence position 1 with head_asn_inferred is conservatively flagged; counts do not independently validate it.',
            'CSR':'asns maps node index to ASN; undirected binary CSR arrays indptr/indices/data/shape in adjacency_csr.npz.',
            'topology':'Monthly union of observations, not proof that links coexisted or were simultaneously usable.'},
        'graphs':graphs,'main_path_totals':totals,'eligible_ndt_endpoint_asns':metadata_count,
        'eligible_ndt_endpoint_asns_not_in_main_paths':metadata_only,
        'sources':SOURCES,'wall_seconds':round(time.monotonic()-start,2)}
    (output/'report.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n')
    g=graphs[MAIN]
    lines=[f'# {args.month} AS 观测图', '',
        f'覆盖 {len(days)} 天；主口径：有效 session 内、各方向槽位唯一通过关联检查的路径。无 k 限制。', '',
        f'**有效 AS 节点 {g["nodes"]:,}，观测无向连接 {g["undirected_edges"]:,}，有向转换 {g["directed_edges"]:,}。**', '',
        '## 口径与覆盖', '',
        '| 口径 | AS 节点 | 无向边 | 连通分量 | 最大分量节点 | 孤立点 |', '|---|---:|---:|---:|---:|---:|']
    for name,r in graphs.items():lines.append(f'| {name} | {r["nodes"]:,} | {r["undirected_edges"]:,} | {r["components"]} | {r["largest_component_nodes"]:,} | {r["isolated_nodes"]} |')
    lines += ['',f'主口径正 ASN（含特殊值）{g["positive_asn_count_including_special"]:,} 个；排除特殊编号 {g["excluded_asns"]}。'
        '有效数字筛选排除 AS_TRANS=23456、64496～131071、4200000000～4294967295 及非正/超 32 位编号。'
        '这不是对每个 ASN 的历史注册或映射真实性验证。[IANA 编号定义]('+SOURCES['asn_registry']+')。', '',
        f'有效 session 的 NDT 端点标签共 {metadata_count:,} 个有效 ASN，其中 {metadata_only:,} 个未出现在主图路径里；它们未被无依据地连入图。', '',
        '边只取原 AS 序列中的相邻已知编号；未知或特殊编号形成屏障，不跨缺口连边、不按同路径所有节点两两连边。'
        '主图保留不完整路径的已知片段，严格子集只用完整映射且到达终点的单条路径；与之前要求成对双向路径且端点 AS 一致的速度实验子集不同。', '',
        '## 建图可行性', '',
        f'- 平均度 {g["mean_degree"]:.3f}，最大度 {g["max_degree"]:,}，无向密度 {g["density"]:.6%}。',
        f'- 最大连通分量覆盖 {g["largest_component_fraction"]:.2%} 节点；图内可达的不同节点对比例 {g["reachable_unordered_pair_fraction"]:.2%}。',
        f'- 二值 CSR 原始数组约 {g["csr_binary_bytes"]/1024:.1f} KiB（不含 ASN 映射和属性）；float64 权重 CSR 约 {g["csr_float64_bytes"]/1024:.1f} KiB。',
        f'- 稠密 bool 矩阵约 {g["dense_bool_bytes"]/1024**2:.1f} MiB；float64 矩阵或全源距离结果约 {g["dense_float64_bytes"]/1024**2:.1f} MiB。',
        f'- 全连接 clique 需要 {g["clique_edges"]:,} 条边；观测图只保留实际出现的转换。当前规模单机建图容易，无需分布式图平台。',
        f'- {g["edges_with_one_session"]:,} 条边仅有一个 session 支持，{g["edges_with_one_day"]:,} 条边仅出现一天；'
        f'{g["edges_supported_only_by_inferred_head"]:,} 条边只有推断头 AS 转换支持。边表保留这些证据，不能等同于独立验证的物理邻接。', '',
        '## 算法建议', '',
        '**本任务首选：流式提取相邻边并去重 + CSR 存储 + 并查集连通分量。**'
        '并查集合并采用按大小合并和路径压缩，约 O((V+E)α(V))；建图内存 O(V+E)。'
        '本脚本 CSR 排序阶段为 O(E log E)，构建后遍历为 O(V+E)。', '',
        '| 后续任务 | 建议 | 原因/限制 |', '|---|---|---|',
        '| 连通性、最大连通分量 | 并查集；静态图也可 BFS/DFS | 保留孤立节点，近线性 |',
        '| 最少 AS 跳数 | CSR 上 BFS | 无权图 O(V+E)，无需 Dijkstra |',
        '| 有意义的非负边代价最短路 | 堆优化 Dijkstra，按需单源 | 可用 SciPy csgraph；无权时优先 BFS |',
        '| 需要全部源的带权距离 | 按源重复 Dijkstra；有负边且无负环时才考虑 Johnson | 输出仍有 O(V²) 空间，不因输入稀疏而消失 |',
        '| 仅压缩可视化骨架 | 最小生成森林可作展示 | 会丢真实替代路径，不作为完整观测图 |', '',
        'CSR 是存储格式，不是推断缺失边的算法。支持次数是观测频度，不是延迟或带宽；session 吞吐量不能直接当每条 AS 边的带宽。'
        '图中拼出的最短路也不保证被实际测到、同时存在或满足 BGP 策略。', '',
        '[SciPy CSR 文档]('+SOURCES['csr']+')；[稀疏图算法]('+SOURCES['graph_algorithms']+')；'
        '[Dijkstra 文档]('+SOURCES['dijkstra']+')。脚本本身无需安装 SciPy/NetworkX。', '',
        '## 产物与复现', '',
        '```bash\n.venv/bin/python -m graph.analyze_as_graph --month '+args.month+'\n```', '',
        '- `nodes.csv`：主图节点、连续索引、度、分量、支持 session/path 数和出现天数。',
        '- `edges.parquet`：三种口径的无向边及支持证据；`directed_edges.parquet`：原序列有向转换。',
        '- `adjacency_csr.npz`：主图的 ASN 映射与二值 CSR 数组；`components.csv`：分量大小。',
        '- `daily.csv`、`node_growth.csv`：每日覆盖与新出现节点。',
        '- `report.json`：精确计数、来源校验、定义和内存估算。', '',
        '```python\nimport numpy as np\nz = np.load("'+str(output.relative_to(ROOT)/'adjacency_csr.npz')+'")\n'
        '# 安装 SciPy 后可直接构建；统计脚本不依赖它。\nfrom scipy.sparse import csr_array\n'
        'G = csr_array((z["data"], z["indices"], z["indptr"]), shape=tuple(z["shape"]))\n```', '',
        '沿用数据包 RevTr −4h 假设、同日映射和代理服务器头 AS 补全。所有通过筛选的已知路径转换均入图，'
        '但无法声称捕获了本月未观测的真实连接；数据质量与观测覆盖的限制不能靠稀疏图算法补齐。', '']
    (output/'report.md').write_text('\n'.join(lines))
    con.close()
    print(json.dumps({'output':str(output),'graphs':graphs,'wall_seconds':report['wall_seconds']},indent=2),flush=True)


if __name__=='__main__':main()
