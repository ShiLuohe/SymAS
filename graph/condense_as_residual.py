"""Save the largest residual weak component's SCC condensation as an intermediate DAG.

.venv/bin/python -m graph.condense_as_residual --month 2026-09
No extra residual-magnitude filter; output stays under data/, outside research results.
"""
import argparse
from collections import Counter,defaultdict
import heapq
import json
import math
from pathlib import Path
import sqlite3

import pyarrow as pa
import pyarrow.parquet as pq
from graph.analyze_as_graph import sha256

ROOT=Path(__file__).resolve().parents[1]
EDGE_SCHEMA=pa.schema([('src_dag_node',pa.int64()),('dst_dag_node',pa.int64()),
    ('weight_sum_mbps',pa.float64()),('original_edge_count',pa.int64()),
    ('weight_mean_mbps',pa.float64()),('weight_max_mbps',pa.float64())])


def condense(nodes,edges):
    if not nodes:raise ValueError('No nodes')
    counts=Counter(r['weak_component'] for r in nodes)
    largest=min(counts,key=lambda key:(-counts[key],key))
    chosen={r['asn']:r for r in nodes if r['weak_component']==largest}
    groups=defaultdict(list)
    for r in chosen.values():groups[r['strong_component']].append(r['asn'])
    original_sccs=sorted(groups);mapping={old:i for i,old in enumerate(original_sccs)}
    membership=[{'asn':a,'dag_node_id':mapping[r['strong_component']],
                 'source_scc_id':r['strong_component']} for a,r in sorted(chosen.items())]
    asn_to_dag={r['asn']:r['dag_node_id'] for r in membership}
    cross=defaultdict(list);internal=defaultdict(list);original=[]
    for e in edges:
        a,b=e['src_asn'],e['dst_asn']
        if (a in chosen)!=(b in chosen):raise ValueError('Invalid weak-component labels')
        if a not in chosen:continue
        u,v=asn_to_dag[a],asn_to_dag[b]
        original.append({**e,'src_dag_node':u,'dst_dag_node':v,'is_internal':u==v})
        if u==v:internal[u].append(e['weight_mbps'])
        else:cross[u,v].append(e['weight_mbps'])
    dag_edges=[{'src_dag_node':u,'dst_dag_node':v,'weight_sum_mbps':math.fsum(values),
        'original_edge_count':len(values),'weight_mean_mbps':math.fsum(values)/len(values),
        'weight_max_mbps':max(values)} for (u,v),values in sorted(cross.items())]
    n=len(groups);out=[[] for _ in range(n)];incoming=[[] for _ in range(n)]
    ow=[[] for _ in range(n)];iw=[[] for _ in range(n)]
    for e in dag_edges:
        u,v=e['src_dag_node'],e['dst_dag_node']
        out[u].append(v);incoming[v].append(u);ow[u].append(e['weight_sum_mbps']);iw[v].append(e['weight_sum_mbps'])
    remaining=[len(row) for row in incoming];heap=[i for i,d in enumerate(remaining) if d==0]
    heapq.heapify(heap);order=[];depth=[0]*n
    while heap:
        u=heapq.heappop(heap);order.append(u)
        for v in out[u]:
            depth[v]=max(depth[v],depth[u]+1);remaining[v]-=1
            if remaining[v]==0:heapq.heappush(heap,v)
    if len(order)!=n:raise ValueError('Condensed graph has a cycle: SCC labels invalid')
    topo_index={u:i for i,u in enumerate(order)};to_sink=[0]*n
    for u in reversed(order):to_sink[u]=max((to_sink[v]+1 for v in out[u]),default=0)
    dag_nodes=[]
    for old in original_sccs:
        u=mapping[old];members=sorted(groups[old])
        dag_nodes.append({'dag_node_id':u,'source_scc_id':old,'members':members,'member_count':len(members),
            'in_degree':len(incoming[u]),'out_degree':len(out[u]),'is_source':not incoming[u],'is_sink':not out[u],
            'topological_index':topo_index[u],'longest_source_distance':depth[u],'longest_sink_distance':to_sink[u],
            'internal_edge_count':len(internal[u]),'internal_weight_mbps':math.fsum(internal[u]),
            'out_weight_sum_mbps':math.fsum(ow[u]),'in_weight_sum_mbps':math.fsum(iw[u]),
            'net_out_mbps':math.fsum(ow[u])-math.fsum(iw[u])})
    internal_count=sum(len(v) for v in internal.values())
    assert internal_count+sum(e['original_edge_count'] for e in dag_edges)==len(original)
    summary={'source_weak_component':largest,'original_as_nodes':len(chosen),'original_edges':len(original),
        'dag_nodes':n,'dag_edges':len(dag_edges),'internal_edges_removed':internal_count,
        'cross_edges_before_merging':len(original)-internal_count,
        'parallel_cross_edges_merged':len(original)-internal_count-len(dag_edges),
        'source_nodes':sum(not row for row in incoming),'sink_nodes':sum(not row for row in out),
        'intermediate_nodes':sum(bool(incoming[i]) and bool(out[i]) for i in range(n)),
        'longest_path_edges':max(depth,default=0),'topological_layers':dict(sorted(Counter(depth).items())),
        'is_dag':True,'nontrivial_components':[r for r in dag_nodes if r['member_count']>1]}
    return {'nodes':dag_nodes,'edges':dag_edges,'membership':membership,'original_edges':original,'summary':summary}


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--month',default='2026-09')
    parser.add_argument('--source',type=Path)
    args=parser.parse_args()
    source=(args.source or ROOT/'data/graphs'/f'{args.month}-residual-top25').resolve(strict=True)
    manifest=json.loads((source/'manifest.json').read_text())
    for name in ['nodes.parquet','edges.parquet']:
        if sha256(source/name)!=manifest['files'][name]['sha256']:raise ValueError('Source checksum mismatch: '+name)
    result=condense(pq.ParquetFile(source/'nodes.parquet').read().to_pylist(),
                    pq.ParquetFile(source/'edges.parquet').read().to_pylist())
    output=source/'largest_wcc_condensation';output.mkdir(parents=True,exist_ok=True)
    for table in ['nodes','edges','membership','original_edges']:
        schema=EDGE_SCHEMA if table=='edges' else None
        data=pa.Table.from_pylist(result[table],schema=schema)
        tmp=output/(table+'.parquet.tmp');pq.write_table(data,tmp,compression='zstd');tmp.replace(output/(table+'.parquet'))
    temp=output/'graph.sqlite.tmp'
    if temp.exists():temp.unlink()
    db=sqlite3.connect(temp)
    for table in ['nodes','edges','membership','original_edges']:
        data=result[table]
        if not data:
            keys=EDGE_SCHEMA.names;types={k:('REAL' if 'mbps' in k else 'INTEGER') for k in keys}
        else:
            keys=list(data[0]);types={k:('TEXT' if isinstance(data[0][k],(str,list)) else
                'INTEGER' if isinstance(data[0][k],(int,bool)) else 'REAL') for k in keys}
        db.execute('CREATE TABLE '+table+' ('+','.join('"'+k+'" '+types[k] for k in keys)+')')
        db.executemany('INSERT INTO '+table+' VALUES('+','.join('?' for _ in keys)+')',
            [tuple(json.dumps(r[k]) if isinstance(r[k],list) else r[k] for k in keys) for r in data])
    db.execute('CREATE UNIQUE INDEX dag_node ON nodes(dag_node_id)')
    db.execute('CREATE UNIQUE INDEX dag_edge ON edges(src_dag_node,dst_dag_node)')
    db.execute('CREATE UNIQUE INDEX as_membership ON membership(asn)')
    provenance={'schema_version':'residual-scc-condensation-v1','status':'intermediate',
        'source':str(source),'source_manifest_sha256':sha256(source/'manifest.json'),
        'summary':result['summary'],'edge_rule':'Merge parallel cross-SCC arcs by sum of original residual weights; keep count, mean and max.',
        'nodes':'Contiguous DAG node IDs; source SCC IDs and all member ASNs retained. SQLite members column is JSON text.',
        'original_edges':'All edges of largest weak component, annotated with DAG endpoints and is_internal; preserves dropped internal edges.',
        'layers':'longest_source_distance is the longest source-to-node path in edges; layer order is not physical network distance.',
        'scope':'Original positive residual graph of bidirectionally count>=26 pairs; no extra 0.05 gap filter. Intermediate only, not a project result.'}
    db.execute('CREATE TABLE metadata(key TEXT PRIMARY KEY,value TEXT)')
    db.execute('INSERT INTO metadata VALUES(?,?)',['provenance',json.dumps(provenance,ensure_ascii=False)])
    db.commit()
    if db.execute('PRAGMA integrity_check').fetchone()[0]!='ok':raise ValueError('SQLite integrity failed')
    db.close();temp.replace(output/'graph.sqlite')
    provenance['files']={name:{'bytes':(output/name).stat().st_size,'sha256':sha256(output/name)} for name in
        ['nodes.parquet','edges.parquet','membership.parquet','original_edges.parquet','graph.sqlite']}
    (output/'manifest.json').write_text(json.dumps(provenance,ensure_ascii=False,indent=2)+'\n')
    (output/'README.md').write_text('''# 最大弱连通块的强连通分量缩点 DAG（中间结果）

输入为原始 count 双向达标残量图，未额外应用归一化偏差≥0.05的筛选。

- graph.sqlite：nodes、edges、membership、original_edges 和 metadata 表。
- nodes.parquet：每个缩点的成员 AS、原 SCC ID、出入度、拓扑顺序、最长源距离/汇距离及内部边信息。
- edges.parquet：同方向跨 SCC 边合并；weight_sum_mbps 为原始残量权重之和，另存原边数、均值和最大值。
- membership.parquet：原 ASN → 连续 dag_node_id 和原 source_scc_id。
- original_edges.parquet：保留最大弱连通块的全部原始边，附缩点两端 ID 和 is_internal；内部边未丢失。
- manifest.json：统计、来源哈希与文件校验和。此目录仅作中间数据，不进入成果报告。

SCC 缩点后的边权是残量差值的聚合，不是重估的 RMS、容量或实际流量。
成员表与原边明细允许恢复原图；拓扑层级不表示真实网络距离。

复现：`.venv/bin/python -m graph.condense_as_residual --month 2026-09`
''')
    print(json.dumps({'output':str(output),**result['summary']},ensure_ascii=False,indent=2))


if __name__=='__main__':main()
