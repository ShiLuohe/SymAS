"""Cancel opposite RMS edge weights on the bidirectionally high-count AS subgraph.

MPLCONFIGDIR=/tmp/symas-mpl .venv/bin/python -m graph.build_as_residual_graph --month 2026-09
"""
import argparse
from collections import deque
from datetime import date
import calendar
import csv
import json
import math
from pathlib import Path
import sqlite3

import pyarrow as pa
import pyarrow.parquet as pq

from graph.analyze_as_graph import sha256
from graph.analyze_as_edge_bias import select_pairs

ROOT=Path(__file__).resolve().parents[1]
HODGE_SOURCE='https://arxiv.org/abs/0811.1067'


def make_residual(pairs):
    nodes=set();edges=[];equal=0;seen=set()
    for p in pairs:
        a,b=int(p['asn_a']),int(p['asn_b'])
        if a>=b or (a,b) in seen:raise ValueError('Require unique unordered pairs with a<b')
        seen.add((a,b));nodes.update([a,b])
        x,y=float(p['rms_ab_mbps']),float(p['rms_ba_mbps'])
        if not all(math.isfinite(v) and v>0 for v in [x,y]):raise ValueError('Invalid RMS weight')
        if x==y:equal+=1;continue
        src,dst=(a,b) if x>y else (b,a)
        edges.append({'src_asn':src,'dst_asn':dst,'weight_mbps':abs(x-y),
            'larger_rms_mbps':max(x,y),'smaller_rms_mbps':min(x,y),
            'normalized_gap':abs(x-y)/(x+y),
            'count_retained_direction':int(p['count_ab'] if x>y else p['count_ba']),
            'count_removed_direction':int(p['count_ba'] if x>y else p['count_ab'])})
    return sorted(nodes),sorted(edges,key=lambda r:(r['src_asn'],r['dst_asn'])),{
        'input_pairs':len(pairs),'equal_speed_pairs_removed':equal,
        'positive_residual_edges':len(edges),
        'positive_but_le_1e_9_mbps':sum(0<r['weight_mbps']<=1e-9 for r in edges)}


def analyze_graph(nodes,edges):
    """Iterative Kosaraju SCC, BFS weak components and condensation-DAG root tests."""
    nodes=sorted(set(nodes));index={a:i for i,a in enumerate(nodes)};n=len(nodes)
    out=[[] for _ in nodes];rev=[[] for _ in nodes]
    outgoing=[[] for _ in nodes];incoming=[[] for _ in nodes]
    for e in edges:
        a,b=index[e['src_asn']],index[e['dst_asn']]
        if a==b or e['weight_mbps']<=0:raise ValueError('Require positive non-self residual edges')
        out[a].append(b);rev[b].append(a)
        outgoing[a].append(e['weight_mbps']);incoming[b].append(e['weight_mbps'])
    for adj in [out,rev]:
        for row in adj:row.sort()
    # First DFS pass: finishing order, without recursion-depth dependence.
    visited=set();order=[]
    for start in range(n):
        if start in visited:continue
        visited.add(start);stack=[(start,0)]
        while stack:
            u,i=stack[-1]
            if i==len(out[u]):order.append(u);stack.pop();continue
            v=out[u][i];stack[-1]=(u,i+1)
            if v not in visited:visited.add(v);stack.append((v,0))
    visited=set();sccs=[]
    for start in reversed(order):
        if start in visited:continue
        group=[];stack=[start];visited.add(start)
        while stack:
            u=stack.pop();group.append(u)
            for v in rev[u]:
                if v not in visited:visited.add(v);stack.append(v)
        sccs.append(sorted(group))
    sccs.sort(key=lambda g:(-len(g),nodes[g[0]]))
    sid=[0]*n
    for label,group in enumerate(sccs):
        for i in group:sid[i]=label
    weak=[];visited=set()
    for start in range(n):
        if start in visited:continue
        group=[];queue=deque([start]);visited.add(start)
        while queue:
            u=queue.popleft();group.append(u)
            for v in out[u]+rev[u]:
                if v not in visited:visited.add(v);queue.append(v)
        weak.append(sorted(group))
    weak.sort(key=lambda g:(-len(g),nodes[g[0]]))
    wid=[0]*n
    for label,group in enumerate(weak):
        for i in group:wid[i]=label
    condensation=sorted({(sid[index[e['src_asn']]],sid[index[e['dst_asn']]]) for e in edges
                         if sid[index[e['src_asn']]]!=sid[index[e['dst_asn']]]})
    indeg=[0]*len(sccs);outdeg=[0]*len(sccs)
    for a,b in condensation:outdeg[a]+=1;indeg[b]+=1
    weak_rows=[]
    for label,group in enumerate(weak):
        components={sid[i] for i in group}
        sources=sorted(c for c in components if indeg[c]==0)
        sinks=sorted(c for c in components if outdeg[c]==0)
        roots=[nodes[i] for i in sccs[sources[0]]] if len(sources)==1 else []
        ends=[nodes[i] for i in sccs[sinks[0]]] if len(sinks)==1 else []
        weak_rows.append({'component':label,'nodes':len(group),
            'edges':sum(len(out[i]) for i in group),'source_scc_count':len(sources),
            'sink_scc_count':len(sinks),'reaching_roots':sorted(roots),'reachable_sinks':sorted(ends)})
    roots=weak_rows[0]['reaching_roots'] if len(weak)==1 else []
    ends=weak_rows[0]['reachable_sinks'] if len(weak)==1 else []
    node_rows=[]
    for i,a in enumerate(nodes):
        ow,iw=math.fsum(outgoing[i]),math.fsum(incoming[i]);degree=len(out[i])+len(rev[i])
        node_rows.append({'asn':a,'out_weight_mbps':ow,'in_weight_mbps':iw,'net_out_mbps':ow-iw,
            'out_degree':len(out[i]),'in_degree':len(rev[i]),'incident_degree':degree,
            'net_per_incident_edge_mbps':(ow-iw)/degree if degree else 0.,
            'net_fraction_of_incident_weight':(ow-iw)/(ow+iw) if ow+iw else 0.,
            'weak_component':wid[i],'strong_component':sid[i],
            'in_cyclic_scc':len(sccs[sid[i]])>1,'global_reaching_root':a in roots})
    ranked=sorted(node_rows,key=lambda r:(-r['net_out_mbps'],r['asn']))
    # Prefer a readable directed triangle witness, otherwise use DFS back edges.
    cycle=[];sets=[set(row) for row in out]
    for u in range(n):
        for v in out[u]:
            for w in out[v]:
                if u in sets[w]:cycle=[nodes[u],nodes[v],nodes[w],nodes[u]];break
            if cycle:break
        if cycle:break
    if not cycle:
        colors=[0]*n;parent=[-1]*n
        for start in range(n):
            if colors[start]:continue
            colors[start]=1;stack=[(start,0)]
            while stack and not cycle:
                u,i=stack[-1]
                if i==len(out[u]):colors[u]=2;stack.pop();continue
                v=out[u][i];stack[-1]=(u,i+1)
                if colors[v]==0:colors[v]=1;parent[v]=u;stack.append((v,0))
                elif colors[v]==1:
                    chain=[u]
                    while chain[-1]!=v:chain.append(parent[chain[-1]])
                    cycle=[nodes[i] for i in reversed(chain)]+[nodes[v]]
            if cycle:break
    cyclic={i for i,g in enumerate(sccs) if len(g)>1}
    cyclic_edges=[e for e in edges if sid[index[e['src_asn']]]==sid[index[e['dst_asn']]] and sid[index[e['src_asn']]] in cyclic]
    scc_rows=[{'component':label,'nodes':len(group),'members':[nodes[i] for i in group],
        'condensation_in_degree':indeg[label],'condensation_out_degree':outdeg[label],
        'cyclic':label in cyclic} for label,group in enumerate(sccs)]
    total=math.fsum(e['weight_mbps'] for e in edges)
    result={'nodes':n,'edges':len(edges),'weak_components':len(weak),
        'largest_weak_component_nodes':len(weak[0]) if weak else 0,
        'strong_components':len(sccs),'largest_strong_component_nodes':len(sccs[0]) if sccs else 0,
        'isolated_nodes':sum(not out[i] and not rev[i] for i in range(n)),
        'zero_indegree_nodes':[nodes[i] for i in range(n) if not rev[i]],
        'zero_outdegree_nodes':[nodes[i] for i in range(n) if not out[i]],
        'global_reaching_roots':roots,'global_reachable_sinks':ends,
        'largest_weak_component_reaching_roots':weak_rows[0]['reaching_roots'] if weak else [],
        'source_scc_count':sum(d==0 for d in indeg),'sink_scc_count':sum(d==0 for d in outdeg),
        'has_directed_cycle':bool(cyclic),'cyclic_sccs':len(cyclic),
        'nodes_in_cyclic_sccs':sum(len(sccs[i]) for i in cyclic),
        'edges_in_cyclic_sccs':len(cyclic_edges),
        'weight_fraction_inside_cyclic_sccs':math.fsum(e['weight_mbps'] for e in cyclic_edges)/total if total else 0.,
        'example_directed_cycle':cycle,'undirected_cycle_rank':len(edges)-n+len(weak),
        'total_residual_weight_mbps':total,'net_sum_mbps':math.fsum(r['net_out_mbps'] for r in node_rows),
        'most_generous':ranked[0] if ranked else None,'most_stingy':min(node_rows,key=lambda r:(r['net_out_mbps'],r['asn'])) if node_rows else None}
    if abs(result['net_sum_mbps'])>1e-9*max(1,total):raise ValueError('Divergence does not sum to zero')
    if bool(cycle)!=bool(cyclic):raise ValueError('Cycle witness and SCC result disagree')
    return result,node_rows,weak_rows,scc_rows


def write_csv(path,rows):
    if not rows:return
    with path.open('w',newline='') as stream:
        writer=csv.DictWriter(stream,fieldnames=list(rows[0]));writer.writeheader();writer.writerows(rows)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--month',default='2026-09')
    parser.add_argument('--top-fraction',type=float,default=.25)
    args=parser.parse_args()
    first=date.fromisoformat(args.month+'-01')
    expected=[first.replace(day=i).isoformat() for i in range(1,calendar.monthrange(first.year,first.month)[1]+1)]
    source=ROOT/'data/graphs'/f'{args.month}-rms'
    manifest=json.loads((source/'manifest.json').read_text())
    if [r['day'] for r in manifest['batches']]!=expected:raise ValueError('Expected exact month coverage')
    if sha256(source/'edges.parquet')!=manifest['files']['edges.parquet']['sha256']:raise ValueError('Source checksum mismatch')
    raw=pq.ParquetFile(source/'edges.parquet').read().to_pylist()
    for r in raw:
        value=math.sqrt(r['sum_sq']/r['sample_count'])
        if not math.isclose(value,r['weight_mbps'],rel_tol=1e-12):raise ValueError('RMS mismatch')
        r['weight_mbps']=value
    candidates,selection=select_pairs(raw,args.top_fraction)
    pairs=[r for r in candidates if r['both_high_count']]
    if not pairs:raise ValueError('No bidirectionally qualifying pairs')
    nodes,edges,cancellation=make_residual(pairs)
    structure,node_rows,weak,sccs=analyze_graph(nodes,edges)
    sensitivity=[]
    for name,subset in [('all_positive_residuals',edges),('residual_gt_1_mbps',[e for e in edges if e['weight_mbps']>1]),
                        ('normalized_gap_ge_0.05',[e for e in edges if e['normalized_gap']>=.05])]:
        stats,*_=analyze_graph(nodes,subset)
        sensitivity.append({'scenario':name,**{key:stats[key] for key in ['nodes','edges','weak_components',
            'largest_weak_component_nodes','strong_components','largest_strong_component_nodes','cyclic_sccs']},
            'global_reaching_root_count':len(stats['global_reaching_roots']),
            'max_net_asn':stats['most_generous']['asn'],'min_net_asn':stats['most_stingy']['asn']})
    tag=f'top{args.top_fraction*100:g}'
    folder=ROOT/'data/graphs'/f'{args.month}-residual-{tag}'
    output=ROOT/'results'/f'as_residual_{args.month}_{tag}'
    folder.mkdir(parents=True,exist_ok=True);output.mkdir(parents=True,exist_ok=True)
    for filename,rows in [('nodes.parquet',node_rows),('edges.parquet',edges)]:
        tmp=folder/(filename+'.tmp');pq.write_table(pa.Table.from_pylist(rows),tmp,compression='zstd');tmp.replace(folder/filename)
    tempdb=folder/'graph.sqlite.tmp'
    if tempdb.exists():tempdb.unlink()
    db=sqlite3.connect(tempdb)
    for name,rows in [('nodes',node_rows),('edges',edges)]:
        keys=list(rows[0]);types={k:'INTEGER' if isinstance(rows[0][k],(int,bool)) else 'REAL' for k in keys}
        definitions=','.join('"'+k+'" '+types[k] for k in keys)
        db.execute(f'CREATE TABLE {name} ({definitions})')
        db.executemany(f'INSERT INTO {name} VALUES('+','.join('?' for _ in keys)+')',[tuple(r[k] for k in keys) for r in rows])
    db.execute('CREATE UNIQUE INDEX node_asn ON nodes(asn)')
    db.execute('CREATE UNIQUE INDEX edge_pair ON edges(src_asn,dst_asn)')
    db.execute('CREATE INDEX incoming_edges ON edges(dst_asn,src_asn)')
    db.execute('CREATE TABLE metadata(key TEXT PRIMARY KEY,value TEXT NOT NULL)')
    definitions={'transform':'r(u,v)=max(w(u,v)-w(v,u),0); only input pairs where BOTH counts meet cutoff',
        'score':'sum outgoing residual weights minus sum incoming residual weights',
        'root':'global_reaching_roots = vertices reaching all nodes; zero indegree is reported separately',
        'equal_weights':'Exact float equality cancels both arcs; all selected-pair nodes retained, including isolates.',
        'cycles':'Directed cycle presence from SCC size>1 and a verified cycle witness; no self-loops.',
        'terminology':'Positive part of an antisymmetric RMS difference. Not a max-flow residual network with a feasible flow.',
        'units':'Mbps differences of pooled end-to-end RMS speeds, not conserved physical traffic flow.'}
    source_info={'path':str(source),'manifest_sha256':sha256(source/'manifest.json'),
                 'edges_sha256':manifest['files']['edges.parquet']['sha256']}
    meta={'source':source_info,'selection':selection,'cancellation':cancellation,'definitions':definitions}
    db.executemany('INSERT INTO metadata VALUES(?,?)',[(k,json.dumps(v,ensure_ascii=False)) for k,v in meta.items()]);db.commit()
    if db.execute('PRAGMA integrity_check').fetchone()[0]!='ok':raise ValueError('SQLite integrity check failed')
    db.close();tempdb.replace(folder/'graph.sqlite')
    ranked=sorted(node_rows,key=lambda r:(-r['net_out_mbps'],r['asn']))
    write_csv(output/'node_rankings.csv',ranked)
    write_csv(output/'sensitivity.csv',sensitivity)
    write_csv(output/'weak_components.csv',[{**r,'reaching_roots':json.dumps(r['reaching_roots']),
        'reachable_sinks':json.dumps(r['reachable_sinks'])} for r in weak])
    write_csv(output/'strong_components.csv',[{**r,'members':json.dumps(r['members'])} for r in sccs])
    cycle=structure['example_directed_cycle'];lookup={(r['src_asn'],r['dst_asn']):r for r in edges}
    if cycle:write_csv(output/'example_cycle.csv',[lookup[a,b] for a,b in zip(cycle,cycle[1:])])
    report={'month':args.month,**meta,'structure':structure,'sensitivity':sensitivity,
        'graph_folder':str(folder),'files':{name:{'bytes':(folder/name).stat().st_size,'sha256':sha256(folder/name)}
            for name in ['nodes.parquet','edges.parquet','graph.sqlite']},'hodge_reference':HODGE_SOURCE}
    (folder/'manifest.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n')
    (output/'report.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n')
    maximum,minimum=structure['most_generous'],structure['most_stingy']
    lines=[f'# {args.month}：双向高 count 子图的残量网络', '',
        f'只使用双向 sample_count 均 ≥{selection["count_cutoff"]} 的 {len(pairs):,} 对 AS。'
        '门槛来自原图有向边 count 前 25%（包含并列值）；不纳入单向观测。', '',
        '## 变换与排名', '',
        '`r(u,v)=max(w(u,v)−w(v,u),0)`；较小方向删除，较大方向保留差值；两者相等时两边都删去。'
        '不设置舍入容差，另报告极小残量与阈值敏感性。全部入选 AS 节点保留。', '',
        f'原始 {len(pairs):,} 对 AS → {len(nodes):,} 个节点、{len(edges):,} 条正残量边；'
        f'{cancellation["equal_speed_pairs_removed"]} 对完全相等，双方删除；'
        f'{cancellation["positive_but_le_1e_9_mbps"]} 条正残量 ≤1e−9 Mbps。', '',
        '节点分数 `b(v)=Σ出边残量−Σ入边残量`；按原始总和排名，不按度归一化。', '',
        f'- **最“慷慨”：AS{maximum["asn"]}，净出权重 {maximum["net_out_mbps"]:,.3f}。**',
        f'- **最“吝啬”：AS{minimum["asn"]}，净出权重 {minimum["net_out_mbps"]:,.3f}。**', '',
        '| 排名端点 | ASN | 出权重和 | 入权重和 | 净出权重 | 出度 | 入度 |', '|---|---:|---:|---:|---:|---:|---:|']
    for label,row in [('最大',maximum),('最小',minimum)]:
        lines.append(f'| {label} | {row["asn"]} | {row["out_weight_mbps"]:.3f} | {row["in_weight_mbps"]:.3f} | {row["net_out_mbps"]:.3f} | {row["out_degree"]} | {row["in_degree"]} |')
    lines += ['',f'全图净出权重总和为 {structure["net_sum_mbps"]:.3g}（浮点误差范围内为 0）。'
        '高连接度节点有更多差值相加的机会，因此 CSV 同时保留每条关联边平均净值和归一化净值，但未改变用户指定排名。', '',
        '## 连通性、根与环', '',
        f'- 弱连通块：**{structure["weak_components"]}**；最大块 {structure["largest_weak_component_nodes"]} 个节点；孤立点 {structure["isolated_nodes"]}。',
        f'- 强连通块：**{structure["strong_components"]}**；最大块 {structure["largest_strong_component_nodes"]} 个节点。',
        f'- 入度为零的节点：{len(structure["zero_indegree_nodes"])} 个；出度为零的节点：{len(structure["zero_outdegree_nodes"])} 个，包含孤立点。',
        f'- 能到达全图所有节点的根节点：{structure["global_reaching_roots"]}；'
        f'最大弱连通块内能到达该块所有节点的根：{structure["largest_weak_component_reaching_roots"]}。',
        f'- 全图源强连通分量 {structure["source_scc_count"]} 个，汇强连通分量 {structure["sink_scc_count"]} 个。'
        '只有一个源强连通分量时，该分量所有节点均能到达全图；不要求节点自身入度为零。',
        f'- 有向环：**{"有" if structure["has_directed_cycle"] else "无"}**；'
        f'{structure["cyclic_sccs"]} 个含环强连通块，涉及 {structure["nodes_in_cyclic_sccs"]} 个节点和 {structure["edges_in_cyclic_sccs"]} 条块内边。',
        f'- 忽略方向后的独立环数（E−V+C）：{structure["undirected_cycle_rank"]}，这与有向环数不同。']
    if cycle:
        lines += ['', '一个实测权重产生的有向环：`'+' → '.join('AS'+str(a) for a in cycle)+'`。', '',
                  '| 残量边 | 差值（Mbps） |', '|---|---:|']
        lines += [f'| AS{a} → AS{b} | {lookup[a,b]["weight_mbps"]:.6f} |' for a,b in zip(cycle,cycle[1:])]
    lines += ['', '## 弱优势边的敏感性', '',
        '| 规则 | 边数 | 弱连通块 | 最大强连通块节点 | 含环强连通块 | 最大净出 ASN | 最小净出 ASN |',
        '|---|---:|---:|---:|---:|---:|---:|']
    for row in sensitivity:
        lines.append(f'| {row["scenario"]} | {row["edges"]} | {row["weak_components"]} | {row["largest_strong_component_nodes"]} | {row["cyclic_sccs"]} | {row["max_net_asn"]} | {row["min_net_asn"]} |')
    lines += ['', '## 为什么值得探索', '',
        '这个构造把双向汇总差异转换成有向的成对优势关系，可以问：差异是否形成全局层级，还是存在无法用单一排名表示的循环？'
        '节点净出权重是边差值的离散散度；一个等量沿环循环的分量不会改变任何节点的净值，所以排名和环提供不同的信息。', '',
        '若进一步分解反对称差值，可用图上的势函数拟合与 Hodge 分解，区分可由全局节点分数解释的部分和循环部分。'
        '本次只做结构分析，尚未计算该分解或声称循环显著。'
        '[Jiang 等：Statistical ranking and combinatorial Hodge theory]('+HODGE_SOURCE+')。', '',
        '这里的“残量”是双向 RMS 差的正部，不是给定容量和可行流后的最大流残量网络。'
        '净值的代数和为零是建图恒等式，不代表真实流量守恒。慷慨/吝啬仅是排名昵称，不能解释为运营商提供或索取带宽。', '',
        '边权源于端到端测速的归集，且双向样本未匹配；下载/上传样本混合、接入网络、服务器、缓存、ASN 映射及 −4h 假设仍可能影响方向。'
        'RMS 大小排序和环也需要在独立日期、不同样本构成下复核，不能由本图直接得到因果或物理路由结论。', '',
        '## 保存与复现', '',f'新图：`{folder.relative_to(ROOT)}/graph.sqlite`，以及 `nodes.parquet`、`edges.parquet`、`manifest.json`；原 RMS 图未改动。', '',
        '`node_rankings.csv`：全部节点按净出权重降序；`weak_components.csv`、`strong_components.csv`：连通块；'
        '`example_cycle.csv`：有向环及边权；`sensitivity.csv`：阈值复核。', '',
        f'```bash\nMPLCONFIGDIR=/tmp/symas-mpl .venv/bin/python -m graph.build_as_residual_graph --month {args.month}\n```', '']
    (output/'report.md').write_text('\n'.join(lines))
    print(json.dumps({'output':str(output),'graph':str(folder),'cancellation':cancellation,
        'nodes':structure['nodes'],'edges':structure['edges'],'weak_components':structure['weak_components'],
        'strong_components':structure['strong_components'],'cyclic_sccs':structure['cyclic_sccs'],
        'roots':structure['global_reaching_roots'],'most_generous':maximum,'most_stingy':minimum,
        'example_directed_cycle':cycle},indent=2))


if __name__=='__main__':main()
