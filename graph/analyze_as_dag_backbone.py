"""Intermediate backbone candidates: source/sink trimming and source-to-sink path counts.

.venv/bin/python -m graph.analyze_as_dag_backbone --month 2026-09
All paths here are graph-combinatorial paths, not observed measurement trajectories.
"""
import argparse
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from graph.analyze_as_graph import sha256

ROOT=Path(__file__).resolve().parents[1]


def path_scores(nodes,edges):
    order=[n['dag_node_id'] for n in sorted(nodes,key=lambda n:n['topological_index'])]
    pos={u:i for i,u in enumerate(order)}
    out={u:[] for u in order};rev={u:[] for u in order}
    for e in edges:
        u,v=e['src_dag_node'],e['dst_dag_node']
        if pos[u]>=pos[v]:raise ValueError('Invalid topological order')
        out[u].append(v);rev[v].append(u)
    if len({(e['src_dag_node'],e['dst_dag_node']) for e in edges})!=len(edges):
        raise ValueError('Duplicate DAG edges')
    prefix={};suffix={}
    for u in order:prefix[u]=sum(prefix[v] for v in rev[u]) if rev[u] else 1
    for u in reversed(order):suffix[u]=sum(suffix[v] for v in out[u]) if out[u] else 1
    total=sum(prefix[u] for u in order if not out[u])
    assert total==sum(suffix[u] for u in order if not rev[u])
    node_scores=[{**n,'paths_from_sources':prefix[n['dag_node_id']],
        'paths_to_sinks':suffix[n['dag_node_id']],
        'paths_through':prefix[n['dag_node_id']]*suffix[n['dag_node_id']],
        'path_fraction':prefix[n['dag_node_id']]*suffix[n['dag_node_id']]/total}
        for n in nodes]
    edge_scores=[{**e,'paths_through':prefix[e['src_dag_node']]*suffix[e['dst_dag_node']],
        'path_fraction':prefix[e['src_dag_node']]*suffix[e['dst_dag_node']]/total} for e in edges]
    # One global maximum sum-SPC source-to-sink route. Ties break by lower DAG ID.
    best={};prev={}
    for u in order:
        if not rev[u]:best[u]=0;prev[u]=None
        else:
            v=max(rev[u],key=lambda v:(best[v]+prefix[v]*suffix[u],-v))
            best[u]=best[v]+prefix[v]*suffix[u];prev[u]=v
    last=max((u for u in order if not out[u]),key=lambda u:(best[u],-u))
    score=best[last];chain=[]
    while last is not None:chain.append(last);last=prev[last]
    chain.reverse()
    return {'total_paths':total,'node_scores':node_scores,'edge_scores':edge_scores,
            'main_path':chain,'main_path_score':score}


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--month',default='2026-09')
    args=parser.parse_args()
    source=ROOT/'data/graphs'/f'{args.month}-residual-top25'/'largest_wcc_condensation'
    manifest=json.loads((source/'manifest.json').read_text())
    for name in ['nodes.parquet','edges.parquet']:
        if sha256(source/name)!=manifest['files'][name]['sha256']:raise ValueError('Source mismatch')
    nodes=pq.ParquetFile(source/'nodes.parquet').read().to_pylist()
    edges=pq.ParquetFile(source/'edges.parquet').read().to_pylist()
    result=path_scores(nodes,edges);out=source/'backbone_candidates';out.mkdir(parents=True,exist_ok=True)
    mid={n['dag_node_id'] for n in nodes if n['in_degree']>0 and n['out_degree']>0}
    transit_edges=[e for e in edges if e['src_dag_node'] in mid and e['dst_dag_node'] in mid]
    candidate_edges=[e for e in result['edge_scores'] if e['path_fraction']>=.01]
    candidate_nodes={e[k] for e in candidate_edges for k in ['src_dag_node','dst_dag_node']}
    tables={'node_path_scores':result['node_scores'],'edge_path_scores':result['edge_scores'],
        'intermediate_nodes':[n for n in result['node_scores'] if n['dag_node_id'] in mid],
        'intermediate_edges':transit_edges,'candidate_edges_spc_ge_1pct':candidate_edges,
        'candidate_nodes_spc_ge_1pct':[n for n in result['node_scores'] if n['dag_node_id'] in candidate_nodes]}
    for name,rows in tables.items():pq.write_table(pa.Table.from_pylist(rows),out/(name+'.parquet'),compression='zstd')
    labels={n['dag_node_id']:('SCC['+str(n['member_count'])+' AS]' if n['member_count']>1 else 'AS'+str(n['members'][0])) for n in nodes}
    internal_scores=sorted((n for n in result['node_scores'] if n['dag_node_id'] in mid),key=lambda n:(-n['paths_through'],n['dag_node_id']))
    summary={'status':'intermediate_exploration','source_manifest_sha256':sha256(source/'manifest.json'),
        'total_source_sink_paths':result['total_paths'],'intermediate_nodes':len(mid),'intermediate_edges':len(transit_edges),
        'candidate_edge_rule':'SPC / total source-sink paths >=0.01; exploratory choice, not a unique or validated backbone.',
        'candidate_nodes':len(candidate_nodes),'candidate_edges':len(candidate_edges),
        'main_path_ids':result['main_path'],'main_path_labels':[labels[u] for u in result['main_path']],
        'main_path_rule':'One path maximizing sum of SPC edge scores; deterministic tie break. Not maximum throughput or a measured path.',
        'top_intermediate_nodes':[{'dag_node_id':n['dag_node_id'],'label':labels[n['dag_node_id']],
            'paths_through':n['paths_through'],'path_fraction':n['path_fraction']} for n in internal_scores[:10]],
        'definitions':{'SPC_edge':'number of graph source-to-sink paths through edge(u,v) = prefix_paths[u]*suffix_paths[v]',
            'SPC_node':'prefix_paths[u]*suffix_paths[u]','weighting':'All combinatorial paths equally weighted; independent of residual speed weights and sample counts.',
            'interpretation':'Path count is sensitive to alternative edges, branching, and SCC contraction. It is not measured traffic or a share of sessions.',
            'trimming':'Remove original source and sink vertices once, not recursively; recursively pruning a DAG would delete it entirely.'},
        'method_reference':'https://arxiv.org/abs/cs/0309023'}
    summary['files']={name+'.parquet':{'sha256':sha256(out/(name+'.parquet'))} for name in tables}
    (out/'manifest.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2)+'\n')
    (out/'README.md').write_text('''# DAG 主干候选（中间探索）

两种视角：原图源/汇点一次性移除后的中间子图，以及全部源到汇组合路径上的 SPC 计数。
node_path_scores / edge_path_scores 保留全部节点和边的路径数、占比及原始属性。
intermediate_nodes / intermediate_edges 保留105节点的中间诱导子图。
candidate_*_spc_ge_1pct 是经过至少1%组合路径的边及端点，仅为便于观察的候选阈值。
manifest 给出一条最大化沿途 SPC 权重总和的示例路径；并非唯一主干，也非实测路由。

所有路径是缩点DAG上可组合的路径，不是实测流量、会话数、带宽或业务占比。
各节点/边的路径占比不可相加为100%，因为同一路径会经过多个节点和边。
SPC 会受冗余边、分支数量和缩点影响；后续应对照端点对可达性、传递约简或实测路径。
结果仅作中间分析，未加入成果报告。原DAG及其边权未修改。
''')
    print(json.dumps({key:value for key,value in summary.items() if key not in ['files','definitions']},ensure_ascii=False,indent=2))


if __name__=='__main__':main()
