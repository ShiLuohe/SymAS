"""Unweighted graph Hodge decomposition of signed RMS differences on residual support.

OPENBLAS_NUM_THREADS=2 .venv/bin/python -m graph.analyze_as_hodge --month 2026-09
Uses existing NumPy float64 CPU least squares. Fills every undirected 3-clique as a face.
"""
import argparse
import csv
import json
import math
from pathlib import Path
import time

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from graph.analyze_as_graph import sha256

ROOT=Path(__file__).resolve().parents[1]
REFERENCE='https://arxiv.org/abs/0811.1067'


def decompose(nodes,edges):
    asns=sorted(set(nodes));index={a:i for i,a in enumerate(asns)}
    n,m=len(asns),len(edges)
    if n*m>30_000_000:raise ValueError('Dense diagnostic solver too large; use a sparse implementation for this input')
    B=np.zeros((m,n),dtype=np.float64);y=np.array([e['weight_mbps'] for e in edges],dtype=np.float64)
    if not np.isfinite(y).all():raise ValueError('Nonfinite edge signal')
    parent=list(range(n));adj={a:set() for a in asns};lookup={}
    def find(i):
        while parent[i]!=i:parent[i]=parent[parent[i]];i=parent[i]
        return i
    for k,e in enumerate(edges):
        a,b=e['src_asn'],e['dst_asn']
        if a==b or a not in index or b not in index:raise ValueError('Invalid endpoints')
        pair=tuple(sorted((a,b)))
        if pair in lookup:raise ValueError('Only one orientation per undirected pair is allowed')
        lookup[pair]=(k,1 if a<b else -1)
        u,v=index[a],index[b];B[k,u]=1.;B[k,v]=-1.
        parent[find(u)]=find(v);adj[a].add(b);adj[b].add(a)
    groups={}
    for i in range(n):groups.setdefault(find(i),[]).append(i)
    components=sorted(groups.values(),key=lambda g:(-len(g),asns[min(g)]))
    labels=np.empty(n,dtype=np.int64)
    for label,group in enumerate(components):labels[group]=label
    triangles=[(a,b,c) for a in asns for b in sorted(adj[a]) if a<b
               for c in sorted(adj[a]&adj[b]) if b<c]
    C=np.zeros((len(triangles),m),dtype=np.float64)
    for t,(a,b,c) in enumerate(triangles):
        for pair,cycle_sign in [((a,b),1),((b,c),1),((a,c),-1)]:
            k,edge_sign=lookup[pair];C[t,k]=cycle_sign*edge_sign
    # B maps node potentials to tail-minus-head edge differences; C sums around a-b-c-a.
    boundary_error=float(np.max(np.abs(C@B),initial=0.))
    if boundary_error!=0:raise ValueError('Triangle boundary does not annihilate gradients')
    potential,_,rank_b,_=np.linalg.lstsq(B,y,rcond=1e-12)
    for group in components:potential[group]-=np.mean(potential[group])
    gradient=B@potential;cyclic=y-gradient
    if triangles:
        face_coefficients,_,rank_c,_=np.linalg.lstsq(C.T,cyclic,rcond=1e-12)
        curl=C.T@face_coefficients
    else:
        face_coefficients=np.zeros(0);rank_c=0;curl=np.zeros(m)
    harmonic=cyclic-curl
    energy=lambda x:float(x@x)
    energies={key:energy(value) for key,value in [('original',y),('gradient',gradient),
        ('cyclic_total',cyclic),('curl',curl),('harmonic',harmonic)]}
    scale=max(float(np.linalg.norm(y)),1.)
    total=max(energies['original'],1.)
    checks={'boundary_of_boundary_max_abs':boundary_error,
        'reconstruction_relative_l2':float(np.linalg.norm(y-gradient-curl-harmonic))/scale,
        'energy_partition_relative_error':abs(energies['original']-energies['gradient']-energies['curl']-energies['harmonic'])/total,
        'orthogonality_max_relative_dot':max(abs(float(gradient@curl)),abs(float(gradient@harmonic)),abs(float(curl@harmonic)))/total,
        'cyclic_divergence_relative_l2':float(np.linalg.norm(B.T@cyclic))/scale,
        'curl_divergence_relative_l2':float(np.linalg.norm(B.T@curl))/scale,
        'harmonic_divergence_relative_l2':float(np.linalg.norm(B.T@harmonic))/scale,
        'harmonic_triangle_curl_relative_l2':float(np.linalg.norm(C@harmonic))/scale,
        'gradient_triangle_curl_relative_l2':float(np.linalg.norm(C@gradient))/scale}
    if any(value>1e-8 for value in checks.values()):raise ValueError('Failed Hodge identities: '+str(checks))
    rank_b,rank_c=int(rank_b),int(rank_c)
    if rank_b!=n-len(components):raise ValueError('Incidence rank disagrees with components')
    summary={'nodes':n,'edges':m,'weak_components':len(components),'largest_weak_component_nodes':len(components[0]) if components else 0,
        'triangle_faces':len(triangles),'gradient_rank':rank_b,'cycle_space_dimension':m-rank_b,
        'curl_rank':rank_c,'harmonic_dimension':m-rank_b-rank_c,
        'triangle_coefficient_nullity':len(triangles)-rank_c,'energy_mbps_squared':energies,
        'energy_fractions':{key:value/energies['original'] if energies['original'] else 0. for key,value in energies.items() if key!='original'},
        'checks':checks,'solver':'numpy.linalg.lstsq (SVD), float64, rcond=1e-12, CPU',
        'operator_memory_bytes':int(B.nbytes+C.nbytes)}
    return {'asns':asns,'potential':potential,'component_labels':labels,'gradient':gradient,'cyclic':cyclic,
        'curl':curl,'harmonic':harmonic,'original':y,'triangles':triangles,'face_coefficients':face_coefficients,
        'B':B,'C':C,'summary':summary}


def save_scope(folder,result,source_edges):
    folder.mkdir(parents=True,exist_ok=True)
    nodes=[{'asn':int(a),'component':int(result['component_labels'][i]),'potential_mbps':float(result['potential'][i])}
           for i,a in enumerate(result['asns'])]
    edges=[{**edge,'gradient_mbps':float(result['gradient'][i]),'cyclic_total_mbps':float(result['cyclic'][i]),
        'curl_mbps':float(result['curl'][i]),'harmonic_mbps':float(result['harmonic'][i]),
        'reconstruction_error_mbps':float(result['original'][i]-result['gradient'][i]-result['curl'][i]-result['harmonic'][i])}
        for i,edge in enumerate(source_edges)]
    circulations=result['C']@result['original']
    faces=[{'face_id':i,'asn_a':a,'asn_b':b,'asn_c':c,'original_circulation_mbps':float(circulations[i]),
            'min_norm_face_coefficient_mbps':float(result['face_coefficients'][i])}
           for i,(a,b,c) in enumerate(result['triangles'])]
    face_schema=pa.schema([('face_id',pa.int64()),('asn_a',pa.int64()),('asn_b',pa.int64()),('asn_c',pa.int64()),
        ('original_circulation_mbps',pa.float64()),('min_norm_face_coefficient_mbps',pa.float64())])
    for filename,rows,schema in [('node_potentials.parquet',nodes,None),('edge_decomposition.parquet',edges,None),
                                ('triangle_faces.parquet',faces,face_schema)]:
        pq.write_table(pa.Table.from_pylist(rows,schema=schema),folder/filename,compression='zstd')
    np.savez_compressed(folder/'operators.npz',asns=np.array(result['asns']),B=result['B'],C=result['C'],y=result['original'])
    ranked=sorted((r for r in nodes if r['component']==0),key=lambda r:(-r['potential_mbps'],r['asn']))
    with (folder/'potential_ranking_largest_component.csv').open('w',newline='') as stream:
        writer=csv.DictWriter(stream,fieldnames=['rank','asn','component','potential_mbps']);writer.writeheader()
        writer.writerows({'rank':i,**r} for i,r in enumerate(ranked,1))
    return ranked


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--month',default='2026-09')
    args=parser.parse_args();started=time.monotonic()
    source=ROOT/'data/graphs'/f'{args.month}-residual-top25'
    manifest=json.loads((source/'manifest.json').read_text())
    for name in ['nodes.parquet','edges.parquet']:
        if sha256(source/name)!=manifest['files'][name]['sha256']:raise ValueError('Source checksum mismatch: '+name)
    original_nodes=pq.ParquetFile(source/'nodes.parquet').read().to_pylist()
    original_edges=pq.ParquetFile(source/'edges.parquet').read().to_pylist()
    largest_scc=min({r['strong_component'] for r in original_nodes},
        key=lambda label:(-sum(r['strong_component']==label for r in original_nodes),label))
    core={r['asn'] for r in original_nodes if r['strong_component']==largest_scc}
    scopes={'whole_graph':([r['asn'] for r in original_nodes],original_edges),
            'core69':(sorted(core),[e for e in original_edges if e['src_asn'] in core and e['dst_asn'] in core])}
    data=source/'hodge';results={};rankings={}
    for name,(nodes,edges) in scopes.items():
        scope_start=time.monotonic();result=decompose(nodes,edges)
        rankings[name]=save_scope(data/name,result,edges)
        result['summary']['seconds']=round(time.monotonic()-scope_start,4)
        results[name]=result['summary']
        print(name+': '+json.dumps(result['summary']['energy_fractions']),flush=True)
    report={'month':args.month,'status':'exploratory_analysis','source':str(source),
        'source_manifest_sha256':sha256(source/'manifest.json'),
        'source_edges_sha256':manifest['files']['edges.parquet']['sha256'],
        'source_node_sha256':manifest['files']['nodes.parquet']['sha256'],
        'source_selection':manifest['selection'],
        'method':{'signal':'Original positive residual weights, extended antisymmetrically; one oriented record per undirected pair.',
            'inner_product':'Unweighted Euclidean sum over retained residual edges; residual magnitude is the signal, not an additional reliability weight.',
            'support':'Only existing 1203 positive residual edges; 33 canceled zero-difference pairs remain absent. Isolated nodes retained.',
            'B':'Edge x node; +1 at tail, -1 at head. Gradient = B p, so positive potential difference follows original residual orientation.',
            'C':'One oriented a-b-c-a row per a<b<c undirected 3-clique, irrespective of the three arrow directions. C B = 0.',
            'gradient':'argmin_p ||y-Bp||^2; each weak component has mean-zero p.',
            'curl':'Orthogonal projection of (y-Bp) onto image(C.T); minimum-norm face coefficients.',
            'harmonic':'y-gradient-curl; B.T harmonic=0 and C harmonic=0.',
            'scope_comparison':'The 69-AS induced subgraph is independently refitted, not a restriction of the full-graph components.',
            'energy':'sum(component^2), Mbps^2; fractions are L2 energy, not traffic, sample variance explained, or causal effect.',
            'gauge':'Potentials are comparable only within a weak component. Components may be signed opposite to retained arrows.',
            'directed_cycles':'Hodge cyclic components concern signed undirected cycle space. A directed acyclic graph can have nonzero Hodge cyclic components.'},
        'scopes':results,'reference':REFERENCE,'seconds':round(time.monotonic()-started,4),
        'producer_sha256':sha256(Path(__file__))}
    files={}
    for name in scopes:
        files[name]={f.name:{'bytes':f.stat().st_size,'sha256':sha256(f)} for f in sorted((data/name).iterdir()) if f.is_file()}
    report['files']=files
    (data/'manifest.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n')
    output=ROOT/'results'/f'as_hodge_{args.month}_top25';output.mkdir(parents=True,exist_ok=True)
    (output/'report.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n')
    write_report(output,data,report,rankings)
    print(json.dumps({'report':str(output/'report.md'),'data':str(data),'seconds':report['seconds'],
        'scopes':{k:{key:v[key] for key in ['nodes','edges','weak_components','triangle_faces','gradient_rank','curl_rank','harmonic_dimension','energy_fractions','checks']} for k,v in results.items()}},indent=2))


def write_report(output,data,report,rankings):
    lines=[f'# {report["month"]} 残量图的 Hodge 分解', '',
        '对象为双向 count≥26 后相消得到的原始正残量图，未额外施加归一化偏差≥0.05筛选；原图保持不变。', '',
        '## 模型', '',
        '`y = Bp + Cᵀa + h`，分别为梯度、局部 curl 和调和部分。', '',
        '- 每条残量边的方向作为坐标正方向，反向值取负；速度差是待分解信号，各边拟合权重均为 1。',
        '- B 的每行在源节点取 +1、目标取 −1；高势能倾向于较大的净出优势。每个弱连通分量内势能均值设为 0，跨分量不作排名比较。',
        '- 在底层无向图上填充全部三角形，按 ASN a<b<c 定向为 a→b→c→a；三角形不限于有向环。',
        '- 梯度部分是全局节点势差的最小二乘拟合。curl 是三角形边界张成空间中的投影；调和部分无散度且无三角形环流。',
        '- 69-AS 诱导子图独立求解，不能把其分量看作全图分量的直接截取。', '',
        '## 分解结果', '',
        '| 范围 | 节点 | 边 | 弱连通块 | 三角形面 | 梯度能量 | 局部 curl 能量 | 调和能量 | 全部循环能量 |',
        '|---|---:|---:|---:|---:|---:|---:|---:|---:|']
    for name,s in report['scopes'].items():
        f=s['energy_fractions']
        lines.append(f'| {name} | {s["nodes"]} | {s["edges"]} | {s["weak_components"]} | {s["triangle_faces"]} | '
            f'{f["gradient"]:.4%} | {f["curl"]:.4%} | {f["harmonic"]:.4%} | {f["cyclic_total"]:.4%} |')
    lines += ['', '**这里的比例是边信号平方和（L2 能量）占比，不是流量占比，也不是统计意义上的性能解释率。**', '',
        '| 范围 | 梯度空间维度 | 全部循环空间维度 | curl 空间维度 | 调和空间维度 |', '|---|---:|---:|---:|---:|']
    for name,s in report['scopes'].items():
        lines.append(f'| {name} | {s["gradient_rank"]} | {s["cycle_space_dimension"]} | {s["curl_rank"]} | {s["harmonic_dimension"]} |')
    lines += ['', '## 数值核验', '',
        '采用 NumPy float64 的 SVD 最小二乘求解，无新增 SciPy、PyTorch 或 CUDA 依赖。此图规模适合 CPU；GPU 未用于本次计算。', '',
        '| 范围 | 重构相对误差 | 能量分解相对误差 | 最大归一化正交内积 | 循环项散度相对范数 | 调和项三角环流相对范数 |',
        '|---|---:|---:|---:|---:|---:|']
    for name,s in report['scopes'].items():
        c=s['checks'];lines.append(f'| {name} | {c["reconstruction_relative_l2"]:.3g} | {c["energy_partition_relative_error"]:.3g} | '
            f'{c["orthogonality_max_relative_dot"]:.3g} | {c["cyclic_divergence_relative_l2"]:.3g} | {c["harmonic_triangle_curl_relative_l2"]:.3g} |')
    lines += ['', '## 势能排名示例（仅在各自最大弱连通块内）', '',
        '势能是拟合的相对分数，不是运营商带宽或真实流量贡献；它也不同于直接净出权重/度数的排序。', '',
        '| 范围 | 端点 | ASN | 势能（Mbps） |', '|---|---|---:|---:|']
    for name,rows in rankings.items():
        for label,chosen in [('前五',rows[:5]),('末五',rows[-5:])]:
            for row in chosen:lines.append(f'| {name} | {label} | {row["asn"]} | {row["potential_mbps"]:.6f} |')
    lines += ['', '## 解释边界', '',
        '- 桥接边/树枝上的任意信号均可由势差拟合，可能使全图梯度占比很高，故同时列出 69-AS 子图。',
        '- “循环项”是线性代数上的无散度部分。它可以沿某些原箭头取负，不要求构成全为正向边的有向环；DAG 也可能有非零 Hodge 循环项。',
        '- 局部/调和划分依赖三角形填面约定。三角形面存在依赖时，面系数有多种表示，保存的是最小范数系数；边上的投影分量唯一。',
        '- 完全相等而删除的33对零差边没有补回；补回零边也会改变支持图及分解，因此本结果仅针对已保存残量图。',
        '- 这是已保存月度 RMS 差值的确定性分解，尚未做分日重现、置换对照或置信区间。势与循环都可能受到上下行构成、接入网络、代理出口、映射及时间假设影响。', '',
        '[方法参考：Jiang 等，Statistical ranking and combinatorial Hodge theory]('+REFERENCE+')。', '',
        '## 文件与复现', '',f'数据目录：`{data.relative_to(ROOT)}/`，含 `whole_graph/` 和 `core69/`。', '',
        '- `node_potentials.parquet`：ASN、弱连通块编号、均值为零的势能。',
        '- `edge_decomposition.parquet`：原边属性及有符号的 gradient/curl/harmonic 分量。',
        '- `triangle_faces.parquet`：三角形、原始有向环流与最小范数面系数。',
        '- `operators.npz`：B、C、原始边信号与节点顺序，便于独立复核或换求解器。',
        '- `potential_ranking_largest_component.csv`：各范围最大弱连通块内的势能排序。', '',
        f'```bash\nOPENBLAS_NUM_THREADS=2 .venv/bin/python -m graph.analyze_as_hodge --month {report["month"]}\n```', '']
    (output/'report.md').write_text('\n'.join(lines))


if __name__=='__main__':main()
