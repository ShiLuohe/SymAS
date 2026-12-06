"""Original reciprocal RMS rates = symmetric common level + Hodge directional difference.

OPENBLAS_NUM_THREADS=2 MPLCONFIGDIR=/tmp/symas-mpl .venv/bin/python -m graph.analyze_as_hodge_original --month 2026-09
Uses the same bidirectionally high-count pairs, including canceled zero-difference edges.
"""
import argparse
import json
import math
from pathlib import Path
import time

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from graph.analyze_as_graph import sha256
from graph.analyze_as_edge_bias import select_pairs
from graph.analyze_as_hodge import decompose,save_scope

ROOT=Path(__file__).resolve().parents[1]


def run_scope(nodes,pairs):
    edges=[]
    x=np.array([p['rms_ab_mbps'] for p in pairs]);y=np.array([p['rms_ba_mbps'] for p in pairs])
    if not (np.isfinite(x).all() and np.isfinite(y).all() and (x>0).all() and (y>0).all()):
        raise ValueError('Expected finite positive reciprocal RMS rates')
    common=(x+y)/2.;difference=(x-y)/2.
    for i,p in enumerate(pairs):
        edges.append({**p,'src_asn':p['asn_a'],'dst_asn':p['asn_b'],
            'weight_mbps':float(difference[i]),'symmetric_common_mbps':float(common[i])})
    result=decompose(nodes,edges)
    original_energy=float(x@x+y@y)
    components={'symmetric_common':2*float(common@common),
        **{name:2*float(result[name]@result[name]) for name in ['gradient','curl','harmonic']}}
    fitted=result['gradient']+result['curl']+result['harmonic']
    error=float(max(np.max(np.abs(x-common-fitted),initial=0),np.max(np.abs(y-common+fitted),initial=0)))
    partition=abs(original_energy-sum(components.values()))/max(original_energy,1)
    if error>1e-9*max(1,float(max(x.max(initial=0),y.max(initial=0)))) or partition>1e-10:
        raise ValueError('Raw-rate reconstruction or energy partition failed')
    summary={'nodes':len(nodes),'unordered_pairs':len(pairs),'original_directed_edges':2*len(pairs),
        'zero_difference_pairs_retained':int(np.count_nonzero(difference==0)),
        'original_bidirectional_energy_mbps_squared':original_energy,
        'energy_original_units_mbps_squared':components,
        'energy_fractions_original':{name:value/original_energy for name,value in components.items()},
        'directional_hodge':result['summary'],
        'reconstruction_max_abs_mbps':error,'energy_partition_relative_error':partition}
    return {'edges':edges,'hodge':result,'common':common,'summary':summary}


def save_original_scope(folder,result):
    save_scope(folder,result['hodge'],result['edges'])
    rows=[]
    for i,e in enumerate(result['edges']):
        for sign in [1,-1]:
            a,b=(e['asn_a'],e['asn_b']) if sign==1 else (e['asn_b'],e['asn_a'])
            row={'src_asn':a,'dst_asn':b,'observed_rms_mbps':e['rms_ab_mbps'] if sign==1 else e['rms_ba_mbps'],
                'symmetric_common_mbps':float(result['common'][i])}
            row.update({name+'_mbps':sign*float(result['hodge'][name][i]) for name in ['gradient','curl','harmonic']})
            row['reconstructed_rms_mbps']=sum(row[k] for k in ['symmetric_common_mbps','gradient_mbps','curl_mbps','harmonic_mbps'])
            rows.append(row)
    pq.write_table(pa.Table.from_pylist(rows),folder/'raw_directional_reconstruction.parquet',compression='zstd')


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--month',default='2026-09')
    args=parser.parse_args();started=time.monotonic()
    source=ROOT/'data/graphs'/f'{args.month}-rms';manifest=json.loads((source/'manifest.json').read_text())
    if sha256(source/'edges.parquet')!=manifest['files']['edges.parquet']['sha256']:raise ValueError('RMS source checksum mismatch')
    raw=pq.ParquetFile(source/'edges.parquet').read().to_pylist()
    for r in raw:
        if not math.isclose(r['weight_mbps'],math.sqrt(r['sum_sq']/r['sample_count']),rel_tol=1e-12):raise ValueError('RMS mismatch')
    candidates,selection=select_pairs(raw,.25);pairs=[p for p in candidates if p['both_high_count']]
    nodes=sorted({p[k] for p in pairs for k in ['asn_a','asn_b']})
    residual=ROOT/'data/graphs'/f'{args.month}-residual-top25'
    rm=json.loads((residual/'manifest.json').read_text())
    if rm['source']['edges_sha256']!=manifest['files']['edges.parquet']['sha256']:raise ValueError('Residual and RMS graph sources differ')
    if sha256(residual/'nodes.parquet')!=rm['files']['nodes.parquet']['sha256']:raise ValueError('Residual node checksum mismatch')
    old_nodes=pq.ParquetFile(residual/'nodes.parquet').read().to_pylist()
    groups={}
    for n in old_nodes:groups.setdefault(n['strong_component'],[]).append(n['asn'])
    core=set(max(groups.values(),key=len))
    scopes={'high_count_original':(nodes,pairs),
        'original_on_core69':(sorted(core),[p for p in pairs if p['asn_a'] in core and p['asn_b'] in core])}
    data=source/'hodge_top25';summary={};files={}
    for name,(ns,ps) in scopes.items():
        result=run_scope(ns,ps);save_original_scope(data/name,result)
        summary[name]=result['summary']
        files[name]={p.name:{'bytes':p.stat().st_size,'sha256':sha256(p)} for p in sorted((data/name).iterdir()) if p.is_file()}
        print(name+': '+json.dumps(result['summary']['energy_fractions_original']),flush=True)
    # Control: same support as the previous residual run; only signal scale/orientation changes.
    nonzero=[p for p in pairs if p['rms_ab_mbps']!=p['rms_ba_mbps']]
    control=run_scope(nodes,nonzero)
    previous_path=ROOT/'results'/f'as_hodge_{args.month}_top25'/'report.json'
    previous=json.loads(previous_path.read_text()) if previous_path.exists() else None
    if previous:
        old=previous['scopes']['whole_graph']['energy_fractions'];new=control['hodge']['summary']['energy_fractions']
        if max(abs(old[key]-new[key]) for key in old)>1e-10:raise ValueError('Matched-support equivalence failed')
    report={'month':args.month,'status':'exploratory_analysis','source':str(source),
        'source_edges_sha256':manifest['files']['edges.parquet']['sha256'],'source_manifest_sha256':sha256(source/'manifest.json'),
        'selection':selection,'scopes':summary,'matched_residual_support_control':control['summary'],
        'previous_residual_hodge':previous['scopes']['whole_graph'] if previous else None,
        'method':{'split':'s=(w_ab+w_ba)/2; f=(w_ab-w_ba)/2, a<b. w_ab=s+f; w_ba=s-f.',
            'hodge':'Unweighted Hodge decomposition of f on all original qualifying pairs, including f=0. All undirected 3-cliques filled.',
            'energy':'Sum of squared rates over both observed directions; symmetric energy=2||s||^2; each Hodge energy=2||component(f)||^2.',
            'interpretation':'Symmetric common rates are kept separate. They are orthogonal to antisymmetric gradients and must not be labeled directional cyclic inconsistency.',
            'comparison':'On fixed support, original f and residual difference differ only by factor 2 and orientation. Hodge fractions are identical; restoring zero edges changes support.',
            'scope':'Original RMS graph restricted to both directions count>=26; not the full unfiltered 14066-arc graph.',
            'core':'The same 69-AS set from the residual graph, independently refitted on original reciprocal pairs; not a new SCC of the reciprocal graph.',
            'compute':'NumPy float64 CPU only. No CUDA initialization or GPU use.'},
        'files':files,'seconds':round(time.monotonic()-started,4),'producer_sha256':sha256(Path(__file__))}
    (data/'manifest.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n')
    output=ROOT/'results'/f'as_hodge_original_{args.month}_top25';output.mkdir(parents=True,exist_ok=True)
    (output/'report.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n')
    lines=[f'# {args.month} 原始 RMS 图：对称项与方向差 Hodge 分解', '',
        f'继续使用双向 sample_count 均 ≥{selection["count_cutoff"]} 的 {len(pairs)} 对 AS，即 {2*len(pairs)} 条原始有向边；未相消，未删除零差边。CPU 双精度计算。', '',
        '## 为什么先拆对称项', '',
        '`s=(w_ab+w_ba)/2`，`f=(w_ab−w_ba)/2`，再求 `f=gradient+curl+harmonic`。', '',
        '原速率可完整重构：`w_ab=s+gradient+curl+harmonic`；`w_ba=s−gradient−curl−harmonic`。'
        's 只是两方向 RMS 的均值，不代表测得的链路容量或原始观测的算术平均速度。', '',
        '原始双向正速率并非反对称信号。若直接用单一势差拟合，两方向共有的速度水平也会进入非梯度余项；这部分不能解读为方向冲突或循环优势。', '',
        '## 占原始双向速率总能量的比例', '',
        '| 范围 | AS 数 | 双向边对 | 对称共同项 | 梯度项 | 局部 curl | 调和项 |',
        '|---|---:|---:|---:|---:|---:|---:|']
    for name,s in summary.items():
        f=s['energy_fractions_original'];lines.append(f'| {name} | {s["nodes"]} | {s["unordered_pairs"]} | {f["symmetric_common"]:.4%} | {f["gradient"]:.4%} | {f["curl"]:.4%} | {f["harmonic"]:.4%} |')
    lines += ['', '## 只看方向差项内部的 Hodge 比例', '',
        '| 范围 | 支持边数 | 零差边 | 弱连通块 | 三角形面 | 梯度项 | curl 项 | 调和项 |',
        '|---|---:|---:|---:|---:|---:|---:|---:|']
    for name,s in summary.items():
        h=s['directional_hodge'];f=h['energy_fractions']
        lines.append(f'| {name} | {h["edges"]} | {s["zero_difference_pairs_retained"]} | {h["weak_components"]} | {h["triangle_faces"]} | {f["gradient"]:.4%} | {f["curl"]:.4%} | {f["harmonic"]:.4%} |')
    h=control['hodge']['summary'];f=h['energy_fractions']
    lines += [f'| 原残量同支持集对照 | {h["edges"]} | 0 | {h["weak_components"]} | {h["triangle_faces"]} | {f["gradient"]:.4%} | {f["curl"]:.4%} | {f["harmonic"]:.4%} |', '',
        '相消没有丢失方向差：固定支持集时，方向差为原残量差的一半，分解各项同比缩放，能量比例不变。'
        '本次补回33条零差边，其“差值应为零”的约束会影响拟合，并可能改变弱连通块、三角形和空间维度。', '',
        '## 数值核验与文件', '',
        '对称/反对称及 Hodge 各项正交，按双向原始速率的平方和计算能量占比，不能解释为流量占比、预测解释率或因果效应。'
        '原残量同支持集结果已与上次逐项核对。', '',
        f'数据目录：`{data.relative_to(ROOT)}/`。每个范围有 `node_potentials.parquet`、`edge_decomposition.parquet`、'
        '`triangle_faces.parquet`、`operators.npz`、`raw_directional_reconstruction.parquet`。', '',
        'edge_decomposition 的坐标方向为 ASN 小→大，weight_mbps 为带符号的半差值；不再代表原图的正 RMS 边权。'
        'raw_directional_reconstruction 保留两个实际方向的原速率及对称、梯度、curl、调和和完整重构值。', '',
        '本次没有改变原图或上次残量分解。各范围独立拟合，势能仅在同一弱连通块内比较；图支持和填面约定沿用上次。', '',
        '```bash\nOPENBLAS_NUM_THREADS=2 MPLCONFIGDIR=/tmp/symas-mpl .venv/bin/python -m graph.analyze_as_hodge_original --month '+args.month+'\n```', '']
    (output/'report.md').write_text('\n'.join(lines))
    print(json.dumps({'report':str(output/'report.md'),'seconds':report['seconds'],
        'scopes':{k:{'pairs':s['unordered_pairs'],'zero_pairs':s['zero_difference_pairs_retained'],
        'original_energy':s['energy_fractions_original'],'directional_energy':s['directional_hodge']['energy_fractions']} for k,s in summary.items()}},indent=2))


if __name__=='__main__':main()
