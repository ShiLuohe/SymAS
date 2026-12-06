"""Distribution of RMS speed differences for high-count bidirectional AS pairs.

MPLCONFIGDIR=/tmp/symas-mpl .venv/bin/python -m graph.analyze_as_edge_bias --month 2026-09
The main cohort requires BOTH directions to meet the upper-quartile count cutoff.
"""
import argparse
import calendar
import csv
from datetime import date
import json
import math
from pathlib import Path

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import numpy as np
import pyarrow.parquet as pq

from graph.analyze_as_graph import sha256

ROOT=Path(__file__).resolve().parents[1]


def select_pairs(edges,fraction):
    """Find a directed-edge count threshold; retain boundary ties and deduplicate pairs."""
    if not 0<fraction<=1:raise ValueError('fraction must be in (0,1]')
    if not edges:raise ValueError('Graph has no edges')
    by_arc={(r['src_asn'],r['dst_asn']):r for r in edges}
    if len(by_arc)!=len(edges):raise ValueError('Duplicate directed edges')
    target=math.ceil(len(edges)*fraction)
    cutoff=sorted((r['sample_count'] for r in edges),reverse=True)[target-1]
    selected={key for key,r in by_arc.items() if r['sample_count']>=cutoff}
    pairs=[]
    for a,b in sorted({tuple(sorted(key)) for key in selected}):
        if (a,b) not in by_arc or (b,a) not in by_arc:continue
        ab,ba=by_arc[a,b],by_arc[b,a]
        x,y=ab['weight_mbps'],ba['weight_mbps']
        if not (math.isfinite(x) and math.isfinite(y) and x>0 and y>0):
            raise ValueError('Nonpositive or nonfinite edge weight')
        row={'asn_a':a,'asn_b':b,'count_ab':ab['sample_count'],'count_ba':ba['sample_count'],
            'min_count':min(ab['sample_count'],ba['sample_count']),
            'max_count':max(ab['sample_count'],ba['sample_count']),
            'rms_ab_mbps':x,'rms_ba_mbps':y,
            'both_high_count':min(ab['sample_count'],ba['sample_count'])>=cutoff,
            'absolute_gap_mbps':abs(x-y),'normalized_gap':abs(x-y)/(x+y),
            'speed_factor':max(x,y)/min(x,y),'signed_gap_mbps_ab_minus_ba':x-y}
        for suffix,edge in [('ab',ab),('ba',ba)]:
            for key in ['download_count','upload_count','days','first_day','last_day']:
                if key in edge:row[f'{key}_{suffix}']=edge[key]
        pairs.append(row)
    selection={'total_directed_edges':len(edges),'target_fraction':fraction,'target_edges':target,
        'count_cutoff':cutoff,'selected_edges':len(selected),'selected_fraction':len(selected)/len(edges),
        'boundary_ties_extra_edges':len(selected)-target,
        'selected_edges_missing_reverse':sum((b,a) not in by_arc for a,b in selected),
        'selected_edges_reverse_below_cutoff':sum((b,a) in by_arc and by_arc[b,a]['sample_count']<cutoff for a,b in selected),
        'both_high_count_pairs':sum(r['both_high_count'] for r in pairs)}
    return pairs,selection


def summarize(pairs):
    if not pairs:return {'pairs':0,'quantiles':{},'fractions':{}}
    probabilities=[.05,.25,.5,.75,.9,.95,.99]
    quantiles={}
    for metric in ['normalized_gap','absolute_gap_mbps','speed_factor','min_count','max_count']:
        quantiles[metric]={f'p{round(p*100):02d}':float(value) for p,value in
            zip(probabilities,np.quantile([r[metric] for r in pairs],probabilities))}
    fractions={f'speed_factor_ge_{v:g}':sum(r['speed_factor']>=v for r in pairs)/len(pairs)
               for v in [1.25,1.5,2,3,5,10]}
    fractions.update({f'normalized_gap_ge_{v:g}':sum(r['normalized_gap']>=v for r in pairs)/len(pairs)
                      for v in [.1,.25,.5,.75]})
    return {'pairs':len(pairs),'quantiles':quantiles,'fractions':fractions}


def write_csv(path,rows):
    if not rows:return
    with path.open('w',newline='') as stream:
        writer=csv.DictWriter(stream,fieldnames=list(rows[0]));writer.writeheader();writer.writerows(rows)


def plot(pairs,selection,output,month):
    fig,axes=plt.subplots(2,2,figsize=(12,8),layout='constrained')
    color='#477da8'
    values=np.array([r['normalized_gap'] for r in pairs])
    axes[0,0].hist(values,bins=np.linspace(0,1,21),weights=np.full(len(values),100/len(values)),
                   color=color,edgecolor='white')
    axes[0,0].set(xlabel='Absolute normalized RMS gap |x-y|/(x+y)',ylabel='AS pairs (%)')
    axes[0,0].axvline(np.median(values),color='#c56036',label=f'Median {np.median(values):.3f}')
    axes[0,0].legend()
    for ax,metric,label in [(axes[0,1],'normalized_gap','Absolute normalized RMS gap |x-y|/(x+y)'),
                           (axes[1,0],'speed_factor','Faster / slower RMS speed'),
                           (axes[1,1],'absolute_gap_mbps','Absolute RMS speed difference (Mbps)')]:
        x=np.sort([r[metric] for r in pairs]);y=np.arange(1,len(x)+1)*100/len(x)
        ax.step(x,y,where='post',color=color)
        ax.set(xlabel=label,ylabel='Cumulative AS pairs (%)',ylim=(0,100))
        ax.grid(alpha=.2)
    axes[1,0].set_xscale('log',base=2)
    axes[1,0].set_xticks([1,1.5,2,3,5,10,20,50],labels=['1','1.5','2','3','5','10','20','50'])
    axes[1,1].set_xscale('symlog',linthresh=1)
    axes[1,1].set_xlim(left=0)
    axes[0,1].set_xlim(0,1)
    fig.suptitle(f'{month}: bidirectional edge RMS speed differences | {len(pairs):,} AS pairs\n'
                 f'Both directed counts >= {selection["count_cutoff"]}; cutoff from top {selection["target_fraction"]:.0%} directed edges')
    fig.supxlabel('Each unordered AS pair counts once. RMS throughput, not arithmetic mean or measured link capacity.\n'
                  'Descriptive distribution across pairs; no confidence intervals or causal interpretation.',fontsize=9)
    fig.savefig(output/'distribution.png',dpi=180);plt.close(fig)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--month',default='2026-09')
    parser.add_argument('--graph-folder',type=Path)
    parser.add_argument('--top-fraction',type=float,default=.25)
    args=parser.parse_args()
    if not 0<args.top_fraction<=1:parser.error('--top-fraction must be in (0,1]')
    first=date.fromisoformat(args.month+'-01')
    days=[first.replace(day=i).isoformat() for i in range(1,calendar.monthrange(first.year,first.month)[1]+1)]
    source=(args.graph_folder or ROOT/'data/graphs'/f'{args.month}-rms').resolve(strict=True)
    manifest=json.loads((source/'manifest.json').read_text())
    if [r['day'] for r in manifest['batches']]!=days:
        raise ValueError('Graph must cover exactly the requested archive month; cannot separate pooled months')
    info=manifest['files']['edges.parquet']
    if (source/'edges.parquet').stat().st_size!=info['bytes'] or sha256(source/'edges.parquet')!=info['sha256']:
        raise ValueError('Edge snapshot checksum mismatch')
    edges=pq.ParquetFile(source/'edges.parquet').read().to_pylist()
    if len(edges)!=manifest['directed_edges']:raise ValueError('Edge count mismatch')
    for r in edges:
        if r['sample_count']<=0 or not math.isfinite(r['sum_sq']) or r['sum_sq']<=0:
            raise ValueError('Invalid RMS accumulator')
        weight=math.sqrt(r['sum_sq']/r['sample_count'])
        if not math.isclose(weight,r['weight_mbps'],rel_tol=1e-12):raise ValueError('Stored RMS mismatch')
        r['weight_mbps']=weight
    candidates,selection=select_pairs(edges,args.top_fraction)
    pairs=[r for r in candidates if r['both_high_count']]
    if not pairs:raise ValueError('No pairs meet the two-sided count requirement')
    summary=summarize(pairs)
    sensitivity=[]
    for count in sorted({selection['count_cutoff'],100,500,1000}):
        if count<selection['count_cutoff']:continue
        sensitivity.append({'min_count_both_directions':count,**summarize([r for r in pairs if r['min_count']>=count])})
    tag=f'top{args.top_fraction*100:g}'
    output=ROOT/'results'/f'as_edge_bias_{args.month}_{tag}'
    output.mkdir(parents=True,exist_ok=True)
    write_csv(output/'pairs.csv',pairs)
    quantiles=[{'metric':metric,**values} for metric,values in summary['quantiles'].items()]
    write_csv(output/'quantiles.csv',quantiles)
    bins=np.linspace(0,1,11);hist=np.histogram([r['normalized_gap'] for r in pairs],bins=bins)[0]
    write_csv(output/'normalized_gap_bins.csv',[{'lower':float(bins[i]),'upper':float(bins[i+1]),
        'pairs':int(n),'fraction':int(n)/len(pairs)} for i,n in enumerate(hist)])
    write_csv(output/'count_sensitivity.csv',[{'min_count_both_directions':s['min_count_both_directions'],
        'pairs':s['pairs'],'normalized_gap_median':s['quantiles'].get('normalized_gap',{}).get('p50'),
        'speed_factor_median':s['quantiles'].get('speed_factor',{}).get('p50'),
        'speed_factor_ge_2':s['fractions'].get('speed_factor_ge_2')} for s in sensitivity])
    report={'month':args.month,'source':str(source),'source_manifest_sha256':sha256(source/'manifest.json'),
        'source_edges_sha256':info['sha256'],'source_policy':manifest['policy'],'selection':selection,
        'definitions':{'main_cohort':'Both directed sample_counts >= cutoff; each unordered AS pair once.',
            'cutoff':'Count of the ceil(N*fraction)-th directed edge in descending count order; all boundary ties included.',
            'speed':'RMS throughput sqrt(sum_sq/sample_count), Mbps; arithmetic means cannot be recovered from the stored accumulators.',
            'normalized_gap':'abs(rms_ab-rms_ba)/(rms_ab+rms_ba)',
            'absolute_gap_mbps':'abs(rms_ab-rms_ba)', 'speed_factor':'max(rms_ab,rms_ba)/min(rms_ab,rms_ba)',
            'weighting':'Each AS pair equal weight, not weighted by sample_count.',
            'orientation':'a<b is only for deduplication; signed AB-BA is not download-minus-upload.',
            'sample_count':'Deduplicated session/arc/speed-kind observations, not independent devices or path counts.',
            'uncertainty':'No confidence intervals: sum_sq/count alone do not retain the fourth moment needed for RMS sampling variance.'},
        'summary':summary,'count_sensitivity':sensitivity}
    (output/'report.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n')
    plot(pairs,selection,output,args.month)
    q=summary['quantiles']
    lines=[f'# {args.month}：高 count AS 边的双向 RMS 速度偏差', '',
        f'**主统计仅纳入双向 count 均达标的 {len(pairs):,} 对 AS，每对只计一次。**', '',
        '## 筛选口径', '',
        f'- 图中共有 {len(edges):,} 条有向边，按 sample_count 从高到低取前 {args.top_fraction:.0%}，目标 {selection["target_edges"]:,} 条。',
        f'- count 门槛为 **{selection["count_cutoff"]}**；保留边界并列值后为 {selection["selected_edges"]:,} 条（{selection["selected_fraction"]:.2%}）。',
        f'- 入选有向边中 {selection["selected_edges_missing_reverse"]:,} 条没有反向边；'
        f'{selection["selected_edges_reverse_below_cutoff"]:,} 条的反向 count 未达标，均不进入主统计。',
        '- 两个方向都达标时，同一 AS 对不会重复计数。各 AS 对等权，不按观测次数加权。',
        '- 平均速度沿用图中保存的 RMS：sqrt(sum_sq/count)，不是算术均值。这里只读取图快照，不修改原图。', '',
        '## 偏差分布', '',
        '令 x、y 为同一 AS 对两个方向的 RMS 速度。主指标为 |x−y|/(x+y)，范围 [0,1)；'
        '同时报告 Mbps 绝对差和快/慢速度倍数。归一化差距 1/3 对应快方向为慢方向的 2 倍。', '',
        '| 指标 | P05 | P25 | 中位数 | P75 | P90 | P95 | P99 |',
        '|---|---:|---:|---:|---:|---:|---:|---:|']
    for metric,label in [('normalized_gap','归一化绝对偏差'),('absolute_gap_mbps','绝对偏差（Mbps）'),('speed_factor','快/慢速度倍数'),('min_count','双向较小 count')]:
        lines.append('| '+label+' | '+' | '.join(f'{q[metric][key]:.3f}' for key in ['p05','p25','p50','p75','p90','p95','p99'])+' |')
    lines += ['', '| 快/慢速度倍数至少 | AS 对比例 |', '|---:|---:|']
    for factor in [1.25,1.5,2,3,5,10]:lines.append(f'| {factor:g} | {summary["fractions"][f"speed_factor_ge_{factor:g}"]:.2%} |')
    lines += ['', '## 更高 count 门槛复核', '',
        '| 两个方向均至少 | AS 对数 | 归一化偏差中位数 | 快/慢倍数中位数 | 快/慢至少 2 倍比例 |',
        '|---:|---:|---:|---:|---:|']
    for s in sensitivity:
        if s['pairs']:
            lines.append(f'| {s["min_count_both_directions"]} | {s["pairs"]:,} | {s["quantiles"]["normalized_gap"]["p50"]:.3f} | '
                f'{s["quantiles"]["speed_factor"]["p50"]:.3f} | {s["fractions"]["speed_factor_ge_2"]:.2%} |')
        else:lines.append(f'| {s["min_count_both_directions"]} | 0 | — | — | — |')
    lines += ['', '更高门槛同时改变了 AS 对的组成，因此该表是描述性敏感性检查，不能仅根据分布变化判断原结果是否为噪声。', '',
        '## 解释范围', '',
        '- 这描述高 count AS 对的两个方向的汇总速度差异，不是“路径不对称程度与性能”的相关性实验。',
        '- 每个方向来自不同测速样本，未在相同客户端、站点、时段上配对；差异可能反映网络、地理、时间及下载/上传速度来源的构成。pairs.csv 保存各方向的上传/下载样本数和出现天数供复核。',
        '- 这是端到端测速在边上的归集统计，不能解释为每条 AS 连接独立测得的带宽。RMS 对较大速度值较敏感；仅凭 count、sum_sq 无法恢复算术均值或估计 RMS 采样方差，故不绘制置信区间。',
        '- count 不是独立设备数；高 count 筛选减少最稀疏样本，但并不保证去除噪声、缓存复用、端点重复或测量偏差。沿用原图的 RevTr −4h 和 ASN 映射/头 AS 补全假设。', '',
        '## 复现', '',f'```bash\nMPLCONFIGDIR=/tmp/symas-mpl .venv/bin/python -m graph.analyze_as_edge_bias --month {args.month} --top-fraction {args.top_fraction}\n```', '',
        '`pairs.csv` 保存主统计的每一对 AS 及两个方向的速度、计数、覆盖天数和偏差；'
        '`quantiles.csv`、`normalized_gap_bins.csv`、`count_sensitivity.csv` 保存分位数、分箱与更高 count 门槛结果。', '',
        '![偏差分布](distribution.png)', '']
    (output/'report.md').write_text('\n'.join(lines))
    print(json.dumps({'output':str(output),'selection':selection,'summary':summary,'count_sensitivity':sensitivity},indent=2))


if __name__=='__main__':main()
