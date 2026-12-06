"""Raw September download/upload speed distributions for sessions contributing to AS graphs.

MPLCONFIGDIR=/tmp/symas-mpl .venv/bin/python -m graph.plot_graph_speed_distribution --month 2026-09
One original speed per session/direction; never repeats it once per traversed edge in the plots.
"""
import argparse
import csv
import hashlib
import inspect
import json
import math
from pathlib import Path
import time

import duckdb
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter
import numpy as np

from graph.analyze_as_graph import sha256
from graph.build_as_rms_graph import aggregate_day

ROOT=Path(__file__).resolve().parents[1]
COHORTS=['all_eligible','graph_contributors','high_count_graph_contributors']
DIRECTIONS=['download','upload']


def stats(values):
    if len(values)==0:raise ValueError('Empty speed cohort')
    if not np.isfinite(values).all() or not (values>0).all():raise ValueError('Invalid raw speed')
    probs=[.01,.05,.10,.25,.50,.75,.90,.95,.99,.999]
    return {'n':len(values),'min_mbps':float(values.min()),'max_mbps':float(values.max()),
        'mean_mbps':float(values.mean()),'rms_mbps':float(np.sqrt(np.mean(values**2))),
        'quantiles_mbps':{key:float(v) for key,v in zip(['p01','p05','p10','p25','p50','p75','p90','p95','p99','p999'],np.quantile(values,probs))},
        'fraction_below_mbps':{str(t):float(np.mean(values<t)) for t in [1,5,10,25,50,100]},
        'fraction_at_least_mbps':{str(t):float(np.mean(values>=t)) for t in [100,500,1000]},
        'bands':{f'{lo}_to_{hi}':float(np.mean((values>=lo)&(values<hi))) for lo,hi in [(8,12),(80,100),(90,100),(800,1000)]}}


def write_csv(path,rows):
    with path.open('w',newline='') as f:
        writer=csv.DictWriter(f,fieldnames=list(rows[0]));writer.writeheader();writer.writerows(rows)


def plot(values,summary,output,month):
    all_values=[v for kinds in values.values() for v in kinds.values()]
    lo=10**math.floor(math.log10(min(float(v.min()) for v in all_values)))
    hi=10**math.ceil(math.log10(max(float(v.max()) for v in all_values)))
    bins=np.geomspace(lo,hi,111);linear=np.linspace(0,150,76)
    fig,axes=plt.subplots(3,2,figsize=(14,13),layout='constrained',sharey='row')
    labels={'all_eligible':'All eligible sessions', 'graph_contributors':'Contributed to RMS graph',
            'high_count_graph_contributors':'Contributed to both-count>=26 edges'}
    hist_rows=[]
    for col,kind in enumerate(DIRECTIONS):
        main_color='#357db3' if kind=='download' else '#d77d32'
        styles={'all_eligible':('#999999','--'), 'graph_contributors':(main_color,'-'),
                'high_count_graph_contributors':('#7b509d','-')}
        for cohort in COHORTS:
            v=values[cohort][kind];color,style=styles[cohort]
            counts=np.histogram(v,bins=bins)[0];pct=counts*100/len(v)
            axes[0,col].stairs(pct,bins,color=color,linestyle=style,linewidth=1.5,
                label=f'{labels[cohort]} (n={len(v):,})')
            if cohort=='graph_contributors':axes[0,col].stairs(pct,bins,color=color,alpha=.16,fill=True)
            for i,count in enumerate(counts):hist_rows.append({'cohort':cohort,'direction':kind,
                'lower_mbps':float(bins[i]),'upper_mbps':float(bins[i+1]),'n':int(count),'percent':100*int(count)/len(v)})
            sorted_v=np.sort(v);indices=np.unique(np.linspace(0,len(v)-1,min(len(v),4001),dtype=int))
            axes[1,col].plot(sorted_v[indices],100*(indices+1)/len(v),color=color,linestyle=style,linewidth=1.6)
            zoom=np.histogram(v,bins=linear)[0]*100/len(v)
            axes[2,col].stairs(zoom,linear,color=color,linestyle=style,linewidth=1.5)
        for row in [0,1]:
            ax=axes[row,col];ax.set_xscale('log');ax.set_xlim(lo,hi)
            ax.set_xlabel('Measured throughput (Mbps, log scale)');ax.grid(alpha=.18)
            ax.xaxis.set_major_formatter(FuncFormatter(lambda x,p:f'{x:g}'))
            for ref in [10,100,1000]:ax.axvline(ref,color='#626262',alpha=.35,linestyle=':',linewidth=1)
        axes[0,col].set_title(f'{kind.title()}: full raw-speed distribution',fontsize=13)
        axes[0,col].legend(fontsize=8,loc='upper left')
        axes[1,col].set_title(f'{kind.title()}: cumulative distribution',fontsize=12)
        axes[1,col].set_ylim(0,100)
        q=summary['graph_contributors'][kind]
        axes[1,col].text(.02,.96,f"Graph contributors: P10={q['quantiles_mbps']['p10']:.2f}, "
            f"median={q['quantiles_mbps']['p50']:.2f}, P90={q['quantiles_mbps']['p90']:.2f} Mbps\n"
            f"Below 10 Mbps: {q['fraction_below_mbps']['10']:.1%}; below 100 Mbps: {q['fraction_below_mbps']['100']:.1%}",
            transform=axes[1,col].transAxes,va='top',fontsize=9,
            bbox={'facecolor':'white','edgecolor':'none','alpha':.85})
        axes[2,col].set(xlim=(0,150),xlabel='Measured throughput (Mbps, linear scale)',
            title=f'{kind.title()}: 0-150 Mbps detail (full-cohort denominator)')
        axes[2,col].grid(alpha=.18)
        for ref in [10,100]:axes[2,col].axvline(ref,color='#626262',linestyle=':',alpha=.5)
    axes[0,0].set_ylabel('Session speeds per log bin (%)')
    axes[1,0].set_ylabel('Session speeds <= x (%)')
    axes[2,0].set_ylabel('Session speeds per 2 Mbps bin (%)')
    fig.suptitle(f'{month}: measured speeds used to build the AS graphs\nDownload and upload shown separately; each session/direction counted once',fontsize=17)
    fig.supxlabel('No speed-based exclusions beyond the original finite-positive validity rule. Vertical rates are references, not cable diagnoses.\n'
                  'Grey: eligible reference; blue/orange: actual graph contributors; purple: contributors to bidirectionally high-count edges.',fontsize=10)
    fig.savefig(output/'speed_distribution.png',dpi=180)
    fig.savefig(output/'speed_distribution.svg');plt.close(fig)
    write_csv(output/'log_histogram.csv',hist_rows)


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--month',default='2026-09')
    args=parser.parse_args();started=time.monotonic()
    package=ROOT/'data/packages'/f'{args.month}-minimal';graph=ROOT/'data/graphs'/f'{args.month}-rms'
    pm=json.loads((package/'manifest.json').read_text());gm=json.loads((graph/'manifest.json').read_text())
    if pm['status']!='complete' or pm['month']!=args.month:raise ValueError('Incomplete month package')
    if [b['day'] for b in gm['batches']]!=pm['days']:raise ValueError('Graph/package date mismatch')
    if hashlib.sha256(inspect.getsource(aggregate_day).encode()).hexdigest()!=gm['policy']['aggregation_sql_sha256']:
        raise ValueError('Aggregation implementation differs from original graph producer')
    if sha256(graph/'edges.parquet')!=gm['files']['edges.parquet']['sha256']:raise ValueError('Graph snapshot mismatch')
    con=duckdb.connect();con.execute('SET threads=2');con.execute("SET memory_limit='2GB'").fetchall()
    con.from_parquet(str(graph/'edges.parquet')).create_view('graph_edges')
    n=gm['directed_edges'];target=math.ceil(n*.25)
    cutoff=con.execute('SELECT sample_count FROM graph_edges ORDER BY sample_count DESC LIMIT 1 OFFSET ?',[target-1]).fetchall()[0][0]
    con.execute('''CREATE TEMP TABLE high_arcs AS SELECT a.src_asn,a.dst_asn FROM graph_edges a JOIN graph_edges b
        ON a.src_asn=b.dst_asn AND a.dst_asn=b.src_asn WHERE a.sample_count>=? AND b.sample_count>=?''',[cutoff,cutoff]).fetchall()
    chunks={cohort:{d:[] for d in DIRECTIONS} for cohort in COHORTS};daily=[];edge_sample_counts={d:0 for d in DIRECTIONS}
    source_hashes={}
    for day in pm['days']:
        names=[f'sessions/day={day}/data.parquet',f'paths/day={day}/data.parquet']
        for name in names:
            observed=sha256(package/name)
            if observed!=pm['files'][name]['sha256']:raise ValueError('Source checksum mismatch: '+name)
            source_hashes[name]=observed
        con.from_parquet(str(package/names[0]),hive_partitioning=False).create_view('s',replace=True)
        con.from_parquet(str(package/names[1]),hive_partitioning=False).create_view('p',replace=True)
        eligible=con.execute('SELECT download_mbps,upload_mbps FROM s WHERE analysis_eligible').fetchnumpy()
        for d in DIRECTIONS:chunks['all_eligible'][d].append(eligible[d+'_mbps'])
        _,_,stage=aggregate_day(con)
        for d,count in con.execute('SELECT speed_kind,count(*) FROM samples GROUP BY speed_kind').fetchall():edge_sample_counts[d]+=count
        con.execute('''CREATE OR REPLACE TEMP TABLE session_speeds AS SELECT a.session_id,a.speed_kind,a.speed,
            bool_or(h.src_asn IS NOT NULL) high_count
            FROM samples a LEFT JOIN high_arcs h USING(src_asn,dst_asn)
            GROUP BY a.session_id,a.speed_kind,a.speed''').fetchall()
        grouped=con.execute('SELECT speed_kind,speed,high_count FROM session_speeds').fetchnumpy()
        row={'day':day,'all_eligible_sessions':len(eligible['download_mbps']),'edge_speed_samples':stage['samples']}
        for d in DIRECTIONS:
            mask=grouped['speed_kind']==d;v=grouped['speed'][mask];high=grouped['speed'][mask&grouped['high_count']]
            chunks['graph_contributors'][d].append(v);chunks['high_count_graph_contributors'][d].append(high)
            row[d+'_graph_sessions']=len(v);row[d+'_high_count_graph_sessions']=len(high)
        daily.append(row);print(f"{day}: graph download/upload={row['download_graph_sessions']:,}/{row['upload_graph_sessions']:,}",flush=True)
    values={cohort:{d:np.concatenate(parts) for d,parts in kinds.items()} for cohort,kinds in chunks.items()}
    if len(values['all_eligible']['download'])!=pm['eligible_sessions']:raise ValueError('Eligible count mismatch')
    if sum(edge_sample_counts.values())!=gm['samples']:raise ValueError('Graph sample count mismatch')
    expected=con.execute('SELECT sum(download_count),sum(upload_count) FROM graph_edges').fetchall()[0]
    if tuple(edge_sample_counts[d] for d in DIRECTIONS)!=expected:raise ValueError('Graph direction count mismatch')
    summary={cohort:{d:stats(v) for d,v in kinds.items()} for cohort,kinds in values.items()}
    output=ROOT/'results'/f'graph_speed_distribution_{args.month}';output.mkdir(parents=True,exist_ok=True)
    write_csv(output/'daily_coverage.csv',daily)
    write_csv(output/'speed_summary.csv',[{'cohort':cohort,'direction':d,'n':s['n'],
        **s['quantiles_mbps'],'mean_mbps':s['mean_mbps'],'rms_mbps':s['rms_mbps'],
        **{'fraction_below_'+key+'_mbps':v for key,v in s['fraction_below_mbps'].items()},
        'min_mbps':s['min_mbps'],'max_mbps':s['max_mbps']} for cohort,kinds in summary.items() for d,s in kinds.items()])
    plot(values,summary,output,args.month)
    report={'month':args.month,'days':pm['days'],'paired_sessions':pm['sessions'],'eligible_sessions':pm['eligible_sessions'],
        'graph_edge_samples_reproduced':edge_sample_counts,'high_count_cutoff_both_directions':cutoff,
        'definitions':{'unit':'One original session speed per direction within cohort, not one observation per traversed AS edge.',
            'all_eligible':'All saved analysis_eligible sessions, plotted as a reference.',
            'graph_contributors':'Eligible session/directions contributing at least one sample under the exact original RMS-graph rule.',
            'high_count_graph_contributors':'Graph-contributing session/directions with at least one edge whose two directed counts both meet the top-quartile threshold, including zero-difference pairs.',
            'speeds':'Original download_mbps/upload_mbps, not graph RMS weights. No additional low-speed filtering.',
            'direction_availability':'The two speeds of an eligible session can have different graph coverage. Each side uses its own contributor denominator.',
            'display':'Full-range log histogram/CDF; 0-150 Mbps linear zoom retains full-cohort denominators. CDF renders up to 4001 exact order statistics.',
            'limitations':'End-to-end speed alone cannot identify whether the limiting element is a cable, Wi-Fi, access contract, endpoint or network path.'},
        'summary':summary,'source_files_sha256':source_hashes,'graph_manifest_sha256':sha256(graph/'manifest.json'),
        'producer_sha256':sha256(Path(__file__)),'seconds':round(time.monotonic()-started,3)}
    (output/'report.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n')
    lines=[f'# {args.month} 建图测速的原始速度分布', '',
        '上下载分别展示；每个 cohort 内，每个 session 的每个方向只计一次，不按路径长度或经过边数重复计入。'
        '图中是测速原始 Mbps，而非边的 RMS。没有新增速度阈值筛选。', '',
        f'来源为 {pm["sessions"]:,} 个配对 session，其中有效分析 session {pm["eligible_sessions"]:,} 个。'
        f'重建了原图全部 {gm["samples"]:,} 个边速度样本以确认纳入口径；分布绘图对其按 session/direction 去重。', '',
        '## 分位数及低速占比', '',
        '| 范围 | 方向 | 测速数 | P10 | 中位数 | P90 | P99 | <10 Mbps | <100 Mbps |',
        '|---|---|---:|---:|---:|---:|---:|---:|---:|']
    for cohort in COHORTS:
        for d in DIRECTIONS:
            s=summary[cohort][d];q=s['quantiles_mbps']
            lines.append(f'| {cohort} | {d} | {s["n"]:,} | {q["p10"]:.3f} | {q["p50"]:.3f} | {q["p90"]:.3f} | {q["p99"]:.3f} | '
                f'{s["fraction_below_mbps"]["10"]:.2%} | {s["fraction_below_mbps"]["100"]:.2%} |')
    lines += ['', '## 读图与解释', '',
        '- 灰线：全部有效 session；蓝/橙线：实际贡献建图测速；紫线：向双向 count≥26 的边贡献测速。最后一组仍按 session/direction 去重，既不是 AS 对等权也不是边样本重复加权。',
        '- 前两行展示完整速度范围，横轴为对数；最后一行放大 0–150 Mbps，分母仍是该组的全部测速，不是低速组内重新归一化。10/100/1000 Mbps 仅为参考刻度。',
        '- 某个速率附近的堆积可以作为限速/瓶颈的线索，但不能据此诊断墙内网线。低速也可能来自 Wi-Fi、套餐、设备、服务器、跨网路径及测量条件。',
        '- 低速不是自动无效数据：研究端到端用户体验时它本身有意义；研究 AS 互联能力时，则可能代表不在该 AS 边上的其他瓶颈。',
        '- 高 count 不意味着独立设备多：同一个低速出口重复测速仍可能贡献很多次数。要评估它对图的影响，需按端点、客户端网络、站点/日期分层，检查集中贡献者；不能只删除全部低于100 Mbps的样本。',
        '- 本次没有确认任何具体网线故障，也没有更改原图或把低速值当 outlier 删除。', '',
        '[M-Lab NDT 的官方测量定义](https://www.measurementlab.net/tests/ndt/)：单流端到端 bulk-transport 表现，不是逐 AS 边的链路容量。', '',
        '![原始上下载测速分布](speed_distribution.png)', '',
        '## 复现', '',f'```bash\nMPLCONFIGDIR=/tmp/symas-mpl .venv/bin/python -m graph.plot_graph_speed_distribution --month {args.month}\n```', '',
        '`speed_summary.csv` / `report.json`：完整统计；`daily_coverage.csv`：逐日覆盖；`log_histogram.csv`：全范围分箱；PNG/SVG 可用于查看。', '']
    (output/'report.md').write_text('\n'.join(lines));con.close()
    print(json.dumps({'output':str(output),'seconds':report['seconds'],'summary':summary},indent=2),flush=True)


if __name__=='__main__':main()
