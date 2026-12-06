"""Compare September RMS residual graphs over three ten-day periods, CPU only.

OPENBLAS_NUM_THREADS=2 .venv/bin/python -m graph.analyze_as_temporal_stability
"""
import argparse
from collections import defaultdict
from datetime import date
import hashlib
import inspect
import itertools
import json
import math
from pathlib import Path
import time

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from scipy.stats import spearmanr

from graph.analyze_as_graph import sha256
from graph.analyze_as_edge_bias import select_pairs
from graph.build_as_rms_graph import aggregate_day
from graph.build_as_residual_graph import make_residual,analyze_graph,write_csv
from graph.analyze_as_hodge import decompose,save_scope

ROOT=Path(__file__).resolve().parents[1]
PERIODS=('01-10','11-20','21-30')
EPSILON=1e-9


def period_index(day):
    if not isinstance(day,str) or len(day)!=10:raise ValueError('Expected YYYY-MM-DD')
    d=date.fromisoformat(day)
    if d.year!=2026 or d.month!=9:raise ValueError('Expected September 2026')
    return (d.day-1)//10


def pool_edges(batches):
    """Pool sufficient statistics; never average individual RMS values."""
    acc={}
    for batch in batches:
        seen=set()
        for e in batch:
            a,b=int(e['src_asn']),int(e['dst_asn'])
            key=(a,b);n=int(e['sample_count']);ss=float(e['sum_sq'])
            if key in seen or a==b:raise ValueError('Duplicate or self arc in batch')
            seen.add(key)
            if n<=0 or not math.isfinite(ss) or ss<=0:raise ValueError('Invalid accumulator')
            if n!=e['download_count']+e['upload_count']:raise ValueError('Sample kinds disagree')
            if key not in acc:acc[key]=dict(src_asn=a,dst_asn=b,sum_sq=0.,sample_count=0,download_count=0,upload_count=0)
            for c in ('sum_sq','sample_count','download_count','upload_count'):acc[key][c]+=e[c]
    rows=[]
    for key,r in sorted(acc.items()):
        rows.append({**r,'weight_mbps':math.sqrt(r['sum_sq']/r['sample_count'])})
    return rows


def qualifying_pairs(edges,cutoff):
    by_arc={(e['src_asn'],e['dst_asn']):e for e in edges}
    if len(by_arc)!=len(edges):raise ValueError('Duplicate input arcs')
    result={}
    for a,b in sorted(by_arc):
        if a>=b or (b,a) not in by_arc:continue
        ab,ba=by_arc[a,b],by_arc[b,a]
        if min(ab['sample_count'],ba['sample_count'])<cutoff:continue
        x,y=[math.sqrt(e['sum_sq']/e['sample_count']) for e in (ab,ba)]
        result[a,b]=dict(asn_a=a,asn_b=b,rms_ab_mbps=x,rms_ba_mbps=y,
            count_ab=ab['sample_count'],count_ba=ba['sample_count'],
            download_count_ab=ab['download_count'],upload_count_ab=ab['upload_count'],
            download_count_ba=ba['download_count'],upload_count_ba=ba['upload_count'],
            min_count=min(ab['sample_count'],ba['sample_count']),
            signed_gap_mbps=x-y,signed_normalized_gap=(x-y)/(x+y),normalized_gap=abs(x-y)/(x+y))
    return result


def common_pair_keys(graphs):
    return sorted(set.intersection(*(set(g) for g in graphs))) if graphs else []


def signal(pairs):
    rows=[pairs[k] for k in sorted(pairs)]
    delta=np.array([r['rms_ab_mbps']-r['rms_ba_mbps'] for r in rows])
    scaled=np.array([(r['rms_ab_mbps']-r['rms_ba_mbps'])/(r['rms_ab_mbps']+r['rms_ba_mbps']) for r in rows])
    sign=np.where(abs(delta)<=EPSILON,0,np.sign(delta)).astype(int)
    return delta,scaled,sign


def correlation(x,y,rank=True):
    if len(x)<2 or np.ptp(x)==0 or np.ptp(y)==0:return None
    value=float(spearmanr(x,y).statistic if rank else np.corrcoef(x,y)[0,1])
    return value if math.isfinite(value) else None


def compare_pairs(a,b):
    if set(a)!=set(b):raise ValueError('Compare the same AS pairs; missing is not zero')
    da,sa,oa=signal(a);db,sb,ob=signal(b)
    resolved=(oa!=0)&(ob!=0);same=(oa==ob)&resolved
    norm=np.linalg.norm(da)*np.linalg.norm(db)
    return dict(pairs=len(a),direction_resolved_pairs=int(resolved.sum()),
        same_direction_pairs=int(same.sum()),opposite_direction_pairs=int((resolved&~same).sum()),
        tie_in_either_period_pairs=int((~resolved).sum()),
        direction_agreement=float(same.sum()/resolved.sum()) if resolved.any() else None,
        signed_gap_spearman=correlation(da,db),signed_normalized_gap_spearman=correlation(sa,sb),
        signed_gap_cosine=float(da@db/norm) if norm else None,
        normalized_signal_mean_absolute_change=float(np.mean(abs(sa-sb))) if len(a) else None)


def fixed_node_scores(pairs):
    acc=defaultdict(lambda:dict(fixed_degree=0,out_weight_mbps=0.,in_weight_mbps=0.))
    for a,b in sorted(pairs):
        p=pairs[a,b];d=p['rms_ab_mbps']-p['rms_ba_mbps']
        acc[a]['fixed_degree']+=1;acc[b]['fixed_degree']+=1
        src,dst=(a,b) if d>=0 else (b,a)
        acc[src]['out_weight_mbps']+=abs(d);acc[dst]['in_weight_mbps']+=abs(d)
    return [dict(asn=a,**r,net_out_mbps=r['out_weight_mbps']-r['in_weight_mbps'],
                 net_per_fixed_edge_mbps=(r['out_weight_mbps']-r['in_weight_mbps'])/r['fixed_degree'])
            for a,r in sorted(acc.items())]


def compare_rankings(a,b,min_degree=5):
    aa={r['asn']:r for r in a};bb={r['asn']:r for r in b}
    if set(aa)!=set(bb):raise ValueError('Rankings must use fixed node support')
    keys=[k for k in aa if aa[k]['fixed_degree']>=min_degree and bb[k]['fixed_degree']>=min_degree]
    score=lambda rows,k:rows[k]['net_per_fixed_edge_mbps']
    x=np.array([score(aa,k) for k in keys]);y=np.array([score(bb,k) for k in keys])
    first=sorted(keys,key=lambda k:(-score(aa,k),k));second=sorted(keys,key=lambda k:(-score(bb,k),k))
    n=min(10,len(keys));top1,top2=set(first[:n]),set(second[:n]);bottom1,bottom2=set(first[-n:]),set(second[-n:])
    return dict(ranked_nodes=len(keys),minimum_fixed_degree=min_degree,score_spearman=correlation(x,y),
                top_k=n,top_overlap=len(top1&top2),bottom_overlap=len(bottom1&bottom2),
                top_jaccard=len(top1&top2)/len(top1|top2) if n else None,
                bottom_jaccard=len(bottom1&bottom2)/len(bottom1|bottom2) if n else None)


def jaccard(a,b):
    a,b=set(a),set(b)
    return len(a&b)/len(a|b) if a or b else None


def gather_daily(package,monthly,folder):
    manifest=json.loads((package/'manifest.json').read_text())
    original=json.loads((monthly/'manifest.json').read_text())
    dates=[f'2026-09-{i:02}' for i in range(1,31)]
    digest=sha256(package/'manifest.json')
    if manifest['status']!='complete' or manifest['days']!=dates or [b['day'] for b in original['batches']]!=dates:
        raise ValueError('Require exact complete September coverage')
    function_digest=hashlib.sha256(inspect.getsource(aggregate_day).encode()).hexdigest()
    if function_digest!=original['policy']['aggregation_sql_sha256']:
        raise ValueError('Daily aggregation code differs from original graph')
    if any(original['policy']['config'][k]!=manifest['config'][k] for k in original['policy']['config']):
        raise ValueError('Monthly graph configuration mismatch')
    info=original['files']['edges.parquet']
    if sha256(monthly/'edges.parquet')!=info['sha256']:raise ValueError('Monthly edge snapshot checksum mismatch')
    con=duckdb.connect();con.execute('SET threads=2');con.execute("SET memory_limit='2GB'")
    all_rows=[];node_rows=[];daily=[];verified=0
    for day,batch in zip(dates,original['batches']):
        names=[f'sessions/day={day}/data.parquet',f'paths/day={day}/data.parquet',f'audit/day={day}/source_manifest.json']
        for name in names:
            info=manifest['files'][name];p=package/name
            if p.stat().st_size!=info['bytes'] or sha256(p)!=info['sha256']:
                raise ValueError('Changed source '+name)
            verified+=1
        fingerprints={name:manifest['files'][name]['sha256'] for name in names}
        signature=hashlib.sha256(json.dumps(fingerprints,sort_keys=True).encode()).hexdigest()
        if signature!=batch['input_signature'] or batch['summary']['source_manifest_sha256']!=digest:
            raise ValueError('Original graph and source provenance disagree')
        con.from_parquet(str(package/names[0]),hive_partitioning=False).create_view('s',replace=True)
        con.from_parquet(str(package/names[1]),hive_partitioning=False).create_view('p',replace=True)
        nodes,rows,stats=aggregate_day(con)
        if any(stats[k]!=batch['summary'][k] for k in stats):raise ValueError('Daily summary mismatch '+day)
        all_rows.extend(dict(day=day,period=PERIODS[period_index(day)],**r) for r in rows)
        node_rows.extend(dict(day=day,asn=n) for n in nodes)
        daily.append(dict(day=day,**stats));print(day+': '+str(stats['samples'])+' observations',flush=True)
    con.close()
    monthly_rows=pq.ParquetFile(monthly/'edges.parquet').read().to_pylist()
    # Independent graph reconstruction check: aggregate all daily sufficient statistics back to the original month.
    rebuilt=pool_edges([[{k:v for k,v in r.items() if k not in ('day','period')} for r in all_rows if r['day']==day] for day in dates])
    expected={(r['src_asn'],r['dst_asn']):r for r in monthly_rows}
    if len(rebuilt)!=len(expected):raise ValueError('Rebuilt month has different arcs')
    max_error=0.
    for r in rebuilt:
        e=expected[r['src_asn'],r['dst_asn']]
        for key in ('sample_count','download_count','upload_count'):
            if r[key]!=e[key]:raise ValueError('Rebuilt monthly count mismatch')
        error=abs(r['sum_sq']-e['sum_sq'])/max(e['sum_sq'],1.)
        max_error=max(max_error,error)
        if error>1e-11:raise ValueError('Rebuilt monthly squared-speed mismatch')
    pq.write_table(pa.Table.from_pylist(all_rows),folder/'daily_edges.parquet',compression='zstd')
    pq.write_table(pa.Table.from_pylist(node_rows),folder/'daily_nodes.parquet',compression='zstd')
    return all_rows,daily,monthly_rows,dict(source_manifest_sha256=digest,
        source_graph_manifest_sha256=sha256(monthly/'manifest.json'),source_edges_sha256=original['files']['edges.parquet']['sha256'],
        verified_source_files=verified,aggregation_code_sha256=function_digest,
        monthly_reconciliation=dict(arcs=len(rebuilt),samples=sum(r['sample_count'] for r in rebuilt),
                                    counts_match=True,max_sum_sq_relative_error=max_error))


def structure_sensitivity(nodes,edges):
    variants={'numerical_ties_removed':[e for e in edges if e['weight_mbps']>EPSILON],
              'residual_gt_1_mbps':[e for e in edges if e['weight_mbps']>1],
              'normalized_gap_ge_005':[e for e in edges if e['normalized_gap']>=.05]}
    return {name:analyze_graph(nodes,subset)[0] for name,subset in variants.items()}


def graph_scope(folder,pairs,fixed_hodge=False):
    folder.mkdir(parents=True,exist_ok=True)
    nodes,edges,cancel=make_residual(list(pairs.values()))
    structure,node_rows,weak,sccs=analyze_graph(nodes,edges)
    pq.write_table(pa.Table.from_pylist(list(pairs.values())),folder/'pairs.parquet',compression='zstd')
    pq.write_table(pa.Table.from_pylist(edges),folder/'residual_edges.parquet',compression='zstd')
    pq.write_table(pa.Table.from_pylist(node_rows),folder/'residual_nodes.parquet',compression='zstd')
    core=set(sccs[0]['members']) if sccs and sccs[0]['nodes']>1 else set()
    result=dict(selection_pairs=len(pairs),cancellation=cancel,structure=structure,
                structure_sensitivity=structure_sensitivity(nodes,edges),
                largest_cyclic_core_asns=sorted(core))
    if fixed_hodge:
        signed=[dict(src_asn=a,dst_asn=b,weight_mbps=pairs[a,b]['rms_ab_mbps']-pairs[a,b]['rms_ba_mbps'])
                for a,b in sorted(pairs)]
        h=decompose(nodes,signed);save_scope(folder/'hodge_fixed_support',h,signed)
        result['hodge_fixed_support']=h['summary']
    return result


def artifact_files(folder):
    """Do not hash a manifest that is itself replaced after inventory creation."""
    return sorted(p for p in folder.rglob('*') if p.is_file() and p!=folder/'manifest.json')


def compare_panel(panel,min_degree=5):
    comparisons=[];scores={p:fixed_node_scores(panel[p]) for p in PERIODS}
    cores={};pruned_cores={}
    for p in PERIODS:
        nodes,edges,_=make_residual(list(panel[p].values()))
        _,_,_,scc=analyze_graph(nodes,edges)
        cores[p]=scc[0]['members'] if scc and scc[0]['nodes']>1 else []
        _,_,_,pruned=analyze_graph(nodes,[e for e in edges if e['weight_mbps']>EPSILON])
        pruned_cores[p]=pruned[0]['members'] if pruned and pruned[0]['nodes']>1 else []
    for a,b in itertools.combinations(PERIODS,2):
        comparisons.append(dict(period_a=a,period_b=b,**compare_pairs(panel[a],panel[b]),
            **compare_rankings(scores[a],scores[b],min_degree),largest_cyclic_core_jaccard=jaccard(cores[a],cores[b]),
            largest_cyclic_core_jaccard_eps_pruned=jaccard(pruned_cores[a],pruned_cores[b])))
    keys=sorted(panel[PERIODS[0]])
    signs=np.array([signal(panel[p])[2] for p in PERIODS])
    nonzero=(signs!=0).all(axis=0);same=(signs==signs[0]).all(axis=0)&nonzero
    overall=dict(pairs=len(keys),resolved_in_all_periods=int(nonzero.sum()),
        same_direction_all_three=int(same.sum()),
        all_three_direction_agreement=float(same.sum()/nonzero.sum()) if nonzero.any() else None,
        tie_in_any_period=int((~nonzero).sum()),
        largest_cyclic_core_common_asns=sorted(set.intersection(*(set(cores[p]) for p in PERIODS))))
    return comparisons,scores,overall


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--min-count',type=int,default=26)
    parser.add_argument('--min-degree',type=int,default=5)
    args=parser.parse_args()
    if min(args.min_count,args.min_degree)<1:parser.error('Positive thresholds required')
    began=time.monotonic()
    out=ROOT/'results/as_temporal_stability_2026-09';out.mkdir(parents=True,exist_ok=True)
    store=ROOT/'data/graphs/2026-09-temporal';store.mkdir(parents=True,exist_ok=True)
    rows,daily,monthly,provenance=gather_daily(ROOT/'data/packages/2026-09-minimal',ROOT/'data/graphs/2026-09-rms',store)
    _,old_selection=select_pairs(monthly,.25)
    if old_selection['count_cutoff']!=26:raise ValueError('Original top-quartile threshold changed')
    monthly_keys=set(qualifying_pairs(monthly,26))
    period_edges={p:pool_edges([[{k:v for k,v in r.items() if k not in ('day','period')}
        for r in rows if r['day']==d['day']] for d in daily if PERIODS[period_index(d['day'])]==p]) for p in PERIODS}
    natural={p:qualifying_pairs(period_edges[p],args.min_count) for p in PERIODS}
    keys=sorted(set(common_pair_keys(list(natural.values())))&monthly_keys)
    if not keys:raise ValueError('No pairs qualify in all three periods')
    panel={p:{k:natural[p][k] for k in keys} for p in PERIODS}
    scopes={};ranking_rows=[]
    for p in PERIODS:
        folder=store/p;folder.mkdir(parents=True,exist_ok=True)
        pq.write_table(pa.Table.from_pylist(period_edges[p]),folder/'rms_edges.parquet',compression='zstd')
        scopes[p]=dict(natural=graph_scope(folder/'natural',natural[p]),
                       common=graph_scope(folder/'common',panel[p],fixed_hodge=True))
    comparisons,scores,overall=compare_panel(panel,args.min_degree)
    for p in PERIODS:
        ranking_rows.extend(dict(period=p,**r) for r in scores[p])
    sensitivity=[]
    for count in sorted({10,26,50,100,args.min_count}):
        pp={p:qualifying_pairs(period_edges[p],count) for p in PERIODS}
        kk=sorted(set(common_pair_keys(list(pp.values())))&monthly_keys)
        if not kk:continue
        for gap in (0.,.05):
            subset=[k for k in kk if all(pp[p][k]['normalized_gap']>=gap for p in PERIODS)]
            if not subset:continue
            sub={p:{k:pp[p][k] for k in subset} for p in PERIODS}
            cc,_,oo=compare_panel(sub,args.min_degree)
            sensitivity.extend(dict(min_count_each_direction_each_period=count,
                min_normalized_gap_all_periods=gap,all_three_direction_agreement=oo['all_three_direction_agreement'],**r) for r in cc)
    main_gap_keys=[k for k in keys if all(panel[p][k]['normalized_gap']>=.05 for p in PERIODS)]
    gap_comparisons,gap_scores,gap_overall=compare_panel(
        {p:{k:panel[p][k] for k in main_gap_keys} for p in PERIODS},args.min_degree) if main_gap_keys else ([],{},dict(pairs=0))
    pair_rows=[]
    for k in keys:
        row=dict(asn_a=k[0],asn_b=k[1])
        for p in PERIODS:
            q=panel[p][k]
            for name in ('count_ab','count_ba','rms_ab_mbps','rms_ba_mbps','signed_gap_mbps','signed_normalized_gap','normalized_gap'):
                row[f'{p}_{name}']=q[name]
        signs=[int(signal({k:panel[p][k]})[2][0]) for p in PERIODS]
        row['same_nonzero_direction_all_periods']=len(set(signs))==1 and signs[0]!=0
        row['tie_in_any_period']=0 in signs
        row['normalized_gap_ge_005_all_periods']=k in set(main_gap_keys)
        pair_rows.append(row)
    write_csv(out/'daily_coverage.csv',daily);write_csv(out/'pair_comparisons.csv',comparisons)
    write_csv(out/'common_pairs.csv',pair_rows);write_csv(out/'node_scores.csv',ranking_rows)
    write_csv(out/'threshold_sensitivity.csv',sensitivity)
    top_bottom=[]
    for p in PERIODS:
        eligible=sorted((r for r in scores[p] if r['fixed_degree']>=args.min_degree),
                        key=lambda r:(-r['net_per_fixed_edge_mbps'],r['asn']))
        for label,subset in [('top',eligible[:5]),('bottom',list(reversed(eligible[-5:])) )]:
            top_bottom.extend(dict(period=p,side=label,rank=i+1,**r) for i,r in enumerate(subset))
    write_csv(out/'top_bottom5.csv',top_bottom)
    report=dict(month='2026-09',periods=list(PERIODS),settings=vars(args),provenance=provenance,
        definitions=dict(minimum_count='Both measured directions separately in EACH period; count is dedup session/arc/speed-kind observations.',
            primary_panel='Original monthly two-sided count>=26 pairs; also two-sided period count meets configured cutoff in ALL THREE periods.',
            ranking_score='(sum outgoing residual weights - sum incoming residual weights) / fixed undirected common-pair degree; equal-speed pairs count as zero-signal neighbors.',
            direction='Canonical a<b; sign(RMS_ab-RMS_ba). |difference|<=1e-9 Mbps is tied for agreement only.',
            hodge='Fixed common undirected support including exactly tied pairs; signal is signed RMS_ab-RMS_ba. Each unweighted triangle is filled.',
            limitation='End-to-end pooled throughputs, not AS link capacity; session/endpoint/server composition may differ across periods. Descriptive reproducibility, not causal or uncertainty inference.'),
        monthly_qualifying_pairs=len(monthly_keys),scopes=scopes,comparisons=comparisons,overall=overall,
        meaningful_gap=dict(comparisons=gap_comparisons,overall=gap_overall),threshold_sensitivity=sensitivity,
        top_bottom=top_bottom,script_sha256=sha256(Path(__file__)),
        module_sha256={name:sha256(ROOT/'src'/name) for name in
            ('report_as_temporal_stability.py','build_as_rms_graph.py','build_as_residual_graph.py',
             'analyze_as_hodge.py','analyze_as_graph.py','analyze_as_edge_bias.py')},
        seconds=round(time.monotonic()-began,2))
    files=artifact_files(store)
    report['graph_artifact_sha256']={str(p.relative_to(ROOT)):sha256(p) for p in files}
    (out/'report.json').write_text(json.dumps(report,indent=2,ensure_ascii=False,allow_nan=False)+'\n')
    (store/'manifest.json').write_text(json.dumps(dict(status='complete',**{k:report[k] for k in
        ('month','periods','settings','provenance','definitions','graph_artifact_sha256')}),indent=2,ensure_ascii=False)+'\n')
    from graph.report_as_temporal_stability import write_report,plot
    write_report(report,out);plot(report,out,panel,scores)
    print(json.dumps(dict(comparisons=comparisons,overall=overall,meaningful_gap=report['meaningful_gap'],seconds=report['seconds']),indent=2),flush=True)


if __name__=='__main__':main()
