"""Conditional random-direction controls, CPU only; no source graph mutation.

OPENBLAS_NUM_THREADS=2 MPLCONFIGDIR=/tmp/symas-mpl .venv/bin/python -m graph.analyze_as_random_control
"""
import argparse
import importlib.metadata
import itertools
import json
import math
from pathlib import Path
import time
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from scipy.sparse import csr_matrix
from scipy.sparse.csgraph import connected_components
from scipy.stats import rankdata

from graph.analyze_as_graph import sha256
from graph.build_as_residual_graph import write_csv

ROOT=Path(__file__).resolve().parents[1]
PERIODS=('01-10','11-20','21-30')
EPSILON=1e-9
ENERGIES=('gradient','curl','harmonic')


def projection_bases(B,C):
    def basis(A):
        if not A.shape[1]:return np.zeros((A.shape[0],0))
        u,s,_=np.linalg.svd(A,full_matrices=False)
        rank=int(np.sum(s>s[0]*1e-12)) if len(s) and s[0] else 0
        return u[:,:rank]
    gradient,curl=basis(B),basis(C.T)
    if np.max(abs(gradient.T@curl),initial=0)>1e-9:raise ValueError('Subspaces not orthogonal')
    return gradient,curl


def hodge_fractions(flow,bases):
    flow=np.asarray(flow,dtype=float)
    if flow.ndim!=2 or not np.isfinite(flow).all():raise ValueError('Expected finite row-wise edge signals')
    total=np.sum(flow**2,axis=1)
    if np.any(total<=0):raise ValueError('No fractions for a zero signal')
    g,c=[np.sum((flow@q)**2,axis=1)/total for q in bases]
    h=1-g-c
    if np.min(h)<-1e-9:raise ValueError('Invalid energy partition')
    return np.column_stack([g,np.maximum(c,0),np.maximum(h,0)])


def analytical_expectation(y,bases):
    sq=np.asarray(y)**2
    if sq.sum()<=0:raise ValueError('Zero signal')
    g,c=[float(sq@np.sum(q*q,axis=1)/sq.sum()) for q in bases]
    return np.array([g,c,max(0.,1-g-c)])


def directed_stats(n,src,dst,y):
    mask=abs(y)>EPSILON
    a=np.where(y[mask]>0,src[mask],dst[mask]);b=np.where(y[mask]>0,dst[mask],src[mask])
    adj=csr_matrix((np.ones(len(a)),(a,b)),shape=(n,n))
    _,labels=connected_components(adj,directed=True,connection='strong')
    counts=np.bincount(labels,minlength=1)
    cyclic=counts[labels]>1
    return dict(largest_scc_nodes=int(counts.max()),nodes_in_cyclic_sccs=int(cyclic.sum()),
                edges_in_cyclic_sccs=int(np.sum((labels[a]==labels[b])&cyclic[a])))


def batch_agreements(flow):
    signs=np.where(abs(flow)<=EPSILON,0,np.sign(flow))
    resolved=(signs!=0).all(axis=1)
    if np.any(resolved.sum(axis=1)==0):raise ValueError('No all-period direction-resolved pairs')
    same=(signs==signs[:,[0],:]).all(axis=1)&resolved
    result={'all_three_direction_agreement':same.sum(axis=1)/resolved.sum(axis=1)}
    for a,b in itertools.combinations(range(3),2):
        mask=(signs[:,a,:]!=0)&(signs[:,b,:]!=0)
        result[f'direction_agreement_{PERIODS[a]}__{PERIODS[b]}']=np.sum((signs[:,a,:]==signs[:,b,:])&mask,axis=1)/mask.sum(axis=1)
    return result


def temporal_agreements(y):
    return {k:float(v[0]) for k,v in batch_agreements(np.asarray(y)[None,:,:]).items()}


def row_spearman(x,y):
    a=rankdata(x,axis=1);b=rankdata(y,axis=1)
    a-=a.mean(axis=1,keepdims=True);b-=b.mean(axis=1,keepdims=True)
    denom=np.sqrt(np.sum(a*a,axis=1)*np.sum(b*b,axis=1))
    if np.any(denom==0):raise ValueError('Undefined constant node ranking')
    return np.sum(a*b,axis=1)/denom


def temporal_metrics(flow,B,degree_min=5):
    out=batch_agreements(flow)
    degree=np.sum(abs(B),axis=0);keep=degree>=degree_min
    if keep.sum()<2:raise ValueError('Insufficient eligible nodes')
    scores=[(flow[:,i,:]@B[:,keep])/degree[keep] for i in range(3)]
    values=[]
    for a,b in itertools.combinations(range(3),2):
        rho=row_spearman(scores[a],scores[b]);values.append(rho)
        out[f'node_rank_spearman_{PERIODS[a]}__{PERIODS[b]}']=rho
    out['mean_node_rank_spearman']=np.mean(values,axis=0)
    return out


def null_summary(observed,values):
    values=np.asarray(values,dtype=float)
    if not len(values) or not np.isfinite(values).all() or not math.isfinite(observed):raise ValueError('Invalid comparison')
    # Roundoff tolerance only for deterministic projection ties, not an effect threshold.
    tol=1e-12*max(1.,abs(observed))
    lo=(1+np.sum(values<=observed+tol))/(len(values)+1)
    hi=(1+np.sum(values>=observed-tol))/(len(values)+1)
    return dict(observed=float(observed),null_mean=float(values.mean()),null_sd=float(values.std(ddof=1)) if len(values)>1 else 0.,
        null_median=float(np.median(values)),null_reference_95=np.quantile(values,[.025,.975]).tolist(),
        p_lower=float(lo),p_upper=float(hi),p_two_sided=min(1.,2*min(float(lo),float(hi))),draws=len(values))


def holm_adjust(pvalues):
    p=np.asarray(pvalues,dtype=float);order=np.argsort(p);n=len(p)
    adjusted=np.minimum(1.,np.maximum.accumulate(p[order]*(n-np.arange(n))))
    out=np.empty(n);out[order]=adjusted
    return out


def load_sources():
    temporal=ROOT/'results/as_temporal_stability_2026-09/report.json'
    old_hodge=ROOT/'results/as_hodge_2026-09_top25/report.json'
    t=json.loads(temporal.read_text());h=json.loads(old_hodge.read_text())
    store=ROOT/'data/graphs/2026-09-temporal'
    residual=ROOT/'data/graphs/2026-09-residual-top25'
    manifest=json.loads((residual/'manifest.json').read_text())
    if sha256(residual/'manifest.json')!=h['source_manifest_sha256']:raise ValueError('Monthly Hodge source changed')
    for name in ('nodes.parquet','edges.parquet'):
        if sha256(residual/name)!=manifest['files'][name]['sha256']:raise ValueError('Monthly residual source changed')
    for name,digest in t['graph_artifact_sha256'].items():
        if sha256(ROOT/name)!=digest:raise ValueError('Temporal source changed: '+name)
    verified=[]
    for name,info in h['files']['whole_graph'].items():
        p=residual/'hodge/whole_graph'/name
        if sha256(p)!=info['sha256']:raise ValueError('Monthly Hodge artifact changed')
        verified.append(str(p.relative_to(ROOT)))
    def scope(name,path,summary):
        data=np.load(path)
        B,C,y,asns=[data[k] for k in ('B','C','y','asns')]
        if not np.all(np.sum(abs(B),axis=1)==2) or np.max(abs(C@B),initial=0)>1e-12:
            raise ValueError('Invalid incidence operators')
        bases=projection_bases(B,C)
        fractions=hodge_fractions(y[None,:],bases)[0]
        for i,key in enumerate(ENERGIES):
            if not np.isclose(fractions[i],summary['energy_fractions'][key],atol=1e-10):
                raise ValueError('Projection does not reproduce original Hodge result')
        return dict(name=name,B=B,C=C,y=y,asns=asns,bases=bases,src=np.argmax(B,axis=1),dst=np.argmin(B,axis=1),
            expected=analytical_expectation(y,bases),observed_energy=fractions,
            operator_source=str(path.relative_to(ROOT)))
    monthly=scope('monthly',residual/'hodge/whole_graph/operators.npz',h['scopes']['whole_graph'])
    periods=[scope(p,store/p/'common/hodge_fixed_support/operators.npz',t['scopes'][p]['common']['hodge_fixed_support']) for p in PERIODS]
    for s in periods[1:]:
        if not all(np.array_equal(s[k],periods[0][k]) for k in ('B','C','asns')):raise ValueError('Temporal support is not fixed')
    actual=temporal_metrics(np.stack([s['y'] for s in periods])[None,:,:],periods[0]['B'])
    if not np.isclose(actual['all_three_direction_agreement'][0],t['overall']['all_three_direction_agreement']):
        raise ValueError('Temporal agreement failed reproduction')
    for c in t['comparisons']:
        key=f"node_rank_spearman_{c['period_a']}__{c['period_b']}"
        if not np.isclose(actual[key][0],c['score_spearman']):raise ValueError('Node ranks failed reproduction')
    return monthly,periods,dict(temporal_report_sha256=sha256(temporal),monthly_hodge_report_sha256=sha256(old_hodge),
        source_manifest_sha256=sha256(residual/'manifest.json'),temporal_artifacts_verified=len(t['graph_artifact_sha256']),
        monthly_hodge_artifacts_verified=verified,monthly_selection=manifest['selection'],
        monthly_original_largest_scc_nodes=manifest['structure']['largest_strong_component_nodes'],
        temporal_pairs=t['overall']['pairs'],
        temporal_direction_resolved_pairs=t['overall']['resolved_in_all_periods'],
        temporal_same_direction_all_three=t['overall']['same_direction_all_three'],
        temporal_tie_in_any_period=t['overall']['tie_in_any_period'],
        ranked_nodes=t['comparisons'][0]['ranked_nodes']),actual


def empty_static(draws):
    return {key:np.empty(draws,dtype=float) for key in (*ENERGIES,'largest_scc_nodes','nodes_in_cyclic_sccs','edges_in_cyclic_sccs')}


def fill_static(s,flow,start,values):
    end=start+len(flow)
    fractions=hodge_fractions(flow,s['bases'])
    for j,key in enumerate(ENERGIES):values[key][start:end]=fractions[:,j]
    for i,y in enumerate(flow):
        st=directed_stats(len(s['asns']),s['src'],s['dst'],y)
        for key,value in st.items():values[key][start+i]=value


def run_random(monthly,periods,draws,seed,batch_size,private):
    monthly_rng,ind_rng,shared_rng=[np.random.default_rng(seq) for seq in np.random.SeedSequence(seed).spawn(3)]
    scopes=[monthly,*periods];static={s['name']:empty_static(draws) for s in scopes}
    m=len(monthly['y']);k=len(periods[0]['y'])
    bits_month=np.empty((draws,(m+7)//8),dtype=np.uint8)
    bits_ind=np.empty((draws,3,(k+7)//8),dtype=np.uint8)
    bits_shared=np.empty((draws,(k+7)//8),dtype=np.uint8)
    temporal={};shared={}
    y_period=np.stack([s['y'] for s in periods])
    for start in range(0,draws,batch_size):
        end=min(draws,start+batch_size);size=end-start
        b=monthly_rng.integers(0,2,size=(size,m),dtype=np.int8)
        bits_month[start:end]=np.packbits(b,axis=-1,bitorder='little')
        fill_static(monthly,monthly['y']*(1-2*b),start,static['monthly'])
        b=ind_rng.integers(0,2,size=(size,3,k),dtype=np.int8)
        bits_ind[start:end]=np.packbits(b,axis=-1,bitorder='little')
        flow=y_period[None,:,:]*(1-2*b)
        for i,s in enumerate(periods):fill_static(s,flow[:,i,:],start,static[s['name']])
        for key,value in temporal_metrics(flow,periods[0]['B']).items():
            if key not in temporal:temporal[key]=np.empty(draws)
            temporal[key][start:end]=value
        b=shared_rng.integers(0,2,size=(size,k),dtype=np.int8)
        bits_shared[start:end]=np.packbits(b,axis=-1,bitorder='little')
        flow=y_period[None,:,:]*(1-2*b[:,None,:])
        for key,value in temporal_metrics(flow,periods[0]['B']).items():
            if key not in shared:shared[key]=np.empty(draws)
            shared[key][start:end]=value
        if start==0 or end==draws or end%2048==0:print(f'Random draws: {end}/{draws}',flush=True)
    expected=temporal_agreements(y_period)
    for key,value in expected.items():
        if not np.allclose(shared[key],value,atol=1e-12):raise ValueError('Shared flip violated temporal invariance')
    np.savez_compressed(private/'flip_masks.npz',monthly=bits_month,independent=bits_ind,shared=bits_shared,
                        monthly_edges=m,temporal_edges=k,bitorder=np.array('little'))
    all_rows=[]
    for s in scopes:
        table=pa.table(dict(draw=np.arange(draws),**static[s['name']]))
        pq.write_table(table,private/f"null_static_{s['name']}.parquet",compression='zstd')
    for name,rows in [('independent',temporal),('shared',shared)]:
        pq.write_table(pa.table(dict(draw=np.arange(draws),**rows)),private/f'null_temporal_{name}.parquet',compression='zstd')
    return static,temporal,shared


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--draws',type=int,default=10000);p.add_argument('--seed',type=int,default=395)
    p.add_argument('--batch-size',type=int,default=256)
    args=p.parse_args()
    if args.draws<100 or args.batch_size<1:p.error('At least100draws and positive batch size required')
    began=time.monotonic()
    out=ROOT/'results/as_random_control_2026-09';out.mkdir(parents=True,exist_ok=True)
    private=ROOT/'data/analysis/as_random_control_2026-09';private.mkdir(parents=True,exist_ok=True)
    monthly,periods,provenance,actual_temporal=load_sources()
    print('Sources verified; original metrics reproduced',flush=True)
    static,temporal,shared=run_random(monthly,periods,args.draws,args.seed,args.batch_size,private)
    static_comparisons=[];temporal_comparisons=[];scope_info={}
    for s in [monthly,*periods]:
        obs=directed_stats(len(s['asns']),s['src'],s['dst'],s['y'])
        obs.update(zip(ENERGIES,s['observed_energy']))
        for key,values in static[s['name']].items():
            row=dict(scope=s['name'],statistic=key,primary=key in ('gradient','largest_scc_nodes'),**null_summary(obs[key],values))
            if key in ENERGIES:row['analytical_null_mean']=float(s['expected'][ENERGIES.index(key)])
            static_comparisons.append(row)
        scope_info[s['name']]=dict(nodes=len(s['asns']),edges=len(s['y']),
            edges_for_directed_scc=int(np.sum(abs(s['y'])>EPSILON)),gradient_rank=s['bases'][0].shape[1],
            curl_rank=s['bases'][1].shape[1],operator_source=s['operator_source'],
            analytical_null_energy_fractions=dict(zip(ENERGIES,s['expected'].tolist())))
        measured=static[s['name']]['gradient']
        se=measured.std(ddof=1)/math.sqrt(args.draws)
        if abs(measured.mean()-s['expected'][0])>6*se+1e-12:raise ValueError('Monte Carlo and analytical means inconsistent')
    for null,values in [('independent',temporal),('shared',shared)]:
        for key,a in values.items():
            primary=(null=='independent' and key in ('all_three_direction_agreement','mean_node_rank_spearman')) or (null=='shared' and key=='mean_node_rank_spearman')
            temporal_comparisons.append(dict(null=null,statistic=key,primary=primary,**null_summary(actual_temporal[key][0],a)))
    primary=[r for r in static_comparisons+temporal_comparisons if r['primary']]
    if len(primary)!=11:raise ValueError('Expected11 benchmark primary comparisons')
    for row,adjusted in zip(primary,holm_adjust([r['p_two_sided'] for r in primary])):
        row['p_holm']=float(adjusted)
    def csv_rows(rows):
        keys=sorted(set().union(*(set(row) for row in rows)))
        return [{k:row.get(k) for k in keys} for row in rows]
    write_csv(out/'static_comparisons.csv',csv_rows(static_comparisons))
    write_csv(out/'temporal_comparisons.csv',csv_rows(temporal_comparisons))
    report=dict(settings=vars(args),provenance=provenance,scopes=scope_info,static_comparisons=static_comparisons,
        temporal_comparisons=temporal_comparisons,primary_tests=11,
        definitions=dict(null_static='Independent fair flip of each measured residual direction, fixed support and per-edge magnitude.',
            null_temporal_independent='Independent fair flips for each AS pair, period and draw; destroys temporal direction persistence.',
            null_temporal_shared='Same fair flip for each AS pair across all three periods; exactly preserves its sign-agreement/tie history.',
            scc='Largest directed SCC recomputed over the WHOLE graph per draw; abs(flow)<=1e-9Mbps excluded consistently.',
            energy='Unweighted Hodge support and triangle filling fixed; zero temporal signals retained. High gradient fraction is not speed prediction R2.',
            p_value='Two-sided plus-one Monte Carlo tails; tolerance1e-12 for projection ties; Holm on11 benchmark outcomes chosen before draws, after examining prior September outcomes. Does not account for previous exploratory outcome selection.',
            interval='Central95% reference range under specified random-direction model; not a sampling confidence interval.',
            limitations='Does not preserve directed degree or endpoint/service roles. Conditional graph-null comparison, not causal inference or population significance. No direction-selected core69-only test.'),
        software={name:importlib.metadata.version(name) for name in ('numpy','scipy','pyarrow','matplotlib')},
        script_sha256=sha256(Path(__file__)),reporter_sha256=sha256(ROOT/'graph/report_as_random_control.py'),
        artifacts={str(f.relative_to(ROOT)):sha256(f) for f in sorted(private.iterdir()) if f.is_file()},
        seconds=round(time.monotonic()-began,2))
    (out/'report.json').write_text(json.dumps(report,indent=2,ensure_ascii=False,allow_nan=False)+'\n')
    from graph.report_as_random_control import write_report,plot
    write_report(report,out);plot(report,out,static,temporal,shared)
    print(json.dumps(dict(primary_comparisons=primary,seconds=report['seconds']),indent=2),flush=True)


if __name__=='__main__':main()
