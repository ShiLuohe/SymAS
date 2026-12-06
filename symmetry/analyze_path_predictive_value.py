"""CPU-only temporal test of incremental AS-path structural predictive value.

Run: .venv/bin/python -m symmetry.analyze_path_predictive_value
Reuses the exact previously reported September k=3..6 cohort; no speed filtering.
"""
import argparse
import hashlib
import importlib.metadata
import json
import os
from pathlib import Path
import time

import duckdb
import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
META_FIELDS = ('client_asn','client_country','client_region','server_site','server_machine',
               'server_asn','server_country','server_region','test_version')
TARGETS = ('download','upload','download_upload_ratio')


def sha256(path):
    h=hashlib.sha256()
    with Path(path).open('rb') as f:
        for block in iter(lambda:f.read(1024*1024),b''):h.update(block)
    return h.hexdigest()


def split_masks(f):
    if not f['day'].astype(str).str.fullmatch(r'2026-09-\d{2}').all():
        raise ValueError('Expected YYYY-MM-DD day labels')
    days=pd.to_datetime(f['day'],errors='raise',utc=True)
    if days.isna().any() or not days.between('2026-09-01','2026-09-30').all():
        raise ValueError('Expected September 2026 day labels only')
    return tuple(np.asarray(mask) for mask in (
        days<='2026-09-18', days.between('2026-09-19','2026-09-23'),days>='2026-09-24'))


def make_features(f):
    """Explicit whitelist: no rate, duration, gap, client IP or session identifier."""
    b=pd.DataFrame(index=f.index)
    for d in ('download','upload'):
        for name in META_FIELDS:
            b[f'base_{d}_{name}']=f[f'{d}_{name}'].fillna('__MISSING__').astype(str)
    # One session timestamp only: two precise starts could reveal test duration.
    t=pd.to_datetime(f['download_start'],utc=True,errors='raise')
    hour=t.dt.hour+t.dt.minute/60+t.dt.second/3600
    b['base_hour_sin']=np.sin(2*np.pi*hour/24)
    b['base_hour_cos']=np.cos(2*np.pi*hour/24)
    b['base_weekday']=t.dt.day_of_week.astype(str)
    b['base_day_index']=(pd.to_datetime(f['day'])-pd.Timestamp('2026-09-01')).dt.days
    # The connection selection mechanism is known in both arms, not credited to paths.
    b['base_connection_direction']=f['connection_direction'].fillna('__MISSING__').astype(str)
    e=b.copy()
    for name in ('k','nonoverlap_count','shared_count','nonoverlap_ratio'):
        e['path_'+name]=f[name].astype(float)
    for col in ('forward','reverse'):
        e[f'path_{col}_length']=f[col].map(len).astype(float)
        e[f'path_{col}_unique']=f[col].map(lambda x:len(set(x))).astype(float)
    e['path_length_difference']=e['path_forward_length']-e['path_reverse_length']
    e['path_abs_length_difference']=abs(e['path_length_difference'])
    e['path_sequence_equal']=[float(list(a)==list(reversed(b))) for a,b in zip(f['forward'],f['reverse'])]
    if b.isna().any().any() or e.isna().any().any():
        raise ValueError('Unexpected missing numeric feature')
    return b,e


def make_targets(f):
    rates=f[['download_mbps','upload_mbps']].to_numpy(dtype=float)
    if not (np.isfinite(rates).all() and (rates>0).all()):
        raise ValueError('Log targets require finite positive rates')
    return np.log(rates)


def new_endpoint_mask(train,test):
    known=set(train['client_ip'].dropna())
    return (test['client_ip'].notna() & ~test['client_ip'].isin(known)).to_numpy()


def all_targets(y):
    return np.column_stack([y,y[:,0]-y[:,1]])


def paired_comparison(y,base,extended,groups,draws=2000):
    """Session-weighted MAE; paired percentile bootstrap resamples whole ASN clusters."""
    y,b,e=map(all_targets,(y,base,extended))
    if not len(y):return []
    lb,le=abs(b-y),abs(e-y)
    group_ids,unique=pd.factorize(pd.Series(groups).fillna('__MISSING__').astype(str),sort=True)
    g=len(unique)
    sums=np.zeros((g,6));np.add.at(sums,group_ids,np.column_stack([lb,le]))
    rng=np.random.default_rng(395)
    boots=[]
    for start in range(0,draws,64):
        idx=rng.integers(g,size=(min(64,draws-start),g))
        totals=sums[idx].sum(axis=1)
        boots.append(100*(totals[:,:3]-totals[:,3:])/np.maximum(totals[:,:3],1e-15))
    ci=np.quantile(np.concatenate(boots),[.025,.975],axis=0) if boots else None
    out=[]
    for j,name in enumerate(TARGETS):
        mb,me=float(lb[:,j].mean()),float(le[:,j].mean())
        rb,re=float(np.sqrt(np.mean((b[:,j]-y[:,j])**2))),float(np.sqrt(np.mean((e[:,j]-y[:,j])**2)))
        out.append(dict(target=name,n=len(y),client_asn_clusters=g,baseline_log_mae=mb,
                        extended_log_mae=me,mae_improvement_pct=100*(mb-me)/mb if mb else 0.,
                        mae_improvement_pct_ci95=ci[:,j].tolist() if ci is not None else None,
                        baseline_log_rmse=rb,extended_log_rmse=re,
                        rmse_improvement_pct=100*(rb-re)/rb if rb else 0.,
                        baseline_typical_error_factor=float(np.exp(mb)),
                        extended_typical_error_factor=float(np.exp(me))))
    return out


def verify_cohort_digest(actual,original_verification):
    if actual!=original_verification['sample_sha256']:
        raise ValueError('Cohort checksum disagrees with original verified analysis')


def load_data():
    package=ROOT/'data/packages/2026-09-minimal'
    cohort=ROOT/'data/summaries/2026-09/as_overlap_sessions.parquet'
    old=ROOT/'results/as_overlap_2026-09/report.json'
    original_verification=json.loads((old.parent/'verification.json').read_text())
    cohort_digest=sha256(cohort)
    verify_cohort_digest(cohort_digest,original_verification)
    manifest=json.loads((package/'manifest.json').read_text())
    old_report=json.loads(old.read_text())
    digest=sha256(package/'manifest.json')
    if digest!=old_report['source_manifest_sha256'] or manifest['status']!='complete':
        raise ValueError('Cohort and package provenance disagree')
    if manifest['month']!='2026-09' or len(manifest['days'])!=30:
        raise ValueError('Incomplete September package')
    verified=[]
    for name,info in manifest['files'].items():
        if name.startswith('sessions/'):
            p=package/name
            if p.stat().st_size!=info['bytes'] or sha256(p)!=info['sha256']:
                raise ValueError('Input session checksum mismatch: '+name)
            verified.append(name)
    if len(verified)!=30:raise ValueError('Expected 30 session tables')
    con=duckdb.connect();con.execute('SET threads=4')
    con.from_parquet(str(cohort),hive_partitioning=False).create_view('cohort')
    con.from_parquet(str(package/'sessions/day=*/data.parquet'),hive_partitioning=False).create_view('sessions')
    n,unique=con.execute('select count(*), count(distinct session_id) from cohort').fetchall()[0]
    if n<1 or unique!=n:raise ValueError('Empty cohort or duplicate sessions')
    # Validate identity, day, eligibility and both measured speeds before enriching the cohort.
    nmatch,nunique,nbad=con.execute('''select count(*), count(distinct c.session_id),
        count(*) filter(where s.day<>c.day or not s.analysis_eligible
          or s.download_mbps is distinct from c.download_mbps
          or s.upload_mbps is distinct from c.upload_mbps)
        from cohort c join sessions s using(session_id)''').fetchall()[0]
    if (nmatch,nunique,nbad)!=(n,n,0):raise ValueError('Lost/duplicate/changed sessions on metadata join')
    metadata=','.join(f'cast(s.{d}_metadata.{name} as varchar) as {d}_{name}'
                      for d in ('download','upload') for name in META_FIELDS)
    frame=con.execute(f'''select c.*,s.client_ip,s.download_start,s.upload_start,{metadata}
                         from cohort c join sessions s using(session_id)
                         order by c.day,s.download_start,c.session_id''').fetchdf()
    con.close()
    return frame,dict(source_package=str(package.relative_to(ROOT)),source_manifest_sha256=digest,
                       cohort_sha256=cohort_digest,cohort_original_verification_matched=True,
                       cohort_report_sha256=sha256(old),
                       session_tables_sha256_verified=len(verified),source_rows=n)


def fit_models(features,y,masks,private,iterations,threads):
    from catboost import CatBoostRegressor,Pool
    train,val,test=masks
    history=[];predictions={};choices={}
    for arm,x in zip(('baseline','extended'),features):
        categorical=[c for c in x if not pd.api.types.is_numeric_dtype(x[c])]
        tr=Pool(x.loc[train],y[train],cat_features=categorical)
        va=Pool(x.loc[val],y[val],cat_features=categorical)
        common=dict(loss_function='MultiRMSE',learning_rate=.05,l2_leaf_reg=5,
                    random_seed=395,thread_count=threads,task_type='CPU',
                    allow_writing_files=False,verbose=False,max_ctr_complexity=1)
        best=None
        for depth in (4,6):
            began=time.monotonic()
            model=CatBoostRegressor(**common,depth=depth,iterations=iterations)
            model.fit(tr,eval_set=va,early_stopping_rounds=60,use_best_model=True)
            p=model.predict(va)
            score=float(np.sqrt(np.mean((p-y[val])**2)))
            row=dict(arm=arm,depth=depth,iterations=model.tree_count_,validation_joint_log_rmse=score,
                     seconds=round(time.monotonic()-began,2))
            history.append(row);print(json.dumps(row),flush=True)
            if best is None or score<best['validation_joint_log_rmse']:best=row
        choices[arm]=best
        final=CatBoostRegressor(**common,depth=best['depth'],iterations=best['iterations'])
        # Final fitting includes validation dates, without eval_set or any test labels.
        final.fit(Pool(x.loc[train|val],y[train|val],cat_features=categorical))
        predictions[arm]=np.asarray(final.predict(x.loc[test]))
        final.save_model(str(private/f'{arm}.cbm'))
        pd.DataFrame({'feature':x.columns,'importance':final.feature_importances_}).sort_values(
            'importance',ascending=False).to_csv(private/f'{arm}_feature_importance.csv',index=False)
        print(f'{arm}: refit complete; held-out predictions saved in memory',flush=True)
    return predictions,history,choices


def write_plot(report,out):
    os.environ.setdefault('MPLCONFIGDIR','/tmp/symas-mpl')
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    fig,axes=plt.subplots(1,2,figsize=(11,4),layout='constrained')
    labels=['Download','Upload','Download / upload']
    for ax,subset,title in zip(axes,('all','unseen_client_ip'),('All held-out sessions','Previously unseen client IPs')):
        rows=report['comparisons'][subset]
        for i,row in enumerate(rows):
            value=row['mae_improvement_pct'];lo,hi=row['mae_improvement_pct_ci95']
            ax.plot([lo,hi],[i,i],color='#227d9a',lw=2)
            ax.scatter([value],[i],color='#227d9a',s=50,zorder=3)
            ax.annotate(f'{value:+.2f}%  [{lo:+.2f}, {hi:+.2f}]',(value,i),xytext=(0,10),
                        textcoords='offset points',ha='center',fontsize=8)
        ax.set_yticks(range(3),labels);ax.set_ylim(2.5,-.5)
        ax.axvline(0,color='grey',ls='--');ax.grid(axis='x',alpha=.2)
        ax.set_xlabel('Reduction in log-MAE after adding path features (%)')
        ax.set_title(f"{title}\nn = {report['test_subsets'][subset]:,}")
        ax.margins(x=.3)
    fig.suptitle('Incremental predictive value of AS path structure — September 24–30 holdout\n'
                 'CPU CatBoost; paired 95% percentile intervals clustered by client ASN',fontsize=11)
    fig.savefig(out/'comparison.svg');fig.savefig(out/'comparison.png',dpi=180);plt.close(fig)


def write_report(r,out):
    lines=['# AS 路径结构的增量预测价值：2026 年 9 月', '',
           '本实验比较相同学习器、相同时间划分下，加入 AS 路径结构是否提升对后续日期吞吐量的预测。结果是条件预测关联，不能解释为链路容量或路径的因果效应。', '',
           '## 样本与实验设计', '',
           f"复用原重叠分析的 {r['provenance']['source_rows']:,} 条 session（k=3..6）；全部保留，不按速度过滤。30 张 session 表 SHA256 与月包 manifest 一致，metadata join 无丢失、重复或速度变化。",'',
           f"训练 9/1–18：{r['splits']['train']:,}；验证 9/19–23：{r['splits']['validation']:,}；最终重训 9/1–23：{r['splits']['refit']:,}；测试 9/24–30：{r['splits']['test']:,}。",'',
           '基准特征：上下载两次连接各自的客户端 ASN、国家/地区、服务器 site/machine/ASN/国家/地区、test_version、UTC 小时正余弦、星期、日期趋势，以及本次选用的路径连接类型。无原始客户端 IP、session ID、速率、测速时长、时间间隔或由速率计算的图权重。', '',
           '扩展特征：k、中间 AS 不重叠数量/比例、共享数量、两个方向的 AS 序列长度与唯一 AS 数、长度差/绝对差、反转方向后序列是否相同。没有加入中间 ASN 身份，因此只检验结构而非路径身份的增益。', '',
           f"两组均为 CPU CatBoost MultiRMSE，同时预测 ln(download Mbps)、ln(upload Mbps)；比值预测为两者之差 ln(D/U)。两组分别在验证集选择 depth∈{{4,6}}，学习率 0.05，最多 {r['settings']['iterations']} 轮、60 轮早停；按最佳轮数在 9/1–23 重训，不使用测试标签。联合损失选型，不单独调优比值。仅使用下载开始时间表示 session 时间，不同时输入上传时间，避免从时间差推测测速时长。", '',
           '主指标为 ln 空间 MAE；改善率=(基准误差−扩展误差)/基准误差。正数表示加入路径后误差下降。exp(log-MAE) 是几何平均乘性误差因子，不能当成 Mbps 误差或解释率。', '',
           '## 时间外测试结果', '',
           '|子集|目标|基准 log-MAE|加路径 log-MAE|改善率|95% 区间|log-RMSE 改善率|',
           '|---|---|---:|---:|---:|---:|---:|']
    names=dict(zip(TARGETS,['下载','上传','下/上传比']))
    for subset in ('all','unseen_client_ip'):
        for row in r['comparisons'][subset]:
            lo,hi=row['mae_improvement_pct_ci95']
            lines.append(f"|{'全部测试' if subset=='all' else '新客户端 IP'}|{names[row['target']]}|{row['baseline_log_mae']:.4f}|{row['extended_log_mae']:.4f}|{row['mae_improvement_pct']:+.2f}%|[{lo:+.2f}%, {hi:+.2f}%]|{row['rmse_improvement_pct']:+.2f}%|")
    lines += ['', '## 本次测量的含义', '']
    for row in r['comparisons']['all']:
        matching=[x for x in r['daily_comparisons'] if x['target']==row['target']]
        positive=sum(x['mae_improvement_pct']>0 for x in matching)
        lo,hi=row['mae_improvement_pct_ci95']
        evidence='区间跨零，方向尚不稳健' if lo<=0<=hi else ('区间为正，有条件预测增益' if lo>0 else '区间为负，加入路径反而变差')
        lines.append(f"- {names[row['target']]}：误差改善 {row['mae_improvement_pct']:+.2f}%；{evidence}；7 个测试日中 {positive} 日改善。")
    lines += ['',f"新客户端 IP 子集：{r['test_subsets']['unseen_client_ip']:,} 条，即客户端 IP 未在 9/1–23 出现。IP 仅用于划分，不进入模型；IP 不等于设备身份。已见 IP 子集 {r['test_subsets']['known_client_ip']:,} 条也单独保留在 metrics.csv。",'',
              f"区间为 {r['bootstrap_draws']:,} 次成对客户端 ASN 聚类 bootstrap，保持同一 ASN 内 session 一起重采样；反映固定模型的测试样本不确定性，不包括重新训练、时间依赖或多重比较的不确定性。每天表现见 daily_metrics.csv。",'',
              '![增量预测价值](comparison.svg)', '', '## 解释边界', '',
              '- 先看效果量和逐日一致性，再看区间是否跨零；统计显著不等于预测改善很大。',
              '- 若误差下降，只能说明结构特征在这些控制变量之上有预测增益；家庭接入限速、Wi-Fi、设备、订阅套餐等仍未被观测或控制。',
              '- 若增益很小或不稳定，只能支持“这批观测和这套建模方案下增量预测价值有限”，不能证明 AS 路径不影响性能，更不能证明不存在瓶颈。',
              '- 仅覆盖完整双向、端点一致、k=3..6 的样本；不代表整个月全部用户。路径来自优先下载连接、否则上传连接，不能确保两次测速经历相同路径。',
              '- 继承数据流程的 RevTr 时间修正 −14400 秒与 site-proxy 头部 AS 推断假设；AS 序列完整映射不等于物理跳点全部可见。',
              '- 仅使用一月的一次时间外推、一种非线性学习器和有限调参预算；结论不应泛化成“所有模型都无增益”。','',
              '## 复现与文件', '',
              '```bash', '.venv/bin/python -m pip install -r results/path_predictive_value_2026-09/requirements.txt',
              f".venv/bin/python -m symmetry.analyze_path_predictive_value --threads {r['settings']['threads']} --iterations {r['settings']['iterations']} --bootstrap {r['settings']['bootstrap']}",
              '.venv/bin/python -m unittest discover -s tests -p test_path_predictive_value.py -v','```', '',
              '`report.json` 记录哈希、软件版本、分割、特征、验证选型、测试误差和区间；`metrics.csv`、`daily_metrics.csv` 可直接复核。原始预测、特征及模型存放在 `data/analysis/path_predictive_value_2026-09/`，含 IP 的行级数据不放入展示目录。', '',
              '模型 API 参考：[CatBoostRegressor](https://catboost.ai/docs/en/concepts/python-reference_catboostregressor)、[MultiRMSE](https://catboost.ai/docs/en/concepts/loss-functions-multiregression)。']
    (out/'report.md').write_text('\n'.join(lines)+'\n')


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--threads',type=int,default=4)
    parser.add_argument('--iterations',type=int,default=600)
    parser.add_argument('--bootstrap',type=int,default=2000)
    args=parser.parse_args()
    if min(args.threads,args.iterations,args.bootstrap)<1:parser.error('Arguments must be positive')
    began=time.monotonic()
    out=ROOT/'results/path_predictive_value_2026-09';out.mkdir(parents=True,exist_ok=True)
    private=ROOT/'data/analysis/path_predictive_value_2026-09';private.mkdir(parents=True,exist_ok=True)
    f,provenance=load_data();features=make_features(f);y=make_targets(f)
    masks=split_masks(f);train,val,test=masks
    if not all(np.any(x) for x in masks):raise ValueError('Empty temporal split')
    print('Verified cohort; splits:',*[int(x.sum()) for x in masks],flush=True)
    f.to_parquet(private/'cohort_with_metadata.parquet',index=False)
    for arm,x in zip(('baseline','extended'),features):x.to_parquet(private/f'{arm}_features.parquet',index=False)
    pred,history,choices=fit_models(features,y,masks,private,args.iterations,args.threads)
    ft=f.loc[test].reset_index(drop=True)
    new=new_endpoint_mask(f.loc[train|val],ft)
    groups=ft['download_client_asn'].fillna('__MISSING__').to_numpy()
    subsets={'all':np.ones(len(ft),dtype=bool),'unseen_client_ip':new,
             'known_client_ip':(~new)&ft['client_ip'].notna().to_numpy()}
    comparisons={name:paired_comparison(y[test][mask],pred['baseline'][mask],pred['extended'][mask],
                                       groups[mask],args.bootstrap) for name,mask in subsets.items()}
    rows=[dict(subset=name,**row) for name,rr in comparisons.items() for row in rr]
    pd.DataFrame(rows).to_csv(out/'metrics.csv',index=False)
    daily=[]
    for day in sorted(ft['day'].unique()):
        mask=(ft['day']==day).to_numpy()
        daily.extend(dict(day=day,**row) for row in paired_comparison(
            y[test][mask],pred['baseline'][mask],pred['extended'][mask],groups[mask],draws=0))
    pd.DataFrame(daily).to_csv(out/'daily_metrics.csv',index=False)
    saved=ft[['day','session_id','client_ip','download_client_asn']].copy()
    saved['unseen_client_ip']=new
    for name,array in [('actual',y[test]),*pred.items()]:
        for i,target in enumerate(TARGETS):saved[f'{name}_log_{target}']=all_targets(array)[:,i]
    saved.to_parquet(private/'test_predictions.parquet',index=False)
    pd.DataFrame(history).to_csv(out/'validation_search.csv',index=False)
    medians=np.median(y[train|val],axis=0)
    constant=np.tile(np.median(all_targets(y[train|val]),axis=0),(int(test.sum()),1))
    novelty={name:dict(missing=int(ft[name].isna().sum()),
        unseen_values=int((~ft[name].isin(f.loc[train|val,name])).sum()))
        for name in ('download_client_asn','download_server_machine','upload_client_asn','upload_server_machine')}
    report=dict(provenance=provenance,
        splits=dict(train=int(train.sum()),validation=int(val.sum()),refit=int((train|val).sum()),test=int(test.sum())),
        split_dates=dict(train=['2026-09-01','2026-09-18'],validation=['2026-09-19','2026-09-23'],
                         refit=['2026-09-01','2026-09-23'],test=['2026-09-24','2026-09-30']),
        test_subsets={name:int(mask.sum()) for name,mask in subsets.items()},
        temporal_holdout_metadata_novelty=novelty,
        learner='CPU CatBoost MultiRMSE on ln(download Mbps), ln(upload Mbps); ln(D/U) derived by subtraction',
        features={name:list(x.columns) for name,x in zip(('baseline','extended'),features)},
        selected=choices,validation_search=history,comparisons=comparisons,daily_comparisons=daily,
        settings=vars(args),
        bootstrap_draws=args.bootstrap,bootstrap_unit='download client ASN, paired, session-weighted, seed395',
        constant_median_log_mae=dict(zip(TARGETS,abs(all_targets(y[test])-constant).mean(axis=0).tolist())),
        software={name:importlib.metadata.version(name) for name in ('catboost','numpy','pandas','duckdb','scipy','matplotlib','pyarrow')},
        script_sha256=sha256(__file__),seconds=round(time.monotonic()-began,2))
    report['artifact_sha256']={str(p.relative_to(ROOT)):sha256(p) for p in private.iterdir() if p.is_file()}
    (out/'report.json').write_text(json.dumps(report,indent=2,ensure_ascii=False,allow_nan=False)+'\n')
    (out/'requirements.txt').write_text('\n'.join(f'{k}=={v}' for k,v in report['software'].items())+'\n')
    write_plot(report,out);write_report(report,out)
    print(json.dumps(dict(comparisons=comparisons,seconds=report['seconds']),indent=2),flush=True)


if __name__=='__main__':main()
