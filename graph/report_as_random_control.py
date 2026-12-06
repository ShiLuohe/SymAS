"""Report and figure for fixed-topology, fixed-magnitude direction controls."""
import os
import numpy as np


def find(rows,statistic,**filters):
    return next(r for r in rows if r['statistic']==statistic and all(r[k]==v for k,v in filters.items()))


def write_report(r,out):
    static=r['static_comparisons'];temp=r['temporal_comparisons']
    g=find(static,'gradient',scope='monthly');s=find(static,'largest_scc_nodes',scope='monthly')
    a=find(temp,'mean_node_rank_spearman',null='independent');b=find(temp,'mean_node_rank_spearman',null='shared')
    direction=find(temp,'all_three_direction_agreement',null='independent')
    lines=['# 九月残量网络：固定拓扑与权重的随机方向对照','',
           f"每种随机化运行 {r['settings']['draws']:,} 次，固定 seed={r['settings']['seed']}，CPU 计算。使用原双向 count≥26 的月图，以及上一实验固定的523对AS、三个十天段。Hodge和节点排名保留523对支持；方向一致率仅使用其中三个时段均非平局的 {r['provenance']['temporal_direction_resolved_pairs']} 对，另有 {r['provenance']['temporal_tie_in_any_period']} 对至少一段平局。",'',
           '## 主要测量','',
           f"- 月图梯度能量为 {g['observed']:.2%}；随机方向均值 {g['null_mean']:.2%}，中心95%参照范围 [{g['null_reference_95'][0]:.2%}, {g['null_reference_95'][1]:.2%}]。真实值{'高于' if g['observed']>g['null_mean'] else '低于'}随机均值，Holm调整p={g['p_holm']:.5g}。",
           f"- 月图最大SCC为 {s['observed']:.0f} 节点；随机均值 {s['null_mean']:.1f}，中心95%参照范围 [{s['null_reference_95'][0]:.0f}, {s['null_reference_95'][1]:.0f}]，Holm调整p={s['p_holm']:.5g}。",
           f"- 三段方向始终相同的真实比例 {direction['observed']:.2%}（{r['provenance']['temporal_same_direction_all_three']}/{r['provenance']['temporal_direction_resolved_pairs']}）；独立翻向对照均值 {direction['null_mean']:.2%}。这与独立公平方向的理论25%一致。",
           f"- 37个度数≥5节点的三对排名相关系数均值为 {a['observed']:.4f}；独立翻向均值 {a['null_mean']:.4f}；保留每条边时间关系的共享翻向均值 {b['null_mean']:.4f}，其中心95%参照范围 [{b['null_reference_95'][0]:.4f}, {b['null_reference_95'][1]:.4f}]，共享对照Holm调整p={b['p_holm']:.5g}。",'',
           '## 两个对照分别检验什么','',
           '1. **独立翻向**：每条AS对在每个时段独立抽取±1，乘到原有有符号残差上。无向连接关系、每条边的绝对差额、观测次数、零差额位置均保留；方向的时间关联被破坏。',
           '2. **共享翻向**：同一条AS对在三个时段共用同一个±1。它原来的跨时段同向、反向、平局关系完全不变；但该边与邻边的方向配合被打乱。它用来判断节点排名稳定是否超出了单条边稳定性的自然后果。', '',
           '两个对照都不保留有向出入度、节点净出权重或服务角色。它们对应特定的条件零模型，不是对所有网络生成机制的排除。', '',
           '## 静态Hodge与有向核心','',
           '|范围|指标|真实|随机均值|随机中心95%范围|双侧p|Holm调整p|',
           '|---|---|---:|---:|---:|---:|---:|']
    for row in static:
        if not row['primary']:continue
        energy=row['statistic']=='gradient';fmt=(lambda v:f'{v:.2%}') if energy else (lambda v:f'{v:.1f}')
        lo,hi=row['null_reference_95'];label='梯度能量比例' if energy else '最大SCC节点'
        lines.append(f"|{row['scope']}|{label}|{fmt(row['observed'])}|{fmt(row['null_mean'])}|[{fmt(lo)}, {fmt(hi)}]|{row['p_two_sided']:.5g}|{row['p_holm']:.5g}|")
    lines += ['', f"Hodge采用之前完全相同的未加权无向支持和三角形填充；分段图保留零信号AS对。最大SCC每次在整张随机图上重新寻找，真实和随机均剔除≤1e-9Mbps的数值平局边；月图原始定义的最大SCC为{r['provenance']['monthly_original_largest_scc_nodes']}节点，数值平局剔除后为{s['observed']:.0f}节点。没有只对按真实方向挑选出的69-AS核心检验，以免选择偏差。", '',
              '## 时间稳定性','',
              '|对照|指标|真实|随机均值|随机中心95%范围|Holm调整p|', '|---|---|---:|---:|---:|---:|']
    for row in temp:
        if not row['primary']:continue
        is_direction=row['statistic']=='all_three_direction_agreement'
        fmt=(lambda v:f'{v:.2%}') if is_direction else (lambda v:f'{v:.4f}')
        lo,hi=row['null_reference_95']
        lines.append(f"|{row['null']}|{'三段方向一致率' if is_direction else '三对节点排名Spearman均值'}|{fmt(row['observed'])}|{fmt(row['null_mean'])}|[{fmt(lo)}, {fmt(hi)}]|{row['p_holm']:.5g}|")
    lines += ['', f"方向一致率的分母固定为三个时段均能判方向的{r['provenance']['temporal_direction_resolved_pairs']}对。共享翻向的边方向一致率与真实图逐次完全相同，这是构造保证的性质，不是额外发现。排名用固定无向度数归一化净出权重，限制在同一37节点。", '',
              '![随机对照](random_control.svg)', '',
              '## 如何解释','']
    if g['observed']<g['null_mean']:
        lines.append('高梯度能量本身不是全局层级组织的证据：本例随机方向也有很高梯度能量，真实图反而低于随机均值。应结合零模型参照，不能仅凭原来的85.6%宣称存在很强的全局势序。')
    else:
        lines.append('真实梯度能量高于本零模型均值；应结合随机分布、调整后的p和效果量解读，不能把该能量比例当成速度解释率或链路容量结论。')
    if b['p_holm']>=.05:
        lines.append('共享翻向对照未在11项检验调整后显示明确差异。因此当前结果不足以把高排名稳定性解释为超出单边时间稳定性之外的节点方向组织。')
    elif b['observed']>b['null_mean']:
        lines.append('真实排名稳定性高于共享翻向对照：即使保留每条边的时间关系，随机打乱它与邻边的方向配合后，排名稳定性仍更低。这支持真实方向配合对节点排名重复性有贡献，但尚不能区分网络结构、接入限制与服务角色。')
    else:
        lines.append('真实排名稳定性低于共享翻向对照。边本身稳定能够自然产生很稳定的节点排名，当前结果不支持把高相关系数单独当作更强全局组织的证据。')
    lines += ['', '## 方法核对与边界','',
              '- 本轮随机模拟前列出11个主比较：四个静态范围各两项（梯度能量、最大SCC），独立时间对照两项（方向一致、平均排名相关），共享时间对照一项（平均排名相关）。这些指标是在看过既有九月探索结果之后选择的；对这11项统一做Holm调整，其余统计只作辅助描述。该调整不涵盖此前的探索性指标选择，本实验不是独立预注册或留出数据的确认性验证。',
              '- 双侧Monte Carlo p采用加一尾概率，包含并列值；数值投影的并列容差为1e-12。中心95%区间是随机零模型参照分布，绝不是观测样本的置信区间。',
              '- 用投影矩阵对角线计算梯度/curl能量的精确随机期望，并与Monte Carlo均值核对。树图无论如何翻向都100%为梯度；稀疏图的高梯度比例可能主要来自拓扑和大权重边的位置。',
              '- 同一AS对的端到端汇总速度可能长期由用户套餐、服务器、上下载角色及采样组成决定；方向非随机不等于AS间物理带宽非对称。',
              '- 条件随机图检验没有对原始session采样、RMS估计误差或跨用户依赖建模；结论限于给定拓扑、边差额及这个方向零模型。', '',
              '## 保存与复现','',
              '每次随机结果保存在data/analysis/as_random_control_2026-09/：静态和时间指标Parquet，flip_masks.npz保存压缩翻转决定，可重建任意一次随机图；不必保存数万份重复拓扑。源图未修改。', '',
              '```bash',f"MPLCONFIGDIR=/tmp/symas-mpl OPENBLAS_NUM_THREADS=2 .venv/bin/python -m graph.analyze_as_random_control --draws {r['settings']['draws']} --seed {r['settings']['seed']} --batch-size {r['settings']['batch_size']}",
              '.venv/bin/python -m unittest discover -s tests -p test_as_random_control.py -v','```']
    (out/'report.md').write_text('\n'.join(lines)+'\n')


def plot(r,out,static,temporal,shared):
    os.environ.setdefault('MPLCONFIGDIR','/tmp/symas-mpl')
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    scopes=list(r['scopes']);labels=['Month','Sep 1–10','Sep 11–20','Sep 21–30']
    fig,axes=plt.subplots(2,2,figsize=(12,8),layout='constrained')
    for ax,key,title,scale in [(axes[0,0],'gradient','Gradient energy fraction',100),(axes[0,1],'largest_scc_nodes','Largest directed SCC',1)]:
        data=[static[s][key]*scale for s in scopes]
        ax.boxplot(data,whis=(2.5,97.5),showfliers=False,tick_labels=labels)
        obs=[find(r['static_comparisons'],key,scope=s)['observed']*scale for s in scopes]
        ax.scatter(np.arange(1,5),obs,color='#c1573d',marker='D',s=45,label='Observed',zorder=4)
        for i,v in enumerate(obs):ax.annotate(f'{v:.1f}',(i+1,v),xytext=(5,5),textcoords='offset points',fontsize=8,color='#aa402d')
        ax.set_title(title);ax.grid(axis='y',alpha=.2);ax.legend(fontsize=8)
        ax.set_ylabel('Energy (%)' if key=='gradient' else 'Nodes')
    ax=axes[1,0];key='all_three_direction_agreement'
    vals=temporal[key]*100
    ax.hist(vals,bins=35,color='#45859c',alpha=.85)
    obs=find(r['temporal_comparisons'],key,null='independent')['observed']*100
    ax.axvline(obs,color='#c1573d',lw=2,label=f'Observed {obs:.1f}%')
    ax.set_xlim(0,100);ax.set_title('All-three direction persistence: independent flips')
    ax.set_xlabel('AS pairs retaining direction in all three periods (%)');ax.set_ylabel('Random draws');ax.legend(fontsize=8)
    ax=axes[1,1];key='mean_node_rank_spearman'
    ax.boxplot([temporal[key],shared[key]],whis=(2.5,97.5),showfliers=False,tick_labels=['Independent flips','Shared flips'])
    obs=find(r['temporal_comparisons'],key,null='shared')['observed']
    ax.axhline(obs,color='#c1573d',lw=1.5,label=f'Observed {obs:.3f}')
    ax.set_title('Temporal node-ranking stability (37 nodes)')
    ax.set_ylabel('Mean of three Spearman correlations');ax.grid(axis='y',alpha=.2);ax.legend(fontsize=8)
    fig.suptitle(f"Residual AS network: fixed topology and magnitudes, randomized directions\n{r['settings']['draws']:,} draws per control; boxes IQR, whiskers central 95% null reference",fontsize=12)
    fig.savefig(out/'random_control.svg');fig.savefig(out/'random_control.png',dpi=180);plt.close(fig)
