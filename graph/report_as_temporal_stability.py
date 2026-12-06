"""Figures and Chinese research notes for the ten-day residual comparison."""
import os
import numpy as np


def pct(value):return '—' if value is None else f'{value:.2%}'
def number(value):return '—' if value is None else f'{value:.3f}'


def write_report(r,out):
    periods=r['periods'];count=r['settings']['min_count'];degree=r['settings']['min_degree']
    overall=r['overall'];m=r['meaningful_gap']['overall']
    agreement=[c['direction_agreement'] for c in r['comparisons'] if c['direction_agreement'] is not None]
    rank=[c['score_spearman'] for c in r['comparisons'] if c['score_spearman'] is not None]
    lines=['# 九月残量图的十天分段稳定性', '',
           '研究问题：同一批有充分双向观测的 AS 对，其速度差额方向、节点净出权重排名和有向连通结构，能否在不同十天段复现？', '',
           f"分组为 9/1–10、9/11–20、9/21–30。主比较固定 {overall['pairs']:,} 对 AS，占原月图达标 {r['monthly_qualifying_pairs']:,} 对的 {overall['pairs']/r['monthly_qualifying_pairs']:.1%}；每一对在三个分段内，两个方向的观测数均至少 {count}（六个 count 都达标）。",'',
           '## 主要发现','',
           f"- 跨三组均有非平局方向的 {overall['resolved_in_all_periods']:,} 对中，{overall['same_direction_all_three']:,} 对三个时段方向完全相同（{pct(overall['all_three_direction_agreement'])}）；{overall['tie_in_any_period']:,} 对至少一段近零，未强行判定方向。",
           f"- 两两方向一致率范围：{pct(min(agreement)) if agreement else '—'}–{pct(max(agreement)) if agreement else '—'}。",
           f"- 固定度数≥{degree}的 {r['comparisons'][0]['ranked_nodes']} 个节点，其净出权重/度数排名，跨时段 Spearman 范围：{number(min(rank)) if rank else '—'}–{number(max(rank)) if rank else '—'}。",
           f"- 三段归一化差额均≥5%的较强差异子集为 {m['pairs']:,} 对；三段方向完全一致比例为 {pct(m.get('all_three_direction_agreement'))}。",'',
           '以上是描述性重复性，不是统计显著性检验。固定支持和次数筛选会偏向经常出现的 AS 对；不能据此声称整张互联网拓扑或链路容量稳定。', '',
           '## 构建与可比性', '',
           '- 完全复用原图的有效 session、路径唯一性检查、相邻有效 ASN 转换和 session/有向边/速度种类去重逻辑；只为实测方向建边。',
           '- 每段累加 sum_sq 和 sample_count，再取 sqrt(sum_sq/sample_count)。没有平均每日 RMS，也没有把缺失反向观测补成零。',
           '- 各段独立图：该段双向 count 达标即可；主比较图：原月图双向 count≥26，且三个分段都达标。固定的是无向 AS 对支持和节点集合；正残量边可能翻向，或因完全相等而消失。未达标不等于实际连接消失。',
           '- 残量保留较快方向，权重为两方向 RMS 之差。相等时删除残量边。稳定性方向比较另把绝对差≤1e-9 Mbps 作为平局，避免数值舍入制造反转。',
           f'- 节点分数=(残量出边权重和−入边权重和)/固定无向邻居数量；并列零差额的 AS 对仍计入固定邻居数。排名比较限定固定度数≥{degree}，避免节点连接数量和边是否恰好为零改变分母。该分母与以前按正残量 incident degree 计算的单月分母略有不同。',
           '- 用 a<b 的标准方向比较有符号差额；不是统一的下载减上传，也不把不同 AS 对的正负方向直接当成共同地理方向。', '',
           '## 各段覆盖与残量结构', '',
           '|时段|独立达标 AS 对|独立图节点|独立图残量边|独立图最大 SCC|固定图残量边|固定图弱分量|固定图最大 WCC|固定图最大 SCC|',
           '|---|---:|---:|---:|---:|---:|---:|---:|---:|']
    for p in periods:
        n,c=r['scopes'][p]['natural'],r['scopes'][p]['common'];ns,cs=n['structure'],c['structure']
        lines.append(f"|{p}|{n['selection_pairs']}|{ns['nodes']}|{ns['edges']}|{ns['largest_strong_component_nodes']}|{cs['edges']}|{cs['weak_components']}|{cs['largest_weak_component_nodes']}|{cs['largest_strong_component_nodes']}|")
    lines += ['', '连通结构可能对很小的残差敏感。下面保留同一节点集合，对边权作额外过滤；它们是结构敏感性检查，不替换原始定义。', '',
              '|时段|共同图原始最大 SCC|去除≤1e-9 Mbps|仅保留>1 Mbps|归一化差额≥5%|',
              '|---|---:|---:|---:|---:|']
    for p in periods:
        c=r['scopes'][p]['common'];s=c['structure_sensitivity']
        lines.append(f"|{p}|{c['structure']['largest_strong_component_nodes']}|{s['numerical_ties_removed']['largest_strong_component_nodes']}|{s['residual_gt_1_mbps']['largest_strong_component_nodes']}|{s['normalized_gap_ge_005']['largest_strong_component_nodes']}|")
    lines += ['', '## 同一批 AS 对和节点的两两比较','',
              '|时段|可判方向 AS 对|方向一致率|差额 Spearman|归一化差额 Spearman|排名节点|节点分数 Spearman|前10重合|后10重合|最大含环核心 Jaccard（原始/去数值平局）|',
              '|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|']
    for c in r['comparisons']:
        lines.append(f"|{c['period_a']} / {c['period_b']}|{c['direction_resolved_pairs']}|{pct(c['direction_agreement'])}|{number(c['signed_gap_spearman'])}|{number(c['signed_normalized_gap_spearman'])}|{c['ranked_nodes']}|{number(c['score_spearman'])}|{c['top_overlap']}/{c['top_k']}|{c['bottom_overlap']}/{c['top_k']}|{number(c['largest_cyclic_core_jaccard'])}/{number(c['largest_cyclic_core_jaccard_eps_pruned'])}|")
    lines += ['', '方向一致率只在两个时段都非平局的 AS 对上计算；两个方向相反算一次反转。排名重合用 ASN 比较，不要求名次完全相同。最大含环核心指最大非单点强连通分量。', '',
              '![分段比较](temporal_stability.svg)', '',
              '## 固定支持上的 Hodge 描述', '',
              '为保证算子可比，本表固定所有共同 AS 对为无向支持，保留零差额信号，以 a<b 方向的有符号 Mbps 差额分解；这与删去零差额边后的正残量图支持可能略有不同。填充所有三角形，使用原有 CPU 分解器。能量比例只描述聚合信号，不是解释端到端速度的 R²。', '',
              '|时段|节点|固定 AS 对|梯度能量|局部 curl 能量|harmonic 能量|',
              '|---|---:|---:|---:|---:|---:|']
    for p in periods:
        h=r['scopes'][p]['common']['hodge_fixed_support'];e=h['energy_fractions']
        lines.append(f"|{p}|{h['nodes']}|{h['edges']}|{pct(e['gradient'])}|{pct(e['curl'])}|{pct(e['harmonic'])}|")
    lines += ['', '## 排名前后节点', '',
              f'共同支持上固定度数≥{degree}，按归一化净出权重排序；这里只列前三/后三，完整前五和末五见 top_bottom5.csv。', '',
              '|时段|最高三名 ASN|最低三名 ASN|', '|---|---|---|']
    for p in periods:
        top=[str(x['asn']) for x in r['top_bottom'] if x['period']==p and x['side']=='top' and x['rank']<=3]
        bottom=[str(x['asn']) for x in r['top_bottom'] if x['period']==p and x['side']=='bottom' and x['rank']<=3]
        lines.append(f"|{p}|{', '.join(top)}|{', '.join(bottom)}|")
    lines += ['', '## 样本量和差额门槛敏感性', '',
              'threshold_sensitivity.csv 包含每段双向 count≥10/26/50/100 的共同支持比较，均限制在原月图达标 AS 对内；另要求三个时段归一化差额均≥5%。门槛会改变 AS 对组成，比较时不能把组成变化当成纯粹的精度改善。5% 使用同一已观测差额筛选，属于描述性敏感性检查，不是事先选定的独立验证集。', '',
              '## 解释边界', '',
              '- 时间复现的方向差异仍可能来自持续的接入套餐、端点和上下载角色组成；不能直接归因于 AS 间链路或运营商行为。',
              '- 十天段内和跨时段可能有重复 IP/用户；本实验不报告独立样本置信区间，也尚未运行随机方向对照。',
              '- RMS 仍对极端高速样本敏感；方向变化可能来自速度分布、服务角色或采样组成变化。低 count 排除不能消除这些因素。',
              '- 含环核心和 Hodge 反映不同性质：有向环检查依赖方向，Hodge 的循环分量也可能存在于无有向环的图中。', '',
              '## 数据核对与复现', '',
              f"校验了 {r['provenance']['verified_source_files']} 个来源文件及原图策略。30 个日累计量重建后，原月图全部 {r['provenance']['monthly_reconciliation']['arcs']:,} 条有向边的样本数、上传/下载来源次数完全一致；平方和最大相对差 {r['provenance']['monthly_reconciliation']['max_sum_sq_relative_error']:.3g}。", '',
              '```bash',f"MPLCONFIGDIR=/tmp/symas-mpl OPENBLAS_NUM_THREADS=2 .venv/bin/python -m graph.analyze_as_temporal_stability --min-count {count} --min-degree {degree}",
              '.venv/bin/python -m unittest discover -s tests -p test_as_temporal_stability.py -v','```', '',
              '图和分解中间结果：data/graphs/2026-09-temporal/{01-10,11-20,21-30}/。每段有全量 RMS 累计量、独立达标自然图、共同支持残量图、Hodge 中间结果。report.json 保存定义、来源哈希、统计和图文件哈希；原月图没有修改。']
    (out/'report.md').write_text('\n'.join(lines)+'\n')


def plot(r,out,panel,scores):
    os.environ.setdefault('MPLCONFIGDIR','/tmp/symas-mpl')
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    fig,axes=plt.subplots(2,3,figsize=(14,8),layout='constrained')
    keys=sorted(panel[r['periods'][0]])
    strong=np.array([all(panel[p][k]['normalized_gap']>=.05 for p in r['periods']) for k in keys])
    for i,c in enumerate(r['comparisons']):
        a,b=c['period_a'],c['period_b'];ax=axes[0,i]
        get=lambda p:np.array([panel[p][k]['signed_normalized_gap'] for k in keys])
        x,y=get(a),get(b)
        for mask,color,label in [(~strong,'#9ca8af','Other pairs'),(strong,'#bd6a3e','Gap >=5% in all periods')]:
            ax.scatter(x[mask],y[mask],s=13,alpha=.6,color=color,label=label,rasterized=True)
        ax.plot([-1,1],[-1,1],color='grey',lw=1,ls='--')
        ax.axhline(0,color='grey',lw=.5);ax.axvline(0,color='grey',lw=.5)
        ax.set_xlim(-1,1);ax.set_ylim(-1,1);ax.set_aspect('equal')
        ax.set_xlabel(f'Sep {a}: signed normalized gap');ax.set_ylabel(f'Sep {b}: signed normalized gap')
        ax.set_title(f"Direction agreement {pct(c['direction_agreement'])}\nSpearman = {number(c['signed_normalized_gap_spearman'])}")
        if i==0:ax.legend(fontsize=7,loc='upper left')
        aa={n['asn']:n for n in scores[a]};bb={n['asn']:n for n in scores[b]}
        nodes=[n for n in aa if aa[n]['fixed_degree']>=r['settings']['min_degree']]
        xx=np.array([aa[n]['net_per_fixed_edge_mbps'] for n in nodes]);yy=np.array([bb[n]['net_per_fixed_edge_mbps'] for n in nodes])
        ax=axes[1,i];ax.scatter(xx,yy,color='#247e96',s=18,alpha=.7)
        limit=max(np.max(abs(xx),initial=1),np.max(abs(yy),initial=1))*1.1
        ax.plot([-limit,limit],[-limit,limit],color='grey',lw=1,ls='--')
        ax.axhline(0,color='grey',lw=.5);ax.axvline(0,color='grey',lw=.5)
        ax.set_xscale('symlog',linthresh=5);ax.set_yscale('symlog',linthresh=5)
        ax.set_xlim(-limit,limit);ax.set_ylim(-limit,limit);ax.set_aspect('equal')
        ticks=[v for v in (-100,-10,0,10,100) if abs(v)<=limit]
        ax.set_xticks(ticks,[str(v) for v in ticks]);ax.set_yticks(ticks,[str(v) for v in ticks])
        ax.set_xlabel(f'Sep {a}: net residual / fixed degree (Mbps)')
        ax.set_ylabel(f'Sep {b}: net residual / fixed degree (Mbps)')
        ax.set_title(f"Node scores, degree >= {r['settings']['min_degree']} (n={len(nodes)})\nSpearman = {number(c['score_spearman'])}")
    fig.suptitle(f"September residual network: three ten-day periods\nFixed common support: {len(keys)} AS pairs; both counts >= {r['settings']['min_count']} in every period",fontsize=13)
    fig.savefig(out/'temporal_stability.svg');fig.savefig(out/'temporal_stability.png',dpi=180);plt.close(fig)
