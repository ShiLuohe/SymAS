"""Describe intermediate-AS nonoverlap versus paired throughput, using local data only.

Run: .venv/bin/python -m symmetry.analyze_as_overlap --day 2026-09-15
"""
import argparse
from collections import Counter, defaultdict
import csv
from datetime import date
import hashlib
import json
from pathlib import Path

import duckdb
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import numpy as np


def path_metrics(forward, reverse):
    """Require known, matching endpoints; unknown ASNs cannot prove nonoverlap."""
    if not forward or not reverse or any(x is None or x <= 0 for x in forward + reverse):
        return None
    if forward[0] != reverse[-1] or forward[-1] != reverse[0] or forward[0] == forward[-1]:
        return None
    endpoints = {forward[0], forward[-1]}
    a, b = set(forward) - endpoints, set(reverse) - endpoints
    return {'k': len(a | b) + 2, 'nonoverlap_count': len(a ^ b),
            'shared_count': len(a & b), 'forward': forward, 'reverse': reverse}


def spearman(x, y):
    """Descriptive rank correlation, with average ranks for ties; no independence claim."""
    def ranks(values):
        values = np.asarray(values)
        order = np.argsort(values, kind='stable')
        result = np.empty(len(values), dtype=float)
        start = 0
        while start < len(values):
            end = start + 1
            while end < len(values) and values[order[end]] == values[order[start]]:
                end += 1
            result[order[start:end]] = (start + end - 1) / 2
            start = end
        return result
    if len(x) < 3 or len(set(x)) < 2 or len(set(y)) < 2:
        return None
    return float(np.corrcoef(ranks(x), ranks(y))[0, 1])


def summarize(rows, min_cell):
    cells, correlations = [], []
    metrics = ['normalized_gap', 'absolute_gap_mbps', 'signed_asymmetry',
               'download_mbps', 'upload_mbps', 'speed_factor']
    for k in range(3, 7):
        group = [r for r in rows if r['k'] == k]
        correlations.append({'k': k, 'sessions': len(group),
            'spearman_normalized_gap': spearman([r['nonoverlap_ratio'] for r in group],
                                               [r['normalized_gap'] for r in group]),
            'spearman_absolute_gap': spearman([r['nonoverlap_ratio'] for r in group],
                                             [r['absolute_gap_mbps'] for r in group])})
        for m in range(k - 1):
            sample = [r for r in group if r['nonoverlap_count'] == m]
            cell = {'k': k, 'nonoverlap_count': m, 'nonoverlap_ratio': m/(k-2),
                    'sessions': len(sample), 'sparse': len(sample) < min_cell}
            for metric in metrics:
                q = np.quantile([r[metric] for r in sample], [.25, .5, .75]) if sample else [None]*3
                for key, value in zip(['q25', 'median', 'q75'], q):
                    cell[f'{metric}_{key}'] = None if value is None else float(value)
            cells.append(cell)
    return cells, correlations


def write_csv(path, rows):
    with path.open('w', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--day', type=date.fromisoformat, default=date(2026, 9, 15))
    parser.add_argument('--min-cell', type=int, default=30)
    args = parser.parse_args()
    if args.min_cell < 1:
        parser.error('--min-cell must be positive')
    root = Path(__file__).resolve().parents[1]
    source = (root/'data/datasets'/str(args.day)/'current').resolve(strict=True)
    output = root/'results'/f'as_overlap_{args.day}'
    output.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    eligible_path = source/'analysis_eligible_sessions.parquet'
    con.from_parquet(str(eligible_path)).create_view('eligible')
    speeds = {sid: (d,u) for sid,d,u in con.execute(
        'SELECT session_id,download_mbps,upload_mbps FROM eligible').fetchall()}
    records = con.execute('''SELECT a.session_id,connection_direction,direction,asn_path,
            fully_mapped,reaches_endpoint
        FROM read_parquet(?) a SEMI JOIN eligible USING(session_id)
        WHERE association_checks_pass''', [str(source/'session_paths.parquet')]).fetchall()
    groups = defaultdict(lambda: defaultdict(list))
    for sid,conn,direction,path,full,reaches in records:
        groups[sid,conn][direction].append((path,full,reaches))
    funnel = Counter({'eligible_sessions': len(speeds), 'connection_groups': len(groups)})
    valid = defaultdict(dict)
    for (sid,conn), paths in groups.items():
        if any(len(paths[d]) != 1 for d in ['server_to_client','client_to_server']):
            continue
        funnel['unique_bidirectional_connection_groups'] += 1
        f,r = [paths[d][0] for d in ['server_to_client','client_to_server']]
        if not (f[1] and r[1]):
            continue
        funnel['fully_mapped_connection_groups'] += 1
        if not (f[2] and r[2]):
            continue
        funnel['endpoint_reached_connection_groups'] += 1
        metric = path_metrics(f[0],r[0])
        if metric is None:
            continue
        funnel['endpoint_as_consistent_connection_groups'] += 1
        d,u = speeds[sid]
        assert np.isfinite(d) and np.isfinite(u) and d > 0 and u > 0
        k = metric['k']
        metric.update(session_id=sid, connection_direction=conn,
                      nonoverlap_ratio=metric['nonoverlap_count']/(k-2) if k > 2 else None,
                      download_mbps=d,upload_mbps=u,absolute_gap_mbps=abs(d-u),
                      normalized_gap=abs(d-u)/(d+u),signed_asymmetry=(d-u)/(d+u),
                      speed_factor=max(d,u)/min(d,u))
        valid[sid][conn] = metric
    selected = [paths.get('download',paths.get('upload')) for paths in valid.values()]
    funnel['complete_unique_sessions'] = len(selected)
    funnel['selected_k_below_3'] = sum(r['k'] < 3 for r in selected)
    funnel['selected_k_above_6'] = sum(r['k'] > 6 for r in selected)
    selected_range = [r for r in selected if 3 <= r['k'] <= 6]
    funnel['selected_k_3_to_6'] = len(selected_range)
    both = [v for v in valid.values() if len(v) == 2]
    funnel['sessions_with_both_connection_choices'] = len(both)
    funnel['both_connections_disagree_on_k_or_nonoverlap'] = sum(
        (v['download']['k'],v['download']['nonoverlap_count']) !=
        (v['upload']['k'],v['upload']['nonoverlap_count']) for v in both)
    cells, correlations = summarize(selected, args.min_cell)
    sensitivity = {}
    for conn in ['download','upload']:
        rows = [paths[conn] for paths in valid.values() if conn in paths]
        a,b = summarize(rows,args.min_cell)
        sensitivity[conn] = {'cells':a,'correlations':b}
    assert len({r['session_id'] for r in selected}) == len(selected)
    assert sum(c['sessions'] for c in cells) == len(selected_range)
    assert all(r['shared_count']+r['nonoverlap_count'] == r['k']-2 for r in selected)
    write_csv(output/'cells.csv',cells)
    write_csv(output/'correlations.csv',correlations)
    # Session identifiers and paths stay with the ignored analysis data, outside shareable results.
    private = root/'data/summaries'/str(args.day)
    private.mkdir(parents=True,exist_ok=True)
    con.register('sample_rows', __import__('pyarrow').Table.from_pylist(selected_range))
    con.execute('COPY sample_rows TO ? (FORMAT PARQUET, COMPRESSION ZSTD)',
                [str(private/'as_overlap_sessions.parquet')])
    config = json.loads((source/'resolved_config.json').read_text())
    report = {'day':str(args.day),'dataset_build':source.name,
              'revtr_time_correction_seconds':config['association']['revtr_time_correction_seconds'],
              'selection':'Each eligible session once; prefer complete download-connection bidirectional paths, otherwise complete upload-connection paths. Select before filtering k.',
              'definitions':{'k':'Distinct-AS union across both directions, including two distinct endpoint ASNs.',
                  'nonoverlap_ratio':'|A symmetric_difference B| / |A union B|, where A,B exclude both endpoint ASNs. Denominator k-2.',
                  'normalized_gap':'abs(D-U)/(D+U)', 'absolute_gap_mbps':'abs(D-U)',
                  'speed_factor':'max(D,U)/min(D,U)',
                  'interval':'Q25-Q75 of session values, not a confidence interval.',
                  'sparse':f'Cells with fewer than {args.min_cell} sessions; descriptive only.',
                  'correlation':'Within-k Spearman rank correlation; no p-values or causal interpretation.'},
              'funnel':dict(funnel),'cells':cells,'correlations':correlations,
              'sensitivity':sensitivity,
              'source_sha256':{name:hashlib.sha256((source/name).read_bytes()).hexdigest()
                               for name in ['manifest.json','resolved_config.json','analysis_eligible_sessions.parquet','session_paths.parquet']}}
    (output/'report.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n')
    fig, axes = plt.subplots(2,4,figsize=(17,8),layout='constrained',sharex='col',sharey='row')
    for col,k in enumerate(range(3,7)):
        group = [c for c in cells if c['k']==k and c['sessions']]
        for row,metric in enumerate(['normalized_gap','absolute_gap_mbps']):
            ax = axes[row,col]
            for c in group:
                med,lo,hi = [c[f'{metric}_{q}'] for q in ['median','q25','q75']]
                x = 100*c['nonoverlap_ratio']
                ax.errorbar(x,med,yerr=[[med-lo],[hi-med]],fmt='o',capsize=4,
                            color='#c56036' if c['sparse'] else '#477da8')
                ax.annotate(f"n={c['sessions']}",(x,hi),xytext=(0,7),
                            textcoords='offset points',ha='center',fontsize=8)
            ax.set_xlim(-10,110)
            ax.set_xticks([100*m/(k-2) for m in range(k-1)])
            ax.grid(alpha=.2)
            if row == 0:
                total=sum(c['sessions'] for c in group)
                rho=correlations[col]['spearman_normalized_gap']
                ax.set_title(f'k={k} | n={total:,} | Spearman={rho:.3f}' if rho is not None else f'k={k} | n={total:,}')
            else:
                ax.set_xlabel('Intermediate-AS nonoverlap (%)')
                ax.margins(y=.15)
    axes[0,0].set_ylabel('Absolute normalized gap |D-U|/(D+U)')
    axes[1,0].set_ylabel('Absolute throughput gap |D-U| (Mbps)')
    axes[0,0].set_ylim(-.02,1.12)
    fig.suptitle(f'{args.day}: intermediate-AS nonoverlap and throughput difference')
    fig.supxlabel(f'Markers: medians; bars: Q25-Q75; orange: n<{args.min_cell}; empty cells omitted.\n'
                  'One sample per session; complete paths and matching endpoint ASNs; RevTr -4h assumption. Descriptive association only.',fontsize=10)
    fig.savefig(output/'relationship.png',dpi=180)
    plt.close(fig)
    lines = [f'# {args.day}：中间 AS 不重叠比例与速度差距', '',
        f'构建：`{source.name}`；RevTr 时间校正：{report["revtr_time_correction_seconds"]} 秒（沿用文档中的 −4h 假设）。', '',
        '## 统计口径', '',
        '- k 是双向路径不同 ASN 的并集大小，包含客户端和服务器两个端点 AS。两端 ASN 必须不同且双向一致。',
        '- 去掉两个端点 AS 的所有出现位置后得到集合 A、B。不重叠比例 = |A△B| / |A∪B| = 不共享中间 AS 数 / (k−2)。忽略顺序与重复，不能识别顺序变化。',
        '- 仅使用 analysis_eligible session；同一连接两个方向均须唯一、通过关联检查、ASN 完整且到达端点。不将未知 ASN 当不重叠。',
        '- 每个 session 计一次：先选完整的下载连接双向路径，否则选完整的上传连接双向路径，随后筛 k；不把两个连接各算独立样本。这里是同一连接的正反路径，不是把下载连接正向与上传连接反向拼接。',
        '- 速度差距主指标为 |D−U|/(D+U)，辅以 |D−U|（Mbps）、有符号 (D−U)/(D+U) 和快/慢速度倍数；CSV 同时含 D、U 的中位数与四分位数。',
        f'- 单元格 n<{args.min_cell} 标为稀疏。仍展示稀疏组，避免选择性丢弃；不据此推断稳定趋势。误差条是样本四分位范围，不是置信区间。', '',
        '## 样本筛选', '', '| 阶段 | 数量 |', '|---|---:|']
    lines += [f'| {key} | {value:,} |' for key,value in funnel.items()]
    lines += ['', '## 分组结果', '',
        '| k | 不重叠比例 | session 数 | 归一化差距中位数 [Q25, Q75] | Mbps 绝对差中位数 | 快/慢倍数中位数 |',
        '|---:|---:|---:|---:|---:|---:|']
    for c in cells:
        q=lambda field: '—' if c[field] is None else f'{c[field]:.3f}'
        lines.append(f'| {c["k"]} | {c["nonoverlap_ratio"]:.1%} | {c["sessions"]}{"（稀疏）" if c["sparse"] else ""} | '
                     f'{q("normalized_gap_median")} [{q("normalized_gap_q25")}, {q("normalized_gap_q75")}] | '
                     f'{q("absolute_gap_mbps_median")} | {q("speed_factor_median")} |')
    lines += ['', '## 组内关系与复核', '',
        '| k | 主分析 n | Spearman：归一化差距 | Spearman：Mbps 差距 | 仅下载连接 rho / n | 仅上传连接 rho / n |',
        '|---:|---:|---:|---:|---:|---:|']
    fmt=lambda v:'—' if v is None else f'{v:.3f}'
    for i,r in enumerate(correlations):
        d,u=[sensitivity[conn]['correlations'][i] for conn in ['download','upload']]
        lines.append(f'| {r["k"]} | {r["sessions"]} | {fmt(r["spearman_normalized_gap"])} | {fmt(r["spearman_absolute_gap"])} | '
                     f'{fmt(d["spearman_normalized_gap"])} / {d["sessions"]} | {fmt(u["spearman_normalized_gap"])} / {u["sessions"]} |')
    lines += ['', '## 解读边界', '',
        f'主统计按要求止于 k=6；k>6 共 {funnel["selected_k_above_6"]} 个 session。零样本组保留为空，不能解释为差距为零。', '',
        '这些是单日样本中的描述性关系。不同 k 不混合估计，重复客户端/服务器、接入限速、地域等未控制；相关系数不表示路由差异造成速度差异。完整路径筛选带来选择偏差。', '',
        '沿用当前映射与代理服务器头 AS 补全；端点 ASN 一致是内部一致性检查，不是独立验证真实端点 ASN。−4h 校正及同站点代理假设见 `docs/daily-dataset.md`。', '',
        '## 复现', '', f'```bash\n.venv/bin/python -m symmetry.analyze_as_overlap --day {args.day}\n```', '',
        '`cells.csv` 为完整分组统计；`correlations.csv` 为组内相关；`report.json` 含筛选漏斗、来源哈希与上传/下载独立复核。',
        f'逐 session 样本（含路径，不含 IP）位于 `data/summaries/{args.day}/as_overlap_sessions.parquet`。', '',
        '![统计图](relationship.png)', '']
    (output/'report.md').write_text('\n'.join(lines))
    con.close()
    print(json.dumps({'output':str(output),'funnel':dict(funnel),'correlations':correlations},indent=2))


if __name__ == '__main__':
    main()
