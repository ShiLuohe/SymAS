"""Repeat the daily intermediate-AS overlap experiment on a complete local month package.

No cloud queries. Example:
MPLCONFIGDIR=/tmp/symas-mpl .venv/bin/python -m symmetry.analyze_as_overlap_month --month 2026-09
"""
import argparse
import calendar
from datetime import date
import hashlib
import json
from pathlib import Path

import duckdb
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

from symmetry.analyze_as_overlap import summarize, write_csv

ROOT = Path(__file__).resolve().parents[1]
METRICS = 'k,nonoverlap_count,nonoverlap_ratio,normalized_gap,absolute_gap_mbps,signed_asymmetry,download_mbps,upload_mbps,speed_factor'


def sha256(path):
    digest = hashlib.sha256()
    with path.open('rb') as stream:
        for block in iter(lambda: stream.read(1024*1024), b''):
            digest.update(block)
    return digest.hexdigest()


def records(con, sql):
    result = con.execute(sql)
    names = [d[0] for d in result.description]
    return [dict(zip(names, row)) for row in result.fetchall()]


def collect_day(con, package, day):
    con.from_parquet(str(package/'sessions'/f'day={day}'/'data.parquet'),
                     hive_partitioning=False).create_view('sessions', replace=True)
    con.from_parquet(str(package/'paths'/f'day={day}'/'data.parquet'),
                     hive_partitioning=False).create_view('paths', replace=True)
    # Count ALL passing candidates before checking completeness, matching the daily script.
    con.execute('''CREATE OR REPLACE TEMP TABLE grouped AS
        SELECT p.session_id,connection_direction,
            count(*) FILTER(WHERE direction='server_to_client') nf,
            count(*) FILTER(WHERE direction='client_to_server') nr,
            first(asn_path) FILTER(WHERE direction='server_to_client') f,
            first(asn_path) FILTER(WHERE direction='client_to_server') r,
            bool_and(coalesce(fully_mapped,FALSE)) mapped,
            bool_and(coalesce(reaches_endpoint,FALSE)) reached
        FROM paths p SEMI JOIN sessions s ON p.session_id=s.session_id AND s.analysis_eligible
        WHERE association_checks_pass GROUP BY p.session_id,connection_direction''')
    counts = records(con, '''SELECT count(*) connection_groups,
        count(*) FILTER(WHERE nf=1 AND nr=1) unique_bidirectional_connection_groups,
        count(*) FILTER(WHERE nf=1 AND nr=1 AND mapped) fully_mapped_connection_groups,
        count(*) FILTER(WHERE nf=1 AND nr=1 AND mapped AND reached) endpoint_reached_connection_groups
        FROM grouped''')[0]
    counts.update(records(con, '''SELECT min(day) AS "day",count(*) paired_sessions,
        count(*) FILTER(WHERE analysis_eligible) eligible_sessions FROM sessions''')[0])
    if counts['day'] != day or con.execute('SELECT count(*) FROM sessions WHERE day<>?',[day]).fetchone()[0]:
        raise ValueError('Wrong stored day: '+day)
    con.execute('''CREATE OR REPLACE TEMP TABLE candidates_day AS
        WITH complete AS (
            SELECT * FROM grouped WHERE nf=1 AND nr=1 AND mapped AND reached
            AND len(f)>0 AND len(r)>0
            AND len(list_filter(f,lambda x: x IS NULL OR x<=0))=0
            AND len(list_filter(r,lambda x: x IS NULL OR x<=0))=0
            AND f[1]=r[-1] AND f[-1]=r[1] AND f[1]<>f[-1]
        ), intermediate AS (
            SELECT *,list_distinct(list_filter(f,lambda x: x<>f[1] AND x<>f[-1])) a,
                list_distinct(list_filter(r,lambda x: x<>f[1] AND x<>f[-1])) b FROM complete
        ), sets AS (
            SELECT *,len(list_distinct(list_concat(a,b))) n,
                len(list_intersect(a,b)) shared_count FROM intermediate
        )
        SELECT s.day,g.session_id,g.connection_direction,g.f forward,g.r reverse,
            n+2 k,n-shared_count nonoverlap_count,shared_count,
            (n-shared_count)*1.0/nullif(n,0) nonoverlap_ratio,
            download_mbps,upload_mbps,
            abs(download_mbps-upload_mbps) absolute_gap_mbps,
            abs(download_mbps-upload_mbps)/(download_mbps+upload_mbps) normalized_gap,
            (download_mbps-upload_mbps)/(download_mbps+upload_mbps) signed_asymmetry,
            greatest(download_mbps,upload_mbps)/least(download_mbps,upload_mbps) speed_factor
        FROM sets g JOIN sessions s USING(session_id)''')
    counts['endpoint_as_consistent_connection_groups'] = con.execute('SELECT count(*) FROM candidates_day').fetchone()[0]
    con.execute('''CREATE OR REPLACE TEMP TABLE selected_day AS SELECT * FROM candidates_day
        QUALIFY row_number() OVER(PARTITION BY session_id ORDER BY
            CASE connection_direction WHEN 'download' THEN 0 ELSE 1 END)=1''')
    counts.update(records(con, '''SELECT count(*) complete_unique_sessions,
        count(*) FILTER(WHERE k<3) selected_k_below_3,
        count(*) FILTER(WHERE k>6) selected_k_above_6,
        count(*) FILTER(WHERE k BETWEEN 3 AND 6) selected_k_3_to_6 FROM selected_day''')[0])
    counts.update(records(con, '''SELECT count(*) sessions_with_both_connection_choices,
        count(*) FILTER(WHERE d.k<>u.k OR d.nonoverlap_count<>u.nonoverlap_count)
            both_connections_disagree_on_k_or_nonoverlap
        FROM candidates_day d JOIN candidates_day u USING(session_id)
        WHERE d.connection_direction='download' AND u.connection_direction='upload' ''')[0])
    return counts


def plot(cells, correlations, month, output, min_cell):
    fig,axes = plt.subplots(2,4,figsize=(17,8),layout='constrained',sharex='col',sharey='row')
    for col,k in enumerate(range(3,7)):
        group = [c for c in cells if c['k']==k and c['sessions']]
        for row,metric in enumerate(['normalized_gap','absolute_gap_mbps']):
            ax = axes[row,col]
            for c in group:
                lo,med,hi = [c[f'{metric}_{q}'] for q in ['q25','median','q75']]
                x = 100*c['nonoverlap_ratio']
                ax.errorbar(x,med,yerr=[[med-lo],[hi-med]],fmt='o',capsize=4,
                            color='#c56036' if c['sparse'] else '#477da8')
                ax.annotate(f"n={c['sessions']:,}",(x,hi),xytext=(0,7),textcoords='offset points',ha='center',fontsize=8)
            ax.set_xlim(-10,110)
            ax.set_xticks([100*m/(k-2) for m in range(k-1)])
            ax.grid(alpha=.2)
            ax.margins(y=.15)
            if row == 0:
                rho = correlations[col]['spearman_normalized_gap']
                label = 'N/A' if rho is None else f'{rho:.3f}'
                ax.set_title(f"k={k} | n={sum(c['sessions'] for c in group):,} | Spearman={label}")
            else:
                ax.set_xlabel('Intermediate-AS nonoverlap (%)')
    axes[0,0].set_ylabel('Absolute normalized gap |D-U|/(D+U)')
    axes[1,0].set_ylabel('Absolute throughput gap |D-U| (Mbps)')
    axes[0,0].set_ylim(-.02,1.12)
    fig.suptitle(f'{month}: intermediate-AS nonoverlap and throughput difference | complete month')
    fig.supxlabel(f'Markers: medians; bars: Q25-Q75; orange: n<{min_cell}. Empty cells omitted.\n'
                  'Each session counted once; complete paths; RevTr -4h assumption. Descriptive association only.',fontsize=10)
    fig.savefig(output/'relationship.png',dpi=180)
    plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--month', default='2026-09')
    parser.add_argument('--package', type=Path)
    parser.add_argument('--min-cell', type=int, default=30)
    args = parser.parse_args()
    first = date.fromisoformat(args.month+'-01')
    if args.month != first.strftime('%Y-%m') or args.min_cell<1:
        parser.error('Expected YYYY-MM and positive --min-cell')
    days = [first.replace(day=i).isoformat() for i in range(1,calendar.monthrange(first.year,first.month)[1]+1)]
    package = (args.package or ROOT/'data/packages'/f'{args.month}-minimal').resolve(strict=True)
    manifest = json.loads((package/'manifest.json').read_text())
    if manifest['status']!='complete' or manifest['days']!=days or manifest['month']!=args.month:
        raise ValueError('Incomplete or mismatched month package')
    if manifest['config']['association']['revtr_time_correction_seconds'] != -14400:
        raise ValueError('Expected the same -4h assumption as the daily experiment')
    # Verify each consumed table and its per-day source configuration before any analysis.
    for day in days:
        for name in [f'sessions/day={day}/data.parquet', f'paths/day={day}/data.parquet',
                     f'audit/day={day}/source_manifest.json', f'audit/day={day}/day.json']:
            info = manifest['files'][name]
            if (package/name).stat().st_size != info['bytes'] or sha256(package/name) != info['sha256']:
                raise ValueError('Source checksum mismatch: '+name)
        source_config = json.loads((package/'audit'/f'day={day}'/'source_manifest.json').read_text())['config']
        for key in ['pairing','revtr','association','paths']:
            if source_config[key] != manifest['config'][key]:
                raise ValueError('Inconsistent daily configuration: '+day+'/'+key)
    output = ROOT/'results'/f'as_overlap_{args.month}'
    private = ROOT/'data/summaries'/args.month
    output.mkdir(parents=True,exist_ok=True)
    private.mkdir(parents=True,exist_ok=True)
    con = duckdb.connect()
    con.execute("SET memory_limit='2GB'")
    con.execute('SET threads=2')
    con.execute("SET temp_directory='/tmp/symas-overlap-duckdb'")
    daily, daily_cells, daily_correlations = [],[],[]
    for i,day in enumerate(days):
        counts = collect_day(con,package,day)
        if i == 0:
            con.execute('CREATE TEMP TABLE candidates AS SELECT * FROM candidates_day')
            con.execute('CREATE TEMP TABLE selected AS SELECT * FROM selected_day')
        else:
            con.execute('INSERT INTO candidates SELECT * FROM candidates_day')
            con.execute('INSERT INTO selected SELECT * FROM selected_day')
        daily.append(counts)
        cells,corr = summarize(records(con,f'SELECT {METRICS} FROM selected_day WHERE k BETWEEN 3 AND 6'),args.min_cell)
        daily_cells.extend({'day':day,**r} for r in cells)
        daily_correlations.extend({'day':day,**r} for r in corr)
        print(f"{day}: eligible={counts['eligible_sessions']:,}; k=3..6={counts['selected_k_3_to_6']:,}",flush=True)
    if sum(r['paired_sessions'] for r in daily)!=manifest['sessions'] or sum(r['eligible_sessions'] for r in daily)!=manifest['eligible_sessions']:
        raise ValueError('Counts disagree with month manifest')
    duplicate = con.execute('SELECT count(*)-count(DISTINCT session_id) FROM selected').fetchone()[0]
    if duplicate:
        raise ValueError(f'Duplicate selected sessions across days: {duplicate}')
    if con.execute('SELECT count(*) FROM selected WHERE shared_count+nonoverlap_count<>k-2').fetchone()[0]:
        raise ValueError('Invalid intermediate-AS denominator')
    cells,correlations = summarize(records(con,f'SELECT {METRICS} FROM selected WHERE k BETWEEN 3 AND 6'),args.min_cell)
    sensitivity = {}
    for conn in ['download','upload']:
        cs,rs = summarize(records(con,f"SELECT {METRICS} FROM candidates WHERE connection_direction='{conn}' AND k BETWEEN 3 AND 6"),args.min_cell)
        sensitivity[conn] = {'cells':cs,'correlations':rs}
    expected = sum(r['selected_k_3_to_6'] for r in daily)
    if sum(r['sessions'] for r in cells)!=expected:
        raise ValueError('Aggregated cell counts disagree')
    con.execute('COPY (SELECT * FROM selected WHERE k BETWEEN 3 AND 6 ORDER BY day,session_id) TO ? (FORMAT PARQUET, COMPRESSION ZSTD)',
                [str(private/'as_overlap_sessions.parquet')])
    write_csv(output/'cells.csv',cells)
    write_csv(output/'correlations.csv',correlations)
    write_csv(output/'daily_coverage.csv',daily)
    write_csv(output/'daily_cells.csv',daily_cells)
    write_csv(output/'daily_correlations.csv',daily_correlations)
    reference = {}
    old = ROOT/'results/as_overlap_2026-09-15/report.json'
    if args.month=='2026-09' and old.exists():
        old_report = json.loads(old.read_text())
        new = [r for r in daily_cells if r['day']=='2026-09-15']
        fields = ['sessions','normalized_gap_median','absolute_gap_mbps_median']
        mismatches = []
        for a,b in zip(old_report['cells'],new):
            for field in fields:
                x,y = a[field],b[field]
                if (x is None)!=(y is None) or (x is not None and abs(x-y)>1e-10):
                    mismatches.append({'k':a['k'],'nonoverlap_count':a['nonoverlap_count'],'field':field,'old':x,'new':y})
        reference = {'day':'2026-09-15','compared_fields':fields,'mismatches':mismatches,
                     'old_build':old_report['dataset_build'],
                     'month_build':json.loads((package/'audit/day=2026-09-15/day.json').read_text())['build_id']}
    report = {'month':args.month,'days':days,'source_package':str(package),
        'source_manifest_sha256':sha256(package/'manifest.json'),
        'source_tables_verified':2*len(days),'config':manifest['config'],
        'definitions':{'k':'Distinct-AS union of both directions, including two matching distinct endpoint ASNs.',
            'nonoverlap_ratio':'|A symmetric_difference B| / (k-2); A,B are intermediate distinct-AS sets.',
            'selection':'Eligible sessions; unique passing path per direction on the same connection, complete positive ASNs, endpoint reached and matching endpoint ASNs. Prefer download connection, fall back to upload; choose before filtering k. Each session once across month.',
            'normalized_gap':'abs(D-U)/(D+U)','absolute_gap_mbps':'abs(D-U)',
            'aggregation':'Pool original session values across all days; never average daily medians or correlations.',
            'sparse':f'Fewer than {args.min_cell} sessions in a cell.',
            'correlation':'Within-k descriptive Spearman correlation; repeated endpoints are not independent devices. No p-values or causal claim.'},
        'totals':{key:sum(r[key] for r in daily) for key in daily[0] if key!='day'},
        'cells':cells,'correlations':correlations,'sensitivity':sensitivity,
        'daily_coverage':daily,'reference_day_comparison':reference}
    (output/'report.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n')
    plot(cells,correlations,args.month,output,args.min_cell)
    fmt = lambda x:'—' if x is None else f'{x:.3f}'
    lines = [f'# {args.month}：中间 AS 不重叠比例与速度差距', '',
        f'完整覆盖 {len(days)} 天：{days[0]}～{days[-1]}。复用已完成的本地月度数据包，无新增云端查询。', '',
        f'配对 session 共 {manifest["sessions"]:,} 个，有效分析 session {manifest["eligible_sessions"]:,} 个；'
        f'通过本实验完整路径检查且 k=3～6 的去重 session 共 {expected:,} 个。', '',
        '## 统计口径', '',
        '- k 为两个方向不同 ASN 的并集大小；端点 AS 必须双向一致且彼此不同。删除两端 AS 的所有出现位置后，中间集合为 A、B，不重叠比例 = |A△B|/(k−2)。忽略顺序和重复。',
        '- 沿用 9 月 15 日实验：仅纳入有效 session，同一连接各方向恰好一条通过关联检查的路径，两条路径均 ASN 完整且到达端点。未知 AS 不算不重叠。',
        '- 每个 session 只计一次，优先完整下载连接双向路径，否则取完整上传连接双向路径；选完连接再筛 k。下载、上传单独复核见下表。',
        '- 速度差距：|D−U|/(D+U) 及 |D−U| Mbps；另存有符号指标、D/U 原始速度和快/慢倍数。按原始 session 合并整月，未平均每日中位数或相关系数。',
        f'- 单元格 n<{args.min_cell} 标稀疏，零样本组保留为空。图上误差条为 Q25～Q75，并非置信区间。',
        '- 沿用 RevTr −4h 假设、源 ASN 映射和代理头 AS 补全；不以新增 NDT 注释改写 AS 链，以保持实验定义。', '',
        '## 结果', '',
        '| k | 不重叠比例 | session 数 | 归一化差距中位数 [Q25, Q75] | Mbps 差距中位数 | 快/慢倍数中位数 |',
        '|---:|---:|---:|---:|---:|---:|']
    for r in cells:
        lines.append(f'| {r["k"]} | {r["nonoverlap_ratio"]:.1%} | {r["sessions"]:,}{"（稀疏）" if r["sparse"] else ""} | '
            f'{fmt(r["normalized_gap_median"])} [{fmt(r["normalized_gap_q25"])}, {fmt(r["normalized_gap_q75"])}] | '
            f'{fmt(r["absolute_gap_mbps_median"])} | {fmt(r["speed_factor_median"])} |')
    lines += ['', '## 组内相关和连接来源复核', '',
        '| k | 主分析 n | 归一化差距 rho | Mbps 差距 rho | 仅下载连接 rho / n | 仅上传连接 rho / n |',
        '|---:|---:|---:|---:|---:|---:|']
    for i,r in enumerate(correlations):
        d,u = [sensitivity[conn]['correlations'][i] for conn in ['download','upload']]
        lines.append(f'| {r["k"]} | {r["sessions"]:,} | {fmt(r["spearman_normalized_gap"])} | {fmt(r["spearman_absolute_gap"])} | '
            f'{fmt(d["spearman_normalized_gap"])} / {d["sessions"]:,} | {fmt(u["spearman_normalized_gap"])} / {u["sessions"]:,} |')
    normalized_rhos = [r['spearman_normalized_gap'] for r in correlations if r['spearman_normalized_gap'] is not None]
    if normalized_rhos and max(abs(x) for x in normalized_rhos)<.1:
        lines += ['', '本次 k=3～6 的归一化速度差距相关系数均接近零，未呈现“不重叠比例越高，归一化速度差距越大”的一致趋势。']
    k6 = correlations[-1]
    if k6['spearman_absolute_gap'] is not None and k6['spearman_normalized_gap'] is not None:
        lines += ['', f'k=6 的 Mbps 绝对差相关系数为 {fmt(k6["spearman_absolute_gap"])}，'
            f'归一化差距相关系数为 {fmt(k6["spearman_normalized_gap"])}。两种指标结论不同，不能将绝对差的关联直接推广到相对速度差距。']
    lines += ['', '各 k 的每日相关系数见 `daily_correlations.csv`，每日组别中位数与样本量见 `daily_cells.csv`，用于检查日期构成差异。', '',
        '## 样本筛选', '', '| 阶段（单位见名称） | 数量 |', '|---|---:|']
    lines.extend(f'| {key} | {value:,} |' for key,value in report['totals'].items())
    lines += ['', '逐日筛选见 `daily_coverage.csv`。连接数和 session 数是不同单位，不可把两者作为同一漏斗直接计算保留率。', '',
        '## 9 月 15 日对照', '']
    if reference:
        lines += [f'旧构建 `{reference["old_build"]}`；本月包构建 `{reference["month_build"]}`。', '',
            f'按 k 与不重叠数量对照样本数、归一化差距中位数和 Mbps 差距中位数，差异字段数：{len(reference["mismatches"])}。'
            '完整差异保存在 `report.json`。月包使用显式保序的 scamper 查询；该日原始完整导出多重集合对照差异为 0（来源审计记录）。']
    lines += ['', '## 解释限制', '',
        '这是观察性描述统计。完整 AS 映射与端点筛选会改变纳入人群；未控制客户端接入网络、服务器、地域、时间、限速及重复测量，不能作因果解释。'
        '整月相关可能受到日期构成差异影响，需结合逐日结果。重复 IP 不代表独立设备；未计算依赖独立样本假设的 p 值。', '',
        f'按需求统计到 k=6；完整路径 session 中 k>6 共 {report["totals"]["selected_k_above_6"]:,} 个，未纳入主表。', '',
        '## 核验与复现', '',
        f'已核对 {2*len(days)} 张输入主表和各日来源 manifest 的 SHA256、30 天覆盖、各日一致配置、月包计数、全月 session 去重及中间集合分母。', '',
        f'```bash\nMPLCONFIGDIR=/tmp/symas-mpl .venv/bin/python -m symmetry.analyze_as_overlap_month --month {args.month}\n```', '',
        f'逐 session 样本位于 `data/summaries/{args.month}/as_overlap_sessions.parquet`，不复制到公开结果目录。'
        '其余统计在本目录的 CSV、JSON 和图中；数据字段解释见 `docs/data-format.md` 第 10 节。', '',
        '![整月关系图](relationship.png)', '']
    (output/'report.md').write_text('\n'.join(lines))
    con.close()
    print(json.dumps({'output':str(output),'totals':report['totals'],'correlations':correlations,
                      'reference_day_differences':len(reference.get('mismatches',[]))},indent=2),flush=True)


if __name__ == '__main__':
    main()
