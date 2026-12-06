"""Summarize a completed daily build using local files and its saved configuration.

python -m processing.summarize_day --day 2026-09-15
Writes Markdown and JSON to data/summaries/YYYY-MM-DD/. No cloud queries.
"""
import argparse
import datetime as dt
import hashlib
import json
import tempfile
from pathlib import Path

import duckdb


ROOT=Path(__file__).resolve().parents[1]


def scalar(con,sql,params=None):
    return con.execute(sql,params or {}).fetchall()[0][0]


def funnel(identifier,title,unit,counts,note=''):
    stages=[];previous=None
    for label,count in counts:
        count=int(count)
        if previous is not None and count>previous:
            raise ValueError(f'Non-monotonic funnel {identifier}: {label}')
        stages.append({'stage':label,'remaining':count,
                       'excluded':None if previous is None else previous-count,
                       'retention_percent':None if not previous else round(100*count/previous,2)})
        previous=count
    return {'id':identifier,'title':title,'unit':unit,'note':note,'stages':stages}


def cumulative_counts(con,table,conditions):
    clauses=['TRUE'];expressions=['count(*)']
    for _,condition in conditions:
        clauses.append('coalesce(('+condition+'),FALSE)')
        expressions.append('count(*) FILTER (WHERE '+' AND '.join(clauses)+')')
    return con.execute('SELECT '+','.join(expressions)+' FROM '+table).fetchall()[0]


def association_conditions(config):
    policy="server_ip_match OR direction='client_to_server'" if config['allow_revtr_site_proxy'] else 'server_ip_match'
    time_label='校正后时间差' if config.get('revtr_time_correction_seconds',0) else '时间差'
    return [
        ('可线性表示','is_linear'),
        ('至少有一个已知 ASN','usable_as_path'),
        ('UUID 一致','uuid_consistent'),
        ('客户端端点匹配','client_ip_match'),
        ('服务器端点/站点代理策略通过',policy),
        ('完整 ASN 检查'+('' if config['require_complete_as_paths'] else '（未启用）'),
         'fully_mapped' if config['require_complete_as_paths'] else 'TRUE'),
        (f"{time_label} ≤ {config['max_time_gap_seconds']:g} 秒",'time_match'),
    ]


def paired_path_sessions(con,predicate,unique=False):
    operator='=1' if unique else '>0'
    return scalar(con,f'''WITH g AS (
        SELECT session_id,connection_direction,
          count(*) FILTER(WHERE direction='server_to_client') AS forward_count,
          count(*) FILTER(WHERE direction='client_to_server') AS reverse_count
        FROM associations WHERE {predicate} GROUP BY session_id,connection_direction
    ) SELECT count(DISTINCT g.session_id) FROM g JOIN sessions s USING(session_id)
      WHERE s.throughput_valid AND forward_count{operator} AND reverse_count{operator}''')


def summarize(day,data_dir):
    data_dir=Path(data_dir)
    # Pin a generation before reading so a concurrent build cannot mix artifacts.
    generation=(data_dir/'datasets'/day/'current').resolve(strict=True)
    manifest=json.loads((generation/'manifest.json').read_text())
    if manifest['day']!=day:raise ValueError('Manifest date differs from requested date')
    config=manifest['config']
    sources={'ndt':data_dir/'ndt'/f'{day}.parquet',
             'revtr':data_dir/'paths'/day/'revtr.parquet',
             'scamper':data_dir/'paths'/day/'scamper.parquet'}
    for name,path in sources.items():
        expected=manifest['input_fingerprints'][name]
        if path.stat().st_size!=expected['bytes']:
            raise ValueError(f'source {name} changed since this dataset was built; rebuild first')
        with path.open('rb') as stream:checksum=hashlib.file_digest(stream,'sha256').hexdigest()
        if checksum!=expected['sha256']:
            raise ValueError(f'source {name} changed since this dataset was built; rebuild first')
    scratch=tempfile.TemporaryDirectory(prefix='cs395t-summary-')
    con=duckdb.connect()
    try:
        con.execute('SET temp_directory=?',[scratch.name]).fetchall()
        con.execute(f"SET memory_limit='{config['local']['memory_limit_gib']}GB'").fetchall()
        con.execute('SET threads=?',[config['local']['threads']]).fetchall()
        con.execute("SET TimeZone='UTC'").fetchall()
        for name,path in sources.items():con.from_parquet(str(path)).create_view(name)
        for name,file in [('sessions','sessions.parquet'),('observations','path_observations.parquet'),
                          ('associations','session_paths.parquet')]:
            con.from_parquet(str(generation/file)).create_view(name)
        totals={name+'_rows':scalar(con,'SELECT count(*) FROM '+name) for name in sources}
        for key,condition in [('sessions','TRUE'),('valid_throughput_sessions','throughput_valid'),
                              ('bidirectional_sessions','has_bidirectional_as_paths'),
                              ('valid_bidirectional_sessions','throughput_valid AND has_bidirectional_as_paths'),
                              ('analysis_eligible_sessions','analysis_eligible')]:
            totals[key]=scalar(con,'SELECT count(*) FROM sessions WHERE '+condition)
        report={'day':day,'build_id':manifest['build_id'],'generation':str(generation),
                'config':config,'totals':totals,'funnels':[],
                'notes':[
                    '所有数字均来自本地导出与该次构建；使用 manifest 中保存的配置，不读取当前默认配置。',
                    '每个表内为累计筛选，本步排除数可相加；不同单位、分支和独立失败原因之间不能相加。',
                    'NDT 起点是已导出的 slim 数据；下载前非空 UUID/IP 筛选损耗未记录，不能还原 BigQuery 原表总数。',
                    'scamper 起点已经过下载时的 RevTr UUID 预选，不是全天 scamper 原表总数；预选前损耗未知。',
                    '除精确去重外，路径解析/检查失败的观测仍保存在明细；下列表格描述筛选视图，不表示从主表物理删除。',
                    '主表保留所有配对 session；速度有效、双向序列可用、严格检查通过是不同口径。',
                ]}
        correction=config['association'].get('revtr_time_correction_seconds',0)
        report['notes'].append(f'RevTr 时间校正量为 {correction:g} 秒：校正时间 = 原始时间 + 校正量；正向路径校正量为 0。'
            +('该非零校正基于显式偏差假设，未证明上游根因。' if correction else ''))
        columns={row[0] for row in con.execute('DESCRIBE associations').fetchall()}
        if correction and 'adjusted_ndt_time_gap_seconds' not in columns:
            raise ValueError('Configured correction is missing from saved association artifacts')
        raw_match='raw_time_match' if 'raw_time_match' in columns else 'time_match'
        adjusted_gap='adjusted_ndt_time_gap_seconds' if 'adjusted_ndt_time_gap_seconds' in columns else 'ndt_time_gap_seconds'
        result=con.execute(f'''SELECT direction,count(*) AS rows,
            count(*) FILTER(WHERE {raw_match}) AS raw_time_matches,
            count(*) FILTER(WHERE time_match) AS adjusted_time_matches,
            median(ndt_time_gap_seconds) AS raw_median_gap_seconds,
            median({adjusted_gap}) AS adjusted_median_gap_seconds
            FROM associations GROUP BY direction ORDER BY direction''')
        names=[field[0] for field in result.description]
        report['timing_diagnostics']=[dict(zip(names,row)) for row in result.fetchall()]
        quality=config['revtr']
        selected='''uuid IS NOT NULL AND (NOT $require_reaches OR stop_reason='REACHES')
          AND ($allow_fallback OR is_fallback=FALSE)
          AND len(list_filter(hops,lambda h: list_contains($exclude_hop_types,h.hop_type)))=0'''
        con.execute('CREATE TEMP TABLE selected_revtr AS SELECT * FROM revtr WHERE '+selected,quality).fetchall()
        con.execute('CREATE TEMP TABLE anchors AS SELECT DISTINCT uuid FROM selected_revtr').fetchall()
        rev_conditions=[('UUID 非空','uuid IS NOT NULL'),
            ('到达目标'+('' if quality['require_reaches'] else '（未要求）'),
             "stop_reason='REACHES'" if quality['require_reaches'] else 'TRUE'),
            ('排除 fallback'+('（未启用）' if quality['allow_fallback'] else ''),
             'TRUE' if quality['allow_fallback'] else 'is_fallback=FALSE')]
        # Bind the list once in a view to keep every quality step cumulative.
        con.execute('''CREATE TEMP TABLE rev_quality AS SELECT *,
            len(list_filter(hops,lambda h: list_contains($types,h.hop_type)))=0 AS allowed_hop_types
            FROM revtr''',{'types':quality['exclude_hop_types']}).fetchall()
        rev_conditions.append((f"排除 hop types {quality['exclude_hop_types']}",'allowed_hop_types'))
        numbers=cumulative_counts(con,'rev_quality',rev_conditions)
        reverse_obs=scalar(con,"SELECT count(*) FROM observations WHERE direction='client_to_server'")
        report['funnels'].append(funnel('revtr','RevTr 质量筛选与精确去重','路径记录',
            [('本地 RevTr 导出',numbers[0])]+[(label,n) for (label,_),n in zip(rev_conditions,numbers[1:])]
            +[('规范化后精确去重',reverse_obs)]))
        matching_uuids=scalar(con,'SELECT count(*) FROM anchors WHERE uuid IN (SELECT uuid FROM ndt)')
        report['funnels'].append(funnel('revtr_uuid','RevTr → NDT UUID 覆盖','不同 UUID',[
            ('原始 RevTr 的不同非空 UUID',scalar(con,'SELECT count(DISTINCT uuid) FROM revtr')),
            ('质量筛选后的 anchor UUID',scalar(con,'SELECT count(*) FROM anchors')),
            ('在本地 NDT 中存在',matching_uuids)]))
        print('Reconstructing local pairing stages...',flush=True)
        con.execute('''CREATE TEMP TABLE start_candidates AS SELECT d.uuid AS download_uuid,u.uuid AS upload_uuid,
            coalesce(u.start_time BETWEEN
              d.end_time+$transition_gap_min_seconds*INTERVAL '1 second'
              AND d.end_time+$transition_gap_max_seconds*INTERVAL '1 second',FALSE) AS transition_match
            FROM ndt d JOIN ndt u ON d.client_ip=u.client_ip AND d.server_ip=u.server_ip
              AND u.start_time BETWEEN d.start_time+$start_gap_min_seconds*INTERVAL '1 second'
                AND d.start_time+$start_gap_max_seconds*INTERVAL '1 second'
            WHERE d.direction='download' AND u.direction='upload' ''',config['pairing']).fetchall()
        con.execute('CREATE TEMP TABLE transition_candidates AS SELECT * FROM start_candidates WHERE transition_match').fetchall()
        con.execute('''CREATE TEMP TABLE unique_candidates AS SELECT * FROM transition_candidates
            QUALIFY count(*) OVER(PARTITION BY download_uuid)=1
              AND count(*) OVER(PARTITION BY upload_uuid)=1''').fetchall()
        con.execute('''CREATE TEMP TABLE anchored_pairs AS SELECT * FROM unique_candidates
            WHERE download_uuid IN (SELECT uuid FROM anchors) OR upload_uuid IN (SELECT uuid FROM anchors)''').fetchall()
        differences=scalar(con,'''SELECT count(*) FROM (
            (SELECT download_uuid,upload_uuid FROM anchored_pairs EXCEPT ALL SELECT download_uuid,upload_uuid FROM sessions)
            UNION ALL (SELECT download_uuid,upload_uuid FROM sessions EXCEPT ALL SELECT download_uuid,upload_uuid FROM anchored_pairs))''')
        if differences:raise ValueError('Reconstructed pairing stages differ from saved session UUID pairs')
        theoretical=scalar(con,'''WITH d AS (SELECT client_ip,server_ip,count(*) n FROM ndt
            WHERE direction='download' GROUP BY client_ip,server_ip),
            u AS (SELECT client_ip,server_ip,count(*) n FROM ndt WHERE direction='upload' GROUP BY client_ip,server_ip)
            SELECT coalesce(sum(d.n::HUGEINT*u.n),0) FROM d JOIN u USING(client_ip,server_ip)''')
        tables=['start_candidates','transition_candidates','unique_candidates','anchored_pairs']
        pairing=config['pairing']
        labels=[f"开始间隔 {pairing['start_gap_min_seconds']:g}–{pairing['start_gap_max_seconds']:g} 秒",
                f"下载结束→上传开始 {pairing['transition_gap_min_seconds']:g}–{pairing['transition_gap_max_seconds']:g} 秒",
                '双方互为唯一候选','至少一侧具有质量筛选后的 RevTr']
        report['funnels'].append(funnel('pairing','NDT 下载/上传候选配对','连接对',
            [('相同客户端/服务器的理论组合',theoretical)]
            +[(label,scalar(con,'SELECT count(*) FROM '+table)) for label,table in zip(labels,tables)],
            '理论组合通过按端点分组计数计算，不展开整天的笛卡尔积；最后一步才成为保留的配对 session。'))
        connection_counts=[('本地 NDT 非空 UUID',scalar(con,'SELECT count(DISTINCT uuid) FROM ndt')),
            ('方向为 upload/download',scalar(con,"SELECT count(DISTINCT uuid) FROM ndt WHERE direction IN ('upload','download')"))]
        for label,table in zip(labels,tables):
            connection_counts.append((label,scalar(con,f'''SELECT count(*) FROM (
                SELECT download_uuid AS uuid FROM {table} UNION SELECT upload_uuid FROM {table})''')))
        report['funnels'].append(funnel('ndt','NDT 连接覆盖','不同连接 UUID',connection_counts))
        conditions=association_conditions(config['association'])
        for direction,identifier,title in [('client_to_server','reverse_paths','反向路径关联检查'),
                                            ('server_to_client','forward_paths','scamper 正向路径解析与关联检查')]:
            table='checks_'+identifier
            con.execute(f"CREATE TEMP TABLE {table} AS SELECT * FROM associations WHERE direction='{direction}'").fetchall()
            numbers=cumulative_counts(con,table,conditions)
            normalized=scalar(con,f"SELECT count(*) FROM observations WHERE direction='{direction}'")
            initial=[('RevTr 质量筛选后记录',scalar(con,'SELECT count(*) FROM selected_revtr'))] if direction=='client_to_server' else [('本地 scamper 导出（已做 UUID 预选）',totals['scamper_rows'])]
            counts=initial+[('规范化、精确去重',normalized),('UUID 关联到配对 session',numbers[0])]
            counts += [(label,n) for (label,_),n in zip(conditions,numbers[1:])]
            stored=scalar(con,'SELECT count(*) FROM '+table+' WHERE association_checks_pass')
            if numbers[-1]!=stored:raise ValueError('Association funnel disagrees with saved checks')
            report['funnels'].append(funnel(identifier,title,'路径观测',counts,
                '完整映射、到达终点和 type 4 不会在未配置要求时被额外当作过滤条件。'))
        session_counts=[('所有配对 session',totals['sessions']),('双方吞吐量均为有限正数',totals['valid_throughput_sessions'])]
        session_counts.append(('同一条连接有关联的两个方向观测',paired_path_sessions(con,'TRUE')))
        clauses=[]
        for label,condition in conditions:
            clauses.append('coalesce(('+condition+'),FALSE)')
            session_counts.append((label,paired_path_sessions(con,' AND '.join(clauses))))
        session_counts.append(('同一条连接每方向恰有一条通过检查的观测',paired_path_sessions(con,' AND '.join(clauses),True)))
        if session_counts[-1][1]!=totals['analysis_eligible_sessions']:
            raise ValueError('Session funnel disagrees with saved eligibility flags')
        report['funnels'].append(funnel('sessions','最终 session 有效性','session',session_counts))
        # Independent failures intentionally overlap; they are diagnostic, not attrition.
        diagnostics=[]
        for direction in ['client_to_server','server_to_client']:
            row={'direction':direction,'total':scalar(con,f"SELECT count(*) FROM associations WHERE direction='{direction}'"),'failures':[]}
            for label,condition in conditions:
                row['failures'].append({'check':label,'failed':scalar(con,f"SELECT count(*) FROM associations WHERE direction='{direction}' AND NOT coalesce(({condition}),FALSE)")})
            diagnostics.append(row)
        report['independent_failures']=diagnostics
        result=con.execute('SELECT direction,parse_status,count(*) AS rows FROM observations GROUP BY direction,parse_status ORDER BY direction,parse_status')
        columns=[f[0] for f in result.description]
        report['path_status_counts']=[dict(zip(columns,row)) for row in result.fetchall()]
        for key in ['sessions','valid_throughput_sessions','bidirectional_sessions','analysis_eligible_sessions']:
            if totals[key]!=manifest['counts'][key]:raise ValueError(f'Saved manifest count mismatch: {key}')
        report['verified_against_manifest']=True
        return report
    finally:
        con.close()
        scratch.cleanup()


def render_markdown(report):
    totals=report['totals']
    lines=[f"# {report['day']} 数据筛选 Summary",'',f"构建版本：`{report['build_id']}`",'',
           '## 总量与最终口径','', '| 项目 | 条数 |','|---|---:|']
    for label,key in [('本地 NDT 导出记录','ndt_rows'),('本地 RevTr 导出记录','revtr_rows'),
                      ('本地 scamper 导出记录（已预选）','scamper_rows'),('配对 session 全集','sessions'),
                      ('速度有效 session','valid_throughput_sessions'),('双向 AS 序列可用 session','bidirectional_sessions'),
                      ('速度有效且双向 AS 序列可用 session','valid_bidirectional_sessions'),('严格检查有效 session','analysis_eligible_sessions')]:
        lines.append(f'| {label} | {totals[key]:,} |')
    lines+=['','## 统计口径','']+['- '+note for note in report['notes']]
    lines+=['','## 时间校正前后（关联观测，单位：秒）','',
            '| 方向 | 原始中位时间差 | 校正后中位时间差 | 原始时间检查通过 | 校正后时间检查通过 |',
            '|---|---:|---:|---:|---:|']
    for row in report['timing_diagnostics']:
        raw='—' if row['raw_median_gap_seconds'] is None else f"{row['raw_median_gap_seconds']:.3f}"
        adjusted='—' if row['adjusted_median_gap_seconds'] is None else f"{row['adjusted_median_gap_seconds']:.3f}"
        lines.append(f"| {row['direction']} | {raw} | {adjusted} | {row['raw_time_matches']:,} | {row['adjusted_time_matches']:,} |")
    for f in report['funnels']:
        lines+=['',f"## {f['title']}（单位：{f['unit']}）",'']
        if f['note']:lines += [f['note'],'']
        lines+=['| 累计阶段 | 剩余 | 本步排除 | 相对上步保留率 |','|---|---:|---:|---:|']
        for s in f['stages']:
            excluded='—' if s['excluded'] is None else f"{s['excluded']:,}"
            rate='—' if s['retention_percent'] is None else f"{s['retention_percent']:.2f}%"
            lines.append(f"| {s['stage']} | {s['remaining']:,} | {excluded} | {rate} |")
    lines+=['','## 路径解析状态（精确去重后，未额外过滤）','',
            '| 方向 | 状态 | 路径观测数 |','|---|---|---:|']
    for row in report['path_status_counts']:
        lines.append(f"| {row['direction']} | {row['parse_status']} | {row['rows']:,} |")
    lines+=['','## 独立失败原因（可重叠，不可相加）','']
    for row in report['independent_failures']:
        lines += [f"### {row['direction']}：共 {row['total']:,} 条关联观测",'',
                  '| 检查 | 独立失败数 |','|---|---:|']
        lines += [f"| {s['check']} | {s['failed']:,} |" for s in row['failures']]
        lines.append('')
    lines+=['','## 本次构建配置','', '```json',json.dumps(report['config'],indent=2,ensure_ascii=False),'```','']
    return '\n'.join(lines)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--day',required=True)
    parser.add_argument('--data-dir',type=Path,default=ROOT/'data')
    parser.add_argument('--output-dir',type=Path)
    parser.add_argument('--quiet',action='store_true',help='Save report without printing the full tables')
    args=parser.parse_args()
    try:
        if dt.date.fromisoformat(args.day).isoformat()!=args.day:raise ValueError('Use YYYY-MM-DD')
        report=summarize(args.day,args.data_dir.resolve())
        markdown=render_markdown(report)
        output=args.output_dir or args.data_dir/'summaries'/args.day
        output.mkdir(parents=True,exist_ok=True)
        for name,text in [('summary.md',markdown),('summary.json',json.dumps(report,indent=2,ensure_ascii=False)+'\n')]:
            path=output/name;temporary=output/(name+'.tmp')
            temporary.write_text(text,encoding='utf-8');temporary.replace(path)
        if not args.quiet:print(markdown)
        print('Reports:',output.resolve())
    except (ValueError,FileNotFoundError) as exc:
        parser.exit(2,f'Summary stopped: {exc}\n')


if __name__=='__main__':main()
