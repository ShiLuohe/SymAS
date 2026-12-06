"""Build initial strict AS sequences and audit full-day associations locally.

No endpoint substitution, timestamp correction, or nearest-path selection.
Forward ASN mapping provisionally reuses unambiguous same-day RevTr annotations.
"""
import argparse
import json
from pathlib import Path

import duckdb


ROOT = Path(__file__).resolve().parents[1]


def record(con, sql):
    result = con.execute(sql)
    columns = [f[0] for f in result.description]
    return dict(zip(columns, result.fetchall()[0]))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--day", default="2026-09-15")
    args = parser.parse_args()
    out = ROOT / "data" / "paths" / args.day
    con = duckdb.connect()
    con.execute("SET memory_limit='2GB'")
    con.execute("SET threads=4")
    con.from_parquet(str(out / 'revtr.parquet')).create_view('revtr_paths')
    con.from_parquet(str(out / 'trace.parquet')).create_view('trace_paths')
    con.from_parquet(str(ROOT / 'data' / 'ndt' / f'{args.day}.parquet')).create_view('ndt')
    con.from_parquet(str(ROOT / 'data' / f'paired_{args.day}.parquet')).create_view('pairs')
    summary = {"day": args.day, "scope": "Initial strict AS paths; bidirectional association unvalidated"}
    summary['revtr'] = record(con, """
        SELECT count(*) AS rows, count(DISTINCT uuid) AS distinct_uuids,
          count(*) FILTER (WHERE stop_reason='REACHES') AS reached_rows,
          count(*) FILTER (WHERE is_fallback) AS fallback_rows,
          count(*) FILTER (WHERE len(list_filter(hops, lambda h: h.hop_type=12))>0) AS type12_rows
        FROM revtr_paths
    """)
    print('Building strict reverse AS sequences', flush=True)
    sql = (ROOT / 'sql' / 'local_revtr_as_paths.sql').read_text()
    con.execute('CREATE TEMP TABLE strict_paths AS ' + sql)
    summary['strict_revtr'] = record(con, """
        SELECT count(*) AS rows, count(DISTINCT uuid) AS distinct_uuids,
          sum(hop_count) AS hops, sum(mapped_hop_count) AS mapped_hops,
          avg(mapped_hop_count::DOUBLE / nullif(hop_count,0)) AS mean_path_mapping_fraction,
          sum(mapped_hop_count)::DOUBLE / nullif(sum(hop_count),0) AS hop_mapping_fraction,
          count(*) FILTER (WHERE all_hops_mapped) AS fully_mapped_rows,
          count(*) FILTER (WHERE has_type4) AS type4_rows,
          count(*) FILTER (WHERE has_repeated_nonconsecutive_asn) AS repeated_asn_rows
        FROM strict_paths
    """)
    tmp = out / 'revtr_as_paths.parquet.tmp'
    con.table('strict_paths').write_parquet(str(tmp), compression='zstd')
    assert con.from_parquet(str(tmp)).count('*').fetchall()[0][0] == summary['strict_revtr']['rows']
    tmp.replace(out / 'revtr_as_paths.parquet')
    print('Auditing full-day NDT UUID, endpoints and time', flush=True)
    con.execute("""CREATE TEMP TABLE matched_ndt AS
        SELECT uuid, client_ip, server_ip, start_time, direction FROM ndt
        SEMI JOIN strict_paths USING(uuid)""")
    summary['ndt'] = record(con, """
        SELECT count(*) AS matched_rows, count(DISTINCT uuid) AS matched_uuids FROM matched_ndt
    """)
    summary['ndt_association'] = record(con, """
        SELECT count(*) AS joined_rows, count(DISTINCT r.uuid) AS joined_uuids,
          count(*) FILTER (WHERE r.src=n.server_ip) AS exact_server_rows,
          count(*) FILTER (WHERE r.dst=n.client_ip) AS exact_client_rows,
          count(*) FILTER (WHERE r.first_hop_ip=n.client_ip) AS reverse_first_hop_matches_client_rows,
          count(*) FILTER (WHERE r.last_hop_ip=n.server_ip) AS reverse_last_hop_matches_ndt_server_rows,
          count(*) FILTER (WHERE r.src=n.server_ip AND r.dst=n.client_ip) AS exact_both_rows,
          count(*) FILTER (WHERE split_part(r.src,'.',1)=split_part(n.server_ip,'.',1)
            AND split_part(r.src,'.',2)=split_part(n.server_ip,'.',2)
            AND split_part(r.src,'.',3)=split_part(n.server_ip,'.',3)
            AND contains(r.src,'.') AND contains(n.server_ip,'.')) AS server_same_ipv4_24_rows,
          count(*) FILTER (WHERE ends_with(r.dst,'.0')) AS revtr_dst_ends_dot_zero_rows,
          min(r.measured_at-epoch(n.start_time)) AS time_gap_min_seconds,
          quantile_cont(r.measured_at-epoch(n.start_time),0.5) AS time_gap_median_seconds,
          quantile_cont(r.measured_at-epoch(n.start_time),0.99) AS time_gap_p99_seconds,
          max(r.measured_at-epoch(n.start_time)) AS time_gap_max_seconds
        FROM strict_paths r JOIN matched_ndt n USING(uuid)
    """)
    summary['paired_sessions'] = record(con, """
        SELECT count(*) AS sessions,
          count(*) FILTER (WHERE download_has_revtr) AS download_anchors,
          count(*) FILTER (WHERE upload_has_revtr) AS upload_anchors,
          count(*) FILTER (WHERE download_uuid IN (SELECT uuid FROM strict_paths)
            OR upload_uuid IN (SELECT uuid FROM strict_paths)) AS recovered_with_strict_revtr,
          count(*) FILTER (WHERE download_uuid IN (SELECT uuid FROM strict_paths WHERE all_hops_mapped)
            OR upload_uuid IN (SELECT uuid FROM strict_paths WHERE all_hops_mapped)) AS with_fully_mapped_reverse_path
        FROM pairs
    """)
    # At most the whole dataset's reverse hop references; materialize once.
    print('Auditing forward trace endpoints and hop measurement-ID references', flush=True)
    con.execute("""CREATE TEMP TABLE strict_records AS
        SELECT r.* FROM revtr_paths r
        WHERE uuid IS NOT NULL AND stop_reason='REACHES' AND is_fallback=FALSE
          AND len(list_filter(hops, lambda h: h.hop_type=12))=0""")
    summary['trace'] = record(con, """
        SELECT count(*) AS rows, count(DISTINCT measurement_id) AS distinct_ids,
          count(*) FILTER (WHERE len(list_filter(hops, lambda h: h.ip=dst))>0) AS contains_dst_rows
        FROM trace_paths
    """)
    con.execute("""CREATE TEMP TABLE trace_endpoints AS
        SELECT src,dst,count(*) AS candidates FROM trace_paths GROUP BY src,dst""")
    summary['forward_endpoint_candidates'] = record(con, """
        SELECT count(*) AS strict_reverse_rows,
          count(*) FILTER (WHERE t.candidates IS NOT NULL) AS with_exact_endpoint_candidates,
          count(*) FILTER (WHERE t.candidates=1) AS with_one_endpoint_candidate,
          count(*) FILTER (WHERE t.candidates>1) AS with_multiple_endpoint_candidates
        FROM strict_paths r LEFT JOIN trace_endpoints t ON r.src=t.src AND r.dst=t.dst
    """)
    con.execute("""CREATE TEMP TABLE id_references AS
        SELECT DISTINCT r.measurement_id AS revtr_id, r.uuid, r.src,r.dst,r.measured_at,
          h.measurement_id AS hop_measurement_id
        FROM strict_records r, UNNEST(r.hops) AS u(h)
        WHERE h.measurement_id IS NOT NULL AND h.measurement_id != 0""")
    summary['trace_id_candidates'] = record(con, """
        SELECT count(*) AS reference_trace_join_rows,
          count(DISTINCT (r.revtr_id,r.uuid)) AS reverse_records_with_id_candidate,
          count(*) FILTER (WHERE r.src=t.src AND r.dst=t.dst) AS exact_endpoint_join_rows,
          count(DISTINCT (r.revtr_id,r.uuid)) FILTER (
            WHERE r.src=t.src AND r.dst=t.dst) AS reverse_records_with_exact_endpoints,
          count(DISTINCT (r.revtr_id,r.uuid)) FILTER (
            WHERE r.src=t.src AND r.dst=t.dst AND abs(r.measured_at-t.measured_at)<=60)
            AS reverse_records_exact_endpoints_within_60s,
          quantile_cont(t.measured_at-r.measured_at,0.5) AS trace_minus_revtr_median_seconds
        FROM id_references r JOIN trace_paths t ON r.hop_measurement_id=t.measurement_id
    """)
    print('Mapping forward hops from unambiguous same-day reverse hop annotations', flush=True)
    con.execute("""CREATE TEMP TABLE revtr_ip_asn AS
        SELECT h.hop_ip AS ip, min(h.asn) AS asn, count(DISTINCT h.asn) AS distinct_asns
        FROM revtr_paths r, UNNEST(r.hops) AS u(h)
        WHERE h.hop_ip IS NOT NULL AND h.asn > 0
        GROUP BY h.hop_ip""")
    summary['ip_asn_mapping'] = record(con, """
        SELECT count(*) AS annotated_ips,
          count(*) FILTER (WHERE distinct_asns=1) AS unambiguous_ips,
          count(*) FILTER (WHERE distinct_asns>1) AS ambiguous_ips FROM revtr_ip_asn
    """)
    con.table('revtr_ip_asn').write_parquet(str(out/'ip_asn_from_revtr.parquet'), compression='zstd')
    forward_sql = (ROOT/'sql/local_trace_as_paths.sql').read_text()
    con.execute('CREATE TEMP TABLE forward_as_paths AS '+forward_sql)
    summary['forward_as_mapping'] = record(con, """
        SELECT count(*) AS rows, sum(hop_count) AS hops,
          sum(mapped_hop_count) AS mapped_hops, sum(ambiguous_hop_count) AS ambiguous_hops,
          sum(mapped_hop_count)::DOUBLE/nullif(sum(hop_count),0) AS hop_mapping_fraction,
          count(*) FILTER (WHERE all_hops_mapped) AS fully_mapped_rows,
          count(*) FILTER (WHERE has_ttl_gap) AS ttl_gap_rows,
          count(*) FILTER (WHERE has_duplicate_or_missing_ttl) AS duplicate_or_missing_ttl_rows
        FROM forward_as_paths
    """)
    forward_tmp=out/'trace_as_paths.parquet.tmp'
    con.table('forward_as_paths').write_parquet(str(forward_tmp), compression='zstd')
    assert con.from_parquet(str(forward_tmp)).count('*').fetchall()[0][0] == summary['trace']['rows']
    forward_tmp.replace(out/'trace_as_paths.parquet')
    summary['limitations'] = [
        'Exact endpoint and time mismatches remain unresolved; no timestamp shift applied.',
        'trace1 raw.id intersections with hop.measurement_id are candidate references only.',
        'Reverse ASN annotations are dataset-provided; mapping provenance/date is not yet validated.',
        'Type 4 and nonconsecutive ASN repeats are flags, not automatically repaired.',
        'Forward mapping reuses unique same-day RevTr ASN annotations; independent mapping provenance/date remains unvalidated.',
        'Forward TTL gaps become unknown AS barriers; duplicate/missing TTL values are flagged; branching is not resolved.',
    ]
    (out / 'audit_summary.json').write_text(json.dumps(summary, indent=2, default=str)+'\n')
    print(json.dumps(summary, indent=2, default=str), flush=True)


if __name__ == '__main__':
    main()
