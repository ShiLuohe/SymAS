"""Small local AS-path summary: python -m processing.summarize_as_paths --day 2026-09-15."""
import argparse
import csv
import json
from datetime import date
from pathlib import Path

import duckdb


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--day', type=date.fromisoformat, default=date(2026, 9, 15))
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    source = (root / 'data/datasets' / str(args.day) / 'current').resolve(strict=True)
    output = root / 'data/summaries' / str(args.day)
    output.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    con.execute('SET threads=4')
    con.from_parquet(str(source / 'path_observations.parquet')).create_view('observations')
    con.from_parquet(str(source / 'session_paths.parquet')).create_view('associations')
    con.from_parquet(str(source / 'analysis_eligible_sessions.parquet')).create_view('eligible')
    con.execute('''CREATE TEMP TABLE paths AS
        WITH cohorts AS (
            SELECT 'all_observations' AS cohort, path_id, direction, asn_path, head_asn_inferred
            FROM observations
            UNION ALL
            SELECT DISTINCT 'eligible_passing_paths', a.path_id, a.direction, a.asn_path, a.head_asn_inferred
            FROM associations a SEMI JOIN eligible e USING(session_id)
            WHERE a.association_checks_pass
        )
        SELECT *, asn_path IS NOT NULL AND len(asn_path)>0 AS has_sequence,
            len(asn_path) AS sequence_length,
            len(list_filter(asn_path, lambda x: x IS NOT NULL)) AS known_as_count,
            len(list_filter(asn_path, lambda x: x IS NULL)) AS unknown_segments
        FROM cohorts''')

    def records(sql):
        result = con.execute(sql)
        names = [column[0] for column in result.description]
        return [dict(zip(names, row)) for row in result.fetchall()]

    summary = records('''SELECT cohort, direction, count(*) AS observations,
        count(*) FILTER(WHERE head_asn_inferred IS NOT NULL) AS paths_with_inferred_head_asn,
        count(*) FILTER(WHERE has_sequence) AS paths_with_sequence,
        count(*) FILTER(WHERE NOT has_sequence) AS unavailable_paths,
        count(*) FILTER(WHERE has_sequence AND unknown_segments>0) AS paths_with_unknown_as,
        count(*) FILTER(WHERE has_sequence AND known_as_count=0) AS entirely_unknown_paths,
        count(*) FILTER(WHERE has_sequence AND unknown_segments=0) AS fully_known_paths,
        100.0*count(*) FILTER(WHERE has_sequence AND unknown_segments>0)
            /nullif(count(*) FILTER(WHERE has_sequence),0) AS unknown_path_percent,
        median(sequence_length) FILTER(WHERE has_sequence) AS median_sequence_length,
        median(known_as_count) FILTER(WHERE has_sequence) AS median_known_as_count,
        median(sequence_length) FILTER(WHERE has_sequence AND unknown_segments=0)
            AS median_fully_known_length
        FROM paths GROUP BY cohort,direction ORDER BY cohort,direction''')
    distribution = records('''SELECT cohort,direction,sequence_length,known_as_count,
        unknown_segments,count(*) AS paths
        FROM paths WHERE has_sequence
        GROUP BY ALL ORDER BY cohort,direction,sequence_length,known_as_count''')
    report = {
        'day': str(args.day), 'dataset_build': source.name,
        'definitions': {
            'unit': 'Path observations, not distinct AS sequences or sessions; path_id deduplicated within each cohort.',
            'all_observations': 'All normalized observations in this build, including paths without an NDT association; RevTr quality and scamper export prefilters still apply.',
            'eligible_passing_paths': 'Passing observations associated with analysis-eligible sessions, deduplicated by path_id.',
            'direction': 'server_to_client = forward/scamper; client_to_server = reverse/RevTr; independent of NDT upload/download label.',
            'sequence_length': 'Number of stored AS-sequence entries after consecutive duplicates collapse; includes NULL unknown segments. Not an IP-hop count or exact AS count when unknowns exist.',
            'known_as_count': 'Known AS entries in that sequence, not distinct ASNs; repeats across unknown segments remain separate.',
            'unknown_path_percent': 'Percentage among nonempty AS sequences; unavailable/nonlinear paths excluded and reported separately.',
            'paths_with_inferred_head_asn': 'Source ASN filled from a unique paired RevTr server endpoint; may use a same-site proxy. See per-path head_asn_inference and head_asn_donor_ips for provenance.',
        },
        'summary': summary, 'length_distribution': distribution,
    }
    json_path = output / 'as_path_summary.json'
    json_path.write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n')
    csv_path = output / 'as_path_lengths.csv'
    with csv_path.open('w', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=[
            'cohort', 'direction', 'sequence_length', 'known_as_count', 'unknown_segments', 'paths'])
        writer.writeheader()
        writer.writerows(distribution)
    for row in summary:
        pct = row['unknown_path_percent']
        percent = f'{pct:.2f}%' if pct is not None else 'N/A'
        print(f"{row['cohort']} / {row['direction']}: "
              f"sequences={row['paths_with_sequence']:,}, unavailable={row['unavailable_paths']:,}, "
              f"with unknown={row['paths_with_unknown_as']:,} ({percent}), "
              f"median length={row['median_sequence_length']}")
    print(json_path)
    print(csv_path)
    con.close()


if __name__ == '__main__':
    main()
