
COPY (
    WITH candidates AS (
        SELECT
            d.uuid AS download_uuid,
            u.uuid AS upload_uuid,
            d.throughput_mbps AS download_mbps,
            u.throughput_mbps AS upload_mbps,
            d.start_time AS download_start,
            u.start_time AS upload_start,

            date_diff(
                'millisecond',
                d.start_time,
                u.start_time
            ) / 1000.0 AS start_gap,

            date_diff(
                'millisecond',
                d.end_time,
                u.start_time
            ) / 1000.0 AS transition_gap

        FROM read_parquet(
            'data/ndt/2026-09-15.parquet'
        ) d
        JOIN read_parquet(
            'data/ndt/2026-09-15.parquet'
        ) u
          ON d.client_ip = u.client_ip
         AND d.server_ip = u.server_ip
         AND u.start_time BETWEEN
             d.start_time + INTERVAL '3 seconds'
             AND d.start_time + INTERVAL '20 seconds'

        WHERE d.direction = 'download'
          AND u.direction = 'upload'
          AND u.start_time >= d.end_time
          AND u.start_time <=
              d.end_time + INTERVAL '5 seconds'
    ),

    unique_pairs AS (
        SELECT *,
            COUNT(*) OVER (
                PARTITION BY download_uuid
            ) AS download_candidates,
            COUNT(*) OVER (
                PARTITION BY upload_uuid
            ) AS upload_candidates
        FROM candidates
    ),

    anchors AS (
        SELECT uuid
        FROM read_parquet(
            'data/revtr/anchors_2026-09-15.parquet'
        )
    )

    SELECT
        p.download_uuid,
        p.upload_uuid,
        p.download_mbps,
        p.upload_mbps,
        p.start_gap,
        p.transition_gap,

        (p.download_mbps - p.upload_mbps)
        / NULLIF(
            p.download_mbps + p.upload_mbps, 0
        ) AS perf_asymmetry,

        ad.uuid IS NOT NULL AS download_has_revtr,
        au.uuid IS NOT NULL AS upload_has_revtr

    FROM unique_pairs p

    LEFT JOIN anchors ad
        ON p.download_uuid = ad.uuid

    LEFT JOIN anchors au
        ON p.upload_uuid = au.uuid

    WHERE p.download_candidates = 1
      AND p.upload_candidates = 1
      AND (
          ad.uuid IS NOT NULL
          OR au.uuid IS NOT NULL
      )
) TO 'data/paired_2026-09-15.parquet'
(FORMAT PARQUET, COMPRESSION ZSTD);
