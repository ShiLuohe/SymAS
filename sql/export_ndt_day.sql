
SELECT
    id AS uuid,
    a.TestTime AS test_time,
    raw.StartTime AS start_time,
    raw.EndTime AS end_time,
    raw.ClientIP AS client_ip,
    raw.ServerIP AS server_ip,
    a.MeanThroughputMbps AS throughput_mbps,

    CASE
        WHEN raw.Upload.UUID IS NOT NULL
             AND raw.Download.UUID IS NULL
            THEN 'upload'
        WHEN raw.Download.UUID IS NOT NULL
             AND raw.Upload.UUID IS NULL
            THEN 'download'
        ELSE 'unknown'
    END AS direction

FROM `measurement-lab.ndt.ndt7_union`
WHERE date = @day
  AND id IS NOT NULL
  AND raw.ClientIP IS NOT NULL
  AND raw.ServerIP IS NOT NULL;
