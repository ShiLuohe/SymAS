-- Views ndt and anchors are registered by the daily builder.
-- Bound parameters come from config/dataset.toml. Inclusive windows, v1 defaults.
WITH candidates AS (
  SELECT d.uuid AS download_uuid,u.uuid AS upload_uuid,
    d.throughput_mbps AS download_mbps,u.throughput_mbps AS upload_mbps,
    d.client_ip,d.server_ip,
    d.start_time AS download_start,d.end_time AS download_end,
    u.start_time AS upload_start,u.end_time AS upload_end,
    date_diff('millisecond',d.start_time,u.start_time)/1000.0 AS start_gap,
    date_diff('millisecond',d.end_time,u.start_time)/1000.0 AS transition_gap
  FROM ndt d JOIN ndt u ON d.client_ip=u.client_ip AND d.server_ip=u.server_ip
    AND u.start_time BETWEEN
      d.start_time + $start_gap_min_seconds*INTERVAL '1 second'
      AND d.start_time + $start_gap_max_seconds*INTERVAL '1 second'
  WHERE d.direction='download' AND u.direction='upload'
    AND u.start_time BETWEEN
      d.end_time + $transition_gap_min_seconds*INTERVAL '1 second'
      AND d.end_time + $transition_gap_max_seconds*INTERVAL '1 second'
), counts AS (
  SELECT *,count(*) OVER (PARTITION BY download_uuid) AS download_candidates,
    count(*) OVER (PARTITION BY upload_uuid) AS upload_candidates
  FROM candidates
)
SELECT sha256(download_uuid || ':' || upload_uuid) AS session_id,
  * EXCLUDE(download_candidates,upload_candidates),
  download_uuid IN (SELECT uuid FROM anchors) AS download_has_revtr,
  upload_uuid IN (SELECT uuid FROM anchors) AS upload_has_revtr,
  coalesce(isfinite(download_mbps) AND isfinite(upload_mbps)
    AND download_mbps>0 AND upload_mbps>0,FALSE) AS throughput_valid,
  CASE WHEN isfinite(download_mbps) AND isfinite(upload_mbps)
    AND download_mbps>0 AND upload_mbps>0 THEN
    (download_mbps-upload_mbps)/(download_mbps+upload_mbps) END AS perf_asymmetry,
  CASE WHEN isfinite(download_mbps) AND isfinite(upload_mbps)
    AND download_mbps>0 AND upload_mbps>0 THEN ln(upload_mbps)-ln(download_mbps) END AS log_upload_download
FROM counts
WHERE download_candidates=1 AND upload_candidates=1
  AND (download_uuid IN (SELECT uuid FROM anchors) OR upload_uuid IN (SELECT uuid FROM anchors));
