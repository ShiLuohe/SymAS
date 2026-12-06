-- Full-universe mutual uniqueness BEFORE anchor selection. @day is archive date.
WITH base AS (
  SELECT id AS uuid,a.TestTime AS test_time,raw.StartTime AS start_time,
    raw.EndTime AS end_time,raw.ClientIP AS client_ip,raw.ServerIP AS server_ip,
    a.MeanThroughputMbps AS throughput_mbps,
    CASE WHEN raw.Upload.UUID IS NOT NULL AND raw.Download.UUID IS NULL THEN 'upload'
         WHEN raw.Download.UUID IS NOT NULL AND raw.Upload.UUID IS NULL THEN 'download'
         ELSE 'unknown' END AS direction,
    client.Network.ASNumber AS client_asn,client.Network.Missing AS client_network_missing,
    client.Geo.CountryCode AS client_country,client.Geo.Subdivision1ISOCode AS client_region,
    client.Geo.Missing AS client_geo_missing,
    server.Site AS server_site,server.Machine AS server_machine,
    server.Network.ASNumber AS server_asn,server.Network.Missing AS server_network_missing,
    server.Geo.CountryCode AS server_country,server.Geo.Subdivision1ISOCode AS server_region,
    server.Geo.Missing AS server_geo_missing,
    raw.Version AS test_version,raw.GitShortCommit AS test_commit
  FROM `measurement-lab.ndt.ndt7_union`
  WHERE date=@day AND id IS NOT NULL AND raw.ClientIP IS NOT NULL AND raw.ServerIP IS NOT NULL
), candidates AS (
  SELECT d.uuid AS download_uuid,u.uuid AS upload_uuid
  FROM base d JOIN base u ON d.client_ip=u.client_ip AND d.server_ip=u.server_ip
    AND u.start_time BETWEEN
      TIMESTAMP_ADD(d.start_time,INTERVAL @start_min_us MICROSECOND)
      AND TIMESTAMP_ADD(d.start_time,INTERVAL @start_max_us MICROSECOND)
  WHERE d.direction='download' AND u.direction='upload'
    AND u.start_time BETWEEN
      TIMESTAMP_ADD(d.end_time,INTERVAL @transition_min_us MICROSECOND)
      AND TIMESTAMP_ADD(d.end_time,INTERVAL @transition_max_us MICROSECOND)
), counted AS (
  SELECT *,COUNT(*) OVER (PARTITION BY download_uuid) AS download_candidates,
    COUNT(*) OVER (PARTITION BY upload_uuid) AS upload_candidates FROM candidates
), unique_pairs AS (
  SELECT download_uuid,upload_uuid FROM counted
  WHERE download_candidates=1 AND upload_candidates=1
), anchors AS (
  SELECT DISTINCT raw.uuid AS uuid FROM `measurement-lab.revtr_raw.revtr1`
  WHERE date=@day AND raw.uuid IS NOT NULL
    AND (NOT @require_reaches OR raw.stop_reason='REACHES')
    AND (@allow_fallback OR raw.is_try_from_destination_AS=FALSE)
    AND NOT EXISTS(SELECT 1 FROM UNNEST(raw.revtr_hops) h
                   WHERE h.hop_type IN UNNEST(@exclude_hop_types))
), anchored_pairs AS (
  SELECT * FROM unique_pairs
  WHERE download_uuid IN (SELECT uuid FROM anchors) OR upload_uuid IN (SELECT uuid FROM anchors)
), unique_ids AS (
  SELECT download_uuid AS uuid FROM unique_pairs UNION DISTINCT SELECT upload_uuid FROM unique_pairs
), retained_ids AS (
  SELECT download_uuid AS uuid FROM anchored_pairs UNION DISTINCT SELECT upload_uuid FROM anchored_pairs
), coverage AS (
  SELECT client_asn,client_country,server_site,EXTRACT(HOUR FROM start_time) AS utc_hour,
    COUNT(*) AS source_connections,
    COUNTIF(direction IN ('download','upload')) AS directional_connections,
    COUNTIF(uuid IN (SELECT uuid FROM unique_ids)) AS unique_pair_connections,
    COUNTIF(uuid IN (SELECT uuid FROM retained_ids)) AS retained_connections
  FROM base GROUP BY client_asn,client_country,server_site,utc_hour
)
SELECT 'connection' AS record_type,b AS ndt,NULL AS coverage
FROM base b WHERE uuid IN (SELECT uuid FROM retained_ids)
UNION ALL
SELECT 'coverage' AS record_type,NULL AS ndt,g AS coverage FROM coverage g;
