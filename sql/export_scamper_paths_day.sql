-- Direct NDT UUID association; export topology only, not full probe/reply records.
-- Bound quality parameters select forward records for the chosen RevTr cohort.
SELECT id AS uuid,raw.Metadata.UUID AS metadata_uuid,
  raw.Metadata.CachedResult AS cached_result,raw.Metadata.CachedUUID AS cached_uuid,
  raw.Tracelb.src AS src,raw.Tracelb.dst AS dst,
  raw.Tracelb.start.Sec+COALESCE(raw.Tracelb.start.Usec,0)/1000000.0 AS measured_at,
  raw.Tracelb.firsthop AS firsthop,
  ARRAY(SELECT AS STRUCT n.addr AS ip,n.hop_id,
    ARRAY(SELECT AS STRUCT
      ARRAY(SELECT AS STRUCT l.Addr AS ip
            FROM UNNEST(w.Links) l WITH OFFSET AS step_offset ORDER BY step_offset) AS steps
      FROM UNNEST(n.links) w WITH OFFSET AS link_offset ORDER BY link_offset) AS links
    FROM UNNEST(raw.Tracelb.nodes) n WITH OFFSET AS node_offset ORDER BY node_offset) AS nodes
FROM `measurement-lab.ndt_raw.scamper1`
WHERE date=@day AND id IN (
  SELECT raw.uuid FROM `measurement-lab.revtr_raw.revtr1`
  WHERE date=@day AND raw.uuid IS NOT NULL
    AND (NOT @require_reaches OR raw.stop_reason='REACHES')
    AND (@allow_fallback OR raw.is_try_from_destination_AS=FALSE)
    AND NOT EXISTS (SELECT 1 FROM UNNEST(raw.revtr_hops) h
      WHERE h.hop_type IN UNNEST(@exclude_hop_types))
);
