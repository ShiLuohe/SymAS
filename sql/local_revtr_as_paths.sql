-- Input view revtr_paths is the locally exported full-day RevTr table.
-- These are initial strict AS sequences, not validated bidirectional pairs.
WITH quality AS (
  SELECT *,
    len(list_filter(hops, lambda h: h.hop_type = 12)) > 0 AS has_type12,
    len(list_filter(hops, lambda h: h.hop_type = 4)) > 0 AS has_type4,
    list_transform(hops, lambda h: CASE WHEN h.asn > 0 THEN h.asn ELSE NULL END) AS asn_hops
  FROM revtr_paths
), sequences AS (
  SELECT *,
    list_filter(asn_hops, lambda asn,i:
      i = 1 OR asn IS DISTINCT FROM asn_hops[i-1]) AS asn_path
  FROM quality
  WHERE uuid IS NOT NULL
    AND stop_reason = 'REACHES'
    AND is_fallback = FALSE
    AND NOT has_type12
)
SELECT uuid, measurement_id, measured_at, src, dst,
  hops[1].hop_ip AS first_hop_ip, hops[-1].hop_ip AS last_hop_ip,
  has_type4, len(hops) AS hop_count,
  len(list_filter(asn_hops, lambda asn: asn IS NOT NULL)) AS mapped_hop_count,
  len(hops) > 0 AND len(list_filter(asn_hops, lambda asn: asn IS NULL)) = 0
    AS all_hops_mapped,
  asn_path,
  len(list_filter(asn_path, lambda asn: asn IS NOT NULL)) >
    len(list_distinct(asn_path)) AS has_repeated_nonconsecutive_asn
FROM sequences;
