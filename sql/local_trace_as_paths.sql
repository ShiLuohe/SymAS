-- Provisional mapping source: same-day RevTr hop annotations, unique ASN per IP.
-- This is not an independently dated IP-to-AS mapping. Unknowns stay in place.
-- Input views: trace_paths; revtr_ip_asn(ip, asn, distinct_asns).
WITH numbered AS (
  SELECT row_number() OVER () AS trace_row_id, * FROM trace_paths
), expanded AS (
  SELECT t.trace_row_id, t.measurement_id, t.measured_at, t.src, t.dst,
    h.ip, h.ttl, ordinal, p.distinct_asns,
    CASE WHEN p.distinct_asns = 1 THEN p.asn ELSE NULL END AS asn,
    lag(h.ttl) OVER (PARTITION BY t.trace_row_id ORDER BY ordinal) AS previous_ttl
  FROM numbered t
  LEFT JOIN UNNEST(t.hops) WITH ORDINALITY AS u(h,ordinal) ON TRUE
  LEFT JOIN revtr_ip_asn p ON h.ip = p.ip
), mapped AS (
  SELECT trace_row_id,
    any_value(measurement_id) AS measurement_id,
    any_value(measured_at) AS measured_at,
    any_value(src) AS src, any_value(dst) AS dst,
    count(ip) AS responding_hop_count,
    count(*) FILTER (WHERE ordinal IS NOT NULL) AS hop_count,
    count(*) FILTER (WHERE ip IS NOT NULL AND distinct_asns = 1) AS mapped_hop_count,
    count(*) FILTER (WHERE distinct_asns > 1) AS ambiguous_hop_count,
    count(*) FILTER (WHERE ordinal IS NOT NULL) > count(DISTINCT ttl)
      AS has_duplicate_or_missing_ttl,
    bool_or(coalesce((ordinal=1 AND ttl>1) OR ttl>previous_ttl+1, FALSE)) AS has_ttl_gap,
    coalesce(flatten(list(CASE
      WHEN ttl IS NULL THEN [NULL,asn,NULL]
      WHEN (ordinal=1 AND ttl>1) OR ttl>previous_ttl+1 THEN [NULL,asn]
      ELSE [asn] END ORDER BY ordinal)
      FILTER (WHERE ordinal IS NOT NULL)), []) AS asn_hops
  FROM expanded
  GROUP BY trace_row_id
)
SELECT * EXCLUDE (asn_hops),
  hop_count > 0 AND mapped_hop_count = hop_count
    AND NOT has_ttl_gap AND NOT has_duplicate_or_missing_ttl AS all_hops_mapped,
  list_filter(asn_hops, lambda asn,i:
    i = 1 OR asn IS DISTINCT FROM asn_hops[i-1]) AS asn_path
FROM mapped;
