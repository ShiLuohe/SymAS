-- Slim full-day export. Preserve all quality cohorts for local filtering.
SELECT
  raw.uuid AS uuid,
  raw.id AS measurement_id,
  raw.date AS measured_at,
  raw.src AS src,
  raw.dst AS dst,
  raw.stop_reason AS stop_reason,
  raw.is_try_from_destination_AS AS is_fallback,
  ARRAY(
    SELECT AS STRUCT
      h.hop_number, h.hop_ip, h.hop_type, h.measurement_id, h.asn, h.cidr
    FROM UNNEST(raw.revtr_hops) h
    ORDER BY h.hop_number
  ) AS hops
FROM `measurement-lab.revtr_raw.revtr1`
WHERE date = @day;
