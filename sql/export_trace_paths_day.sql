-- Endpoint and hop measurement-ID matches are candidates, not validated pairs.
SELECT
  raw.id AS measurement_id,
  raw.date AS measured_at,
  raw.src AS src,
  raw.dst AS dst,
  ARRAY(
    SELECT AS STRUCT h.ttl, h.ip, h.rtt
    FROM UNNEST(raw.hops) h
    ORDER BY h.ttl
  ) AS hops
FROM `measurement-lab.revtr_raw.trace1`
WHERE date = @day;
