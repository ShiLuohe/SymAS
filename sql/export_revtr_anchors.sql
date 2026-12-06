
SELECT DISTINCT
    raw.uuid AS uuid
FROM `measurement-lab.revtr_raw.revtr1`
WHERE date = '2026-09-15'
  AND raw.uuid IS NOT NULL
  AND raw.stop_reason = 'REACHES'
  AND raw.is_try_from_destination_AS = FALSE
  AND NOT EXISTS (
      SELECT 1
      FROM UNNEST(raw.revtr_hops) AS hop
      WHERE hop.hop_type = 12
  );
