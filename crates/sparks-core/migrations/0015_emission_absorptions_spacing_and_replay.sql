-- An FM station that absorbs its sideband leaves a tombstone, so a delayed save of the sideband
-- links its observations to the station instead of recreating the row.
CREATE TABLE IF NOT EXISTS emission_absorptions (
    absorbed_id UUID PRIMARY KEY,
    into_id     UUID NOT NULL
);

-- A family tooth keeps its spacing even when core restores it without its siblings.
ALTER TABLE emissions ADD COLUMN IF NOT EXISTS family_spacing_hz BIGINT;
UPDATE emissions e SET family_spacing_hz = f.spacing
  FROM (SELECT cluster_id, min(gap) AS spacing
          FROM (SELECT cluster_id,
                       freq_hz - lag(freq_hz) OVER (PARTITION BY cluster_id ORDER BY freq_hz) AS gap
                  FROM emissions WHERE cluster_id IS NOT NULL) g
         WHERE gap > 0
         GROUP BY cluster_id) f
 WHERE e.cluster_id = f.cluster_id;

-- 0014 classed every existing emission physical. One whose evidence all came from replay, or
-- that has no evidence and a corpus receiver, is replay.
UPDATE emissions e SET source = 'replay'
 WHERE e.source = 'physical'
   AND NOT EXISTS (
       SELECT 1 FROM emission_observations l
         JOIN observations o ON o.ts = l.observation_ts AND o.id = l.observation_id
        WHERE l.emission_id = e.id
          AND o.source <> 'replay' AND lower(coalesce(o.receiver_id, '')) NOT LIKE '%corpus%')
   AND (lower(e.receiver_id) LIKE '%corpus%'
        OR EXISTS (
            SELECT 1 FROM emission_observations l
              JOIN observations o ON o.ts = l.observation_ts AND o.id = l.observation_id
             WHERE l.emission_id = e.id));
