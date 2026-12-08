-- Backfill directory_channels.verified_at and last_heard_snr_db from historical physical
-- observations (e.g., FM/RDS or packet channels decoded before verification stamping existed).
-- Idempotent: updates only unstamped rows (`verified_at IS NULL`) from `source = 'physical'`.
WITH heard AS (
    SELECT DISTINCT ON (c.id)
        c.id,
        o.ts AS last_ts,
        o.snr_db
    FROM directory_channels AS c
    JOIN directory_profiles AS p ON p.name = c.profile_name
    JOIN observations AS o
      ON o.source = 'physical'
     AND o.kind NOT IN ('capture', 'gap', 'psd')
     AND o.freq_hz IS NOT NULL
     AND abs(c.freq_hz - o.freq_hz) <= greatest(c.bw_hz / 2, 2500)
     AND (o.site_tag IS NULL OR p.site_tag IS NULL OR lower(p.site_tag) = lower(o.site_tag))
    WHERE c.verified_at IS NULL
    ORDER BY c.id, o.ts DESC
)
UPDATE directory_channels AS c
SET
    verified_at = heard.last_ts,
    last_heard_snr_db = COALESCE(c.last_heard_snr_db, heard.snr_db)
FROM heard
WHERE c.id = heard.id
  AND c.verified_at IS NULL;
