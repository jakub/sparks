ALTER TABLE observations ADD COLUMN IF NOT EXISTS source TEXT NOT NULL DEFAULT 'physical';
ALTER TABLE sightings ADD COLUMN IF NOT EXISTS source TEXT NOT NULL DEFAULT 'physical';
ALTER TABLE adsb_tracks ADD COLUMN IF NOT EXISTS source TEXT NOT NULL DEFAULT 'physical';
ALTER TABLE spectrum_bins ADD COLUMN IF NOT EXISTS source TEXT NOT NULL DEFAULT 'physical';

UPDATE observations SET source = CASE
        WHEN lower(receiver_id) LIKE '%corpus%' THEN 'replay'
        WHEN lower(receiver_id) LIKE '%-sim-%' OR lower(receiver_id) LIKE '%virtual%' THEN 'virtual'
        ELSE 'physical' END
 WHERE source = 'physical' AND receiver_id IS NOT NULL
   AND (lower(receiver_id) LIKE '%corpus%' OR lower(receiver_id) LIKE '%-sim-%' OR lower(receiver_id) LIKE '%virtual%');

UPDATE adsb_tracks SET source = CASE
        WHEN lower(receiver_id) LIKE '%corpus%' THEN 'replay'
        ELSE 'virtual' END
 WHERE source = 'physical'
   AND (lower(receiver_id) LIKE '%corpus%' OR lower(receiver_id) LIKE '%-sim-%' OR lower(receiver_id) LIKE '%virtual%');

UPDATE spectrum_bins SET source = CASE
        WHEN lower(receiver_id) LIKE '%corpus%' THEN 'replay'
        ELSE 'virtual' END
 WHERE source = 'physical'
   AND (lower(receiver_id) LIKE '%corpus%' OR lower(receiver_id) LIKE '%-sim-%' OR lower(receiver_id) LIKE '%virtual%');

UPDATE sightings SET source = CASE
        WHEN lower(coalesce(receiver_id, '')) LIKE '%corpus%' THEN 'replay'
        ELSE 'virtual' END
 WHERE source = 'physical'
   AND (session_key LIKE '%:sim'
        OR lower(coalesce(receiver_id, '')) LIKE '%corpus%'
        OR lower(coalesce(receiver_id, '')) LIKE '%-sim-%'
        OR lower(coalesce(receiver_id, '')) LIKE '%virtual%');

-- Legacy virtual/replay sessions carried physical-style keys; suffix them so they never stitch with new physical frames.
UPDATE sightings SET session_key = session_key || CASE source WHEN 'replay' THEN ':replay' ELSE ':sim' END
 WHERE source IN ('virtual', 'replay')
   AND kind IN ('flight', 'telemetry', 'conversation')
   AND session_key NOT LIKE '%:sim'
   AND session_key NOT LIKE '%:replay';

-- Simulated evidence never pins partitions; physical holds created before bounded holds expire 90 days after capture.
UPDATE observations SET policy_class = 'standard', retain_until = NULL
 WHERE policy_class = 'evidence_hold' AND source = 'virtual';
UPDATE observations SET retain_until = ts + interval '90 days'
 WHERE policy_class = 'evidence_hold' AND retain_until IS NULL;

-- Members of held physical bundles (e.g. airband context clips) inherit the bundle's hold before the first retention pass.
WITH bundle_hold AS (
    SELECT m.bundle_id, max(o.retain_until) AS until
      FROM reflex_bundle_members m
      JOIN observations o ON o.id = m.observation_id AND o.ts = m.observation_ts
     WHERE o.reflex_bundle_id = m.bundle_id
       AND o.policy_class = 'evidence_hold'
       AND o.source <> 'virtual'
       AND o.retain_until > now()
     GROUP BY m.bundle_id
), member_hold AS (
    SELECT m.observation_ts, m.observation_id, max(h.until) AS until
      FROM reflex_bundle_members m
      JOIN bundle_hold h ON h.bundle_id = m.bundle_id
     GROUP BY m.observation_ts, m.observation_id
)
UPDATE observations o
   SET policy_class = 'evidence_hold',
       retain_until = GREATEST(COALESCE(o.retain_until, '-infinity'::timestamptz), mh.until)
  FROM member_hold mh
 WHERE o.id = mh.observation_id AND o.ts = mh.observation_ts
   AND o.source <> 'virtual'
   AND NOT (o.policy_class = 'evidence_hold' AND o.retain_until >= mh.until);

DO $$
DECLARE
    t TEXT;
BEGIN
    FOREACH t IN ARRAY ARRAY['observations', 'sightings', 'adsb_tracks', 'spectrum_bins'] LOOP
        IF NOT EXISTS (
            SELECT 1 FROM pg_constraint c JOIN pg_class r ON r.oid = c.conrelid
             WHERE r.relname = t AND c.conname = t || '_source_check'
        ) THEN
            EXECUTE format(
                'ALTER TABLE %I ADD CONSTRAINT %I CHECK (source IN (''physical'', ''virtual'', ''replay''))',
                t, t || '_source_check'
            );
        END IF;
    END LOOP;
END
$$;

CREATE INDEX IF NOT EXISTS observations_source_ts ON observations (source, ts DESC);
CREATE INDEX IF NOT EXISTS adsb_tracks_source_ts ON adsb_tracks (source, ts DESC);
CREATE INDEX IF NOT EXISTS spectrum_bins_source_ts ON spectrum_bins (source, ts DESC);
CREATE INDEX IF NOT EXISTS sightings_source_last_seen ON sightings (source, last_seen_at DESC);

ALTER TABLE triggers ADD COLUMN IF NOT EXISTS sources TEXT[] NOT NULL DEFAULT ARRAY['physical']::text[];
UPDATE triggers SET sources = ARRAY['physical']::text[] WHERE sources IS NULL OR cardinality(sources) = 0;

CREATE TABLE IF NOT EXISTS capture_requests (
    capture_id          UUID PRIMARY KEY,
    receiver_id         TEXT        NOT NULL,
    site_tag            TEXT        NOT NULL DEFAULT '',
    source              TEXT        NOT NULL DEFAULT 'physical',
    band                TEXT        NOT NULL DEFAULT '',
    freq_hz             BIGINT      NOT NULL,
    bw_hz               INT         NOT NULL DEFAULT 25000,
    t0                  TIMESTAMPTZ NOT NULL,
    t1                  TIMESTAMPTZ NOT NULL,
    include_spectrogram BOOLEAN     NOT NULL DEFAULT TRUE,
    include_iq          BOOLEAN     NOT NULL DEFAULT FALSE,
    reflex_bundle_id    UUID,
    status              TEXT        NOT NULL DEFAULT 'pending',
    error               TEXT,
    observation_id      UUID,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at          TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS capture_requests_status_created ON capture_requests (status, created_at DESC);
CREATE INDEX IF NOT EXISTS capture_requests_bundle ON capture_requests (reflex_bundle_id) WHERE reflex_bundle_id IS NOT NULL;
