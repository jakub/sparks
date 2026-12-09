-- Receiver utilization timeline: one row per contiguous (state, band, center, allocation) span.
CREATE TABLE IF NOT EXISTS receiver_intervals (
    id             BIGSERIAL PRIMARY KEY,
    receiver_id    TEXT        NOT NULL,
    node_id        TEXT        NOT NULL,
    site_tag       TEXT        NOT NULL DEFAULT '',
    source         TEXT        NOT NULL DEFAULT 'physical'
                   CHECK (source IN ('physical', 'virtual', 'replay')),
    state          TEXT        NOT NULL
                   CHECK (state IN ('active_settled', 'unsettled', 'usb_down', 'offline')),
    band           TEXT,
    center_freq_hz BIGINT,
    usable_bw_hz   INTEGER,
    allocation_id  UUID,
    reason         TEXT        NOT NULL DEFAULT '',
    started_at     TIMESTAMPTZ NOT NULL,
    ended_at       TIMESTAMPTZ,
    -- Last time a running Core confirmed this row still describes the receiver; a restart closes
    -- open rows here rather than at boot, so Core downtime never counts as coverage.
    last_seen_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

ALTER TABLE receiver_intervals
    ADD COLUMN IF NOT EXISTS last_seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW();

CREATE INDEX IF NOT EXISTS receiver_intervals_rx_time_idx
    ON receiver_intervals (receiver_id, started_at DESC);
CREATE INDEX IF NOT EXISTS receiver_intervals_open_idx
    ON receiver_intervals (receiver_id) WHERE ended_at IS NULL;
CREATE INDEX IF NOT EXISTS receiver_intervals_window_idx
    ON receiver_intervals (source, started_at DESC, ended_at);
CREATE INDEX IF NOT EXISTS receiver_intervals_ended_idx
    ON receiver_intervals (ended_at) WHERE ended_at IS NOT NULL;

ALTER TABLE directory_channels
    ADD COLUMN IF NOT EXISTS lat DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS lon DOUBLE PRECISION;

-- Both present (and inside WGS84 bounds) or both absent. The explicit IS NOT NULL guards matter:
-- without them a half-null pair evaluates the CHECK to NULL, which Postgres accepts.
ALTER TABLE directory_channels
    DROP CONSTRAINT IF EXISTS directory_channels_lat_lon_check;
ALTER TABLE directory_channels
    ADD CONSTRAINT directory_channels_lat_lon_check CHECK (
        (lat IS NULL AND lon IS NULL)
        OR (lat IS NOT NULL AND lon IS NOT NULL
            AND lat BETWEEN -90.0 AND 90.0
            AND lon BETWEEN -180.0 AND 180.0)
    );

-- Fixed Phoenix transmitter sites; mobile, simplex and wide-area channels stay unpinned.
UPDATE directory_channels
SET lat = 33.4343, lon = -112.0116
WHERE lat IS NULL
  AND profile_name = 'airband:kphx'
  AND freq_hz IN (118700000, 119200000, 120900000);

UPDATE directory_channels
SET lat = 33.3336, lon = -112.0628
WHERE lat IS NULL
  AND (
      (profile_name = 'noaa:phx' AND freq_hz = 162550000)
      OR (profile_name = 'ham:phx_2m' AND freq_hz = 146940000)
      OR (profile_name = 'fm:phx' AND freq_hz IN (97900000, 98700000))
  );
