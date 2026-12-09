-- Milestone 5E: emissions table linking clips/packets/frames, SigMF unknowns queue,
-- recurring emitter clustering, and cross-receiver power calibration.
CREATE TABLE IF NOT EXISTS emissions (
    id                 UUID PRIMARY KEY,
    site_tag           TEXT NOT NULL DEFAULT '',
    receiver_id        TEXT NOT NULL DEFAULT '',
    freq_hz            BIGINT NOT NULL,
    bw_hz              INTEGER NOT NULL DEFAULT 0,
    band               TEXT NOT NULL DEFAULT '',
    modulation_hint    TEXT NOT NULL DEFAULT 'unknown',
    confidence         REAL NOT NULL DEFAULT 0,
    symbol_rate_sps    REAL,
    deviation_hz       REAL,
    ctcss_hz           REAL,
    burst_duration_ms  REAL,
    burst_interval_s   REAL,
    snr_db             REAL,
    peak_power_dbfs    REAL,
    status             TEXT NOT NULL DEFAULT 'unknown' CHECK (status IN ('identified', 'unknown')),
    identity_label     TEXT NOT NULL DEFAULT '',
    identity_source    TEXT NOT NULL DEFAULT '',
    cluster_id         UUID,
    sigmf_blob_key     TEXT NOT NULL DEFAULT '',
    hit_count          BIGINT NOT NULL DEFAULT 1,
    first_seen_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_seen_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_emissions_freq_status
    ON emissions (status, freq_hz, last_seen_at DESC);

CREATE INDEX IF NOT EXISTS idx_emissions_cluster
    ON emissions (cluster_id) WHERE cluster_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS emission_observations (
    emission_id    UUID NOT NULL REFERENCES emissions(id) ON DELETE CASCADE,
    observation_id UUID NOT NULL,
    observation_ts TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (emission_id, observation_id)
);

CREATE TABLE IF NOT EXISTS receiver_power_offsets (
    site_tag       TEXT NOT NULL,
    receiver_a     TEXT NOT NULL,
    receiver_b     TEXT NOT NULL,
    offset_db      REAL NOT NULL,
    sample_count   BIGINT NOT NULL DEFAULT 1,
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (site_tag, receiver_a, receiver_b)
);
