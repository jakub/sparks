CREATE TABLE spectrum_bins (
    ts              TIMESTAMPTZ NOT NULL,
    receiver_id     TEXT        NOT NULL,
    site_tag        TEXT        NOT NULL DEFAULT '',
    band            TEXT        NOT NULL DEFAULT '',
    center_freq_hz  BIGINT      NOT NULL,
    bin_width_hz    INT         NOT NULL,
    observed_secs   SMALLINT    NOT NULL,
    gain_db         REAL        NOT NULL,
    p50_db_x10      SMALLINT[]  NOT NULL,
    p95_db_x10      SMALLINT[]  NOT NULL,
    max_db_x10      SMALLINT[]  NOT NULL,
    occ_pct         SMALLINT[]  NOT NULL,
    UNIQUE (ts, receiver_id, center_freq_hz)
) PARTITION BY RANGE (ts);

CREATE INDEX spectrum_bins_ts_brin ON spectrum_bins USING BRIN (ts);
CREATE INDEX spectrum_bins_band_ts ON spectrum_bins (band, ts);

CREATE TABLE observations (
    ts                TIMESTAMPTZ NOT NULL,
    id                UUID        NOT NULL,
    kind              TEXT        NOT NULL,
    band              TEXT        NOT NULL DEFAULT '',
    freq_hz           BIGINT,
    bw_hz             INT,
    snr_db            REAL,
    gain_db           REAL,
    adc_clip_pct      REAL,
    receiver_id       TEXT,
    site_tag          TEXT,
    watch_id          UUID,
    reflex_bundle_id  UUID,
    payload           JSONB       NOT NULL DEFAULT '{}'::jsonb,
    untrusted_rf_text TEXT,
    rf_text_tsv       TSVECTOR GENERATED ALWAYS AS (to_tsvector('english', coalesce(untrusted_rf_text, ''))) STORED,
    evidence_keys     JSONB       NOT NULL DEFAULT '{}'::jsonb,
    policy_class      TEXT        NOT NULL DEFAULT 'standard',
    retain_until      TIMESTAMPTZ,
    PRIMARY KEY (ts, id)
) PARTITION BY RANGE (ts);

CREATE INDEX observations_ts_brin ON observations USING BRIN (ts);
CREATE INDEX observations_rf_text_gin ON observations USING GIN (rf_text_tsv);
CREATE INDEX observations_payload_gin ON observations USING GIN (payload jsonb_path_ops);
CREATE INDEX observations_band_freq_ts ON observations (band, freq_hz, ts);
CREATE INDEX observations_reflex_bundle ON observations (reflex_bundle_id) WHERE reflex_bundle_id IS NOT NULL;

CREATE TABLE reflex_bundle_members (
    bundle_id       UUID        NOT NULL,
    observation_ts  TIMESTAMPTZ NOT NULL,
    observation_id  UUID        NOT NULL,
    role            TEXT        NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (bundle_id, observation_id)
);

CREATE TABLE adsb_tracks (
    ts           TIMESTAMPTZ      NOT NULL,
    icao_hex     TEXT             NOT NULL,
    callsign     TEXT,
    receiver_id  TEXT             NOT NULL,
    site_tag     TEXT             NOT NULL DEFAULT '',
    lat          DOUBLE PRECISION NOT NULL,
    lon          DOUBLE PRECISION NOT NULL,
    alt_baro_ft  INT,
    track_deg    REAL,
    gs_kt        REAL,
    squawk       TEXT,
    on_ground    BOOLEAN          NOT NULL DEFAULT false,
    UNIQUE (ts, icao_hex, receiver_id)
) PARTITION BY RANGE (ts);

CREATE INDEX adsb_tracks_ts_brin ON adsb_tracks USING BRIN (ts);
CREATE INDEX adsb_tracks_icao_ts ON adsb_tracks (icao_hex, ts);

CREATE TABLE directory_profiles (
    name         TEXT PRIMARY KEY,
    site_tag     TEXT,
    description  TEXT        NOT NULL DEFAULT '',
    updated_by   TEXT        NOT NULL,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE directory_channels (
    id                 BIGSERIAL PRIMARY KEY,
    profile_name       TEXT        NOT NULL REFERENCES directory_profiles (name) ON DELETE CASCADE,
    freq_hz            BIGINT      NOT NULL,
    bw_hz              INT         NOT NULL,
    mode               TEXT        NOT NULL,
    label              TEXT        NOT NULL DEFAULT '',
    source_uri         TEXT,
    updated_by         TEXT        NOT NULL,
    verified_at        TIMESTAMPTZ,
    last_heard_snr_db  REAL,
    UNIQUE (profile_name, freq_hz, mode)
);

CREATE INDEX directory_channels_freq ON directory_channels (freq_hz);

CREATE TABLE emitters (
    id          UUID PRIMARY KEY,
    name        TEXT        NOT NULL,
    kind        TEXT        NOT NULL,
    site_tag    TEXT,
    notes       TEXT        NOT NULL DEFAULT '',
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE identity_judgments (
    id              UUID PRIMARY KEY,
    observation_id  UUID        NOT NULL,
    observation_ts  TIMESTAMPTZ NOT NULL,
    emitter_id      UUID        NOT NULL REFERENCES emitters (id),
    origin          TEXT        NOT NULL CHECK (origin IN ('human', 'rule', 'model')),
    confidence      REAL        NOT NULL CHECK (confidence >= 0 AND confidence <= 1),
    rationale       TEXT        NOT NULL DEFAULT '',
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX identity_judgments_observation ON identity_judgments (observation_id);
CREATE INDEX identity_judgments_emitter ON identity_judgments (emitter_id);

CREATE TABLE watches (
    id             UUID PRIMARY KEY,
    name           TEXT        NOT NULL,
    kind           TEXT        NOT NULL,
    site_tag       TEXT,
    priority       INT         NOT NULL CHECK (priority BETWEEN 1 AND 4),
    status         TEXT        NOT NULL,
    spec           JSONB       NOT NULL,
    coverage_plan  JSONB       NOT NULL DEFAULT '{}'::jsonb,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE triggers (
    id              UUID PRIMARY KEY,
    name            TEXT        NOT NULL,
    kind            TEXT        NOT NULL,
    filter          JSONB       NOT NULL DEFAULT '{}'::jsonb,
    webhook_target  TEXT        NOT NULL,
    reflex_capture  BOOLEAN     NOT NULL DEFAULT false,
    enabled         BOOLEAN     NOT NULL DEFAULT true,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
