-- Repeater metadata on directory channels (CHIRP / RepeaterBook round-trips).
ALTER TABLE directory_channels
    ADD COLUMN IF NOT EXISTS offset_hz   BIGINT,
    ADD COLUMN IF NOT EXISTS tone_mode   TEXT NOT NULL DEFAULT 'none',
    ADD COLUMN IF NOT EXISTS tx_ctcss_hz REAL,
    ADD COLUMN IF NOT EXISTS rx_ctcss_hz REAL,
    ADD COLUMN IF NOT EXISTS dcs_code    SMALLINT,
    ADD COLUMN IF NOT EXISTS callsign    TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS sponsor     TEXT NOT NULL DEFAULT '';

ALTER TABLE directory_channels DROP CONSTRAINT IF EXISTS directory_channels_tone_mode_check;
ALTER TABLE directory_channels
    ADD CONSTRAINT directory_channels_tone_mode_check
    CHECK (tone_mode IN ('none', 'tone', 'tsql', 'dcs', 'cross'));

ALTER TABLE directory_channels DROP CONSTRAINT IF EXISTS directory_channels_offset_hz_check;
ALTER TABLE directory_channels
    ADD CONSTRAINT directory_channels_offset_hz_check
    CHECK (offset_hz IS NULL
           OR (offset_hz BETWEEN -1000000000 AND 1000000000 AND freq_hz + offset_hz > 0));

ALTER TABLE directory_channels DROP CONSTRAINT IF EXISTS directory_channels_tx_ctcss_hz_check;
ALTER TABLE directory_channels
    ADD CONSTRAINT directory_channels_tx_ctcss_hz_check
    CHECK (tx_ctcss_hz IS NULL OR (tx_ctcss_hz >= 60.0 AND tx_ctcss_hz <= 260.0));

ALTER TABLE directory_channels DROP CONSTRAINT IF EXISTS directory_channels_rx_ctcss_hz_check;
ALTER TABLE directory_channels
    ADD CONSTRAINT directory_channels_rx_ctcss_hz_check
    CHECK (rx_ctcss_hz IS NULL OR (rx_ctcss_hz >= 60.0 AND rx_ctcss_hz <= 260.0));

ALTER TABLE directory_channels DROP CONSTRAINT IF EXISTS directory_channels_dcs_code_check;
ALTER TABLE directory_channels
    ADD CONSTRAINT directory_channels_dcs_code_check
    CHECK (dcs_code IS NULL OR (dcs_code >= 0 AND dcs_code <= 777));

CREATE INDEX IF NOT EXISTS directory_channels_callsign_idx
    ON directory_channels (upper(callsign)) WHERE callsign <> '';

-- W7ARA South Mountain 146.940 MHz: -600 kHz, 162.2 Hz PL. Fills only unset fields, so an
-- operator's later edits survive a re-run.
UPDATE directory_channels
SET offset_hz = -600000
WHERE profile_name = 'ham:phx_2m' AND freq_hz = 146940000 AND mode = 'nfm' AND offset_hz IS NULL;

UPDATE directory_channels
SET tone_mode = 'tone', tx_ctcss_hz = 162.2
WHERE profile_name = 'ham:phx_2m' AND freq_hz = 146940000 AND mode = 'nfm'
  AND tone_mode = 'none' AND tx_ctcss_hz IS NULL AND rx_ctcss_hz IS NULL AND dcs_code IS NULL;

UPDATE directory_channels
SET callsign = 'W7ARA'
WHERE profile_name = 'ham:phx_2m' AND freq_hz = 146940000 AND mode = 'nfm' AND callsign = '';

UPDATE directory_channels
SET sponsor = 'Arizona Repeater Association'
WHERE profile_name = 'ham:phx_2m' AND freq_hz = 146940000 AND mode = 'nfm' AND sponsor = '';

-- Operator-confirmed spurs ("birdies") per receiver: excluded from baseline_diff anomalies and
-- pushed to nodes in AllocationSpec.birdie_masks.
CREATE TABLE IF NOT EXISTS birdie_masks (
    id          BIGSERIAL   PRIMARY KEY,
    receiver_id TEXT        NOT NULL,
    freq_hz     BIGINT      NOT NULL CHECK (freq_hz > 0),
    half_bw_hz  INTEGER     NOT NULL DEFAULT 15000 CHECK (half_bw_hz BETWEEN 500 AND 250000),
    band        TEXT,
    reason      TEXT        NOT NULL DEFAULT '',
    created_by  TEXT        NOT NULL DEFAULT 'operator',
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (receiver_id, freq_hz)
);

-- Offline FCC ULS amateur licenses (l_amat.zip HD/EN/AM), loaded by scripts/fetch-fcc-uls.sh.
CREATE TABLE IF NOT EXISTS fcc_licenses (
    callsign          TEXT        PRIMARY KEY,
    frn               TEXT        NOT NULL DEFAULT '',
    entity_name       TEXT        NOT NULL DEFAULT '',
    city              TEXT        NOT NULL DEFAULT '',
    state             TEXT        NOT NULL DEFAULT '',
    zip               TEXT        NOT NULL DEFAULT '',
    operator_class    TEXT        NOT NULL DEFAULT '',
    license_status    TEXT        NOT NULL DEFAULT '',
    grant_date        DATE,
    expired_date      DATE,
    previous_callsign TEXT        NOT NULL DEFAULT '',
    imported_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS fcc_licenses_prefix_idx ON fcc_licenses (callsign text_pattern_ops);
CREATE INDEX IF NOT EXISTS fcc_licenses_state_call_idx ON fcc_licenses (state, callsign);
