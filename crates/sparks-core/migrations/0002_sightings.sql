CREATE TABLE sightings (
    id                    UUID        PRIMARY KEY,
    kind                  TEXT        NOT NULL CHECK (kind IN ('flight', 'conversation', 'telemetry', 'triage', 'episode')),
    session_key           TEXT        NOT NULL,
    status                TEXT        NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'closed')),
    started_at            TIMESTAMPTZ NOT NULL,
    last_seen_at          TIMESTAMPTZ NOT NULL,
    band                  TEXT        NOT NULL DEFAULT '',
    freq_hz               BIGINT,
    site_tag              TEXT,
    receiver_id           TEXT,
    reflex_bundle_id      UUID,
    title                 TEXT        NOT NULL DEFAULT '',
    item_count            INT         NOT NULL DEFAULT 1,
    summary               JSONB       NOT NULL DEFAULT '{}'::jsonb,
    untrusted_rf_payload  JSONB       NOT NULL DEFAULT '[]'::jsonb,
    untrusted_rf_text     TEXT        NOT NULL DEFAULT '',
    rf_text_tsv           TSVECTOR GENERATED ALWAYS AS (to_tsvector('english', untrusted_rf_text)) STORED,
    created_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX sightings_key_last_seen ON sightings (kind, session_key, last_seen_at DESC);
CREATE INDEX sightings_last_seen ON sightings (last_seen_at DESC, id DESC);
CREATE INDEX sightings_kind_last_seen ON sightings (kind, last_seen_at DESC);
CREATE INDEX sightings_band_last_seen ON sightings (band, last_seen_at DESC);
CREATE INDEX sightings_bundle ON sightings (reflex_bundle_id) WHERE reflex_bundle_id IS NOT NULL;
CREATE INDEX sightings_rf_text_gin ON sightings USING GIN (rf_text_tsv);

CREATE TABLE sighting_members (
    sighting_id     UUID        NOT NULL REFERENCES sightings (id) ON DELETE CASCADE,
    observation_ts  TIMESTAMPTZ NOT NULL,
    observation_id  UUID        NOT NULL,
    role            TEXT        NOT NULL DEFAULT 'member',
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (sighting_id, observation_id)
);

CREATE INDEX sighting_members_observation ON sighting_members (observation_id);
CREATE INDEX sighting_members_sighting_ts ON sighting_members (sighting_id, observation_ts ASC);

CREATE TABLE sighting_links (
    parent_id   UUID        NOT NULL REFERENCES sightings (id) ON DELETE CASCADE,
    child_id    UUID        NOT NULL REFERENCES sightings (id) ON DELETE CASCADE,
    relation    TEXT        NOT NULL DEFAULT 'member',
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (parent_id, child_id)
);

CREATE INDEX sighting_links_child ON sighting_links (child_id);
