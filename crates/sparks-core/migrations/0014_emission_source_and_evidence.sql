-- Milestone 6 fix round: emissions keyed by source class.
ALTER TABLE emissions
    ADD COLUMN source TEXT NOT NULL DEFAULT 'physical'
        CHECK (source IN ('physical', 'virtual', 'replay'));

-- The ledger's change counter at the row's last save: an older snapshot never overwrites a newer one.
ALTER TABLE emissions ADD COLUMN revision BIGINT NOT NULL DEFAULT 0;

-- What the burst interval and modulation estimates are computed from, so a restart keeps them.
ALTER TABLE emissions
    ADD COLUMN burst_times_ms BIGINT[] NOT NULL DEFAULT '{}',
    ADD COLUMN hint_votes JSONB NOT NULL DEFAULT '[]';

-- Restore reads each emission's newest links only.
CREATE INDEX IF NOT EXISTS idx_emission_observations_recent
    ON emission_observations (emission_id, observation_ts DESC, observation_id DESC);

-- Ingest checks an observation's link before it acknowledges a retried hit.
CREATE INDEX IF NOT EXISTS idx_emission_observations_observation
    ON emission_observations (observation_id);
