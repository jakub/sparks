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
