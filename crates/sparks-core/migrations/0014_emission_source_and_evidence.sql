-- Milestone 6 fix round: emissions keyed by source class.
ALTER TABLE emissions
    ADD COLUMN source TEXT NOT NULL DEFAULT 'physical'
        CHECK (source IN ('physical', 'virtual', 'replay'));
