-- An FM station that absorbs its sideband leaves a tombstone, so a delayed save of the sideband
-- links its observations to the station instead of recreating the row.
CREATE TABLE IF NOT EXISTS emission_absorptions (
    absorbed_id UUID PRIMARY KEY,
    into_id     UUID NOT NULL
);
