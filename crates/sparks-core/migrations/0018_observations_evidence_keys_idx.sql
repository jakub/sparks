-- Partial index on observations that still reference on-disk evidence blobs so
-- hourly blob-retention pruning skips already-pruned historical partitions
-- without scanning months of observation rows.
CREATE INDEX IF NOT EXISTS observations_has_evidence_ts
    ON observations (ts)
    WHERE evidence_keys <> '{}'::jsonb;
