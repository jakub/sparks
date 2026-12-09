-- Milestone 5D: frequency x hour-of-day activity map for value-weighted free-time search.
CREATE TABLE IF NOT EXISTS activity_map (
    site_tag        TEXT NOT NULL,
    freq_bucket_hz  BIGINT NOT NULL,
    hour_of_day     SMALLINT NOT NULL CHECK (hour_of_day >= 0 AND hour_of_day < 24),
    detection_count BIGINT NOT NULL DEFAULT 0,
    mean_snr_db     REAL NOT NULL DEFAULT 0,
    mean_burst_ms   REAL NOT NULL DEFAULT 1000,
    visit_count     BIGINT NOT NULL DEFAULT 0,
    last_seen_at    TIMESTAMPTZ,
    last_visited_at TIMESTAMPTZ,
    PRIMARY KEY (site_tag, freq_bucket_hz, hour_of_day)
);

CREATE INDEX IF NOT EXISTS idx_activity_map_site_hour
    ON activity_map (site_tag, hour_of_day, detection_count DESC);
