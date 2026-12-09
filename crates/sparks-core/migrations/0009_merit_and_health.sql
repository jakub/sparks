-- Milestone 5C: measured per-cell receiver antenna merit estimates and automated health findings.

CREATE TABLE IF NOT EXISTS receiver_merit_estimates (
    receiver_id TEXT NOT NULL,
    cell_start_hz BIGINT NOT NULL,
    cell_end_hz BIGINT NOT NULL,
    mean_db REAL NOT NULL,
    uncertainty_db REAL NOT NULL,
    sample_count INTEGER NOT NULL DEFAULT 0,
    sources JSONB NOT NULL DEFAULT '[]'::jsonb,
    recommended_gain_db REAL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (receiver_id, cell_start_hz, cell_end_hz)
);

CREATE TABLE IF NOT EXISTS receiver_health_findings (
    receiver_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    site_tag TEXT NOT NULL DEFAULT '',
    severity TEXT NOT NULL DEFAULT 'warning',
    freq_hz BIGINT,
    delta_db REAL NOT NULL DEFAULT 0.0,
    summary TEXT NOT NULL,
    detected_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (receiver_id, kind)
);
