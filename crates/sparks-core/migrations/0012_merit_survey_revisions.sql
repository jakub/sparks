-- Milestone 6A: the last node survey revision folded into receiver_merit_estimates, per receiver,
-- so a restarted core never folds the same survey twice.
CREATE TABLE IF NOT EXISTS receiver_survey_revisions (
    receiver_id     TEXT PRIMARY KEY,
    survey_revision BIGINT NOT NULL,
    folded_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);
