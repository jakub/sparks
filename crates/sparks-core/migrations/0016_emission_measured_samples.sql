-- How many hits measured each averaged level: decoded packets carry none, so they never dilute it.
ALTER TABLE emissions
    ADD COLUMN power_samples BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN snr_samples BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN duration_samples BIGINT NOT NULL DEFAULT 0;
