-- Rows averaged before 0016 weighted every hit in their means, so each mean carries hit_count samples.
UPDATE emissions SET power_samples = hit_count
    WHERE power_samples = 0 AND peak_power_dbfs IS NOT NULL;
UPDATE emissions SET snr_samples = hit_count
    WHERE snr_samples = 0 AND snr_db IS NOT NULL;
UPDATE emissions SET duration_samples = hit_count
    WHERE duration_samples = 0 AND burst_duration_ms IS NOT NULL;
