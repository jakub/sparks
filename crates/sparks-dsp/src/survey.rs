use serde::{Deserialize, Serialize};

use crate::{
    ChannelizerConfig, EpochQualityStats, NcoFirChannelizer, compute_adc_quality, cu8_to_complex,
    psd::{HannFft, PSD_FFT_LEN, os_cfar_floor_dbfs},
    remove_dc,
};

/// Result of estimating a receiver's clock error (PPM) against a known reference carrier.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct PpmEstimate {
    pub nominal_freq_hz: u64,
    pub measured_freq_hz: f64,
    pub offset_hz: f64,
    pub ppm: f64,
    pub snr_db: f32,
    pub uncertainty_ppm: f64,
}

/// Estimates receiver PPM error against a known reference transmitter at `nominal_freq_hz`
/// (e.g., NOAA KEC94 162.550 MHz, WWV/WWVH, or a strong broadcast FM carrier).
///
/// Channelizes around `nominal_freq_hz`, averages high-resolution Hann-windowed spectra, and
/// applies parabolic interpolation around the peak bin for sub-Hz precision.
pub fn estimate_ppm_from_carrier(
    cu8: &[u8],
    sample_rate_hz: u32,
    center_freq_hz: u64,
    nominal_freq_hz: u64,
    search_half_bw_hz: f64,
) -> Option<PpmEstimate> {
    if cu8.len() < 4_096 || sample_rate_hz == 0 || nominal_freq_hz == 0 {
        return None;
    }
    let offset_hz = nominal_freq_hz as f64 - center_freq_hz as f64;
    if offset_hz.abs() + search_half_bw_hz >= f64::from(sample_rate_hz) / 2.0 {
        return None;
    }
    let mut samples = cu8_to_complex(cu8);
    if offset_hz.abs() > 5_000.0 {
        remove_dc(&mut samples);
    }
    // Channelize down to 48 kHz (using rational resampling if needed) for fine bin resolution.
    let target_bb = 48_000u32;
    let cfg = ChannelizerConfig {
        input_rate_hz: sample_rate_hz,
        offset_hz,
        output_rate_hz: target_bb,
        cutoff_hz: search_half_bw_hz.clamp(2_000.0, 20_000.0),
    };
    let baseband = NcoFirChannelizer::new(cfg).ok()?.process(&samples);
    let fft_len = 16_384usize;
    if baseband.len() < fft_len {
        return None;
    }
    let mut fft = HannFft::new(fft_len);
    let hop = fft_len / 2;
    let mut frame_p = vec![0.0f64; fft_len];
    let mut acc = vec![0.0f64; fft_len];
    let mut frames = 0usize;
    let mut start = 0usize;
    while start + fft_len <= baseband.len() {
        fft.power_shifted(&baseband[start..start + fft_len], &mut frame_p);
        for (a, &p) in acc.iter_mut().zip(&frame_p) {
            *a += p;
        }
        frames += 1;
        start += hop;
    }
    if frames == 0 {
        return None;
    }
    let spec_db: Vec<f32> = acc
        .iter()
        .map(|&p| (10.0 * (p / frames as f64 + 1e-20).log10()) as f32)
        .collect();
    let bin_hz = f64::from(target_bb) / fft_len as f64;
    let dc = (fft_len / 2) as isize;
    let half_bins = (search_half_bw_hz / bin_hz).ceil() as isize;
    let lo = (dc - half_bins).max(1) as usize;
    let hi = (dc + half_bins).min(fft_len as isize - 2) as usize;
    if lo >= hi {
        return None;
    }

    // For FM carriers (like NOAA weather radio), the mean instantaneous frequency over the
    // channelized carrier tracks the true carrier center even under active voice modulation,
    // while for narrow CW/AM carriers the spectral peak gives sub-Hz accuracy.
    // Blend: find peak bin first and check SNR against local floor.
    let floor = os_cfar_floor_dbfs(&spec_db, 16, 128, 0.25);
    let (peak_bin, peak_db) = (lo..=hi)
        .map(|i| (i, spec_db[i]))
        .max_by(|a, b| a.1.total_cmp(&b.1))?;
    let snr_db = peak_db - floor[peak_bin];
    if snr_db < 10.0 {
        return None;
    }

    // Parabolic interpolation on log-power around the peak bin.
    let y0 = f64::from(spec_db[peak_bin - 1]);
    let y1 = f64::from(spec_db[peak_bin]);
    let y2 = f64::from(spec_db[peak_bin + 1]);
    let denom = y0 - 2.0 * y1 + y2;
    let delta_bin = if denom.abs() > 1e-9 {
        (0.5 * (y0 - y2) / denom).clamp(-0.5, 0.5)
    } else {
        0.0
    };
    let peak_offset_hz = (peak_bin as f64 + delta_bin - (fft_len / 2) as f64) * bin_hz;

    // Also compute power-weighted centroid within ±2.5 kHz around the peak (unbiased on FM voice).
    let win_bins = ((2_500.0 / bin_hz).round() as usize).max(4);
    let c_lo = peak_bin.saturating_sub(win_bins).max(lo);
    let c_hi = (peak_bin + win_bins).min(hi);
    let floor_lin = 10f64.powf(f64::from(floor[peak_bin]) / 10.0);
    let mut w_sum = 0.0f64;
    let mut p_sum = 0.0f64;
    for (i, &p_acc) in acc.iter().enumerate().take(c_hi + 1).skip(c_lo) {
        let p = (p_acc / frames as f64 - floor_lin).max(0.0);
        w_sum += (i as f64 - (fft_len / 2) as f64) * p;
        p_sum += p;
    }
    let centroid_offset_hz = if p_sum > 0.0 {
        (w_sum / p_sum) * bin_hz
    } else {
        peak_offset_hz
    };

    // If the carrier is wideband FM (power spread across > 10 bins), use the centroid; otherwise
    // use the sharp parabolic peak.
    let spread_bins = (c_lo..=c_hi)
        .filter(|&i| spec_db[i] >= peak_db - 10.0)
        .count();
    let residual_hz = if spread_bins > 12 {
        centroid_offset_hz
    } else {
        peak_offset_hz
    };

    let measured_freq_hz = nominal_freq_hz as f64 + residual_hz;
    let ppm = (residual_hz / nominal_freq_hz as f64) * 1e6;
    let uncertainty_ppm =
        (bin_hz / (2.0 * (frames as f64).sqrt()) / nominal_freq_hz as f64 * 1e6).max(0.05);
    Some(PpmEstimate {
        nominal_freq_hz,
        measured_freq_hz,
        offset_hz: residual_hz,
        ppm,
        snr_db,
        uncertainty_ppm,
    })
}

/// One measurement step in a gain-ladder floor survey on a single frequency cell.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct GainLadderPoint {
    pub gain_db: f32,
    pub floor_dbfs: f32,
    pub headroom_p999_db: f32,
    pub adc_clip_pct: f32,
}

/// Result of analyzing a 3-point gain-ladder sweep on one frequency cell.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct GainLadderResult {
    /// Slope `d(floor_dbfs) / d(gain_db)` across the linear gain region (~1.0 = external noise
    /// dominates, good antenna; ~0.0 = tuner noise dominates, deaf antenna). `None` when no step
    /// pair was linear: a single point, or every step overloaded.
    pub floor_slope: Option<f32>,
    /// Estimated relative antenna merit in dB derived from the noise-figure transition. `None`
    /// means unknown, never deaf.
    pub merit_db: Option<f32>,
    /// Uncertainty in dB of `merit_db`.
    pub uncertainty_db: f32,
    /// Recommended operating gain at the knee of the curve (backed off from clipping/compression).
    pub recommended_gain_db: f32,
    /// True if any gain step exhibited front-end compression or ADC clipping.
    pub overload_detected: bool,
}

/// Analyzes a gain-ladder sweep for one frequency cell.
///
/// Fewer than 2 points (direct-sampling HF cells where the tuner is bypassed) or a ladder where
/// every step pair overloads yields an unknown merit. An overloaded step pair is dropped, so the
/// merit comes from the remaining linear pairs only.
pub fn analyze_gain_ladder(points: &[GainLadderPoint]) -> GainLadderResult {
    if points.len() < 2 {
        let g = points.first().map_or(0.0, |p| p.gain_db);
        return GainLadderResult {
            floor_slope: None,
            merit_db: None,
            uncertainty_db: 6.0,
            recommended_gain_db: g,
            overload_detected: points
                .first()
                .is_some_and(|p| p.adc_clip_pct > 0.01 || p.headroom_p999_db < 3.0),
        };
    }
    let mut sorted = points.to_vec();
    sorted.sort_by(|a, b| a.gain_db.total_cmp(&b.gain_db));

    let mut overload_detected = false;
    let mut linear_slopes = Vec::new();
    let mut best_gain = sorted[0].gain_db;

    for pair in sorted.windows(2) {
        let (lo, hi) = (pair[0], pair[1]);
        let dg = hi.gain_db - lo.gain_db;
        if dg <= 0.5 {
            continue;
        }
        let df = hi.floor_dbfs - lo.floor_dbfs;
        let slope = df / dg;
        let hi_clipped = hi.adc_clip_pct > 0.01 || hi.headroom_p999_db < 6.0;
        // Front-end compression / intermod shows up as floor jumping >1.35 dB per dB of gain or clipping.
        if hi_clipped || slope > 1.35 {
            overload_detected = true;
        } else {
            linear_slopes.push(slope.clamp(0.0, 1.2));
            // Prefer stepping up gain while floor rises cleanly and headroom remains >= 6 dB.
            if slope >= 0.45 || best_gain == sorted[0].gain_db {
                best_gain = hi.gain_db;
            }
        }
    }

    let floor_slope = (!linear_slopes.is_empty())
        .then(|| linear_slopes.iter().sum::<f32>() / linear_slopes.len() as f32);
    // Map floor slope [0.0 .. 1.0] to relative merit [-4.0 .. +6.0] dB.
    let merit_db = floor_slope.map(|s| (s.clamp(0.0, 1.0) * 10.0 - 4.0).clamp(-4.0, 6.0));
    let uncertainty_db = match (merit_db, overload_detected) {
        (None, _) => 6.0,
        (Some(_), true) => 3.5,
        (Some(_), false) => 2.0,
    };
    GainLadderResult {
        floor_slope,
        merit_db,
        uncertainty_db,
        recommended_gain_db: best_gain,
        overload_detected,
    }
}

/// Node-side automatic gain step adjustment from per-epoch receiver quality.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum GainAction {
    Hold,
    AdjustTo(f32),
}

/// Computes the next gain step from `supported_gains_db` given the current epoch's ADC quality.
/// Backs off immediately on clipping or < 4 dB headroom; steps up conservatively when headroom
/// exceeds 24 dB and no clipping occurred.
pub fn next_auto_gain(
    current_gain_db: f32,
    quality: EpochQualityStats,
    supported_gains_db: &[f32],
) -> GainAction {
    if supported_gains_db.is_empty() || quality.sample_count == 0 {
        return GainAction::Hold;
    }
    let mut gains: Vec<f32> = supported_gains_db
        .iter()
        .copied()
        .filter(|g| g.is_finite())
        .collect();
    gains.sort_by(f32::total_cmp);
    if gains.is_empty() {
        return GainAction::Hold;
    }
    let idx = gains
        .iter()
        .enumerate()
        .min_by(|(_, a), (_, b)| {
            (*a - current_gain_db)
                .abs()
                .total_cmp(&(*b - current_gain_db).abs())
        })
        .map_or(0, |(i, _)| i);

    let clip_ratio = quality.adc_rail_count as f64 / (quality.sample_count * 2).max(1) as f64;
    if clip_ratio > 0.0005 || quality.headroom_p999_db < 4.0 {
        // Back off two steps on heavy clipping, one step on tight headroom.
        let step_back = if clip_ratio > 0.005 { 2 } else { 1 };
        let next = idx.saturating_sub(step_back);
        if next != idx {
            return GainAction::AdjustTo(gains[next]);
        }
    } else if quality.adc_rail_count == 0
        && quality.headroom_p999_db > 24.0
        && idx + 1 < gains.len()
    {
        return GainAction::AdjustTo(gains[idx + 1]);
    }
    GainAction::Hold
}

/// Confirms whether a narrow carrier at `candidate_rf_hz` is a receiver/LO birdie by checking
/// where it appears after retuning `tuner_freq_hz` by `retune_delta_hz`.
///
/// - Real signal: keeps its true RF frequency `candidate_rf_hz` (within `tol_hz`).
/// - Spur/birdie: vanishes at `candidate_rf_hz` or moves to `candidate_rf_hz + retune_delta_hz`
///   (staying at the same IF offset relative to the local oscillator).
pub fn confirm_spur_offset_retune(
    candidate_rf_hz: u64,
    retune_delta_hz: i64,
    observed_peaks_after_retune_hz: &[u64],
    tol_hz: u64,
) -> bool {
    let stayed_at_rf = observed_peaks_after_retune_hz
        .iter()
        .any(|&f| f.abs_diff(candidate_rf_hz) <= tol_hz);
    let moved_with_lo = i64::try_from(candidate_rf_hz)
        .ok()
        .and_then(|c| c.checked_add(retune_delta_hz))
        .filter(|&v| v > 0)
        .is_some_and(|shifted| {
            observed_peaks_after_retune_hz
                .iter()
                .any(|&f| f.abs_diff(shifted as u64) <= tol_hz)
        });
    !stayed_at_rf || moved_with_lo
}

/// Helper to measure one gain-ladder point directly from a raw `cu8` IQ buffer.
pub fn measure_gain_ladder_point(
    cu8: &[u8],
    sample_rate_hz: u32,
    center_freq_hz: u64,
    gain_db: f32,
) -> GainLadderPoint {
    let summary = crate::compute_psd_tile(cu8, sample_rate_hz, center_freq_hz, gain_db);
    let quality = compute_adc_quality(cu8);
    // Median of the inner 80% per-bin OS-CFAR floor gives a spur-immune floor reading.
    let n = summary.floor_dbfs.len();
    let edge = n / 10;
    let mut inner = summary.floor_dbfs[edge..n - edge].to_vec();
    inner.sort_by(f32::total_cmp);
    let floor_dbfs = if inner.is_empty() {
        summary.noise_floor_dbfs
    } else {
        inner[inner.len() / 2]
    };
    let _ = PSD_FFT_LEN;
    GainLadderPoint {
        gain_db,
        floor_dbfs,
        headroom_p999_db: quality.headroom_p999_db,
        adc_clip_pct: summary.adc_clip_pct,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::VirtualIq;

    #[test]
    fn ppm_estimator_recovers_sub_ppm_offset_on_synthetic_carrier() {
        let rate = 2_400_000u32;
        let center = 162_475_000u64;
        let nominal = 162_550_000u64;
        // Inject -1.25 ppm (-203.19 Hz) offset on KEC94.
        let true_offset = -203.19f64;
        let cu8 = VirtualIq::new(rate, 55)
            .noise_floor_dbfs(-55.0)
            .tone(75_000.0 + true_offset, -15.0)
            .next_cu8(rate as usize * 2);
        let est =
            estimate_ppm_from_carrier(&cu8, rate, center, nominal, 5_000.0).expect("ppm estimate");
        assert!(
            (est.ppm - (-1.25)).abs() < 0.15,
            "measured {:.3} ppm vs -1.25 ppm",
            est.ppm
        );
    }

    #[test]
    fn gain_ladder_distinguishes_live_antenna_from_deaf_antenna_and_direct_sampling() {
        // External noise rises ~1 dB per dB of gain -> high merit.
        let good = analyze_gain_ladder(&[
            GainLadderPoint {
                gain_db: 10.0,
                floor_dbfs: -82.0,
                headroom_p999_db: 30.0,
                adc_clip_pct: 0.0,
            },
            GainLadderPoint {
                gain_db: 20.0,
                floor_dbfs: -72.5,
                headroom_p999_db: 20.5,
                adc_clip_pct: 0.0,
            },
            GainLadderPoint {
                gain_db: 30.0,
                floor_dbfs: -63.0,
                headroom_p999_db: 11.0,
                adc_clip_pct: 0.0,
            },
        ]);
        assert!(good.floor_slope.unwrap() > 0.85, "{good:?}");
        assert!(good.merit_db.unwrap() > 4.0, "{good:?}");
        assert_eq!(good.recommended_gain_db, 30.0);

        // Flat floor -> deaf antenna.
        let deaf = analyze_gain_ladder(&[
            GainLadderPoint {
                gain_db: 10.0,
                floor_dbfs: -80.0,
                headroom_p999_db: 28.0,
                adc_clip_pct: 0.0,
            },
            GainLadderPoint {
                gain_db: 20.0,
                floor_dbfs: -79.5,
                headroom_p999_db: 27.5,
                adc_clip_pct: 0.0,
            },
            GainLadderPoint {
                gain_db: 30.0,
                floor_dbfs: -79.0,
                headroom_p999_db: 27.0,
                adc_clip_pct: 0.0,
            },
        ]);
        assert!(deaf.floor_slope.unwrap() < 0.15, "{deaf:?}");
        assert!(deaf.merit_db.unwrap() < -2.0, "{deaf:?}");

        // Direct sampling (single point, no tuner gain steps) completes cleanly with wide uncertainty.
        let ds = analyze_gain_ladder(&[GainLadderPoint {
            gain_db: 0.0,
            floor_dbfs: -65.0,
            headroom_p999_db: 15.0,
            adc_clip_pct: 0.0,
        }]);
        assert_eq!(ds.merit_db, None);
        assert!(!ds.overload_detected);
    }

    fn ladder_point(gain_db: f32, floor_dbfs: f32, headroom_p999_db: f32) -> GainLadderPoint {
        GainLadderPoint {
            gain_db,
            floor_dbfs,
            headroom_p999_db,
            adc_clip_pct: 0.0,
        }
    }

    #[test]
    fn fully_overloaded_ladder_reports_overload_with_unknown_merit_not_deaf() {
        // Strong local FM broadcast: headroom is already below 6 dB from the second step on.
        let fm = analyze_gain_ladder(&[
            ladder_point(12.5, -62.0, 9.0),
            ladder_point(25.4, -50.5, 4.1),
            ladder_point(38.6, -44.0, 1.2),
        ]);
        assert!(fm.overload_detected, "{fm:?}");
        assert_eq!(fm.merit_db, None, "{fm:?}");
        assert_eq!(fm.floor_slope, None, "{fm:?}");
        assert_eq!(fm.recommended_gain_db, 12.5);
    }

    #[test]
    fn overload_on_top_step_keeps_the_lower_linear_slope() {
        let partial = analyze_gain_ladder(&[
            ladder_point(12.5, -80.0, 30.0),
            ladder_point(25.4, -68.4, 18.0),
            ladder_point(38.6, -50.0, 2.0),
        ]);
        let lower_only = analyze_gain_ladder(&[
            ladder_point(12.5, -80.0, 30.0),
            ladder_point(25.4, -68.4, 18.0),
        ]);
        assert!(partial.overload_detected);
        assert!(!lower_only.overload_detected);
        assert_eq!(partial.floor_slope, lower_only.floor_slope);
        assert_eq!(partial.merit_db, lower_only.merit_db);
        assert!(partial.merit_db.unwrap() > 0.0, "{partial:?}");
        assert!(partial.uncertainty_db > lower_only.uncertainty_db);
    }

    #[test]
    fn offset_retune_separates_real_signal_from_lo_spur() {
        // Real station stays at 162.550 MHz after +50 kHz retune.
        assert!(!confirm_spur_offset_retune(
            162_550_000,
            50_000,
            &[162_550_100],
            1_000
        ));
        // Spur moves by +50 kHz with LO.
        assert!(confirm_spur_offset_retune(
            120_000_000,
            50_000,
            &[120_050_000],
            1_000
        ));
    }

    #[test]
    fn auto_gain_backs_off_on_clipping_and_steps_up_on_excess_headroom() {
        let gains = [0.0, 10.0, 20.0, 30.0, 40.0];
        let clipped = EpochQualityStats {
            sample_count: 100_000,
            adc_rail_count: 2_000,
            headroom_p999_db: 0.0,
        };
        assert_eq!(
            next_auto_gain(30.0, clipped, &gains),
            GainAction::AdjustTo(10.0)
        );
        let quiet = EpochQualityStats {
            sample_count: 100_000,
            adc_rail_count: 0,
            headroom_p999_db: 30.0,
        };
        assert_eq!(
            next_auto_gain(20.0, quiet, &gains),
            GainAction::AdjustTo(30.0)
        );
        let sweet = EpochQualityStats {
            sample_count: 100_000,
            adc_rail_count: 0,
            headroom_p999_db: 14.0,
        };
        assert_eq!(next_auto_gain(20.0, sweet, &gains), GainAction::Hold);
    }
}
