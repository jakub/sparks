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

/// The seven NOAA Weather Radio channels (162.400–162.550 MHz).
pub const NOAA_CHANNELS_HZ: [u64; 7] = [
    162_400_000,
    162_425_000,
    162_450_000,
    162_475_000,
    162_500_000,
    162_525_000,
    162_550_000,
];
/// Search half-width around a NOAA channel: ±37 ppm at 162 MHz.
pub const NOAA_SEARCH_HALF_BW_HZ: f64 = 6_000.0;
/// Least carrier SNR a NOAA channel needs: the search spans thousands of bins, and the largest
/// noise bin among them sits 10–15 dB over the floor.
pub const MIN_NOAA_SNR_DB: f32 = 20.0;
/// Two references agree when their estimates lie this close. Broadcast and NOAA transmitters
/// themselves sit a ppm or two off, so a tighter window splits honest references.
pub const REFERENCE_AGREEMENT_PPM: f64 = 3.0;
/// The largest clock error one reference may name on its own: a carrier estimate locked onto FM
/// deviation reads 30 ppm or more off.
pub const LONE_REFERENCE_MAX_PPM: f64 = 10.0;
/// Equally large clusters whose medians lie this close agree; one whose median is not nearer the
/// median of all estimates by this much does not win.
const CLUSTER_TIE_PPM: f64 = 0.5;
const PILOT_HZ: f64 = 19_000.0;
/// Least 19 kHz pilot SNR in the multiplex for a station to serve as a clock reference.
const MIN_PILOT_SNR_DB: f32 = 20.0;
/// Pilot phase is read once per this many multiplex samples (1 kHz at 240 kHz).
const PILOT_BLOCK: usize = 240;
/// Pilot blocks skipped at the start while the demodulator's filters fill.
const PILOT_SETTLE_BLOCKS: usize = 50;
const FM_CHANNEL_GRID_HZ: u64 = 100_000;
const FM_STATION_MIN_EXCESS_DB: f32 = 20.0;

/// Estimates the receiver's clock error from a broadcast FM station's 19 kHz stereo pilot at
/// `station_hz`. A station locks its pilot to a precise reference, and on an RTL-SDR one crystal
/// drives both the tuner LO and the ADC, so the pilot read against the ADC clock measures the same
/// error a carrier read against the LO does. `ppm` follows [`estimate_ppm_from_carrier`]: negative
/// when references read low, which is a fast crystal.
pub fn estimate_ppm_from_pilot(
    cu8: &[u8],
    sample_rate_hz: u32,
    center_freq_hz: u64,
    station_hz: u64,
) -> Option<PpmEstimate> {
    let offset_hz = station_hz as f64 - center_freq_hz as f64;
    let mut demod = crate::WfmMpxDemodulator::new(sample_rate_hz, offset_hz).ok()?;
    let mpx = demod.process_cu8(cu8);
    let snr_db = crate::pilot_19khz_snr_db(&mpx);
    if !snr_db.is_finite() || snr_db < MIN_PILOT_SNR_DB {
        return None;
    }
    let rate = f64::from(crate::WFM_MPX_RATE_HZ);
    let step = -std::f64::consts::TAU * PILOT_HZ / rate;
    let blocks: Vec<(f64, f64)> = mpx
        .as_chunks::<PILOT_BLOCK>()
        .0
        .iter()
        .enumerate()
        .map(|(b, chunk)| {
            chunk
                .iter()
                .enumerate()
                .fold((0.0, 0.0), |(re, im), (i, &x)| {
                    let (sin, cos) = (step * (b * PILOT_BLOCK + i) as f64).sin_cos();
                    (re + f64::from(x) * cos, im + f64::from(x) * sin)
                })
        })
        .collect();
    if blocks.len() < PILOT_SETTLE_BLOCKS + 100 {
        return None;
    }
    let mut phases = Vec::with_capacity(blocks.len());
    let mut unwrap = 0.0f64;
    let mut prev: Option<f64> = None;
    for &(re, im) in &blocks[PILOT_SETTLE_BLOCKS..] {
        let ph = im.atan2(re);
        if let Some(p) = prev {
            let mut d = ph - p;
            d -= std::f64::consts::TAU * (d / std::f64::consts::TAU).round();
            unwrap += d;
        }
        prev = Some(ph);
        phases.push(unwrap);
    }
    let dt = PILOT_BLOCK as f64 / rate;
    let n = phases.len() as f64;
    let t_mean = (n - 1.0) / 2.0 * dt;
    let p_mean = phases.iter().sum::<f64>() / n;
    let (mut stt, mut stp) = (0.0, 0.0);
    for (i, &p) in phases.iter().enumerate() {
        let t = i as f64 * dt - t_mean;
        stt += t * t;
        stp += t * (p - p_mean);
    }
    let slope = stp / stt;
    let resid = phases
        .iter()
        .enumerate()
        .map(|(i, &p)| {
            let r = p - p_mean - slope * (i as f64 * dt - t_mean);
            r * r
        })
        .sum::<f64>()
        / (n - 2.0);
    let pilot_offset_hz = slope / std::f64::consts::TAU;
    let ppm = pilot_offset_hz / PILOT_HZ * 1e6;
    let uncertainty_ppm = ((resid / stt).sqrt() / std::f64::consts::TAU / PILOT_HZ * 1e6).max(0.02);
    let offset_hz = ppm * 1e-6 * station_hz as f64;
    Some(PpmEstimate {
        nominal_freq_hz: station_hz,
        measured_freq_hz: station_hz as f64 + offset_hz,
        offset_hz,
        ppm,
        snr_db,
        uncertainty_ppm,
    })
}

/// Broadcast FM stations on the 100 kHz grid inside a capture, strongest first: channels at least
/// [`FM_STATION_MIN_EXCESS_DB`] over the capture's floor with room for a full WFM channel.
pub fn find_fm_stations(cu8: &[u8], sample_rate_hz: u32, center_freq_hz: u64) -> Vec<u64> {
    let fft_len = 8_192;
    let samples = cu8_to_complex(cu8);
    if samples.len() < fft_len * 2 {
        return Vec::new();
    }
    let psd = crate::welch_psd_dbfs(&samples, fft_len);
    let mut sorted = psd.clone();
    sorted.sort_by(f32::total_cmp);
    let floor = sorted[sorted.len() / 4];
    let fs = f64::from(sample_rate_hz);
    let bin_hz = fs / fft_len as f64;
    let room = fs / 2.0 - f64::from(crate::WFM_CHANNEL_HALF_WIDTH_HZ);
    let lo = center_freq_hz
        .saturating_sub(room as u64)
        .div_ceil(FM_CHANNEL_GRID_HZ);
    let hi = (center_freq_hz + room as u64) / FM_CHANNEL_GRID_HZ;
    let mut stations: Vec<(f32, u64)> = (lo..=hi)
        .map(|k| k * FM_CHANNEL_GRID_HZ)
        .filter(|&f| f.abs_diff(center_freq_hz) >= 20_000)
        .filter_map(|f| {
            let offset = f as f64 - center_freq_hz as f64;
            let centre_bin = (fft_len as f64 / 2.0 + offset / bin_hz).round() as isize;
            let half = (50_000.0 / bin_hz) as isize;
            let band: Vec<f32> = (centre_bin - half..=centre_bin + half)
                .filter_map(|b| usize::try_from(b).ok().and_then(|b| psd.get(b).copied()))
                .collect();
            let mut band = band;
            band.sort_by(f32::total_cmp);
            let level = *band.get(band.len() / 2)?;
            (level - floor >= FM_STATION_MIN_EXCESS_DB).then_some((level, f))
        })
        .collect();
    stations.sort_by(|a, b| b.0.total_cmp(&a.0));
    stations.into_iter().map(|(_, f)| f).collect()
}

/// Every NOAA channel inside a capture, away from its DC, that yields a carrier estimate at
/// [`MIN_NOAA_SNR_DB`] or better.
pub fn noaa_ppm_estimates(
    cu8: &[u8],
    sample_rate_hz: u32,
    center_freq_hz: u64,
) -> Vec<PpmEstimate> {
    NOAA_CHANNELS_HZ
        .iter()
        .filter(|&&f| f.abs_diff(center_freq_hz) as f64 > NOAA_SEARCH_HALF_BW_HZ + 5_000.0)
        .filter_map(|&f| {
            estimate_ppm_from_carrier(
                cu8,
                sample_rate_hz,
                center_freq_hz,
                f,
                NOAA_SEARCH_HALF_BW_HZ,
            )
        })
        .filter(|e| e.snr_db >= MIN_NOAA_SNR_DB)
        .collect()
}

/// One clock error from several references, or `None` when they do not agree. Transmitters are
/// not perfect references: a NOAA transmitter or a stereo generator can sit a few ppm off, and a
/// carrier estimate can lock onto FM deviation tens of ppm away. A cluster is a set of estimates
/// spanning at most [`REFERENCE_AGREEMENT_PPM`]. With two or more references, the largest cluster
/// must hold at least two estimates; among equally large clusters the one whose median lies
/// nearest the median of all estimates wins, and without a clear winner there is no result. The
/// winner's median is the result. A lone reference is taken only within
/// [`LONE_REFERENCE_MAX_PPM`].
pub fn combine_ppm_estimates(estimates: &[PpmEstimate]) -> Option<PpmEstimate> {
    let mut usable: Vec<&PpmEstimate> = estimates
        .iter()
        .filter(|e| e.ppm.is_finite() && e.uncertainty_ppm.is_finite())
        .collect();
    usable.sort_by(|a, b| a.ppm.total_cmp(&b.ppm));
    if let [lone] = usable[..] {
        return (lone.ppm.abs() <= LONE_REFERENCE_MAX_PPM).then_some(*lone);
    }
    let median = |sorted: &[&PpmEstimate]| {
        let mid = sorted.len() / 2;
        if sorted.len() % 2 == 1 {
            sorted[mid].ppm
        } else {
            (sorted[mid - 1].ppm + sorted[mid].ppm) / 2.0
        }
    };
    let clusters: Vec<&[&PpmEstimate]> = (0..usable.len())
        .map(|lo| {
            let hi = usable[lo..]
                .iter()
                .take_while(|e| e.ppm - usable[lo].ppm <= REFERENCE_AGREEMENT_PPM)
                .count();
            &usable[lo..lo + hi]
        })
        .collect();
    let largest = clusters.iter().map(|c| c.len()).max()?;
    if largest < 2 {
        return None;
    }
    let overall = median(&usable);
    let mut candidates: Vec<(&[&PpmEstimate], f64)> = clusters
        .into_iter()
        .filter(|c| c.len() == largest)
        .map(|c| (c, median(c)))
        .collect();
    candidates.sort_by(|a, b| (a.1 - overall).abs().total_cmp(&(b.1 - overall).abs()));
    let (cluster, ppm) = candidates[0];
    let contested = candidates[1..].iter().any(|&(_, rival)| {
        (rival - ppm).abs() >= CLUSTER_TIE_PPM
            && (rival - overall).abs() - (ppm - overall).abs() < CLUSTER_TIE_PPM
    });
    if contested {
        return None;
    }
    let spread = cluster[largest - 1].ppm - cluster[0].ppm;
    let best = cluster
        .iter()
        .min_by(|a, b| a.uncertainty_ppm.total_cmp(&b.uncertainty_ppm))?;
    Some(PpmEstimate {
        ppm,
        uncertainty_ppm: (spread / 2.0).max(best.uncertainty_ppm),
        ..**best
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

    /// cu8 IQ from a receiver whose one crystal runs `clock_ppm` fast: the LO sits that much high
    /// and the ADC samples that much faster. `carriers` are `(rf_hz, dbfs)` unmodulated carriers;
    /// `station` is a broadcast FM station at that RF with a 19 kHz pilot and a 1 kHz tone.
    fn clocked_capture(
        clock_ppm: f64,
        center_hz: u64,
        rate: u32,
        secs: f64,
        carriers: &[(u64, f32)],
        station: Option<u64>,
    ) -> Vec<u8> {
        use std::f64::consts::TAU;
        let k = 1.0 + clock_ppm * 1e-6;
        let fs = f64::from(rate) * k;
        let lo = center_hz as f64 * k;
        let n = (f64::from(rate) * secs) as usize;
        let mut seed = 0x2545_F491_4F6C_DD1Du64;
        let mut noise = || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            ((seed >> 11) as f64 / (1u64 << 53) as f64 - 0.5) * 0.02
        };
        let mut fm_phase = 0.0f64;
        let mut out = Vec::with_capacity(n * 2);
        for i in 0..n {
            let t = i as f64 / fs;
            let (mut re, mut im) = (noise(), noise());
            for &(rf, dbfs) in carriers {
                let a = 10f64.powf(f64::from(dbfs) / 20.0);
                let ph = TAU * (rf as f64 - lo) * t;
                re += a * ph.cos();
                im += a * ph.sin();
            }
            if let Some(rf) = station {
                let dev =
                    45_000.0 * (TAU * 1_000.0 * t).sin() + 7_500.0 * (TAU * 19_000.0 * t).sin();
                fm_phase += TAU * (rf as f64 - lo + dev) / fs;
                re += 0.5 * fm_phase.cos();
                im += 0.5 * fm_phase.sin();
            }
            out.push((re * 127.5 + 127.5).round().clamp(0.0, 255.0) as u8);
            out.push((im * 127.5 + 127.5).round().clamp(0.0, 255.0) as u8);
        }
        out
    }

    #[test]
    fn a_pilot_and_a_carrier_read_the_same_clock_error() {
        let rate = 2_400_000;
        for clock_ppm in [1.5, -2.0] {
            let fm = clocked_capture(clock_ppm, 98_700_000, rate, 1.0, &[], Some(97_900_000));
            let stations = find_fm_stations(&fm, rate, 98_700_000);
            assert_eq!(stations, vec![97_900_000]);
            let pilot = estimate_ppm_from_pilot(&fm, rate, 98_700_000, 97_900_000).unwrap();
            let wx = clocked_capture(
                clock_ppm,
                162_300_000,
                rate,
                0.6,
                &[(162_400_000, -20.0)],
                None,
            );
            let carrier = noaa_ppm_estimates(&wx, rate, 162_300_000);
            assert_eq!(carrier.len(), 1, "{carrier:?}");
            for (name, est) in [("pilot", pilot), ("carrier", carrier[0])] {
                assert!(
                    (est.ppm + clock_ppm).abs() < 0.2,
                    "{name}: read {:+.3} ppm from a crystal {clock_ppm:+} ppm fast",
                    est.ppm
                );
            }
        }
    }

    fn estimate(ppm: f64, uncertainty_ppm: f64) -> PpmEstimate {
        PpmEstimate {
            nominal_freq_hz: 162_550_000,
            measured_freq_hz: 162_550_000.0 * (1.0 + ppm * 1e-6),
            offset_hz: 162.55 * ppm,
            ppm,
            snr_db: 30.0,
            uncertainty_ppm,
        }
    }

    #[test]
    fn references_that_disagree_give_no_clock_error() {
        let lone = combine_ppm_estimates(&[estimate(-1.2, 0.05)]).unwrap();
        assert_eq!(lone.ppm, -1.2);
        assert!(combine_ppm_estimates(&[]).is_none());
        let pair = combine_ppm_estimates(&[estimate(-1.2, 0.05), estimate(1.26, 0.07)]).unwrap();
        assert!((pair.ppm - 0.03).abs() < 1e-9, "{pair:?}");
        assert!(
            combine_ppm_estimates(&[estimate(-1.2, 0.05), estimate(9.0, 0.05)]).is_none(),
            "two references that disagree name no clock error"
        );
        assert!(
            combine_ppm_estimates(&[-1.0, -0.5, 8.0, 8.5].map(|p| estimate(p, 0.05))).is_none(),
            "two equal clusters tie"
        );
        let spread = [-0.9, 0.0, 0.9, 5.0, 9.0].map(|ppm| estimate(ppm, 0.05));
        assert_eq!(combine_ppm_estimates(&spread).unwrap().ppm, 0.0);
    }

    #[test]
    fn a_lone_reference_names_the_clock_only_within_ten_ppm() {
        assert_eq!(
            combine_ppm_estimates(&[estimate(9.5, 0.05)]).map(|e| e.ppm),
            Some(9.5)
        );
        assert_eq!(
            combine_ppm_estimates(&[estimate(-9.5, 0.05)]).map(|e| e.ppm),
            Some(-9.5)
        );
        for deviation_lock in [35.21, -34.22, 10.5] {
            assert!(
                combine_ppm_estimates(&[estimate(deviation_lock, 0.05)]).is_none(),
                "a lone {deviation_lock:+} ppm reading is no clock error"
            );
        }
    }

    #[test]
    fn equally_large_clusters_yield_to_the_one_nearest_the_median_of_all() {
        for readings in [[-2.0, 0.0, 2.0], [-3.0, 0.0, 3.0], [-2.0, 0.0, 2.1]] {
            assert!(
                combine_ppm_estimates(&readings.map(|p| estimate(p, 0.05))).is_none(),
                "{readings:?}: the tied clusters straddle the median of all"
            );
        }
        // Clusters [-2, 0] and [0, 2] tie at two readings; the median of all five is 2.0, so
        // [0, 2] is nearer and its median, 1.0, names the clock.
        let readings = [-2.0, 0.0, 2.0, 12.0, 20.0].map(|p| estimate(p, 0.05));
        assert_eq!(combine_ppm_estimates(&readings).map(|e| e.ppm), Some(1.0));
        // Clusters [-2, 1, 1] and [1, 1, 4] tie at three readings and share their median.
        let readings = [-2.0, 1.0, 1.0, 4.0].map(|p| estimate(p, 0.05));
        assert_eq!(combine_ppm_estimates(&readings).map(|e| e.ppm), Some(1.0));
    }

    #[test]
    fn live_references_with_fm_deviation_locks_still_name_the_clock() {
        // Readings logged by phx-v4-01 and phx-pi-vhf-01 on 2026-12-10: two NOAA estimates
        // locked onto voice deviation (+/-34 ppm) and two FM pilots read 10-15 ppm off.
        let v4 = [1.09, 35.21, -1.35, -13.56, -0.73, 1.24].map(|p| estimate(p, 0.05));
        let v4 = combine_ppm_estimates(&v4).unwrap();
        assert!(v4.ppm.abs() < 1.0, "{v4:?}");
        let vhf = [0.28, -34.22, 33.9, -0.67, -14.96, -10.26].map(|p| estimate(p, 0.05));
        let vhf = combine_ppm_estimates(&vhf).unwrap();
        assert!(vhf.ppm.abs() < 1.0, "{vhf:?}");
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
