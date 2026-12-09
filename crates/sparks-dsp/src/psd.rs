use std::f64::consts::TAU;
use std::sync::Arc;

use rustfft::{Fft, FftPlanner};
use serde::{Deserialize, Serialize};
use sparks_proto::pb;

use crate::{Complex32, DcBlocker, adc_clip_pct};

pub const PSD_FFT_LEN: usize = 4096;
pub const PSD_TILE_BINS: usize = 256;
pub const DEFAULT_OCCUPANCY_THRESHOLD_DB: f32 = 10.0;
/// Minimum half-width around the tuned center frequency masked as RTL-SDR DC leakage.
pub const DC_MASK_HALF_HZ: u64 = 5_000;
/// Default OS-CFAR guard and reference window sizes on a 4096-point PSD.
pub const OS_CFAR_GUARD_BINS: usize = 8;
pub const OS_CFAR_REF_BINS: usize = 96;
pub const OS_CFAR_RANK: f64 = 0.35;
/// Short-term max-hold window for burst detection (~30 ms at 2.4 MS/s).
pub const BURST_WINDOW_MS: f64 = 30.0;
pub const DEFAULT_BURST_THRESHOLD_DB: f32 = 10.0;
const POWER_FLOOR: f64 = 1e-20;

/// Half-width around DC masked in peak detection, occupancy, and feature extraction.
pub fn dc_mask_half_hz(sample_rate_hz: u32, fft_len: usize) -> u64 {
    if sample_rate_hz == 0 || fft_len == 0 {
        return DC_MASK_HALF_HZ;
    }
    let three_bins = (3.0 * f64::from(sample_rate_hz) / fft_len as f64).ceil() as u64;
    DC_MASK_HALF_HZ.max(three_bins)
}

/// True when `freq_hz` lies inside the receiver's DC notch around `center_freq_hz`.
pub fn is_dc_bin_freq(
    freq_hz: u64,
    center_freq_hz: u64,
    sample_rate_hz: u32,
    fft_len: usize,
) -> bool {
    freq_hz.abs_diff(center_freq_hz) <= dc_mask_half_hz(sample_rate_hz, fft_len)
}

fn to_db(power: f64) -> f32 {
    (10.0 * (power + POWER_FLOOR).log10()) as f32
}

fn percentile_sorted(sorted: &[f32], p: f64) -> f32 {
    sorted[((sorted.len() - 1) as f64 * p).round() as usize]
}

/// Hann-windowed FFT producing fftshifted power, scaled so a full-scale complex tone integrates to
/// the window's equivalent noise bandwidth (1.5 bins) and noise reads as dBFS per bin.
pub(crate) struct HannFft {
    fft: Arc<dyn Fft<f32>>,
    window: Vec<f32>,
    norm: f64,
    buf: Vec<Complex32>,
}

impl HannFft {
    pub(crate) fn new(len: usize) -> Self {
        let window: Vec<f32> = (0..len)
            .map(|n| (0.5 - 0.5 * (TAU * n as f64 / len as f64).cos()) as f32)
            .collect();
        let sum: f64 = window.iter().map(|&w| f64::from(w)).sum();
        Self {
            fft: FftPlanner::new().plan_fft_forward(len),
            window,
            norm: 1.0 / (sum * sum),
            buf: vec![Complex32::default(); len],
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.window.len()
    }

    /// `frame` may be shorter than the FFT; the remainder is zero-padded and windowed over the
    /// actual sample count with noise-bandwidth-matched scaling so short slices keep consistent
    /// dBFS/bin floors.
    pub(crate) fn power_shifted(&mut self, frame: &[Complex32], out: &mut [f64]) {
        let n = self.len();
        let used = frame.len().min(n);
        let scale = if used == n || used == 0 {
            for (i, slot) in self.buf.iter_mut().enumerate() {
                *slot = frame
                    .get(i)
                    .map_or(Complex32::default(), |s| s * self.window[i]);
            }
            self.norm
        } else {
            let mut sum_sq = 0.0f64;
            for (i, slot) in self.buf.iter_mut().enumerate() {
                if i < used {
                    let w = (0.5 - 0.5 * (TAU * i as f64 / used as f64).cos()) as f32;
                    sum_sq += f64::from(w) * f64::from(w);
                    *slot = frame[i] * w;
                } else {
                    *slot = Complex32::default();
                }
            }
            if sum_sq > 0.0 {
                1.5 / (n as f64 * sum_sq)
            } else {
                self.norm
            }
        };
        self.fft.process(&mut self.buf);
        for (i, o) in out.iter_mut().enumerate().take(n) {
            *o = f64::from(self.buf[(i + n / 2) % n].norm_sqr()) * scale;
        }
    }
}

/// 50%-overlap Welch average, fftshifted, in dBFS per bin.
pub fn welch_psd_dbfs(samples: &[Complex32], fft_len: usize) -> Vec<f32> {
    let mut fft = HannFft::new(fft_len);
    let hop = (fft_len / 2).max(1);
    let mut frame_power = vec![0.0; fft_len];
    let mut acc = vec![0.0; fft_len];
    let mut frames = 0usize;
    let mut start = 0usize;
    loop {
        let end = (start + fft_len).min(samples.len());
        fft.power_shifted(&samples[start..end], &mut frame_power);
        acc.iter_mut().zip(&frame_power).for_each(|(a, p)| *a += p);
        frames += 1;
        start += hop;
        if start + fft_len > samples.len() {
            break;
        }
    }
    acc.iter().map(|&p| to_db(p / frames as f64)).collect()
}

/// Quantile of the spectrum that [`noise_floor_dbfs`] reports.
pub(crate) const NOISE_FLOOR_PERCENTILE: f64 = 0.25;

/// 25th percentile of the inner 80% of the band, which excludes the anti-alias roll-off edges.
pub fn noise_floor_dbfs(spectrum_dbfs: &[f32]) -> f32 {
    if spectrum_dbfs.is_empty() {
        return f32::NEG_INFINITY;
    }
    let n = spectrum_dbfs.len();
    let edge = n / 10;
    let mut inner: Vec<f32> = spectrum_dbfs[edge..n - edge].to_vec();
    if inner.is_empty() {
        inner = spectrum_dbfs.to_vec();
    }
    inner.sort_by(f32::total_cmp);
    percentile_sorted(&inner, NOISE_FLOOR_PERCENTILE)
}

/// Per-bin Order-Statistic CFAR local noise floor (dBFS/bin). Skips guard bins around each cell
/// and excludes the DC spike bins around `n / 2` from the reference set so DC leakage never biases
/// nearby bins.
pub fn os_cfar_floor_dbfs(
    spectrum_dbfs: &[f32],
    guard_bins: usize,
    ref_bins: usize,
    rank_fraction: f64,
) -> Vec<f32> {
    let n = spectrum_dbfs.len();
    if n == 0 {
        return Vec::new();
    }
    if n < 8 || ref_bins == 0 {
        let scalar = noise_floor_dbfs(spectrum_dbfs);
        return vec![scalar; n];
    }
    let dc = n / 2;
    let dc_half = 3usize;
    let rank = rank_fraction.clamp(0.05, 0.95);
    let mut out = vec![0.0f32; n];
    let mut scratch = Vec::with_capacity(ref_bins * 2);

    // Evaluate CFAR on a stride of 4 bins and linearly interpolate between anchor points.
    // A 96-bin reference window varies smoothly over 4 bins, and this keeps debug runs <1 ms.
    let stride = if n >= 256 { 4 } else { 1 };
    let mut anchors: Vec<(usize, f32)> = Vec::with_capacity(n / stride + 2);
    let mut idx = 0usize;
    loop {
        scratch.clear();
        let left_end = idx.saturating_sub(guard_bins);
        let left_start = left_end.saturating_sub(ref_bins);
        for (k, &v) in spectrum_dbfs
            .iter()
            .enumerate()
            .take(left_end)
            .skip(left_start)
        {
            if k.abs_diff(dc) > dc_half && v.is_finite() {
                scratch.push(v);
            }
        }
        let right_start = (idx + guard_bins + 1).min(n);
        let right_end = (right_start + ref_bins).min(n);
        for (k, &v) in spectrum_dbfs
            .iter()
            .enumerate()
            .take(right_end)
            .skip(right_start)
        {
            if k.abs_diff(dc) > dc_half && v.is_finite() {
                scratch.push(v);
            }
        }
        let floor = if scratch.is_empty() {
            noise_floor_dbfs(spectrum_dbfs)
        } else {
            let k = ((scratch.len() - 1) as f64 * rank).round() as usize;
            *scratch.select_nth_unstable_by(k, f32::total_cmp).1
        };
        anchors.push((idx, floor));
        if idx == n - 1 {
            break;
        }
        idx = (idx + stride).min(n - 1);
    }

    for pair in anchors.windows(2) {
        let (i0, f0) = pair[0];
        let (i1, f1) = pair[1];
        let span = (i1 - i0).max(1) as f32;
        for (j, slot) in out.iter_mut().enumerate().take(i1 + 1).skip(i0) {
            let t = (j - i0) as f32 / span;
            *slot = f0 + t * (f1 - f0);
        }
    }
    if let Some(&(last_i, last_f)) = anchors.last() {
        for slot in out.iter_mut().skip(last_i) {
            *slot = last_f;
        }
    }
    out
}

/// Short-term or steady RF detection extracted from 20–50 ms max-hold PSD frames.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RfHit {
    pub freq_hz: u64,
    pub bw_hz: u32,
    pub peak_power_dbfs: f32,
    pub snr_db: f32,
    pub start_offset_ms: u32,
    pub duration_ms: u32,
    pub duty_cycle: f32,
    pub is_burst: bool,
    /// True when the emitter is a razor-thin, 100%-duty, constant-amplitude unmodulated carrier
    /// (typical USB-clock or LO birdie).
    pub is_static_spur: bool,
}

#[derive(Debug, Clone)]
struct BurstSlicePeak {
    slice_idx: usize,
    bin: usize,
    power_dbfs: f32,
    snr_db: f32,
    bw_bins: usize,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PsdSummary {
    pub tile: pb::PsdTile,
    pub noise_floor_dbfs: f32,
    pub adc_clip_pct: f32,
    /// Welch-averaged spectrum at full FFT resolution, fftshifted (lowest frequency first).
    pub spectrum_dbfs: Vec<f32>,
    /// Per-bin OS-CFAR local noise floor at full FFT resolution, fftshifted.
    pub floor_dbfs: Vec<f32>,
    /// Max-hold spectrum across short (~30 ms) windows at full FFT resolution, fftshifted.
    pub max_hold_dbfs: Vec<f32>,
    /// Burst and steady RF detections observed during this tile window (DC excluded).
    pub rf_hits: Vec<RfHit>,
    pub fft_bin_width_hz: f64,
    pub sample_rate_hz: u32,
    pub center_freq_hz: u64,
    pub tune_epoch_id: u64,
}

/// Accumulates `cu8` IQ into a packed 256-bin [`pb::PsdTile`]. Independent of the demod path.
///
/// Applies a streaming DC blocker at IQ ingress, computes a per-bin OS-CFAR local noise floor,
/// and runs a ~30 ms max-hold burst tracker alongside the Welch average.
pub struct PsdTileBuilder {
    sample_rate_hz: u32,
    center_freq_hz: u64,
    gain_db: f32,
    tune_epoch_id: u64,
    occupancy_threshold_db: f32,
    burst_threshold_db: f32,
    dc_blocker: DcBlocker,
    fft: HannFft,
    pending: Vec<Complex32>,
    frame_power: Vec<f64>,
    mean_power: Vec<f64>,
    slice_power: Vec<f64>,
    slice_frames: usize,
    slice_target_frames: usize,
    slice_count: usize,
    max_hold_power: Vec<f64>,
    slice_peaks: Vec<BurstSlicePeak>,
    tile_frames_db: Vec<f32>,
    frames: usize,
    samples: u64,
    clipped_bytes: f64,
    total_bytes: u64,
}

impl PsdTileBuilder {
    pub fn new(sample_rate_hz: u32, center_freq_hz: u64, gain_db: f32) -> Self {
        let hop = (PSD_FFT_LEN / 2) as f64;
        let frames_per_slice = if sample_rate_hz > 0 {
            ((f64::from(sample_rate_hz) * (BURST_WINDOW_MS / 1000.0)) / hop)
                .round()
                .clamp(4.0, 128.0) as usize
        } else {
            16
        };
        Self {
            sample_rate_hz,
            center_freq_hz,
            gain_db,
            tune_epoch_id: 0,
            occupancy_threshold_db: DEFAULT_OCCUPANCY_THRESHOLD_DB,
            burst_threshold_db: DEFAULT_BURST_THRESHOLD_DB,
            dc_blocker: DcBlocker::default(),
            fft: HannFft::new(PSD_FFT_LEN),
            pending: Vec::new(),
            frame_power: vec![0.0; PSD_FFT_LEN],
            mean_power: vec![0.0; PSD_FFT_LEN],
            slice_power: vec![0.0; PSD_FFT_LEN],
            slice_frames: 0,
            slice_target_frames: frames_per_slice,
            slice_count: 0,
            max_hold_power: vec![0.0; PSD_FFT_LEN],
            slice_peaks: Vec::new(),
            tile_frames_db: Vec::new(),
            frames: 0,
            samples: 0,
            clipped_bytes: 0.0,
            total_bytes: 0,
        }
    }

    pub fn with_tune_epoch(mut self, tune_epoch_id: u64) -> Self {
        self.tune_epoch_id = tune_epoch_id;
        self
    }

    pub fn with_occupancy_threshold_db(mut self, threshold_db: f32) -> Self {
        self.occupancy_threshold_db = threshold_db;
        self
    }

    pub fn with_burst_threshold_db(mut self, threshold_db: f32) -> Self {
        self.burst_threshold_db = threshold_db;
        self
    }

    pub fn push_cu8(&mut self, cu8: &[u8]) {
        self.clipped_bytes += f64::from(adc_clip_pct(cu8)) * cu8.len() as f64 / 100.0;
        self.total_bytes += cu8.len() as u64;
        self.samples += cu8.len() as u64 / 2;
        let mut samples = crate::cu8_to_complex(cu8);
        if self.dc_blocker.is_seeded() {
            self.dc_blocker.process_in_place(&mut samples);
            self.pending.extend(samples);
        } else {
            self.pending.extend(samples);
            if self.pending.len() >= PSD_FFT_LEN {
                let (mut sum_re, mut sum_im) = (0.0f64, 0.0f64);
                for s in &self.pending[..PSD_FFT_LEN] {
                    sum_re += f64::from(s.re);
                    sum_im += f64::from(s.im);
                }
                let inv = 1.0 / PSD_FFT_LEN as f64;
                self.dc_blocker
                    .seed(Complex32::new((sum_re * inv) as f32, (sum_im * inv) as f32));
                self.dc_blocker.process_in_place(&mut self.pending);
            }
        }
        let hop = PSD_FFT_LEN / 2;
        let mut start = 0;
        while start + PSD_FFT_LEN <= self.pending.len() {
            let frame = self.pending[start..start + PSD_FFT_LEN].to_vec();
            self.add_frame(&frame);
            start += hop;
        }
        self.pending.drain(..start);
    }

    fn flush_burst_slice(&mut self) {
        if self.slice_frames == 0 {
            return;
        }
        let inv = 1.0 / self.slice_frames as f64;
        let mut slice_db = vec![0.0f32; PSD_FFT_LEN];
        for (i, slot) in slice_db.iter_mut().enumerate().take(PSD_FFT_LEN) {
            let p = self.slice_power[i] * inv;
            if p > self.max_hold_power[i] {
                self.max_hold_power[i] = p;
            }
            *slot = to_db(p);
            self.slice_power[i] = 0.0;
        }
        let floor = os_cfar_floor_dbfs(
            &slice_db,
            OS_CFAR_GUARD_BINS,
            OS_CFAR_REF_BINS,
            OS_CFAR_RANK,
        );
        let slice_idx = self.slice_count;
        let edge = PSD_FFT_LEN / 12;
        let n = PSD_FFT_LEN;
        // Maintain constant false-alarm rate across sample rates: low-rate slices average fewer
        // Welch frames and therefore have heavier Rayleigh/Gamma tails above the OS-CFAR floor.
        let dof_margin_db = if self.slice_frames >= 24 {
            0.0
        } else {
            (18.0 / (self.slice_frames.max(1) as f32).sqrt() - 3.67).max(0.0)
        };
        let eff_threshold_db = self.burst_threshold_db + dof_margin_db;
        let mut candidates: Vec<(usize, f32, f32)> = Vec::new();
        for i in edge..(n - edge) {
            let snr = slice_db[i] - floor[i];
            if snr >= eff_threshold_db
                && slice_db[i] >= slice_db[i - 1]
                && slice_db[i] > slice_db[i + 1]
                && !is_dc_bin_freq(
                    bin_freq_hz(self.center_freq_hz, i, n, self.sample_rate_hz),
                    self.center_freq_hz,
                    self.sample_rate_hz,
                    n,
                )
            {
                candidates.push((i, slice_db[i], snr));
            }
        }
        candidates.sort_by(|a, b| b.2.total_cmp(&a.2));
        let mut picked: Vec<usize> = Vec::new();
        for (bin, power_dbfs, snr_db) in candidates {
            if picked.iter().all(|&p| p.abs_diff(bin) >= 6) {
                picked.push(bin);
                let cut = (power_dbfs - 6.0).max(floor[bin] + 3.0);
                let mut lo = bin;
                while lo > 0 && slice_db[lo - 1] >= cut && bin - (lo - 1) <= 128 {
                    lo -= 1;
                }
                let mut hi = bin;
                while hi + 1 < n && slice_db[hi + 1] >= cut && (hi + 1) - bin <= 128 {
                    hi += 1;
                }
                self.slice_peaks.push(BurstSlicePeak {
                    slice_idx,
                    bin,
                    power_dbfs,
                    snr_db,
                    bw_bins: hi - lo + 1,
                });
                if picked.len() >= 16 {
                    break;
                }
            }
        }
        self.slice_frames = 0;
        self.slice_count += 1;
    }

    fn add_frame(&mut self, frame: &[Complex32]) {
        self.fft.power_shifted(frame, &mut self.frame_power);
        self.mean_power
            .iter_mut()
            .zip(&self.frame_power)
            .for_each(|(m, p)| *m += p);
        self.slice_power
            .iter_mut()
            .zip(&self.frame_power)
            .for_each(|(s, p)| *s += p);
        self.slice_frames += 1;
        if self.slice_frames >= self.slice_target_frames {
            self.flush_burst_slice();
        }
        let per_tile = PSD_FFT_LEN / PSD_TILE_BINS;
        self.tile_frames_db.extend(
            self.frame_power
                .chunks_exact(per_tile)
                .map(|bins| to_db(bins.iter().sum::<f64>() / per_tile as f64)),
        );
        self.frames += 1;
    }

    fn build_rf_hits(&self, spectrum_dbfs: &[f32], floor_dbfs: &[f32]) -> Vec<RfHit> {
        if self.slice_count == 0 || self.slice_peaks.is_empty() || self.sample_rate_hz == 0 {
            return Vec::new();
        }
        let bin_hz = f64::from(self.sample_rate_hz) / PSD_FFT_LEN as f64;
        let slice_ms = (self.slice_target_frames as f64 * (PSD_FFT_LEN / 2) as f64 * 1000.0
            / f64::from(self.sample_rate_hz))
        .max(1.0);

        // Cluster peaks by bin proximity (±4 bins) and split into contiguous time runs (gap <= 2 slices).
        #[derive(Debug)]
        struct Cluster {
            bin_sum: f64,
            count: usize,
            first_slice: usize,
            last_slice: usize,
            slices: Vec<(usize, f32, f32, usize)>,
        }
        let mut freq_groups: Vec<Cluster> = Vec::new();
        for p in &self.slice_peaks {
            let matched = freq_groups
                .iter_mut()
                .find(|g| ((g.bin_sum / g.count as f64) - p.bin as f64).abs() <= 4.0);
            if let Some(g) = matched {
                g.bin_sum += p.bin as f64;
                g.count += 1;
                g.first_slice = g.first_slice.min(p.slice_idx);
                g.last_slice = g.last_slice.max(p.slice_idx);
                g.slices
                    .push((p.slice_idx, p.power_dbfs, p.snr_db, p.bw_bins));
            } else {
                freq_groups.push(Cluster {
                    bin_sum: p.bin as f64,
                    count: 1,
                    first_slice: p.slice_idx,
                    last_slice: p.slice_idx,
                    slices: vec![(p.slice_idx, p.power_dbfs, p.snr_db, p.bw_bins)],
                });
            }
        }

        let mut hits = Vec::new();
        for g in freq_groups {
            let center_bin = (g.bin_sum / g.count as f64).round() as usize;
            let freq_hz = bin_freq_hz(
                self.center_freq_hz,
                center_bin,
                PSD_FFT_LEN,
                self.sample_rate_hz,
            );
            if is_dc_bin_freq(
                freq_hz,
                self.center_freq_hz,
                self.sample_rate_hz,
                PSD_FFT_LEN,
            ) {
                continue;
            }
            let total_slices = self.slice_count.max(1);
            let mut unique_slices: Vec<usize> = g.slices.iter().map(|s| s.0).collect();
            unique_slices.sort_unstable();
            unique_slices.dedup();
            let duty_cycle = unique_slices.len() as f32 / total_slices as f32;

            let mean_power =
                g.slices.iter().map(|s| f64::from(s.1)).sum::<f64>() / g.slices.len() as f64;
            let var_power = g
                .slices
                .iter()
                .map(|s| {
                    let d = f64::from(s.1) - mean_power;
                    d * d
                })
                .sum::<f64>()
                / g.slices.len() as f64;
            let power_std_db = var_power.sqrt();

            // Measure 6 dB bandwidth on the Welch mean spectrum around center_bin as well.
            let local_peak = spectrum_dbfs[center_bin];
            let local_floor = floor_dbfs[center_bin];
            let cut = (local_peak - 6.0).max(local_floor + 3.0);
            let mut lo = center_bin;
            while lo > 0 && spectrum_dbfs[lo - 1] >= cut && center_bin - (lo - 1) <= 128 {
                lo -= 1;
            }
            let mut hi = center_bin;
            while hi + 1 < PSD_FFT_LEN
                && spectrum_dbfs[hi + 1] >= cut
                && (hi + 1) - center_bin <= 128
            {
                hi += 1;
            }
            let welch_bw_bins = hi - lo + 1;
            let max_slice_bw_bins = g.slices.iter().map(|s| s.3).max().unwrap_or(1);
            let bw_bins = if duty_cycle >= 0.8 {
                welch_bw_bins
            } else {
                max_slice_bw_bins
            };
            let bw_hz = ((bw_bins as f64) * bin_hz).round() as u32;

            // A razor-thin (<= 3 FFT bins / ~1.8 kHz), steady (>= 85% duty), constant-amplitude
            // (< 1.5 dB std across slices) carrier with >= 4 slices is an unmodulated spur/birdie.
            let is_static_spur = total_slices >= 4
                && duty_cycle >= 0.85
                && welch_bw_bins <= 3
                && bw_hz <= 2_200
                && power_std_db < 1.5;

            if duty_cycle >= 0.80 {
                let peak_power = g
                    .slices
                    .iter()
                    .map(|s| s.1)
                    .fold(f32::NEG_INFINITY, f32::max);
                let peak_snr = g
                    .slices
                    .iter()
                    .map(|s| s.2)
                    .fold(f32::NEG_INFINITY, f32::max);
                let duration_ms =
                    (((g.last_slice - g.first_slice + 1) as f64) * slice_ms).round() as u32;
                hits.push(RfHit {
                    freq_hz,
                    bw_hz,
                    peak_power_dbfs: peak_power,
                    snr_db: peak_snr,
                    start_offset_ms: (g.first_slice as f64 * slice_ms).round() as u32,
                    duration_ms,
                    duty_cycle,
                    is_burst: false,
                    is_static_spur,
                });
            } else {
                // Split into individual burst runs (allow 1-slice gap inside a burst).
                let mut sorted = g.slices;
                sorted.sort_by_key(|s| s.0);
                let mut run_start = sorted[0].0;
                let mut run_end = sorted[0].0;
                let mut run_peak = sorted[0].1;
                let mut run_snr = sorted[0].2;
                let mut run_bw = sorted[0].3;
                for &(idx, pow, snr, bw) in sorted.iter().skip(1) {
                    if idx <= run_end + 2 {
                        run_end = run_end.max(idx);
                        run_peak = run_peak.max(pow);
                        run_snr = run_snr.max(snr);
                        run_bw = run_bw.max(bw);
                    } else {
                        hits.push(RfHit {
                            freq_hz,
                            bw_hz: ((run_bw as f64) * bin_hz).round() as u32,
                            peak_power_dbfs: run_peak,
                            snr_db: run_snr,
                            start_offset_ms: (run_start as f64 * slice_ms).round() as u32,
                            duration_ms: (((run_end - run_start + 1) as f64) * slice_ms).round()
                                as u32,
                            duty_cycle,
                            is_burst: true,
                            is_static_spur: false,
                        });
                        run_start = idx;
                        run_end = idx;
                        run_peak = pow;
                        run_snr = snr;
                        run_bw = bw;
                    }
                }
                hits.push(RfHit {
                    freq_hz,
                    bw_hz: ((run_bw as f64) * bin_hz).round() as u32,
                    peak_power_dbfs: run_peak,
                    snr_db: run_snr,
                    start_offset_ms: (run_start as f64 * slice_ms).round() as u32,
                    duration_ms: (((run_end - run_start + 1) as f64) * slice_ms).round() as u32,
                    duty_cycle,
                    is_burst: true,
                    is_static_spur: false,
                });
            }
        }
        hits.sort_by(|a, b| {
            a.freq_hz
                .cmp(&b.freq_hz)
                .then(a.start_offset_ms.cmp(&b.start_offset_ms))
        });
        hits
    }

    pub fn finish(mut self) -> PsdSummary {
        if self.frames == 0 {
            let frame = std::mem::take(&mut self.pending);
            self.add_frame(&frame);
        }
        if self.slice_frames > 0 {
            self.flush_burst_slice();
        }
        let frames = self.frames;
        let spectrum_dbfs: Vec<f32> = self
            .mean_power
            .iter()
            .map(|&p| to_db(p / frames as f64))
            .collect();
        let floor_dbfs = os_cfar_floor_dbfs(
            &spectrum_dbfs,
            OS_CFAR_GUARD_BINS,
            OS_CFAR_REF_BINS,
            OS_CFAR_RANK,
        );
        let max_hold_dbfs: Vec<f32> = self.max_hold_power.iter().map(|&p| to_db(p)).collect();
        let noise_floor = noise_floor_dbfs(&spectrum_dbfs);
        let rf_hits = self.build_rf_hits(&spectrum_dbfs, &floor_dbfs);

        let mut tile = pb::PsdTile {
            center_freq_hz: self.center_freq_hz,
            bin_width_hz: self.sample_rate_hz / PSD_TILE_BINS as u32,
            observed_secs: ((self.samples as f64 / f64::from(self.sample_rate_hz)).round() as u32)
                .max(u32::from(self.samples > 0)),
            gain_db: self.gain_db,
            tune_epoch_id: self.tune_epoch_id,
            ..Default::default()
        };
        let per_tile = PSD_FFT_LEN / PSD_TILE_BINS;
        let mut column = Vec::with_capacity(frames);
        for bin in 0..PSD_TILE_BINS {
            column.clear();
            column.extend((0..frames).map(|f| self.tile_frames_db[f * PSD_TILE_BINS + bin]));
            let tile_floor = {
                let mut f_bins: Vec<f32> =
                    floor_dbfs[bin * per_tile..(bin + 1) * per_tile].to_vec();
                f_bins.sort_by(f32::total_cmp);
                percentile_sorted(&f_bins, 0.50)
            };
            let tile_center_freq = bin_freq_hz(
                self.center_freq_hz,
                bin * per_tile + per_tile / 2,
                PSD_FFT_LEN,
                self.sample_rate_hz,
            );
            let is_dc_tile = is_dc_bin_freq(
                tile_center_freq,
                self.center_freq_hz,
                self.sample_rate_hz,
                PSD_FFT_LEN,
            );
            let occupied_above = tile_floor + self.occupancy_threshold_db;
            let occupied = if is_dc_tile {
                0
            } else {
                column.iter().filter(|&&v| v >= occupied_above).count()
            };
            column.sort_by(f32::total_cmp);
            let x10 = |db: f32| (db * 10.0).round() as i32;
            tile.p50_db_x10.push(x10(percentile_sorted(&column, 0.50)));
            tile.p95_db_x10.push(x10(percentile_sorted(&column, 0.95)));
            tile.max_db_x10.push(x10(column[column.len() - 1]));
            tile.occ_pct.push((occupied * 100 / frames) as u32);
            tile.floor_db_x10.push(x10(tile_floor));
        }

        PsdSummary {
            tile,
            noise_floor_dbfs: noise_floor,
            adc_clip_pct: if self.total_bytes == 0 {
                0.0
            } else {
                (self.clipped_bytes * 100.0 / self.total_bytes as f64) as f32
            },
            spectrum_dbfs,
            floor_dbfs,
            max_hold_dbfs,
            rf_hits,
            fft_bin_width_hz: f64::from(self.sample_rate_hz) / PSD_FFT_LEN as f64,
            sample_rate_hz: self.sample_rate_hz,
            center_freq_hz: self.center_freq_hz,
            tune_epoch_id: self.tune_epoch_id,
        }
    }
}

/// Runs the ~30 ms max-hold OS-CFAR burst detector directly over `cu8` IQ.
pub fn detect_burst_hits(
    cu8: &[u8],
    sample_rate_hz: u32,
    center_freq_hz: u64,
    threshold_db: f32,
) -> Vec<RfHit> {
    let mut builder = PsdTileBuilder::new(sample_rate_hz, center_freq_hz, 0.0)
        .with_burst_threshold_db(threshold_db);
    builder.push_cu8(cu8);
    builder.finish().rf_hits
}

pub fn compute_psd_tile(
    cu8: &[u8],
    sample_rate_hz: u32,
    center_freq_hz: u64,
    gain_db: f32,
) -> PsdSummary {
    let mut builder = PsdTileBuilder::new(sample_rate_hz, center_freq_hz, gain_db);
    builder.push_cu8(cu8);
    builder.finish()
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct EnergyPeak {
    pub freq_hz: u64,
    pub power_dbfs: f32,
    pub snr_db: f32,
}

pub(crate) fn bin_freq_hz(
    center_freq_hz: u64,
    bin: usize,
    fft_len: usize,
    sample_rate_hz: u32,
) -> u64 {
    let offset = (bin as f64 - (fft_len / 2) as f64) * f64::from(sample_rate_hz) / fft_len as f64;
    (center_freq_hz as f64 + offset).round().max(0.0) as u64
}

/// Local maxima of a fftshifted spectrum exceeding `noise_floor + threshold_db`, strongest-first
/// non-maximum suppression at `min_spacing_hz`, returned in frequency order.
pub fn detect_energy_peaks(
    spectrum_dbfs: &[f32],
    sample_rate_hz: u32,
    center_freq_hz: u64,
    noise_floor_dbfs: f32,
    threshold_db: f32,
    min_spacing_hz: f64,
) -> Vec<EnergyPeak> {
    detect_energy_peaks_where(
        spectrum_dbfs,
        sample_rate_hz,
        center_freq_hz,
        noise_floor_dbfs,
        threshold_db,
        min_spacing_hz,
        |_| true,
    )
}

/// [`detect_energy_peaks`] keeping only maxima whose frequency passes `keep` and lies outside
/// the DC notch around `center_freq_hz`. Maxima are found on the unmasked spectrum and filtered
/// before suppression, so an excluded span neither leaves cliff-edge phantoms on its skirts nor
/// suppresses genuine neighbors.
pub fn detect_energy_peaks_where(
    spectrum_dbfs: &[f32],
    sample_rate_hz: u32,
    center_freq_hz: u64,
    noise_floor_dbfs: f32,
    threshold_db: f32,
    min_spacing_hz: f64,
    keep: impl Fn(u64) -> bool,
) -> Vec<EnergyPeak> {
    let floor = vec![noise_floor_dbfs; spectrum_dbfs.len()];
    detect_energy_peaks_with_floor(
        spectrum_dbfs,
        &floor,
        sample_rate_hz,
        center_freq_hz,
        threshold_db,
        min_spacing_hz,
        keep,
    )
}

/// Like [`detect_energy_peaks_where`], but tests every bin against a per-bin OS-CFAR noise floor
/// and always masks the receiver DC notch.
pub fn detect_energy_peaks_with_floor(
    spectrum_dbfs: &[f32],
    floor_dbfs: &[f32],
    sample_rate_hz: u32,
    center_freq_hz: u64,
    threshold_db: f32,
    min_spacing_hz: f64,
    keep: impl Fn(u64) -> bool,
) -> Vec<EnergyPeak> {
    let n = spectrum_dbfs.len();
    if n < 3 || sample_rate_hz == 0 || floor_dbfs.len() != n {
        return Vec::new();
    }
    let s = spectrum_dbfs;
    let mut candidates: Vec<usize> = (1..n - 1)
        .filter(|&i| s[i] >= floor_dbfs[i] + threshold_db && s[i] >= s[i - 1] && s[i] > s[i + 1])
        .filter(|&i| {
            let f = bin_freq_hz(center_freq_hz, i, n, sample_rate_hz);
            !is_dc_bin_freq(f, center_freq_hz, sample_rate_hz, n) && keep(f)
        })
        .collect();
    candidates.sort_by(|&a, &b| (s[b] - floor_dbfs[b]).total_cmp(&(s[a] - floor_dbfs[a])));

    let bin_hz = f64::from(sample_rate_hz) / n as f64;
    let min_bins = (min_spacing_hz / bin_hz).ceil().max(1.0) as usize;
    let mut picked: Vec<usize> = Vec::new();
    for c in candidates {
        if picked.iter().all(|&p| p.abs_diff(c) >= min_bins) {
            picked.push(c);
        }
    }
    picked.sort_unstable();
    picked
        .into_iter()
        .map(|i| EnergyPeak {
            freq_hz: bin_freq_hz(center_freq_hz, i, n, sample_rate_hz),
            power_dbfs: s[i],
            snr_db: s[i] - floor_dbfs[i],
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::virtual_iq::VirtualIq;

    const RATE: u32 = 1_024_000;
    const CENTER: u64 = 162_000_000;
    const NOISE_DBFS: f32 = -40.0;

    #[test]
    fn positive_subsecond_observation_rounds_up() {
        assert_eq!(
            compute_psd_tile(&[128; 512], 1024, CENTER, 0.0)
                .tile
                .observed_secs,
            1
        );
        assert_eq!(
            compute_psd_tile(&[], 1024, CENTER, 0.0).tile.observed_secs,
            0
        );
    }

    fn expected_noise_density_dbfs() -> f32 {
        // Thermal noise plus uniform cu8 quantization noise (two components, step 1/127.5).
        let quant = 2.0 * (1.0f64 / 127.5).powi(2) / 12.0;
        let total = 10f64.powf(f64::from(NOISE_DBFS) / 10.0) + quant;
        (10.0 * (total * 1.5 / PSD_FFT_LEN as f64).log10()) as f32
    }

    #[test]
    fn packed_tile_matches_calibrated_tone_and_floor() {
        // Tile bin 160 spans shifted FFT bins 2560..2576; bin 2568 sits at +130 kHz.
        let tone_offset = 130_000.0;
        let cu8 = VirtualIq::new(RATE, 7)
            .noise_floor_dbfs(NOISE_DBFS)
            .tone(tone_offset, -20.0)
            .next_cu8(RATE as usize);
        let summary = compute_psd_tile(&cu8, RATE, CENTER, 28.0);
        let tile = &summary.tile;

        assert_eq!(tile.p50_db_x10.len(), PSD_TILE_BINS);
        assert_eq!(tile.occ_pct.len(), PSD_TILE_BINS);
        assert_eq!(tile.bin_width_hz, RATE / 256);
        assert_eq!(tile.observed_secs, 1);
        assert_eq!(tile.center_freq_hz, CENTER);
        assert_eq!(tile.gain_db, 28.0);

        let floor_err = summary.noise_floor_dbfs - expected_noise_density_dbfs();
        assert!(floor_err.abs() < 1.5, "noise floor off by {floor_err} dB");

        // A carrier's 1.5-bin ENBW spread is averaged across 16 FFT bins.
        let expected_tone_tile = -20.0 + 10.0 * (1.5f32 / 16.0).log10();
        let tone_db = tile.p50_db_x10[160] as f32 / 10.0;
        assert!(
            (tone_db - expected_tone_tile).abs() < 1.0,
            "tone tile {tone_db} dB"
        );
        assert_eq!(tile.occ_pct[160], 100);

        let floor_tile = tile.p50_db_x10[60] as f32 / 10.0;
        assert!((floor_tile - summary.noise_floor_dbfs).abs() < 1.5);
        assert!(tile.occ_pct[60] < 5);
        for bin in 0..PSD_TILE_BINS {
            assert!(tile.p50_db_x10[bin] <= tile.p95_db_x10[bin]);
            assert!(tile.p95_db_x10[bin] <= tile.max_db_x10[bin]);
        }
        assert_eq!(summary.adc_clip_pct, 0.0);
    }

    #[test]
    fn clip_percentage_counts_rails() {
        let summary = compute_psd_tile(&[0, 255, 127, 128], RATE, CENTER, 0.0);
        assert_eq!(summary.adc_clip_pct, 50.0);
    }

    #[test]
    fn energy_peaks_respect_threshold_and_spacing() {
        let cu8 = VirtualIq::new(RATE, 3)
            .noise_floor_dbfs(NOISE_DBFS)
            .tone(-200_000.0, -25.0)
            .tone(150_000.0, -30.0)
            .tone(152_000.0, -45.0)
            .next_cu8(RATE as usize / 4);
        let summary = compute_psd_tile(&cu8, RATE, CENTER, 0.0);
        let peaks = detect_energy_peaks(
            &summary.spectrum_dbfs,
            RATE,
            CENTER,
            summary.noise_floor_dbfs,
            15.0,
            12_500.0,
        );
        let freqs: Vec<u64> = peaks.iter().map(|p| p.freq_hz).collect();
        assert_eq!(freqs, vec![CENTER - 200_000, CENTER + 150_000]);
        assert!(peaks.iter().all(|p| p.snr_db > 15.0));
    }

    #[test]
    fn sub_fft_slice_keeps_consistent_noise_floor() {
        let cu8 = VirtualIq::new(RATE, 11)
            .noise_floor_dbfs(NOISE_DBFS)
            .next_cu8(PSD_FFT_LEN / 4);
        let summary = compute_psd_tile(&cu8, RATE, CENTER, 0.0);
        // A single unaveraged FFT frame has exponential bin power (25th percentile sits ~5.4 dB
        // below the mean), so verify the mean linear bin power matches calibrated noise density.
        let mean_lin = summary
            .spectrum_dbfs
            .iter()
            .map(|&db| 10f64.powf(f64::from(db) / 10.0))
            .sum::<f64>()
            / summary.spectrum_dbfs.len() as f64;
        let mean_db = (10.0 * mean_lin.log10()) as f32;
        let err = (mean_db - expected_noise_density_dbfs()).abs();
        assert!(
            err < 1.0,
            "short slice mean bin power {mean_db} dBFS deviated {err} dB from {}",
            expected_noise_density_dbfs()
        );
    }

    #[test]
    fn dc_spike_is_blocked_and_short_burst_is_detected() {
        let rate = 2_400_000u32;
        let center = 433_920_000u64;
        // 1 s of noise + 50 ms burst at -27.5 kHz + 1 s of noise, all with a +10 LSB DC bias.
        let mut iq = VirtualIq::new(rate, 77)
            .noise_floor_dbfs(-50.0)
            .next_cu8(rate as usize);
        let burst = VirtualIq::new(rate, 78)
            .noise_floor_dbfs(-50.0)
            .tone(-27_500.0, -22.0)
            .next_cu8(rate as usize / 20);
        let tail = VirtualIq::new(rate, 79)
            .noise_floor_dbfs(-50.0)
            .next_cu8(rate as usize);
        iq.extend_from_slice(&burst);
        iq.extend_from_slice(&tail);
        for b in &mut iq {
            *b = b.saturating_add(10);
        }
        let summary = compute_psd_tile(&iq, rate, center, 32.8);
        let peaks = detect_energy_peaks_with_floor(
            &summary.spectrum_dbfs,
            &summary.floor_dbfs,
            rate,
            center,
            10.0,
            12_500.0,
            |_| true,
        );
        assert!(
            peaks.iter().all(|p| p.freq_hz.abs_diff(center) > 5_000),
            "DC spike must never appear in peaks: {peaks:?}"
        );
        assert!(
            summary
                .rf_hits
                .iter()
                .all(|h| h.freq_hz.abs_diff(center) > 5_000),
            "DC spike must never appear in rf_hits"
        );
        assert!(
            summary
                .rf_hits
                .iter()
                .any(|h| h.is_burst && h.freq_hz.abs_diff(center - 27_500) <= 2_500),
            "50 ms burst must be detected in rf_hits: {:?}",
            summary.rf_hits
        );
    }
}
