use std::f64::consts::TAU;
use std::sync::{Arc, OnceLock};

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
/// Cells within this many dB below the seed threshold extend an event but never start one.
const EVENT_EXTEND_BELOW_SEED_DB: f32 = 4.0;
/// Occupied bins separated by at most this many empty bins belong to one run.
const EVENT_RUN_GAP_BINS: usize = 2;
/// The local floor used for events never sits more than this above the band-wide floor.
const EVENT_FLOOR_CEILING_DB: f32 = 6.0;
/// Runs in later slices join an event when they come within this many bins of its span.
const EVENT_JOIN_TOLERANCE_BINS: usize = 2;
/// Silences shorter than this stay inside one event.
pub const EVENT_MIN_OFF_MS: f64 = 250.0;
/// Events shorter than this are dropped.
pub const EVENT_MIN_ON_MS: f64 = BURST_WINDOW_MS;
/// An event on for at least this share of the window is steady, not a burst.
const STEADY_MIN_DUTY: f32 = 0.8;
const MAX_EVENTS_PER_WINDOW: usize = 64;
/// A spur candidate's typical slice run is no wider than this.
const SPUR_MAX_RUN_BINS: usize = 8;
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

fn db_to_power(db: f32) -> f64 {
    10f64.powf(f64::from(db) / 10.0)
}

fn percentile_sorted(sorted: &[f32], p: f64) -> f32 {
    sorted[((sorted.len() - 1) as f64 * p).round() as usize]
}

fn cached_psd_fft_4096() -> Arc<dyn Fft<f32>> {
    static PLAN: OnceLock<Arc<dyn Fft<f32>>> = OnceLock::new();
    PLAN.get_or_init(|| FftPlanner::new().plan_fft_forward(PSD_FFT_LEN))
        .clone()
}

/// Hann-windowed FFT producing fftshifted power, scaled so a full-scale complex tone integrates to
/// the window's equivalent noise bandwidth (1.5 bins) and noise reads as dBFS per bin.
pub(crate) struct HannFft {
    fft: Arc<dyn Fft<f32>>,
    window: Vec<f32>,
    norm: f64,
    buf: Vec<Complex32>,
    scratch: Vec<Complex32>,
}

impl HannFft {
    pub(crate) fn new(len: usize) -> Self {
        let window: Vec<f32> = (0..len)
            .map(|n| (0.5 - 0.5 * (TAU * n as f64 / len as f64).cos()) as f32)
            .collect();
        let sum: f64 = window.iter().map(|&w| f64::from(w)).sum();
        let fft = if len == PSD_FFT_LEN {
            cached_psd_fft_4096()
        } else {
            FftPlanner::new().plan_fft_forward(len)
        };
        let scratch = vec![Complex32::default(); fft.get_inplace_scratch_len()];
        Self {
            fft,
            window,
            norm: 1.0 / (sum * sum),
            buf: vec![Complex32::default(); len],
            scratch,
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
        let scale = if used == n {
            for ((slot, &s), &w) in self.buf.iter_mut().zip(&frame[..n]).zip(&self.window) {
                *slot = s * w;
            }
            self.norm
        } else if used == 0 {
            self.buf.fill(Complex32::default());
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
        self.fft
            .process_with_scratch(&mut self.buf, &mut self.scratch);
        if n.is_multiple_of(2) {
            let half = n / 2;
            for (o, s) in out[..half].iter_mut().zip(&self.buf[half..n]) {
                *o = f64::from(s.norm_sqr()) * scale;
            }
            for (o, s) in out[half..n].iter_mut().zip(&self.buf[..half]) {
                *o = f64::from(s.norm_sqr()) * scale;
            }
        } else {
            for (i, o) in out.iter_mut().enumerate().take(n) {
                *o = f64::from(self.buf[(i + n / 2) % n].norm_sqr()) * scale;
            }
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
    let mut window = Vec::with_capacity(ref_bins * 2);
    let mut scalar_fallback: Option<f32> = None;

    let eligible = |k: usize| -> Option<f32> {
        let v = spectrum_dbfs[k];
        (k.abs_diff(dc) > dc_half && v.is_finite()).then_some(v)
    };
    let insert_sorted = |win: &mut Vec<f32>, v: f32| {
        let pos = win.partition_point(|x| x.total_cmp(&v).is_lt());
        win.insert(pos, v);
    };
    let remove_sorted = |win: &mut Vec<f32>, v: f32| {
        let pos = win.partition_point(|x| x.total_cmp(&v).is_lt());
        debug_assert!(pos < win.len() && win[pos].to_bits() == v.to_bits());
        if pos < win.len() {
            win.remove(pos);
        }
    };
    let update_range = |win: &mut Vec<f32>, old: (usize, usize), new: (usize, usize)| {
        for k in old.0..new.0.min(old.1) {
            if let Some(v) = eligible(k) {
                remove_sorted(win, v);
            }
        }
        for k in old.1.max(new.0)..new.1 {
            if let Some(v) = eligible(k) {
                insert_sorted(win, v);
            }
        }
    };

    // Evaluate CFAR on a stride of 4 bins and linearly interpolate between anchor points.
    // Maintaining the sorted 2*ref_bins reference window incrementally gives bit-exact results
    // in ~16 tiny L1 shifts per anchor instead of re-partitioning all 192 bins from scratch.
    let stride = if n >= 256 { 4 } else { 1 };
    let mut anchors: Vec<(usize, f32)> = Vec::with_capacity(n / stride + 2);
    let mut prev_left = (0usize, 0usize);
    let mut prev_right = (0usize, 0usize);
    let mut idx = 0usize;
    loop {
        let left_end = idx.saturating_sub(guard_bins);
        let left_start = left_end.saturating_sub(ref_bins);
        let right_start = (idx + guard_bins + 1).min(n);
        let right_end = (right_start + ref_bins).min(n);
        if idx == 0 {
            for k in left_start..left_end {
                if let Some(v) = eligible(k) {
                    window.push(v);
                }
            }
            for k in right_start..right_end {
                if let Some(v) = eligible(k) {
                    window.push(v);
                }
            }
            window.sort_by(f32::total_cmp);
        } else {
            update_range(&mut window, prev_left, (left_start, left_end));
            update_range(&mut window, prev_right, (right_start, right_end));
        }
        prev_left = (left_start, left_end);
        prev_right = (right_start, right_end);
        let floor = if window.is_empty() {
            *scalar_fallback.get_or_insert_with(|| noise_floor_dbfs(spectrum_dbfs))
        } else {
            let k = ((window.len() - 1) as f64 * rank).round() as usize;
            window[k]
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

/// Fast sliding-histogram OS-CFAR floor (1/16 dB resolution over `[-150, +10] dBFS`) for the
/// ~30 ms burst slices inside [`PsdTileBuilder`]. Gives the same `stride = 4` spatial resolution
/// as [`os_cfar_floor_dbfs`] within ±0.03 dB in O(1) per bin instead of sorting 192 floats 1,024
/// times per slice.
fn fast_slice_cfar_floor(
    spectrum_dbfs: &[f32],
    guard_bins: usize,
    ref_bins: usize,
    rank_fraction: f64,
    ceiling_db: f32,
) -> Vec<f32> {
    const MIN_DB: f32 = -150.0;
    const STEP_DB: f32 = 0.0625; // 1/16 dB
    const INV_STEP: f32 = 16.0;
    const BINS: usize = 2560; // [-150.0, +9.9375] dBFS
    const COARSE: usize = BINS / 64; // 40 groups of 64

    let n = spectrum_dbfs.len();
    if n < 8 || ref_bins == 0 {
        let scalar = noise_floor_dbfs(spectrum_dbfs).min(ceiling_db);
        return vec![scalar; n];
    }
    let dc = n / 2;
    let dc_half = 3usize;
    let rank = rank_fraction.clamp(0.05, 0.95);
    let mut quantized = vec![u16::MAX; n];
    for (k, (&v, q)) in spectrum_dbfs.iter().zip(quantized.iter_mut()).enumerate() {
        if k.abs_diff(dc) > dc_half && v.is_finite() {
            *q = ((v - MIN_DB) * INV_STEP)
                .round()
                .clamp(0.0, (BINS - 1) as f32) as u16;
        }
    }

    let mut hist = [0u16; BINS];
    let mut coarse = [0u16; COARSE];
    let mut count = 0usize;
    let add_bin =
        |q: u16, hist: &mut [u16; BINS], coarse: &mut [u16; COARSE], count: &mut usize| {
            if q < BINS as u16 {
                let b = q as usize;
                hist[b] += 1;
                coarse[b >> 6] += 1;
                *count += 1;
            }
        };
    let rem_bin =
        |q: u16, hist: &mut [u16; BINS], coarse: &mut [u16; COARSE], count: &mut usize| {
            if q < BINS as u16 {
                let b = q as usize;
                hist[b] -= 1;
                coarse[b >> 6] -= 1;
                *count -= 1;
            }
        };

    let stride = if n >= 256 { 4 } else { 1 };
    let mut anchors: Vec<(usize, f32)> = Vec::with_capacity(n / stride + 2);
    let mut prev_left = (0usize, 0usize);
    let mut prev_right = (0usize, 0usize);
    let mut fallback: Option<f32> = None;
    let mut idx = 0usize;
    loop {
        let left_end = idx.saturating_sub(guard_bins);
        let left_start = left_end.saturating_sub(ref_bins);
        let right_start = (idx + guard_bins + 1).min(n);
        let right_end = (right_start + ref_bins).min(n);
        for &(old, new) in &[
            (prev_left, (left_start, left_end)),
            (prev_right, (right_start, right_end)),
        ] {
            for &q in &quantized[old.0..new.0.min(old.1)] {
                rem_bin(q, &mut hist, &mut coarse, &mut count);
            }
            for &q in &quantized[old.1.max(new.0)..new.1] {
                add_bin(q, &mut hist, &mut coarse, &mut count);
            }
        }
        prev_left = (left_start, left_end);
        prev_right = (right_start, right_end);

        let floor = if count == 0 {
            *fallback.get_or_insert_with(|| noise_floor_dbfs(spectrum_dbfs))
        } else {
            let mut target = ((count - 1) as f64 * rank).round() as usize;
            let mut group = 0usize;
            while group + 1 < COARSE && target >= usize::from(coarse[group]) {
                target -= usize::from(coarse[group]);
                group += 1;
            }
            let base = group << 6;
            let mut off = 0usize;
            while off < 63 && target >= usize::from(hist[base + off]) {
                target -= usize::from(hist[base + off]);
                off += 1;
            }
            MIN_DB + (base + off) as f32 * STEP_DB
        };
        anchors.push((idx, floor));
        if idx == n - 1 {
            break;
        }
        idx = (idx + stride).min(n - 1);
    }

    let mut out = vec![0.0f32; n];
    for pair in anchors.windows(2) {
        let ((i0, f0), (i1, f1)) = (pair[0], pair[1]);
        let span = (i1 - i0).max(1) as f32;
        for (j, slot) in out.iter_mut().enumerate().take(i1 + 1).skip(i0) {
            *slot = (f0 + (j - i0) as f32 / span * (f1 - f0)).min(ceiling_db);
        }
    }
    if let Some(&(last_i, last_f)) = anchors.last() {
        let capped = last_f.min(ceiling_db);
        for slot in out.iter_mut().skip(last_i) {
            *slot = capped;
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
    /// A razor-thin, steady, constant-amplitude carrier. Real CW beacons and idle carriers look
    /// the same, so this alone never suppresses a hit.
    pub spur_candidate: bool,
    /// A spur candidate that also sits on a known clock harmonic.
    pub is_static_spur: bool,
}

/// One contiguous run of occupied bins in a single ~30 ms slice.
#[derive(Debug, Clone)]
struct SliceRun {
    slice_idx: usize,
    lo: usize,
    hi: usize,
    peak_bin: usize,
    peak_dbfs: f32,
    peak_snr_db: f32,
    power: f64,
    power_bin: f64,
}

/// A connected set of occupied time-frequency cells: one transmission.
#[derive(Debug, Clone)]
struct Event {
    lo: usize,
    hi: usize,
    first_slice: usize,
    last_slice: usize,
    /// `(slice index, strongest bin power, widest run in bins)` for every slice the event is on.
    on_slices: Vec<(usize, f32, usize)>,
    peak_bin: usize,
    peak_dbfs: f32,
    peak_snr_db: f32,
    power: f64,
    power_bin: f64,
    max_run_bins: usize,
}

impl Event {
    fn new(run: &SliceRun) -> Self {
        let mut e = Self {
            lo: run.lo,
            hi: run.hi,
            first_slice: run.slice_idx,
            last_slice: run.slice_idx,
            on_slices: Vec::new(),
            peak_bin: run.peak_bin,
            peak_dbfs: run.peak_dbfs,
            peak_snr_db: run.peak_snr_db,
            power: 0.0,
            power_bin: 0.0,
            max_run_bins: 0,
        };
        e.add(run);
        e
    }

    fn add(&mut self, run: &SliceRun) {
        self.lo = self.lo.min(run.lo);
        self.hi = self.hi.max(run.hi);
        self.first_slice = self.first_slice.min(run.slice_idx);
        self.last_slice = self.last_slice.max(run.slice_idx);
        self.mark_on(run.slice_idx, run.peak_dbfs, run.hi - run.lo + 1);
        if run.peak_snr_db > self.peak_snr_db {
            self.peak_snr_db = run.peak_snr_db;
            self.peak_dbfs = run.peak_dbfs;
            self.peak_bin = run.peak_bin;
        }
        self.power += run.power;
        self.power_bin += run.power_bin;
        self.max_run_bins = self.max_run_bins.max(run.hi - run.lo + 1);
    }

    fn mark_on(&mut self, slice_idx: usize, peak_dbfs: f32, width_bins: usize) {
        match self.on_slices.iter_mut().find(|(s, _, _)| *s == slice_idx) {
            Some(slot) => {
                slot.1 = slot.1.max(peak_dbfs);
                slot.2 = slot.2.max(width_bins);
            }
            None => self.on_slices.push((slice_idx, peak_dbfs, width_bins)),
        }
    }

    fn median_width_bins(&self) -> usize {
        let mut widths: Vec<usize> = self.on_slices.iter().map(|s| s.2).collect();
        let mid = widths.len() / 2;
        *widths.select_nth_unstable(mid).1
    }

    fn absorb(&mut self, other: Event) {
        self.lo = self.lo.min(other.lo);
        self.hi = self.hi.max(other.hi);
        self.first_slice = self.first_slice.min(other.first_slice);
        self.last_slice = self.last_slice.max(other.last_slice);
        for (slice, peak, width) in other.on_slices {
            self.mark_on(slice, peak, width);
        }
        if other.peak_snr_db > self.peak_snr_db {
            self.peak_snr_db = other.peak_snr_db;
            self.peak_dbfs = other.peak_dbfs;
            self.peak_bin = other.peak_bin;
        }
        self.power += other.power;
        self.power_bin += other.power_bin;
        self.max_run_bins = self.max_run_bins.max(other.max_run_bins);
    }
}

/// Width in bins of the 6 dB-down span around `center` on the mean spectrum, kept inside `lo..=hi`.
fn width_above(
    spectrum_dbfs: &[f32],
    floor_dbfs: &[f32],
    center: usize,
    lo: usize,
    hi: usize,
) -> usize {
    let cut = (spectrum_dbfs[center] - 6.0).max(floor_dbfs[center] + 3.0);
    let mut a = center;
    while a > lo && spectrum_dbfs[a - 1] >= cut {
        a -= 1;
    }
    let mut b = center;
    while b < hi && spectrum_dbfs[b + 1] >= cut {
        b += 1;
    }
    b - a + 1
}

/// Crystal and bus clocks found on SDR hosts: USB 2.0 (12/24/48/480 MHz), Raspberry Pi
/// (19.2 and 54 MHz), Ethernet (25 MHz) and the RTL-SDR reference (28.8 MHz).
pub const KNOWN_CLOCKS_HZ: [u64; 5] = [12_000_000, 19_200_000, 25_000_000, 28_800_000, 54_000_000];
/// Crystal tolerance allowed when matching a carrier to a clock harmonic.
const CLOCK_HARMONIC_PPM: f64 = 25.0;

/// The clock in [`KNOWN_CLOCKS_HZ`] that has a harmonic within crystal tolerance of `freq_hz`.
pub fn known_clock_harmonic(freq_hz: u64) -> Option<u64> {
    let tolerance = (freq_hz as f64 * CLOCK_HARMONIC_PPM * 1e-6).max(500.0);
    KNOWN_CLOCKS_HZ.into_iter().find(|&clock| {
        let n = (freq_hz as f64 / clock as f64).round();
        n >= 1.0 && (freq_hz as f64 - n * clock as f64).abs() <= tolerance
    })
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
    slice_runs: Vec<SliceRun>,
    /// Linear per-tile-bin power per Welch frame (`frames * PSD_TILE_BINS`). Converted to dBFS
    /// only for the 3 summary quantiles in [`Self::finish`], avoiding millions of `log10` calls.
    tile_frames_power: Vec<f32>,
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
            slice_runs: Vec::new(),
            tile_frames_power: Vec::new(),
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
        // Stream IQ in L2-cache-friendly chunks so a 5 s window (24 MB cu8) never allocates a
        // 192 MB complex intermediate buffer or per-frame Vec clones.
        const CHUNK_BYTES: usize = 65_536 * 2;
        let hop = PSD_FFT_LEN / 2;
        for chunk in cu8.chunks(CHUNK_BYTES) {
            let prev_len = self.pending.len();
            let pairs = chunk.as_chunks::<2>().0;
            self.pending.reserve(pairs.len());
            self.pending.extend(
                pairs
                    .iter()
                    .map(|iq| Complex32::new(crate::cu8_level(iq[0]), crate::cu8_level(iq[1]))),
            );
            if self.dc_blocker.is_seeded() {
                self.dc_blocker
                    .process_in_place(&mut self.pending[prev_len..]);
            } else if self.pending.len() >= PSD_FFT_LEN {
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
            let mut start = 0;
            while start + PSD_FFT_LEN <= self.pending.len() {
                self.fft.power_shifted(
                    &self.pending[start..start + PSD_FFT_LEN],
                    &mut self.frame_power,
                );
                self.accumulate_frame_power();
                start += hop;
            }
            self.pending.drain(..start);
        }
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
        // OS-CFAR alone rises inside a signal wider than its reference window and splits it in
        // two, so cap it just above the band-wide floor.
        let ceiling = noise_floor_dbfs(&slice_db) + EVENT_FLOOR_CEILING_DB;
        let floor = fast_slice_cfar_floor(
            &slice_db,
            OS_CFAR_GUARD_BINS,
            OS_CFAR_REF_BINS,
            OS_CFAR_RANK,
            ceiling,
        );
        // Maintain constant false-alarm rate across sample rates: low-rate slices average fewer
        // Welch frames and therefore have heavier Rayleigh/Gamma tails above the OS-CFAR floor.
        let dof_margin_db = if self.slice_frames >= 24 {
            0.0
        } else {
            (18.0 / (self.slice_frames.max(1) as f32).sqrt() - 3.67).max(0.0)
        };
        let seed_db = self.burst_threshold_db + dof_margin_db;
        let extend_db = seed_db - EVENT_EXTEND_BELOW_SEED_DB;
        let n = PSD_FFT_LEN;
        let edge = n / 12;
        let slice_idx = self.slice_count;
        let mut run: Option<SliceRun> = None;
        let mut gap = 0usize;
        for i in edge..(n - edge) {
            // The DC notch neither adds to a run nor breaks it, so a signal centred on the tuned
            // frequency stays one run.
            if is_dc_bin_freq(
                bin_freq_hz(self.center_freq_hz, i, n, self.sample_rate_hz),
                self.center_freq_hz,
                self.sample_rate_hz,
                n,
            ) {
                continue;
            }
            let snr = slice_db[i] - floor[i];
            if snr >= extend_db {
                let excess = (db_to_power(slice_db[i]) - db_to_power(floor[i])).max(0.0);
                let r = run.get_or_insert(SliceRun {
                    slice_idx,
                    lo: i,
                    hi: i,
                    peak_bin: i,
                    peak_dbfs: slice_db[i],
                    peak_snr_db: snr,
                    power: 0.0,
                    power_bin: 0.0,
                });
                r.hi = i;
                r.power += excess;
                r.power_bin += excess * i as f64;
                if snr > r.peak_snr_db {
                    r.peak_snr_db = snr;
                    r.peak_dbfs = slice_db[i];
                    r.peak_bin = i;
                }
                gap = 0;
            } else if let Some(r) = run.as_ref() {
                gap += 1;
                if gap > EVENT_RUN_GAP_BINS {
                    if r.peak_snr_db >= seed_db {
                        self.slice_runs.push(r.clone());
                    }
                    run = None;
                    gap = 0;
                }
            }
        }
        if let Some(r) = run
            && r.peak_snr_db >= seed_db
        {
            self.slice_runs.push(r);
        }
        self.slice_frames = 0;
        self.slice_count += 1;
    }

    fn add_frame(&mut self, frame: &[Complex32]) {
        self.fft.power_shifted(frame, &mut self.frame_power);
        self.accumulate_frame_power();
    }

    fn accumulate_frame_power(&mut self) {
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
        let inv_per_tile = 1.0 / per_tile as f64;
        self.tile_frames_power.extend(
            self.frame_power
                .chunks_exact(per_tile)
                .map(|bins| (bins.iter().sum::<f64>() * inv_per_tile) as f32),
        );
        self.frames += 1;
    }

    fn slice_ms(&self) -> f64 {
        (self.slice_target_frames as f64 * (PSD_FFT_LEN / 2) as f64 * 1000.0
            / f64::from(self.sample_rate_hz))
        .max(1.0)
    }

    /// Joins per-slice occupied runs into time-frequency events: runs that overlap in frequency
    /// and are separated by less than [`EVENT_MIN_OFF_MS`] of silence form one event.
    fn segment_events(&self) -> Vec<Event> {
        let max_gap_slices = (EVENT_MIN_OFF_MS / self.slice_ms()).ceil() as usize;
        let mut events: Vec<Event> = Vec::new();
        for run in &self.slice_runs {
            let (lo, hi) = (
                run.lo.saturating_sub(EVENT_JOIN_TOLERANCE_BINS),
                run.hi + EVENT_JOIN_TOLERANCE_BINS,
            );
            let mut joined: Option<usize> = None;
            let mut idx = 0usize;
            while idx < events.len() {
                let e = &events[idx];
                let live = e.last_slice + max_gap_slices >= run.slice_idx;
                if !(live && e.lo <= hi && lo <= e.hi) {
                    idx += 1;
                    continue;
                }
                match joined {
                    None => {
                        joined = Some(idx);
                        idx += 1;
                    }
                    Some(keep) => {
                        let other = events.swap_remove(idx);
                        events[keep].absorb(other);
                    }
                }
            }
            match joined {
                Some(keep) => events[keep].add(run),
                None => events.push(Event::new(run)),
            }
        }
        events
    }

    fn build_rf_hits(&self, spectrum_dbfs: &[f32], floor_dbfs: &[f32]) -> Vec<RfHit> {
        if self.slice_count == 0 || self.slice_runs.is_empty() || self.sample_rate_hz == 0 {
            return Vec::new();
        }
        let bin_hz = f64::from(self.sample_rate_hz) / PSD_FFT_LEN as f64;
        let slice_ms = self.slice_ms();
        let total_slices = self.slice_count.max(1);
        let min_on_slices = (EVENT_MIN_ON_MS / slice_ms).ceil().max(1.0) as usize;

        let ceiling = noise_floor_dbfs(spectrum_dbfs) + EVENT_FLOOR_CEILING_DB;
        let floor_dbfs: Vec<f32> = floor_dbfs.iter().map(|f| f.min(ceiling)).collect();
        let mut events = self.segment_events();
        events.retain(|e| e.on_slices.len() >= min_on_slices);
        events.sort_by(|a, b| b.peak_snr_db.total_cmp(&a.peak_snr_db));
        events.truncate(MAX_EVENTS_PER_WINDOW);

        let mut hits = Vec::with_capacity(events.len());
        for e in events {
            let center_bin = (e.power_bin / e.power.max(f64::MIN_POSITIVE))
                .round()
                .clamp(e.lo as f64, e.hi as f64) as usize;
            let center_bin = if e.power > 0.0 {
                center_bin
            } else {
                e.peak_bin
            };
            let freq_hz = bin_freq_hz(
                self.center_freq_hz,
                center_bin,
                PSD_FFT_LEN,
                self.sample_rate_hz,
            );
            let on = e.on_slices.len();
            let duty_cycle = on as f32 / total_slices as f32;
            let steady = duty_cycle >= STEADY_MIN_DUTY;

            let welch_bw_bins = width_above(spectrum_dbfs, &floor_dbfs, center_bin, e.lo, e.hi);
            let bw_hz = ((e.median_width_bins() as f64) * bin_hz).round() as u32;

            let peaks: Vec<f64> = e.on_slices.iter().map(|s| f64::from(s.1)).collect();
            let mean = peaks.iter().sum::<f64>() / peaks.len() as f64;
            let power_std_db =
                (peaks.iter().map(|p| (p - mean).powi(2)).sum::<f64>() / peaks.len() as f64).sqrt();
            let spur_candidate = steady
                && total_slices >= 4
                && e.median_width_bins() <= SPUR_MAX_RUN_BINS
                && welch_bw_bins <= 3
                && power_std_db < 1.5;
            let is_static_spur = spur_candidate && known_clock_harmonic(freq_hz).is_some();

            hits.push(RfHit {
                freq_hz,
                bw_hz,
                peak_power_dbfs: e.peak_dbfs,
                snr_db: e.peak_snr_db,
                start_offset_ms: (e.first_slice as f64 * slice_ms).round() as u32,
                duration_ms: (((e.last_slice - e.first_slice + 1) as f64) * slice_ms).round()
                    as u32,
                duty_cycle,
                is_burst: !steady,
                spur_candidate,
                is_static_spur,
            });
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
        let p50_idx = ((frames.saturating_sub(1)) as f64 * 0.50).round() as usize;
        let p95_idx = ((frames.saturating_sub(1)) as f64 * 0.95).round() as usize;
        for bin in 0..PSD_TILE_BINS {
            column.clear();
            column.extend((0..frames).map(|f| self.tile_frames_power[f * PSD_TILE_BINS + bin]));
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
            let occupied_above_lin = db_to_power(occupied_above) as f32;
            let occupied = if is_dc_tile {
                0
            } else {
                column.iter().filter(|&&v| v >= occupied_above_lin).count()
            };
            let max_lin = column.iter().copied().fold(0.0f32, f32::max);
            let p95_lin = *column.select_nth_unstable_by(p95_idx, f32::total_cmp).1;
            let p50_lin = *column[..=p95_idx]
                .select_nth_unstable_by(p50_idx, f32::total_cmp)
                .1;
            let x10 = |lin: f32| (to_db(f64::from(lin)) * 10.0).round() as i32;
            tile.p50_db_x10.push(x10(p50_lin));
            tile.p95_db_x10.push(x10(p95_lin));
            tile.max_db_x10.push(x10(max_lin));
            tile.occ_pct.push((occupied * 100 / frames) as u32);
            tile.floor_db_x10.push((tile_floor * 10.0).round() as i32);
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

    /// Concatenates quiet noise with `on` stretches of a tone, as `(start_s, len_s)` pairs.
    fn keyed_tone(rate: u32, secs: f64, offset_hz: f64, on: &[(f64, f64)]) -> Vec<u8> {
        let total = (f64::from(rate) * secs) as usize;
        let mut out = Vec::with_capacity(total * 2);
        let mut quiet = VirtualIq::new(rate, 5).noise_floor_dbfs(-50.0);
        let mut loud = VirtualIq::new(rate, 6)
            .noise_floor_dbfs(-50.0)
            .tone(offset_hz, -25.0);
        let mut at = 0usize;
        let mut spans: Vec<(usize, usize)> = on
            .iter()
            .map(|&(s, l)| {
                (
                    (s * f64::from(rate)) as usize,
                    ((s + l) * f64::from(rate)) as usize,
                )
            })
            .collect();
        spans.push((total, total));
        for (from, to) in spans {
            out.extend(quiet.next_cu8(from - at));
            out.extend(loud.next_cu8(to - from));
            at = to;
        }
        out
    }

    #[test]
    fn steady_carrier_is_one_event_not_hundreds_of_bursts() {
        let rate = 2_400_000u32;
        let cu8 = VirtualIq::new(rate, 21)
            .noise_floor_dbfs(-50.0)
            .tone(310_000.0, -30.0)
            .next_cu8(rate as usize * 3);
        let hits = compute_psd_tile(&cu8, rate, 146_000_000, 0.0).rf_hits;
        assert_eq!(hits.len(), 1, "{hits:?}");
        let h = &hits[0];
        assert!(!h.is_burst && h.duty_cycle >= 0.95, "{h:?}");
        assert!(h.duration_ms >= 2_900, "{h:?}");
    }

    #[test]
    fn steady_narrow_carrier_off_any_clock_harmonic_stays_a_candidate() {
        let rate = 2_400_000u32;
        let center = 146_000_000u64;
        let cu8 = VirtualIq::new(rate, 22)
            .noise_floor_dbfs(-50.0)
            .tone(310_000.0, -30.0)
            .next_cu8(rate as usize * 2);
        let h = &compute_psd_tile(&cu8, rate, center, 0.0).rf_hits[0];
        assert!(h.spur_candidate, "{h:?}");
        assert!(
            !h.is_static_spur,
            "a steady carrier is not a spur on shape alone: {h:?}"
        );
    }

    #[test]
    fn steady_narrow_carrier_on_a_usb_clock_harmonic_is_a_spur() {
        let rate = 2_400_000u32;
        let cu8 = VirtualIq::new(rate, 23)
            .noise_floor_dbfs(-50.0)
            .tone(200_000.0, -30.0)
            .next_cu8(rate as usize * 2);
        let hits = compute_psd_tile(&cu8, rate, 119_800_000, 0.0).rf_hits;
        let h = hits
            .iter()
            .find(|h| h.freq_hz.abs_diff(120_000_000) <= 1_000)
            .expect("carrier at 120 MHz");
        assert!(h.spur_candidate && h.is_static_spur, "{h:?}");
    }

    #[test]
    fn modulated_steady_signal_is_never_a_spur_candidate() {
        let rate = 2_400_000u32;
        let cu8 = VirtualIq::new(rate, 24)
            .noise_floor_dbfs(-50.0)
            .nfm(
                -300_000.0,
                -25.0,
                4_000.0,
                crate::virtual_iq::AudioSource::VoiceLike,
            )
            .next_cu8(rate as usize * 2);
        let hits = compute_psd_tile(&cu8, rate, 144_000_000, 0.0).rf_hits;
        assert_eq!(hits.len(), 1, "{hits:?}");
        assert!(
            !hits[0].spur_candidate && !hits[0].is_burst,
            "{:?}",
            hits[0]
        );
    }

    #[test]
    fn periodic_bursts_are_one_event_each_at_their_own_start() {
        let rate = 2_400_000u32;
        let starts = [0.6, 1.6, 2.6, 3.6, 4.6];
        let on: Vec<(f64, f64)> = starts.iter().map(|&s| (s, 0.1)).collect();
        let cu8 = keyed_tone(rate, 5.0, 245_000.0, &on);
        let hits = compute_psd_tile(&cu8, rate, 162_475_000, 0.0).rf_hits;
        assert_eq!(hits.len(), starts.len(), "{hits:?}");
        for (h, s) in hits.iter().zip(starts) {
            assert!(h.is_burst && !h.spur_candidate, "{h:?}");
            assert!(
                (f64::from(h.start_offset_ms) - s * 1000.0).abs() <= 40.0,
                "burst at {s}s reported at {} ms",
                h.start_offset_ms
            );
            assert!((60..=180).contains(&h.duration_ms), "{h:?}");
        }
    }

    #[test]
    fn gaps_shorter_than_the_minimum_off_time_stay_inside_one_event() {
        let rate = 2_400_000u32;
        let on = [(0.5, 0.2), (0.8, 0.2), (1.1, 0.2), (2.5, 0.2)];
        let cu8 = keyed_tone(rate, 3.0, 245_000.0, &on);
        let hits = compute_psd_tile(&cu8, rate, 162_475_000, 0.0).rf_hits;
        assert_eq!(hits.len(), 2, "{hits:?}");
        assert!((750..=900).contains(&hits[0].duration_ms), "{:?}", hits[0]);
        assert!(
            (2_450..=2_560).contains(&hits[1].start_offset_ms),
            "{:?}",
            hits[1]
        );
    }

    #[test]
    fn clock_harmonics_match_within_crystal_tolerance() {
        assert_eq!(known_clock_harmonic(120_000_400), Some(12_000_000));
        assert_eq!(known_clock_harmonic(161_997_500), Some(54_000_000));
        assert_eq!(known_clock_harmonic(162_550_000), None);
        assert_eq!(known_clock_harmonic(146_520_000), None);
    }

    #[test]
    fn a_signal_centred_on_the_dc_notch_is_one_event() {
        let rate = 2_400_000u32;
        let center = 98_700_000u64;
        let cu8 = VirtualIq::new(rate, 25)
            .noise_floor_dbfs(-50.0)
            .nfm(
                0.0,
                -25.0,
                40_000.0,
                crate::virtual_iq::AudioSource::VoiceLike,
            )
            .next_cu8(rate as usize * 2);
        let hits = compute_psd_tile(&cu8, rate, center, 0.0).rf_hits;
        assert_eq!(hits.len(), 1, "{hits:?}");
        assert!(hits[0].bw_hz >= 40_000, "{:?}", hits[0]);
    }

    #[test]
    fn sliding_os_cfar_matches_naive_reference_bit_for_bit() {
        fn naive_cfar(spec: &[f32], guard: usize, refs: usize, rank: f64) -> Vec<f32> {
            let n = spec.len();
            let dc = n / 2;
            let stride = if n >= 256 { 4 } else { 1 };
            let mut anchors = Vec::new();
            let mut idx = 0usize;
            loop {
                let le = idx.saturating_sub(guard);
                let ls = le.saturating_sub(refs);
                let rs = (idx + guard + 1).min(n);
                let re = (rs + refs).min(n);
                let mut buf: Vec<f32> = (ls..le)
                    .chain(rs..re)
                    .filter_map(|k| {
                        let v = spec[k];
                        (k.abs_diff(dc) > 3 && v.is_finite()).then_some(v)
                    })
                    .collect();
                let f = if buf.is_empty() {
                    noise_floor_dbfs(spec)
                } else {
                    let k = ((buf.len() - 1) as f64 * rank).round() as usize;
                    *buf.select_nth_unstable_by(k, f32::total_cmp).1
                };
                anchors.push((idx, f));
                if idx == n - 1 {
                    break;
                }
                idx = (idx + stride).min(n - 1);
            }
            let mut out = vec![0.0f32; n];
            for pair in anchors.windows(2) {
                let ((i0, f0), (i1, f1)) = (pair[0], pair[1]);
                let span = (i1 - i0).max(1) as f32;
                for (j, slot) in out.iter_mut().enumerate().take(i1 + 1).skip(i0) {
                    *slot = f0 + (j - i0) as f32 / span * (f1 - f0);
                }
            }
            if let Some(&(last_i, last_f)) = anchors.last() {
                for slot in out.iter_mut().skip(last_i) {
                    *slot = last_f;
                }
            }
            out
        }

        for &(n, guard, refs) in &[(4096usize, 8usize, 96usize), (257, 4, 24), (64, 2, 10)] {
            let mut spec: Vec<f32> = (0..n)
                .map(|i| -70.0 + ((i * 73 + 19) % 37) as f32 * 0.5)
                .collect();
            spec[n / 2] = -5.0;
            spec[10] = f32::NAN;
            spec[n - 5] = f32::NEG_INFINITY;
            spec[20] = -0.0;
            spec[21] = 0.0;
            let got = os_cfar_floor_dbfs(&spec, guard, refs, OS_CFAR_RANK);
            let want = naive_cfar(&spec, guard, refs, OS_CFAR_RANK);
            assert_eq!(got.len(), want.len());
            for (i, (g, w)) in got.iter().zip(&want).enumerate() {
                assert_eq!(
                    g.to_bits(),
                    w.to_bits(),
                    "mismatch at n={n} bin={i}: got={g} want={w}"
                );
            }
            let ceiling = noise_floor_dbfs(&spec) + EVENT_FLOOR_CEILING_DB;
            let fast = fast_slice_cfar_floor(&spec, guard, refs, OS_CFAR_RANK, ceiling);
            assert_eq!(fast.len(), want.len());
            for (i, (&f, &w)) in fast.iter().zip(&want).enumerate() {
                let capped = w.min(ceiling);
                assert!(
                    (f - capped).abs() <= 0.0625 + 1e-4,
                    "fast_slice_cfar mismatch at n={n} bin={i}: got={f} want={capped}"
                );
            }
        }
    }
}
