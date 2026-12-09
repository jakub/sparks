use std::f64::consts::TAU;
use std::sync::Arc;

use rustfft::{Fft, FftPlanner};
use serde::{Deserialize, Serialize};
use sparks_proto::pb;

use crate::{Complex32, adc_clip_pct, cu8_to_complex};

pub const PSD_FFT_LEN: usize = 4096;
pub const PSD_TILE_BINS: usize = 256;
pub const DEFAULT_OCCUPANCY_THRESHOLD_DB: f32 = 10.0;
const POWER_FLOOR: f64 = 1e-20;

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

#[derive(Debug, Clone, PartialEq)]
pub struct PsdSummary {
    pub tile: pb::PsdTile,
    pub noise_floor_dbfs: f32,
    pub adc_clip_pct: f32,
    /// Welch-averaged spectrum at full FFT resolution, fftshifted (lowest frequency first).
    pub spectrum_dbfs: Vec<f32>,
    pub fft_bin_width_hz: f64,
    pub sample_rate_hz: u32,
    pub center_freq_hz: u64,
}

/// Accumulates `cu8` IQ into a packed 256-bin [`pb::PsdTile`]. Independent of the demod path.
///
/// Tile values are mean per-FFT-bin power across each tile bin, so they share units with
/// `noise_floor_dbfs`; a narrow carrier therefore reads ~10 dB below its absolute power.
pub struct PsdTileBuilder {
    sample_rate_hz: u32,
    center_freq_hz: u64,
    gain_db: f32,
    occupancy_threshold_db: f32,
    fft: HannFft,
    pending: Vec<Complex32>,
    frame_power: Vec<f64>,
    mean_power: Vec<f64>,
    tile_frames_db: Vec<f32>,
    frames: usize,
    samples: u64,
    clipped_bytes: f64,
    total_bytes: u64,
}

impl PsdTileBuilder {
    pub fn new(sample_rate_hz: u32, center_freq_hz: u64, gain_db: f32) -> Self {
        Self {
            sample_rate_hz,
            center_freq_hz,
            gain_db,
            occupancy_threshold_db: DEFAULT_OCCUPANCY_THRESHOLD_DB,
            fft: HannFft::new(PSD_FFT_LEN),
            pending: Vec::new(),
            frame_power: vec![0.0; PSD_FFT_LEN],
            mean_power: vec![0.0; PSD_FFT_LEN],
            tile_frames_db: Vec::new(),
            frames: 0,
            samples: 0,
            clipped_bytes: 0.0,
            total_bytes: 0,
        }
    }

    pub fn with_occupancy_threshold_db(mut self, threshold_db: f32) -> Self {
        self.occupancy_threshold_db = threshold_db;
        self
    }

    pub fn push_cu8(&mut self, cu8: &[u8]) {
        self.clipped_bytes += f64::from(adc_clip_pct(cu8)) * cu8.len() as f64 / 100.0;
        self.total_bytes += cu8.len() as u64;
        self.samples += cu8.len() as u64 / 2;
        self.pending.extend(cu8_to_complex(cu8));
        let hop = PSD_FFT_LEN / 2;
        let mut start = 0;
        while start + PSD_FFT_LEN <= self.pending.len() {
            let frame = self.pending[start..start + PSD_FFT_LEN].to_vec();
            self.add_frame(&frame);
            start += hop;
        }
        self.pending.drain(..start);
    }

    fn add_frame(&mut self, frame: &[Complex32]) {
        self.fft.power_shifted(frame, &mut self.frame_power);
        self.mean_power
            .iter_mut()
            .zip(&self.frame_power)
            .for_each(|(m, p)| *m += p);
        let per_tile = PSD_FFT_LEN / PSD_TILE_BINS;
        self.tile_frames_db.extend(
            self.frame_power
                .chunks_exact(per_tile)
                .map(|bins| to_db(bins.iter().sum::<f64>() / per_tile as f64)),
        );
        self.frames += 1;
    }

    pub fn finish(mut self) -> PsdSummary {
        if self.frames == 0 {
            let frame = std::mem::take(&mut self.pending);
            self.add_frame(&frame);
        }
        let frames = self.frames;
        let spectrum_dbfs: Vec<f32> = self
            .mean_power
            .iter()
            .map(|&p| to_db(p / frames as f64))
            .collect();
        let noise_floor = noise_floor_dbfs(&spectrum_dbfs);
        let occupied_above = noise_floor + self.occupancy_threshold_db;

        let mut tile = pb::PsdTile {
            center_freq_hz: self.center_freq_hz,
            bin_width_hz: self.sample_rate_hz / PSD_TILE_BINS as u32,
            observed_secs: ((self.samples as f64 / f64::from(self.sample_rate_hz)).round() as u32)
                .max(u32::from(self.samples > 0)),
            gain_db: self.gain_db,
            ..Default::default()
        };
        let mut column = Vec::with_capacity(frames);
        for bin in 0..PSD_TILE_BINS {
            column.clear();
            column.extend((0..frames).map(|f| self.tile_frames_db[f * PSD_TILE_BINS + bin]));
            let occupied = column.iter().filter(|&&v| v >= occupied_above).count();
            column.sort_by(f32::total_cmp);
            let x10 = |db: f32| (db * 10.0).round() as i32;
            tile.p50_db_x10.push(x10(percentile_sorted(&column, 0.50)));
            tile.p95_db_x10.push(x10(percentile_sorted(&column, 0.95)));
            tile.max_db_x10.push(x10(column[column.len() - 1]));
            tile.occ_pct.push((occupied * 100 / frames) as u32);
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
            fft_bin_width_hz: f64::from(self.sample_rate_hz) / PSD_FFT_LEN as f64,
            sample_rate_hz: self.sample_rate_hz,
            center_freq_hz: self.center_freq_hz,
        }
    }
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

/// [`detect_energy_peaks`] keeping only maxima whose frequency passes `keep`. Maxima are found on
/// the unmasked spectrum and filtered before suppression, so an excluded span neither leaves
/// cliff-edge phantoms on its skirts nor suppresses genuine neighbors.
pub fn detect_energy_peaks_where(
    spectrum_dbfs: &[f32],
    sample_rate_hz: u32,
    center_freq_hz: u64,
    noise_floor_dbfs: f32,
    threshold_db: f32,
    min_spacing_hz: f64,
    keep: impl Fn(u64) -> bool,
) -> Vec<EnergyPeak> {
    let n = spectrum_dbfs.len();
    if n < 3 || sample_rate_hz == 0 {
        return Vec::new();
    }
    let s = spectrum_dbfs;
    let threshold = noise_floor_dbfs + threshold_db;
    let mut candidates: Vec<usize> = (1..n - 1)
        .filter(|&i| s[i] >= threshold && s[i] >= s[i - 1] && s[i] > s[i + 1])
        .filter(|&i| keep(bin_freq_hz(center_freq_hz, i, n, sample_rate_hz)))
        .collect();
    candidates.sort_by(|&a, &b| s[b].total_cmp(&s[a]));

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
            snr_db: s[i] - noise_floor_dbfs,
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
}
