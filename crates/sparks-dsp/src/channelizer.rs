use std::f64::consts::{PI, TAU};
use std::sync::Arc;

use anyhow::ensure;
use rustfft::{Fft, FftPlanner};
use serde::{Deserialize, Serialize};

use crate::{BASEBAND_RATE_HZ, Complex32, cu8_to_complex};

/// Overlap-save frame geometry in baseband samples; the input-rate sizes are these times the
/// decimation `M`, so N = 80·M, L = 20·M, S = 60·M (N = 4000 at 2.4 MS/s).
const FRAME_BB: usize = 80;
const OVERLAP_BB: usize = 20;
const STEP_BB: usize = FRAME_BB - OVERLAP_BB;
const STOPBAND_DB: f64 = 80.0;
/// Bins of the channel response below this magnitude are skipped in the fold.
/// Matches the 80 dB Kaiser stopband floor (-80 dB = 1e-4) so stopband sidelobes
/// (~-91 dB) are not folded into every channel (~61 vs ~2,232 bins at 2.4 MS/s).
const SPARSE_BIN_FLOOR: f32 = 1e-4;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChannelSpec {
    pub label: String,
    /// Channel center relative to the tuned center.
    pub offset_hz: f64,
    /// Two-sided -6 dB bandwidth; the one-sided low-pass cutoff is `bw_hz / 2`.
    pub bw_hz: f64,
}

impl ChannelSpec {
    pub fn new(label: impl Into<String>, offset_hz: f64, bw_hz: f64) -> Self {
        Self {
            label: label.into(),
            offset_hz,
            bw_hz,
        }
    }
}

fn bessel_i0(x: f64) -> f64 {
    let mut sum = 1.0;
    let mut term = 1.0;
    let half = x / 2.0;
    for k in 1..64 {
        term *= half / k as f64;
        let t2 = term * term;
        sum += t2;
        if t2 < sum * 1e-17 {
            break;
        }
    }
    sum
}

pub(crate) fn kaiser_beta(stopband_db: f64) -> f64 {
    if stopband_db > 50.0 {
        0.1102 * (stopband_db - 8.7)
    } else if stopband_db >= 21.0 {
        0.5842 * (stopband_db - 21.0).powf(0.4) + 0.07886 * (stopband_db - 21.0)
    } else {
        0.0
    }
}

/// Kaiser transition width (Hz) achievable with `num_taps` taps at `stopband_db`.
pub(crate) fn kaiser_transition_hz(num_taps: usize, stopband_db: f64, sample_rate_hz: f64) -> f64 {
    (stopband_db - 7.95) * sample_rate_hz / (2.285 * TAU * (num_taps - 1) as f64)
}

/// Linear-phase Kaiser-windowed sinc low-pass with unity DC gain; `cutoff_hz` is the -6 dB point.
pub(crate) fn kaiser_lowpass(
    num_taps: usize,
    cutoff_hz: f64,
    sample_rate_hz: f64,
    stopband_db: f64,
) -> Vec<f64> {
    let fc = cutoff_hz / sample_rate_hz;
    let beta = kaiser_beta(stopband_db);
    let mid = (num_taps - 1) as f64 / 2.0;
    let norm = bessel_i0(beta);
    let taps: Vec<f64> = (0..num_taps)
        .map(|n| {
            let x = n as f64 - mid;
            let sinc = if x == 0.0 {
                2.0 * fc
            } else {
                (TAU * fc * x).sin() / (PI * x)
            };
            let r = if mid > 0.0 { x / mid } else { 0.0 };
            sinc * bessel_i0(beta * (1.0 - r * r).max(0.0).sqrt()) / norm
        })
        .collect();
    let sum: f64 = taps.iter().sum();
    taps.iter().map(|t| t / sum).collect()
}

#[derive(Debug, Clone, Copy)]
struct FoldBin {
    src: u32,
    dst: u32,
    weight: Complex32,
}

struct ChannelState {
    bins: Vec<FoldBin>,
    /// Static per-output-sample rotation that undoes the in-block bin shift and applies the
    /// residual fractional-bin NCO.
    rotation: Vec<Complex32>,
    /// Phase (cycles) of the channel NCO at the first new sample of the next block.
    block_phase: f64,
    block_phase_step: f64,
}

/// Multi-channel overlap-save FFT channelizer: one shared forward FFT per block, then per channel
/// a sparse frequency-domain fold (shift + filter + decimate by `M`) and an `N/M`-point IFFT.
///
/// Each channel's output equals mixing by `exp(-j·2π·offset·n/fs)` (phase referenced to the first
/// sample ever fed) followed by a linear-phase Kaiser low-pass and decimation to
/// [`BASEBAND_RATE_HZ`], independent of how the input is chunked.
pub struct OverlapSaveChannelizer {
    sample_rate_hz: u32,
    decim: usize,
    fft_len: usize,
    step: usize,
    specs: Vec<ChannelSpec>,
    channels: Vec<ChannelState>,
    forward: Arc<dyn Fft<f32>>,
    inverse: Arc<dyn Fft<f32>>,
    buf: Vec<Complex32>,
    spectrum: Vec<Complex32>,
    fold: Vec<Complex32>,
    scratch: Vec<Complex32>,
    pending_byte: Option<u8>,
    rational_fallback: Option<Vec<crate::demod::NcoFirChannelizer>>,
}

impl std::fmt::Debug for OverlapSaveChannelizer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OverlapSaveChannelizer")
            .field("sample_rate_hz", &self.sample_rate_hz)
            .field("fft_len", &self.fft_len)
            .field("channels", &self.specs)
            .finish_non_exhaustive()
    }
}

impl OverlapSaveChannelizer {
    pub fn new(sample_rate_hz: u32, channels: Vec<ChannelSpec>) -> anyhow::Result<Self> {
        ensure!(
            crate::demod::supports_decimation_rate(sample_rate_hz, BASEBAND_RATE_HZ),
            "sample rate {sample_rate_hz} cannot cleanly decimate to {BASEBAND_RATE_HZ}"
        );
        let fs = f64::from(sample_rate_hz);
        if !sample_rate_hz.is_multiple_of(BASEBAND_RATE_HZ) {
            let max_bw = f64::from(BASEBAND_RATE_HZ) * 0.85;
            let mut fallback = Vec::with_capacity(channels.len());
            for spec in &channels {
                ensure!(
                    spec.offset_hz.is_finite() && spec.offset_hz.abs() < fs / 2.0,
                    "channel {:?}: offset {} Hz outside the sampled span",
                    spec.label,
                    spec.offset_hz
                );
                ensure!(
                    spec.bw_hz.is_finite() && spec.bw_hz > 0.0 && spec.bw_hz <= max_bw,
                    "channel {:?}: bandwidth {} Hz must lie inside (0, {max_bw:.0}]",
                    spec.label,
                    spec.bw_hz
                );
                fallback.push(crate::demod::NcoFirChannelizer::new(
                    crate::demod::ChannelizerConfig {
                        input_rate_hz: sample_rate_hz,
                        offset_hz: spec.offset_hz,
                        output_rate_hz: BASEBAND_RATE_HZ,
                        cutoff_hz: (spec.bw_hz / 2.0).min(f64::from(BASEBAND_RATE_HZ) * 0.45),
                    },
                )?);
            }
            let mut planner = FftPlanner::<f32>::new();
            let forward = planner.plan_fft_forward(64);
            let inverse = planner.plan_fft_inverse(64);
            return Ok(Self {
                sample_rate_hz,
                decim: (sample_rate_hz / BASEBAND_RATE_HZ).max(1) as usize,
                fft_len: 0,
                step: 0,
                specs: channels,
                channels: Vec::new(),
                forward,
                inverse,
                buf: Vec::new(),
                spectrum: Vec::new(),
                fold: Vec::new(),
                scratch: Vec::new(),
                pending_byte: None,
                rational_fallback: Some(fallback),
            });
        }
        let decim = (sample_rate_hz / BASEBAND_RATE_HZ) as usize;
        let fft_len = FRAME_BB * decim;
        let overlap = OVERLAP_BB * decim;
        let num_taps = overlap + 1;
        let transition = kaiser_transition_hz(num_taps, STOPBAND_DB, fs);
        let max_bw = f64::from(BASEBAND_RATE_HZ) - transition;
        for spec in &channels {
            ensure!(
                spec.offset_hz.is_finite() && spec.offset_hz.abs() < fs / 2.0,
                "channel {:?}: offset {} Hz outside the sampled span",
                spec.label,
                spec.offset_hz
            );
            ensure!(
                spec.bw_hz.is_finite() && spec.bw_hz > 0.0 && spec.bw_hz <= max_bw,
                "channel {:?}: bandwidth {} Hz must lie inside (0, {max_bw:.0}]",
                spec.label,
                spec.bw_hz
            );
        }

        let mut planner = FftPlanner::<f32>::new();
        let forward = planner.plan_fft_forward(fft_len);
        let inverse = planner.plan_fft_inverse(FRAME_BB);
        let scratch_len = forward
            .get_inplace_scratch_len()
            .max(inverse.get_inplace_scratch_len());
        let mut scratch = vec![Complex32::default(); scratch_len];

        let states = channels
            .iter()
            .map(|spec| {
                let prototype = kaiser_lowpass(num_taps, spec.bw_hz / 2.0, fs, STOPBAND_DB);
                let cycles_per_sample = spec.offset_hz / fs;
                let mut response: Vec<Complex32> = vec![Complex32::default(); fft_len];
                for (t, (&h, slot)) in prototype.iter().zip(response.iter_mut()).enumerate() {
                    let phase = TAU * (cycles_per_sample * t as f64).rem_euclid(1.0);
                    *slot = Complex32::new((h * phase.cos()) as f32, (h * phase.sin()) as f32);
                }
                forward.process_with_scratch(&mut response, &mut scratch);

                let k0 = (spec.offset_hz * fft_len as f64 / fs).round() as i64;
                let n = fft_len as i64;
                let gain = 1.0 / fft_len as f32;
                let bins = response
                    .iter()
                    .enumerate()
                    .filter(|(_, h)| h.norm() > SPARSE_BIN_FLOOR)
                    .map(|(k, &h)| FoldBin {
                        src: k as u32,
                        dst: ((k as i64 - k0).rem_euclid(n) as usize % FRAME_BB) as u32,
                        weight: h * gain,
                    })
                    .collect();

                let k0_over_n = k0 as f64 / fft_len as f64;
                let rotation = (0..STEP_BB)
                    .map(|i| {
                        let m = (decim * i) as f64;
                        let cycles = (k0_over_n * overlap as f64).rem_euclid(1.0)
                            + (m * (k0_over_n - cycles_per_sample)).rem_euclid(1.0);
                        Complex32::from_polar(1.0, (TAU * cycles) as f32)
                    })
                    .collect();
                ChannelState {
                    bins,
                    rotation,
                    block_phase: 0.0,
                    block_phase_step: (-cycles_per_sample * (STEP_BB * decim) as f64)
                        .rem_euclid(1.0),
                }
            })
            .collect();

        Ok(Self {
            sample_rate_hz,
            decim,
            fft_len,
            step: STEP_BB * decim,
            specs: channels,
            channels: states,
            forward,
            inverse,
            buf: vec![Complex32::default(); overlap],
            spectrum: vec![Complex32::default(); fft_len],
            fold: vec![Complex32::default(); FRAME_BB],
            scratch,
            pending_byte: None,
            rational_fallback: None,
        })
    }

    pub fn channels(&self) -> &[ChannelSpec] {
        &self.specs
    }

    pub fn sample_rate_hz(&self) -> u32 {
        self.sample_rate_hz
    }

    pub fn decimation(&self) -> usize {
        self.decim
    }

    pub fn fft_len(&self) -> usize {
        self.fft_len
    }

    /// Group delay of every channel filter, in output samples at [`BASEBAND_RATE_HZ`].
    pub fn group_delay_baseband_samples(&self) -> f64 {
        OVERLAP_BB as f64 / 2.0
    }

    pub fn process_cu8(&mut self, cu8: &[u8]) -> Vec<Vec<Complex32>> {
        if self.rational_fallback.is_some() {
            let mut bytes = cu8;
            let mut samples = Vec::with_capacity(cu8.len() / 2 + 1);
            if let (Some(i), Some((&q, rest))) = (self.pending_byte, bytes.split_first()) {
                samples.extend(cu8_to_complex(&[i, q]));
                self.pending_byte = None;
                bytes = rest;
            }
            samples.extend(cu8_to_complex(bytes));
            if bytes.len() % 2 == 1 {
                self.pending_byte = bytes.last().copied();
            }
            return self.process_complex(&samples);
        }
        let mut bytes = cu8;
        let expected_samples = bytes.len() / 2 + usize::from(self.pending_byte.is_some());
        let total_blocks = (self.buf.len() + expected_samples)
            .checked_sub(self.fft_len)
            .map_or(0, |extra| extra / self.step + 1);
        let mut out: Vec<Vec<Complex32>> = self
            .channels
            .iter()
            .map(|_| Vec::with_capacity(total_blocks * STEP_BB))
            .collect();
        if let (Some(i), Some((&q, rest))) = (self.pending_byte, bytes.split_first()) {
            self.buf
                .push(Complex32::new(crate::cu8_level(i), crate::cu8_level(q)));
            self.pending_byte = None;
            bytes = rest;
        }
        // Convert cu8 in L2-cache-friendly chunks directly into `self.buf` to avoid allocating a
        // full multi-megabyte Complex32 staging vector per tick.
        const CHUNK_BYTES: usize = 65_536 * 2;
        for chunk in bytes.chunks(CHUNK_BYTES) {
            let pairs = chunk.as_chunks::<2>().0;
            self.buf.reserve(pairs.len());
            self.buf.extend(
                pairs
                    .iter()
                    .map(|iq| Complex32::new(crate::cu8_level(iq[0]), crate::cu8_level(iq[1]))),
            );
            self.drain_blocks(&mut out);
        }
        if bytes.len() % 2 == 1 {
            self.pending_byte = bytes.last().copied();
        }
        out
    }

    fn drain_blocks(&mut self, out: &mut [Vec<Complex32>]) {
        let mut start = 0;
        while self.buf.len() - start >= self.fft_len {
            self.spectrum
                .copy_from_slice(&self.buf[start..start + self.fft_len]);
            self.forward
                .process_with_scratch(&mut self.spectrum, &mut self.scratch);
            for (ch, dst) in self.channels.iter_mut().zip(out.iter_mut()) {
                self.fold.fill(Complex32::default());
                for b in &ch.bins {
                    self.fold[b.dst as usize] += self.spectrum[b.src as usize] * b.weight;
                }
                self.inverse
                    .process_with_scratch(&mut self.fold, &mut self.scratch);
                let block_rot = Complex32::from_polar(1.0, (TAU * ch.block_phase) as f32);
                dst.extend(
                    self.fold[OVERLAP_BB..]
                        .iter()
                        .zip(&ch.rotation)
                        .map(|(&y, &r)| y * (r * block_rot)),
                );
                ch.block_phase = (ch.block_phase + ch.block_phase_step).rem_euclid(1.0);
            }
            start += self.step;
        }
        self.buf.drain(..start);
    }

    pub fn process_complex(&mut self, input: &[Complex32]) -> Vec<Vec<Complex32>> {
        if let Some(fallback) = &mut self.rational_fallback {
            return fallback.iter_mut().map(|ch| ch.process(input)).collect();
        }
        self.buf.extend_from_slice(input);
        let blocks = match self.buf.len().checked_sub(self.fft_len) {
            Some(extra) => extra / self.step + 1,
            None => 0,
        };
        let mut out: Vec<Vec<Complex32>> = self
            .channels
            .iter()
            .map(|_| Vec::with_capacity(blocks * STEP_BB))
            .collect();
        self.drain_blocks(&mut out);
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::demod::{ChannelizerConfig, NcoFirChannelizer, am_demod, nfm_demod};
    use crate::virtual_iq::{AudioSource, VirtualIq};

    const RATE: u32 = 2_400_000;
    const BW_HZ: f64 = 18_000.0;
    const AM_OFFSET: f64 = -412_345.6;
    const NFM_OFFSET: f64 = 137_777.7;
    const CARRIER_OFFSET: f64 = 655_321.9;
    const CARRIER_BEAT_HZ: f64 = 1_234.5;

    fn specs() -> Vec<ChannelSpec> {
        vec![
            ChannelSpec::new("am", AM_OFFSET, BW_HZ),
            ChannelSpec::new("nfm", NFM_OFFSET, BW_HZ),
            ChannelSpec::new("carrier", CARRIER_OFFSET, BW_HZ),
        ]
    }

    fn scene(seed: u64, with_signals: bool) -> VirtualIq {
        let iq = VirtualIq::new(RATE, seed).noise_floor_dbfs(-50.0);
        if !with_signals {
            return iq;
        }
        iq.am(AM_OFFSET, -30.0, 0.8, AudioSource::VoiceLike)
            .nfm(
                NFM_OFFSET,
                -30.0,
                3_000.0,
                AudioSource::Tone { freq_hz: 1_000.0 },
            )
            .tone(CARRIER_OFFSET + CARRIER_BEAT_HZ, -30.0)
            .tone(NFM_OFFSET + 25_000.0, -10.0)
    }

    fn golden(input: &[Complex32]) -> Vec<Vec<Complex32>> {
        specs()
            .iter()
            .map(|s| {
                let mut cfg = ChannelizerConfig::new(RATE, s.offset_hz);
                cfg.cutoff_hz = s.bw_hz / 2.0;
                NcoFirChannelizer::new(cfg).unwrap().process(input)
            })
            .collect()
    }

    fn power(x: &[Complex32]) -> f64 {
        x.iter().map(|s| f64::from(s.norm_sqr())).sum::<f64>() / x.len() as f64
    }

    /// Lag `d` maximizing |<ours[n + d], gold[n]>|, plus that normalized correlation.
    fn best_lag(ours: &[Complex32], gold: &[Complex32]) -> (usize, f64) {
        let skip = 2_400;
        let len = ours.len().min(gold.len()) - skip - 32;
        (0..32)
            .map(|d| {
                let a = &ours[skip + d..skip + d + len];
                let b = &gold[skip..skip + len];
                let dot: Complex32 = a.iter().zip(b).map(|(x, y)| x * y.conj()).sum();
                let corr = f64::from(dot.norm()) / (power(a) * power(b)).sqrt() / len as f64;
                (d, corr)
            })
            .max_by(|a, b| a.1.total_cmp(&b.1))
            .unwrap()
    }

    fn pearson(a: &[f32], b: &[f32]) -> f64 {
        let n = a.len().min(b.len());
        let mean = |x: &[f32]| x[..n].iter().map(|&v| f64::from(v)).sum::<f64>() / n as f64;
        let (ma, mb) = (mean(a), mean(b));
        let (mut sab, mut saa, mut sbb) = (0.0, 0.0, 0.0);
        for i in 0..n {
            let (x, y) = (f64::from(a[i]) - ma, f64::from(b[i]) - mb);
            sab += x * y;
            saa += x * x;
            sbb += y * y;
        }
        sab / (saa * sbb).sqrt()
    }

    #[test]
    fn sizes_frames_for_any_multiple_of_baseband() {
        let ch = OverlapSaveChannelizer::new(RATE, specs()).unwrap();
        assert_eq!((ch.decimation(), ch.fft_len()), (50, 4_000));
        for rate in [48_000, 240_000, 1_008_000, 2_016_000, 3_072_000] {
            let ch =
                OverlapSaveChannelizer::new(rate, vec![ChannelSpec::new("a", 0.0, 1e4)]).unwrap();
            assert_eq!(ch.fft_len() % ch.decimation(), 0);
        }
        assert!(OverlapSaveChannelizer::new(2_000_000, specs()).is_ok());
        assert!(OverlapSaveChannelizer::new(2_048_000, specs()).is_ok());
        assert!(OverlapSaveChannelizer::new(999_999, specs()).is_err());
        assert!(
            OverlapSaveChannelizer::new(RATE, vec![ChannelSpec::new("x", 1.3e6, 1e4)]).is_err()
        );
        assert!(
            OverlapSaveChannelizer::new(RATE, vec![ChannelSpec::new("x", 0.0, 40_000.0)]).is_err()
        );
    }

    #[test]
    fn matches_nco_fir_oracle_on_mixed_scene() {
        let secs = 0.5;
        let n = (f64::from(RATE) * secs) as usize;
        let input = scene(21, true).next_complex(n);
        let noise = scene(21, false).next_complex(n);

        let ours = OverlapSaveChannelizer::new(RATE, specs())
            .unwrap()
            .process_complex(&input);
        let ours_noise = OverlapSaveChannelizer::new(RATE, specs())
            .unwrap()
            .process_complex(&noise);
        let gold = golden(&input);
        let gold_noise = golden(&noise);

        for ch in 0..3 {
            let (lag, corr) = best_lag(&ours[ch], &gold[ch]);
            assert!(corr > 0.99, "channel {ch}: baseband correlation {corr}");
            let snr = |sig: &[Complex32], noise: &[Complex32]| {
                let (ps, pn) = (power(&sig[2_400..]), power(&noise[2_400..]));
                10.0 * ((ps - pn) / pn).log10()
            };
            let ours_snr = snr(&ours[ch], &ours_noise[ch]);
            let gold_snr = snr(&gold[ch], &gold_noise[ch]);
            assert!(
                (ours_snr - gold_snr).abs() < 1.5,
                "channel {ch}: snr {ours_snr:.2} vs oracle {gold_snr:.2} dB"
            );

            let a = &ours[ch][lag..];
            let b = &gold[ch][..a.len().min(gold[ch].len())];
            let (audio_a, audio_b) = match ch {
                0 => (am_demod(a), am_demod(b)),
                1 => {
                    let (mut pa, mut pb) = (Complex32::default(), Complex32::default());
                    (nfm_demod(a, &mut pa), nfm_demod(b, &mut pb))
                }
                _ => continue,
            };
            let start = 1_600;
            let r = pearson(&audio_a[start..], &audio_b[start..]);
            assert!(r > 0.95, "channel {ch}: audio correlation {r}");
        }

        // The -10 dBFS tone 25 kHz above the NFM channel must not leak into it.
        let quiet = OverlapSaveChannelizer::new(RATE, specs())
            .unwrap()
            .process_complex(
                &VirtualIq::new(RATE, 5)
                    .tone(NFM_OFFSET + 25_000.0, -10.0)
                    .next_complex(RATE as usize / 10),
            );
        let rejection_db = -10.0 - 10.0 * power(&quiet[1][240..]).log10();
        assert!(
            rejection_db > 40.0,
            "adjacent rejection {rejection_db:.1} dB"
        );
    }

    #[test]
    fn off_bin_carrier_phase_is_continuous_across_blocks() {
        let input = VirtualIq::new(RATE, 1)
            .tone(CARRIER_OFFSET + CARRIER_BEAT_HZ, -6.0)
            .next_complex(RATE as usize / 5);
        let out = OverlapSaveChannelizer::new(RATE, specs())
            .unwrap()
            .process_complex(&input);
        let bb = &out[2][100..];
        let expected = TAU * CARRIER_BEAT_HZ / f64::from(BASEBAND_RATE_HZ);
        let worst = bb
            .windows(2)
            .map(|w| (f64::from((w[1] * w[0].conj()).arg()) - expected).abs())
            .fold(0.0, f64::max);
        assert!(worst < 1e-3, "phase step error {worst} rad");
        let amp = power(bb).sqrt();
        assert!((20.0 * amp.log10() + 6.0).abs() < 0.1, "amplitude {amp}");
    }

    #[test]
    fn output_is_invariant_to_chunking() {
        let cu8 = scene(3, true).next_cu8(300_000);
        let whole = OverlapSaveChannelizer::new(RATE, specs())
            .unwrap()
            .process_cu8(&cu8);
        let mut ch = OverlapSaveChannelizer::new(RATE, specs()).unwrap();
        let mut pieces: Vec<Vec<Complex32>> = vec![Vec::new(); 3];
        let sizes = [1usize, 7, 333, 4_096, 2_999, 12_345, 8_000, 1];
        let (mut pos, mut i) = (0, 0);
        while pos < cu8.len() {
            let end = (pos + sizes[i % sizes.len()]).min(cu8.len());
            for (acc, part) in pieces.iter_mut().zip(ch.process_cu8(&cu8[pos..end])) {
                acc.extend(part);
            }
            pos = end;
            i += 1;
        }
        assert_eq!(whole, pieces);
        assert_eq!(whole[0].len(), 300_000 / 3_000 * 60);
    }

    /// A 12.5 kHz voice channel with a blocker 46.5 kHz away, which a 48 kHz output folds to
    /// -1.5 kHz, through both production channelizers at every advertised RTL rate.
    #[test]
    fn a_blocker_46_5_khz_from_a_voice_channel_is_60_db_down_at_every_rate() {
        const VOICE: f64 = 137_500.0;
        for rate in [2_000_000u32, 2_048_000, 2_400_000] {
            let n = rate as usize / 2;
            let voice = VirtualIq::new(rate, 9)
                .tone(VOICE + 1_000.0, -6.0)
                .next_complex(n);
            let blocker = VirtualIq::new(rate, 9)
                .tone(VOICE + 46_500.0, -6.0)
                .next_complex(n);
            let spec = vec![ChannelSpec::new("voice", VOICE, 12_500.0)];
            let overlap_save = |x: &[Complex32]| {
                let out = OverlapSaveChannelizer::new(rate, spec.clone())
                    .unwrap()
                    .process_complex(x);
                power(&out[0][out[0].len() / 4..])
            };
            let nco_fir = |x: &[Complex32]| {
                let mut cfg = ChannelizerConfig::new(rate, VOICE);
                cfg.cutoff_hz = 6_250.0;
                let out = NcoFirChannelizer::new(cfg).unwrap().process(x);
                power(&out[out.len() / 4..])
            };
            for (name, run) in [
                (
                    "overlap-save",
                    &overlap_save as &dyn Fn(&[Complex32]) -> f64,
                ),
                ("nco-fir", &nco_fir),
            ] {
                let rejection_db = 10.0 * (run(&voice) / run(&blocker)).log10();
                assert!(
                    rejection_db >= 60.0,
                    "{name} at {rate} S/s: blocker only {rejection_db:.1} dB down"
                );
            }
        }
    }

    #[test]
    fn sparse_fold_skips_stopband_sidelobes_for_19_channel_bank() {
        let specs: Vec<ChannelSpec> = (0..19)
            .map(|i| {
                ChannelSpec::new(
                    format!("ch{i}"),
                    -900_000.0 + i as f64 * 100_000.0,
                    25_000.0,
                )
            })
            .collect();
        let ch = OverlapSaveChannelizer::new(RATE, specs).unwrap();
        assert_eq!(ch.channels.len(), 19);
        for (i, state) in ch.channels.iter().enumerate() {
            assert!(
                state.bins.len() <= 100,
                "channel {i} kept {} sparse bins (expected ~61, not >2000 stopband bins)",
                state.bins.len()
            );
            assert!(
                state.bins.len() >= 30,
                "channel {i} kept too few bins ({})",
                state.bins.len()
            );
        }
    }
}
